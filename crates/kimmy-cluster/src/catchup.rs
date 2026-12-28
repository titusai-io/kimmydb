//! The catching-up marker (ADR-202): a member that knows it is behind says so,
//! and stops doing what a stale store must not do.
//!
//! A member cannot tell "the first node of a new cluster" from "a wiped member
//! of an existing one" by looking at itself, so the gate rests on a fact it
//! knows **locally and durably**, and clears on a fact it observes. The fact is
//! a file in the data directory, `kimmy.catching-up`, and not a key in the
//! store: a backup copies the store's meta table, so a restored or copied store
//! would carry the marker, or lose it, for the wrong reason.
//!
//! **While it is set, no owner work of any class runs here** (expiry, embeddings,
//! webhook dispatch): a catching-up member that expires a document from a stale
//! copy mints a delete stamped *now*, which beats a refreshed copy that arrived
//! with an earlier stamp under last-writer-wins, so an update is lost. Its
//! peers stop assigning it work too (`facts::Facts::catching_up`).
//!
//! **Clearing** is judged once per sync tick from what the tick's successful
//! contacts read (see [`CatchUp::evaluate`]):
//! - by **dominance**: this member's witnessed vector covers each counting
//!   peer's servable vector, and no whole-database snapshot cursor remains;
//! - by the **mutual clear**, for a `seeded_empty` member: every member it
//!   has ever seen since the marker was set has been reached in the window, all
//!   of them are `seeded_empty` themselves, and each pair covers the other, so a
//!   whole-cluster cold start does not wait for a peer that is not coming. A
//!   `snapshot` member takes it too, among `snapshot` and `seeded_empty` ones
//!   (ADR-311); a `restored` one never does, nor any member beside one;
//! - by **its own standing** (ADR-311), for a member that was not catching up when a
//!   peer sent it to a snapshot, and only where no listed member counts: it has had
//!   every snapshot that it was sent to, every listed member was reached in the
//!   window, and it covers the servable vector of each of them, marked or not. It is
//!   then where it was before, and further on, so nothing depends on which member
//!   stays unmarked;
//! - by the **operator**, deleting the file, which is read live every tick.
//!
//! **It cannot hold for ever on a guess**: with no *counting* peer reached for
//! `catch_up_wait_secs`, counted from the member's first sync tick (the marker is
//! set before the store opens, and a slow open must not use the wait up), the
//! gate opens and the state reads `unknown`, with owner work still off and a
//! `WARN` every ten minutes. Once a counting peer is
//! reached and is ahead the gate closes again, and holds for as long as the
//! catch-up takes: that is knowledge, not a guess.
//!
//! **Nor does it clear past a member that may hold what it lost** (ADR-212).
//! Every member present in the run that has not answered the replay of this
//! member's own origin owes it, until it answers or has been gone from the
//! cluster continuously for the dwell; the set is kept on disk with the replay
//! floor. An owing member holds the clear for the wait, and past that the member
//! serves as `unknown` (the owed latch) rather than clearing, until nobody owes.
//! The replay itself is not settled before a sync round of this member's own has
//! succeeded in the run: until one has, the guard has nothing to judge from.
//!
//! **Nor for ever behind a pull that cannot move.** A whole-database snapshot
//! pull from a listed member holds the clear. One that nothing has moved for the
//! wait, and that a round has since ended without moving, is stalled: where no
//! other held pull is moving and a rule would hold, the member serves as
//! `unknown` (the stall latch), marked and with owner work off, until a pull
//! moves again or none is stalled.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use kimmy_core::{NodeId, VersionVector};
use parking_lot::Mutex;
use tracing::{info, warn};

use crate::behind_park::BehindPark;
use crate::facts::{CatchUpReason, Facts};
use crate::membership::Members;

/// The marker's file name, in the data directory.
pub const FILE: &str = "kimmy.catching-up";

/// The most node ids the marker accumulates. Past it the mutual clear is
/// refused (fail closed) and a `WARN` says so; the dominance clear and the
/// operator clear still work.
pub const MAX_SEEN: usize = 1_024;

/// The states `kimmy_catching_up{reason}` is one-hot over, in the order it
/// renders them: the reasons in [`CatchUpReason::ALL`] order between `none` and
/// `unknown`, then the guard's hold ([`GUARD_HOLD_LABEL`]) and the halt ([`HALTED_LABEL`]).
pub const STATES: [&str; 7] =
    ["none", "seeded_empty", "restored", "snapshot", "unknown", GUARD_HOLD_LABEL, HALTED_LABEL];

/// What the last round of the guard's that decided nothing was waiting on (ADR-274).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GuardWaits {
    /// The addresses that round asked.
    pub asked: usize,
    /// The answers from members that are undecided themselves.
    pub undecided: usize,
    /// The open answers that do not count.
    pub uncounted: usize,
    /// The addresses listed for this node that gave no answer.
    pub silent_named: Vec<std::net::SocketAddr>,
}

/// The state of a member its mistaken-restore guard holds (ADR-274), as a refusal and the gauge
/// name it. It is no state of the marker: it holds whether or not there is one, and covers it.
pub const GUARD_HOLD_LABEL: &str = "restore_guard";

/// The state the gauge gives a halted host (ADR-274), which covers every other, as its readiness
/// does. The halt is the store's to say, so whoever reads the gauge asks the store first and
/// [`CatchUp::state_slot`] never answers it.
pub const HALTED_LABEL: &str = "halted";

/// The index of `state` in [`STATES`]. Panics on a name that is not one: it is
/// asked with literals, and a typo should fail at once and not read as `none`.
pub fn slot_of(state: &str) -> usize {
    STATES.iter().position(|known| *known == state).expect("a known catching-up state")
}

/// How often, past the bound, the marker says it is still set.
pub(crate) const WARN_EVERY: Duration = Duration::from_secs(600);

#[cfg(test)]
thread_local! {
    /// A test seam: how often a judgement on this thread has returned because the replay is armed and nobody is in the
    /// window.
    pub(crate) static TEST_LEFT_WITH_NOBODY: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// The least time a member that owes the replay must have been gone from the
/// cluster, continuously, before it is treated as having left (ADR-212): the
/// dwell is the longer of this and `cluster.catch_up_wait_secs`. A constant,
/// not a configuration key.
pub const DWELL_FLOOR: Duration = Duration::from_secs(600);

/// Why a member whose marker is set serves as `unknown` (`/readyz`'s
/// `unknown_because`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownCause {
    /// No counting peer has been reached for the wait.
    NoCountingPeer,
    /// A member the cluster lists live owes the replay of this member's own
    /// origin past its hold.
    OwedReplay,
    /// A whole-database pull from a member the cluster lists is held and has
    /// stalled: a clear rule holds but for it.
    StalledSnapshot,
}

/// A whole-database pull that has stalled, as the judgement last saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StalledPull {
    pub peer: NodeId,
    /// The pages of it applied.
    pub pages: usize,
    /// How long since anything moved it.
    pub idle: Duration,
}

impl UnknownCause {
    /// The name `/readyz` gives it.
    pub fn label(self) -> &'static str {
        match self {
            Self::NoCountingPeer => "no_counting_peer",
            Self::OwedReplay => "owed_replay",
            Self::StalledSnapshot => "stalled_snapshot",
        }
    }
}

/// What the marker file says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marker {
    pub reason: CatchUpReason,
    /// When it was set, milliseconds since the epoch.
    pub since_ms: u64,
    /// Every node id seen since it was set (via SWIM, a contact, or as an origin
    /// in a peer's vector), bounded by [`MAX_SEEN`].
    pub seen: BTreeSet<NodeId>,
    /// More than [`MAX_SEEN`] ids were seen: the set is incomplete, and the
    /// mutual clear is refused.
    pub overflowed: bool,
    /// Set for a member that was not catching up when a peer sent it to a snapshot (ADR-311): the peers that sent it and
    /// whose snapshot it has not had whole. With none left it is as current as it was then, and more, so it may clear by
    /// its own standing. `None` for every other marker, and for one that an older release wrote.
    pub sent_by: Option<BTreeSet<NodeId>>,
}

impl Marker {
    fn new(reason: CatchUpReason) -> Self {
        Self { reason, since_ms: now_ms(), seen: BTreeSet::new(), overflowed: false, sent_by: None }
    }

    /// `key = value` lines: `reason`, `since`, `written_by`, `seen` (one per id),
    /// `seen_overflow`, `was_current` and `sent_by` (one per id).
    fn render(&self) -> String {
        let mut out = format!(
            "reason = {}\nsince = {}\nwritten_by = kimmyd {}\n",
            self.reason.label(),
            self.since_ms,
            kimmy_core::build::VERSION
        );
        for id in &self.seen {
            out.push_str(&format!("seen = {id}\n"));
        }
        if self.overflowed {
            out.push_str("seen_overflow = true\n");
        }
        if let Some(sent_by) = &self.sent_by {
            out.push_str("was_current = true\n");
            for id in sent_by {
                out.push_str(&sent_by_line(*id));
            }
        }
        out
    }

    /// Read what a file says. **A file that cannot be read as this build writes
    /// it is a marker still**, with the reason it names or `seeded_empty`: the
    /// conservative side is gated, and an operator who wants it gone deletes it.
    fn parse(text: &str) -> Self {
        let mut marker = Self::new(CatchUpReason::SeededEmpty);
        marker.since_ms = 0;
        let (mut was_current, mut sent_by) = (false, Some(BTreeSet::new()));
        for line in text.lines() {
            let Some((key, value)) = line.split_once('=') else { continue };
            let (key, value) = (key.trim(), value.trim());
            match key {
                "reason" => {
                    if let Some(reason) = CatchUpReason::parse(value) {
                        marker.reason = reason;
                    }
                }
                "since" => marker.since_ms = value.parse().unwrap_or(0),
                "seen" => {
                    if let Ok(id) = value.parse::<NodeId>() {
                        if marker.seen.len() < MAX_SEEN {
                            marker.seen.insert(id);
                        } else {
                            marker.overflowed = true;
                        }
                    }
                }
                "seen_overflow" => marker.overflowed = value == "true",
                "was_current" => was_current = value == "true",
                // One that cannot be read is somebody this member cannot wait for: no standing.
                "sent_by" => match value.parse::<NodeId>() {
                    Ok(id) => drop(sent_by.as_mut().map(|ids| ids.insert(id))),
                    Err(_) => sent_by = None,
                },
                _ => {}
            }
        }
        marker.sent_by =
            sent_by.filter(|_| was_current && marker.reason == CatchUpReason::Snapshot);
        marker
    }
}

/// The marker's line for a peer whose snapshot the member has not had whole.
fn sent_by_line(peer: NodeId) -> String {
    format!("sent_by = {peer}\n")
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// A peer this tick reached by a successful contact, and what the contact read.
#[derive(Clone, Debug)]
pub struct Reached {
    pub node: NodeId,
    /// What the peer can serve, from this round's `Vectors` frame.
    pub servable: VersionVector,
    /// What the peer has processed, from the same frame.
    pub witnessed: VersionVector,
    /// What the peer said about itself; `None` from a peer that has sent no block,
    /// which counts.
    pub facts: Option<Arc<Facts>>,
}

/// How many marks that were evidence this run had made, as of one look: what a tick
/// reads before its first contact. [`CatchUp::marks_seen`] is its one maker.
#[derive(Clone, Copy, Debug)]
pub struct MarksSeen(u64);

/// What became of a page that arrived (see [`CatchUp::page_arrives`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PageEnd {
    /// Nothing landed and nothing moved, and the reason is not this member's own:
    /// a page not due for longer than the wait, or a fault of the sender's.
    LandedNothing,
    /// A page landed, or the pull was moved otherwise.
    MovedThePull,
    /// The apply failed on this member's own storage: the member stays gated.
    FailedHere,
}

/// A page between its arrival and the end of its apply.
#[must_use]
pub(crate) struct ArrivingPage {
    catch_up: Arc<CatchUp>,
    now: Instant,
    /// The member served before the first step.
    was_open: bool,
    /// The first step closed the stall latch.
    closed_latch: bool,
    /// The first step raised `page_moving`.
    raised_page_moving: bool,
    /// The marks that were evidence, as of the first step.
    marks: u64,
    end: PageEnd,
}

impl ArrivingPage {
    /// What became of the page. Until told, nothing landed.
    pub(crate) fn end(&mut self, end: PageEnd) {
        self.end = end;
    }
}

impl Drop for ArrivingPage {
    fn drop(&mut self) {
        self.catch_up.page_ended(self);
    }
}

/// What one tick gives the marker to judge.
pub struct Tick<'a> {
    pub me: NodeId,
    pub reached: &'a [Reached],
    /// This member's own vectors, read after the contacts.
    pub mine_witnessed: &'a VersionVector,
    pub mine_servable: &'a VersionVector,
    /// A whole-database snapshot pull from a current member is held and still
    /// moving: no rule is applied while one is.
    pub snapshot_pending: bool,
    /// The held whole-database pulls that have stalled. With none moving, a rule
    /// that holds opens the stall latch instead of clearing.
    pub stalled: &'a [StalledPull],
    /// The members SWIM lists live, or `None` with no membership.
    pub live: Option<&'a BTreeSet<NodeId>>,
    /// `cluster.expected_members`, when set.
    pub expected_members: Option<usize>,
    pub now: Instant,
    /// The marks seen before this tick's first contact.
    pub since: MarksSeen,
}

/// What one tick tells the replay of this member's own origin about who can
/// answer it.
pub struct ReplayTick<'a> {
    pub me: NodeId,
    /// The members SWIM lists, or `None` with no membership.
    pub members: Option<&'a Members>,
    /// The peers this tick reached by a successful contact, with what each
    /// contact read.
    pub reached: &'a [Reached],
    /// `cluster.expected_members`, when set.
    pub expected_members: Option<usize>,
    pub now: Instant,
}

/// What a tick's judgement did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    /// No marker was set.
    NotSet,
    /// Still set.
    Kept,
    /// Cleared, and by which rule.
    Cleared(&'static str),
}

/// The marker and what the request path and the sync loop need of it.
pub struct CatchUp {
    path: PathBuf,
    wait: Duration,
    /// The origin of every `Instant` stored as milliseconds below.
    epoch: Instant,
    set: AtomicBool,
    reason: AtomicU8,
    /// When a counting peer was last reached, milliseconds since `epoch`; before
    /// the first sync tick, when the marker was set.
    counting_ms: AtomicU64,
    /// The first sync tick has begun: the first point at which this member can
    /// dial a peer. The wait counts from here, and until it the member has not
    /// had a chance to be counted, so it is never `unknown` for want of a
    /// counting peer.
    ticked: AtomicBool,
    /// Bumped whenever the member may have become gated: a marker set, or a
    /// counting peer reached that closes a gate the wait had opened. What an open
    /// change stream waits on to end when the member starts refusing.
    changes: tokio::sync::watch::Sender<u64>,
    /// Whether this run has decided what it does about the replay of its own origin: armed it ([`Self::arm_replay`]) or
    /// forgotten it ([`Self::forget_replay`]). Until then "not armed" says nothing, so the abandon of this member's own
    /// unbound stages waits for it (ADR-272, decision 9).
    replay_decided: AtomicBool,
    /// Bumped whenever the abandon of this member's own unbound stages may have become allowed: the replay settled or was
    /// forgotten, the marker was cleared, the guard let go. What the restart scan waits on ([`Self::abandons_allowed`]).
    abandon_gate: tokio::sync::watch::Sender<u64>,
    /// The replay of this member's own origin (ADR-202): armed at the start of a
    /// clustered member, answered by each peer once per run.
    replay: Mutex<Replay>,
    state: Mutex<State>,
    /// This run created the store, and wrote a `seeded_empty` marker for it.
    created_this_run: AtomicBool,
    /// The mistaken-restore guard's hold (ADR-274): taken at a guarded start, before anything
    /// reads this state, and let go when the guard passes. Apart from the marker: it holds with
    /// none set, and neither the wait nor a clear lets it go. A halted host keeps it.
    guard_hold: AtomicBool,
    /// What the guard's last undecided round waits on, while it holds this member (ADR-274).
    guard_waits: Mutex<Option<GuardWaits>>,
    /// The owed latch (ADR-212): the marker's clear rule held while members still
    /// owed the replay past their hold, so the member serves as `unknown`.
    owed_open: AtomicBool,
    /// The stall latch: a clear rule held while a held pull was stalled and none
    /// was moving, so the member serves as `unknown`.
    stall_open: AtomicBool,
    /// The stalled pulls as of the last tick judged while the stall latch was
    /// open. Apart from the state guard, which is held over file writes.
    latched_stalled: Mutex<Vec<StalledPull>>,
    /// A `snapshot` mark has gated the member since the marker was set: a
    /// snapshot that resumes does not gate it again.
    snapshot_marked: AtomicBool,
    /// A page of a whole-database pull has landed and a held pull is still
    /// moving: while it is up the member is gated (`unknown` is false and
    /// `unknown_because` is none), whatever it was serving as.
    page_moving: AtomicBool,
    /// A write of this member's own is not in effect: held parked, or released with what was kept
    /// behind it not yet applied (ADR-212, amended). While it is up the member is gated, no rule
    /// clears it and the replay does not settle. Written only under the state guard.
    own_flag: AtomicBool,
    /// What each peer's replay has read behind a parked write of this member's own, and the pages
    /// kept from where they stopped.
    pub(crate) behind: BehindPark,
    /// Which of this member and its peers may send the other to a snapshot.
    pub(crate) turn: crate::turn::Turn,
    /// When it last left one for a later contact, until it takes one.
    left_a_snapshot_at: Mutex<Option<Instant>>,
}

/// Where the replay of this member's own origin stands in this run.
///
/// Armed at open; each distinct peer is asked once per run, the first time it is
/// reached, and its answer is remembered. **Every member present in this run
/// (listed live by SWIM, or reached) that has not answered owes it** until it
/// answers or has been gone from the cluster, continuously, for the dwell
/// (ADR-212): an owing member holds the clear for the wait, then the member
/// serves as `unknown`, and the floor the replay asks from is kept on disk for as
/// long as anyone owes, and until a sync round of this member's own has
/// succeeded in the run.
#[derive(Default)]
struct Replay {
    armed: bool,
    /// Where each ask starts: the lowest own-origin position any start since the
    /// last complete replay saw at open, so a start that wrote before it reached a
    /// peer does not lose the entries between.
    floor: kimmy_core::Hlc,
    /// The peers that have answered this run.
    answered: BTreeSet<NodeId>,
    /// How far each peer's replay has read and applied, across rounds: the full stamp of
    /// this member's last entry it read, since two epochs of this member can hold one HLC.
    cursors: BTreeMap<NodeId, kimmy_core::Stamp>,
    /// How long a peer keeps the oplog: what is older than this can no longer be
    /// read back, and asking for it is answered `BeyondHorizon`. `None` when
    /// retention collection is off.
    retention: Option<Duration>,
    /// The peers whose `BeyondHorizon` answer has been reported.
    horizon_reported: BTreeSet<NodeId>,
    /// The peers whose proof of loss has been reported this armed episode: a replay
    /// of many pages says it once.
    loss_reported: BTreeSet<NodeId>,
    /// Pages and entries of each peer's replay applied since it began, for the line
    /// that says it is finished.
    progress: BTreeMap<NodeId, (u64, u64)>,
    /// When each peer began answering `BeyondHorizon` without an answer between:
    /// once the wait passes, a whole-database pull from the peer answers the replay.
    horizon_since: BTreeMap<NodeId, Instant>,
    /// When the wait ran out for each peer refusing the replay: a whole-database pull
    /// from that peer whose first page was asked at or after this instant answers it.
    horizon_due_at: BTreeMap<NodeId, Instant>,
    /// In-memory count of H-counted whole-database pull failures for each refusing peer
    /// in this armed episode (resets when the armed episode ends or on restart).
    horizon_strikes: BTreeMap<NodeId, u32>,
    /// When the replay was armed; on a member that its guard held, when the guard let it go.
    armed_at: Option<Instant>,
    /// The lowest position the replay would have asked from before the clamp to
    /// the retention: what the retention `WARN` compares the horizon with.
    floor_unclamped: kimmy_core::Hlc,
    /// A floor file was there before this run armed the replay.
    floor_existed: bool,
    /// The members that owe the replay. Only members present in this run (or
    /// loaded from the floor file) are here: an origin named only in a vector is
    /// not, since a member that has gone for good keeps its id in every vector.
    owing: BTreeMap<NodeId, Owing>,
    /// When each member was first present in this run (loaded ones: `armed_at`):
    /// its hold runs for the wait from the later of this and `armed_at`. Never
    /// removed during the run, so a member that leaves and comes back gets no
    /// second hold.
    first_seen: BTreeMap<NodeId, Instant>,
    /// The first successful contact of the run: the start-race guard's window
    /// opens here.
    first_contact_at: Option<Instant>,
    /// Every origin named in a reached peer's vectors in this run.
    origins: BTreeSet<NodeId>,
    /// Every member present at some tick of this run.
    present: BTreeSet<NodeId>,
    /// The start-race guard held at the last tick.
    guard_holds: bool,
    guard_warned: bool,
    /// The names of the guard's pass (ADR-274), this run's or those the floor file kept: what
    /// is written back to the file. Never an origin a vector named, which must not outlive
    /// the run.
    pass_names: BTreeSet<NodeId>,
    /// For each peer, the highest own-origin stamp its replay has proven lost in
    /// this run: a proof at or below it is not new evidence.
    proven: BTreeMap<NodeId, kimmy_core::Hlc>,
    /// For each peer, the entry a replay this member asked it for last stopped on
    /// because the entry stands behind an event held parked, until the round that
    /// asked takes it.
    stopped_behind: BTreeMap<NodeId, kimmy_core::Stamp>,
    /// The owed ids last written to the floor file, or last tried.
    recorded_owed: BTreeSet<NodeId>,
    /// The members that owed at the last tick judged while the owed latch was
    /// open: what [`CatchUp::owed_members`] says while it is, so the list and
    /// `owed_replay` change together, at a tick, and never disagree between two.
    latched_owed: Vec<NodeId>,
    owed_capped: bool,
    retention_warned: bool,
    unmarked_warned: Option<Instant>,
    /// When it was last said that the replay is kept only for want of a round of this
    /// member's own.
    round_warned: Option<Instant>,
    /// It has been said in this armed episode that no member that has answered vouches for
    /// having read behind a write held parked.
    nobody_read_said: bool,
}

/// A member that owes the replay.
#[derive(Clone, Debug, Default)]
struct Owing {
    /// Since when it has been absent without a break, if it is absent.
    absent_since: Option<Instant>,
    /// Its address in SWIM's set when it was last listed.
    addr: Option<std::net::SocketAddr>,
    /// SWIM lists it at this tick.
    listed: bool,
    /// SWIM has listed it in this run.
    ever_listed: bool,
    /// The generation of `addr` at the last tick: one that moved means SWIM
    /// brought it (back) up in between.
    generation: Option<u64>,
}

impl Replay {
    /// Whether `node`'s hold on the clear still runs at `now`: the wait from the
    /// later of the arming and its first being present.
    fn in_hold(&self, node: &NodeId, wait: Duration, now: Instant) -> bool {
        let Some(first) = self.first_seen.get(node) else { return true };
        let from = self.armed_at.map_or(*first, |armed| armed.max(*first));
        now.saturating_duration_since(from) < wait
    }

    /// Where the replay against `peer` asks from, for this member, `me`: strictly after it.
    fn asks_from(&self, peer: NodeId, me: NodeId) -> kimmy_core::Stamp {
        let floor = replay_after(self.floor.max(oldest_readable(self.retention)), me);
        self.cursors.get(&peer).map_or(floor, |cursor| (*cursor).max(floor))
    }

    /// `peer` has answered: it no longer owes.
    fn answered_by(&mut self, peer: NodeId) {
        self.answered.insert(peer);
        self.horizon_since.remove(&peer);
        self.horizon_due_at.remove(&peer);
        self.horizon_strikes.remove(&peer);
        if self.owing.remove(&peer).is_some() {
            info!(
                %peer,
                floor = %self.floor,
                cursor = ?self.cursors.get(&peer),
                "a member owing the replay has answered"
            );
        }
    }

    /// The addresses SWIM lists the owing members at.
    fn owed_addresses(&self) -> Vec<String> {
        self.owing
            .values()
            .filter(|owing| owing.listed)
            .filter_map(|owing| owing.addr.map(|addr| addr.to_string()))
            .collect()
    }

    fn owed_ids(&self) -> Vec<String> {
        self.owing.keys().map(ToString::to_string).collect()
    }
}

/// Number of H-counted whole-database pull failures in one armed episode before
/// giving up on a peer that refuses the replay beyond its horizon.
pub const REPLAY_HORIZON_MAX_STRIKES: u32 = 3;

/// What a `BeyondHorizon` answer to the replay comes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Horizon {
    /// The first from this peer: say so.
    First,
    /// The replay stays owed and asks again next round.
    Again,
    /// The peer has answered `BeyondHorizon` for the whole wait: the peer stays
    /// owing and a whole-database pull from it is planned to answer the replay.
    PlanStatePull,
}

impl std::fmt::Debug for CatchUp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatchUp")
            .field("reason", &self.reason())
            .field("replay_armed", &self.replay_armed())
            .finish_non_exhaustive()
    }
}

struct State {
    marker: Option<Marker>,
    /// Each peer's last successful contact, when it was and what it read: the
    /// clear rules judge every peer reached **in the window**, not only the ones
    /// this tick happened to reach. One entry per peer, so bounded by the members
    /// the cluster has (a contact replaces the peer's entry), emptied when the
    /// marker clears, and pruned of entries far older than the wait.
    reached: BTreeMap<NodeId, (Instant, Reached)>,
    warned: Option<Instant>,
    /// Marks that were evidence, this run.
    marks: u64,
    /// When the stall latch was last warned of.
    stall_warned: Option<Instant>,
    /// A marker write made by a mark failed, and since then none has succeeded and no
    /// marker has been cleared: the file, if there is one, may not last, so the next
    /// mark writes it again.
    write_failed: bool,
    /// The last clear was the operator's (the file deleted): until a clear by a rule, a loss a
    /// peer has already shown in this run does not mark again.
    cleared_by_operator: bool,
    /// A park made whose mark has not reached the disk: made again by each tick while no marker
    /// is held. A clear does not drop it; a mark that is written, or the flag falling, does.
    park_owed: bool,
    /// The replay applies in progress, and a count raised as each begins and ends: what a tick
    /// that read this member's parked writes outside the guard checks before it acts on them.
    applies: u32,
    apply_epoch: u64,
    /// The parked writes of this member's own as the last tick read them, and the last of them any
    /// tick read, for the lines that say what holds it.
    own_parked: Vec<kimmy_core::Stamp>,
    own_event: Option<kimmy_core::Stamp>,
    /// When that line was last said.
    own_warned: Option<Instant>,
}

/// What a mark does once the state guard is let go: it says so, and wakes what waits on the gate.
#[derive(Clone, Copy)]
enum Woke {
    No,
    Regated(CatchUpReason),
    Set(CatchUpReason, bool),
}

/// What a settle came to.
enum Settled {
    Not,
    /// The replay is disarmed.
    Done,
    /// A write of this member's own is held parked, no member owes, and none of those that
    /// answered vouches for having read behind it.
    NobodyRead {
        event: kimmy_core::Stamp,
        floor: kimmy_core::Hlc,
        floor_above: bool,
        answered: Vec<NodeId>,
    },
}

/// Where a tick stood before it read this member's parked writes: [`CatchUp::own_park_reading`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct OwnParkReading {
    applies: u32,
    epoch: u64,
}

/// A replay apply in progress: no rule clears the member and the replay does not settle while one
/// is held.
pub(crate) struct ReplayApplying<'a> {
    catch_up: &'a CatchUp,
}

impl Drop for ReplayApplying<'_> {
    fn drop(&mut self) {
        let mut state = self.catch_up.state.lock();
        state.applies -= 1;
        state.apply_epoch += 1;
    }
}

impl CatchUp {
    /// The marks that were evidence so far, for [`Tick::since`].
    pub fn marks_seen(&self) -> MarksSeen {
        MarksSeen(self.state.lock().marks)
    }

    /// Read the marker file in `data_dir`, if there is one. `wait` is
    /// `cluster.catch_up_wait_secs`.
    pub fn open(data_dir: &Path, wait: Duration) -> Arc<Self> {
        let path = data_dir.join(FILE);
        let marker = match std::fs::read_to_string(&path) {
            Ok(text) => Some(Marker::parse(&text)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            // A file that exists and cannot be read is a marker still.
            Err(e) => {
                warn!(error = %e, path = %path.display(), "could not read the catching-up marker; treating it as set");
                Some(Marker::new(CatchUpReason::SeededEmpty))
            }
        };
        let this = Arc::new(Self {
            path,
            wait,
            epoch: Instant::now(),
            set: AtomicBool::new(false),
            reason: AtomicU8::new(0),
            counting_ms: AtomicU64::new(0),
            ticked: AtomicBool::new(false),
            changes: tokio::sync::watch::channel(0).0,
            replay_decided: AtomicBool::new(false),
            abandon_gate: tokio::sync::watch::channel(0).0,
            replay: Mutex::new(Replay::default()),
            state: Mutex::new(State {
                marker: None,
                reached: BTreeMap::new(),
                warned: None,
                marks: 0,
                stall_warned: None,
                write_failed: false,
                cleared_by_operator: false,
                park_owed: false,
                applies: 0,
                apply_epoch: 0,
                own_parked: Vec::new(),
                own_event: None,
                own_warned: None,
            }),
            created_this_run: AtomicBool::new(false),
            guard_hold: AtomicBool::new(false),
            guard_waits: Mutex::new(None),
            owed_open: AtomicBool::new(false),
            stall_open: AtomicBool::new(false),
            latched_stalled: Mutex::new(Vec::new()),
            snapshot_marked: AtomicBool::new(false),
            page_moving: AtomicBool::new(false),
            own_flag: AtomicBool::new(false),
            behind: BehindPark::default(),
            turn: crate::turn::Turn::default(),
            left_a_snapshot_at: Mutex::new(None),
        });
        if let Some(marker) = marker {
            info!(
                reason = marker.reason.label(),
                since_ms = marker.since_ms,
                "the catching-up marker is set: this member is behind until it has caught up"
            );
            this.install(&mut this.state.lock(), marker, Instant::now());
            this.changes.send_modify(|n| *n += 1);
        }
        this
    }

    /// Hold `marker`, under the state guard `state`. The flags and the memory change only
    /// here and in [`Self::clear_under`], each under the guard, so that the member is set
    /// exactly while a marker is held. The caller wakes what waits on the gate.
    fn install(&self, state: &mut State, marker: Marker, now: Instant) {
        self.reason.store(marker.reason.code(), Relaxed);
        self.set.store(true, Relaxed);
        // The bound counts from the moment it is set.
        self.counting_ms.store(self.ms(now), Relaxed);
        state.marker = Some(marker);
    }

    /// This run created the store and wrote its `seeded_empty` marker: the
    /// member has no history of its own origin from before this run.
    pub fn note_store_created_this_run(&self) {
        self.created_this_run.store(true, Relaxed);
    }

    /// How long a member that owes the replay must have been gone from the
    /// cluster, continuously, before it no longer owes it: the longer of
    /// [`DWELL_FLOOR`] and the wait.
    pub fn dwell(&self) -> Duration {
        self.wait.max(DWELL_FLOOR)
    }

    /// A receiver that is woken when this member may have become gated (a marker
    /// set, or the gate closed again after the wait had opened it). Whether it is
    /// gated is [`Self::gated`], asked after the wake.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64> {
        self.changes.subscribe()
    }

    fn ms(&self, at: Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.epoch).as_millis()).unwrap_or(u64::MAX)
    }

    /// Whether the marker is set.
    pub fn is_set(&self) -> bool {
        self.set.load(Relaxed)
    }

    /// Why it is set, when it is.
    pub fn reason(&self) -> Option<CatchUpReason> {
        self.is_set().then(|| CatchUpReason::from_code(self.reason.load(Relaxed))).flatten()
    }

    /// Set with a latch open, or with no counting peer reached for the bound: the
    /// gate is open, the state reads `unknown`, and owner work is still off.
    pub fn unknown(&self, now: Instant) -> bool {
        self.is_set()
            && !self.own_flag.load(Relaxed)
            && !self.page_moving.load(Relaxed)
            && (self.owed_open.load(Relaxed)
                || self.stall_open.load(Relaxed)
                || self.no_counting_peer(now))
    }

    /// `cluster.catch_up_wait_secs`.
    pub(crate) fn wait(&self) -> Duration {
        self.wait
    }

    /// The first sync tick begins at `now`: the wait counts from here, and not
    /// from the marker being set, which is before the store opens. A store whose
    /// open outlasts the wait must still be gated at its first answer and for a
    /// whole wait of trying peers. Later calls do nothing.
    pub fn first_tick(&self, now: Instant) {
        if !self.ticked.load(Relaxed) {
            self.counting_ms.store(self.ms(now), Relaxed);
            self.ticked.store(true, Relaxed);
            if let Some(reason) = self.reason() {
                info!(
                    reason = reason.label(),
                    wait_s = self.wait.as_secs(),
                    "the catching-up wait starts: this member's first sync tick has begun, and \
                     it serves as unknown only if no counting peer is reached within the wait"
                );
            }
        }
    }

    /// No counting peer has been reached for the wait, as of `now`, counted from
    /// the first sync tick at the earliest.
    fn no_counting_peer(&self, now: Instant) -> bool {
        self.ticked.load(Relaxed)
            && self.ms(now)
                > self
                    .counting_ms
                    .load(Relaxed)
                    .saturating_add(u64::try_from(self.wait.as_millis()).unwrap_or(u64::MAX))
    }

    /// Hold this member for its mistaken-restore guard (ADR-274): until
    /// [`Self::release_guard_hold`] it refuses clients and does no owner work, whatever the marker
    /// says and however long the wait has run.
    pub fn hold_for_guard(&self) {
        self.guard_hold.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The guard has passed: what [`Self::hold_for_guard`] held is let go. The marker's own
    /// answer is what is left.
    pub fn release_guard_hold(&self) {
        // Before the release can be seen by anything that ticks the replay.
        self.restart_replay_clocks(Instant::now());
        self.guard_hold.store(false, std::sync::atomic::Ordering::SeqCst);
        *self.guard_waits.lock() = None;
        // Wakes what waits for it ([`Self::guard_released`], [`Self::abandons_allowed`]).
        self.changes.send_modify(|n| *n += 1);
        self.abandon_gate.send_modify(|n| *n += 1);
    }

    /// Whether this member may abandon the stages of its own origin that no binding names (ADR-272, decision 9): this run has
    /// decided its replay, the replay of its own origin is settled, the catching-up marker is clear, and the guard does not hold
    /// it. No time bound of its own: a clustered member that reaches no peer never gets here, and its stages wait for the name's
    /// next event. So a clustered member whose seeds name only itself, and that SWIM shows no peer, never has its replay answered,
    /// and the scan abandons none of its orphaned stages; with clustering off the replay is forgotten at the start and the scan runs. A member that answered
    /// the replay with nothing settles it as one that held the binding would, and a member absent for the dwell no longer owes it:
    /// a binding only such a member holds is not waited for (`docs/operations.md`, the residual of a volume rollback). A writer restored to an earlier copy of its store under the same epoch finds a stage it bound unbound until the
    /// replay brings the binding back, and an abandon before that would bury a stage the other members serve; a marker set by a
    /// whole-database pull holds it until the grant has carried the register.
    pub fn abandons_may_run(&self) -> bool {
        self.replay_decided.load(Relaxed)
            && !self.held_by_guard()
            && !self.replay_armed()
            && !self.is_set()
    }

    /// Wait until [`Self::abandons_may_run`]: at once where it already may. It never returns while the gate is shut: a closed
    /// channel (which `self` holding its sender rules out) waits for ever rather than open it.
    pub async fn abandons_allowed(&self) {
        // Subscribed before the gate is read, so that a change between the two is seen.
        let mut changed = self.abandon_gate.subscribe();
        while !self.abandons_may_run() {
            if changed.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// A receiver that is woken whenever [`Self::abandons_may_run`] may have become true. The restart scan runs again at each
    /// wake, since a replay or a whole-database pull can bring back a stage of this origin that the store did not hold at the open.
    pub fn subscribe_abandon_gate(&self) -> tokio::sync::watch::Receiver<u64> {
        self.abandon_gate.subscribe()
    }

    /// Start again, at `now`, what the arming of the replay started the clock of (ADR-212): the
    /// wait, and for each member its floor file names as owing, the wait and the dwell. Nothing
    /// looks for a member while the guard holds this one (ADR-274), and the hold has no end of
    /// its own, so none of that time counts against them.
    fn restart_replay_clocks(&self, now: Instant) {
        let mut replay = self.replay.lock();
        let replay = &mut *replay;
        replay.armed_at = Some(now);
        for (node, owing) in &mut replay.owing {
            replay.first_seen.insert(*node, now);
            owing.absent_since = Some(now);
        }
    }

    /// Wait until the guard's hold is off: at once where it is not on.
    pub async fn guard_released(&self) {
        // Subscribed before the hold is read, so that a release between the two is seen.
        let mut changed = self.changes.subscribe();
        while self.held_by_guard() {
            if changed.changed().await.is_err() {
                return;
            }
        }
    }

    /// Whether the guard's hold is on.
    pub fn held_by_guard(&self) -> bool {
        self.guard_hold.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Keep what the guard's last round waits on, for `/readyz` to say while the hold is on.
    pub(crate) fn note_guard_waits(&self, waits: GuardWaits) {
        *self.guard_waits.lock() = Some(waits);
    }

    /// What the guard is waiting on, while it holds this member and a round has decided nothing.
    pub fn guard_waits(&self) -> Option<GuardWaits> {
        self.held_by_guard().then(|| self.guard_waits.lock().clone()).flatten()
    }

    /// Whether this member does no owner work: the guard holds it, or its marker is set, the wait
    /// run out or not (ADR-202), or it knows that it lacks something and is not marked yet (ADR-311).
    pub fn holds_owner_work(&self) -> bool {
        self.held_by_guard() || self.is_set() || self.left_a_snapshot()
    }

    /// Whether this member left a snapshot that a peer sent it to for a later contact, within the wait (ADR-311): it lacks
    /// what the peer has, though it is not marked.
    fn left_a_snapshot(&self) -> bool {
        self.left_a_snapshot_at.lock().is_some_and(|at| at.elapsed() <= self.wait)
    }

    /// This member left a snapshot for a later contact at `at`, or with `None` takes one now.
    pub(crate) fn note_a_snapshot_left(&self, at: Option<Instant>) {
        *self.left_a_snapshot_at.lock() = at;
    }

    /// Whether client requests are refused: the guard holds the member, or the marker is set and
    /// the bound has not run out.
    pub fn gated(&self, now: Instant) -> bool {
        self.held_by_guard() || (self.is_set() && !self.unknown(now))
    }

    /// What a refusal, the response header and the topology call this member's state at `now`:
    /// [`GUARD_HOLD_LABEL`] while the guard holds it, else the marker's [`Self::state_label`], and
    /// nothing for a member that is neither held nor marked.
    pub fn refusal_label(&self, now: Instant) -> Option<&'static str> {
        if self.held_by_guard() {
            return Some(GUARD_HOLD_LABEL);
        }
        self.is_set().then(|| self.state_label(now))
    }

    /// Why the member serves as `unknown` at `now`, when it does.
    /// When more than one cause holds it is the owed replay, then the stalled
    /// pull: under either latch a peer that is ahead does not gate it again.
    pub fn unknown_because(&self, now: Instant) -> Option<UnknownCause> {
        if !self.is_set() || self.own_flag.load(Relaxed) || self.page_moving.load(Relaxed) {
            None
        } else if self.owed_open.load(Relaxed) {
            Some(UnknownCause::OwedReplay)
        } else if self.stall_open.load(Relaxed) {
            Some(UnknownCause::StalledSnapshot)
        } else if self.no_counting_peer(now) {
            Some(UnknownCause::NoCountingPeer)
        } else {
            None
        }
    }

    /// The stalled pulls the `unknown (stalled_snapshot)` state stands on, as of the last
    /// judgement.
    pub fn stalled_pulls(&self) -> Vec<StalledPull> {
        if !self.stall_open.load(Relaxed) {
            return Vec::new();
        }
        self.latched_stalled.lock().clone()
    }

    /// The members that owe the replay of this member's own origin, sorted:
    /// every one, inside its hold or past it. While the owed latch is open
    /// (`unknown_because` is `owed_replay`) it is the set as of the tick that
    /// held or last judged the latch, which is never empty; a member that
    /// answers in between is dropped from it, and the latch with it, at the next
    /// tick. Otherwise it is the set as it stands.
    pub fn owed_members(&self) -> Vec<NodeId> {
        let replay = self.replay.lock();
        if self.owed_open.load(Relaxed) {
            return replay.latched_owed.clone();
        }
        replay.owing.keys().copied().collect()
    }

    /// Whether the owed hold and `unknown (owed)` pass this member by: its marker
    /// is `seeded_empty`, written by this run because this run created the store,
    /// and no floor file was there before this run armed the replay. Such a
    /// member has no history of its own origin from before this run to have lost.
    fn exempt(&self) -> bool {
        self.reason() == Some(CatchUpReason::SeededEmpty)
            && self.created_this_run.load(Relaxed)
            && !self.replay.lock().floor_existed
    }

    /// One-hot label for `kimmy_catching_up{reason}`: `none`, `seeded_empty`,
    /// `restored`, `snapshot` or `unknown` by the marker, and [`GUARD_HOLD_LABEL`] while the
    /// guard holds the member, whatever its marker says.
    pub fn state_label(&self, now: Instant) -> &'static str {
        STATES[self.state_slot(now)]
    }

    /// The index of [`Self::state_label`] in [`STATES`].
    pub fn state_slot(&self, now: Instant) -> usize {
        if self.held_by_guard() {
            slot_of(GUARD_HOLD_LABEL)
        } else if !self.is_set() {
            0
        } else if self.unknown(now) {
            slot_of("unknown")
        } else {
            self.reason().map_or(0, |reason| 1 + reason as usize)
        }
    }

    /// Set the marker, unless one is already set. A stronger reason replaces a
    /// weaker one (`restored` over `snapshot` over `seeded_empty`), since it
    /// clears by fewer rules. **Written atomically** (temp file, fsync, rename,
    /// directory fsync) before it is believed.
    pub fn mark(&self, reason: CatchUpReason) -> std::io::Result<()> {
        self.mark_at(reason, Instant::now())
    }

    /// [`Self::mark`], judged at `now`.
    ///
    /// **It gates the member again on new evidence**, whichever state it reads
    /// (ADR-212): a stronger reason; a `restored` mark that names no peer (an
    /// unattributed proof of loss); or the first `snapshot` mark since the marker
    /// was set (a snapshot that has started is knowledge). Gating resets the wait
    /// and the owed latch and wakes what waits on the gate if it was open. The
    /// file is rewritten only for a stronger reason; a mark that is new evidence
    /// also writes the marker back if its file is gone, or if the last write of it
    /// failed. Anything else does nothing.
    pub fn mark_at(&self, reason: CatchUpReason, now: Instant) -> std::io::Result<()> {
        self.mark_with(reason, None, None, false, now)
    }

    /// The `snapshot` mark made again where a mark's write failed with no marker
    /// held. A whole-database pull marks at its ask only as it begins, so without
    /// this one failed write would leave a member that holds such a pull unmarked
    /// until a page of it arrived. Nothing otherwise: a clear forgets the failed
    /// write, the operator's among them, so this never undoes one.
    pub(crate) fn mark_again_if_unwritten(&self, now: Instant) -> std::io::Result<()> {
        self.mark_with(CatchUpReason::Snapshot, None, None, true, now)
    }

    /// The replay against `peer` proved entries of this member's own origin
    /// lost, the highest of them at `lost_max`: mark the member for `reason`.
    ///
    /// New evidence is a stronger reason, or entries not already proven by that
    /// peer: `lost_max` above the highest stamp its replay has proven lost in
    /// this run. A peer's replay reads its pages in stamp order, so a proof at or
    /// below that is the same entries again (the replay re-reads them every round
    /// while a collection they name is missing), and gating on it would close
    /// every change stream every tick.
    pub fn mark_proven(
        &self,
        reason: CatchUpReason,
        peer: NodeId,
        lost_max: kimmy_core::Hlc,
        now: Instant,
    ) -> std::io::Result<()> {
        self.mark_with(reason, None, Some((peer, lost_max)), false, now)
    }

    fn mark_with(
        &self,
        reason: CatchUpReason,
        by: Option<NodeId>,
        proof: Option<(NodeId, kimmy_core::Hlc)>,
        only_if_unwritten: bool,
        now: Instant,
    ) -> std::io::Result<()> {
        // One hold from the look at what is held to the end: a clear, or another mark,
        // comes wholly before this one or wholly after it.
        let mut state = self.state.lock();
        let noted = by.map_or(Ok(()), |peer| self.note_sent_by(&mut state, peer));
        let (marked, woke) = match noted {
            Ok(()) => self.mark_under(&mut state, reason, by, proof, only_if_unwritten, now),
            Err(e) => (Err(e), Woke::No),
        };
        drop(state);
        self.say_mark(woke);
        marked
    }

    /// What a mark made under the guard says, once the guard is let go.
    fn say_mark(&self, woke: Woke) {
        let (reason, regated) = match woke {
            Woke::No => return,
            Woke::Regated(reason) => (reason, true),
            Woke::Set(reason, regated) => (reason, regated),
        };
        info!(reason = reason.label(), regated, "the catching-up marker was set");
        self.changes.send_modify(|n| *n += 1);
    }

    /// Note in a held marker that `peer` sent this member to its snapshot, before anything of that snapshot is applied. A
    /// line more on the file as it stands: what is there may be stronger than what is held ([`Self::keep_on_disk`]).
    fn note_sent_by(&self, state: &mut State, peer: NodeId) -> std::io::Result<()> {
        let sent_by = |state: &State| state.marker.as_ref().and_then(|held| held.sent_by.clone());
        let Some(mut noted) = sent_by(state).filter(|noted| !noted.contains(&peer)) else {
            return Ok(());
        };
        match kimmy_storage::blocking(|| std::fs::read_to_string(&self.path)) {
            Ok(text) => {
                self.write_under(state, &format!("{}\n{}", text.trim_end(), sent_by_line(peer)))?;
            }
            // The operator's delete, which the next look at the file takes.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        // What this tick read is older.
        state.marks += 1;
        noted.insert(peer);
        if let Some(held) = &mut state.marker {
            held.sent_by = Some(noted);
        }
        Ok(())
    }

    /// [`Self::mark_with`] under the state guard the caller holds. `by` is the peer whose snapshot of the whole database
    /// the mark is for.
    fn mark_under(
        &self,
        state: &mut State,
        reason: CatchUpReason,
        by: Option<NodeId>,
        proof: Option<(NodeId, kimmy_core::Hlc)>,
        only_if_unwritten: bool,
        now: Instant,
    ) -> (std::io::Result<()>, Woke) {
        if only_if_unwritten && !(state.marker.is_none() && state.write_failed) {
            return (Ok(()), Woke::No);
        }
        let held = state.marker.clone();
        let had_marker = held.is_some();
        let stronger = held.as_ref().is_none_or(|held| reason.strength() > held.reason.strength());
        // Asked here and recorded only once the marker is known to be on disk: a mark
        // whose write failed must still be evidence when it is made again.
        let fresh = proof.filter(|(peer, lost_max)| {
            self.replay.lock().proven.get(peer).is_none_or(|proven| lost_max > proven)
        });
        let first_snapshot =
            reason == CatchUpReason::Snapshot && !self.snapshot_marked.load(Relaxed);
        let evidence = stronger
            || fresh.is_some()
            || first_snapshot
            || (proof.is_none() && reason == CatchUpReason::Restored);
        if !evidence {
            return (Ok(()), Woke::No);
        }
        // The operator's delete stands against a loss a peer has already shown in this run
        // (ADR-202, amended): with no marker held, a proof that is not new marks nothing, and is
        // no evidence. A mark with no proof, a new proof, and a clear by a rule since, mark.
        if held.is_none() && state.cleared_by_operator && proof.is_some() && fresh.is_none() {
            return (Ok(()), Woke::No);
        }
        // Ahead of any write: a rule judged on what was read before this mark is held
        // off even where the write fails.
        state.marks += 1;
        let was_open = self.unknown(now);
        match held {
            Some(held) if !stronger => {
                // The same marker, gated again: the latch drops and the wait restarts,
                // ahead of the write, so that a write that fails leaves the member gated.
                self.owed_open.store(false, Relaxed);
                self.stall_open.store(false, Relaxed);
                self.counting_ms.store(self.ms(now), Relaxed);
                let written = self.keep_on_disk(state, &held);
                if written.is_ok() {
                    self.remember_mark(reason, fresh);
                    state.park_owed = false;
                }
                // Said and woken whatever the write did: the member is gated, and its
                // retry will find it so.
                (written, if was_open { Woke::Regated(reason) } else { Woke::No })
            }
            held => {
                let marker = match held {
                    Some(mut held) => {
                        held.reason = reason;
                        held.sent_by = None;
                        held
                    }
                    None => Marker {
                        sent_by: by.map(|peer| BTreeSet::from([peer])),
                        ..Marker::new(reason)
                    },
                };
                if let Err(e) = self.write_under(state, &marker.render()) {
                    return (Err(e), Woke::No);
                }
                self.remember_mark(reason, fresh);
                state.park_owed = false;
                // A held marker gated again; a new one relies on the clear that
                // removed the last one having dropped the latch.
                if had_marker {
                    self.owed_open.store(false, Relaxed);
                }
                self.stall_open.store(false, Relaxed);
                #[cfg(test)]
                hooks::at(hooks::Point::BeforeInstall);
                self.install(state, marker, now);
                (Ok(()), Woke::Set(reason, was_open))
            }
        }
    }

    // -- a write of this member's own that is not in effect (ADR-212, amended) ----------------------------------------

    /// Whether the flag is up, for a row's premise.
    #[cfg(test)]
    pub(crate) fn own_flag_raised(&self) -> bool {
        self.own_flag.load(Relaxed)
    }

    /// Whether `page_moving` is up, for a row's premise.
    #[cfg(test)]
    pub(crate) fn page_moving_raised(&self) -> bool {
        self.page_moving.load(Relaxed)
    }

    /// The marker file's path, for test failure hooks.
    #[cfg(test)]
    pub(crate) fn marker_path(&self) -> &Path {
        &self.path
    }

    /// Raise the flag, under the state guard. The answer is whether a member that was serving is
    /// gated by it, which the caller wakes what waits on the gate for: **the one place the flag
    /// rises**, since a mark made after it reads the member as gated already and wakes nothing.
    fn raise_own_flag(&self, now: Instant) -> bool {
        let serving = !self.gated(now);
        self.own_flag.store(true, Relaxed);
        serving && self.gated(now)
    }

    /// A park of a write of this member's own has been made, or found at a start: raise the flag,
    /// owe the mark and make it, in one hold. A mark that cannot be written stays owed.
    pub fn park_made(&self, now: Instant) -> std::io::Result<()> {
        let mut state = self.state.lock();
        let gated_by_the_flag = self.raise_own_flag(now);
        state.park_owed = true;
        let (marked, woke) =
            self.mark_under(&mut state, CatchUpReason::Restored, None, None, false, now);
        drop(state);
        if gated_by_the_flag {
            self.changes.send_modify(|n| *n += 1);
        }
        self.say_mark(woke);
        marked
    }

    /// Make the mark a park is owed, where no marker is held. Made at each tick while the flag is
    /// up; never for a park whose mark reached the disk, which the operator's delete answers.
    pub(crate) fn mark_park_if_owed(&self, now: Instant) -> std::io::Result<()> {
        let mut state = self.state.lock();
        if !(state.park_owed && self.own_flag.load(Relaxed) && state.marker.is_none()) {
            return Ok(());
        }
        let (marked, woke) =
            self.mark_under(&mut state, CatchUpReason::Restored, None, None, false, now);
        drop(state);
        self.say_mark(woke);
        marked
    }

    /// Where a tick stands before it reads this member's parked writes, outside the guard.
    pub(crate) fn own_park_reading(&self) -> OwnParkReading {
        let state = self.state.lock();
        OwnParkReading { applies: state.applies, epoch: state.apply_epoch }
    }

    /// What a tick read of this member's own parked writes, and the settle it may then make, in one
    /// hold. A park read raises the flag (and, where the flag was down, no apply answered for it:
    /// the mark is owed). **Only here is the flag lowered:** where nothing is parked, and no replay
    /// apply was in progress at the read or has begun or ended since. A read that failed neither
    /// lowers nor settles.
    pub(crate) fn own_park_read(
        &self,
        reading: OwnParkReading,
        parked: Option<Vec<kimmy_core::Stamp>>,
        now: Instant,
    ) {
        let Some(parked) = parked else { return };
        let mut state = self.state.lock();
        let mut woken = false;
        if !parked.is_empty() || !self.behind.nothing_kept() {
            if !self.own_flag.load(Relaxed) {
                woken = self.raise_own_flag(now);
                // A park no apply answered for. A marker held that is on the disk answers for
                // it, and the operator's delete of it is honoured; with none, or one whose file
                // is gone or was not written, the mark is owed.
                let on_disk = state.marker.is_some()
                    && !state.write_failed
                    && kimmy_storage::blocking(|| self.path.exists());
                state.park_owed = !on_disk;
            }
            if let Some(lowest) = parked.iter().min() {
                state.own_event = Some(*lowest);
            }
            state.own_parked = parked;
        } else if reading.applies == 0 && state.applies == 0 && state.apply_epoch == reading.epoch {
            self.own_flag.store(false, Relaxed);
            state.park_owed = false;
            state.own_parked.clear();
            state.own_event = None;
            state.own_warned = None;
        } else {
            return;
        }
        let settled = self.settle_under(&state);
        drop(state);
        if woken {
            self.changes.send_modify(|n| *n += 1);
        }
        self.say_settled(settled);
    }

    /// Take a replay apply into account: no rule clears the member and the replay does not settle
    /// while the answer is held. With `needs_armed`, nothing where the replay is no longer armed,
    /// looked at in the same hold, so that a page that finds the replay over applies nothing.
    pub(crate) fn replay_applying(&self, needs_armed: bool) -> Option<ReplayApplying<'_>> {
        let mut state = self.state.lock();
        if needs_armed && !self.replay.lock().armed {
            return None;
        }
        state.applies += 1;
        state.apply_epoch += 1;
        Some(ReplayApplying { catch_up: self })
    }

    /// A whole-database pull from `peer` begins: the `snapshot` mark, and since a moving
    /// pull exists from this moment, the stall latch closed at its ask.
    pub(crate) fn pull_begins(&self, peer: NodeId, now: Instant) -> std::io::Result<()> {
        let marked = self.mark_with(CatchUpReason::Snapshot, Some(peer), None, false, now);
        let state = self.state.lock();
        let closed = self.stall_open.swap(false, Relaxed);
        drop(state);
        if closed && self.gated(now) {
            self.changes.send_modify(|n| *n += 1);
        }
        marked
    }

    /// This member has had `peer`'s snapshot whole, and holds what `peer` held when it sent it there.
    pub(crate) fn pull_ended(&self, peer: NodeId) {
        let mut state = self.state.lock();
        let Some(held) = &mut state.marker else { return };
        if !held.sent_by.as_mut().is_some_and(|sent_by| sent_by.remove(&peer)) {
            return;
        }
        let text = held.render();
        // A file that still names the peer only holds the member longer, so nothing is written over one that the operator
        // has removed, or one that may be stronger than what is held.
        if state.write_failed || !kimmy_storage::blocking(|| self.path.exists()) {
            return;
        }
        if let Err(e) = kimmy_storage::blocking(|| write_atomic(&self.path, &text)) {
            warn!(error = %e, "could not record in the catching-up marker that a snapshot is whole");
        }
    }

    /// A page of a whole-database pull from `peer` has arrived and is about to be applied: the
    /// `snapshot` mark, the gate closed against the stall latch, and `page_moving`
    /// raised so the member is gated whatever it was serving as. What it gives back
    /// takes the second step when it is dropped, with what [`ArrivingPage::end`] was
    /// told, so that no way out of the apply leaves the step out. The caller applies
    /// the page with no await between the two.
    pub(crate) fn page_arrives(
        self: &Arc<Self>,
        peer: NodeId,
        now: Instant,
    ) -> (ArrivingPage, std::io::Result<()>) {
        let was_open = !self.gated(now);
        let marked = self.mark_with(CatchUpReason::Snapshot, Some(peer), None, false, now);
        let state = self.state.lock();
        let closed_latch = self.stall_open.swap(false, Relaxed);
        let raised_page_moving = state.marker.is_some() && !self.page_moving.swap(true, Relaxed);
        let marks = state.marks;
        drop(state);
        let arriving = ArrivingPage {
            catch_up: Arc::clone(self),
            now,
            was_open,
            closed_latch,
            raised_page_moving,
            marks,
            end: PageEnd::LandedNothing,
        };
        (arriving, marked)
    }

    /// The second step of [`Self::page_arrives`].
    fn page_ended(&self, arrived: &ArrivingPage) {
        let state = self.state.lock();
        // Put back only for a page that landed nothing for a reason not this
        // member's own, and only where no mark that was evidence came between.
        if arrived.end == PageEnd::LandedNothing
            && state.marks == arrived.marks
            && state.marker.is_some()
        {
            if arrived.closed_latch {
                self.stall_open.store(true, Relaxed);
            }
            if arrived.raised_page_moving {
                self.page_moving.store(false, Relaxed);
            }
        }
        drop(state);
        // Said by the two ends: a member that served before the page and does not
        // after it wakes what waits on the gate, whatever closed it.
        if arrived.was_open && self.gated(arrived.now) {
            self.changes.send_modify(|n| *n += 1);
        }
    }

    /// Keep what a mark is remembered by: the proof, so that the same one again is not
    /// evidence, and that a snapshot has been counted.
    fn remember_mark(&self, reason: CatchUpReason, proof: Option<(NodeId, kimmy_core::Hlc)>) {
        if let Some((peer, lost_max)) = proof {
            self.replay.lock().proven.insert(peer, lost_max);
        }
        if reason == CatchUpReason::Snapshot {
            self.snapshot_marked.store(true, Relaxed);
        }
    }

    /// Write the marker file with `text`, under the state guard, noting whether the
    /// write failed.
    fn write_under(&self, state: &mut State, text: &str) -> std::io::Result<()> {
        #[cfg(test)]
        if hooks::take_write_failure(&self.path) {
            state.write_failed = true;
            return Err(std::io::Error::other("a marker write made to fail"));
        }
        let written = kimmy_storage::blocking(|| write_atomic(&self.path, text));
        state.write_failed = written.is_err();
        written
    }

    /// See that the held marker is on disk, under the state guard. Nothing is written
    /// while the file is there and the last write of it succeeded. A file that is gone
    /// gets the held marker. One that is there after a write that failed is written
    /// again as it reads: the failure may have come after the rename, which then may not
    /// last, and what was renamed may be stronger than what is held.
    fn keep_on_disk(&self, state: &mut State, held: &Marker) -> std::io::Result<()> {
        let there = kimmy_storage::blocking(|| self.path.exists());
        if there && !state.write_failed {
            return Ok(());
        }
        let text = if there {
            kimmy_storage::blocking(|| std::fs::read_to_string(&self.path))?
        } else {
            held.render()
        };
        self.write_under(state, &text)
    }

    /// Settle this member's marker as its guard's pass says (ADR-274), before the guard's hold is
    /// let go, and give the names the pass carries to the start-race guard.
    ///
    /// **Alone** (no member of another node answered, none is listed by one that did anywhere but
    /// where this host is, and every seed is this host or this node), there is nobody to catch up
    /// from: the marker is discarded, and set again at the first handshake with another node,
    /// before that contact goes on. **Not alone**, a restored epoch is behind until it has caught
    /// up: it keeps its marker, and is given one where it has none (a restore that stopped before
    /// it wrote it). The names are recorded in the replay floor file, if there is one, so that a
    /// later run awaits them too. An error says the marker or those names could not be written,
    /// and the member must stay held.
    pub fn at_guard_pass(
        self: &Arc<Self>,
        engine: &kimmy_storage::Engine,
        at_pass: &crate::guard_rounds::AtPass,
    ) -> std::io::Result<()> {
        if at_pass.alone {
            let again = Arc::clone(self);
            engine.before_first_met_a_peer(move || {
                let marked = again.mark(CatchUpReason::Restored);
                if let Err(e) = &marked {
                    warn!(
                        error = %e,
                        "this restore was alone when it passed its guard and has now met another \
                         node, and the catching-up marker cannot be written; it is tried again at \
                         the next contact"
                    );
                }
                marked.is_ok()
            });
            self.clear_when_alone();
        } else if !self.is_set() {
            self.mark(CatchUpReason::Restored)?;
        }
        // The names go into the replay floor file as well: this run's memory is all that holds
        // them otherwise, and the start after it runs no guard once a peer has been met.
        let record = {
            let mut replay = self.replay.lock();
            replay.origins.extend(at_pass.names.iter().copied());
            replay.pass_names.extend(at_pass.names.iter().copied());
            (replay.armed && !at_pass.names.is_empty())
                .then(|| (replay.floor, replay.recorded_owed.clone(), replay.pass_names.clone()))
        };
        if let Some((floor, owed, names)) = record {
            self.rewrite_replay_floor(floor, &owed, &names)?;
        }
        Ok(())
    }

    /// The members the start-race guard waits to see before a clear: every origin a reached
    /// peer's vectors named in this run, and every node a guard's pass named.
    pub fn awaited_members(&self) -> BTreeSet<NodeId> {
        self.replay.lock().origins.clone()
    }

    /// Remove the marker: `how` says which rule cleared it.
    pub fn clear(&self, how: &str) {
        self.clear_under(self.state.lock(), true, false, how);
    }

    /// The clear of a guard that passed alone. It is no clear rule while a write of this member's
    /// own is not in effect, or a replay apply is in progress: the looks and the clear are one
    /// hold.
    fn clear_when_alone(&self) {
        let state = self.state.lock();
        if state.marker.is_none() || self.own_flag.load(Relaxed) || state.applies > 0 {
            return;
        }
        info!(
            "no member of another node answered the guard or was listed to it, and every seed is \
             this host or this node: there is nobody to catch up from"
        );
        self.clear_under(state, true, false, "alone at the guard's pass");
    }

    /// Every clear, in one hold from the take to the last flag, under the guard it is
    /// handed: the memory, the file where `remove_file` says so (the operator's clear
    /// found it gone, and removes nothing), and the flags. A caller that decides to
    /// clear decides under the same guard, so that no mark comes between.
    fn clear_under(
        &self,
        mut state: parking_lot::MutexGuard<'_, State>,
        remove_file: bool,
        by_operator: bool,
        how: &str,
    ) {
        if state.marker.take().is_none() {
            return;
        }
        state.cleared_by_operator = by_operator;
        // Nothing is owed a write once a marker is cleared.
        state.write_failed = false;
        state.reached.clear();
        state.warned = None;
        state.stall_warned = None;
        #[cfg(test)]
        hooks::at(hooks::Point::BeforeRemoval);
        if remove_file {
            kimmy_storage::blocking(|| {
                if let Err(e) = std::fs::remove_file(&self.path) {
                    if e.kind() != std::io::ErrorKind::NotFound {
                        warn!(error = %e, "could not remove the catching-up marker file");
                    }
                } else if let Some(dir) = self.path.parent()
                    && let Err(e) = std::fs::File::open(dir).and_then(|d| d.sync_all())
                {
                    warn!(error = %e, "could not sync the data directory after removing the marker");
                }
            });
        }
        #[cfg(test)]
        hooks::at(hooks::Point::BeforeFlags);
        self.set.store(false, Relaxed);
        self.reason.store(0, Relaxed);
        // By any rule, the operator's included: a later mark must not inherit an
        // open latch, nor a snapshot already counted, nor a moving-page hold.
        self.owed_open.store(false, Relaxed);
        self.stall_open.store(false, Relaxed);
        self.snapshot_marked.store(false, Relaxed);
        self.page_moving.store(false, Relaxed);
        drop(state);
        info!(how, "the catching-up marker was cleared");
        self.abandon_gate.send_modify(|n| *n += 1);
    }

    /// The operator's clear: deleting the file takes effect live. Called every
    /// tick, and by the gate's refresh, so it is not a start-time check.
    pub fn refresh(&self) {
        if !self.is_set() || kimmy_storage::blocking(|| self.path.exists()) {
            return;
        }
        let state = self.state.lock();
        // Looked at again under the guard: a mark made since the look above has put
        // the file back.
        if kimmy_storage::blocking(|| self.path.exists()) {
            return;
        }
        #[cfg(test)]
        hooks::at(hooks::Point::RefreshBeforeClear);
        self.clear_under(state, false, true, "the operator (the file was deleted)");
    }

    /// Remove the marker file and forget the marker, when this member has nobody
    /// else to catch up from (clustering is off, or its seeds name only itself): a
    /// file left by a restore, or by a node that left a cluster, must not gate a
    /// standalone one for ever.
    pub fn discard_when_standalone(&self) {
        if self.is_set() {
            info!("this member has no peers, so the catching-up marker is discarded");
            self.clear("no peers");
        }
    }

    /// Arm the replay of this member's own origin for this run (ADR-202): a clustered
    /// member asks each peer it reaches, once, what that peer holds of this
    /// member's origin above the floor. Called right after the store is opened,
    /// before this run writes anything, with the own-origin position the store
    /// had.
    ///
    /// **The floor is persisted** (`kimmy.replay-floor`): the lower of what an
    /// earlier start left and `at_open`. A start that writes (a topology record,
    /// client writes) and stops before it reaches a peer would otherwise open the
    /// next time with a position past the entries it lost, and find nothing to
    /// read back. The file is removed only when a sync round of this member's own
    /// has succeeded and every member that can answer has answered
    /// ([`Self::replay_settle`]). Until a run does both, the floor does not move
    /// but with the retention, so each start asks every peer again from it.
    ///
    /// The floor is **clamped to what the peers can still serve**: no older than
    /// `now − retention`, since entries below the oplog horizon cannot be read
    /// back by any replay (the snapshot brings them). Without the clamp a floor a
    /// member held for longer than the retention would be older than every peer's
    /// horizon, be answered `BeyondHorizon`, and never see a newer loss.
    ///
    /// A floor file that cannot be read counts as the lowest floor, and a floor
    /// that cannot be written is an error, as the marker's is.
    pub fn arm_replay(
        &self,
        at_open: kimmy_core::Hlc,
        retention: Option<Duration>,
    ) -> std::io::Result<()> {
        self.arm_replay_at(at_open, retention, Instant::now())
    }

    /// [`Self::arm_replay`], armed at `now`.
    ///
    /// The members the last run's file names as owing (`owed =` lines, ADR-212)
    /// owe again, as absent from `now` and first seen at `now`: a member that was
    /// down while this one restarted is still waited on for the dwell, and holds
    /// a marked member's clear for the wait. A guard's release starts both again
    /// ([`Self::release_guard_hold`]). The names of a guard's pass it kept
    /// (`named =` lines, ADR-274) are awaited again. A rewrite of the floor here
    /// carries both kinds of line.
    pub fn arm_replay_at(
        &self,
        at_open: kimmy_core::Hlc,
        retention: Option<Duration>,
        now: Instant,
    ) -> std::io::Result<()> {
        let file = self.replay_floor_path();
        let read = kimmy_storage::blocking(|| read_replay_floor_file(&file));
        let existing = read.as_ref().map(|(floor, ..)| *floor);
        let (loaded, named): (BTreeSet<NodeId>, BTreeSet<NodeId>) = read
            .map(|(_, owed, named)| (owed.into_iter().collect(), named.into_iter().collect()))
            .unwrap_or_default();
        let lowest = existing.map_or(at_open, |held| held.min(at_open));
        let floor = lowest.max(oldest_readable(retention));
        if existing != Some(floor) {
            kimmy_storage::blocking(|| write_replay_floor_with(&file, floor, &loaded, &named))?;
        }
        let mut replay = self.replay.lock();
        replay.origins.extend(named.iter().copied());
        replay.pass_names = named;
        replay.armed = true;
        self.replay_decided.store(true, Relaxed);
        replay.floor = floor;
        replay.floor_unclamped = lowest;
        replay.floor_existed = existing.is_some();
        replay.retention = retention;
        replay.armed_at = Some(now);
        for id in &loaded {
            replay.first_seen.insert(*id, now);
            replay.owing.insert(*id, Owing { absent_since: Some(now), ..Owing::default() });
        }
        replay.recorded_owed = loaded;
        replay.loss_reported.clear();
        replay.progress.clear();
        replay.stopped_behind.clear();
        replay.horizon_since.clear();
        replay.horizon_due_at.clear();
        replay.horizon_strikes.clear();
        replay.nobody_read_said = false;
        self.behind.clear();
        Ok(())
    }

    /// Whether the replay is armed and not yet settled.
    pub fn replay_armed(&self) -> bool {
        self.replay.lock().armed
    }

    /// Peers currently owing replay of this member's own origin, or `None` when a replay floor
    /// file exists on disk that `arm_replay` has not loaded yet.
    pub fn replay_owing_peers(&self) -> Option<BTreeSet<NodeId>> {
        let replay = self.replay.lock();
        if replay.armed_at.is_some() {
            return Some(replay.owing.keys().copied().collect());
        }
        drop(replay);
        if self.replay_floor_path().exists() { None } else { Some(BTreeSet::new()) }
    }

    /// The persisted floor, as clamped at arm time.
    pub fn replay_floor(&self) -> kimmy_core::Hlc {
        self.replay.lock().floor
    }

    /// Where the replay against `peer` goes on from: the floor, or further if an
    /// earlier round got further, and never older than the oplog the peers keep
    /// (which moves on as the run does: a peer that answered `BeyondHorizon` is
    /// asked from a later position next round).
    ///
    /// A full stamp of this member, `me`, and the replay asks for what is strictly after it:
    /// the floor `H` is [`replay_after`]`(H, me)`, past every entry of `me` at `H` in every
    /// epoch, and a cursor is the last entry read, so an entry of another epoch at the same HLC
    /// is still after it.
    pub fn replay_from(&self, peer: NodeId, me: NodeId) -> kimmy_core::Stamp {
        self.replay.lock().asks_from(peer, me)
    }

    /// `peer` answered the replay `BeyondHorizon` at `now`: it cannot tell what it
    /// holds of this member's origin from where the replay asks, so the replay is
    /// **not** answered and is asked again next round. Once the peer has refused for
    /// the whole wait, the peer **stays owing** and a whole-database pull from it is
    /// planned to answer the replay.
    pub fn replay_beyond_horizon(&self, peer: NodeId, now: Instant) -> Horizon {
        // A peer that refuses can no longer be asked for what it read behind a parked write: what
        // it vouched for is taken back (ADR-148, amended).
        self.behind.drop_range(peer);
        let mut replay = self.replay.lock();
        if replay.answered.contains(&peer) {
            return Horizon::Again;
        }
        let since = *replay.horizon_since.entry(peer).or_insert(now);
        if now.saturating_duration_since(since) >= self.wait {
            let was_new = !replay.horizon_due_at.contains_key(&peer);
            let due_at = since.checked_add(self.wait).unwrap_or(now).min(now);
            replay.horizon_due_at.entry(peer).or_insert(due_at);
            replay.horizon_reported.insert(peer);
            return if was_new { Horizon::PlanStatePull } else { Horizon::Again };
        }
        if replay.horizon_reported.insert(peer) { Horizon::First } else { Horizon::Again }
    }

    /// Advance every refusing peer's horizon wait against `now` on a tick (so a peer
    /// that refused on an inbound contact and sends no further refusal still becomes due
    /// once the wait elapses), and return the peers whose replay-beyond-horizon state pull
    /// is currently due along with the instant each wait ran out.
    pub fn advance_horizon_waits(&self, now: Instant) -> BTreeMap<NodeId, Instant> {
        let mut replay = self.replay.lock();
        if !replay.armed {
            replay.horizon_due_at.clear();
            return BTreeMap::new();
        }
        let wait = self.wait;
        let mut newly_due = Vec::new();
        for (&peer, &since) in &replay.horizon_since {
            if !replay.answered.contains(&peer)
                && now.saturating_duration_since(since) >= wait
                && !replay.horizon_due_at.contains_key(&peer)
            {
                let due_at = since.checked_add(wait).unwrap_or(now).min(now);
                newly_due.push((peer, due_at));
            }
        }
        for (peer, due_at) in newly_due {
            replay.horizon_due_at.insert(peer, due_at);
        }
        let answered = replay.answered.clone();
        let since = replay.horizon_since.clone();
        replay
            .horizon_due_at
            .retain(|peer, _| !answered.contains(peer) && since.contains_key(peer));
        replay.horizon_due_at.clone()
    }

    /// The instant `peer`'s horizon wait ran out and its whole-database pull fell due,
    /// if the replay is armed and `peer` has not answered yet.
    pub fn replay_horizon_due_at(&self, peer: NodeId) -> Option<Instant> {
        let replay = self.replay.lock();
        if !replay.armed || replay.answered.contains(&peer) {
            return None;
        }
        replay.horizon_due_at.get(&peer).copied()
    }

    /// A whole-database pull from `peer` completed whose first page was asked at
    /// `first_page_asked_at`: answers `peer`'s refused replay iff the pull's first page
    /// was asked at or after the instant `peer`'s horizon wait ran out.
    pub fn replay_answered_by_whole_pull(
        &self,
        peer: NodeId,
        first_page_asked_at: Instant,
    ) -> bool {
        let mut replay = self.replay.lock();
        if !replay.armed || replay.answered.contains(&peer) {
            return false;
        }
        let Some(&due_at) = replay.horizon_due_at.get(&peer) else {
            return false;
        };
        if first_page_asked_at < due_at {
            return false;
        }
        replay.answered_by(peer);
        true
    }

    /// Record one H-counted whole-database pull failure against `peer` in this armed
    /// episode. On the third strike, gives up on `peer` (marks it answered) and logs
    /// one warning naming `peer` and `cause`, returning `true`.
    pub fn record_horizon_strike(&self, peer: NodeId, cause: &str) -> bool {
        let mut replay = self.replay.lock();
        if !replay.armed || replay.answered.contains(&peer) {
            return false;
        }
        let strikes = replay.horizon_strikes.entry(peer).or_insert(0);
        *strikes = strikes.saturating_add(1);
        let count = *strikes;
        if count >= REPLAY_HORIZON_MAX_STRIKES {
            replay.answered_by(peer);
            warn!(
                %peer,
                strikes = count,
                cause,
                "three whole-database pulls from this peer failed while answering a refused \
                 replay; giving up on this peer's replay — what only this peer holds of this \
                 member's origin will not be read back from it"
            );
            return true;
        }
        false
    }

    /// Give up on `peer` after no dialled round asked the first page of its planned
    /// replay-beyond-horizon pull within one catch-up wait of guard-allowed time: marks
    /// `peer` answered and logs one warning naming `peer` and the residual.
    pub fn give_up_horizon_unstarted(&self, peer: NodeId) -> bool {
        let mut replay = self.replay.lock();
        if !replay.armed || replay.answered.contains(&peer) {
            return false;
        }
        replay.answered_by(peer);
        warn!(
            %peer,
            "no dialled round started a whole-database pull from this peer within a catch-up \
             wait of its refused replay falling due; giving up on this peer's replay — what \
             only this peer holds of this member's origin will not be read back from it"
        );
        true
    }

    /// Current in-memory strike count for `peer` in this armed episode.
    #[cfg(test)]
    pub(crate) fn horizon_strikes_for_test(&self, peer: NodeId) -> u32 {
        self.replay.lock().horizon_strikes.get(&peer).copied().unwrap_or(0)
    }

    /// Whether a refusal of `peer`'s stands recorded as reported. A read: saying a refusal, as
    /// [`Self::replay_beyond_horizon`] does, also takes back what the peer had read.
    #[cfg(test)]
    pub(crate) fn replay_refusal_recorded(&self, peer: NodeId) -> bool {
        self.replay.lock().horizon_reported.contains(&peer)
    }

    /// The replay against `peer` has read and applied everything through `at`, a stamp of this
    /// member's own; it never moves back.
    pub fn replay_advanced(&self, peer: NodeId, at: kimmy_core::Stamp) {
        let mut replay = self.replay.lock();
        replay.horizon_since.remove(&peer);
        replay.horizon_due_at.remove(&peer);
        let cursor = replay.cursors.entry(peer).or_insert(at);
        *cursor = (*cursor).max(at);
    }

    /// Whether this is the first time in this armed episode that `peer` has shown
    /// writes this member lost: true once per peer, so that a replay of many pages
    /// is reported once and not once per page.
    pub fn replay_first_loss_from(&self, peer: NodeId) -> bool {
        self.replay.lock().loss_reported.insert(peer)
    }

    /// A replay this member asked `peer` for stopped on `at`, which stands behind
    /// an event this member holds parked.
    pub(crate) fn replay_stopped_behind_a_park(&self, peer: NodeId, at: kimmy_core::Stamp) {
        self.replay.lock().stopped_behind.insert(peer, at);
    }

    /// The entry [`Self::replay_stopped_behind_a_park`] kept for `peer`, taken.
    pub(crate) fn take_replay_stop_behind_a_park(&self, peer: NodeId) -> Option<kimmy_core::Stamp> {
        self.replay.lock().stopped_behind.remove(&peer)
    }

    /// One page of `peer`'s replay was applied, carrying `entries` of this member's
    /// own entries.
    pub fn replay_count_page(&self, peer: NodeId, entries: usize) {
        let mut replay = self.replay.lock();
        let seen = replay.progress.entry(peer).or_default();
        seen.0 += 1;
        seen.1 += entries as u64;
    }

    /// The pages and entries of `peer`'s replay since it began, taken (so the next
    /// episode counts afresh).
    pub fn replay_take_progress(&self, peer: NodeId) -> (u64, u64) {
        self.replay.lock().progress.remove(&peer).unwrap_or_default()
    }

    /// Whether `peer` has answered the replay this run.
    pub fn replay_answered(&self, peer: NodeId) -> bool {
        self.replay.lock().answered.contains(&peer)
    }

    /// `peer` has answered the replay: what it held of this member's origin has
    /// been read (and applied, if it was lost).
    pub fn replay_finished(&self, peer: NodeId) {
        self.replay.lock().answered_by(peer);
    }

    /// What a tick tells the replay (ADR-212), on every tick, before the replay is
    /// settled and the marker judged:
    ///
    /// - **the start-race guard**: the first contact of the run opens its window
    ///   (the wait), and within it the guard holds while an origin named in a
    ///   reached peer's vectors in this run has not been present in this run, or
    ///   while fewer members than `cluster.expected_members` are live (reached,
    ///   without membership), counting this one;
    /// - while the replay is armed, **the owed set**: a member present at this
    ///   tick (listed by SWIM, or reached) that has not answered owes it, and its
    ///   absence is reset; one absent counts its absence, which a move of its
    ///   address's SWIM generation since the last tick also resets; one absent for
    ///   the dwell without a break has left, and no longer owes. The floor file's
    ///   `owed =` lines are rewritten when the set's membership changes.
    pub fn replay_note_members(&self, tick: &ReplayTick<'_>) {
        let me = tick.me;
        let now = tick.now;
        let listed: BTreeMap<NodeId, std::net::SocketAddr> = tick
            .members
            .map(|members| members.entries().into_iter().map(|(addr, node)| (node, addr)).collect())
            .unwrap_or_default();
        let reached_now: BTreeSet<NodeId> =
            tick.reached.iter().map(|peer| peer.node).filter(|node| *node != me).collect();
        let mut present: BTreeSet<NodeId> =
            listed.keys().copied().filter(|node| *node != me).collect();
        present.extend(reached_now.iter().copied());
        // Members counted against `cluster.expected_members`, this one included.
        let counted = match tick.members {
            Some(_) => listed.keys().filter(|node| **node != me).count() + 1,
            None => {
                let mut lately = self.reached_within(now);
                lately.extend(reached_now.iter().copied());
                lately.remove(&me);
                lately.len() + 1
            }
        };
        let marked = self.is_set();
        let dwell = self.dwell();
        let mut replay = self.replay.lock();

        // The start-race guard.
        if !reached_now.is_empty() {
            replay.first_contact_at.get_or_insert(now);
        }
        for peer in tick.reached.iter().filter(|peer| peer.node != me) {
            replay.origins.extend(peer.servable.iter().map(|(origin, _)| origin.node));
            replay.origins.extend(peer.witnessed.iter().map(|(origin, _)| origin.node));
        }
        replay.origins.remove(&me);
        replay.present.extend(present.iter().copied());
        let in_window = replay
            .first_contact_at
            .is_some_and(|first| now.saturating_duration_since(first) < self.wait);
        let absent_origins: Vec<String> =
            replay.origins.difference(&replay.present).map(ToString::to_string).collect();
        let short_of = tick.expected_members.filter(|expected| counted < *expected);
        replay.guard_holds = in_window && (!absent_origins.is_empty() || short_of.is_some());
        if replay.guard_holds && marked && !replay.guard_warned {
            replay.guard_warned = true;
            warn!(
                absent_origins = ?absent_origins,
                expected_members = ?tick.expected_members,
                members = counted,
                window_secs = self.wait.as_secs(),
                "this member is catching up and holds its clear until the members its peers' \
                 vectors name have been seen, and cluster.expected_members are live, or until \
                 cluster.catch_up_wait_secs after its first contact: a member not yet listed \
                 may hold writes it lost"
            );
        }
        if !replay.armed {
            return;
        }

        // The owed set.
        for node in &present {
            replay.first_seen.entry(*node).or_insert(now);
            if replay.answered.contains(node) {
                continue;
            }
            let addr = listed.get(node).copied();
            let generation = addr.and_then(|addr| tick.members.and_then(|m| m.generation(&addr)));
            let owing = replay.owing.entry(*node).or_default();
            owing.absent_since = None;
            owing.listed = addr.is_some();
            if let Some(addr) = addr {
                owing.addr = Some(addr);
                owing.ever_listed = true;
                owing.generation = generation;
            }
        }
        let mut left = Vec::new();
        for (node, owing) in replay.owing.iter_mut().filter(|(node, _)| !present.contains(node)) {
            owing.listed = false;
            // SWIM brought it (back) up since the last tick, and it is down again:
            // it was not gone throughout.
            let generation =
                owing.addr.and_then(|addr| tick.members.and_then(|m| m.generation(&addr)));
            if generation != owing.generation {
                owing.generation = generation;
                owing.absent_since = Some(now);
                continue;
            }
            let since = *owing.absent_since.get_or_insert(now);
            let gone_for = now.saturating_duration_since(since);
            if gone_for >= dwell {
                left.push((*node, owing.clone(), gone_for));
            }
        }
        for (node, owing, gone_for) in left {
            replay.owing.remove(&node);
            warn!(
                peer = %node,
                address = %owing.addr.map(|addr| addr.to_string()).unwrap_or_default(),
                gone_for_secs = gone_for.as_secs(),
                dwell_secs = dwell.as_secs(),
                cause = if owing.ever_listed { "swim_down" } else { "unreached" },
                "a member that still owed the replay of this member's own origin has been gone \
                 from the cluster for longer than the dwell, so it is treated as having left and \
                 the replay against it is forfeited: writes this member lost that only it holds \
                 will not be read back"
            );
        }
        let answered = replay.answered.clone();
        replay.owing.retain(|node, _| !answered.contains(node));

        let past_hold: Vec<NodeId> = replay
            .owing
            .keys()
            .filter(|node| !replay.in_hold(node, self.wait, now))
            .copied()
            .collect();
        // Past the retention, the replay asks from the horizon.
        let horizon = oldest_readable(replay.retention);
        if !replay.retention_warned
            && replay.retention.is_some()
            && !past_hold.is_empty()
            && horizon > replay.floor_unclamped
        {
            replay.retention_warned = true;
            warn!(
                owed = ?replay.owed_ids(),
                floor = ?replay.floor_unclamped,
                horizon = ?horizon,
                retention_secs = replay.retention.map_or(0, |r| r.as_secs()),
                "the replay of this member's own origin can no longer read back writes older than \
                 storage.oplog_retention_secs: the members that still owe it will be asked only \
                 from the retention horizon, and writes this member lost before that are not \
                 recovered by the replay"
            );
        }
        // Not marked, and still owed past the hold: unprotected, and said so.
        if !marked
            && !past_hold.is_empty()
            && replay
                .unmarked_warned
                .is_none_or(|at| now.saturating_duration_since(at) >= WARN_EVERY)
        {
            replay.unmarked_warned = Some(now);
            warn!(
                owed = ?replay.owed_ids(),
                owed_addresses = ?replay.owed_addresses(),
                "the replay of this member's own origin is still owed by members the cluster \
                 lists live, past cluster.catch_up_wait_secs; this member is not marked, so it \
                 serves and does owner work from data that may lack writes they hold, and if \
                 one of them answers with writes this member lost it is marked restored again \
                 and refuses requests"
            );
        }

        // Kept armed only for want of a round of this member's own: nothing else holds the
        // settle. Said, once for a member that is not marked, and again every `WARN_EVERY` for one
        // that is: the periodic line of a marked member (`evaluate`) is not reached while the
        // replay is armed with no peer reached.
        if replay.first_contact_at.is_none()
            && !replay.answered.is_empty()
            && replay.owing.is_empty()
            && let Some(armed_at) = replay.armed_at
            && now.saturating_duration_since(armed_at) >= self.wait
            && replay
                .round_warned
                .is_none_or(|at| marked && now.saturating_duration_since(at) >= WARN_EVERY)
        {
            replay.round_warned = Some(now);
            let armed_for_secs = now.saturating_duration_since(armed_at).as_secs();
            if marked {
                warn!(
                    armed_for_secs,
                    "the replay of this member's own origin stays armed because no sync round of \
                     its own has succeeded since it started: the members that answered it did so \
                     on connections they opened, or in rounds of this member's that did not \
                     succeed. Its floor is kept, and each start asks every peer again from it. \
                     Restore this member's cluster connection to its peers. It also stays \
                     catching up: deleting the catching-up marker turns owner work back on from \
                     data that may lack writes it lost"
                );
            } else {
                warn!(
                    armed_for_secs,
                    "the replay of this member's own origin stays armed because no sync round of \
                     its own has succeeded since it started: the members that answered it did so \
                     on connections they opened, or in rounds of this member's that did not \
                     succeed. Its floor is kept, and each start asks every peer again from it. \
                     Restore this member's cluster connection to its peers"
                );
            }
        }

        // The floor file's `owed =` lines, when the set's membership changed.
        let owed: BTreeSet<NodeId> = replay.owing.keys().take(MAX_SEEN).copied().collect();
        if owed == replay.recorded_owed {
            return;
        }
        replay.recorded_owed = owed.clone();
        if replay.owing.len() > MAX_SEEN && !replay.owed_capped {
            replay.owed_capped = true;
            warn!(
                cap = MAX_SEEN,
                owing = replay.owing.len(),
                "more members owe the replay than the replay floor file records; the rest are \
                 kept in memory only, and a restart of this member forgets them"
            );
        }
        let (floor, names) = (replay.floor, replay.pass_names.clone());
        drop(replay);
        if let Err(e) = self.rewrite_replay_floor(floor, &owed, &names) {
            warn!(
                error = %e,
                "could not record the members that owe the replay in the replay floor file; \
                 they are kept in memory, and a restart of this member before the next \
                 successful write forgets them"
            );
        }
    }

    /// Rewrite the floor file that is there. Never over a file the operator has
    /// removed: recreating it would undo their forfeit of the replay at the next
    /// start.
    ///
    /// Its two callers do not run at once: the daemon starts the sync loop, whose
    /// ticks call one, only after the guard's pass, the other, has returned.
    fn rewrite_replay_floor(
        &self,
        floor: kimmy_core::Hlc,
        owed: &BTreeSet<NodeId>,
        names: &BTreeSet<NodeId>,
    ) -> std::io::Result<()> {
        let file = self.replay_floor_path();
        kimmy_storage::blocking(|| {
            if !file.exists() {
                return Ok(());
            }
            write_replay_floor_with(&file, floor, owed, names)
        })
    }

    /// Settle the replay when a sync round of this member's own has succeeded in
    /// the run, nobody owes it, at least one member has answered, and the
    /// start-race guard does not hold: the persisted floor is removed and the
    /// replay disarmed. Until then the floor stays, and every newly reached peer
    /// is asked once, even after the marker has cleared: after a start that kept
    /// its epoch the lost entries sit below this member's own vector, so no
    /// ordinary pull fetches them.
    ///
    /// **The round of its own** (a tick that reached a peer) comes first because
    /// the guard has nothing to judge from until one has: its window opens
    /// there. A replay answered on a connection a peer opened, or in a round
    /// that then failed or set a refused pull aside, answers for that peer and
    /// settles nothing. A member whose own rounds never succeed stays armed.
    pub fn replay_settle(&self) {
        let state = self.state.lock();
        let settled = self.settle_under(&state);
        drop(state);
        self.say_settled(settled);
    }

    /// [`Self::replay_settle`] under the state guard the caller holds, so that the look at the flag,
    /// the look at the applies in progress and the disarm are one hold. While a write of this
    /// member's own is not in effect it disarms nothing, and says once, where no member owes, that
    /// none of those that answered vouches for having read behind it.
    fn settle_under(&self, state: &State) -> Settled {
        let mut replay = self.replay.lock();
        if !replay.armed
            || replay.first_contact_at.is_none()
            || replay.answered.is_empty()
            || !replay.owing.is_empty()
            || replay.guard_holds
            || state.applies > 0
        {
            return Settled::Not;
        }
        if !self.own_flag.load(Relaxed) {
            replay.armed = false;
            replay.horizon_since.clear();
            replay.horizon_due_at.clear();
            replay.horizon_strikes.clear();
            return Settled::Done;
        }
        if replay.nobody_read_said {
            return Settled::Not;
        }
        let unread = state
            .own_parked
            .iter()
            .find(|at| !replay.answered.iter().any(|peer| self.behind.vouches(*peer, at)));
        let Some(event) = unread.copied() else {
            return Settled::Not;
        };
        replay.nobody_read_said = true;
        // Where the replay can read from now: its floor, which the retention moves on. Judged
        // and printed as one value.
        let floor = replay.floor.max(oldest_readable(replay.retention));
        Settled::NobodyRead {
            event,
            floor,
            floor_above: floor >= event.hlc,
            answered: replay.answered.iter().copied().collect(),
        }
    }

    /// What a settle says and does once the state guard is let go.
    fn say_settled(&self, settled: Settled) {
        match settled {
            Settled::Not => {}
            Settled::Done => {
                let file = self.replay_floor_path();
                kimmy_storage::blocking(|| remove_replay_floor(&file));
                info!(
                    "every member that can answer has answered the replay of this member's own \
                     origin"
                );
                self.abandon_gate.send_modify(|n| *n += 1);
            }
            Settled::NobodyRead { event, floor, floor_above, answered } => {
                // All of it in the message: the event, the floor, and who answered.
                let answered: Vec<String> = answered.iter().map(ToString::to_string).collect();
                let ends = if floor_above {
                    "The replay's floor is now above it: no replay can read from below it any more \
                     (retention), so only a whole-database pull from a member that holds what \
                     followed it can end this"
                } else {
                    "It takes effect through a member whose replay reads behind it, or through a \
                     whole-database pull from a member that holds what followed it"
                };
                warn!(
                    "a write of this member's own is held parked, and no member that has answered \
                     the replay vouches now for having read behind it (none has, or one that had \
                     has refused since): the write {event:?}, the replay's floor {floor:?}, the \
                     members that have answered: {answered:?}. {ends}"
                );
            }
        }
    }

    /// Forget the replay altogether, and its persisted floor: a member with
    /// clustering off has no peers to read anything back from.
    pub fn forget_replay(&self) {
        let file = self.replay_floor_path();
        {
            let mut replay = self.replay.lock();
            replay.armed = false;
            replay.owing.clear();
        }
        kimmy_storage::blocking(|| remove_replay_floor(&file));
        self.replay_decided.store(true, Relaxed);
        self.abandon_gate.send_modify(|n| *n += 1);
    }

    fn replay_floor_path(&self) -> PathBuf {
        self.path.parent().unwrap_or_else(|| Path::new(".")).join(REPLAY_FLOOR_FILE)
    }

    /// The peers reached by a successful contact within the wait, as of `now`.
    /// What stands in for the live set of a member without membership: a cursor
    /// for a peer not heard from within the wait cannot gate this member for ever.
    pub fn reached_within(&self, now: Instant) -> BTreeSet<NodeId> {
        self.state
            .lock()
            .reached
            .iter()
            .filter(|(_, (at, _))| now.saturating_duration_since(*at) <= self.wait)
            .map(|(node, _)| *node)
            .collect()
    }

    /// The marker as it stands, for a test or a topology answer.
    pub fn marker(&self) -> Option<Marker> {
        self.state.lock().marker.clone()
    }

    /// The line of a member held by a write of its own that is not in effect: all of it in the
    /// message. It is said under the state guard.
    fn say_own_park(&self, state: &State, stalled: &[StalledPull]) {
        let event =
            state.own_event.map_or_else(|| "none read yet".to_string(), |at| format!("{at:?}"));
        let holds = if state.own_parked.is_empty() {
            "released, with entries kept behind it not yet applied"
        } else {
            "held parked"
        };
        let owed = self.replay.lock().owed_ids();
        let pulls = stalled
            .iter()
            .map(|pull| format!("from {} ({} pages applied)", pull.peer, pull.pages))
            .collect::<Vec<_>>();
        warn!(
            "this member holds a write of its own that is not in effect, and stays gated until it \
             is: the write {event} is {holds}. Kept: {}. Members that owe the replay: {owed:?}. \
             Stalled whole-database pulls: {pulls:?}. Deleting the {FILE} file in the data \
             directory overrides this, and leaves owner work running over data that lacks what \
             followed the write",
            self.behind.describe_kept()
        );
    }

    /// Judge one tick (see the module documentation). Records the peers reached
    /// and the ids seen, resets the bound when a counting peer was reached,
    /// clears when a rule allows, and otherwise says at most every ten minutes,
    /// past the bound, that it is still set.
    pub fn evaluate(&self, tick: &Tick<'_>) -> Decision {
        if !self.is_set() {
            return Decision::NotSet;
        }
        // A contact with this member itself is no evidence about the cluster: a
        // seed that names it by an address it does not bind (a wildcard bind, a
        // loopback or a service address) dials it. The transport refuses such a
        // contact; this is the second line.
        if tick.reached.iter().any(|peer| peer.node == tick.me) {
            let others: Vec<Reached> =
                tick.reached.iter().filter(|peer| peer.node != tick.me).cloned().collect();
            return self.evaluate(&Tick { reached: &others, ..*tick });
        }
        self.track_unseen(tick);
        let mut state = self.state.lock();
        let Some(marker) = state.marker.clone() else { return Decision::NotSet };
        for peer in tick.reached {
            state.reached.insert(peer.node, (tick.now, peer.clone()));
        }
        // A peer not heard from for ten waits has left; its entry would only stay.
        let stale_after = self.wait.saturating_mul(10);
        state.reached.retain(|_, (at, _)| tick.now.saturating_duration_since(*at) <= stale_after);

        // Every id seen since the marker was set: members, contacts and the
        // origins named in any reached vector.
        let mut grown = marker.clone();
        let mut seen_now: BTreeSet<NodeId> = tick.reached.iter().map(|p| p.node).collect();
        if let Some(live) = tick.live {
            seen_now.extend(live.iter().copied());
        }
        for peer in tick.reached {
            seen_now.extend(peer.servable.iter().map(|(origin, _)| origin.node));
            seen_now.extend(peer.witnessed.iter().map(|(origin, _)| origin.node));
        }
        seen_now.remove(&tick.me);
        for id in seen_now {
            if grown.seen.contains(&id) {
                continue;
            }
            if grown.seen.len() >= MAX_SEEN {
                grown.overflowed = true;
                break;
            }
            grown.seen.insert(id);
        }
        // A peer whose snapshot this member no longer needs whole: it holds what that peer can serve now. Not on what was
        // read before the peer sent it there.
        if state.marks == tick.since.0
            && let Some(sent_by) = &mut grown.sent_by
        {
            for peer in tick.reached {
                if tick.mine_witnessed.covers(&peer.servable) {
                    sent_by.remove(&peer.node);
                }
            }
        }
        if grown != marker {
            // Rewritten only when it changed, and never over a file the operator
            // has just removed: recreating it would undo their clear.
            if !kimmy_storage::blocking(|| self.path.exists()) {
                #[cfg(test)]
                hooks::at(hooks::Point::DeleteBranchBeforeClear);
                self.clear_under(state, false, true, "the operator (the file was deleted)");
                return Decision::Cleared("operator");
            }
            if let Err(e) = kimmy_storage::blocking(|| write_atomic(&self.path, &grown.render())) {
                warn!(error = %e, "could not record the members seen in the catching-up marker");
            }
            if grown.overflowed && !marker.overflowed {
                warn!(
                    cap = MAX_SEEN,
                    "more than the cap of members have been seen since the catching-up marker \
                     was set; the mutual clear is refused, and the dominance clear and the \
                     operator clear still work"
                );
            }
            state.marker = Some(grown.clone());
        }
        let marker = grown;

        // A counting peer: reached, not itself catching up (a peer that has sent
        // no block counts), and not one that has lost data (it holds less of one of
        // its own origins than this member holds of it). Origin by origin: a peer
        // that lost an old epoch's tail and has written further under a new one
        // has still lost data, whatever its node's highest position. How far it
        // holds an origin is what it has witnessed of it: an entry of its own
        // origin that came back to it and that it took without keeping (a schema
        // change it judged history, or an entry that names no document; ADR-275
        // keeps only one that names a document) is witnessed and never appended,
        // so its servable position can stay below for good. The witnessed vector is at or
        // above the servable one by construction (ADR-054, the `Vectors` answer in
        // transport.rs), so the larger of the two is the witnessed one from a
        // current peer; taking it guards a peer that sent the servable one alone.
        let counts = |peer: &Reached| {
            !peer.facts.as_deref().is_some_and(|f| f.catching_up)
                && tick.mine_witnessed.iter().filter(|(origin, _)| origin.node == peer.node).all(
                    |(origin, hlc)| {
                        hlc <= peer.servable.get(origin).max(peer.witnessed.get(origin))
                    },
                )
        };
        // The latch drops when nothing is owed (ADR-212): the member is then
        // judged as any marked member is, and gated if no rule clears it.
        if self.owed_open.load(Relaxed) && self.replay.lock().owing.is_empty() {
            let was_open = self.unknown(tick.now);
            self.owed_open.store(false, Relaxed);
            if was_open && !self.unknown(tick.now) {
                self.changes.send_modify(|n| *n += 1);
            }
        }
        if self.owed_open.load(Relaxed) {
            let mut replay = self.replay.lock();
            replay.latched_owed = replay.owing.keys().copied().collect();
        }
        // The stall latch is open only while no held pull is moving and one is
        // stalled. Dropped here, ahead of every way out below.
        if self.stall_open.load(Relaxed) && (tick.snapshot_pending || tick.stalled.is_empty()) {
            let was_open = self.unknown(tick.now);
            self.stall_open.store(false, Relaxed);
            if was_open && !self.unknown(tick.now) {
                self.changes.send_modify(|n| *n += 1);
            }
        }
        if self.stall_open.load(Relaxed) {
            *self.latched_stalled.lock() = tick.stalled.to_vec();
        }
        // Reaching one this tick restarts the wait, and wakes what waits on the
        // gate only if that closes it: under the latch it stays open.
        if tick.reached.iter().any(counts) {
            let was_open = self.unknown(tick.now);
            self.counting_ms.store(self.ms(tick.now), Relaxed);
            if was_open && !self.unknown(tick.now) {
                self.changes.send_modify(|n| *n += 1);
            }
        }
        // A whole-database pull that had landed a page is no longer moving once no
        // held pull is pending. Lowered here, ahead of every way out below, after
        // `counting_ms` is updated so a counting peer reached on this tick does not
        // briefly expose `unknown` or wake streams that were already closed.
        if self.page_moving.load(Relaxed) && !tick.snapshot_pending {
            self.page_moving.store(false, Relaxed);
        }
        // While a write of this member's own holds it, a line every `WARN_EVERY`: ahead of every
        // way out below, since the world it is for, a holder that is gone, leaves at the first.
        if self.own_flag.load(Relaxed)
            && state
                .own_warned
                .is_none_or(|at| tick.now.saturating_duration_since(at) >= WARN_EVERY)
        {
            state.own_warned = Some(tick.now);
            self.say_own_park(&state, tick.stalled);
        }

        // Every peer reached in the window, by what its last successful contact
        // read (this tick's, for the ones this tick reached). A peer reached
        // earlier and in health back-off now is still a peer this member must
        // not be behind.
        let window: Vec<&Reached> = state
            .reached
            .values()
            .filter(|(at, _)| tick.now.saturating_duration_since(*at) <= self.wait)
            .map(|(_, peer)| peer)
            .collect();

        let armed = self.replay_armed();
        // Nobody reached in the window can say anything.
        if armed && window.is_empty() {
            #[cfg(test)]
            TEST_LEFT_WITH_NOBODY.with(|left| left.set(left.get() + 1));
            return Decision::Kept;
        }
        // The start-race guard (ADR-212): within its window, until the members the
        // peers' vectors name have been present and `expected_members` are live.
        if self.replay.lock().guard_holds {
            return Decision::Kept;
        }
        // The owed hold: a member that owes the replay (a peer reached in the
        // window that has not answered is one) holds the clear for the wait from
        // the later of the arming and its first being present.
        let exempt = self.exempt();
        let owed = armed && !exempt && !self.replay.lock().owing.is_empty();
        if owed {
            let replay = self.replay.lock();
            if replay.owing.keys().any(|node| replay.in_hold(node, self.wait, tick.now)) {
                return Decision::Kept;
            }
        }

        // Dominance: a contact this tick, and this member's witnessed vector
        // covers what every counting peer in the window serves, and no held
        // whole-database pull is moving.
        let counting: Vec<&&Reached> = window.iter().filter(|peer| counts(peer)).collect();
        let dominance = tick.reached.iter().any(counts)
            && !tick.snapshot_pending
            && counting.iter().all(|peer| tick.mine_witnessed.covers(&peer.servable));
        // The mutual clear, never for a restored member.
        let mutual = !dominance
            && marker.reason != CatchUpReason::Restored
            && !marker.overflowed
            && !tick.snapshot_pending
            && mutual_clear_holds(&marker, tick, &window, &state.reached, self.wait);
        // Its own standing (ADR-311): it was not catching up when it was sent to a snapshot, it has had every one it was
        // sent to, and it covers every peer in the window, whatever that says of itself. Only where nobody can judge it:
        // each member listed was reached in the window, and none counts.
        let nobody_counts = match tick.live {
            Some(live) => {
                let mut others = live.iter().filter(|id| **id != tick.me).peekable();
                others.peek().is_some()
                    && others.all(|id| window.iter().any(|peer| peer.node == *id && !counts(peer)))
            }
            None => self.no_counting_peer(tick.now),
        };
        let standing = !dominance
            && !tick.reached.is_empty()
            && !tick.snapshot_pending
            && marker.sent_by.as_ref().is_some_and(BTreeSet::is_empty)
            && nobody_counts
            && window.iter().all(|peer| tick.mine_witnessed.covers(&peer.servable));
        let rule = if dominance {
            Some(("dominance", "dominance"))
        } else if mutual {
            Some(("the mutual clear", "mutual"))
        } else if standing {
            Some((
                "its own standing: it was not catching up when it was sent to a snapshot, it has had every one, and it \
                 holds what every member does",
                "standing",
            ))
        } else {
            None
        };
        // No rule is applied in a tick during which new evidence arrived (ADR-202):
        // what the tick read may be older than the mark, so neither the clear nor the
        // latch stands on it. The next tick judges what it reads itself.
        // Nor while a write of this member's own is not in effect, or a replay apply is in
        // progress: its batch commits a park before the flag is raised for it.
        let rule = rule.filter(|_| {
            state.marks == tick.since.0 && !self.own_flag.load(Relaxed) && state.applies == 0
        });
        if let Some((how, name)) = rule {
            let stalled = !tick.stalled.is_empty();
            if !owed && !stalled {
                self.clear_under(state, true, false, how);
                return Decision::Cleared(name);
            }
            // A rule holds but for pulls that have stalled: serve as `unknown`,
            // marked and with owner work still off. Said below, as it opens.
            if stalled {
                *self.latched_stalled.lock() = tick.stalled.to_vec();
                if !self.stall_open.swap(true, Relaxed) {
                    state.stall_warned = None;
                }
            }
        }
        // Serving through the stall latch: said as it opens, and every ten minutes.
        if self.stall_open.load(Relaxed)
            && state
                .stall_warned
                .is_none_or(|at| tick.now.saturating_duration_since(at) >= WARN_EVERY)
        {
            state.stall_warned = Some(tick.now);
            let pulls: Vec<String> = self
                .latched_stalled
                .lock()
                .iter()
                .map(|pull| {
                    format!(
                        "{} ({} pages applied, not moved for {} s)",
                        pull.peer,
                        pull.pages,
                        pull.idle.as_secs()
                    )
                })
                .collect();
            warn!(
                reason = marker.reason.label(),
                stalled = ?pulls,
                "this member is catching up and serves as unknown: a whole-database snapshot \
                 pull from a member the cluster lists has stalled; it serves reads that may lack \
                 what the pull has not brought, and expires, embeds and delivers nothing. \
                 Restore the pull from that member; deleting the catching-up marker turns owner \
                 work back on while this member knows that a listed member is ahead of it, and a \
                 page of the pull that then arrives marks it again"
            );
        }
        if rule.is_some() && owed {
            // A rule holds, and every member that owes is past its hold: serve as
            // `unknown`, owner work still off, until each has answered or left.
            // The list first, so a reader that sees the latch sees who owes.
            {
                let mut replay = self.replay.lock();
                replay.latched_owed = replay.owing.keys().copied().collect();
            }
            if !self.owed_open.swap(true, Relaxed) {
                state.warned = Some(tick.now);
                let replay = self.replay.lock();
                warn!(
                    reason = marker.reason.label(),
                    owed = ?replay.owed_ids(),
                    owed_addresses = ?replay.owed_addresses(),
                    held_for_secs = replay
                        .armed_at
                        .map_or(0, |at| tick.now.saturating_duration_since(at).as_secs()),
                    "this member is catching up and now serves as unknown: members the cluster \
                     lists live have not answered the replay of its own origin within \
                     cluster.catch_up_wait_secs, and writes it lost may be on them; it serves \
                     reads that may lack those writes, and expires, embeds and delivers nothing, \
                     until each has answered or has been gone from the cluster for the dwell. \
                     Restore this member's cluster connection to them (which recovers the writes \
                     only within storage.oplog_retention_secs of when they were made); deleting \
                     the catching-up marker turns owner work back on from data that may lack \
                     those writes"
                );
                return Decision::Kept;
            }
            // Already serving as `unknown (owed)`: said again every ten minutes,
            // below.
        }

        // Past the bound, or owed, still set: say so, and why.
        if (self.owed_open.load(Relaxed) || !self.stall_open.load(Relaxed))
            && self.unknown(tick.now)
            && state.warned.is_none_or(|at| tick.now.saturating_duration_since(at) >= WARN_EVERY)
        {
            state.warned = Some(tick.now);
            if self.owed_open.load(Relaxed) {
                let replay = self.replay.lock();
                warn!(
                    reason = marker.reason.label(),
                    owed = ?replay.owed_ids(),
                    owed_addresses = ?replay.owed_addresses(),
                    held_for_secs = replay
                        .armed_at
                        .map_or(0, |at| tick.now.saturating_duration_since(at).as_secs()),
                    "this member still serves as unknown: the replay of its own origin is still \
                     owed by members the cluster lists live; it serves reads that may lack writes \
                     they hold, and expires, embeds and delivers nothing, until each has answered \
                     or has been gone from the cluster for the dwell (restoring the link recovers \
                     the writes only within storage.oplog_retention_secs of when they were made)"
                );
                return Decision::Kept;
            }
            let unreached: Vec<String> = marker
                .seen
                .iter()
                .filter(|id| {
                    state
                        .reached
                        .get(id)
                        .is_none_or(|(at, _)| tick.now.saturating_duration_since(*at) > self.wait)
                })
                .map(ToString::to_string)
                .collect();
            warn!(
                reason = marker.reason.label(),
                since_ms = marker.since_ms,
                seen_cap_overflowed = marker.overflowed,
                seen_cap = MAX_SEEN,
                unreached = ?unreached,
                "this member has been catching up for longer than cluster.catch_up_wait_secs \
                 with no counting peer reached, so it serves but expires, embeds and delivers \
                 nothing; delete the catching-up marker file to bring it back when the state is \
                 known to be fine (if seen_cap_overflowed, more than seen_cap members were seen \
                 and the mutual clear is refused)"
            );
        }
        Decision::Kept
    }

    /// Members a tick shows that the replay has not tracked yet: SWIM's live ones
    /// and the peers reached, other than this member. The loop notes every tick
    /// first ([`Self::replay_note_members`]), so this finds nothing there; it keeps
    /// a caller that judges a tick without noting it from clearing past a member
    /// that owes.
    fn track_unseen(&self, tick: &Tick<'_>) {
        let mut replay = self.replay.lock();
        if !replay.armed {
            return;
        }
        let shown =
            tick.live.into_iter().flatten().copied().chain(tick.reached.iter().map(|p| p.node));
        for node in shown.filter(|node| *node != tick.me).collect::<Vec<_>>() {
            if replay.first_seen.contains_key(&node) {
                continue;
            }
            replay.first_seen.insert(node, tick.now);
            if !replay.answered.contains(&node) {
                replay.owing.insert(node, Owing::default());
            }
        }
    }
}

/// The mutual clear's four conditions (R4.1) and `cluster.expected_members`, over
/// every peer reached **in the window** by what its last successful contact read.
fn mutual_clear_holds(
    marker: &Marker,
    tick: &Tick<'_>,
    window: &[&Reached],
    reached: &BTreeMap<NodeId, (Instant, Reached)>,
    wait: Duration,
) -> bool {
    // A contact this tick, and someone to have heard from.
    if tick.reached.is_empty() || window.is_empty() {
        return false;
    }
    let in_window = |id: &NodeId| {
        reached.get(id).is_some_and(|(at, _)| tick.now.saturating_duration_since(*at) <= wait)
    };
    // 1. Every member it must hear from has been reached in the window, and one
    //    SWIM has only just marked down counts as unreached.
    let required_reached = marker
        .seen
        .iter()
        .all(|id| in_window(id) && tick.live.is_none_or(|live| live.contains(id)));
    if !required_reached {
        return false;
    }
    // 2. Every peer reached in the window is itself `seeded_empty`: one that is
    //    not catching up is for the dominance clear, one catching up for another
    //    reason is not this rule's. For a member that was sent to a snapshot, by a
    //    member of a release that did not record which (ADR-311), one that was sent
    //    to one is as well: a member that lacks nothing any member holds, and by (1)
    //    and (3) there is no other, lacks nothing, whatever it was when it was sent.
    //    A restored one is never.
    let may_be = |reason: CatchUpReason| match reason {
        CatchUpReason::SeededEmpty => true,
        CatchUpReason::Snapshot => marker.reason == CatchUpReason::Snapshot,
        CatchUpReason::Restored => false,
    };
    let all_may_be = window.iter().all(|peer| {
        peer.facts
            .as_deref()
            .is_some_and(|f| f.catching_up && f.catching_up_reason.is_some_and(may_be))
    });
    if !all_may_be {
        return false;
    }
    // 3. Every origin named in any reached vector belongs to a member reached in
    //    the window, or to this one. Held by (1): the marker records every origin
    //    a reached vector names among the ids it must hear from (`seen`), so an
    //    origin of an older cluster, or of a member that has left, is required to
    //    be reached and is not. Kept as a comment and not as a second check: a
    //    predicate that no input can reach alone is one no test can hold.
    // 4. Mutual coverage against each one's last known vectors, both from the same
    //    frame: what each holds is not missing from the other. An empty
    //    witnessed vector covers only an empty servable one.
    let covered = window.iter().all(|peer| {
        tick.mine_witnessed.covers(&peer.servable) && peer.witnessed.covers(tick.mine_servable)
    });
    if !covered {
        return false;
    }
    // `cluster.expected_members`: members reached, plus this one, at least that.
    tick.expected_members.is_none_or(|expected| window.len() + 1 >= expected)
}

/// Write `text` to `path` atomically: a temporary file in the same directory,
/// fsynced, renamed over the target, and the directory fsynced.
///
/// A write that fails after the temporary file was created removes it, so a
/// refused rename leaves no `.tmp` beside the target.
pub fn write_atomic(path: &Path, text: &str) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let tmp = tmp_beside(path);
    let mut file = create_fresh(&tmp)?;
    let written = file
        .write_all(text.as_bytes())
        .and_then(|()| file.sync_all())
        .and_then(|()| std::fs::rename(&tmp, path));
    drop(file);
    if let Err(e) = written {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    #[cfg(test)]
    if hooks::take_sync_failure() {
        return Err(std::io::Error::other("a directory sync made to fail"));
    }
    std::fs::File::open(dir)?.sync_all()
}

/// Create `tmp` as a new file, removing whatever stands there first. A stale
/// temporary file left by a write that never finished goes; a link planted at
/// its name goes too, removed and not followed, so the write can neither be
/// redirected to the link's target nor truncate it.
fn create_fresh(tmp: &Path) -> std::io::Result<std::fs::File> {
    match std::fs::remove_file(tmp) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    std::fs::OpenOptions::new().write(true).create_new(true).open(tmp)
}

/// The temporary file [`write_atomic`] writes `path` through.
fn tmp_beside(path: &Path) -> PathBuf {
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or(FILE);
    dir.join(format!("{name}.tmp"))
}

/// Whether the replay floor can be written in `data_dir`, asked before the store
/// is opened: its path is absent or a regular file (judged on what a link points
/// at, which is followed), and the directory takes the temporary file the write
/// goes through. The floor's contents need the open's
/// position and are written right after it; this is what lets a path that can
/// never take them refuse the start before the open rather than after it.
pub fn check_replay_floor_writable(data_dir: &Path) -> std::io::Result<()> {
    let file = data_dir.join(REPLAY_FLOOR_FILE);
    match std::fs::metadata(&file) {
        Ok(found) if !found.is_file() => {
            return Err(std::io::Error::other(format!(
                "{} exists and is not a regular file",
                file.display()
            )));
        }
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let tmp = tmp_beside(&file);
    drop(create_fresh(&tmp)?);
    std::fs::remove_file(&tmp)
}

/// The replay floor's file name, in the data directory.
pub const REPLAY_FLOOR_FILE: &str = "kimmy.replay-floor";

/// The floor in `path`: `None` when there is no file, the lowest floor when there
/// is one that cannot be read or understood (replaying from the start is the
/// conservative side).
fn read_replay_floor(path: &Path) -> Option<kimmy_core::Hlc> {
    read_replay_floor_file(path).map(|(floor, ..)| floor)
}

/// The floor in `path`, the members its `owed =` lines name (ADR-212) and those its `named =`
/// lines do (a guard's pass, ADR-274), at most [`MAX_SEEN`] of each. Lines without `=` and
/// unknown keys are skipped; an `owed` or `named` value that does not name a node is skipped
/// with one `WARN` for the file, and never voids the floor. A file that cannot be read is the
/// lowest floor, with neither.
fn read_replay_floor_file(path: &Path) -> Option<(kimmy_core::Hlc, Vec<NodeId>, Vec<NodeId>)> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
        Err(e) => {
            warn!(error = %e, "the replay floor file cannot be read; the replay starts from the beginning");
            return Some((kimmy_core::Hlc::ZERO, Vec::new(), Vec::new()));
        }
    };
    let (mut ms, mut counter) = (None, 0u16);
    let mut owed = BTreeSet::new();
    let mut named = BTreeSet::new();
    let mut unparsed = Vec::new();
    let mut dropped = BTreeSet::new();
    for (n, line) in text.lines().enumerate() {
        let Some((key, value)) = line.split_once('=') else { continue };
        match key.trim() {
            "floor_ms" => ms = value.trim().parse::<u64>().ok(),
            "floor_counter" => counter = value.trim().parse::<u16>().unwrap_or(0),
            "owed" => match value.trim().parse::<NodeId>() {
                Ok(id) if owed.len() < MAX_SEEN => {
                    owed.insert(id);
                }
                Ok(id) => {
                    if !owed.contains(&id) {
                        dropped.insert(id);
                    }
                }
                Err(_) => unparsed.push(n + 1),
            },
            "named" => match value.trim().parse::<NodeId>() {
                Ok(id) => {
                    if named.len() < MAX_SEEN {
                        named.insert(id);
                    }
                }
                Err(_) => unparsed.push(n + 1),
            },
            _ => {}
        }
    }
    if !unparsed.is_empty() {
        warn!(
            lines = ?unparsed,
            "a line of the replay floor file says owed = or named = but does not name a node; \
             it is skipped, and the floor is kept"
        );
    }
    if !dropped.is_empty() {
        warn!(
            cap = MAX_SEEN,
            dropped = dropped.len(),
            "the replay floor file names more owing members than the cap; the rest are not \
             loaded, so this member does not wait on them after the restart"
        );
    }
    // A file that cannot be read as a floor is the lowest one: replaying from the
    // start is the conservative side.
    let floor = kimmy_core::Hlc::new(ms.unwrap_or(0), if ms.is_some() { counter } else { 0 });
    Some((floor, owed.into_iter().collect(), named.into_iter().collect()))
}

/// The oldest position a peer keeping the oplog for `retention` can still serve.
/// The replay position just after `hlc` for `node`: past every entry of `node` at or below
/// `hlc`, in every epoch, and before every one above it. What a floor, which is one HLC, is as a
/// replay cursor; "after the floor" is still "an HLC above it".
pub fn replay_after(hlc: kimmy_core::Hlc, node: NodeId) -> kimmy_core::Stamp {
    kimmy_core::Stamp::new(hlc, node, kimmy_core::Epoch::MAX)
}

fn oldest_readable(retention: Option<Duration>) -> kimmy_core::Hlc {
    match retention {
        Some(retention) => {
            let now_ms = kimmy_storage::physical_now_ms();
            #[cfg(test)]
            let now_ms = now_ms + TEST_RETENTION_CLOCK_AHEAD_MS.with(std::cell::Cell::get);
            kimmy_core::Hlc::new(now_ms.saturating_sub(retention.as_millis() as u64), 0)
        }
        None => kimmy_core::Hlc::ZERO,
    }
}

#[cfg(test)]
thread_local! {
    /// How far ahead of the clock this thread reads what the retention keeps: for a row that moves
    /// the retention past a write without waiting for it.
    pub(crate) static TEST_RETENTION_CLOCK_AHEAD_MS: std::cell::Cell<u64> =
        const { std::cell::Cell::new(0) };
}

fn write_replay_floor_file(path: &Path, floor: kimmy_core::Hlc) -> std::io::Result<()> {
    write_replay_floor_with(path, floor, &BTreeSet::new(), &BTreeSet::new())
}

/// The floor file: the two floor lines first and always, so a file that names
/// owed members never lacks a floor, then one `owed = <node id>` line per member that owes and one
/// `named = <node id>` line per member a guard's pass named, each sorted and at most [`MAX_SEEN`].
fn write_replay_floor_with(
    path: &Path,
    floor: kimmy_core::Hlc,
    owed: &BTreeSet<NodeId>,
    named: &BTreeSet<NodeId>,
) -> std::io::Result<()> {
    let mut text = format!("floor_ms = {}\nfloor_counter = {}\n", floor.wall_ms, floor.counter);
    for (key, ids) in [("owed", owed), ("named", named)] {
        for id in ids.iter().take(MAX_SEEN) {
            text.push_str(&format!("{key} = {id}\n"));
        }
    }
    write_atomic(path, &text)
}

fn remove_replay_floor(path: &Path) {
    if let Err(e) = std::fs::remove_file(path)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        warn!(error = %e, "could not remove the replay floor file");
    }
}

/// The replay floor on disk in `data_dir`, if there is one.
pub fn replay_floor_on_disk(data_dir: &Path) -> Option<kimmy_core::Hlc> {
    read_replay_floor(&data_dir.join(REPLAY_FLOOR_FILE))
}

/// Write the replay floor a restore leaves: the own-origin position of the
/// backup, so the first start reads back what the member made after it.
pub fn write_replay_floor(data_dir: &Path, floor: kimmy_core::Hlc) -> std::io::Result<()> {
    write_replay_floor_file(&data_dir.join(REPLAY_FLOOR_FILE), floor)
}

/// Write the marker before the store exists (R2.4): the reason, and the time.
pub fn write_marker(data_dir: &Path, reason: CatchUpReason) -> std::io::Result<()> {
    write_atomic(&data_dir.join(FILE), &Marker::new(reason).render())
}

/// Test-only points inside the marker's windows, for rows that force an order between two
/// threads. Armed per thread, and each runs once. **Each is the last step of its window**: a
/// change that lets the state lock go early has let it go by the time the point runs.
#[cfg(test)]
pub(crate) mod hooks {
    use std::cell::{Cell, RefCell};
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Point {
        /// The operator's refresh has decided; the clear is next.
        RefreshBeforeClear,
        /// The judgement has found the file deleted; the clear is next.
        DeleteBranchBeforeClear,
        /// A clear has taken the marker; the file's removal, where there is one, is next.
        BeforeRemoval,
        /// A clear is past its removal; the flags are next.
        BeforeFlags,
        /// A mark has written its marker; installing it is next.
        BeforeInstall,
    }

    type Run = Box<dyn FnOnce()>;

    thread_local! {
        static ARMED: RefCell<Vec<(Point, Run)>> = const { RefCell::new(Vec::new()) };
        static FAIL_SYNC: Cell<bool> = const { Cell::new(false) };
    }

    static FAIL_NEXT_WRITE: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

    /// Takes back, when dropped, whatever this guard armed and did not reach.
    pub(crate) struct Armed {
        fail_write: Option<PathBuf>,
    }

    impl Drop for Armed {
        fn drop(&mut self) {
            drop(ARMED.take());
            FAIL_SYNC.set(false);
            if let Some(path) = self.fail_write.take() {
                let mut armed = FAIL_NEXT_WRITE.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(idx) = armed.iter().position(|p| *p == path) {
                    armed.remove(idx);
                }
            }
        }
    }

    pub(crate) fn arm(point: Point, run: impl FnOnce() + 'static) -> Armed {
        ARMED.with_borrow_mut(|armed| armed.push((point, Box::new(run))));
        Armed { fail_write: None }
    }

    pub(crate) fn at(point: Point) {
        let run = ARMED.with_borrow_mut(|armed| {
            armed.iter().position(|(held, _)| *held == point).map(|i| armed.remove(i).1)
        });
        if let Some(run) = run {
            run();
        }
    }

    /// The next `write_atomic` on this thread renames its file into place and then fails
    /// as though the directory sync had.
    pub(crate) fn fail_next_directory_sync() -> Armed {
        FAIL_SYNC.set(true);
        Armed { fail_write: None }
    }

    pub(crate) fn take_sync_failure() -> bool {
        FAIL_SYNC.replace(false)
    }

    /// Fails the next marker write for `path` before touching disk. Keyed by path so parallel
    /// tests and multi-threaded runtimes do not interfere with each other.
    pub(crate) fn fail_next_write(path: &Path) -> Armed {
        let owned = path.to_path_buf();
        FAIL_NEXT_WRITE.lock().unwrap_or_else(|e| e.into_inner()).push(owned.clone());
        Armed { fail_write: Some(owned) }
    }

    pub(crate) fn take_write_failure(path: &Path) -> bool {
        let mut armed = FAIL_NEXT_WRITE.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(idx) = armed.iter().position(|p| p == path) {
            armed.remove(idx);
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::second_dispatcher::a_second_dispatcher;

    fn node(n: u8) -> NodeId {
        NodeId::from_bytes([n; 16])
    }

    fn vector(entries: &[(u8, u64)]) -> VersionVector {
        let mut v = VersionVector::new();
        for (n, at) in entries {
            v.insert(
                kimmy_core::Origin::new(node(*n), kimmy_core::Epoch::ZERO),
                kimmy_core::Hlc::new(*at, 0),
            );
        }
        v
    }

    fn block(reason: Option<CatchUpReason>) -> Option<Arc<Facts>> {
        Some(Arc::new(Facts {
            boot: vec![1; 16],
            catching_up: reason.is_some(),
            catching_up_reason: reason,
            ..Facts::default()
        }))
    }

    fn addr(n: u8) -> std::net::SocketAddr {
        std::net::SocketAddr::from(([127, 0, 0, 1], 7000 + u16::from(n)))
    }

    /// A member set listing `ids`, each at its own address.
    fn members_of(ids: &[u8]) -> Members {
        let members = Members::default();
        for n in ids {
            members.insert_for_test(addr(*n), node(*n));
        }
        members
    }

    /// A peer reached with nothing in its vectors.
    fn bare(n: u8) -> Reached {
        reached(n, VersionVector::new(), None, None)
    }

    /// Tell the replay what a tick saw: SWIM's `live` members and the peers
    /// `reached` (with nothing in their vectors), at `now`, for member 9.
    fn note(catchup: &CatchUp, live: &[u8], reached_ids: &[u8], now: Instant) {
        let members = members_of(live);
        let reached: Vec<Reached> = reached_ids.iter().map(|n| bare(*n)).collect();
        catchup.replay_note_members(&ReplayTick {
            me: node(9),
            members: Some(&members),
            reached: &reached,
            expected_members: None,
            now,
        });
    }

    fn reached(
        n: u8,
        servable: VersionVector,
        witnessed: Option<VersionVector>,
        facts: Option<Arc<Facts>>,
    ) -> Reached {
        Reached { node: node(n), servable, witnessed: witnessed.unwrap_or_default(), facts }
    }

    struct Fixture {
        _dir: tempfile::TempDir,
        catchup: Arc<CatchUp>,
    }

    fn marked(reason: CatchUpReason) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), reason).unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        Fixture { _dir: dir, catchup }
    }

    fn tick<'a>(
        catchup: &CatchUp,
        reached: &'a [Reached],
        mine: &'a VersionVector,
        live: Option<&'a BTreeSet<NodeId>>,
        now: Instant,
    ) -> Tick<'a> {
        Tick {
            me: node(9),
            reached,
            mine_witnessed: mine,
            mine_servable: mine,
            snapshot_pending: false,
            stalled: &[],
            live,
            expected_members: None,
            now,
            since: catchup.marks_seen(),
        }
    }

    #[test]
    fn a_marker_file_round_trips_and_an_unreadable_one_is_still_a_marker() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!CatchUp::open(dir.path(), Duration::from_secs(1)).is_set());
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let held = CatchUp::open(dir.path(), Duration::from_secs(1));
        assert_eq!(held.reason(), Some(CatchUpReason::Restored));
        // A file this build cannot make sense of gates on the conservative side.
        std::fs::write(dir.path().join(FILE), "garbage\n\u{1}").unwrap();
        let odd = CatchUp::open(dir.path(), Duration::from_secs(1));
        assert!(odd.is_set());
    }

    /// The mistaken-restore guard's hold (ADR-274) is its own: it gates a member with no marker,
    /// the catch-up wait running out does not open it, and releasing it leaves the marker's own
    /// answer.
    #[test]
    fn the_guards_hold_gates_whatever_the_marker_and_the_wait_say() {
        let dir = tempfile::tempdir().unwrap();
        let unmarked = CatchUp::open(dir.path(), Duration::from_secs(1));
        let now = Instant::now();
        assert!(!unmarked.gated(now) && !unmarked.held_by_guard(), "premise: nothing holds it");
        unmarked.hold_for_guard();
        assert!(unmarked.held_by_guard() && unmarked.gated(now), "a held member is gated");
        unmarked.release_guard_hold();
        assert!(!unmarked.held_by_guard() && !unmarked.gated(now), "released, nothing gates it");

        let f = marked(CatchUpReason::Restored);
        f.catchup.first_tick(now);
        let past_the_wait = now + Duration::from_secs(3_600);
        assert!(!f.catchup.gated(past_the_wait), "premise: the wait opens a marked member");
        f.catchup.hold_for_guard();
        assert!(f.catchup.gated(past_the_wait), "the wait does not open a held member");
        f.catchup.release_guard_hold();
        assert!(!f.catchup.gated(past_the_wait), "released, the wait's answer is back");
        assert!(f.catchup.gated(now), "and the marker's own");
    }

    fn an_engine() -> (kimmy_storage::Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    /// Row 40 (M2, "ensure"): a pass that is not alone leaves a restored store marked, writing
    /// the marker where the restore left none, and does not set again one that is there. A pass
    /// that is alone discards it (M1).
    #[test]
    fn a_pass_ensures_the_marker_or_discards_it_where_it_is_alone() {
        let (engine, _store) = an_engine();
        let not_alone = crate::guard_rounds::AtPass::default();
        let dir = tempfile::tempdir().unwrap();
        let unmarked = CatchUp::open(dir.path(), Duration::from_secs(120));
        unmarked.hold_for_guard();
        unmarked.at_guard_pass(&engine, &not_alone).unwrap();
        assert_eq!(unmarked.reason(), Some(CatchUpReason::Restored), "written where it was not");
        assert!(dir.path().join(FILE).exists());

        // With no wait at all it is open at once, so that setting it again would gate it again
        // and wake what waits on the gate.
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let marked = CatchUp::open(dir.path(), Duration::ZERO);
        marked.first_tick(Instant::now());
        // Past it by more than the millisecond it is counted in.
        std::thread::sleep(Duration::from_millis(5));
        assert!(!marked.gated(Instant::now()), "premise: the wait has run out");
        let woken = marked.subscribe();
        marked.at_guard_pass(&engine, &not_alone).unwrap();
        assert!(!woken.has_changed().unwrap(), "not set again");
        assert!(marked.is_set() && !marked.gated(Instant::now()));

        let alone = crate::guard_rounds::AtPass { alone: true, ..Default::default() };
        marked.at_guard_pass(&engine, &alone).unwrap();
        assert!(!marked.is_set(), "alone: discarded");
        assert!(!dir.path().join(FILE).exists());
    }

    #[test]
    fn the_operator_clears_it_by_deleting_the_file_live() {
        let f = marked(CatchUpReason::SeededEmpty);
        assert!(f.catchup.is_set());
        f.catchup.refresh();
        assert!(f.catchup.is_set(), "the file is there");
        std::fs::remove_file(f._dir.path().join(FILE)).unwrap();
        f.catchup.refresh();
        assert!(!f.catchup.is_set(), "deleting it takes effect without a restart");
    }

    #[test]
    fn a_wiped_member_clears_by_dominance_only_when_it_covers_a_counting_peer() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let peer = reached(1, vector(&[(1, 100)]), Some(vector(&[(1, 100)])), block(None));
        let behind = vector(&[(1, 50)]);
        let one = [peer.clone()];
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &one, &behind, None, now)), Decision::Kept);
        assert!(f.catchup.is_set(), "behind a counting peer");
        let caught_up = vector(&[(1, 100)]);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &caught_up, None, now)),
            Decision::Cleared("dominance")
        );
        assert!(!f.catchup.is_set());
        assert!(!f._dir.path().join(FILE).exists(), "and the file is gone");
    }

    #[test]
    fn a_snapshot_still_under_way_holds_the_marker() {
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        let mine = vector(&[(1, 100)]);
        let one = [reached(1, vector(&[(1, 100)]), None, block(None))];
        let mut t = tick(&f.catchup, &one, &mine, None, now);
        t.snapshot_pending = true;
        assert_eq!(f.catchup.evaluate(&t), Decision::Kept);
        t.snapshot_pending = false;
        assert_eq!(f.catchup.evaluate(&t), Decision::Cleared("dominance"));
    }

    /// A member that was not catching up when `peers` sent it to a snapshot.
    fn sent_by(peers: &[u8], now: Instant) -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        catchup.first_tick(now);
        for peer in peers {
            catchup.pull_begins(node(*peer), now).unwrap();
        }
        assert_eq!(catchup.reason(), Some(CatchUpReason::Snapshot), "premise");
        Fixture { _dir: dir, catchup }
    }

    /// Peer `n` holds up to 5 of its own, and catches up itself.
    fn marked_peer(n: u8) -> Reached {
        reached(n, vector(&[(n, 5)]), None, block(Some(CatchUpReason::Snapshot)))
    }

    /// Where every member is catching up, one that was not when it was sent to a snapshot clears once it has had every one
    /// and holds what every member does (ADR-311).
    #[test]
    fn a_member_that_was_current_clears_by_its_own_standing_once_it_has_every_snapshot() {
        let now = Instant::now();
        let live = BTreeSet::from([node(1), node(2)]);
        let all = [marked_peer(1), marked_peer(2)];
        let whole = vector(&[(1, 5), (2, 5), (9, 5)]);

        // Of a peer that is gone: only its own snapshot ends what it was sent for.
        let f = sent_by(&[1, 3], now);
        f.catchup.pull_ended(node(1));
        let judged = |f: &Fixture, mine: &VersionVector| {
            f.catchup.evaluate(&tick(&f.catchup, &all, mine, Some(&live), now))
        };
        assert_eq!(judged(&f, &whole), Decision::Kept, "it lacks what 3 sent it for");
        f.catchup.pull_ended(node(3));
        assert_eq!(judged(&f, &vector(&[(1, 5), (2, 4), (9, 5)])), Decision::Kept, "behind 2");
        assert_eq!(judged(&f, &whole), Decision::Cleared("standing"));
        assert!(!f.catchup.is_set() && !f.catchup.marker_path().exists());

        // Of a peer that answers: what it can serve now is enough, however it came.
        let f = sent_by(&[1], now);
        assert_eq!(judged(&f, &vector(&[(1, 4), (2, 5), (9, 5)])), Decision::Kept, "behind 1");
        // Not on what was read before it was sent.
        let since = f.catchup.marks_seen();
        f.catchup.pull_begins(node(2), now).unwrap();
        let read_before = Tick { since, ..tick(&f.catchup, &all, &whole, Some(&live), now) };
        assert_eq!(f.catchup.evaluate(&read_before), Decision::Kept);
        let held = std::fs::read_to_string(f.catchup.marker_path()).unwrap();
        assert!([1, 2].iter().all(|n| held.contains(&sent_by_line(node(*n)))), "{held}");
        assert_eq!(judged(&f, &whole), Decision::Cleared("standing"));
    }

    /// Each of these alone keeps such a member marked, or leaves the judgement to another rule.
    #[test]
    fn a_member_does_not_clear_by_its_own_standing_unless_all_of_it_holds() {
        let now = Instant::now();
        let later = now + Duration::from_secs(121);
        let live = BTreeSet::from([node(1), node(2)]);
        let all = [marked_peer(1), marked_peer(2)];
        let whole = vector(&[(1, 5), (2, 5), (3, 5), (9, 5)]);
        let one = || {
            let f = sent_by(&[1], now);
            f.catchup.pull_ended(node(1));
            f
        };
        let clears = Decision::Cleared("standing");
        let f = one();
        let base = f.catchup.evaluate(&tick(&f.catchup, &all, &whole, Some(&live), now));
        assert_eq!(base, clears, "premise");

        // It was behind already, or it has lost data of its own since.
        for before in [CatchUpReason::SeededEmpty, CatchUpReason::Restored] {
            let f = marked(before);
            f.catchup.pull_begins(node(1), now).unwrap();
            f.catchup.pull_ended(node(1));
            for at in [now, later] {
                let tick = tick(&f.catchup, &all, &whole, Some(&live), at);
                assert_eq!(f.catchup.evaluate(&tick), Decision::Kept, "{before:?}");
            }
        }
        let f = one();
        f.catchup.mark_at(CatchUpReason::Restored, now).unwrap();
        for at in [now, later] {
            let tick = tick(&f.catchup, &all, &whole, Some(&live), at);
            assert_eq!(f.catchup.evaluate(&tick), Decision::Kept, "restored since");
        }

        let kept = |f: &Fixture, tick: &Tick<'_>, why: &str| {
            assert_eq!(f.catchup.evaluate(tick), Decision::Kept, "{why}");
        };
        // A member that is listed was not reached, or nobody is listed.
        let f = one();
        let only_one = &all[..1];
        kept(&f, &tick(&f.catchup, only_one, &whole, Some(&live), now), "2 was not reached");
        let nobody = BTreeSet::new();
        kept(&f, &tick(&f.catchup, &all, &whole, Some(&nobody), now), "nobody is listed");
        // Reached in the window is enough, and before the window is not.
        let tick_2 = tick(&f.catchup, &all[1..], &whole, Some(&live), later);
        kept(&f, &tick_2, "1 was reached before the window");
        let again = later + Duration::from_secs(100);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, only_one, &whole, Some(&live), again)),
            clears,
            "2 was reached in the window"
        );

        // One that counts is left to judge, whether this tick reached it or not.
        let f = one();
        let counts = [reached(1, vector(&[(1, 5), (3, 6)]), None, block(None)), marked_peer(2)];
        kept(&f, &tick(&f.catchup, &counts, &whole, Some(&live), now), "behind one that counts");
        let counts = [reached(1, vector(&[(1, 5)]), None, block(None)), marked_peer(2)];
        let f = one();
        let moving =
            Tick { snapshot_pending: true, ..tick(&f.catchup, &counts, &whole, Some(&live), now) };
        kept(&f, &moving, "premise: it counts, and a pull moves");
        kept(&f, &tick(&f.catchup, &all[1..], &whole, Some(&live), now), "1 counts");

        // One in the window that is not listed holds more.
        let f = one();
        let third = [reached(3, vector(&[(3, 6)]), None, block(Some(CatchUpReason::Snapshot)))];
        let with_it: Vec<Reached> = all.iter().chain(&third).cloned().collect();
        kept(&f, &tick(&f.catchup, &with_it, &whole, Some(&live), now), "behind 3");
        // A pull that moves, a mark since the tick's first contact, a replay page being applied.
        let f = one();
        let base = || tick(&f.catchup, &all, &whole, Some(&live), now);
        kept(&f, &Tick { snapshot_pending: true, ..base() }, "a pull moves");
        let applying = f.catchup.replay_applying(false);
        kept(&f, &base(), "a replay page is applied");
        drop(applying);
        let since = f.catchup.marks_seen();
        f.catchup.mark_at(CatchUpReason::Restored, now).unwrap();
        kept(&f, &Tick { since, ..base() }, "marked since");
        // A pull that has stalled opens the gate and no more.
        let f = one();
        let stalled = [StalledPull { peer: node(2), pages: 1, idle: Duration::from_secs(600) }];
        let tick_stalled =
            Tick { stalled: &stalled, ..tick(&f.catchup, &all, &whole, Some(&live), now) };
        kept(&f, &tick_stalled, "a pull has stalled");
        assert_eq!(f.catchup.unknown_because(now), Some(UnknownCause::StalledSnapshot));

        // Without membership nobody knows who there is, so only after the wait.
        let f = one();
        kept(&f, &tick(&f.catchup, &all, &whole, None, now), "no membership");
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &all, &whole, None, later)), clears);
        // And never in a tick that reached nobody.
        let f = one();
        kept(&f, &tick(&f.catchup, &all, &vector(&[]), None, now), "premise: behind both");
        kept(&f, &tick(&f.catchup, &[], &whole, None, later), "nobody was reached");
    }

    /// The hold for members that are away, and the replay that a member owes, come before this rule as before every other.
    #[test]
    fn the_own_standing_waits_for_members_that_are_away_and_for_the_replay() {
        let t0 = Instant::now();
        let members = members_of(&[1, 2]);
        let live = members.node_ids();
        // Member 3 is named and was never seen in this run.
        let of = |n: u8| {
            let facts = block(Some(CatchUpReason::Snapshot));
            reached(n, vector(&[(n, 5), (3, 2)]), None, facts)
        };
        let all = [of(1), of(2)];
        let whole = vector(&[(1, 5), (2, 5), (3, 2), (9, 5)]);
        let judged = |f: &Fixture, at: Instant| {
            f.catchup.replay_note_members(&ReplayTick {
                me: node(9),
                members: Some(&members),
                reached: &all,
                expected_members: None,
                now: at,
            });
            f.catchup.evaluate(&tick(&f.catchup, &all, &whole, Some(&live), at))
        };
        let f = sent_by(&[1], t0);
        f.catchup.pull_ended(node(1));
        assert_eq!(judged(&f, t0), Decision::Kept);
        assert_eq!(judged(&f, t0 + Duration::from_secs(119)), Decision::Kept, "3 may come yet");
        let after = t0 + Duration::from_secs(121);
        assert_eq!(judged(&f, after), Decision::Cleared("standing"), "after the wait it is gone");

        let f = sent_by(&[1], t0);
        f.catchup.arm_replay_at(kimmy_core::Hlc::ZERO, None, t0).unwrap();
        f.catchup.pull_ended(node(1));
        assert_eq!(judged(&f, t0), Decision::Kept);
        assert_eq!(judged(&f, after), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(after), Some(UnknownCause::OwedReplay));
        f.catchup.replay_finished(node(1));
        f.catchup.replay_finished(node(2));
        assert_eq!(judged(&f, after), Decision::Cleared("standing"));
    }

    /// What a member was sent for is on disk before the first page, and is there after a restart. A marker that an older
    /// release wrote, or that cannot be read whole, gives no standing.
    #[test]
    fn the_own_standing_is_read_back_after_a_restart() {
        let now = Instant::now();
        let live = BTreeSet::from([node(1), node(2)]);
        let all = [marked_peer(1), marked_peer(2)];
        let whole = vector(&[(1, 5), (2, 5), (9, 5)]);
        let f = sent_by(&[1, 3], now);
        f.catchup.pull_ended(node(1));
        let dir = f._dir.path();
        let judged = |text: Option<&str>| {
            if let Some(text) = text {
                std::fs::write(dir.join(FILE), text).unwrap();
            }
            let again = CatchUp::open(dir, Duration::from_secs(120));
            again.first_tick(now);
            let decision = again.evaluate(&tick(&again, &all, &whole, Some(&live), now));
            (again, decision)
        };
        let (again, decision) = judged(None);
        assert_eq!(decision, Decision::Kept, "3 sent it as well");
        again.pull_ended(node(3));
        let whole_file = std::fs::read_to_string(dir.join(FILE)).unwrap();
        assert_eq!(judged(None).1, Decision::Cleared("standing"));

        assert_eq!(judged(Some(&whole_file)).1, Decision::Cleared("standing"), "premise");
        let older = whole_file.replace("was_current = true\n", "");
        assert_eq!(judged(Some(&older)).1, Decision::Kept);
        let odd = format!("{whole_file}sent_by = somebody\n");
        assert_eq!(judged(Some(&odd)).1, Decision::Kept);
        let restored = whole_file.replace("reason = snapshot", "reason = restored");
        assert_eq!(judged(Some(&restored)).1, Decision::Kept);
    }

    /// A peer that cannot be noted is not pulled from, and noting one never undoes the operator's delete.
    #[test]
    fn a_peer_is_noted_on_disk_or_its_snapshot_does_not_begin() {
        let now = Instant::now();
        let f = sent_by(&[1], now);
        let on_disk = || std::fs::read_to_string(f.catchup.marker_path()).unwrap();
        let failing = hooks::fail_next_write(f.catchup.marker_path());
        assert!(f.catchup.pull_begins(node(2), now).is_err());
        drop(failing);
        assert!(!on_disk().contains(&sent_by_line(node(2))));
        f.catchup.pull_begins(node(2), now).unwrap();
        assert!(on_disk().contains(&sent_by_line(node(2))), "made again");
        // What stands there may be stronger than what is held, and stays.
        std::fs::write(f.catchup.marker_path(), "reason = restored").unwrap();
        f.catchup.pull_begins(node(4), now).unwrap();
        assert_eq!(on_disk(), format!("reason = restored\n{}", sent_by_line(node(4))));

        std::fs::remove_file(f.catchup.marker_path()).unwrap();
        f.catchup.pull_begins(node(3), now).unwrap();
        f.catchup.pull_ended(node(1));
        assert!(!f.catchup.marker_path().exists());
        f.catchup.refresh();
        assert!(!f.catchup.is_set());
    }

    #[test]
    fn a_peer_that_is_itself_catching_up_or_lost_its_data_does_not_count() {
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        let mine = vector(&[(1, 100)]);
        // Catching up itself: its vector is not a statement of what the cluster holds.
        let gated =
            [reached(1, vector(&[(1, 100)]), None, block(Some(CatchUpReason::SeededEmpty)))];
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &gated, &mine, None, now)), Decision::Kept);
        // A peer that holds less of its own origin than this member holds of it.
        let lost = [reached(1, vector(&[(1, 10)]), None, block(None))];
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &lost, &mine, None, now)), Decision::Kept);
    }

    /// A peer that lost its old epoch's tail and has written under a new one since (a volume
    /// rollback, a crash under coalesced durability after a minting open) holds less of that
    /// old origin than this member holds of it: it has lost data, and does not count, however
    /// far its new epoch has gone. Compared origin by origin, never by the node's highest.
    #[test]
    fn a_peer_that_lost_an_old_epochs_tail_does_not_count_whatever_its_new_epoch_holds() {
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        let at = |epoch: u64, ms: u64| {
            (
                kimmy_core::Origin::new(node(1), kimmy_core::Epoch::from_u64(epoch)),
                kimmy_core::Hlc::new(ms, 0),
            )
        };
        let of = |entries: &[(kimmy_core::Origin, kimmy_core::Hlc)]| {
            let mut v = VersionVector::new();
            for (origin, hlc) in entries {
                v.insert(*origin, *hlc);
            }
            v
        };
        // This member holds the old epoch to 100 and the new one to 200; the peer holds the
        // old one only to 10. Its highest position, 200, is not less than this member's.
        let mine = of(&[at(1, 100), at(2, 200)]);
        let lost = [reached(1, of(&[at(1, 10), at(2, 200)]), None, block(None))];
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &lost, &mine, None, now)), Decision::Kept);
        // The same peer holding the old epoch's tail counts, and clears by dominance.
        let whole = [reached(1, of(&[at(1, 100), at(2, 200)]), None, block(None))];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &whole, &mine, None, now)),
            Decision::Cleared("dominance")
        );
    }

    /// A peer that has caught up on an old epoch of its own whose last write lost on arrival
    /// there (superseded by a newer write, so nothing was appended): its servable position on
    /// that origin stays below this member's, but it has witnessed the whole origin. It has not
    /// lost data and counts; its witnessed vector is what says how far it holds an origin.
    #[test]
    fn a_caught_up_peer_whose_old_epochs_last_write_was_superseded_counts() {
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        let at = |epoch: u64, ms: u64| {
            (
                kimmy_core::Origin::new(node(1), kimmy_core::Epoch::from_u64(epoch)),
                kimmy_core::Hlc::new(ms, 0),
            )
        };
        let of = |entries: &[(kimmy_core::Origin, kimmy_core::Hlc)]| {
            let mut v = VersionVector::new();
            for (origin, hlc) in entries {
                v.insert(*origin, *hlc);
            }
            v
        };
        let mine = of(&[at(1, 100), at(2, 200)]);
        // The old epoch's write at 100 was superseded on arrival: served through 90 only.
        let servable = of(&[at(1, 90), at(2, 200)]);
        let witnessed = of(&[at(1, 100), at(2, 200)]);
        let caught_up = [reached(1, servable, Some(witnessed), block(None))];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &caught_up, &mine, None, now)),
            Decision::Cleared("dominance")
        );
    }

    #[test]
    fn a_peer_that_sends_no_block_counts() {
        let f = marked(CatchUpReason::SeededEmpty);
        let mine = vector(&[(1, 100)]);
        let old = [reached(1, vector(&[(1, 100)]), None, None)];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &old, &mine, None, Instant::now())),
            Decision::Cleared("dominance")
        );
    }

    /// Members that were all sent to a snapshot by a release that did not record which peer sent them clear once each holds
    /// what every member there ever was does (ADR-311). Not beside a restored one, and not while one is missing.
    #[test]
    fn members_that_were_all_sent_to_a_snapshot_clear_by_the_mutual_clear() {
        let now = Instant::now();
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let whole = vector(&[(1, 5), (2, 5), (9, 5)]);
        let snapshot = Some(CatchUpReason::Snapshot);
        let judged = |mine: &VersionVector, theirs: &VersionVector, second| {
            // As an older release marks it, or this one a member that began empty.
            let f = marked(CatchUpReason::Snapshot);
            let all = [
                reached(1, theirs.clone(), Some(theirs.clone()), block(snapshot)),
                reached(2, whole.clone(), Some(whole.clone()), block(second)),
            ];
            f.catchup.evaluate(&tick(&f.catchup, &all, mine, Some(&live), now))
        };
        assert_eq!(judged(&whole, &whole, snapshot), Decision::Cleared("mutual"));
        let seeded = Some(CatchUpReason::SeededEmpty);
        assert_eq!(judged(&whole, &whole, seeded), Decision::Cleared("mutual"));
        let restored = Some(CatchUpReason::Restored);
        assert_eq!(judged(&whole, &whole, restored), Decision::Kept);
        let less = vector(&[(1, 5), (2, 4), (9, 5)]);
        assert_eq!(judged(&less, &whole, snapshot), Decision::Kept, "it lacks something");
        assert_eq!(judged(&whole, &less, snapshot), Decision::Kept, "1 lacks something");
        let third = vector(&[(1, 5), (2, 5), (3, 1), (9, 5)]);
        assert_eq!(judged(&third, &third, snapshot), Decision::Kept, "3 is named, and not here");
    }

    /// Three fresh members, each `seeded_empty`, with only their own startup
    /// writes: each clears once it has reached the other two.
    #[test]
    fn an_all_fresh_cluster_clears_by_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        // Each has written its own registration only.
        let mine = vector(&[(9, 5)]);
        let both = [
            reached(1, vector(&[(1, 5)]), Some(vector(&[(1, 5), (9, 5)])), seeded.clone()),
            reached(2, vector(&[(2, 5)]), Some(vector(&[(2, 5), (9, 5)])), seeded.clone()),
        ];
        // Mutual coverage needs each side to hold the other's: ours does not yet.
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &mine, Some(&live), now)),
            Decision::Kept
        );
        // Once they have converged on each other's registrations, each holds all three.
        let converged = vector(&[(1, 5), (2, 5), (9, 5)]);
        let both = [
            reached(1, vector(&[(1, 5)]), Some(converged.clone()), seeded.clone()),
            reached(2, vector(&[(2, 5)]), Some(converged.clone()), seeded.clone()),
        ];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &converged, Some(&live), now)),
            Decision::Cleared("mutual")
        );
    }

    #[test]
    fn a_member_seen_but_not_reached_holds_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let converged = vector(&[(1, 5), (9, 5)]);
        // Node 2 is live and was seen, but only node 1 was reached.
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let only_one = [reached(1, vector(&[(1, 5)]), Some(vector(&[(1, 5), (9, 5)])), seeded)];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only_one, &converged, Some(&live), now)),
            Decision::Kept
        );
        assert!(f.catchup.marker().unwrap().seen.contains(&node(2)), "seen, and required");
    }

    #[test]
    fn an_origin_of_an_older_cluster_blocks_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        // The peer's vector names an origin (7) that no reached member owns.
        let mine = vector(&[(1, 5), (7, 3), (9, 5)]);
        let only = [reached(
            1,
            vector(&[(1, 5), (7, 3)]),
            Some(vector(&[(1, 5), (7, 3), (9, 5)])),
            seeded,
        )];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), now)),
            Decision::Kept
        );
    }

    #[test]
    fn a_restored_member_never_takes_the_mutual_clear() {
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        let only = [reached(1, vector(&[(1, 5)]), Some(vector(&[(1, 5), (9, 5)])), seeded)];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), now)),
            Decision::Kept
        );
    }

    #[test]
    fn a_reached_peer_that_is_not_seeded_empty_leaves_the_mutual_clear_to_dominance() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let mine = vector(&[(1, 5), (2, 5), (9, 5)]);
        // One peer is catching up for another reason.
        let both = [
            reached(
                1,
                vector(&[(1, 5)]),
                Some(mine.clone()),
                block(Some(CatchUpReason::SeededEmpty)),
            ),
            reached(2, vector(&[(2, 5)]), Some(mine.clone()), block(Some(CatchUpReason::Restored))),
        ];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &mine, Some(&live), now)),
            Decision::Kept
        );
    }

    #[test]
    fn expected_members_holds_the_mutual_clear_back_until_enough_are_reached() {
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        let only = [reached(1, vector(&[(1, 5)]), Some(mine.clone()), seeded.clone())];
        // Unset: two members clear against each other, as documented.
        let f = marked(CatchUpReason::SeededEmpty);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), now)),
            Decision::Cleared("mutual")
        );
        // Set to three: reached plus this member is two.
        let g = marked(CatchUpReason::SeededEmpty);
        let mut t = tick(&g.catchup, &only, &mine, Some(&live), now);
        t.expected_members = Some(3);
        assert_eq!(g.catchup.evaluate(&t), Decision::Kept);
        t.expected_members = Some(2);
        assert_eq!(g.catchup.evaluate(&t), Decision::Cleared("mutual"));
    }

    /// With no counting peer reached for the bound the gate opens and the state
    /// reads `unknown`; reaching a counting peer that is ahead closes it again.
    #[test]
    fn the_gate_opens_after_the_bound_and_closes_again_on_reaching_a_peer_that_is_ahead() {
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), CatchUpReason::SeededEmpty).unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_millis(60));
        let now = Instant::now();
        catchup.first_tick(now);
        assert!(catchup.gated(now));
        assert_eq!(catchup.state_label(now), "seeded_empty");
        std::thread::sleep(Duration::from_millis(120));
        let later = Instant::now();
        assert!(!catchup.gated(later) && catchup.unknown(later));
        assert_eq!(catchup.state_label(later), "unknown");
        // A counting peer that is ahead: not cleared, and the bound restarts.
        let behind = vector(&[(1, 1)]);
        let ahead = [reached(1, vector(&[(1, 100)]), None, block(None))];
        assert_eq!(catchup.evaluate(&tick(&catchup, &ahead, &behind, None, later)), Decision::Kept);
        // Judged at the tick's own instant: a wall-clock read here would flake on a
        // host loaded enough to take the bound between the two lines.
        assert!(catchup.gated(later), "gated again");
    }

    #[test]
    fn the_seen_set_is_capped_and_a_capped_marker_refuses_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        // More origins than the cap, all named in one peer's vector.
        let mut big = VersionVector::new();
        for i in 0..(MAX_SEEN as u64 + 5) {
            let mut bytes = [0u8; 16];
            bytes[..8].copy_from_slice(&(i + 1).to_be_bytes());
            big.insert(
                kimmy_core::Origin::new(NodeId::from_bytes(bytes), kimmy_core::Epoch::ZERO),
                kimmy_core::Hlc::new(1, 0),
            );
        }
        let live: BTreeSet<NodeId> = [node(1)].into();
        let peer = [reached(1, big.clone(), Some(big.clone()), seeded)];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &peer, &big, Some(&live), now)),
            Decision::Kept
        );
        let marker = f.catchup.marker().unwrap();
        assert!(marker.overflowed && marker.seen.len() <= MAX_SEEN);
        // Read back from the file it is still capped and still overflowed.
        let again = CatchUp::open(f._dir.path(), Duration::from_secs(1)).marker().unwrap();
        assert!(again.overflowed);
    }

    #[test]
    fn the_file_is_rewritten_only_when_the_seen_set_grows() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let mine = vector(&[(9, 5)]);
        let peer = [reached(1, vector(&[(1, 5)]), None, block(None))];
        f.catchup.evaluate(&tick(&f.catchup, &peer, &mine, None, now));
        let path = f._dir.path().join(FILE);
        let first = std::fs::metadata(&path).unwrap().modified().unwrap();
        std::thread::sleep(Duration::from_millis(30));
        f.catchup.evaluate(&tick(&f.catchup, &peer, &mine, None, now));
        assert_eq!(
            std::fs::metadata(&path).unwrap().modified().unwrap(),
            first,
            "no growth, no write"
        );
    }

    #[test]
    fn a_standalone_node_discards_a_stale_marker() {
        let f = marked(CatchUpReason::SeededEmpty);
        f.catchup.discard_when_standalone();
        assert!(!f.catchup.is_set());
        assert!(!f._dir.path().join(FILE).exists());
    }

    #[test]
    fn dominance_needs_every_counting_peer_covered() {
        let now = Instant::now();
        let one = reached(1, vector(&[(1, 100)]), None, block(None));
        let two = reached(2, vector(&[(2, 100)]), None, block(None));
        let both = [one, two];
        // Covers the first peer and not the second.
        let f = marked(CatchUpReason::Restored);
        let mine = vector(&[(1, 100)]);
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &both, &mine, None, now)), Decision::Kept);
        let g = marked(CatchUpReason::Restored);
        let mine = vector(&[(1, 100), (2, 100)]);
        assert_eq!(
            g.catchup.evaluate(&tick(&g.catchup, &both, &mine, None, now)),
            Decision::Cleared("dominance")
        );
    }

    /// A marker whose seen set overflowed refuses the mutual clear even when every
    /// other condition holds, and the same tick clears once it has not overflowed.
    #[test]
    fn an_overflowed_marker_refuses_the_mutual_clear_when_all_else_holds() {
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        let only = [reached(1, vector(&[(1, 5)]), Some(mine.clone()), seeded)];

        for overflowed in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let mut marker = Marker::new(CatchUpReason::SeededEmpty);
            marker.overflowed = overflowed;
            write_atomic(&dir.path().join(FILE), &marker.render()).unwrap();
            let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
            let decision = catchup.evaluate(&tick(&catchup, &only, &mine, Some(&live), now));
            let expected = if overflowed { Decision::Kept } else { Decision::Cleared("mutual") };
            assert_eq!(decision, expected, "overflowed: {overflowed}");
        }
    }

    /// A peer SWIM has marked down counts as unreached, however recently a contact
    /// reached it.
    #[test]
    fn a_peer_swim_has_marked_down_is_not_reached() {
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let mine = vector(&[(1, 5), (9, 5)]);
        let only = [reached(1, vector(&[(1, 5)]), Some(mine.clone()), seeded)];
        let down: BTreeSet<NodeId> = BTreeSet::new();
        let up: BTreeSet<NodeId> = [node(1)].into();
        let f = marked(CatchUpReason::SeededEmpty);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&down), now)),
            Decision::Kept
        );
        let g = marked(CatchUpReason::SeededEmpty);
        assert_eq!(
            g.catchup.evaluate(&tick(&g.catchup, &only, &mine, Some(&up), now)),
            Decision::Cleared("mutual")
        );
    }

    /// Coverage runs both ways: what this member serves must be held by the peer as
    /// well as the other way round.
    #[test]
    fn the_mutual_clear_needs_the_peer_to_cover_what_this_member_serves() {
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        // The peer's witnessed vector lacks this member's origin: it has not read
        // what this member holds.
        let lacking = [reached(1, vector(&[(1, 5)]), Some(vector(&[(1, 5)])), seeded.clone())];
        let f = marked(CatchUpReason::SeededEmpty);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &lacking, &mine, Some(&live), now)),
            Decision::Kept
        );
        let covering = [reached(1, vector(&[(1, 5)]), Some(vector(&[(1, 5), (9, 5)])), seeded)];
        let g = marked(CatchUpReason::SeededEmpty);
        assert_eq!(
            g.catchup.evaluate(&tick(&g.catchup, &covering, &mine, Some(&live), now)),
            Decision::Cleared("mutual")
        );
    }

    /// A stronger reason replaces a weaker one and never the other way round, and
    /// the file says which.
    #[test]
    fn a_stronger_reason_replaces_a_weaker_one_and_never_the_other_way() {
        use CatchUpReason::{Restored, SeededEmpty, Snapshot};
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        catchup.mark(SeededEmpty).unwrap();
        assert_eq!(catchup.reason(), Some(SeededEmpty));
        catchup.mark(Snapshot).unwrap();
        assert_eq!(catchup.reason(), Some(Snapshot), "snapshot outranks seeded_empty");
        catchup.mark(Restored).unwrap();
        assert_eq!(catchup.reason(), Some(Restored), "restored outranks snapshot");
        catchup.mark(Snapshot).unwrap();
        catchup.mark(SeededEmpty).unwrap();
        assert_eq!(catchup.reason(), Some(Restored), "a weaker reason changes nothing");
        let file = std::fs::read_to_string(dir.path().join(FILE)).unwrap();
        assert!(file.contains("reason = restored"), "{file}");
    }

    /// The mutual clear judges every peer reached in the window, not the ones this
    /// tick reached: a populated peer reached a moment ago and not now (in health
    /// back-off) still stands between this member and a clear.
    #[test]
    fn the_mutual_clear_judges_a_populated_peer_reached_earlier_in_the_window() {
        let f = marked(CatchUpReason::SeededEmpty);
        let start = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        // Peer 1 is populated and not catching up; peer 2 is as fresh as this member.
        let populated = reached(1, vector(&[(1, 1_000)]), Some(vector(&[(1, 1_000)])), block(None));
        let fresh = |witnessed: &[(u8, u64)]| {
            reached(2, vector(&[(2, 5)]), Some(vector(witnessed)), seeded.clone())
        };
        let mine = vector(&[(9, 5)]);
        let both = [populated, fresh(&[(2, 5), (9, 5)])];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &mine, Some(&live), start)),
            Decision::Kept
        );

        // A second later only the fresh peer is reached, and it and this member hold
        // each other's writes. Peer 1's writes are still missing from this member.
        let converged = vector(&[(2, 5), (9, 5)]);
        let only_fresh = [fresh(&[(2, 5), (9, 5)])];
        let later = start + Duration::from_secs(1);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only_fresh, &converged, Some(&live), later)),
            Decision::Kept,
            "a peer reached in the window and not this tick still counts"
        );
        assert!(f.catchup.is_set());
    }

    /// The same for dominance: an ahead peer reached a moment ago and an empty one
    /// reached now do not clear a member that is behind the first.
    #[test]
    fn dominance_judges_an_ahead_peer_reached_earlier_in_the_window() {
        let f = marked(CatchUpReason::Restored);
        let start = Instant::now();
        let ahead = reached(1, vector(&[(1, 1_000)]), None, block(None));
        let empty = reached(2, vector(&[]), None, block(None));
        let mine = vector(&[(9, 5)]);
        let both = [ahead, empty.clone()];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &mine, None, start)),
            Decision::Kept
        );
        let only_empty = [empty];
        let later = start + Duration::from_secs(1);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only_empty, &mine, None, later)),
            Decision::Kept,
            "the ahead peer, reached in the window, is still ahead"
        );
        // Out of the window, it no longer stands in the way: the wait is 120 s.
        let much_later = start + Duration::from_secs(400);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only_empty, &mine, None, much_later)),
            Decision::Cleared("dominance")
        );
    }

    /// A snapshot under way holds the mutual clear as it holds the dominance clear.
    #[test]
    fn a_snapshot_under_way_holds_the_mutual_clear() {
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        let only = [reached(1, vector(&[(1, 5)]), Some(mine.clone()), seeded)];
        let f = marked(CatchUpReason::SeededEmpty);
        let mut t = tick(&f.catchup, &only, &mine, Some(&live), now);
        t.snapshot_pending = true;
        assert_eq!(f.catchup.evaluate(&t), Decision::Kept);
        t.snapshot_pending = false;
        assert_eq!(f.catchup.evaluate(&t), Decision::Cleared("mutual"));
    }

    /// A contact with this member itself proves nothing: it is filtered out, so a
    /// member that dialled itself is a member that reached nobody.
    #[test]
    fn a_contact_with_this_member_itself_is_no_contact() {
        let f = marked(CatchUpReason::SeededEmpty);
        let now = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let mine = vector(&[(9, 5)]);
        let live = BTreeSet::new();
        let itself = [reached(9, mine.clone(), Some(mine.clone()), seeded)];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &itself, &mine, Some(&live), now)),
            Decision::Kept
        );
        assert!(f.catchup.is_set());
        // And it does not count towards `expected_members`, or restart the wait.
        assert!(f.catchup.reached_within(now).is_empty());
    }

    /// The operator's deletion of the file is not undone by the write that records
    /// members seen: the file stays gone and the marker is cleared.
    #[test]
    fn an_operators_clear_is_not_undone_by_a_write_of_the_seen_set() {
        let f = marked(CatchUpReason::SeededEmpty);
        let path = f._dir.path().join(FILE);
        std::fs::remove_file(&path).unwrap();
        let now = Instant::now();
        let mine = vector(&[(9, 5)]);
        // A tick that names a member this marker has not seen: the seen set grows.
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let one = [reached(1, vector(&[(1, 5)]), None, seeded)];
        f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, now));
        assert!(!path.exists(), "the file the operator removed was recreated");
        assert!(!f.catchup.is_set());
    }

    /// Each condition of the mutual clear is judged against every peer reached in
    /// the window, on its own: a peer reached a moment ago that is not
    /// `seeded_empty` (though it holds nothing this member lacks and lacks nothing
    /// this member holds) holds the clear back.
    #[test]
    fn a_peer_reached_earlier_that_is_not_seeded_empty_holds_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let start = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let mine = vector(&[(9, 5)]);
        // Peer 1 is not catching up, and its vectors are exactly this member's.
        let ordinary = reached(1, vector(&[(9, 5)]), Some(vector(&[(9, 5)])), block(None));
        let fresh = reached(2, vector(&[(9, 5)]), Some(vector(&[(9, 5)])), seeded);
        let both = [ordinary, fresh.clone()];
        // The first tick only records the two (a snapshot is under way, which holds
        // both clears); the second reaches only the fresh one.
        let mut first = tick(&f.catchup, &both, &mine, Some(&live), start);
        first.snapshot_pending = true;
        assert_eq!(f.catchup.evaluate(&first), Decision::Kept);
        let later = start + Duration::from_secs(1);
        let only = [fresh];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), later)),
            Decision::Kept,
            "peer 1, reached in the window, is not seeded_empty"
        );
    }

    /// The same for mutual coverage: a `seeded_empty` peer reached a moment ago
    /// whose writes this member lacks holds the clear back when only another peer
    /// is reached now.
    #[test]
    fn a_peer_reached_earlier_whose_writes_are_missing_holds_the_mutual_clear() {
        let f = marked(CatchUpReason::SeededEmpty);
        let start = Instant::now();
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1), node(2)].into();
        let mine = vector(&[(2, 5), (9, 5)]);
        // Peer 1 holds a write of its own that this member has not read.
        let ahead =
            reached(1, vector(&[(1, 7)]), Some(vector(&[(1, 7), (2, 5), (9, 5)])), seeded.clone());
        let fresh = reached(2, vector(&[(2, 5)]), Some(vector(&[(2, 5), (9, 5)])), seeded);
        let both = [ahead, fresh.clone()];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &both, &mine, Some(&live), start)),
            Decision::Kept
        );
        let later = start + Duration::from_secs(1);
        let only = [fresh];
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), later)),
            Decision::Kept,
            "peer 1's write is missing from this member"
        );
    }

    /// While the replay of the member's own origin is owed by a peer reached in the
    /// window, no rule clears the marker, whatever the tick shows: it may yet find
    /// writes this member lost. It clears once every peer reached in the window has
    /// answered, and not on the strength of the first to.
    #[test]
    fn nothing_clears_until_every_peer_reached_has_answered_the_replay() {
        let now = Instant::now();
        let one = [reached(1, vector(&[(1, 100)]), None, block(None))];
        let mine = vector(&[(1, 100)]);
        let f = marked(CatchUpReason::Restored);
        f.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        assert!(f.catchup.replay_armed());
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, now)), Decision::Kept);
        assert!(f.catchup.is_set());
        f.catchup.replay_finished(node(1));
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, now)),
            Decision::Cleared("dominance")
        );

        // A second peer reached in the window that has not answered holds it, though
        // the first has.
        let two = [
            reached(1, vector(&[(1, 100)]), None, block(None)),
            reached(2, vector(&[(2, 100)]), None, block(None)),
        ];
        let mine = vector(&[(1, 100), (2, 100)]);
        let g = marked(CatchUpReason::Restored);
        g.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        g.catchup.replay_finished(node(1));
        assert_eq!(g.catchup.evaluate(&tick(&g.catchup, &two, &mine, None, now)), Decision::Kept);
        g.catchup.replay_finished(node(2));
        assert_eq!(
            g.catchup.evaluate(&tick(&g.catchup, &two, &mine, None, now)),
            Decision::Cleared("dominance")
        );

        // The mutual clear waits for it too.
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let live: BTreeSet<NodeId> = [node(1)].into();
        let mine = vector(&[(1, 5), (9, 5)]);
        let both = [reached(1, vector(&[(1, 5)]), Some(mine.clone()), seeded)];
        let h = marked(CatchUpReason::SeededEmpty);
        h.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        assert_eq!(
            h.catchup.evaluate(&tick(&h.catchup, &both, &mine, Some(&live), now)),
            Decision::Kept
        );
        h.catchup.replay_finished(node(1));
        assert_eq!(
            h.catchup.evaluate(&tick(&h.catchup, &both, &mine, Some(&live), now)),
            Decision::Cleared("mutual")
        );
    }

    /// The replay against each peer goes on from where it got, and never from behind
    /// the floor; one peer's progress says nothing about another's.
    #[test]
    fn the_replay_goes_on_from_where_it_got_peer_by_peer() {
        let f = marked(CatchUpReason::Restored);
        let floor = kimmy_core::Hlc::new(50, 0);
        f.catchup.arm_replay(floor, None).unwrap();
        let me = node(9);
        let at = |ms: u64, epoch: u64| {
            kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(ms, 0),
                me,
                kimmy_core::Epoch::from_u64(epoch),
            )
        };
        assert_eq!(f.catchup.replay_from(node(1), me), replay_after(floor, me));
        f.catchup.replay_advanced(node(1), at(80, 1));
        assert_eq!(f.catchup.replay_from(node(1), me), at(80, 1));
        f.catchup.replay_advanced(node(1), at(60, 2));
        assert_eq!(f.catchup.replay_from(node(1), me), at(80, 1), "never back");
        // Another epoch of this member at the same HLC is after the cursor, and moves it on.
        assert!(at(80, 2) > f.catchup.replay_from(node(1), me));
        f.catchup.replay_advanced(node(1), at(80, 2));
        assert_eq!(f.catchup.replay_from(node(1), me), at(80, 2));
        f.catchup.replay_advanced(node(1), at(80, 1));
        assert_eq!(f.catchup.replay_from(node(1), me), at(80, 2), "never back within an HLC");
        assert_eq!(
            f.catchup.replay_from(node(2), me),
            replay_after(floor, me),
            "another peer starts at the floor"
        );
    }

    /// The floor is one HLC, and as a cursor it is just after every entry of this member at
    /// it, in every epoch, and just before every one above it: "after the floor" is still "an
    /// HLC above it".
    #[test]
    fn the_floor_as_a_cursor_is_after_every_epoch_at_it_and_before_every_hlc_above_it() {
        let me = node(9);
        let floor = kimmy_core::Hlc::new(50, 7);
        let after = replay_after(floor, me);
        assert_eq!((after.hlc, after.node), (floor, me));
        for epoch in [kimmy_core::Epoch::ZERO, kimmy_core::Epoch::from_u64(u64::MAX)] {
            assert!(kimmy_core::Stamp::new(floor, me, epoch) <= after, "{epoch:?} at the floor");
            assert!(kimmy_core::Stamp::new(floor.successor(), me, epoch) > after);
            assert!(kimmy_core::Stamp::new(floor.successor(), me, kimmy_core::Epoch::ZERO) > after);
        }
        assert!(kimmy_core::Stamp::new(floor, me, kimmy_core::Epoch::MAX) <= after);
    }

    /// The floor is the lowest position any start since the last complete replay
    /// saw at open, and it is on disk: a start that wrote before it reached a peer
    /// does not lose the entries between.
    #[test]
    fn the_replay_floor_is_the_lowest_position_seen_and_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        let first = CatchUp::open(dir.path(), Duration::from_secs(120));
        first.arm_replay(kimmy_core::Hlc::new(50, 3), None).unwrap();
        assert_eq!(first.replay_floor(), kimmy_core::Hlc::new(50, 3));
        assert!(path.exists(), "persisted");
        // The next start opens with the position past what the first run wrote.
        let second = CatchUp::open(dir.path(), Duration::from_secs(120));
        second.arm_replay(kimmy_core::Hlc::new(80, 0), None).unwrap();
        assert_eq!(second.replay_floor(), kimmy_core::Hlc::new(50, 3), "the floor does not rise");
        // A start with a lower position lowers it.
        let third = CatchUp::open(dir.path(), Duration::from_secs(120));
        third.arm_replay(kimmy_core::Hlc::new(20, 0), None).unwrap();
        assert_eq!(third.replay_floor(), kimmy_core::Hlc::new(20, 0));
        assert_eq!(read_replay_floor(&path), Some(kimmy_core::Hlc::new(20, 0)));
    }

    /// The floor is removed when every member that can answer has answered or has
    /// left (ADR-212), and not before: not on the first answer, not while a live
    /// member has not answered, and not while a member that has not answered has
    /// been gone for less than the dwell. Nothing names an absent origin, so the
    /// start-race guard is not what holds it.
    #[test]
    fn the_replay_floor_is_removed_only_when_every_member_that_can_answer_has_answered_or_left() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let dwell = catchup.dwell();

        catchup.replay_settle();
        assert!(path.exists() && catchup.replay_armed(), "nobody has answered");
        note(&catchup, &[1, 2, 9], &[1], t0);
        catchup.replay_finished(node(1));
        catchup.replay_settle();
        assert!(path.exists() && catchup.replay_armed(), "member 2 has not answered");

        // Member 2 leaves the live set: it is waited on for the dwell.
        let t1 = t0 + Duration::from_secs(5);
        for at in [t1, t1 + dwell - Duration::from_secs(1)] {
            note(&catchup, &[1, 9], &[], at);
            catchup.replay_settle();
            assert!(path.exists() && catchup.replay_armed(), "member 2 has not been gone long");
        }
        note(&catchup, &[1, 9], &[], t1 + dwell);
        catchup.replay_settle();
        assert!(!path.exists() && !catchup.replay_armed(), "member 2 has left");
    }

    /// A peer reached in the run that has not answered holds the floor after it
    /// has left SWIM's set, for the dwell (ADR-212): it may still hold what was
    /// lost. Past the dwell it has left, and the floor goes.
    #[test]
    fn a_peer_reached_and_never_answered_holds_the_floor_through_the_dwell() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let dwell = catchup.dwell();
        note(&catchup, &[1, 2], &[1, 2], t0);
        catchup.replay_finished(node(1));
        let t1 = t0 + Duration::from_secs(5);
        for at in [t1, t1 + dwell - Duration::from_secs(1)] {
            note(&catchup, &[1], &[], at);
            catchup.replay_settle();
            assert!(catchup.replay_armed(), "peer 2 was reached and has not answered");
        }
        note(&catchup, &[1], &[], t1 + dwell);
        catchup.replay_settle();
        assert!(!catchup.replay_armed(), "gone for the dwell, it has left");
    }

    /// **The control for the inbound replay (ADR-212's addendum).** A peer the cluster
    /// still lists that never answers holds the replay armed for as long as it is
    /// listed, however far past the dwell and the wait the clock goes: on a clock that
    /// is only ever moved by hand, ten dwells later it is still owed. What ends the
    /// hold is an answer, which a peer's own contact on this member now supplies
    /// (`replay_finished`) where the member could not dial it; and the same call
    /// with the peer already gone for the dwell is the release the old build had.
    #[test]
    fn a_listed_peer_that_never_answers_holds_the_replay_until_it_answers() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let dwell = catchup.dwell();
        note(&catchup, &[1, 2], &[1, 2], t0);
        catchup.replay_finished(node(1));
        for dwells in 1..=100u32 {
            note(&catchup, &[1, 2], &[], t0 + dwell * dwells);
            catchup.replay_settle();
            assert!(catchup.replay_armed(), "peer 2 is listed and has not answered: {dwells}");
        }
        assert!(!catchup.replay_answered(node(2)));
        // Its answer, however it arrives, ends the hold.
        catchup.replay_finished(node(2));
        note(&catchup, &[1, 2], &[], t0 + dwell * 101);
        catchup.replay_settle();
        assert!(!catchup.replay_armed(), "answered by both");
    }

    /// The floor is no older than what a peer keeping the oplog for the retention
    /// can serve, and the clamp is what is persisted; with no retention it is left.
    #[test]
    fn the_replay_floor_is_clamped_to_what_the_peers_still_hold() {
        let dir = tempfile::tempdir().unwrap();
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(1_000, 0)).unwrap();
        let hour = Duration::from_secs(3600);
        let now = kimmy_storage::physical_now_ms();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        catchup.arm_replay(kimmy_core::Hlc::new(2_000, 0), Some(hour)).unwrap();
        let floor = catchup.replay_floor();
        assert!(floor.wall_ms + 3_600_000 >= now, "clamped up to the retention: {floor:?}");
        assert!(floor.wall_ms + 3_600_000 <= now + 10_000, "and no further: {floor:?}");
        assert_eq!(read_replay_floor(&dir.path().join(REPLAY_FLOOR_FILE)), Some(floor));
        assert!(catchup.replay_from(node(1), node(9)) >= replay_after(floor, node(9)));

        let bare = tempfile::tempdir().unwrap();
        write_replay_floor(bare.path(), kimmy_core::Hlc::new(1_000, 0)).unwrap();
        let unclamped = CatchUp::open(bare.path(), Duration::from_secs(120));
        unclamped.arm_replay(kimmy_core::Hlc::new(2_000, 0), None).unwrap();
        assert_eq!(unclamped.replay_floor(), kimmy_core::Hlc::new(1_000, 0));
    }

    /// The position the replay asks from moves on with the retention as the run
    /// does: a peer that answered `BeyondHorizon` is asked from a later position
    /// next round, not from the same one.
    #[test]
    fn the_replay_asks_from_a_position_that_moves_on_with_the_retention() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let retention = Duration::from_millis(200);
        catchup.arm_replay(kimmy_core::Hlc::ZERO, Some(retention)).unwrap();
        let first = catchup.replay_from(node(1), node(9)).hlc;
        std::thread::sleep(Duration::from_millis(300));
        let later = catchup.replay_from(node(1), node(9)).hlc;
        assert!(later.wall_ms >= first.wall_ms + 250, "{first:?} then {later:?}");
        assert!(catchup.replay_floor() <= first, "the persisted floor does not move");
    }

    /// A floor file that cannot be read is the lowest floor, not no floor; a floor
    /// that cannot be written fails the arm.
    #[test]
    fn an_unreadable_floor_is_the_lowest_and_an_unwritable_one_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        // A directory where the file should be: reading it fails, but not as a
        // missing file does.
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        std::fs::create_dir(&path).unwrap();
        assert_eq!(read_replay_floor(&path), Some(kimmy_core::Hlc::ZERO));
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        assert_eq!(catchup.replay_floor(), kimmy_core::Hlc::ZERO);

        assert_eq!(read_replay_floor(&dir.path().join("absent")), None);
        let missing =
            CatchUp::open(&dir.path().join("no-such-directory"), Duration::from_secs(120));
        assert!(missing.arm_replay(kimmy_core::Hlc::new(50, 0), None).is_err());
        assert!(!missing.replay_armed(), "a floor that could not be written arms nothing");
    }

    /// A member SWIM lists live that has not answered the replay holds the clear,
    /// though every peer reached has: it may be the one that holds what was lost.
    #[test]
    fn a_live_member_that_has_not_answered_holds_the_clear() {
        let now = Instant::now();
        let one = [reached(1, vector(&[(1, 100)]), None, block(None))];
        let mine = vector(&[(1, 100)]);
        let live: BTreeSet<NodeId> = [node(1), node(2), node(9)].into();
        let f = marked(CatchUpReason::Restored);
        f.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        f.catchup.replay_finished(node(1));
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &mine, Some(&live), now)),
            Decision::Kept,
            "member 2 is live and has not answered"
        );
        f.catchup.replay_finished(node(2));
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &mine, Some(&live), now)),
            Decision::Cleared("dominance"),
            "this member is not one it waits on"
        );
    }

    /// A `BeyondHorizon` answer is reported once per peer and is not an answer.
    /// After the peer refuses for the whole wait, the peer stays owing and a
    /// whole-database state pull is planned (`Horizon::PlanStatePull`); a later
    /// refusal changes nothing (`Horizon::Again`), and a page served in between
    /// starts the count again.
    #[test]
    fn a_horizon_answer_is_reported_once_and_ends_after_the_wait() {
        let f = marked(CatchUpReason::Restored);
        let t0 = Instant::now();
        let wait = Duration::from_secs(120);
        f.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        assert_eq!(f.catchup.replay_beyond_horizon(node(1), t0), Horizon::First);
        assert_eq!(f.catchup.replay_beyond_horizon(node(1), t0 + wait / 2), Horizon::Again);
        assert!(!f.catchup.replay_answered(node(1)));
        assert_eq!(f.catchup.replay_beyond_horizon(node(2), t0), Horizon::First);
        assert_eq!(f.catchup.replay_beyond_horizon(node(1), t0 + wait), Horizon::PlanStatePull);
        assert!(
            !f.catchup.replay_answered(node(1)),
            "peer stays owing until a whole pull or fallback answers it"
        );
        assert_eq!(f.catchup.replay_horizon_due_at(node(1)), Some(t0 + wait));
        assert_eq!(
            f.catchup.replay_beyond_horizon(node(1), t0 + wait + Duration::from_secs(5)),
            Horizon::Again,
            "a later refusal changes nothing once the pull is due"
        );
        assert!(!f.catchup.replay_answered(node(2)));

        // An answer between two horizons starts the count again.
        f.catchup.replay_advanced(
            node(2),
            kimmy_core::Stamp::new(kimmy_core::Hlc::new(60, 0), node(9), kimmy_core::Epoch::ZERO),
        );
        assert_eq!(f.catchup.replay_beyond_horizon(node(2), t0 + wait), Horizon::Again);
        assert_eq!(
            f.catchup.replay_beyond_horizon(node(2), t0 + wait * 2 - Duration::from_secs(1)),
            Horizon::Again
        );
        assert!(!f.catchup.replay_answered(node(2)));
    }

    /// A peer reached that answers a horizon past the wait stays owing until a whole
    /// pull begun after the wait (or the unstarted/three-strike fallback) answers it;
    /// once answered, the clear is judged as for any other peer.
    #[test]
    fn a_peer_the_replay_has_given_up_on_no_longer_holds_the_clear() {
        let f = marked(CatchUpReason::Restored);
        let t0 = Instant::now();
        let wait = Duration::from_secs(120);
        let one = [reached(1, vector(&[(1, 100)]), None, block(None))];
        let mine = vector(&[(1, 100)]);
        f.catchup.arm_replay(kimmy_core::Hlc::new(50, 0), None).unwrap();
        f.catchup.replay_beyond_horizon(node(1), t0);
        assert_eq!(f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, t0)), Decision::Kept);
        assert_eq!(f.catchup.replay_beyond_horizon(node(1), t0 + wait), Horizon::PlanStatePull);
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, t0 + wait)),
            Decision::Kept,
            "peer still owes until its whole pull or fallback answers"
        );
        assert!(f.catchup.give_up_horizon_unstarted(node(1)));
        assert_eq!(
            f.catchup.evaluate(&tick(&f.catchup, &one, &mine, None, t0 + wait)),
            Decision::Cleared("dominance")
        );
    }

    /// A member serving as `unknown` (no counting peer for the wait) that is then
    /// shown a loss of its own writes refuses requests again, and wakes what waits
    /// on the gate: a proof is knowledge, whatever reason the marker held.
    #[test]
    fn a_proven_loss_while_unknown_gates_again() {
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_millis(1));
        catchup.first_tick(Instant::now());
        std::thread::sleep(Duration::from_millis(5));
        assert!(catchup.unknown(Instant::now()), "premise: the wait has run out");
        let mut changes = catchup.subscribe();
        changes.mark_unchanged();
        // Judged at an instant taken before the mark: the mark restarts the wait
        // from a later one, so a stall here cannot open the gate again.
        let at = Instant::now();
        catchup.mark(CatchUpReason::Restored).unwrap();
        assert!(catchup.gated(at), "a proven loss gates again");
        assert!(changes.has_changed().unwrap(), "and wakes what waits on the gate");
    }

    #[test]
    fn a_replay_floor_path_that_cannot_take_a_file_is_refused_before_the_open() {
        let dir = tempfile::tempdir().unwrap();
        check_replay_floor_writable(dir.path()).expect("an absent floor can be written");
        assert!(!dir.path().join("kimmy.replay-floor.tmp").exists(), "the probe cleans up");
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(1, 0)).unwrap();
        check_replay_floor_writable(dir.path()).expect("a regular file is replaced");

        let floor_is_a_directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(floor_is_a_directory.path().join(REPLAY_FLOOR_FILE)).unwrap();
        let refused = check_replay_floor_writable(floor_is_a_directory.path()).unwrap_err();
        assert!(refused.to_string().contains("not a regular file"), "{refused}");

        let tmp_is_a_directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(tmp_is_a_directory.path().join("kimmy.replay-floor.tmp")).unwrap();
        assert!(check_replay_floor_writable(tmp_is_a_directory.path()).is_err());

        assert!(check_replay_floor_writable(&dir.path().join("absent")).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_link_planted_at_the_temporary_name_is_replaced_not_followed() {
        let outside = tempfile::tempdir().unwrap();
        let target = outside.path().join("precious");
        std::fs::write(&target, "not the floor").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("kimmy.replay-floor.tmp");
        std::os::unix::fs::symlink(&target, &tmp).unwrap();

        check_replay_floor_writable(dir.path()).expect("the probe replaces the link");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "not the floor");
        assert!(!tmp.exists() && tmp.symlink_metadata().is_err(), "the probe removes what it made");

        std::os::unix::fs::symlink(&target, &tmp).unwrap();
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(7, 0)).expect("the write succeeds");
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "not the floor");
        assert_eq!(
            read_replay_floor(&dir.path().join(REPLAY_FLOOR_FILE)),
            Some(kimmy_core::Hlc::new(7, 0))
        );
        assert!(tmp.symlink_metadata().is_err(), "no temporary file is left");
    }

    #[test]
    fn a_write_whose_rename_fails_leaves_no_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        // A directory at the target: the temporary file is written, then the
        // rename over it is refused.
        let floor = dir.path().join(REPLAY_FLOOR_FILE);
        std::fs::create_dir(&floor).unwrap();
        assert!(write_replay_floor_file(&floor, kimmy_core::Hlc::new(1, 0)).is_err());
        assert!(!dir.path().join("kimmy.replay-floor.tmp").exists(), "the floor's temporary file");

        let marker = dir.path().join(FILE);
        std::fs::create_dir(&marker).unwrap();
        assert!(write_atomic(&marker, "reason = \"restored\"\n").is_err());
        assert!(!dir.path().join(format!("{FILE}.tmp")).exists(), "the marker's temporary file");
    }

    /// A member with clustering off forgets the replay and its floor.
    #[test]
    fn a_standalone_start_forgets_the_replay_floor() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(50, 0)).unwrap();
        catchup.forget_replay();
        assert!(!dir.path().join(REPLAY_FLOOR_FILE).exists());
        assert!(!catchup.replay_armed());
    }

    /// A peer reached earlier that is catching up for another reason (`restored`
    /// or `snapshot`) holds the mutual clear when only a `seeded_empty` peer is
    /// reached now: the rule is for a cluster of members that all started from
    /// nothing, and one that is restored or streaming a snapshot is not one.
    #[test]
    fn a_peer_reached_earlier_that_is_restored_or_snapshotting_holds_the_mutual_clear() {
        for other in [CatchUpReason::Restored, CatchUpReason::Snapshot] {
            let f = marked(CatchUpReason::SeededEmpty);
            let start = Instant::now();
            let seeded = block(Some(CatchUpReason::SeededEmpty));
            let live: BTreeSet<NodeId> = [node(1), node(2)].into();
            let mine = vector(&[(9, 5)]);
            let elsewhere =
                reached(1, vector(&[(9, 5)]), Some(vector(&[(9, 5)])), block(Some(other)));
            let fresh = reached(2, vector(&[(9, 5)]), Some(vector(&[(9, 5)])), seeded);
            let both = [elsewhere, fresh.clone()];
            // The first tick only records them (a snapshot is under way).
            let mut first = tick(&f.catchup, &both, &mine, Some(&live), start);
            first.snapshot_pending = true;
            assert_eq!(f.catchup.evaluate(&first), Decision::Kept);
            let later = start + Duration::from_secs(1);
            let only = [fresh];
            assert_eq!(
                f.catchup.evaluate(&tick(&f.catchup, &only, &mine, Some(&live), later)),
                Decision::Kept,
                "peer 1 is catching up for {other:?}, and was reached in the window"
            );
        }
    }

    // -----------------------------------------------------------------------
    // ADR-212: the owed set, the latch, the guard, the dwell
    // -----------------------------------------------------------------------

    const WAIT: Duration = Duration::from_secs(120);

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// Peer 1 (B): not catching up, with nothing of other origins in its vectors.
    fn peer_b() -> Reached {
        reached(1, vector(&[(1, 100)]), None, block(None))
    }

    /// This member's vectors: it covers B.
    fn covering() -> VersionVector {
        vector(&[(1, 100), (9, 200)])
    }

    /// One tick as the loop judges it (`peers::judge_catch_up_at`): note the
    /// members, settle, evaluate, with SWIM listing `live`.
    fn judge(
        catchup: &CatchUp,
        live: &Members,
        reached: &[Reached],
        mine: &VersionVector,
        now: Instant,
    ) -> Decision {
        judge_expecting(catchup, live, reached, mine, None, now)
    }

    fn judge_expecting(
        catchup: &CatchUp,
        live: &Members,
        reached: &[Reached],
        mine: &VersionVector,
        expected_members: Option<usize>,
        now: Instant,
    ) -> Decision {
        catchup.replay_note_members(&ReplayTick {
            me: node(9),
            members: Some(live),
            reached,
            expected_members,
            now,
        });
        if catchup.replay_armed() {
            catchup.replay_settle();
        }
        catchup.refresh();
        let ids = live.node_ids();
        let mut t = tick(catchup, reached, mine, Some(&ids), now);
        t.expected_members = expected_members;
        catchup.evaluate(&t)
    }

    /// The same, with membership off.
    fn judge_without_membership(
        catchup: &CatchUp,
        reached: &[Reached],
        mine: &VersionVector,
        expected_members: Option<usize>,
        now: Instant,
    ) -> Decision {
        catchup.replay_note_members(&ReplayTick {
            me: node(9),
            members: None,
            reached,
            expected_members,
            now,
        });
        if catchup.replay_armed() {
            catchup.replay_settle();
        }
        catchup.refresh();
        let mut t = tick(catchup, reached, mine, None, now);
        t.expected_members = expected_members;
        catchup.evaluate(&t)
    }

    /// A member marked `reason` by a file an earlier run left, with the wait
    /// `wait`, its replay armed at `t0` and B having answered it.
    fn armed_with(reason: CatchUpReason, wait: Duration) -> (Fixture, Instant) {
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), reason).unwrap();
        let catchup = CatchUp::open(dir.path(), wait);
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        (Fixture { _dir: dir, catchup }, t0)
    }

    fn restored_armed() -> (Fixture, Instant) {
        armed_with(CatchUpReason::Restored, WAIT)
    }

    fn floor_on_disk(f: &Fixture) -> bool {
        f._dir.path().join(REPLAY_FLOOR_FILE).exists()
    }

    /// Drive a restored member into `unknown (owed)`: B reached and answered, C
    /// (node 2) listed live from `t0 + 5 s` and never answering, judged at
    /// `t0 + 5 s` and `t0 + 130 s`.
    fn latched() -> (Fixture, Instant) {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2]);
        let b = [peer_b()];
        assert_eq!(judge(&f.catchup, &live, &b, &covering(), t0 + secs(5)), Decision::Kept);
        assert_eq!(judge(&f.catchup, &live, &b, &covering(), t0 + secs(130)), Decision::Kept);
        assert_eq!(
            f.catchup.unknown_because(t0 + secs(130)),
            Some(UnknownCause::OwedReplay),
            "premise: C owes the replay past its hold"
        );
        (f, t0)
    }

    /// Every event a test's subscriber saw: its level, its message, and its other
    /// fields by name.
    type Event = (tracing::Level, String, BTreeMap<String, String>);

    #[derive(Clone, Default)]
    struct Events(Arc<std::sync::Mutex<Vec<Event>>>);

    impl Events {
        fn matching(&self, text: &str) -> Vec<Event> {
            self.0.lock().unwrap().iter().filter(|(_, m, _)| m.contains(text)).cloned().collect()
        }
    }

    impl tracing::Subscriber for Events {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
            tracing::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            #[derive(Default)]
            struct Fields(String, BTreeMap<String, String>);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    } else {
                        self.1.insert(field.name().to_string(), format!("{value:?}"));
                    }
                }
            }
            let mut fields = Fields::default();
            event.record(&mut fields);
            self.0.lock().unwrap().push((*event.metadata().level(), fields.0, fields.1));
        }
        fn enter(&self, _: &tracing::Id) {}
        fn exit(&self, _: &tracing::Id) {}
    }

    /// A member SWIM lists live that never answers the replay holds the
    /// clear for the wait from the later of the arming and its first being seen,
    /// and past that the member serves as `unknown`, owned work still off, until
    /// it answers or has left; the floor is kept.
    #[test]
    fn a_live_member_that_never_answers_holds_the_clear_for_the_wait_and_then_serves_as_unknown() {
        let (f, t0) = restored_armed();
        let b = [peer_b()];
        let live_two = members_of(&[1, 2]);
        for at in [0, 100, 119] {
            let now = t0 + secs(at);
            assert_eq!(judge(&f.catchup, &live_two, &b, &covering(), now), Decision::Kept);
            assert!(f.catchup.gated(now), "{at} s: member 2 is live and has not answered");
        }
        // A member first seen live later holds it for the wait from then.
        let live_three = members_of(&[1, 2, 3]);
        assert_eq!(judge(&f.catchup, &live_three, &b, &covering(), t0 + secs(130)), Decision::Kept);
        assert!(f.catchup.gated(t0 + secs(130)));
        assert_eq!(judge(&f.catchup, &live_three, &b, &covering(), t0 + secs(249)), Decision::Kept);
        assert!(f.catchup.gated(t0 + secs(249)), "member 3 holds it from when it was first seen");

        let past = t0 + WAIT * 2 + secs(11);
        assert_eq!(judge(&f.catchup, &live_three, &b, &covering(), past), Decision::Kept);
        assert!(f.catchup.unknown(past) && !f.catchup.gated(past), "it serves as unknown");
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::OwedReplay));
        assert_eq!(f.catchup.owed_members(), [node(2), node(3)]);
        assert!(f.catchup.is_set(), "owner work stays off");
        assert!(floor_on_disk(&f), "the floor is kept");
        assert!(!f.catchup.replay_answered(node(2)), "and member 2 is still asked when reached");
    }

    /// One tick on which SWIM has an owing member down, inside
    /// its hold or past it, neither settles the replay nor clears: the floor stays,
    /// and once it is back the transport asks it. The guard passes here (no vector
    /// names an absent origin, `expected_members` unset), so it is the owed set
    /// that holds, and not the guard.
    #[test]
    fn one_swim_down_tick_of_an_owing_member_neither_settles_the_replay_nor_clears() {
        let b = [peer_b()];
        for (down_at, inside) in [(10, true), (135, false)] {
            let (f, t0) = restored_armed();
            let members = members_of(&[1, 2]);
            assert_eq!(judge(&f.catchup, &members, &b, &covering(), t0 + secs(5)), Decision::Kept);
            if !inside {
                judge(&f.catchup, &members, &b, &covering(), t0 + secs(130));
                assert_eq!(
                    f.catchup.unknown_because(t0 + secs(130)),
                    Some(UnknownCause::OwedReplay)
                );
            }
            let down = t0 + secs(down_at);
            members.remove_for_test(&addr(2));
            assert_eq!(
                judge(&f.catchup, &members, &b, &covering(), down),
                Decision::Kept,
                "inside the hold: {inside}"
            );
            assert!(floor_on_disk(&f), "inside the hold: {inside}: the floor is kept");
            assert!(f.catchup.replay_armed(), "inside the hold: {inside}");
            assert!(f.catchup.is_set(), "inside the hold: {inside}");
            assert_eq!(f.catchup.gated(down), inside, "gated inside the hold, owed past it");

            let back = down + secs(5);
            members.insert_for_test(addr(2), node(2));
            assert_eq!(judge(&f.catchup, &members, &b, &covering(), back), Decision::Kept);
            assert!(
                f.catchup.replay_armed() && !f.catchup.replay_answered(node(2)),
                "inside the hold: {inside}: the transport asks C when it is back"
            );
        }
    }

    /// An owing member absent for less than the dwell still owes; at the
    /// dwell it has left: it is released, the floor goes (B answered), and the
    /// covering tick clears.
    #[test]
    fn an_owing_member_gone_for_the_dwell_has_left() {
        let (f, t0) = restored_armed();
        let dwell = f.catchup.dwell();
        assert_eq!(dwell, DWELL_FLOOR, "the wait is shorter than the floor");
        let b = [peer_b()];
        let members = members_of(&[1, 2]);
        judge(&f.catchup, &members, &b, &covering(), t0 + secs(5));
        let gone = t0 + secs(10);
        members.remove_for_test(&addr(2));
        for at in [gone, gone + dwell - secs(1)] {
            assert_eq!(judge(&f.catchup, &members, &b, &covering(), at), Decision::Kept);
            assert_eq!(f.catchup.owed_members(), [node(2)], "still owing");
            assert!(floor_on_disk(&f));
        }
        assert_eq!(
            judge(&f.catchup, &members, &b, &covering(), gone + dwell),
            Decision::Cleared("dominance"),
            "released at the dwell, and the covering tick clears"
        );
        assert!(f.catchup.owed_members().is_empty());
        assert!(!floor_on_disk(&f) && !f.catchup.replay_armed(), "the floor goes");
    }

    /// The dwell counts continuous absence: a return restarts it, though
    /// the absences add up to more than the dwell.
    #[test]
    fn a_return_inside_the_dwell_restarts_it() {
        let (f, t0) = restored_armed();
        let b = [peer_b()];
        let members = members_of(&[1, 2]);
        judge(&f.catchup, &members, &b, &covering(), t0 + secs(5));
        let gone = t0 + secs(10);
        members.remove_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone);
        judge(&f.catchup, &members, &b, &covering(), gone + secs(400));
        members.insert_for_test(addr(2), node(2));
        judge(&f.catchup, &members, &b, &covering(), gone + secs(401));
        members.remove_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone + secs(402));
        let later = gone + secs(402) + f.catchup.dwell() - secs(1);
        assert_eq!(judge(&f.catchup, &members, &b, &covering(), later), Decision::Kept);
        assert_eq!(f.catchup.owed_members(), [node(2)], "absent 400 s, back, absent 599 s");
        assert!(floor_on_disk(&f));
    }

    /// A suspect member is still in SWIM's set, so it is present: it owes
    /// for as long as it is listed, however long that is.
    #[test]
    fn a_suspect_member_is_present() {
        let (f, t0) = restored_armed();
        let b = [peer_b()];
        let listed = members_of(&[1, 2]);
        for at in [5, 300, 700, 1_500] {
            assert_eq!(judge(&f.catchup, &listed, &b, &covering(), t0 + secs(at)), Decision::Kept);
        }
        assert_eq!(f.catchup.owed_members(), [node(2)]);
        assert!(floor_on_disk(&f));
    }

    /// A peer reached by a contact that SWIM has not listed owes until it
    /// has been unreached for the dwell; with membership off, presence is being
    /// reached at that tick.
    #[test]
    fn a_reached_member_that_swim_has_not_listed_owes_and_is_released_after_the_dwell_unreached() {
        for membership in [true, false] {
            let (f, t0) = restored_armed();
            let dwell = f.catchup.dwell();
            let listed = members_of(&[1]);
            let with_three = [peer_b(), reached(3, vector(&[(3, 10)]), None, block(None))];
            let b = [peer_b()];
            let mine = vector(&[(1, 100), (3, 10), (9, 200)]);
            let run = |reached: &[Reached], at: Instant| {
                if membership {
                    judge(&f.catchup, &listed, reached, &mine, at)
                } else {
                    judge_without_membership(&f.catchup, reached, &mine, None, at)
                }
            };
            assert_eq!(run(&with_three, t0 + secs(5)), Decision::Kept, "{membership}");
            let unreached = t0 + secs(10);
            assert_eq!(run(&b, unreached), Decision::Kept);
            assert_eq!(run(&b, unreached + dwell - secs(1)), Decision::Kept, "{membership}");
            assert_eq!(f.catchup.owed_members(), [node(3)], "{membership}");
            assert_eq!(
                run(&b, unreached + dwell),
                Decision::Cleared("dominance"),
                "membership {membership}: unreached for the dwell, it has left"
            );
        }
    }

    /// An owing member that answers lets the clear happen at once.
    #[test]
    fn an_owing_member_that_answers_lets_the_clear_happen() {
        let (f, t0) = restored_armed();
        let b = [peer_b()];
        let live = members_of(&[1, 2]);
        assert_eq!(judge(&f.catchup, &live, &b, &covering(), t0 + secs(5)), Decision::Kept);
        f.catchup.replay_finished(node(2));
        assert_eq!(
            judge(&f.catchup, &live, &b, &covering(), t0 + secs(10)),
            Decision::Cleared("dominance")
        );
    }

    /// A member refusing `BeyondHorizon` for the whole wait stays owing until its
    /// whole pull or unstarted fallback answers it, at which point it counts as answered.
    #[test]
    fn a_member_given_up_on_after_beyond_horizon_counts_as_answered() {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2]);
        let both = [peer_b(), reached(2, vector(&[(2, 10)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 10), (9, 200)]);
        assert_eq!(f.catchup.replay_beyond_horizon(node(2), t0), Horizon::First);
        assert_eq!(judge(&f.catchup, &live, &both, &mine, t0 + secs(5)), Decision::Kept);
        assert_eq!(f.catchup.replay_beyond_horizon(node(2), t0 + WAIT), Horizon::PlanStatePull);
        assert_eq!(
            judge(&f.catchup, &live, &both, &mine, t0 + WAIT + secs(1)),
            Decision::Kept,
            "still owing until the whole pull or fallback answers"
        );
        assert!(f.catchup.replay_answered_by_whole_pull(node(2), t0 + WAIT + secs(1)));
        assert_eq!(
            judge(&f.catchup, &live, &both, &mine, t0 + WAIT + secs(2)),
            Decision::Cleared("dominance")
        );
    }

    /// While latched, a counting peer that is ahead neither closes the gate
    /// nor wakes what waits on it: the latch can hide only lag.
    #[test]
    fn a_counting_peer_ahead_does_not_close_an_owed_unknown_gate_nor_wake_streams() {
        let (f, t0) = latched();
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        let ahead = [reached(1, vector(&[(1, 500)]), None, block(None))];
        let at = t0 + secs(135);
        assert_eq!(
            judge(&f.catchup, &members_of(&[1, 2]), &ahead, &covering(), at),
            Decision::Kept
        );
        assert!(!f.catchup.gated(at), "the latch holds the gate open");
        assert_eq!(f.catchup.unknown_because(at), Some(UnknownCause::OwedReplay));
        assert!(!changes.has_changed().unwrap(), "and no stream was woken");
    }

    /// A newly reached peer far ahead leaves the member `unknown (owed)`.
    #[test]
    fn a_newly_reached_peer_far_ahead_leaves_owed_unknown_and_readyz_says_owed() {
        let (f, t0) = latched();
        let far = [peer_b(), reached(3, vector(&[(3, 9_000)]), None, block(None))];
        let at = t0 + secs(135);
        assert_eq!(
            judge(&f.catchup, &members_of(&[1, 2, 3]), &far, &covering(), at),
            Decision::Kept
        );
        assert!(!f.catchup.gated(at));
        assert_eq!(f.catchup.unknown_because(at), Some(UnknownCause::OwedReplay));
        assert_eq!(f.catchup.owed_members(), [node(2), node(3)]);
    }

    /// `mark()` gates again in both `unknown` causes, a snapshot under
    /// `restored` gates once, and an equal reason does not rewrite the file.
    #[test]
    fn mark_regates_in_both_unknown_causes() {
        // `owed_replay`.
        let (f, t0) = latched();
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        let at = t0 + secs(136);
        f.catchup.mark_at(CatchUpReason::Restored, at).unwrap();
        assert!(f.catchup.gated(at), "owed_replay: gated again");
        assert!(changes.has_changed().unwrap(), "owed_replay: streams woken");

        // `no_counting_peer`: the wait has run out at a virtual instant.
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup.first_tick(Instant::now());
        let past = Instant::now() + WAIT + secs(10);
        assert!(catchup.unknown(past), "premise");
        let path = dir.path().join(FILE);
        #[cfg(unix)]
        let inode = std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&path).unwrap());
        catchup.mark_at(CatchUpReason::Restored, past).unwrap();
        assert!(catchup.gated(past), "no_counting_peer: gated again");
        #[cfg(unix)]
        assert_eq!(
            std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(&path).unwrap()),
            inode,
            "an equal reason does not rewrite the file"
        );

        // A snapshot under `restored` gates the first time, and only the first.
        let later = past + WAIT + secs(10);
        assert!(catchup.unknown(later), "premise");
        catchup.mark_at(CatchUpReason::Snapshot, later).unwrap();
        assert!(catchup.gated(later), "a snapshot that has started gates");
        assert_eq!(catchup.reason(), Some(CatchUpReason::Restored), "the reason stays");
        let again = later + WAIT + secs(10);
        catchup.mark_at(CatchUpReason::Snapshot, again).unwrap();
        assert!(catchup.unknown(again), "a resumed snapshot does not gate again");
    }

    /// A repeated proof of the same lost entries does not gate again;
    /// entries not proven before do.
    #[test]
    fn a_repeated_proof_does_not_regate() {
        let (f, t0) = latched();
        let s5 = kimmy_core::Hlc::new(5, 0);
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        let t = t0 + secs(131);
        f.catchup.mark_proven(CatchUpReason::Restored, node(2), s5, t).unwrap();
        assert!(f.catchup.gated(t), "the first proof gates");
        assert!(changes.has_changed().unwrap());
        changes.mark_unchanged();

        let live = members_of(&[1, 2]);
        assert_eq!(judge(&f.catchup, &live, &[peer_b()], &covering(), t + secs(5)), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(t + secs(5)), Some(UnknownCause::OwedReplay));

        f.catchup.mark_proven(CatchUpReason::Restored, node(2), s5, t + secs(6)).unwrap();
        assert!(!f.catchup.gated(t + secs(6)), "the same proof again does not gate");
        assert!(!changes.has_changed().unwrap(), "nor wake the streams");

        let s6 = kimmy_core::Hlc::new(6, 0);
        f.catchup.mark_proven(CatchUpReason::Restored, node(2), s6, t + secs(7)).unwrap();
        assert!(f.catchup.gated(t + secs(7)), "a loss not proven before gates");
    }

    /// The operator's clear resets the latch: a later mark gates, it does
    /// not inherit the open state.
    #[test]
    fn clear_resets_the_latch() {
        let (f, t0) = latched();
        std::fs::remove_file(f._dir.path().join(FILE)).unwrap();
        f.catchup.refresh();
        assert!(!f.catchup.is_set());
        let at = t0 + secs(140);
        f.catchup.mark_at(CatchUpReason::Restored, at).unwrap();
        assert!(f.catchup.gated(at), "gated, not unknown");
        assert_eq!(f.catchup.unknown_because(at), None);
    }

    /// `unknown (owed)` clears only on a tick on which a clear rule holds,
    /// not when the owed set empties.
    #[test]
    fn owed_unknown_clears_only_on_a_covering_tick() {
        let (f, t0) = latched();
        f.catchup.replay_finished(node(2));
        assert!(f.catchup.is_set(), "an answer alone clears nothing");
        let live = members_of(&[1, 2]);
        let nobody: [Reached; 0] = [];
        assert_eq!(judge(&f.catchup, &live, &nobody, &covering(), t0 + secs(135)), Decision::Kept);
        assert!(f.catchup.is_set(), "a tick that reached nobody clears nothing");
        assert_eq!(
            judge(&f.catchup, &live, &[peer_b()], &covering(), t0 + secs(140)),
            Decision::Cleared("dominance")
        );
    }

    /// A member first seen live while the member is `unknown (owed)` owes
    /// at once, inside its own hold, and does not gate it again.
    #[test]
    fn a_member_first_seen_live_while_unknown_joins_without_regating() {
        let (f, t0) = latched();
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        let at = t0 + secs(135);
        assert_eq!(
            judge(&f.catchup, &members_of(&[1, 2, 3]), &[peer_b()], &covering(), at),
            Decision::Kept
        );
        assert!(!f.catchup.gated(at), "no re-gate");
        assert_eq!(f.catchup.unknown_because(at), Some(UnknownCause::OwedReplay));
        assert_eq!(f.catchup.owed_members(), [node(2), node(3)]);
        assert!(!changes.has_changed().unwrap());
    }

    /// A peer reached every tick that never finishes the replay
    /// (its entries name a collection not here yet, or the budget runs out) holds
    /// the member gated only for its hold; past it the member serves as unknown.
    #[test]
    fn a_reached_peer_that_never_finishes_the_replay_serves_as_unknown_past_its_hold() {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 3]);
        let both = [peer_b(), reached(3, vector(&[(3, 10)]), None, block(None))];
        let mine = vector(&[(1, 100), (3, 10), (9, 200)]);
        assert_eq!(judge(&f.catchup, &live, &both, &mine, t0 + secs(5)), Decision::Kept);
        assert!(f.catchup.gated(t0 + secs(5)));
        let past = t0 + secs(130);
        assert_eq!(judge(&f.catchup, &live, &both, &mine, past), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::OwedReplay));
        assert_eq!(f.catchup.owed_members(), [node(3)]);
    }

    /// A window peer that is ahead keeps the clear
    /// rule false while it is in the window, so the member stays gated though a
    /// member owes past its hold; once that peer has left the window the member
    /// serves as unknown.
    #[test]
    fn a_window_peer_ahead_keeps_the_gate() {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2, 3]);
        let ahead = reached(3, vector(&[(3, 900)]), None, block(None));
        f.catchup.replay_finished(node(3));
        judge(&f.catchup, &live, &[peer_b()], &covering(), t0 + secs(5));
        judge(&f.catchup, &live, &[peer_b(), ahead], &covering(), t0 + secs(100));
        let past_c_hold = t0 + secs(150);
        assert_eq!(judge(&f.catchup, &live, &[peer_b()], &covering(), past_c_hold), Decision::Kept);
        assert!(f.catchup.gated(past_c_hold), "the peer ahead, reached in the window, gates");
        let out_of_window = t0 + secs(221);
        assert_eq!(
            judge(&f.catchup, &live, &[peer_b()], &covering(), out_of_window),
            Decision::Kept
        );
        assert_eq!(f.catchup.unknown_because(out_of_window), Some(UnknownCause::OwedReplay));
    }

    /// `first_seen` is recorded on every tick, before anything that can
    /// return early: member 2, first live on a tick a window peer holds, has its
    /// hold end a wait after that tick, not later.
    #[test]
    fn first_seen_is_recorded_on_every_tick() {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2, 3]);
        let unanswered = [peer_b(), reached(3, vector(&[(3, 10)]), None, block(None))];
        let mine = vector(&[(1, 100), (3, 10), (9, 200)]);
        let tick1 = t0 + secs(5);
        assert_eq!(judge(&f.catchup, &live, &unanswered, &mine, tick1), Decision::Kept);
        f.catchup.replay_finished(node(3));
        assert_eq!(judge(&f.catchup, &live, &unanswered, &mine, t0 + secs(50)), Decision::Kept);
        let after = tick1 + WAIT + secs(1);
        assert_eq!(judge(&f.catchup, &live, &unanswered, &mine, after), Decision::Kept);
        assert_eq!(
            f.catchup.unknown_because(after),
            Some(UnknownCause::OwedReplay),
            "member 2's hold ended a wait after the tick it was first live"
        );
    }

    /// The start race: SWIM lists only B, and B's vector names C. C is
    /// not yet tracked, so the guard holds the clear until C is present; then C
    /// owes like any member.
    #[test]
    fn an_origin_named_in_a_reached_vector_holds_the_clear_until_reached() {
        for membership in [true, false] {
            let (f, t0) = restored_armed();
            let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
            let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
            let only_b = members_of(&[1]);
            let run = |reached: &[Reached], live: &Members, at: Instant| {
                if membership {
                    judge(&f.catchup, live, reached, &mine, at)
                } else {
                    judge_without_membership(&f.catchup, reached, &mine, None, at)
                }
            };
            assert_eq!(run(&naming_c, &only_b, t0 + secs(5)), Decision::Kept, "{membership}");
            assert!(f.catchup.gated(t0 + secs(5)));
            // C is present: SWIM lists it, or (without membership) it is reached.
            let c = reached(2, vector(&[(2, 50)]), None, block(None));
            let both = [naming_c[0].clone(), c];
            assert_eq!(run(&both, &members_of(&[1, 2]), t0 + secs(30)), Decision::Kept);
            assert_eq!(f.catchup.owed_members(), [node(2)], "{membership}: C owes");
            f.catchup.replay_finished(node(2));
            assert_eq!(
                run(&both, &members_of(&[1, 2]), t0 + secs(35)),
                Decision::Cleared("dominance"),
                "{membership}"
            );
        }
    }

    /// Row 15 (rule 5): the names a guard's pass hands over hold the clear for a member that no
    /// reached peer's vectors name and membership has not listed yet, until it is seen.
    #[test]
    fn the_names_of_a_pass_hold_the_clear_until_each_is_seen() {
        let (f, t0) = restored_armed();
        let (engine, _store) = an_engine();
        let names = [node(1), node(2)].into();
        let at_pass = crate::guard_rounds::AtPass { names, alone: false };
        f.catchup.at_guard_pass(&engine, &at_pass).unwrap();
        let b = [peer_b()];
        assert_eq!(
            judge(&f.catchup, &members_of(&[1]), &b, &covering(), t0 + secs(5)),
            Decision::Kept,
            "member 2 was named at the pass and has not been seen"
        );
        f.catchup.replay_finished(node(2));
        assert_eq!(
            judge(&f.catchup, &members_of(&[1, 2]), &b, &covering(), t0 + secs(6)),
            Decision::Cleared("dominance")
        );
    }

    /// `cluster.expected_members` holds the clear within the guard's
    /// window, and not past it.
    #[test]
    fn expected_members_holds_within_the_window() {
        for membership in [true, false] {
            let (f, t0) = restored_armed();
            let b = [peer_b()];
            let only_b = members_of(&[1]);
            let run = |at: Instant| {
                if membership {
                    judge_expecting(&f.catchup, &only_b, &b, &covering(), Some(3), at)
                } else {
                    judge_without_membership(&f.catchup, &b, &covering(), Some(3), at)
                }
            };
            assert_eq!(run(t0 + secs(5)), Decision::Kept, "{membership}: two of three");
            assert_eq!(run(t0 + secs(124)), Decision::Kept, "{membership}");
            assert_eq!(run(t0 + secs(125)), Decision::Cleared("dominance"), "{membership}");
        }
    }

    /// The guard's window runs from the first contact, not the arming: a
    /// resolver slow enough to put the first contact past a wait after the arming
    /// still has the guard hold at that contact.
    #[test]
    fn the_window_is_timed_from_the_first_contact() {
        let (f, t0) = restored_armed();
        let only_b = members_of(&[1]);
        let nobody: [Reached; 0] = [];
        judge(&f.catchup, &members_of(&[]), &nobody, &covering(), t0 + secs(5));
        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
        let first_contact = t0 + WAIT + secs(50);
        assert_eq!(judge(&f.catchup, &only_b, &naming_c, &mine, first_contact), Decision::Kept);
        assert!(f.catchup.gated(first_contact), "the guard holds at the first contact");
    }

    /// The guard lapses at the end of its window: an origin that is never
    /// present does not hold the clear for ever.
    #[test]
    fn the_guard_lapses_at_the_end_of_the_window() {
        let (f, t0) = restored_armed();
        let only_b = members_of(&[1]);
        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
        let first = t0 + secs(5);
        assert_eq!(judge(&f.catchup, &only_b, &naming_c, &mine, first), Decision::Kept);
        assert_eq!(
            judge(&f.catchup, &only_b, &naming_c, &mine, first + WAIT - secs(1)),
            Decision::Kept
        );
        assert_eq!(
            judge(&f.catchup, &only_b, &naming_c, &mine, first + WAIT),
            Decision::Cleared("dominance")
        );
    }

    /// The guard holds the floor too: on the first tick B has answered
    /// and SWIM lists only B, but B's vector names C, so the floor stays and the
    /// replay stays armed; past the window, with C never present, it settles.
    #[test]
    fn the_guard_holds_the_floor_within_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        let only_b = members_of(&[1]);
        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        judge(&catchup, &only_b, &naming_c, &mine, t0 + secs(5));
        assert!(path.exists() && catchup.replay_armed(), "the guard holds the floor");
        judge(&catchup, &only_b, &naming_c, &mine, t0 + secs(5) + WAIT);
        assert!(!path.exists() && !catchup.replay_armed(), "past the window it settles");
    }

    /// A `seeded_empty` member that created its store in this run has no
    /// history of its own to have lost: owing members do not hold its clear.
    #[test]
    fn a_seeded_empty_member_that_created_its_store_this_run_is_not_held_by_owing_members() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup.mark(CatchUpReason::SeededEmpty).unwrap();
        catchup.note_store_created_this_run();
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        assert_eq!(
            judge(&catchup, &members_of(&[1, 2]), &[peer_b()], &covering(), t0 + secs(5)),
            Decision::Cleared("dominance")
        );
    }

    /// A `seeded_empty` marker left by an earlier run, or one beside a
    /// floor file left before this run's arming, is held like any other.
    #[test]
    fn a_seeded_empty_marker_from_an_earlier_run_is_held() {
        // From an earlier run.
        let (f, t0) = armed_with(CatchUpReason::SeededEmpty, WAIT);
        let live = members_of(&[1, 2]);
        assert_eq!(
            judge(&f.catchup, &live, &[peer_b()], &covering(), t0 + secs(5)),
            Decision::Kept
        );
        assert_eq!(
            judge(&f.catchup, &live, &[peer_b()], &covering(), t0 + secs(130)),
            Decision::Kept
        );
        assert_eq!(f.catchup.unknown_because(t0 + secs(130)), Some(UnknownCause::OwedReplay));

        // Created this run, but a floor file was there before the arming.
        let dir = tempfile::tempdir().unwrap();
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(40, 0)).unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup.mark(CatchUpReason::SeededEmpty).unwrap();
        catchup.note_store_created_this_run();
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        assert_eq!(judge(&catchup, &live, &[peer_b()], &covering(), t0 + secs(5)), Decision::Kept);
        assert_eq!(
            judge(&catchup, &live, &[peer_b()], &covering(), t0 + secs(130)),
            Decision::Kept
        );
        assert_eq!(catchup.unknown_because(t0 + secs(130)), Some(UnknownCause::OwedReplay));
    }

    /// The mutual clear, holding while a member owes the replay past its
    /// hold, serves as unknown and does not clear.
    #[test]
    fn the_mutual_clear_with_an_owed_live_member_serves_as_unknown() {
        let (f, t0) = armed_with(CatchUpReason::SeededEmpty, WAIT);
        let seeded = block(Some(CatchUpReason::SeededEmpty));
        let converged = vector(&[(1, 5), (2, 5), (9, 5)]);
        let both = [
            reached(1, vector(&[(1, 5)]), Some(converged.clone()), seeded.clone()),
            reached(2, vector(&[(2, 5)]), Some(converged.clone()), seeded),
        ];
        let live = members_of(&[1, 2]);
        assert_eq!(judge(&f.catchup, &live, &both, &converged, t0 + secs(5)), Decision::Kept);
        let past = t0 + secs(130);
        assert_eq!(judge(&f.catchup, &live, &both, &converged, past), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::OwedReplay));
        assert_eq!(f.catchup.owed_members(), [node(2)]);
    }

    /// `cluster.expected_members` does not pad the owed set: once the
    /// guard's window is over, a member short of the expected count clears.
    #[test]
    fn expected_members_is_not_used_to_pad_the_owed_set() {
        let (f, t0) = restored_armed();
        let only_b = members_of(&[1]);
        let b = [peer_b()];
        judge_expecting(&f.catchup, &only_b, &b, &covering(), Some(3), t0 + secs(5));
        judge_expecting(&f.catchup, &only_b, &b, &covering(), Some(3), t0 + secs(130));
        assert!(!f.catchup.is_set(), "cleared");
        assert!(f.catchup.owed_members().is_empty(), "nobody stands in for the missing member");
    }

    /// How long [`held_then_let_go`] keeps the guard's hold on after the replay is armed.
    const HELD: Duration = Duration::from_millis(50);

    /// A restore that its guard held (ADR-274) and then let go, whose replay floor file names C
    /// (node 2) as owing. Its replay was armed at the first instant returned; it was let go at
    /// least `HELD` later, and no later than the second. B has answered it.
    fn held_then_let_go() -> (Fixture, Instant, Instant) {
        let dir = tempfile::tempdir().unwrap();
        let floor = format!("floor_ms = 50\nfloor_counter = 0\nowed = {}\n", node(2));
        std::fs::write(dir.path().join(REPLAY_FLOOR_FILE), floor).unwrap();
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup.hold_for_guard();
        let armed = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(80, 0), None, armed).unwrap();
        std::thread::sleep(HELD);
        catchup.release_guard_hold();
        let let_go = Instant::now();
        catchup.replay_finished(node(1));
        (Fixture { _dir: dir, catchup }, armed, let_go)
    }

    /// Nobody looks for an owing member while the guard holds this one, so its absence counts from
    /// the release: a dwell after the replay was armed it still owes, and a dwell after the
    /// release it is forfeited.
    #[test]
    fn a_guards_hold_is_no_part_of_the_dwell_of_a_member_that_owes() {
        let (f, armed, let_go) = held_then_let_go();
        let (only_b, b) = (members_of(&[1]), [peer_b()]);
        let dwell = f.catchup.dwell();
        let first = judge(&f.catchup, &only_b, &b, &covering(), armed + dwell);
        assert_eq!(
            f.catchup.owed_members(),
            [node(2)],
            "it owes on: its absence counts from the release"
        );
        assert_eq!(first, Decision::Kept);
        assert_eq!(
            judge(&f.catchup, &only_b, &b, &covering(), let_go + dwell),
            Decision::Cleared("dominance"),
            "gone for a dwell since the release"
        );
    }

    /// Nor is the guard's hold part of the wait for which an owing member holds the clear: listed,
    /// and not yet answering, it is waited on until a wait after the release.
    #[test]
    fn a_guards_hold_is_no_part_of_the_wait_for_a_member_that_owes() {
        let (f, armed, let_go) = held_then_let_go();
        let (both, b) = (members_of(&[1, 2]), [peer_b()]);
        assert_eq!(judge(&f.catchup, &both, &b, &covering(), armed + WAIT), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(armed + WAIT), None, "waited on from the release");
        assert!(f.catchup.gated(armed + WAIT), "so it still refuses");
        assert_eq!(judge(&f.catchup, &both, &b, &covering(), let_go + WAIT), Decision::Kept);
        assert_eq!(
            f.catchup.unknown_because(let_go + WAIT),
            Some(UnknownCause::OwedReplay),
            "and past it a wait after the release"
        );
    }

    /// The owed set survives a restart of this member through the floor
    /// file: a loaded member holds the clear for the wait from the arming, is
    /// released after the dwell if it is never seen, and owes on if it is seen.
    #[test]
    fn the_owed_set_survives_a_restart_of_this_member() {
        let b = [peer_b()];
        let only_b = members_of(&[1]);
        let fresh = |owed: &[NodeId]| {
            let dir = tempfile::tempdir().unwrap();
            let mut text = "floor_ms = 50\nfloor_counter = 0\n".to_string();
            for id in owed {
                text.push_str(&format!("owed = {id}\n"));
            }
            std::fs::write(dir.path().join(REPLAY_FLOOR_FILE), text).unwrap();
            write_marker(dir.path(), CatchUpReason::Restored).unwrap();
            let catchup = CatchUp::open(dir.path(), WAIT);
            let t0 = Instant::now();
            catchup.arm_replay_at(kimmy_core::Hlc::new(80, 0), None, t0).unwrap();
            catchup.replay_finished(node(1));
            (Fixture { _dir: dir, catchup }, t0)
        };

        // Never seen: held for the wait, then unknown, then released.
        let (f, t0) = fresh(&[node(2)]);
        assert_eq!(f.catchup.owed_members(), [node(2)], "loaded");
        assert_eq!(judge(&f.catchup, &only_b, &b, &covering(), t0 + secs(5)), Decision::Kept);
        assert!(f.catchup.gated(t0 + secs(5)), "held for the wait from the arming");
        assert_eq!(judge(&f.catchup, &only_b, &b, &covering(), t0 + secs(125)), Decision::Kept);
        assert_eq!(f.catchup.unknown_because(t0 + secs(125)), Some(UnknownCause::OwedReplay));
        let dwell = f.catchup.dwell();
        assert_eq!(
            judge(&f.catchup, &only_b, &b, &covering(), t0 + dwell),
            Decision::Cleared("dominance"),
            "released a dwell after the arming"
        );
        assert!(!floor_on_disk(&f));

        // Seen after the restart: it owes on.
        let (f, t0) = fresh(&[node(2)]);
        judge(&f.catchup, &members_of(&[1, 2]), &b, &covering(), t0 + secs(60));
        judge(&f.catchup, &members_of(&[1, 2]), &b, &covering(), t0 + dwell + secs(5));
        assert_eq!(f.catchup.owed_members(), [node(2)], "seen, so still owing");

        // More lines than the cap: the cap is loaded.
        let many: Vec<NodeId> = (0..MAX_SEEN as u64 + 76)
            .map(|i| {
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&(i + 1_000).to_be_bytes());
                NodeId::from_bytes(bytes)
            })
            .collect();
        let (f, _) = fresh(&many);
        assert_eq!(f.catchup.owed_members().len(), MAX_SEEN);
    }

    /// The wait counts from the first sync tick, not from the marker being set
    /// (before the store opens): a member whose open outlasts the wait is still
    /// gated at its first answer, serves as `unknown` only a full wait after its
    /// first tick, and says when the clock starts, once. Instants are virtual.
    #[test]
    fn the_wait_counts_from_the_first_sync_tick_and_not_from_the_marker() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let f = marked(CatchUpReason::SeededEmpty);
        let opened = Instant::now() + WAIT * 3;
        // The open took three waits; the first answer comes before any tick.
        assert!(f.catchup.gated(opened), "gated at its first answer");
        assert_eq!(f.catchup.unknown_because(opened), None);
        assert_eq!(f.catchup.state_label(opened), "seeded_empty");
        assert!(events.matching("the catching-up wait starts").is_empty());

        f.catchup.first_tick(opened);
        f.catchup.first_tick(opened + secs(5));
        let said = events.matching("the catching-up wait starts");
        assert_eq!(said.len(), 1, "once per marked start: {said:?}");
        assert_eq!(said[0].0, tracing::Level::INFO);
        assert_eq!(said[0].2["reason"], "\"seeded_empty\"");
        assert_eq!(said[0].2["wait_s"], "120");

        assert!(f.catchup.gated(opened + WAIT - secs(1)), "inside the wait from the tick");
        let past = opened + WAIT + secs(1);
        assert!(f.catchup.unknown(past) && !f.catchup.gated(past), "a full wait after it");
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::NoCountingPeer));
    }

    /// A marker set at runtime, long after the first tick and after an earlier
    /// marker was cleared, gates the member and restarts the wait from when it
    /// was set: `unknown` only a full wait after that. Instants are virtual.
    #[test]
    fn a_marker_set_at_runtime_counts_the_wait_from_when_it_was_set() {
        let f = marked(CatchUpReason::SeededEmpty);
        let t0 = Instant::now();
        f.catchup.first_tick(t0);
        f.catchup.clear("the test");
        assert!(!f.catchup.is_set());
        let set_at = t0 + WAIT * 5;
        f.catchup.mark_at(CatchUpReason::Restored, set_at).unwrap();
        assert!(f.catchup.gated(set_at), "gated when it is set");
        assert!(f.catchup.gated(set_at + WAIT - secs(1)), "and for the wait after it");
        let past = set_at + WAIT + secs(1);
        assert!(f.catchup.unknown(past) && !f.catchup.gated(past), "unknown a full wait after");
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::NoCountingPeer));
    }

    /// The list and the state change together, at a tick: a member that answers
    /// between two ticks leaves the latch open (it drops at the next tick), and
    /// the list still names who owed at the last one, so `owed_replay` is never
    /// reported with `owed_members: []`.
    #[test]
    fn owed_members_is_never_empty_while_the_state_is_owed_replay() {
        let (f, t0) = latched();
        let at = t0 + secs(130);
        assert_eq!(f.catchup.owed_members(), [node(2)]);
        // C answers between two ticks.
        f.catchup.replay_finished(node(2));
        assert_eq!(f.catchup.unknown_because(at), Some(UnknownCause::OwedReplay), "latch open");
        assert_eq!(f.catchup.owed_members(), [node(2)], "the list is the last tick's");
        // The next tick drops the latch and the list with it.
        let live = members_of(&[1, 2]);
        let b = [peer_b()];
        let next = t0 + secs(135);
        judge(&f.catchup, &live, &b, &covering(), next);
        assert_eq!(f.catchup.unknown_because(next), None);
        assert!(f.catchup.owed_members().is_empty());
    }

    /// More `owed =` lines than the cap: the rest are dropped on load, and a
    /// `WARN` says how many. A file at the cap says nothing.
    #[test]
    fn the_cap_dropping_owed_lines_on_load_is_said() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let load = |count: u64| {
            let dir = tempfile::tempdir().unwrap();
            let mut text = "floor_ms = 50\nfloor_counter = 0\n".to_string();
            for i in 0..count {
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&(i + 1_000).to_be_bytes());
                text.push_str(&format!("owed = {}\n", NodeId::from_bytes(bytes)));
            }
            let path = dir.path().join(REPLAY_FLOOR_FILE);
            std::fs::write(&path, text).unwrap();
            read_replay_floor_file(&path).unwrap().1
        };
        assert_eq!(load(MAX_SEEN as u64).len(), MAX_SEEN);
        assert!(events.matching("more owing members than the cap").is_empty());
        assert_eq!(load(MAX_SEEN as u64 + 76).len(), MAX_SEEN);
        let said = events.matching("more owing members than the cap");
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].0, tracing::Level::WARN);
        assert_eq!(said[0].2["dropped"], "76", "{:?}", said[0].2);
        // A repeated id beyond the cap is one dropped member, not two.
        let again = {
            let dir = tempfile::tempdir().unwrap();
            let mut text = "floor_ms = 50\nfloor_counter = 0\n".to_string();
            let id = |i: u64| {
                let mut bytes = [0u8; 16];
                bytes[..8].copy_from_slice(&i.to_be_bytes());
                NodeId::from_bytes(bytes)
            };
            for i in 0..MAX_SEEN as u64 {
                text.push_str(&format!("owed = {}\n", id(i + 1_000)));
            }
            for _ in 0..3 {
                text.push_str(&format!("owed = {}\n", id(1)));
            }
            let path = dir.path().join(REPLAY_FLOOR_FILE);
            std::fs::write(&path, text).unwrap();
            read_replay_floor_file(&path).unwrap().1.len()
        };
        assert_eq!(again, MAX_SEEN);
        let said = events.matching("more owing members than the cap");
        assert_eq!(said.len(), 2, "{said:?}");
        assert_eq!(said[1].2["dropped"], "1", "{:?}", said[1].2);
        assert_eq!(said[0].2["cap"], MAX_SEEN.to_string());
    }

    /// With both causes holding, `unknown_because` names the owed replay:
    /// it is the one that governs what happens next.
    #[test]
    fn unknown_because_names_owed_when_both_causes_hold() {
        let (f, t0) = latched();
        let nobody: [Reached; 0] = [];
        let at = t0 + secs(130) + WAIT + secs(1);
        judge(&f.catchup, &members_of(&[1, 2]), &nobody, &covering(), at);
        assert!(f.catchup.unknown(at));
        assert_eq!(f.catchup.unknown_because(at), Some(UnknownCause::OwedReplay));
    }

    /// Lowering the wait does not shrink the dwell: a restart of an owing
    /// member that takes longer than the wait is not taken for its leaving.
    #[test]
    fn lowering_wait_does_not_shrink_the_dwell() {
        let (f, t0) = armed_with(CatchUpReason::Restored, secs(30));
        let b = [peer_b()];
        let members = members_of(&[1, 2]);
        judge(&f.catchup, &members, &b, &covering(), t0 + secs(5));
        let gone = t0 + secs(10);
        members.remove_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone);
        assert_eq!(judge(&f.catchup, &members, &b, &covering(), gone + secs(40)), Decision::Kept);
        assert_eq!(f.catchup.owed_members(), [node(2)], "a 40 s absence is not leaving");
        assert!(floor_on_disk(&f));
        assert_eq!(
            judge(&f.catchup, &members, &b, &covering(), gone + DWELL_FLOOR),
            Decision::Cleared("dominance")
        );
        assert!(!floor_on_disk(&f));
    }

    /// The release is a `WARN` naming the member, its last address, how
    /// long it was gone, the dwell and the cause.
    #[test]
    fn the_release_is_a_warn_naming_the_member_and_cause() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (f, t0) = restored_armed();
        let b = [peer_b()];
        let members = members_of(&[1, 2]);
        judge(&f.catchup, &members, &b, &covering(), t0 + secs(5));
        let gone = t0 + secs(10);
        members.remove_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone);
        judge(&f.catchup, &members, &b, &covering(), gone + f.catchup.dwell());
        let released = events.matching("treated as having left");
        assert_eq!(released.len(), 1, "{released:?}");
        let (level, _, fields) = &released[0];
        assert_eq!(*level, tracing::Level::WARN);
        assert_eq!(fields.get("peer").map(String::as_str), Some(node(2).to_string().as_str()));
        assert_eq!(fields.get("cause").map(String::as_str), Some("\"swim_down\""));
        assert_eq!(fields.get("address").map(String::as_str), Some(addr(2).to_string().as_str()));
        assert_eq!(fields.get("dwell_secs").map(String::as_str), Some("600"));
        assert_eq!(fields.get("gone_for_secs").map(String::as_str), Some("600"));
    }

    /// Past the retention the replay cannot read back what is older: one
    /// `WARN` says so while a member owes, and the replay asks from the horizon.
    #[test]
    fn past_retention_the_replay_warns_once_and_answers_from_the_horizon() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let dir = tempfile::tempdir().unwrap();
        write_marker(dir.path(), CatchUpReason::Restored).unwrap();
        let wall = kimmy_storage::physical_now_ms();
        write_replay_floor(dir.path(), kimmy_core::Hlc::new(wall - 120_000, 0)).unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(wall, 0), Some(secs(60)), t0).unwrap();
        catchup.replay_finished(node(1));
        let live = members_of(&[1, 2]);
        for at in [5, 130, 135, 140] {
            judge(&catchup, &live, &[peer_b()], &covering(), t0 + secs(at));
        }
        let warned = events.matching("can no longer read back writes older than");
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].0, tracing::Level::WARN);
        assert!(
            catchup.replay_from(node(2), node(9)).hlc.wall_ms + 60_000
                >= kimmy_storage::physical_now_ms(),
            "the replay asks from the horizon"
        );
    }

    /// Every write of the floor file carries the floor lines; the arming
    /// rewrite keeps the owed lines it loaded, drops one that does not parse (with
    /// a `WARN`), and never lets it void the floor.
    #[test]
    fn the_floor_file_always_carries_the_floor_and_the_arming_rewrite_keeps_the_owed_lines() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        std::fs::write(
            &path,
            format!("floor_ms = 1000\nfloor_counter = 3\nowed = {}\nowed = garbage\n", node(2)),
        )
        .unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup
            .arm_replay_at(kimmy_core::Hlc::new(2_000, 0), Some(secs(3600)), Instant::now())
            .unwrap();
        let floor = catchup.replay_floor();
        assert!(floor.wall_ms > 1_000, "clamped: {floor:?}");
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines,
            [
                format!("floor_ms = {}", floor.wall_ms).as_str(),
                format!("floor_counter = {}", floor.counter).as_str(),
                format!("owed = {}", node(2)).as_str(),
            ],
            "{text}"
        );
        let skipped = events.matching("does not name a node");
        assert_eq!(skipped.len(), 1, "{skipped:?}");
        assert_eq!(skipped[0].0, tracing::Level::WARN);

        // A line that does not parse never voids the floor.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(REPLAY_FLOOR_FILE);
        std::fs::write(&path, "floor_ms = 1000\nfloor_counter = 3\nowed = garbage\n").unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        catchup.arm_replay_at(kimmy_core::Hlc::new(2_000, 0), None, Instant::now()).unwrap();
        assert_eq!(catchup.replay_floor(), kimmy_core::Hlc::new(1_000, 3));
        assert!(catchup.owed_members().is_empty());
    }

    /// A rewrite of the owed lines from a tick that fails says so, keeps
    /// the set in memory, and the tick completes.
    #[test]
    fn a_failed_owed_rewrite_warns_and_keeps_the_set() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (f, t0) = restored_armed();
        let path = f._dir.path().join(REPLAY_FLOOR_FILE);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert_eq!(
            judge(&f.catchup, &members_of(&[1, 2]), &[peer_b()], &covering(), t0 + secs(5)),
            Decision::Kept
        );
        let warned = events.matching("could not record the members that owe the replay");
        assert_eq!(warned.len(), 1, "{warned:?}");
        assert_eq!(warned[0].0, tracing::Level::WARN);
        assert_eq!(f.catchup.owed_members(), [node(2)], "kept in memory");
    }

    /// The latch drops when nothing is owed: with a peer ahead in the
    /// window the member is gated again (streams woken), and a covering tick then
    /// clears it.
    #[test]
    fn the_latch_drops_when_nothing_is_owed() {
        let (f, t0) = latched();
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        f.catchup.replay_finished(node(2));
        let live = members_of(&[1, 2]);
        let ahead = [reached(1, vector(&[(1, 500)]), None, block(None))];
        let at = t0 + secs(135);
        assert_eq!(judge(&f.catchup, &live, &ahead, &covering(), at), Decision::Kept);
        assert!(f.catchup.gated(at), "gated, as any marked member behind a peer");
        assert_eq!(f.catchup.unknown_because(at), None);
        assert!(changes.has_changed().unwrap(), "and the streams are woken");
        let caught_up = vector(&[(1, 500), (9, 200)]);
        assert_eq!(
            judge(&f.catchup, &live, &ahead, &caught_up, t0 + secs(140)),
            Decision::Cleared("dominance")
        );
    }

    /// SWIM bringing an owing member up and down again between two ticks
    /// moves its address's generation, and that restarts the dwell, though every
    /// tick's sample found it absent.
    #[test]
    fn a_generation_bump_between_ticks_resets_the_dwell() {
        let (f, t0) = restored_armed();
        let dwell = f.catchup.dwell();
        let b = [peer_b()];
        let members = members_of(&[1, 2]);
        judge(&f.catchup, &members, &b, &covering(), t0 + secs(5));
        members.remove_for_test(&addr(2));
        let gone = t0 + secs(10);
        judge(&f.catchup, &members, &b, &covering(), gone);
        members.bump_generation_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone + secs(300));
        members.bump_generation_for_test(&addr(2));
        judge(&f.catchup, &members, &b, &covering(), gone + dwell - secs(1));
        assert_eq!(
            judge(&f.catchup, &members, &b, &covering(), gone + dwell + secs(1)),
            Decision::Kept
        );
        assert_eq!(f.catchup.owed_members(), [node(2)], "the dwell restarted");
    }

    /// The `WARN`s an operator reads while the replay is owed: on entry to
    /// `unknown (owed)`, naming the owing members and their addresses, and every
    /// ten minutes after it; once while the start-race guard holds a marked
    /// member's clear; and, for a member that is not marked, every ten minutes
    /// while its replay is still owed past the hold.
    #[test]
    fn the_owed_replay_is_said_on_entry_every_ten_minutes_and_when_unmarked() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (f, t0) = latched();
        let entered = events.matching("now serves as unknown");
        assert_eq!(entered.len(), 1, "{entered:?}");
        let (level, _, fields) = &entered[0];
        assert_eq!(*level, tracing::Level::WARN);
        assert!(fields["owed"].contains(&node(2).to_string()), "{fields:?}");
        assert!(fields["owed_addresses"].contains(&addr(2).to_string()), "{fields:?}");
        let live = members_of(&[1, 2]);
        for at in [300, 729, 730, 900] {
            judge(&f.catchup, &live, &[peer_b()], &covering(), t0 + secs(at));
        }
        let still = events.matching("still serves as unknown");
        assert_eq!(still.len(), 1, "ten minutes after the entry, and not before: {still:?}");
        assert_eq!(still[0].0, tracing::Level::WARN);

        // The start-race guard, once.
        let (g, t0) = restored_armed();
        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
        for at in [5, 10] {
            judge(&g.catchup, &members_of(&[1]), &naming_c, &mine, t0 + secs(at));
        }
        let guarded = events.matching("holds its clear until the members its peers");
        assert_eq!(guarded.len(), 1, "{guarded:?}");
        assert!(guarded[0].2["absent_origins"].contains(&node(2).to_string()));

        // Not marked, and owed past the hold.
        let dir = tempfile::tempdir().unwrap();
        let unmarked = CatchUp::open(dir.path(), WAIT);
        let t0 = Instant::now();
        unmarked.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        unmarked.replay_finished(node(1));
        for at in [5, 100, 130, 200] {
            judge(&unmarked, &live, &[peer_b()], &covering(), t0 + secs(at));
        }
        let said = events.matching("this member is not marked");
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].0, tracing::Level::WARN);
    }

    // The replay is not settled before a sync round of this member's own has succeeded in the
    // run (ADR-212): until then the start-race guard has had nothing to judge from. A tick
    // that reaches a peer is such a round; a tick that reaches nobody is not, whatever has
    // answered the replay on a connection a peer opened or in a round that then failed.

    /// Hand `catchup` the names of a guard's pass that was not alone.
    fn passed_with(catchup: &Arc<CatchUp>, names: &[u8]) {
        let (engine, _store) = an_engine();
        let names = names.iter().map(|n| node(*n)).collect();
        let at_pass = crate::guard_rounds::AtPass { names, alone: false };
        catchup.at_guard_pass(&engine, &at_pass).unwrap();
    }

    fn ids(nodes: &[u8]) -> BTreeSet<NodeId> {
        nodes.iter().map(|n| node(*n)).collect()
    }

    /// The same data directory opened by another run, its replay armed at `now` from `at_open`.
    fn another_run(dir: &Path, at_open: u64, now: Instant) -> Arc<CatchUp> {
        let catchup = CatchUp::open(dir, WAIT);
        catchup.arm_replay_at(kimmy_core::Hlc::new(at_open, 0), None, now).unwrap();
        catchup
    }

    fn floor_text(f: &Fixture) -> String {
        std::fs::read_to_string(f._dir.path().join(REPLAY_FLOOR_FILE)).unwrap()
    }

    /// A member the guard's pass named has not been seen, and no round of this member's own
    /// has succeeded: the replay stays armed. Once one has, that member, listed, owes the
    /// replay, and its answer lets the replay settle.
    #[test]
    fn the_replay_waits_for_a_named_member_before_a_round_of_ours() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        assert!(f.catchup.replay_armed(), "premise");
        assert_eq!(f.catchup.awaited_members(), ids(&[1, 2]), "premise");

        judge(&f.catchup, &members_of(&[1]), &[], &covering(), t0 + secs(1));
        assert!(f.catchup.replay_armed(), "member 2 was named at the pass and has not been seen");

        let listed = members_of(&[1, 2]);
        let b = [peer_b()];
        assert_eq!(judge(&f.catchup, &listed, &b, &covering(), t0 + secs(2)), Decision::Kept);
        assert!(f.catchup.replay_armed(), "member 2 is listed and has not answered");
        assert_eq!(f.catchup.owed_members(), [node(2)]);
        f.catchup.replay_finished(node(2));
        judge(&f.catchup, &listed, &b, &covering(), t0 + secs(3));
        assert!(!f.catchup.replay_armed() && !floor_on_disk(&f), "it has answered");
    }

    /// The control: after a round of this member's own, the guard's window holds the replay
    /// for a named member not yet seen.
    #[test]
    fn a_named_member_unseen_holds_the_replay_after_a_round_of_ours() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        judge(&f.catchup, &members_of(&[1]), &[peer_b()], &covering(), t0 + secs(1));
        assert!(f.catchup.replay_armed(), "member 2 was named at the pass and has not been seen");
    }

    /// Every named member listed and answered, on connections that were not rounds of this
    /// member's own: the replay waits for one, and settles at it.
    #[test]
    fn answers_from_every_named_member_do_not_settle_before_a_round_of_ours() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        f.catchup.replay_finished(node(2));
        let listed = members_of(&[1, 2]);

        judge(&f.catchup, &listed, &[], &covering(), t0 + secs(1));
        assert!(f.catchup.replay_armed(), "no round of ours has succeeded");

        judge(&f.catchup, &listed, &[peer_b()], &covering(), t0 + secs(2));
        assert!(!f.catchup.replay_armed() && !floor_on_disk(&f), "and now one has");
    }

    /// With no name from a pass and fewer members than `cluster.expected_members`, the replay
    /// waits for a round of this member's own too.
    #[test]
    fn the_replay_waits_for_a_round_of_ours_short_of_expected_members() {
        let (f, t0) = restored_armed();
        assert!(f.catchup.awaited_members().is_empty(), "premise: no pass names anyone");
        let listed = members_of(&[1]);
        judge_expecting(&f.catchup, &listed, &[], &covering(), Some(3), t0 + secs(1));
        assert!(f.catchup.replay_armed(), "two of three, and no round of ours");
    }

    /// The names of a guard's pass are in the replay floor file: a run that follows awaits
    /// them again, with no tick between.
    #[test]
    fn the_names_of_a_pass_are_awaited_again_after_a_restart() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        let next = another_run(f._dir.path(), 50, t0 + secs(1));
        assert_eq!(next.awaited_members(), ids(&[1, 2]));
    }

    /// A tick that rewrites the floor file for the members that owe keeps the names, and in
    /// the next run a name read from the file alone holds the replay after a round of ours.
    #[test]
    fn the_names_of_a_pass_survive_a_ticks_rewrite_and_hold_after_a_restart() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        judge(&f.catchup, &members_of(&[3]), &[], &covering(), t0 + secs(1));
        let owed = format!("owed = {}", node(3));
        assert!(floor_text(&f).contains(&owed), "premise: the tick rewrote the file");

        let t1 = t0 + secs(2);
        let next = another_run(f._dir.path(), 50, t1);
        assert!(next.awaited_members().contains(&node(2)), "read from the file");
        next.replay_finished(node(1));
        next.replay_finished(node(3));
        // Members 1 and 3 are listed and have answered, and member 1 is reached: only
        // member 2, named and not seen, is left to hold it.
        judge(&next, &members_of(&[1, 3]), &[peer_b()], &covering(), t1 + secs(1));
        assert!(next.replay_armed(), "member 2 has not been seen");
    }

    /// A member whose own rounds all fail serves as `unknown` after the wait, its owner work
    /// off, whether or not the replay is armed; and it stays armed.
    #[test]
    fn a_member_whose_own_rounds_fail_serves_as_unknown_with_the_replay_armed() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        f.catchup.first_tick(t0);
        let listed = members_of(&[1]);

        let early = t0 + secs(1);
        assert_eq!(judge(&f.catchup, &listed, &[], &covering(), early), Decision::Kept);
        assert!(f.catchup.gated(early), "inside the wait it refuses");
        assert_eq!(f.catchup.unknown_because(early), None);

        let past = t0 + WAIT + secs(1);
        assert_eq!(judge(&f.catchup, &listed, &[], &covering(), past), Decision::Kept);
        assert!(f.catchup.is_set(), "the marker is kept");
        assert_eq!(f.catchup.unknown_because(past), Some(UnknownCause::NoCountingPeer));
        assert!(!f.catchup.gated(past), "it serves");
        assert!(f.catchup.holds_owner_work(), "with its owner work off");
        assert!(f.catchup.replay_armed(), "and still asks for what it may have lost");
    }

    /// A start that kept its epoch has no guard and no pass, and only the replay brings back
    /// what it lost. It waits for a round of its own, from which the guard learns whom the
    /// peers' vectors name.
    #[test]
    fn a_start_that_kept_its_epoch_keeps_the_replay_for_a_round_of_ours() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        let only_b = members_of(&[1]);
        let path = dir.path().join(REPLAY_FLOOR_FILE);

        judge(&catchup, &only_b, &[], &covering(), t0 + secs(1));
        assert!(catchup.replay_armed(), "no round of ours has succeeded");

        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let mine = vector(&[(1, 100), (2, 50), (9, 200)]);
        judge(&catchup, &only_b, &naming_c, &mine, t0 + secs(2));
        assert!(catchup.replay_armed(), "B's vector names C, which is not listed");

        let listed = members_of(&[1, 2]);
        catchup.replay_finished(node(2));
        judge(&catchup, &listed, &naming_c, &mine, t0 + secs(3));
        assert!(!path.exists() && !catchup.replay_armed(), "C has been asked and answered");
    }

    /// Only the names of the pass are kept: an origin a reached vector named is awaited in
    /// this run alone.
    #[test]
    fn only_the_names_of_a_pass_are_kept_across_a_restart() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        let naming_4 = [reached(1, vector(&[(1, 100), (4, 50)]), None, block(None))];
        judge(&f.catchup, &members_of(&[3]), &naming_4, &covering(), t0 + secs(1));
        assert!(f.catchup.awaited_members().contains(&node(4)), "premise: awaited in this run");
        let owed = format!("owed = {}", node(3));
        assert!(floor_text(&f).contains(&owed), "premise: the tick rewrote the file");

        let next = another_run(f._dir.path(), 50, t0 + secs(2));
        assert!(next.awaited_members().contains(&node(2)), "a name of the pass");
        assert!(!next.awaited_members().contains(&node(4)), "a name only a vector gave");
    }

    /// A start that moves the floor down rewrites the file, and keeps the names.
    #[test]
    fn the_names_of_a_pass_survive_the_arms_rewrite() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        let _second = another_run(f._dir.path(), 20, t0 + secs(1));
        assert_eq!(
            replay_floor_on_disk(f._dir.path()),
            Some(kimmy_core::Hlc::new(20, 0)),
            "premise: the arm rewrote the file"
        );
        let third = another_run(f._dir.path(), 20, t0 + secs(2));
        assert!(third.awaited_members().contains(&node(2)), "still in the file");
    }

    /// A pass whose names cannot be recorded is an error, so that the member stays held and
    /// the step is tried again.
    #[test]
    fn a_pass_that_cannot_record_its_names_fails() {
        let (f, t0) = restored_armed();
        let (engine, _store) = an_engine();
        let at_pass = crate::guard_rounds::AtPass { names: ids(&[1, 2]), alone: false };
        let path = f._dir.path().join(REPLAY_FLOOR_FILE);
        let floor = floor_text(&f);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(f.catchup.at_guard_pass(&engine, &at_pass).is_err(), "the file cannot be written");

        std::fs::remove_dir(&path).unwrap();
        std::fs::write(&path, floor).unwrap();
        f.catchup.at_guard_pass(&engine, &at_pass).unwrap();
        let next = another_run(f._dir.path(), 50, t0 + secs(1));
        assert_eq!(next.awaited_members(), ids(&[1, 2]), "recorded on the retry");
    }

    /// A floor file the operator removed is not made again by a pass.
    #[test]
    fn a_pass_creates_no_floor_file_where_it_was_removed() {
        let (f, _t0) = restored_armed();
        std::fs::remove_file(f._dir.path().join(REPLAY_FLOOR_FILE)).unwrap();
        passed_with(&f.catchup, &[1, 2]);
        assert!(!floor_on_disk(&f));
    }

    const HELD_FOR_A_ROUND: &str = "no sync round of its own has succeeded";

    /// An unmarked member whose replay is kept armed only for want of a round of its own says
    /// so once, when the wait has passed.
    #[test]
    fn an_unmarked_member_held_for_a_round_of_ours_says_so_once() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), WAIT);
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        catchup.replay_finished(node(1));
        let listed = members_of(&[1]);
        let tick_at = |at: Instant| {
            judge(&catchup, &listed, &[], &covering(), at);
        };

        tick_at(t0 + secs(1));
        assert!(events.matching(HELD_FOR_A_ROUND).is_empty(), "not before the wait");
        tick_at(t0 + WAIT + secs(1));
        let said = events.matching(HELD_FOR_A_ROUND);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].0, tracing::Level::WARN);
        assert!(!said[0].1.contains("catching-up marker"), "it has none: {}", said[0].1);
        tick_at(t0 + WAIT + secs(1) + WARN_EVERY);
        assert_eq!(events.matching(HELD_FOR_A_ROUND).len(), 1, "once");
    }

    /// A marked member says it again every `WARN_EVERY`, and names the marker, which the
    /// operator can delete.
    #[test]
    fn a_marked_member_held_for_a_round_of_ours_repeats_it_with_the_way_out() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (f, t0) = restored_armed();
        let listed = members_of(&[1]);
        let tick_at = |at: Instant| {
            judge(&f.catchup, &listed, &[], &covering(), at);
        };
        let first = t0 + WAIT + secs(1);

        tick_at(t0 + secs(1));
        assert!(events.matching(HELD_FOR_A_ROUND).is_empty(), "not before the wait");
        tick_at(first);
        let said = events.matching(HELD_FOR_A_ROUND);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(said[0].0, tracing::Level::WARN);
        assert!(said[0].1.contains("catching-up marker"), "the way out: {}", said[0].1);
        tick_at(first + WARN_EVERY - secs(1));
        assert_eq!(events.matching(HELD_FOR_A_ROUND).len(), 1, "not again so soon");
        tick_at(first + WARN_EVERY);
        assert_eq!(events.matching(HELD_FOR_A_ROUND).len(), 2, "and again");
    }

    /// The line about a round of this member's own is said only where that is all that holds
    /// the replay: not with nobody answered, not with a member owing, and not once a round of
    /// its own has succeeded and the guard holds it.
    #[test]
    fn a_replay_held_for_another_reason_says_nothing_of_a_round() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let t0 = Instant::now();
        let armed = |dir: &Path| {
            let catchup = CatchUp::open(dir, WAIT);
            catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
            catchup
        };
        let past = t0 + WAIT + secs(1);

        let dir = tempfile::tempdir().unwrap();
        let unanswered = armed(dir.path());
        judge(&unanswered, &members_of(&[]), &[], &covering(), past);
        assert!(unanswered.replay_armed(), "premise");
        assert!(events.matching(HELD_FOR_A_ROUND).is_empty(), "nobody has answered");

        let dir = tempfile::tempdir().unwrap();
        let owed = armed(dir.path());
        owed.replay_finished(node(1));
        judge(&owed, &members_of(&[1, 2]), &[], &covering(), past);
        assert!(owed.replay_armed(), "premise");
        assert!(events.matching(HELD_FOR_A_ROUND).is_empty(), "member 2 owes it");

        let dir = tempfile::tempdir().unwrap();
        let guarded = armed(dir.path());
        guarded.replay_finished(node(1));
        let naming_c = [reached(1, vector(&[(1, 100), (2, 50)]), None, block(None))];
        let only_b = members_of(&[1]);
        judge(&guarded, &only_b, &naming_c, &covering(), t0 + secs(100));
        judge(&guarded, &only_b, &[], &covering(), past);
        assert!(guarded.replay_armed(), "premise: within the guard's window");
        assert!(events.matching(HELD_FOR_A_ROUND).is_empty(), "a round of its own has succeeded");
    }

    /// A name a run read from the file is written back by that run's own rewrites.
    #[test]
    fn the_names_read_from_the_file_survive_a_later_runs_rewrite() {
        let (f, t0) = restored_armed();
        passed_with(&f.catchup, &[1, 2]);
        let t1 = t0 + secs(1);
        let next = another_run(f._dir.path(), 50, t1);
        judge(&next, &members_of(&[3]), &[], &covering(), t1 + secs(1));
        let owed = format!("owed = {}", node(3));
        assert!(floor_text(&f).contains(&owed), "premise: that run's tick rewrote the file");

        let third = another_run(f._dir.path(), 50, t0 + secs(3));
        assert!(third.awaited_members().contains(&node(2)), "read again after a second restart");
    }

    // -----------------------------------------------------------------------
    // A mark and a clear: orders forced at the test points
    // -----------------------------------------------------------------------

    /// How long a row waits for the other side before it fails.
    const OTHER_SIDE: Duration = Duration::from_secs(30);

    /// The other side of a forced order, started from a test point.
    struct Other<T> {
        started: std::rc::Rc<std::cell::RefCell<Option<Started<T>>>>,
        _armed: hooks::Armed,
    }

    struct Started<T> {
        ran_inside: bool,
        ended: std::sync::mpsc::Receiver<()>,
        thread: std::thread::JoinHandle<T>,
    }

    /// Run `side` on another thread when this thread reaches `point`. Where the point holds no
    /// state lock, `side` runs to its end before the point returns. Where it holds it, `side`
    /// is started and waits for the lock, and [`Other::finish`] waits for it.
    fn at_point<T: Send + 'static>(
        catchup: &Arc<CatchUp>,
        point: hooks::Point,
        side: impl FnOnce(&CatchUp) -> T + Send + 'static,
    ) -> Other<T> {
        let started = std::rc::Rc::new(std::cell::RefCell::new(None));
        let (slot, theirs) = (std::rc::Rc::clone(&started), Arc::clone(catchup));
        let armed = hooks::arm(point, move || {
            // The guard `try_lock` gives is dropped here, before the other side starts.
            let free = theirs.state.try_lock().is_some();
            let (end, ended) = std::sync::mpsc::channel();
            let thread = std::thread::spawn(move || {
                let out = side(&theirs);
                let _ = end.send(());
                out
            });
            if free {
                ended
                    .recv_timeout(OTHER_SIDE)
                    .expect("the other side ran to its end in the window");
            }
            *slot.borrow_mut() = Some(Started { ran_inside: free, ended, thread });
        });
        Other { started, _armed: armed }
    }

    impl<T> Other<T> {
        fn finish(self) -> T {
            let started =
                self.started.borrow_mut().take().expect("premise: the test point was reached");
            if !started.ran_inside {
                started.ended.recv_timeout(OTHER_SIDE).expect("the other side ran to its end");
            }
            started.thread.join().expect("the other side did not panic")
        }
    }

    /// Where a row ends: every fact at once, so that a failing row names them all.
    #[derive(Debug, PartialEq, Eq)]
    struct End {
        set: bool,
        gated: bool,
        owner_work_held: bool,
        memory: Option<CatchUpReason>,
        file: Option<CatchUpReason>,
    }

    fn file_reason(f: &Fixture) -> Option<CatchUpReason> {
        std::fs::read_to_string(f._dir.path().join(FILE))
            .ok()
            .map(|text| Marker::parse(&text).reason)
    }

    fn end(f: &Fixture, at: Instant) -> End {
        End {
            set: f.catchup.is_set(),
            gated: f.catchup.gated(at),
            owner_work_held: f.catchup.holds_owner_work(),
            memory: f.catchup.marker().map(|marker| marker.reason),
            file: file_reason(f),
        }
    }

    fn marked_as(reason: CatchUpReason) -> End {
        End {
            set: true,
            gated: true,
            owner_work_held: true,
            memory: Some(reason),
            file: Some(reason),
        }
    }

    const CLEARED: End =
        End { set: false, gated: false, owner_work_held: false, memory: None, file: None };

    fn delete_the_file(f: &Fixture) {
        std::fs::remove_file(f._dir.path().join(FILE)).unwrap();
    }

    /// The mark a replay page makes: `restored`, proven by what it showed lost, up to
    /// `lost_max`.
    fn prove(catchup: &CatchUp, lost_max: u64) -> std::io::Result<()> {
        catchup.mark_proven(
            CatchUpReason::Restored,
            node(2),
            kimmy_core::Hlc::new(lost_max, 0),
            Instant::now(),
        )
    }

    /// A tick that reaches peer 3, which this member covers ([`covers_it`]): dominance holds,
    /// and the peer is new to the marker, so the judgement rewrites the file first.
    fn covered_peer() -> [Reached; 1] {
        [reached(3, vector(&[(3, 100)]), None, block(None))]
    }

    fn covers_it() -> VersionVector {
        vector(&[(3, 100)])
    }

    /// A tick that reaches peer 3 ahead of a member holding nothing: no rule holds.
    fn peer_ahead() -> [Reached; 1] {
        [reached(3, vector(&[(3, 900)]), None, block(None))]
    }

    /// A judgement of a tick whose first contact came after `since` was read.
    fn judge_since(
        catchup: &CatchUp,
        since: MarksSeen,
        reached: &[Reached],
        mine: &VersionVector,
    ) -> Decision {
        catchup.evaluate(&Tick {
            me: node(9),
            reached,
            mine_witnessed: mine,
            mine_servable: mine,
            snapshot_pending: false,
            stalled: &[],
            live: None,
            expected_members: None,
            now: Instant::now(),
            since,
        })
    }

    /// E29: after a clear BY RULE, a loss a peer has already shown marks again. A rule can clear on a vector that was not
    /// true.
    #[test]
    fn a_proof_shown_before_a_rules_clear_marks_again() {
        let f = marked(CatchUpReason::Restored);
        prove(&f.catchup, 5).unwrap();
        f.catchup.clear("a rule");
        assert_eq!(end(&f, Instant::now()), CLEARED, "premise: the rule's clear");
        prove(&f.catchup, 5).unwrap();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    /// E36: the flag's rise wakes what waits on the gate where it gates a member that was serving: the mark that
    /// follows it reads the member as gated already and wakes nothing.
    #[test]
    fn the_rise_of_the_flag_wakes_what_waits_on_the_gate() {
        let f = marked(CatchUpReason::Restored);
        let begun = Instant::now();
        f.catchup.first_tick(begun);
        let past_the_wait = begun + f.catchup.wait() + Duration::from_secs(1);
        assert_eq!(
            (f.catchup.reason(), f.catchup.unknown(past_the_wait)),
            (Some(CatchUpReason::Restored), true),
            "premise: (the marker's reason, serving as unknown)"
        );
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        f.catchup.park_made(past_the_wait).unwrap();
        assert_eq!(
            (f.catchup.gated(past_the_wait), changes.has_changed().unwrap()),
            (true, true),
            "(gated, the subscriber has a change)"
        );
    }

    /// E44: a park made between the two steps of a page's arrival: the page, ending with nothing landed, does not put
    /// back the stall latch it closed, so once the flag has fallen the member is still gated.
    #[test]
    fn a_page_that_ends_after_a_park_puts_no_latch_back() {
        let (engine, _store) = an_engine();
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        // A snapshot already counted, so that the page's own mark is no evidence and the page closes the latch itself.
        f.catchup.mark_at(CatchUpReason::Snapshot, now).unwrap();
        let stalled = [StalledPull { peer: node(1), pages: 1, idle: Duration::from_secs(600) }];
        let covered = [reached(1, vector(&[(1, 5)]), None, block(None))];
        let mine = vector(&[(1, 5), (9, 5)]);
        let decision = f
            .catchup
            .evaluate(&Tick { stalled: &stalled, ..tick(&f.catchup, &covered, &mine, None, now) });
        assert_eq!(
            (decision, f.catchup.unknown_because(now), f.catchup.gated(now)),
            (Decision::Kept, Some(UnknownCause::StalledSnapshot), false),
            "premise: the stall latch open"
        );
        let (arriving, marked_the_page) = f.catchup.page_arrives(node(1), now);
        marked_the_page.unwrap();
        assert!(arriving.closed_latch, "premise: the page closed the latch");
        f.catchup.park_made(now).unwrap();
        drop(arriving);
        let reading = f.catchup.own_park_reading();
        let parked = engine.own_parked_events().unwrap();
        assert!(parked.is_empty(), "premise: a tick that reads nothing parked");
        f.catchup.own_park_read(reading, Some(parked), now);
        assert!(!f.catchup.own_flag_raised(), "premise: the flag has fallen");
        assert!(f.catchup.gated(now), "still gated");
    }

    /// With an own-parked write holding the gate, the member stays gated throughout
    /// page arrival, landing, landing-nothing, and judgements. And when a park is
    /// made between `page_arrives` and `page_ended` for a page that lands nothing,
    /// `page_ended` does not lower `page_moving` (under the marks test), so once the
    /// own-park flag falls while another pull moves, the member remains gated past
    /// a full wait with no counting peer.
    #[test]
    fn own_park_keeps_member_gated_and_marks_test_guards_page_moving() {
        let (engine, _store) = an_engine();

        // Part 1: own_flag up through begin, page arrival, landing nothing, landing,
        // and a judgement with no pull moving: gated throughout.
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        f.catchup.first_tick(now);
        f.catchup.mark_at(CatchUpReason::Snapshot, now).unwrap();
        f.catchup.park_made(now).unwrap();
        let past = now + Duration::from_secs(180);
        assert!(f.catchup.own_flag_raised(), "premise: own_flag up");
        assert!(f.catchup.gated(past), "gated after park_made");
        f.catchup.pull_begins(node(1), past).unwrap();
        assert!(f.catchup.gated(past), "gated after pull_begins");
        let (arriving, marked_page) = f.catchup.page_arrives(node(1), past);
        marked_page.unwrap();
        assert!(f.catchup.gated(past), "gated at page_arrives");
        drop(arriving);
        assert!(f.catchup.gated(past), "gated after landing nothing");
        let (mut arriving, marked_page) = f.catchup.page_arrives(node(1), past);
        marked_page.unwrap();
        arriving.end(PageEnd::MovedThePull);
        drop(arriving);
        assert!(f.catchup.gated(past), "gated after landing a page");
        let mine = vector(&[(9, 5)]);
        f.catchup.evaluate(&Tick {
            snapshot_pending: false,
            ..tick(&f.catchup, &[], &mine, None, past)
        });
        assert!(f.catchup.gated(past), "gated after judgement while own_flag is up");

        // Part 2: park made between `page_arrives` and `page_ended`, page landing
        // nothing, `page_moving` down before this arrival, then own_flag lowered
        // past a full wait with no counting peer while another pull moves: still gated.
        let f = marked(CatchUpReason::Restored);
        let now = Instant::now();
        f.catchup.first_tick(now);
        f.catchup.mark_at(CatchUpReason::Snapshot, now).unwrap();
        assert!(!f.catchup.page_moving_raised(), "premise: page_moving is down before arrival");
        let (arriving, marked_page) = f.catchup.page_arrives(node(1), now);
        marked_page.unwrap();
        assert!(arriving.raised_page_moving, "premise: this arrival raised page_moving");
        f.catchup.park_made(now).unwrap();
        drop(arriving);

        let past = now + Duration::from_secs(180);
        let reading = f.catchup.own_park_reading();
        let parked = engine.own_parked_events().unwrap();
        assert!(parked.is_empty(), "premise: nothing parked at the read");
        f.catchup.own_park_read(reading, Some(parked), past);
        assert!(!f.catchup.own_flag_raised(), "premise: own_flag has fallen");
        let mine = vector(&[(9, 5)]);
        f.catchup
            .evaluate(&Tick { snapshot_pending: true, ..tick(&f.catchup, &[], &mine, None, past) });
        assert!(
            f.catchup.page_moving_raised(),
            "page_moving must stay up because park_made incremented marks before page_ended"
        );
        assert_eq!(
            (f.catchup.gated(past), f.catchup.unknown_because(past)),
            (true, None),
            "still gated past a full wait with no counting peer while another pull moves"
        );
    }

    /// No latch opens while a write of the member's own is not in effect. A rule that holds but for a stalled pull opens
    /// none and nothing says the member serves as unknown; and once the flag has fallen, with no judgement since, the
    /// member is still gated.
    #[test]
    fn no_latch_opens_while_a_write_of_the_members_own_holds_it() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (engine, _store) = an_engine();
        let now = Instant::now();
        let stalled = [StalledPull { peer: node(1), pages: 1, idle: Duration::from_secs(600) }];
        let covered = [reached(1, vector(&[(1, 5)]), None, block(None))];
        let mine = vector(&[(1, 5), (9, 5)]);
        let judged = |f: &Fixture| {
            f.catchup.evaluate(&Tick {
                stalled: &stalled,
                ..tick(&f.catchup, &covered, &mine, None, now)
            })
        };
        let free = marked(CatchUpReason::Restored);
        assert_eq!(
            (judged(&free), free.catchup.unknown_because(now)),
            (Decision::Kept, Some(UnknownCause::StalledSnapshot)),
            "premise: a rule holds at this judgement but for the stalled pull, and opens the latch"
        );
        let said_by_the_free_one = events.matching("serves as unknown").len();
        assert!(
            said_by_the_free_one > 0,
            "premise: the free member's latch is said, so the capture hears the line"
        );
        let f = marked(CatchUpReason::Restored);
        f.catchup.park_made(now).unwrap();
        let decision = judged(&f);
        let said_while_parked = events.matching("serves as unknown").len() - said_by_the_free_one;
        let reading = f.catchup.own_park_reading();
        let parked = engine.own_parked_events().unwrap();
        assert!(parked.is_empty(), "premise: a tick that reads nothing parked");
        f.catchup.own_park_read(reading, Some(parked), now);
        assert!(!f.catchup.own_flag_raised(), "premise: the flag has fallen");
        assert_eq!(
            (decision, said_while_parked, f.catchup.gated(now)),
            (Decision::Kept, 0, true),
            "(the decision, lines saying it serves as unknown while parked, gated once the flag has fallen)"
        );
    }

    /// The owed latch is held shut the same way. A rule that holds but for a member that owes the replay past its hold
    /// opens none and nothing says the member serves as unknown; and once the flag has fallen, with no judgement since,
    /// the member is still gated.
    #[test]
    fn no_owed_latch_opens_while_a_write_of_the_members_own_holds_it() {
        let events = Events::default();
        let _not_alone = a_second_dispatcher();
        let _recording = tracing::subscriber::set_default(events.clone());
        let (engine, _store) = an_engine();
        // The free member's world, judged to the open latch.
        let _free = latched();
        let said_by_the_free_one = events.matching("serves as unknown").len();
        assert!(
            said_by_the_free_one > 0,
            "premise: the free member's latch is said, so the capture hears the line"
        );
        // The same world and the same two judgements, of a member with a park made.
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2]);
        let b = [peer_b()];
        f.catchup.park_made(t0 + secs(1)).unwrap();
        assert_eq!(
            judge(&f.catchup, &live, &b, &covering(), t0 + secs(5)),
            Decision::Kept,
            "premise: kept while C is inside its hold"
        );
        let decision = judge(&f.catchup, &live, &b, &covering(), t0 + secs(130));
        let said_while_parked = events.matching("serves as unknown").len() - said_by_the_free_one;
        assert_eq!(
            (f.catchup.own_flag_raised(), f.catchup.replay_armed(), f.catchup.owed_members()),
            (true, true, vec![node(2)]),
            "premise: (the flag up, the replay armed, who owes)"
        );
        let reading = f.catchup.own_park_reading();
        let parked = engine.own_parked_events().unwrap();
        assert!(parked.is_empty(), "premise: a tick that reads nothing parked");
        f.catchup.own_park_read(reading, Some(parked), t0 + secs(130));
        assert!(!f.catchup.own_flag_raised(), "premise: the flag has fallen");
        assert_eq!(
            (decision, said_while_parked, f.catchup.gated(t0 + secs(130))),
            (Decision::Kept, 0, true),
            "(the decision, lines saying it serves as unknown while parked, gated once the flag has fallen)"
        );
    }

    /// E17 leg 5: a guard that passes alone while a replay apply is in progress clears nothing: its batch may have
    /// committed a park the flag is not yet up for. **The product cannot make this world** (no apply runs at a guard's
    /// pass): the row holds a defence, and is no evidence that the state is reached.
    #[test]
    fn a_guard_that_passes_alone_clears_nothing_while_a_replay_apply_is_in_progress() {
        let (engine, _store) = an_engine();
        let f = marked(CatchUpReason::Restored);
        assert!(!f.catchup.own_flag_raised(), "premise: the flag down");
        let _applying = f.catchup.replay_applying(false).expect("premise: an apply in progress");
        let alone = crate::guard_rounds::AtPass { alone: true, ..Default::default() };
        f.catchup.at_guard_pass(&engine, &alone).unwrap();
        assert!(f.catchup.is_set(), "the marker is held");
    }

    /// E31: after the operator's clear, a new loss whose mark could not be written is not taken as shown: made again, it
    /// marks.
    #[test]
    fn a_new_loss_whose_mark_failed_after_the_operators_clear_marks_when_made_again() {
        let f = marked(CatchUpReason::Restored);
        prove(&f.catchup, 5).unwrap();
        delete_the_file(&f);
        f.catchup.refresh();
        assert_eq!(end(&f, Instant::now()), CLEARED, "premise: the delete is read");
        prove(&f.catchup, 5).unwrap();
        assert_eq!(
            end(&f, Instant::now()),
            CLEARED,
            "premise: the last clear was the operator's, so the loss already shown marks nothing"
        );
        let in_the_way = f._dir.path().join(format!("{FILE}.tmp"));
        std::fs::create_dir(&in_the_way).unwrap();
        let first = prove(&f.catchup, 6);
        assert_eq!(
            (first.is_err(), f.catchup.is_set()),
            (true, false),
            "the write fails and nothing is held: (an error, marked)"
        );
        std::fs::remove_dir(&in_the_way).unwrap();
        prove(&f.catchup, 6).unwrap();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_mark_made_as_the_operators_refresh_is_about_to_clear_is_not_lost() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        let other = at_point(&f.catchup, hooks::Point::RefreshBeforeClear, |catchup| {
            prove(catchup, 5).unwrap();
        });
        f.catchup.refresh();
        other.finish();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_mark_made_as_a_judgement_that_found_the_file_deleted_is_about_to_clear_is_not_lost() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        let since = f.catchup.marks_seen();
        let other = at_point(&f.catchup, hooks::Point::DeleteBranchBeforeClear, |catchup| {
            prove(catchup, 5).unwrap();
        });
        let decision = judge_since(&f.catchup, since, &peer_ahead(), &VersionVector::new());
        other.finish();
        assert_eq!(decision, Decision::Cleared("operator"), "premise: the delete branch");
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_mark_made_inside_a_rules_clear_before_the_removal_is_not_lost() {
        let f = marked(CatchUpReason::Restored);
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        let other = at_point(&f.catchup, hooks::Point::BeforeRemoval, |catchup| {
            prove(catchup, 5).unwrap();
        });
        f.catchup.clear("a rule");
        other.finish();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
        // A clear sends no notice, so the one seen here is the mark's.
        assert!(changes.has_changed().unwrap(), "what waits on the gate is woken");
    }

    #[test]
    fn a_mark_made_inside_the_operators_clear_is_not_lost() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        let other = at_point(&f.catchup, hooks::Point::BeforeRemoval, |catchup| {
            prove(catchup, 5).unwrap();
        });
        f.catchup.refresh();
        other.finish();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_mark_made_inside_a_clear_between_the_removal_and_the_flags_is_not_lost() {
        let f = marked(CatchUpReason::Restored);
        let other = at_point(&f.catchup, hooks::Point::BeforeFlags, |catchup| {
            prove(catchup, 5).unwrap();
        });
        f.catchup.clear("a rule");
        other.finish();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_judgement_due_while_a_mark_is_being_installed_keeps_the_marker() {
        // A weaker marker held: with none, a judgement at the point finds nothing to rewrite.
        let f = marked(CatchUpReason::Snapshot);
        assert!(
            !f.catchup.marker().unwrap().seen.contains(&node(3)),
            "premise: the judgement grows the seen set, and so rewrites the file"
        );
        let since = f.catchup.marks_seen();
        let other = at_point(&f.catchup, hooks::Point::BeforeInstall, move |catchup| {
            judge_since(catchup, since, &covered_peer(), &covers_it())
        });
        prove(&f.catchup, 5).unwrap();
        let decision = other.finish();
        assert_eq!(
            (decision, end(&f, Instant::now())),
            (Decision::Kept, marked_as(CatchUpReason::Restored))
        );
    }

    #[test]
    fn a_rule_judged_on_what_was_read_before_a_stronger_mark_does_not_clear_it() {
        let f = marked(CatchUpReason::Snapshot);
        let since = f.catchup.marks_seen();
        prove(&f.catchup, 5).unwrap();
        let decision = judge_since(&f.catchup, since, &covered_peer(), &covers_it());
        assert_eq!(
            (decision, end(&f, Instant::now())),
            (Decision::Kept, marked_as(CatchUpReason::Restored))
        );
    }

    #[test]
    fn a_rule_judged_on_what_was_read_after_a_mark_clears_it() {
        let f = marked(CatchUpReason::Snapshot);
        prove(&f.catchup, 5).unwrap();
        let since = f.catchup.marks_seen();
        let decision = judge_since(&f.catchup, since, &covered_peer(), &covers_it());
        assert_eq!((decision, end(&f, Instant::now())), (Decision::Cleared("dominance"), CLEARED));
    }

    #[test]
    fn a_rule_judged_on_what_was_read_before_a_fresh_proof_of_a_held_marker_does_not_clear_it() {
        let f = marked(CatchUpReason::Restored);
        let since = f.catchup.marks_seen();
        prove(&f.catchup, 5).unwrap();
        let decision = judge_since(&f.catchup, since, &covered_peer(), &covers_it());
        assert_eq!(
            (decision, end(&f, Instant::now())),
            (Decision::Kept, marked_as(CatchUpReason::Restored))
        );
    }

    #[test]
    fn two_marks_at_once_leave_memory_and_file_with_one_reason() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let f = Fixture { _dir: dir, catchup };
        let other = at_point(&f.catchup, hooks::Point::BeforeInstall, |catchup| {
            prove(catchup, 5).unwrap();
        });
        f.catchup.mark(CatchUpReason::Snapshot).unwrap();
        other.finish();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_repeated_proof_does_not_hold_a_rule_off() {
        let f = marked(CatchUpReason::Restored);
        prove(&f.catchup, 5).unwrap();
        let since = f.catchup.marks_seen();
        prove(&f.catchup, 5).unwrap();
        let decision = judge_since(&f.catchup, since, &covered_peer(), &covers_it());
        assert_eq!((decision, end(&f, Instant::now())), (Decision::Cleared("dominance"), CLEARED));
    }

    /// [`judge`], for a tick whose first contact came after `since` was read.
    fn judge_from(
        catchup: &CatchUp,
        since: MarksSeen,
        live: &Members,
        reached: &[Reached],
        mine: &VersionVector,
        now: Instant,
    ) -> Decision {
        catchup.replay_note_members(&ReplayTick {
            me: node(9),
            members: Some(live),
            reached,
            expected_members: None,
            now,
        });
        catchup.replay_settle();
        catchup.refresh();
        let ids = live.node_ids();
        let mut t = tick(catchup, reached, mine, Some(&ids), now);
        t.since = since;
        catchup.evaluate(&t)
    }

    /// A member inside C's owed hold, then a fresh proof, then the judgement past the hold, of
    /// a tick that read the marks before the proof (`before`) or after it.
    fn judged_past_the_hold_around_a_proof(before: bool) -> (Decision, Option<UnknownCause>, bool) {
        let (f, t0) = restored_armed();
        let live = members_of(&[1, 2]);
        let b = [peer_b()];
        assert_eq!(
            judge(&f.catchup, &live, &b, &covering(), t0 + secs(5)),
            Decision::Kept,
            "premise: C's hold"
        );
        let earlier = f.catchup.marks_seen();
        f.catchup
            .mark_proven(
                CatchUpReason::Restored,
                node(2),
                kimmy_core::Hlc::new(5, 0),
                t0 + secs(129),
            )
            .unwrap();
        let since = if before { earlier } else { f.catchup.marks_seen() };
        let at = t0 + secs(130);
        let decision = judge_from(&f.catchup, since, &live, &b, &covering(), at);
        (decision, f.catchup.unknown_because(at), f.catchup.gated(at))
    }

    #[test]
    fn a_rule_judged_on_what_was_read_before_a_proof_does_not_open_the_owed_latch() {
        assert_eq!(judged_past_the_hold_around_a_proof(true), (Decision::Kept, None, true));
    }

    #[test]
    fn a_rule_judged_on_what_was_read_after_a_proof_opens_the_owed_latch() {
        assert_eq!(
            judged_past_the_hold_around_a_proof(false),
            (Decision::Kept, Some(UnknownCause::OwedReplay), false)
        );
    }

    #[test]
    fn a_mark_whose_write_fails_still_holds_a_rule_off() {
        let f = marked(CatchUpReason::Snapshot);
        let since = f.catchup.marks_seen();
        let in_the_way = tmp_beside(&f._dir.path().join(FILE));
        std::fs::create_dir(&in_the_way).unwrap();
        let refused = f.catchup.mark(CatchUpReason::Restored);
        std::fs::remove_dir(&in_the_way).unwrap();
        assert!(refused.is_err(), "premise: the stronger write fails");
        let decision = judge_since(&f.catchup, since, &covered_peer(), &covers_it());
        assert_eq!(
            (decision, end(&f, Instant::now())),
            (Decision::Kept, marked_as(CatchUpReason::Snapshot))
        );
    }

    #[test]
    fn a_fresh_proof_after_the_operators_delete_survives_the_refresh() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        prove(&f.catchup, 5).unwrap();
        f.catchup.refresh();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[test]
    fn a_fresh_proof_after_the_operators_delete_survives_the_judgement() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        prove(&f.catchup, 5).unwrap();
        let since = f.catchup.marks_seen();
        let decision = judge_since(&f.catchup, since, &peer_ahead(), &VersionVector::new());
        assert_eq!(
            (decision, end(&f, Instant::now())),
            (Decision::Kept, marked_as(CatchUpReason::Restored))
        );
    }

    #[test]
    fn a_proof_whose_write_fails_gates_and_wakes_and_is_written_by_its_retry() {
        let f = marked(CatchUpReason::Restored);
        f.catchup.first_tick(Instant::now());
        let past = Instant::now() + secs(600);
        assert!(f.catchup.unknown(past), "premise: serving, the wait run out");
        let mut changes = f.catchup.subscribe();
        changes.mark_unchanged();
        delete_the_file(&f);
        let in_the_way = tmp_beside(&f._dir.path().join(FILE));
        std::fs::create_dir(&in_the_way).unwrap();
        let proof = || {
            f.catchup.mark_proven(
                CatchUpReason::Restored,
                node(2),
                kimmy_core::Hlc::new(5, 0),
                past,
            )
        };
        let refused = proof();
        assert_eq!(
            (refused.is_err(), f.catchup.gated(past), changes.has_changed().unwrap()),
            (true, true, true),
            "(the write's error is returned, the member is gated, what waits is woken)"
        );
        std::fs::remove_dir(&in_the_way).unwrap();
        proof().unwrap();
        f.catchup.refresh();
        assert_eq!(end(&f, past), marked_as(CatchUpReason::Restored), "the retry writes");
    }

    #[test]
    fn a_repeated_proof_after_the_operators_delete_does_not_undo_it_before_the_refresh() {
        let f = marked(CatchUpReason::Restored);
        prove(&f.catchup, 5).unwrap();
        delete_the_file(&f);
        prove(&f.catchup, 5).unwrap();
        f.catchup.refresh();
        assert_eq!(end(&f, Instant::now()), CLEARED);
    }

    #[test]
    fn a_first_snapshot_mark_whose_write_fails_is_written_by_its_retry() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        let in_the_way = tmp_beside(&f._dir.path().join(FILE));
        std::fs::create_dir(&in_the_way).unwrap();
        let refused = f.catchup.mark(CatchUpReason::Snapshot);
        assert!(refused.is_err(), "the write's error is returned");
        std::fs::remove_dir(&in_the_way).unwrap();
        f.catchup.mark(CatchUpReason::Snapshot).unwrap();
        f.catchup.refresh();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    #[cfg(unix)]
    fn inode(f: &Fixture) -> u64 {
        std::os::unix::fs::MetadataExt::ino(&std::fs::metadata(f._dir.path().join(FILE)).unwrap())
    }

    /// A write that fails after its rename leaves a file that is there and may not last: the
    /// next mark writes it again, and once one has succeeded the next does not.
    #[cfg(unix)]
    #[test]
    fn a_write_that_failed_after_its_rename_is_made_again_and_once_only() {
        let f = marked(CatchUpReason::Restored);
        delete_the_file(&f);
        let _failing = hooks::fail_next_directory_sync();
        let refused = prove(&f.catchup, 5);
        assert_eq!(
            (refused.is_err(), file_reason(&f)),
            (true, Some(CatchUpReason::Restored)),
            "(the write's error is returned, the renamed file is there)"
        );
        let unsynced = inode(&f);
        prove(&f.catchup, 5).unwrap();
        let written = inode(&f);
        assert_ne!(written, unsynced, "the retry writes it again");
        prove(&f.catchup, 6).unwrap();
        assert_eq!(inode(&f), written, "a write that succeeded is not made again");
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    /// Where it was a stronger mark's write that failed so, the file holds the stronger
    /// reason and memory the weaker: writing again must not put the weaker one on disk.
    #[cfg(unix)]
    #[test]
    fn writing_again_after_a_failed_stronger_mark_never_weakens_the_file() {
        let f = marked(CatchUpReason::Snapshot);
        let _failing = hooks::fail_next_directory_sync();
        let refused = f.catchup.mark(CatchUpReason::Restored);
        assert_eq!(
            (refused.is_err(), f.catchup.reason(), file_reason(&f)),
            (true, Some(CatchUpReason::Snapshot), Some(CatchUpReason::Restored)),
            "premise: the stronger write failed after its rename"
        );
        let unsynced = inode(&f);
        f.catchup
            .mark_proven(
                CatchUpReason::Snapshot,
                node(2),
                kimmy_core::Hlc::new(5, 0),
                Instant::now(),
            )
            .unwrap();
        assert_eq!(
            (inode(&f) != unsynced, file_reason(&f)),
            (true, Some(CatchUpReason::Restored)),
            "(written again, and not weaker)"
        );
    }

    #[test]
    fn a_mark_after_a_clear_that_nothing_raced_holds() {
        let f = marked(CatchUpReason::Restored);
        f.catchup.clear("a rule");
        prove(&f.catchup, 5).unwrap();
        assert_eq!(end(&f, Instant::now()), marked_as(CatchUpReason::Restored));
    }

    // -- the gate the restart scan's abandon waits on (ADR-272, decision 9) -------------------------------------------------

    /// A clustered start: the replay of its own origin armed, then settled by the one member there is. Until the settle the gate
    /// is shut; at the settle it opens and wakes what waits on it, with nothing else poking it.
    #[test]
    fn the_abandon_gate_is_shut_until_the_replay_of_this_origin_is_settled_and_wakes_at_the_settle()
    {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        assert!(
            !catchup.abandons_may_run(),
            "before this run has decided its replay, \"not armed\" proves nothing"
        );
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        assert!(catchup.replay_armed(), "premise: the replay is armed");
        assert!(!catchup.abandons_may_run(), "armed and not settled");
        let mut gate = catchup.subscribe_abandon_gate();
        gate.mark_unchanged();
        note(&catchup, &[1, 9], &[1], t0);
        catchup.replay_finished(node(1));
        catchup.replay_settle();
        assert!(!catchup.replay_armed(), "premise: the replay settled");
        assert!(catchup.abandons_may_run(), "settled, no marker, no guard");
        assert!(gate.has_changed().unwrap(), "and the settle woke what waits on the gate");
    }

    /// A clustered member that never reaches a peer keeps its replay armed however long it runs, past the wait and the dwell: no
    /// time bound opens the gate, so it abandons nothing.
    #[test]
    fn a_member_that_reaches_no_peer_never_opens_the_abandon_gate() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let late = t0 + catchup.dwell() + Duration::from_secs(3600);
        for at in [t0, t0 + catchup.dwell(), late] {
            note(&catchup, &[9], &[], at);
            catchup.replay_settle();
            assert!(catchup.replay_armed(), "nobody has answered at {:?}", at - t0);
            assert!(!catchup.abandons_may_run(), "the gate stays shut at {:?}", at - t0);
        }
    }

    /// Clustering off: the replay is forgotten at the start, and the gate opens at once.
    #[test]
    fn with_clustering_off_the_abandon_gate_opens_when_the_replay_is_forgotten() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        let mut gate = catchup.subscribe_abandon_gate();
        gate.mark_unchanged();
        catchup.forget_replay();
        assert!(catchup.abandons_may_run());
        assert!(gate.has_changed().unwrap(), "the decision woke what waits on the gate");
    }

    /// The marker holds the gate shut after the replay has settled, also where the member is not gated (the wait has run out),
    /// and its clear opens it and wakes what waits.
    #[test]
    fn the_catching_up_marker_holds_the_abandon_gate_shut_and_its_clear_opens_it() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_millis(1));
        catchup.forget_replay();
        catchup.mark(CatchUpReason::Snapshot).unwrap();
        assert!(catchup.is_set(), "premise: the marker is set");
        assert!(!catchup.abandons_may_run(), "the marker holds the gate");
        catchup.first_tick(Instant::now());
        std::thread::sleep(Duration::from_millis(20));
        assert!(
            !catchup.gated(Instant::now()),
            "premise: the wait has run out, so the member is not gated"
        );
        assert!(!catchup.abandons_may_run(), "and the marker still holds the gate");
        let mut gate = catchup.subscribe_abandon_gate();
        gate.mark_unchanged();
        catchup.clear("a rule");
        assert!(catchup.abandons_may_run(), "cleared");
        assert!(gate.has_changed().unwrap(), "and the clear woke what waits on the gate");
    }

    /// The mistaken-restore guard's hold shuts the gate, and its release opens it.
    #[test]
    fn the_guard_hold_shuts_the_abandon_gate_until_its_release() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = CatchUp::open(dir.path(), Duration::from_secs(120));
        catchup.forget_replay();
        catchup.hold_for_guard();
        assert!(!catchup.abandons_may_run());
        let mut gate = catchup.subscribe_abandon_gate();
        gate.mark_unchanged();
        catchup.release_guard_hold();
        assert!(catchup.abandons_may_run());
        assert!(gate.has_changed().unwrap());
    }

    /// What the scan awaits returns on the settle alone, unpoked, within a bounded time.
    #[test]
    fn a_waiter_on_the_abandon_gate_returns_at_the_settle_unpoked() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = Arc::new(CatchUp::open(dir.path(), Duration::from_secs(120)));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let waiter = {
            let catchup = Arc::clone(&catchup);
            std::thread::spawn(move || {
                let rt =
                    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
                rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), catchup.abandons_allowed())
                        .await
                        .is_ok()
                })
            })
        };
        std::thread::sleep(Duration::from_millis(50));
        assert!(!waiter.is_finished(), "the waiter waits while the replay is armed");
        note(&catchup, &[1, 9], &[1], t0);
        catchup.replay_finished(node(1));
        catchup.replay_settle();
        assert!(waiter.join().unwrap(), "the waiter returned at the settle, before its bound");
    }

    /// Two peers: one answers the replay with nothing, the other is gone and stays gone. Past the dwell the absent one no longer
    /// owes, the replay settles on the empty answer, and the gate opens and wakes its waiter: what the product does, and the
    /// residual `docs/operations.md` names (a binding only the absent peer holds is not waited for).
    #[test]
    fn with_one_peer_answering_empty_and_the_other_gone_past_the_dwell_the_abandon_gate_opens() {
        let dir = tempfile::tempdir().unwrap();
        let catchup = Arc::new(CatchUp::open(dir.path(), Duration::from_secs(120)));
        let t0 = Instant::now();
        catchup.arm_replay_at(kimmy_core::Hlc::new(50, 0), None, t0).unwrap();
        let dwell = catchup.dwell();
        let waiter = {
            let catchup = Arc::clone(&catchup);
            std::thread::spawn(move || {
                let rt =
                    tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
                rt.block_on(async {
                    tokio::time::timeout(Duration::from_secs(10), catchup.abandons_allowed())
                        .await
                        .is_ok()
                })
            })
        };
        note(&catchup, &[1, 2, 9], &[1], t0);
        catchup.replay_finished(node(1));
        catchup.replay_settle();
        assert!(!catchup.abandons_may_run(), "member 2 is listed and has not answered");
        let t1 = t0 + Duration::from_secs(5);
        for at in [t1, t1 + dwell - Duration::from_secs(1)] {
            note(&catchup, &[1, 9], &[], at);
            catchup.replay_settle();
            assert!(!catchup.abandons_may_run(), "member 2 has not been gone for the dwell");
        }
        std::thread::sleep(Duration::from_millis(50));
        assert!(!waiter.is_finished(), "the waiter waits while member 2 owes");
        note(&catchup, &[1, 9], &[], t1 + dwell);
        catchup.replay_settle();
        assert!(
            !catchup.replay_armed(),
            "member 2 has left, and the empty answer settles the replay"
        );
        assert!(catchup.abandons_may_run(), "the gate opens");
        assert!(waiter.join().unwrap(), "and the waiter returned at the settle, unpoked");
    }
}
