//! Anti-entropy: deciding what to send a peer, and applying what one sends.
//!
//! Deliberately transport-free. Everything here works between two `Engine`
//! values in one process, which is how it is tested — convergence is a property
//! of the merge rules, not of the network, and mixing the two would make
//! failures ambiguous. The replication transport calls into this; it does not
//! reimplement it.
//!
//! ```text
//!   A                                    B
//!   │  version_vector() ────────────────▶│
//!   │                                    │  behind(theirs) -> Some(from)
//!   │◀──────────── entries_for_peer(from)│
//!   │  apply_batch(entries)              │
//! ```
//!
//! Both directions run the same exchange, which is why one round converges both
//! ways rather than only pushing.

use kimmy_core::Epoch;
use std::collections::HashMap;
use std::sync::Arc;

use kimmy_core::{
    CollectionId, DocId, Hlc, NodeId, OpKind, OplogEntry, Origin, Stamp, VersionVector,
};
use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::codec::{FreshInsert, Proofs};
use crate::docs::RemoteApplied;
use crate::engine::{Arrival, Engine, WriteTxn, WriterHolder};
use crate::error::Result;
use crate::hold_meter::{ServeWalk, WalkPath};
use crate::index::UniqueViolation;
use crate::meta::CollectionMeta;
use crate::replicated_tables::ReplicatedTables;
use crate::walk::{WalkScope, open_walk_table};
use crate::watch::{ExamineBudget, OplogWindow};

/// A window served to a peer ends with the entry with which the documents and merge states in it come to this much, always
/// with one entry at the least (ADR-323). A member holds one for each peer that is behind, and again as the frame it goes
/// out in. It is far more than a full window of ordinary documents, and a peer that is behind asks for the next one at once.
pub const SERVED_WINDOW_BYTES: usize = 16 << 20;

/// What applying a batch of replicated entries did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SyncOutcome {
    /// Entries that won and changed a document.
    pub applied: usize,
    /// Entries already covered by an equal or newer local version. Expected,
    /// not an error: peers resend overlapping ranges by design.
    pub superseded: usize,
    /// Schema changes applied: collections, indexes, vector configuration.
    /// Not one this node already held as sent: see [`Self::ddl_held`].
    pub ddl: usize,
    /// Schema changes a window carried that this node already held, byte for
    /// byte, and so not applied again, with no commit for their append: the
    /// overlap of a push and a pull, or a third member relaying what the
    /// origin pushed. A kind's own writes before the append are unchanged (a
    /// replayed drop of an index already gone records its tombstone).
    pub ddl_held: usize,
    /// Batches this round stopped short at an entry for a collection this
    /// node does not hold and has no tombstone for (ADR-148). At most one
    /// per batch: the entry and everything after it are left for the next
    /// window, and nothing past it is witnessed, so the position stays
    /// below the entry rather than claiming it. Which collection it was is
    /// in [`Self::unknown`].
    ///
    /// Counted per **batch**, not per entry: a stopped batch stops once,
    /// at one entry, and the warning names that entry and its collection.
    ///
    /// Zero in a healthy cluster, because collection creation replicates
    /// and sorts before the documents written into it, and because a
    /// collection dropped here leaves a tombstone that makes those
    /// documents history rather than a stop. Non-zero is a hole: the
    /// creation was witnessed here without being applied, or has aged out
    /// of the peer's oplog. Either way the collection has to arrive by
    /// another route — the loop asks the peer for a snapshot — and until it
    /// does the same window is re-served and stops at the same entry, which
    /// keeps the lag gauge honest about it.
    pub unknown_collection: usize,
    /// The collection a stopped batch stopped at, when
    /// [`Self::unknown_collection`] is non-zero: its id, and its name if the
    /// entry carried one (a schema change does; a document names only the
    /// id, which is all a node without the collection can know).
    pub unknown: Option<UnknownCollection>,
    /// Replicated schema changes this node could not apply to its current
    /// state and skipped: a definition this build cannot apply, or a name
    /// already taken by a different definition it cannot arbitrate
    /// (ADR-123). Not a definition its documents do not fit — that is built,
    /// with those documents filed unkeyed under it (ADR-139).
    ///
    /// Counted rather than failed, because the refusal is a fact about this
    /// node's data and retrying the entry unchanged can never succeed; the
    /// entry is witnessed so it is not re-served, and the divergence is
    /// visible here, in the log, and on `/metrics`.
    pub ddl_refused: usize,
    /// Replicated index drops this node declined because the index standing
    /// under the name here was created *after* the drop (ADR-132), **and
    /// which it had not already recorded**.
    ///
    /// Two things reach that branch and only one of them is news. A drop
    /// re-served past the recreation it preceded is the rule doing its job,
    /// and this node has a tombstone proving it applied that drop when it was
    /// current -- so it is recognised and NOT counted. A drop from a member
    /// whose clock trailed the creator's is one this node has never seen, and
    /// it leaves this member holding an index its peers have dropped, which
    /// nothing else reports (ADR-141). That is what this counts.
    ///
    /// The witnessed vector was supposed to keep the first rare enough that a
    /// rising count meant the second. It did not: round 0270 saw the series
    /// rise on a healthy cluster, deterministically, over three iterations --
    /// so the counter said "look for a clock problem" when there was none.
    /// Telling them apart is cheaper than keeping the first rare.
    pub ddl_declined: usize,
    /// The entries behind [`Self::ddl_refused`] and [`Self::ddl_declined`],
    /// by stamp, in the order the batch met them: what a confirmation reads to
    /// say *which* change a member could not take, rather than that some
    /// change in the window was one (ADR-191). Exact for a batch that
    /// succeeded, which is the only kind a push answers with; a failed batch
    /// keeps the refusals its commits made final and may list a decline that
    /// did not land, which no reader of a failed batch uses.
    pub refused_at: Vec<kimmy_core::Stamp>,
    /// Entries this round left for a later window rather than witnessing
    /// (ADR-148): above the vector the peer introduced the window with, so
    /// nothing says the entries between this node's position and them were
    /// carried too; or for a collection this node does not hold and has no
    /// tombstone for, which may still arrive. Neither is a fact about the
    /// data, so neither moves the witnessed vector, and the window is
    /// re-served from where it stopped.
    pub deferred: usize,
    /// Batches this round stopped short at an entry that waits, with nothing
    /// missing. Nearly always a replicated creation whose name this node
    /// cannot create yet: a drop of an earlier collection of that name still
    /// has rows under the id it derives, and the drop purger is removing them
    /// (ADR-189); the purger is asked to take that id next, and a later window
    /// takes the creation once it has. Also a replicated creation that was
    /// overtaken while it was applied (ADR-257): the collection it was judged
    /// by went, or changed, before the creation could be appended, and the
    /// next delivery judges it again, whether or not anything is being purged.
    /// Each has its own log line. At most one per batch, like
    /// [`Self::unknown_collection`], and like it the entry and everything
    /// after it are left for the next window. Unlike it, no repair is planned.
    pub purge_pending: usize,
    /// The entry a batch stopped at when [`Self::purge_pending`] is non-zero,
    /// so a replay resumes just before it rather than past the window.
    pub purge_pending_at: Option<kimmy_core::Stamp>,
    /// Batches with no window that stopped at an entry standing behind an event of its origin this member holds parked (ADR-148,
    /// amended): that entry and what follows it are left.
    pub parked_stop: usize,
    /// The entry such a batch stopped at when [`Self::parked_stop`] is non-zero.
    pub parked_stop_at: Option<kimmy_core::Stamp>,
    /// Batches this round stopped short at an entry or state of a `field` collection whose clock is
    /// more than `max_clock_skew_secs` ahead of this member's physical clock (U1): refused until due,
    /// not applied, not witnessed, with everything stamped after it left for the next window. At
    /// most one per batch. A stop, not a decision: it is not part of [`Self::total`], and
    /// [`Self::stopped`] is what carries it. Nothing is missing, so no repair is planned: the
    /// window is asked for again from the same place and applies once the entry is due.
    pub clock_refused: usize,
    /// The refusal a batch stopped at when [`Self::clock_refused`] is non-zero: which entry, from
    /// which origin, by which check, and how long until it is due.
    pub clock_refused_at: Option<crate::clock_bound::ClockStop>,
    /// The peer the round was with, once it has introduced itself.
    pub peer: Option<NodeId>,
    /// How far the peer trails *this* node, in milliseconds of history —
    /// the span between its coverage and ours, counted only at origins where
    /// the peer also lacks an entry retention has removed here. Above
    /// tombstone retention it names a stale rejoiner (ADR-085); zero for a
    /// peer that can still be served every entry it lacks, however wide the
    /// gap (ADR-097). A different question from `lag_ms`, and a different
    /// measure. See [`lag_beyond_horizon_ms`].
    pub behind_ms: u64,
    /// How far behind in time this node is after the round, in milliseconds:
    /// the age of the newest entry it has applied from an origin a peer holds
    /// newer entries of, worst origin.
    ///
    /// Zero when caught up. Grows with the wall clock while a backlog is
    /// being drained, which is what an operator alerts on; the span of the
    /// history still missing does not, and read 0 for a bulk insert whose
    /// stamps all lie within a second (ADR-122). See [`lag_behind_ms`].
    pub lag_ms: u64,
    /// Whether this round's pull reached the peer's true tail: the oplog
    /// window ended because the peer's log ran out, not because the batch
    /// cap was spent (ADR-127's `exhausted`, carried through). This is a
    /// convergence claim independent of the clock — the one signal that
    /// would have contradicted `lag_ms == 0` during finding 14, since a
    /// round can be mid-backlog with `lag_ms` still reading low for a bulk
    /// insert whose stamps cluster within a second (ADR-122) while
    /// `exhausted` correctly reads `false`.
    ///
    /// **Broader than [`crate::watch::OplogWindow::exhausted`], which this
    /// field is not always a plain copy of.** `OplogWindow::exhausted`
    /// answers one narrower question — did this particular oplog scan reach
    /// the end — and says nothing when no scan happened at all. This field
    /// is also `true` in two cases `OplogWindow` never covers: when there
    /// was nothing to pull, so no `Entries` message was exchanged at all,
    /// and when a `BeyondHorizon` snapshot pull completed (a full snapshot
    /// is, by construction, everything the peer held as of the pull — the
    /// snapshot's own version of "reached the tail"). Both are set by
    /// `kimmy-cluster`'s `sync_once`, which owns this broader claim; nothing
    /// in this module computes either. `false` on every path exercised by
    /// the network-free tests in this module other than an explicit
    /// exhausted batch.
    pub exhausted: bool,
    /// The existence half of the cross-member divergence check (ADR-133):
    /// collections the peer holds that this node does not, found this
    /// round. `None` when the check did not run this round at all — a round
    /// whose pull did not reach the peer's tail (`exhausted == false`) skips
    /// it, because that is precisely the state a truncated sync window can
    /// fake without being true. `Some` (possibly holding an empty set) once
    /// it ran, which is whenever `exhausted` is `true`. See
    /// [`crate::divergence::compare`] for what it does and does not report,
    /// and why the count half below is carried separately rather than
    /// folded into this set.
    /// `None` on every path exercised by the network-free tests in this
    /// module: the check itself lives in `kimmy-cluster`, which is the only
    /// place a peer's answer exists.
    pub divergent: Option<std::collections::BTreeSet<kimmy_core::CollectionId>>,
    /// The count half: the collection probed for a document count this
    /// round, and whether it disagreed. Carried apart from `divergent`
    /// because the two halves confirm on different rhythms — the existence
    /// half is checked in full every round the check runs at all, while
    /// only one collection is probed per round, so folding a count finding
    /// into the same set as existence findings is what made a count
    /// divergence structurally unconfirmable on any node holding more than
    /// one collection (see [`crate::divergence::DivergenceTracker::observe`]).
    /// `None` under the same conditions as `divergent`, and additionally
    /// whenever no collection was probed or the peer's answer for it was
    /// judged untrustworthy this round (a lagging peer; see
    /// `divergence_probe_for` in `kimmy-cluster`).
    pub count_probe: Option<(kimmy_core::CollectionId, bool)>,
    /// Whether the count half was *deferred* this round: a collection was
    /// named for a count, the check ran, and the caller dropped the probe
    /// because the peer is behind this node and still advancing
    /// (`divergence_probe_for` in `kimmy-cluster`, ADR-133 defect 2 as
    /// amended by ADR-145), or because either member is catching up
    /// (ADR-237's addendum). `false` whenever `count_probe` is `Some`, and
    /// also when there was simply nothing to probe. Carried so a caller can
    /// count "compared" and "deferred" apart: without it a count half that
    /// never runs against a peer permanently behind is indistinguishable
    /// from one that runs and agrees. Set only by `kimmy-cluster`'s
    /// `sync_once`, like the two fields above.
    pub count_probe_deferred: bool,
    /// What the cut digest probe of this contact came to (B3): `None` when it
    /// was not asked (the round ended before the check, or the peer's witnessed
    /// vector was not read). Set only by `kimmy-cluster`'s `sync_once`, beside
    /// `divergent`.
    pub digest: Option<crate::digest_probe::DigestRound>,
    /// What the definition digest probe of this contact came to (B3 half 2):
    /// `None` when it was not asked. Set beside `digest`, and independent of it.
    pub definitions: Option<crate::definition_probe::DefinitionRound>,
    /// Whether an immediate second pull from the same peer would carry more
    /// (ADR-157): the peer said its scan stopped at the batch limit rather
    /// than at the end of its oplog, and this node took the whole window it
    /// was served, so the next pull starts strictly later.
    ///
    /// Not the negation of [`Self::exhausted`], and deliberately narrower.
    /// `exhausted` answers whether the round earned the divergence check;
    /// this answers whether pulling again *now* makes progress, which two
    /// unexhausted states do not: a batch that stopped at a collection this
    /// node lacks re-serves the same window and stops at the same entry
    /// however often it is asked for — the repair planned at that stop is
    /// what moves it — and a snapshot pull left to resume goes on at the
    /// next round with the peer, a page at a time, on ADR-152's terms. Read
    /// by the loop to decide whether to spend another of the tick's pulls on
    /// this peer; the pull that comes back with it `false` is the tick's
    /// last contact with the peer, and the one the divergence accounting is
    /// decided on.
    ///
    /// Taken from what the peer *said* about its own window (ADR-127's
    /// `exhausted`), never re-derived from how many entries arrived: a short
    /// batch means the tail, and that inference is the one ADR-126 removed.
    /// Set only by `kimmy-cluster`'s `sync_once`, like the three fields
    /// above.
    pub truncated: bool,
    /// Whether this pull's window ended at the sender's budget (ADR-194): a
    /// partial window, which the `merged from peer` line counts. Set only by
    /// `kimmy-cluster`'s `sync_once`.
    pub partial: bool,
    /// Whether this pull moved this node's position against the peer: its
    /// witnessed vector rose, or a span it names resumes further on. What
    /// ADR-157's ceiling counts, since a partial window can advance the
    /// position without applying anything (ADR-194). Set only by
    /// `kimmy-cluster`'s `sync_once`, from `applied`, `partial` and
    /// `coverage_raised` below, plus the span-resume signal `sync_once`
    /// alone can see.
    pub advanced: bool,
    /// Whether this batch's own coverage rose above `mine` -- the `held`
    /// this pull's own `AskEntries` sent -- for an origin *other than this
    /// node's current one* (an earlier epoch of this node counts: after a
    /// restore a peer serves it the tail it lost): an applied
    /// entry, a schema change, a released held mark or a superseded entry
    /// all count, since each is real progress on that origin whether or not
    /// it left its own row in `OPLOG_WITNESSED` to raise (`applied`,
    /// `partial`, `ddl`, `superseded` each cover only some of these, and
    /// none of them the released-held-mark case). Not from a before/after
    /// read of the whole *current* vector: the latter is also moved by
    /// unrelated local activity landing between the two reads on a busy
    /// node (a client write, a TTL expiry, another origin's push), which is
    /// not this batch's progress -- comparing against the fixed `mine`
    /// this round already sent avoids that race by construction, rather
    /// than by hoping nothing else touches the same row before a later
    /// re-raise notices. Set by [`Engine::apply_peer_window_arrived_into`].
    pub coverage_raised: bool,
    /// Whether this round was spent repairing (ADR-148): re-serving the
    /// peer's oplog from below this node's position, or pulling its
    /// snapshot, because a divergence had been confirmed against it or a
    /// batch had stopped at a collection this node lacks. Set only by
    /// `kimmy-cluster`'s `sync_once`, like `exhausted`.
    pub repairing: bool,
    /// Whether the repair this round was spent on is a *count* repair (a replay or a
    /// whole-database or scoped snapshot, ADR-148), the half `kimmy_sync_repair_rounds_total`
    /// counts. A document or definition repair (`Converge`, `Definitions`) sets `repairing`
    /// and not this: they have their own series. Set only by `kimmy-cluster`'s `sync_once`.
    pub count_repair: bool,
    /// Whether the peer's block on this contact said its catching-up marker is set
    /// (ADR-201): what the loop's repair plans read beside what membership holds of the
    /// peer, which cannot see a peer it lists under another id or does not list yet
    /// (ADR-237's addendum). Set only by `kimmy-cluster`'s `sync_once`.
    pub peer_catching_up: bool,
    /// The peer answered `BeyondHorizon` and this round did **not** take a
    /// snapshot from it: it was set aside so the tick's other contacts could serve
    /// this member first (ADR-224). Nothing else in the outcome is meaningful: the
    /// round did not pull, did not check for divergence and did not reach the
    /// peer for the catching-up marker. Set only by `kimmy-cluster`'s `sync_once`.
    pub horizon_deferred: bool,
    /// The same, of a round with a count repair under way (ADR-324): the pull was set aside, and the window of the
    /// repair behind it was not. What the outcome says is that window's, and the peer is still to be asked again after
    /// the tick's other contacts. Never beside [`Self::horizon_deferred`]. Set only by `kimmy-cluster`'s `sync_once`.
    pub pull_set_aside: bool,
    /// How long applying this batch waited for the single writer, over
    /// every time it took it (ADR-175): each run's transaction, and each schema
    /// change it recorded.
    /// Set by [`Engine::apply_peer_batch`]; zero on every other path.
    pub writer_wait: std::time::Duration,
}

/// One oplog pull, taken apart (ADR-175).
///
/// A replica's landing time is how long an entry waited before a pull
/// carried it, plus how long the pull took. The second part splits three
/// ways, and each is a different fix: the peer walking its oplog and the
/// wire (`serve`), this node queueing for its single writer behind whatever
/// else is writing (`wait`), and this node doing the work of applying the
/// batch (`apply`). The three are disjoint, so they add up to the pull.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PullTiming {
    /// From asking the peer for the window to holding it: the peer's walk
    /// of its oplog, the frame's encoding, and the wire, both ways, and the
    /// retry when the first answer said a full batch would not fit.
    pub serve: std::time::Duration,
    /// Waiting for the single writer while applying the batch:
    /// [`SyncOutcome::writer_wait`].
    pub wait: std::time::Duration,
    /// Applying the batch, less `wait`: every entry's work, and the commits with
    /// what the disk takes for them.
    pub apply: std::time::Duration,
    /// Entries the window carried, whatever became of each.
    pub entries: usize,
    /// How long the oldest entry this node lacked had waited when the batch
    /// arrived; `None` when the window carried nothing this node lacked —
    /// a re-served replay, a span it holds as state.
    pub oldest_lacked: Option<EntryWait>,
}

/// How long an entry had waited to be pulled, from its origin stamp to this
/// node's clock (ADR-175).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntryWait {
    /// Written this long before it arrived.
    Waited(std::time::Duration),
    /// Stamped later than this node's clock reads: the origin's clock, or
    /// one its stamps witnessed, runs ahead of this node's. Not a wait of
    /// zero, which would read as an entry that arrived at once; a reading
    /// that cannot be taken, and counted as one.
    Ahead,
}

impl EntryWait {
    /// How long an entry stamped `wall_ms` has waited at `now_ms`.
    pub fn at(wall_ms: u64, now_ms: u64) -> Self {
        match now_ms.checked_sub(wall_ms) {
            Some(ms) => Self::Waited(std::time::Duration::from_millis(ms)),
            None => Self::Ahead,
        }
    }
}

/// Whether a consumer of this member's changes (a webhook delivery) is handed an entry of `kind`: the one place that says so, and the
/// one a filter of a consumer's own must honour.
///
/// Every entry that is not a local observation is, since a consumer is told of what was written. The one local observation it is
/// handed too is [`OpKind::OutReplaced`], a write lost to a swap, which the member that reported it tells its own subscriptions: the
/// others record what this member found for itself, and are not events.
///
/// An `OutReplaced` entry names the **logical** identity of its collection (the id its database and name derive), and keeps it after
/// the swap has buried the physical it was minted under, so a filter by the collection a subscription watches must match that id (or
/// the database and name its body gives), not only the ids the register now maps the name to.
pub fn is_delivered_to_consumers(kind: OpKind) -> bool {
    !kind.is_local_observation() || kind == OpKind::OutReplaced
}

/// How far behind in time `mine` is against `theirs`, in milliseconds, as of
/// `now_ms`.
///
/// For every origin where the peer's coverage is ahead, the answer is how
/// long ago the newest entry this node has applied from that origin was
/// written: `now − held`. The maximum over origins is what an operator
/// alerts on. A node thirty seconds into draining a backlog reads thirty
/// seconds; caught up, it reads zero; holding everything but an entry written
/// two seconds ago, it reads two seconds, which is the truth.
///
/// Not the span between the two heads, `theirs − held`, which is what this
/// measured before ADR-122. That is the width of the window of history still
/// missing, and a bulk insert mints all its stamps within a few hundred
/// milliseconds: on a three-member cluster a replica that held 351 of a
/// peer's 1,000 documents for 78 seconds, and later trailed by 4,000 for
/// 492 seconds, read 0 throughout, and only rose once several writers had
/// spread their writes over many minutes. The gauge answered "how wide is
/// the window I lack", and nobody asks that.
///
/// The known limit, which the span had too: an origin quiet for hours that
/// then writes once leaves every peer reading the length of the silence for
/// one round, until the entry is pulled. The peer's head vector carries no
/// oldest-unapplied stamp that would say the gap holds one entry a second
/// old, so nothing here can tell that spike from a real backlog. The
/// stale-rejoiner verdict, which cannot afford the spike, does not use this
/// measure at all; see [`lag_beyond_horizon_ms`].
///
/// The measure crosses clocks: `held.wall_ms` is the origin's HLC wall time,
/// `now_ms` this node's. A peer whose clock runs ahead of this node's makes
/// an origin this node genuinely trails saturate to zero, and the gauge
/// under-reports by the skew; a peer whose clock runs behind adds it. The
/// span did not have this problem, comparing two stamps of one origin. The
/// error is bounded by the skew the HLC already tolerates between members,
/// and under-reporting by a few seconds is a smaller lie than reading zero
/// through a backlog that lasts minutes.
///
/// An origin this node has **never** seen contributes nothing: with only the
/// peer's *newest* timestamp to hand, the honest gap would need the oldest,
/// and `now − zero` is the age of the epoch, not of the backlog. A joining
/// node's lag becomes meaningful with its first applied batch — moments in —
/// rather than starting at a fifty-year lie.
pub fn lag_behind_ms(mine: &VersionVector, theirs: &VersionVector, now_ms: u64) -> u64 {
    theirs
        .iter()
        .filter_map(|(node, hlc)| {
            let held = mine.get(node);
            (held > Hlc::ZERO && hlc > held).then(|| now_ms.saturating_sub(held.wall_ms))
        })
        .max()
        .unwrap_or(0)
}

/// Whether `held` lacks, at any origin `mine` is ahead of it, an entry that
/// retention has removed here — the highest removed per origin being
/// `collected` ([`Engine::oplog_collected`]).
///
/// Only origins the peer trails count. An origin it has caught up on has no
/// gap to hold anything, and an origin whose newest entry sits below a
/// collected stamp of *another* origin is not behind anything.
pub fn lacks_collected(
    held: &VersionVector,
    mine: &VersionVector,
    collected: &VersionVector,
) -> bool {
    mine.iter().any(|(node, newest)| {
        let theirs = held.get(node);
        theirs < newest && theirs < collected.get(node)
    })
}

/// How far `theirs` trails `mine` at the origins where it also lacks an
/// entry retention has removed here; zero when it lacks nothing collected.
///
/// The span between the two heads, roles swapped, is what named a stale
/// rejoiner (ADR-085): a peer more than tombstone retention behind may hold
/// documents whose deletes it never saw and whose tombstones are gone. But
/// the span between two stamps is the age of the *gap*, not of anything in
/// it. An origin that wrote nothing for longer than retention and then wrote
/// once leaves every peer a gap as wide as its silence holding one entry a few
/// seconds old, which each peer pulls on its next round — and a peer that can
/// still be served every entry it lacks has nothing to resurrect. So the
/// verdict requires both: the span, and something in it that retention has
/// removed, which is what `collected` records per origin (ADR-097).
pub fn lag_beyond_horizon_ms(
    theirs: &VersionVector,
    mine: &VersionVector,
    collected: &VersionVector,
) -> u64 {
    mine.iter()
        .filter_map(|(node, newest)| {
            let held = theirs.get(node);
            let lacking = held > Hlc::ZERO && newest > held && held < collected.get(node);
            lacking.then(|| newest.wall_ms.saturating_sub(held.wall_ms))
        })
        .max()
        .unwrap_or(0)
}

impl SyncOutcome {
    /// The entry a batch stopped at, for whichever reason it stopped
    /// (ADR-148, ADR-189): it and everything after it in the batch were not
    /// taken.
    pub fn stopped_at(&self) -> Option<Stamp> {
        self.unknown
            .as_ref()
            .map(|unknown| unknown.stamp)
            .into_iter()
            .chain(self.purge_pending_at)
            .chain(self.clock_refused_at.as_ref().map(|stop| stop.stamp))
            .chain(self.parked_stop_at)
            .min()
    }

    /// Whether the batch ended at an entry it did not take, for any of the four reasons a batch
    /// stops: a collection this node lacks, a creation waiting for the drop purger, a clock past
    /// the bound, or, with no window, an event of the entry's origin held parked below it. The one
    /// question every site that decides "stop, or move on" asks, so that the next kind of stop
    /// cannot be missed at one of them. `total() == 0` does not answer it.
    pub fn stopped(&self) -> bool {
        self.unknown_collection > 0
            || self.purge_pending > 0
            || self.clock_refused > 0
            || self.parked_stop > 0
    }

    /// Every entry the batch decided on, whatever it decided. A schema
    /// change already held counts here, under `ddl_held`, as a document
    /// already held does under `superseded`: a window that carried only
    /// changes this node already had still merged something from the peer.
    pub fn total(&self) -> usize {
        self.applied
            + self.superseded
            + self.ddl
            + self.ddl_held
            + self.unknown_collection
            + self.ddl_refused
            + self.ddl_declined
            + self.deferred
    }
}

/// The collection a batch stopped at because this node does not hold it
/// (ADR-148): see [`SyncOutcome::unknown_collection`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnknownCollection {
    pub id: CollectionId,
    /// `db.name`, when the entry that stopped the batch was a schema change
    /// and so carried it.
    pub name: Option<String>,
    /// The entry the batch stopped at.
    pub stamp: Stamp,
    /// True when the stopping entry was a field-policy loss record (whose record test checks
    /// `COLLECTIONS` or `COLLECTION_BASE_OPTIONS`, not a bare lower tombstone).
    pub is_loss_record: bool,
}

/// What a peer said when it introduced a window: the vector it advertised
/// before serving it, and where the window ended (ADR-127). The receiver's
/// witnessed vector is raised by what this proves and by nothing else.
#[derive(Clone, Copy, Debug)]
struct Introduced<'a> {
    theirs: &'a VersionVector,
    /// The `held` this pull's own `AskEntries` sent, not a fresh read: what
    /// `SyncOutcome::coverage_raised` compares the batch's own coverage
    /// against (ADR-157's ceiling). `None` on a path with no pull behind
    /// it to hold one — a push, or a caller that does not read
    /// `coverage_raised` — which skips the comparison rather than reading
    /// this node's own current vector as a stand-in.
    mine: Option<&'a VersionVector>,
    scanned_to: Hlc,
    exhausted: bool,
    /// Where the sender's budget ended the window (ADR-194), counted only
    /// when this node asked for a partial window.
    passed_through: Option<Stamp>,
    asked_partial: bool,
    /// How the window arrived.
    arrival: Arrival<'a>,
}

/// Whether `entry` stands above the vector that introduced its window, and is left for the next one (ADR-148).
fn is_deferred(introduced: Option<Introduced<'_>>, entry: &OplogEntry) -> bool {
    introduced.is_some_and(|window| entry.stamp.hlc > window.theirs.get(entry.stamp.origin()))
}

/// Where a window a peer served ended, as the peer said (ADR-127, ADR-194).
#[derive(Clone, Copy, Debug)]
pub struct PeerWindow {
    /// The last stamp the peer's scan examined.
    pub scanned_to: Hlc,
    /// Whether the scan reached the end of the peer's oplog.
    pub exhausted: bool,
    /// The full stamp of the last row the peer examined, when its budget
    /// ended the window.
    pub passed_through: Option<Stamp>,
    /// Whether this node's request asked for a partial window: a
    /// `passed_through` it did not ask for is ignored.
    pub asked_partial: bool,
}

/// Where a served window ends, for [`coverage_up_to`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowEnd {
    /// The peer's whole tail: everything it advertised.
    Exhausted,
    /// Every entry up to and including this one was delivered or withheld
    /// by design; nothing after it was examined.
    Through(Stamp),
    /// Every entry before this one was delivered or withheld by design;
    /// this one and everything after it were not taken.
    Before(Stamp),
}

/// What a batch from a peer proved this node has seen, beyond the entries
/// themselves.
///
/// The peer serves contiguously in stamp order from the point asked for, so a
/// batch is a *window*: every entry the peer holds inside it was either
/// delivered or deliberately withheld (`UniqueViolation`, ADR-029). Either
/// way this node has now processed that window for **every origin the peer
/// advertised** — not only the origins that happened to appear in it.
///
/// The window's end is the peer's own answer, not a deduction from the batch:
/// `scanned_to` is the last stamp the peer's scan examined, and `exhausted`
/// says whether it stopped there because the oplog ended (ADR-127).
///
/// - An [`WindowEnd::Exhausted`] window is the peer's whole tail, so it runs
///   to the end of everything the peer advertised: the answer is `theirs`
///   itself.
/// - A window that stopped at the batch limit ends at the stamp it reached.
///   Each advertised origin is raised to the *lower* of that stamp and the
///   peer's own coverage of it: never past what the peer holds, and never
///   past what it read.
///
/// Why the second case exists at all: an advertised stamp this node can
/// never receive — a violation, a stamp whose entry sits behind the window —
/// otherwise pins `VersionVector::behind` at that origin's floor, and once the
/// peer holds a full batch after that floor, every round re-serves the same
/// already-witnessed window forever. Observed as a cluster whose sync log read
/// `applied=0, superseded=1021` every five seconds for the life of the
/// cluster, and whose lag gauge read the cluster's age. See ADR-082.
///
/// Why the peer reports the end rather than the receiver counting entries: the
/// count was a *proxy* for "the tail was reached", and it stopped being a true
/// one the moment anything was dropped from a window after the limit was
/// spent. A `UniqueViolation` inside a window truncated at 1,024 made a
/// 1,019-entry batch, which read as the whole tail, so every entry past the
/// window was witnessed without ever being applied and nothing re-served it —
/// silent, permanent divergence with every health signal green. ADR-126 takes
/// the cap after the filter so the count is honest again; this rule no longer
/// depends on the count at all, so the next filter cannot reopen the hole.
///
/// **The end is a full [`Stamp`], not a bare [`Hlc`]** (ADR-148). A bare
/// stamp cannot tell an entry *at* the window's end belonging to another
/// origin apart from one just past it: the oplog sorts by `(hlc, node)`, so
/// an entry of origin `o` at exactly the last examined stamp was examined
/// only if `o` sorts at or before the node that stamp belongs to. Two members
/// writing in the same millisecond share stamps routinely — a bulk load mints
/// counters from zero on every member — and each such tie at a window's end
/// was one entry claimed and never served, self-healing only while that
/// origin kept writing. With the full stamp the bound is exact: an origin
/// that sorts after it is raised to the stamp's predecessor, which the next
/// request, inclusive at the position it names, re-serves from.
pub fn coverage_up_to(theirs: &VersionVector, end: WindowEnd) -> VersionVector {
    match end {
        WindowEnd::Exhausted => theirs.clone(),
        WindowEnd::Through(last) => {
            let mut covered = VersionVector::new();
            for (origin, their_max) in theirs.iter() {
                let reached =
                    if origin <= last.origin() { last.hlc } else { last.hlc.predecessor() };
                covered.insert(origin, their_max.min(reached));
            }
            covered
        }
        WindowEnd::Before(stop) => {
            let mut covered = VersionVector::new();
            for (origin, their_max) in theirs.iter() {
                let reached =
                    if origin < stop.origin() { stop.hlc } else { stop.hlc.predecessor() };
                covered.insert(origin, their_max.min(reached));
            }
            covered
        }
    }
}

/// A span of one origin's history a requester holds as state at or below its
/// own position, which it asks a peer to serve anyway (ADR-172): every entry of
/// `origin` from `from` through `through`, both inclusive.
///
/// Carried in `AskEntries::marked`. The bounds are the lowest and highest held
/// mark on that origin, so what a span costs the peer is that origin's entries
/// between them and nothing else.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MarkedRange {
    pub origin: Origin,
    pub from: Hlc,
    pub through: Hlc,
}

impl MarkedRange {
    /// Whether `stamp` lies inside this span.
    pub fn contains(&self, stamp: &Stamp) -> bool {
        stamp.origin() == self.origin && self.from <= stamp.hlc && stamp.hlc <= self.through
    }
}

/// What is left of a window's budget once the key walk that gave up has spent
/// `spent` of its time. The rows are the linear walk's own count, and the floor
/// is unchanged, so the window still ends past where it began.
pub(crate) fn after_attempt(
    budget: Option<(ExamineBudget, Hlc)>,
    spent: std::time::Duration,
) -> Option<(ExamineBudget, Hlc)> {
    budget.map(|(b, floor)| (ExamineBudget { time: b.time.saturating_sub(spent), ..b }, floor))
}

impl Engine {
    /// Merge a batch a peer served in answer to `AskEntries`, and record what
    /// the batch proved about coverage.
    ///
    /// The single path the replication transport uses for a served batch:
    /// [`Self::apply_batch`] for the entries, with the witnessed vector raised
    /// by [`coverage_up_to`] in the same transaction as the batch's last
    /// run of documents — so a round with no schema changes in it is one
    /// commit and one fsync, not one per entry plus two (ADR-119).
    /// `scanned_to` and `exhausted` are the peer's report of where its window
    /// ended, which is what decides whether its tail was reached (ADR-127).
    ///
    /// **A window that is not a tail is clamped to what it actually carried,
    /// and one that carried nothing claims nothing.** The window's end moved
    /// from something this node computes to something the peer asserts, and an
    /// assertion crossing the wire is checked here or nowhere: a sender that
    /// trimmed a batch in place but reported the end it had scanned to would
    /// witness away every entry it dropped, which is finding 14 from one wrong
    /// field. `Message::BatchTooLarge` tells a sender not to do that, and this
    /// is the same rule as an invariant rather than as prose.
    ///
    /// A correct sender is unaffected, so the clamp is a no-op today and a
    /// floor afterwards. That includes the empty case, which is why it is
    /// clamped rather than exempted: `read_oplog_from_where` stops only after
    /// keeping an entry, so `!exhausted` implies `entries.len() == limit`, and
    /// a correct sender **cannot** emit an empty window that is not a tail. An
    /// empty one that claims a stamp anyway is therefore always a broken or
    /// hostile peer, and letting it through would absorb the peer's whole
    /// vector in exchange for nothing — a worse form of the same defect than
    /// a trimmed batch.
    ///
    /// An *exhausted* window is exempt, and cannot be checked: absorbing the
    /// peer's advertised vector on exhaustion is ADR-082 itself, and this node
    /// holds nothing to test the claim against. A peer that reports
    /// `exhausted` falsely is trusted, necessarily.
    ///
    /// **A window is trusted only up to the vector that introduced it**
    /// (ADR-148). The peer reads its vector, then its window, and keeps
    /// replicating in between; an entry in the window above what the peer
    /// advertised for its origin was appended after the vector was read,
    /// and the window — which starts at this node's position on whichever
    /// origin it trails *most*, one threshold for every origin — need not
    /// begin where this node's history of *that* origin ends. Observing it
    /// would raise the witnessed vector over whatever of that origin lies
    /// between this node's position and the threshold, which the window
    /// never carried: a contiguous run of one origin's stamps, lost with
    /// every signal green. Such entries are left for the next window, which
    /// the peer will advertise and this node will ask from its own position
    /// for. See [`Self::apply_batch_absorbing`] for the second thing a
    /// batch may leave: an entry for a collection this node does not hold.
    pub fn apply_peer_batch(
        &self,
        theirs: &VersionVector,
        entries: &[OplogEntry],
        scanned_to: Hlc,
        exhausted: bool,
    ) -> Result<SyncOutcome> {
        let mut outcome = SyncOutcome::default();
        self.apply_peer_batch_into(theirs, entries, scanned_to, exhausted, &mut outcome)?;
        Ok(outcome)
    }

    /// [`Self::apply_peer_batch`], filling `outcome` as it goes, so a caller
    /// still holds what the batch decided before an error ended it. **The window
    /// is taken as a push** ([`Arrival::Push`]); a pull's is applied by
    /// [`Self::apply_peer_window_arrived_into`], which is told how it asked.
    ///
    /// After an error, `outcome`'s counts of refused, declined, deferred and
    /// unknown entries hold exactly the decisions a commit made final, and a
    /// caller records them as it would on success (ADR-177). A decision no
    /// commit covered is left out: the entry is served again, and decided and
    /// counted then.
    pub fn apply_peer_batch_into(
        &self,
        theirs: &VersionVector,
        entries: &[OplogEntry],
        scanned_to: Hlc,
        exhausted: bool,
        outcome: &mut SyncOutcome,
    ) -> Result<()> {
        let window =
            PeerWindow { scanned_to, exhausted, passed_through: None, asked_partial: false };
        // Not the live pull path: a push (transport.rs, confirm.rs) and a
        // repair replay both land here with no pull's own `held` behind
        // them, and neither reads `outcome.coverage_raised`, so there is
        // nothing to compare it against and no reason to pay a read for one.
        self.apply_peer_window_arrived_into(theirs, None, entries, window, Arrival::Push, outcome)
    }

    /// [`Self::apply_peer_window_arrived_into`] as a pull that sent `mine`, with
    /// nobody vouching for the member that served it: it releases no parked write
    /// of this member's own that `mine` covers.
    ///
    /// **Built for tests only.** Its `mine: None` reads as a window whose request
    /// sent nothing held, which releases such a write with nothing asked: the
    /// default [`Arrival`] exists to rule out. A node says how each window
    /// arrived, so no code that ships can call this.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn apply_peer_window_into(
        &self,
        theirs: &VersionVector,
        mine: Option<&VersionVector>,
        entries: &[OplogEntry],
        window: PeerWindow,
        outcome: &mut SyncOutcome,
    ) -> Result<()> {
        let arrival = Arrival::Pull { held: mine, vouched: &|_| false };
        self.apply_peer_window_arrived_into(theirs, mine, entries, window, arrival, outcome)
    }

    /// [`Self::apply_peer_batch_into`], for a window whose end the peer
    /// stated in full (ADR-194): a partial window this node asked for, which
    /// the sender's budget ended at `passed_through`, is covered through that
    /// stamp, however few entries it carried.
    ///
    /// `mine` is the `held` this pull's own `AskEntries` sent, not re-read
    /// here: see [`SyncOutcome::coverage_raised`]. `None` for a caller with
    /// no pull behind this window, or that does not read
    /// `coverage_raised`.
    ///
    /// `arrival` says how the window arrived ([`Arrival`]): what a release of a
    /// parked write of this member's own stands on (ADR-148, amended). What a
    /// pull's request sent as held is not always `mine`: a repair replay sends
    /// none.
    pub fn apply_peer_window_arrived_into(
        &self,
        theirs: &VersionVector,
        mine: Option<&VersionVector>,
        entries: &[OplogEntry],
        window: PeerWindow,
        arrival: Arrival<'_>,
        outcome: &mut SyncOutcome,
    ) -> Result<()> {
        let PeerWindow { scanned_to, exhausted, passed_through, asked_partial } = window;
        let introduced = Introduced {
            theirs,
            mine,
            scanned_to,
            exhausted,
            passed_through,
            asked_partial,
            arrival,
        };
        self.test_apply_delay();
        let (applied, waited) = crate::engine::metered_writer_wait(|| {
            self.apply_batch_absorbing_into(entries, Some(introduced), outcome)
        });
        outcome.writer_wait = waited;
        applied
    }

    /// The window at or after `from` a peer that asked to catch up may be
    /// served, with the stamp its scan reached and whether the oplog ran out.
    ///
    /// Stamp order, not arrival order: a peer's question is "what do you hold
    /// after this logical time", which is about origin stamps. Change streams
    /// ask a different question and use the arrival index instead.
    ///
    /// **Unique-violation entries are excluded.** They record what *this* node
    /// observed when it merged, and every node observes the same collision
    /// independently — shipping them would report one violation once per node.
    /// See [ADR-029](../../../docs/decisions.md).
    ///
    /// `limit` counts the entries that survive that exclusion, not the entries
    /// read: a window truncated at the cap holds `limit` shippable entries, so
    /// a shorter one really is the end of the oplog. Spending the cap first and
    /// filtering afterwards is what let a withheld violation disguise a
    /// truncated window as a tail (ADR-126). The other end short of the tail is
    /// the one by bytes ([`SERVED_WINDOW_BYTES`]), and either says so itself:
    /// the window is not `exhausted`.
    pub fn entries_for_peer(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
    ) -> Result<OplogWindow> {
        self.entries_for_peer_holding(from, limit, None, scope)
    }

    /// The window at or after `from` that a **consumer** of this member's changes
    /// is handed from, in stamp order: webhook delivery, which keeps its
    /// position by stamp. [`Self::entries_for_peer`] without the entries this
    /// member's log keeps and never applied (`tables::OPLOG_UNAPPLIED`). A peer
    /// is served those, to judge for itself; a consumer is told of what happened
    /// here, and nothing happened.
    ///
    /// **A write lost to a swap is kept** ([`OpKind::OutReplaced`], this member's own observation that a record entered its state):
    /// it is the one local observation a consumer is told of, and no peer is served it.
    ///
    /// Which entries a consumer is handed is [`is_delivered_to_consumers`], and only that.
    ///
    /// One passed over moves the window's end and does not count towards
    /// `limit`, as any entry the walk skips.
    pub fn entries_for_delivery(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
    ) -> Result<OplogWindow> {
        self.entries_for_delivery_passing(from, limit, scope, |_| false, |_| false, |_| true)
    }

    /// [`Self::entries_for_delivery`], for a caller that knows some entries cannot be owed: a row `passed` by its stamp is
    /// passed over unread, and a row `dropped` once read is not handed over. Neither counts towards `limit` and both still move
    /// `scanned_to`, as any entry the walk skips; so a window that holds `limit` entries has gone through everything between
    /// them that was passed or dropped. An entry that is not `shown` is handed over without its document, which is then not
    /// held (ADR-323). All three are pure: they are asked once per row, whatever the walk did before.
    pub fn entries_for_delivery_passing(
        &self,
        from: Hlc,
        room: impl Into<crate::WindowRoom>,
        scope: WalkScope,
        passed: impl Fn(&Stamp) -> bool,
        dropped: impl Fn(&OplogEntry) -> bool,
        shown: impl Fn(&OplogEntry) -> bool,
    ) -> Result<OplogWindow> {
        let walk = (from, room.into(), scope);
        self.entries_for_delivery_in(walk, None, passed, dropped, shown)
    }

    /// [`Self::entries_for_delivery_passing`], capped by an [`ExamineBudget`] so callers
    /// such as `/metrics` scrapes never perform an unbounded oplog scan. The
    /// entries come without their documents: such a caller counts them.
    pub fn entries_for_delivery_bounded(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
        budget: crate::ExamineBudget,
        passed: impl Fn(&Stamp) -> bool,
        dropped: impl Fn(&OplogEntry) -> bool,
    ) -> Result<OplogWindow> {
        let walk = (from, limit.into(), scope);
        self.entries_for_delivery_in(walk, Some((budget, Hlc::ZERO)), passed, dropped, |_| false)
    }

    fn entries_for_delivery_in(
        &self,
        walk: (Hlc, crate::WindowRoom, WalkScope),
        budget: Option<(crate::ExamineBudget, Hlc)>,
        passed: impl Fn(&Stamp) -> bool,
        dropped: impl Fn(&OplogEntry) -> bool,
        shown: impl Fn(&OplogEntry) -> bool,
    ) -> Result<OplogWindow> {
        let txn = self.consumer_read()?;
        let unapplied = txn.open_table(crate::tables::OPLOG_UNAPPLIED)?;
        // The walk's skip answers yes or no; a lookup that fails is the walk's error.
        let failed = std::cell::RefCell::new(None);
        let skip = |stamp: &Stamp| {
            passed(stamp)
                || match unapplied.get(crate::codec::oplog_key(stamp).as_slice()) {
                    Ok(marked) => marked.is_some(),
                    Err(e) => {
                        failed.borrow_mut().get_or_insert(e);
                        false
                    }
                }
        };
        let keep = |entry: &mut OplogEntry| {
            let keep = is_delivered_to_consumers(entry.kind) && !dropped(entry);
            if keep && !shown(entry) {
                entry.body = None;
            }
            keep
        };
        let window = self.read_oplog_linear_decoding(
            &txn,
            walk,
            skip,
            keep,
            budget,
            // A consumer is shown the change and joins nothing, so it gets no merge state.
            crate::codec::decode_oplog_entry_body,
        )?;
        match failed.into_inner() {
            Some(e) => Err(e.into()),
            None => Ok(window),
        }
    }

    /// [`Self::entries_for_peer`] for a peer that said what it has processed:
    /// every entry at or below `held` for its own origin is passed over, unread
    /// and uncounted (ADR-171).
    ///
    /// **Why.** `from` is one threshold for every origin — the requester's own
    /// position on whichever origin it trails most (`VersionVector::behind`) —
    /// and the oplog sorts by stamp across origins, so a range read from it
    /// re-serves every entry of every *other* origin above that threshold. One
    /// write on a member quiet for an hour made each peer re-read the whole
    /// oplog above that member's previous write: measured on a three-member
    /// cluster at about 300 back-to-back pulls and 300,000 entries per peer,
    /// every one of them applied as superseded, for one document.
    ///
    /// **Why it is safe.** `held` is the requester's witnessed vector, the
    /// one `from` was derived from, so every skipped entry is one it has
    /// processed, or holds coverage of that a snapshot granted (ADR-082,
    /// ADR-167); its vector only rises while the window is in flight. What
    /// the window carries for each origin therefore begins exactly where the
    /// requester's history of that origin ends, which is the contiguity the
    /// coverage rule and ADR-143's invariant rest on, and a skipped entry
    /// still moves `scanned_to` the way a withheld violation does, so the
    /// window reports the end it really reached (ADR-127). `limit` counts only
    /// what is sent, so a window truncated at the cap still ends at its last
    /// entry (ADR-126).
    ///
    /// **What it gives up.** An entry the vector covers but that the requester
    /// does not hold in position is no longer re-served when another origin
    /// holds the threshold low: a held entry at or below the position, and DDL
    /// processed without applying. See ADR-171 for the residual that leaves.
    ///
    /// **Cost.** The range is still walked from `from`, by key, until the first
    /// entry the requester lacks, which can be most of the retained oplog: a
    /// caller on the async runtime runs it under `blocking` (ADR-153).
    ///
    /// `None` serves the whole range, as a requester that
    /// sent no vector — or a repair re-serving below its position (ADR-148) —
    /// asked for.
    pub fn entries_for_peer_holding(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        scope: WalkScope,
    ) -> Result<OplogWindow> {
        self.entries_for_peer_marked(from, limit, held, &[], scope)
    }

    /// [`Self::entries_for_peer_holding`], also serving the spans a requester
    /// holds as state at or below its own position (ADR-172).
    ///
    /// The skip passes over everything `held` covers, and a held entry at or
    /// below that position is covered without being in the requester's oplog
    /// in position: it would never be served again, and its mark (ADR-160)
    /// would outlive every arrival that could release it (ADR-169). A span
    /// names, per origin, the lowest and highest such mark, and the entries of
    /// that origin inside it are served rather than skipped. The scan starts at
    /// the lowest span when that is below `from`. Every entry of any origin
    /// below `from` is covered by `held`, so nothing outside a span is served
    /// by starting lower.
    ///
    /// The extra range is bounded by the spans, not by the requester's
    /// position: an origin's entries between its lowest and highest mark, and
    /// no others. Spans are ignored without `held`, since such a request is
    /// served the whole range anyway. What this node has collected inside a
    /// span is simply not there to serve; the horizon is judged on `held`
    /// alone, so a span never turns a pull into a snapshot.
    pub fn entries_for_peer_marked(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        marked: &[MarkedRange],
        scope: WalkScope,
    ) -> Result<OplogWindow> {
        let passed = std::cell::Cell::new(0);
        self.entries_for_peer_counting(from, limit, held, marked, scope, &passed, None, None)
    }

    /// [`Self::entries_for_peer_holding`], ended by `budget` (ADR-194): a
    /// schema change's confirmation push, which walks the same range a pull
    /// does and holds its request while it does.
    pub fn entries_for_peer_within(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        scope: WalkScope,
        budget: ExamineBudget,
    ) -> Result<OplogWindow> {
        let passed = std::cell::Cell::new(0);
        self.entries_for_peer_counting(
            from,
            limit,
            held,
            &[],
            scope,
            &passed,
            Some(budget),
            Some(ServeWalk::Push),
        )
    }

    /// [`Self::entries_for_peer_within`] again, for the same request: the walk a
    /// window that did not fit its frame is read once more with. Not counted,
    /// so one confirmation push is one push window (a pull's re-walk is counted,
    /// as `kimmy_sync_served_windows_total` says it is).
    pub fn entries_for_peer_refit(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        scope: WalkScope,
        budget: ExamineBudget,
    ) -> Result<OplogWindow> {
        let passed = std::cell::Cell::new(0);
        self.entries_for_peer_counting(from, limit, held, &[], scope, &passed, Some(budget), None)
    }

    /// [`Self::entries_for_peer_marked`], for a window this node is serving a
    /// peer over the wire, counted as such (ADR-176): the walk's time and the
    /// reads it made, the entries served, and the entries it examined without
    /// serving — a walk costs what it scans, not what it sends. The one caller
    /// is the replication listener; a local read of the same range, such as
    /// webhook delivery's, is not a window served and is not counted.
    ///
    /// `budget` ends the walk early (ADR-194): the partial window a requester
    /// that asked for one gets, and the hard cap on one that did not.
    pub fn serve_entries_to_peer(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        marked: &[MarkedRange],
        budget: Option<ExamineBudget>,
    ) -> Result<OplogWindow> {
        let passed = std::cell::Cell::new(0u64);
        let walk = crate::hold_meter::Scope::walk();
        let walked_from = std::time::Instant::now();
        // Serving a peer is no client's request: it ends at the signal.
        let window = self.entries_for_peer_counting(
            from,
            limit,
            held,
            marked,
            WalkScope::Background,
            &passed,
            budget,
            Some(ServeWalk::Serve),
        );
        let walked = walked_from.elapsed();
        let (read, _) = walk.finish();
        if let Ok(window) = &window {
            self.serve_counters().record(window.entries.len(), passed.get(), walked, &read);
        }
        window
    }

    /// The walk behind both, adding every entry it examines and does not
    /// return to `passed`.
    ///
    /// **The floor is measured from where the scan starts**, the lowest span
    /// when that is below `from` (ADR-194): a budgeted walk ends only past
    /// `start`'s successor, so whatever the budget, the next request's scan
    /// starts further on.
    ///
    /// **Which walk reads it (ADR-197).** A request that names what the
    /// requester holds skips most of what it walks, and the skip needs only a
    /// key, so it is read from the keys of `OPLOG_ARRIVAL_SEQ`, which hold the
    /// same stamps in the same order in pages about twenty times denser, with a
    /// body read from `OPLOG` only for a row that is served or withheld. A
    /// request that names nothing skips nothing, and a body point read per row
    /// would only cost more, so it walks `OPLOG` as it always did. If the two
    /// tables disagree the key walk gives up (see
    /// [`Engine::read_oplog_by_arrival_keys_in`]) and the linear walk answers,
    /// **in the same read transaction**, with `passed` put back as it was so
    /// the abandoned attempt is not counted twice. `served` names the kind of
    /// request for the path counter, and is `None` for a local read.
    #[allow(clippy::too_many_arguments)]
    fn entries_for_peer_counting(
        &self,
        from: Hlc,
        limit: usize,
        held: Option<&VersionVector>,
        marked: &[MarkedRange],
        scope: WalkScope,
        passed: &std::cell::Cell<u64>,
        budget: Option<ExamineBudget>,
        served: Option<ServeWalk>,
    ) -> Result<OplogWindow> {
        let marked = if held.is_some() { marked } else { &[] };
        let start = marked.iter().map(|span| span.from).fold(from, Hlc::min);
        let skip = |stamp: &Stamp| {
            let skip = held.is_some_and(|held| stamp.hlc <= held.get(stamp.origin()))
                && !marked.iter().any(|span| span.contains(stamp));
            passed.set(passed.get() + u64::from(skip));
            skip
        };
        let keep = |entry: &OplogEntry| {
            let keep = !entry.kind.is_local_observation();
            passed.set(passed.get() + u64::from(!keep));
            keep
        };
        let budget = budget.map(|budget| (budget, start.successor()));
        let room = crate::WindowRoom { entries: limit, bytes: SERVED_WINDOW_BYTES };
        let record = |path: WalkPath| {
            if let Some(walk) = served {
                self.serve_counters().record_path(walk, path);
            }
        };

        let txn = self.consumer_read()?;
        let mut path = WalkPath::Linear;
        let mut budget = budget;
        if held.is_some() && !crate::watch::serve_walk_forced_linear() {
            let attempted = std::time::Instant::now();
            let before = passed.get();
            let tried: Result<std::result::Result<OplogWindow, crate::watch::KeyWalkFallback>> =
                match self
                    .read_oplog_by_arrival_keys_in(&txn, start, room, scope, skip, keep, budget)
                {
                    // The stop ends the serve, as it ends the linear walk.
                    Err(e @ crate::error::StorageError::Stopping(_)) => return Err(e),
                    // Anything else went wrong reading the derived index (or a body
                    // the linear walk will meet as well): the oplog answers, and
                    // says the same thing if it fails the same way.
                    Err(_) => Ok(Err(crate::watch::KeyWalkFallback::Index)),
                    Ok(tried) => Ok(tried),
                };
            match tried? {
                Ok(window) => {
                    record(WalkPath::Keys);
                    return Ok(window);
                }
                Err(why) => {
                    passed.set(before);
                    path = match why {
                        crate::watch::KeyWalkFallback::Length => WalkPath::FallbackLength,
                        crate::watch::KeyWalkFallback::MissingBody => WalkPath::FallbackMissingBody,
                        crate::watch::KeyWalkFallback::Index => WalkPath::FallbackError,
                    };
                    // The attempt spent part of the window's time; the linear walk
                    // has what is left, so a window served on the damaged path
                    // stays inside the budget the caller set.
                    budget = after_attempt(budget, attempted.elapsed());
                }
            }
        }
        let window = self.read_oplog_linear_in(&txn, start, room, scope, skip, keep, budget)?;
        record(path);
        // Said only once the linear walk has served the window: when it failed
        // as well (a body that cannot be decoded), no window was served and
        // the error is the report, so the line's ten-minute slot is kept for a
        // fallback that did serve.
        if path != WalkPath::Keys
            && path != WalkPath::Linear
            && served.is_some()
            && self.serve_counters().fallback_is_due_a_line()
        {
            let why = match path {
                WalkPath::FallbackLength => {
                    "the oplog and its arrival index hold a different number of rows"
                }
                WalkPath::FallbackMissingBody => {
                    "a key of the arrival index has no body in the oplog"
                }
                _ => "the arrival index or a body could not be read",
            };
            tracing::warn!(
                reason = path.label(),
                "{why}, so a served window was read by the linear walk instead of the key walk; \
                 this is a bug or damage, and is counted in kimmy_sync_serve_walk_path_total"
            );
        }
        Ok(window)
    }

    /// The events of this member's own current origin that it holds parked, in stamp
    /// order: writes it made, lost and has been shown again, not yet in effect.
    pub fn own_parked_events(&self) -> Result<Vec<Stamp>> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(crate::engine::FailPoint::ParkedStampsRead)?;
        let txn = self.db().begin_read()?;
        crate::register::parked_stamps_of(&txn, self.origin())
    }

    /// Whether the entry stamped `stamp` stands behind an event this member holds
    /// parked: one of its origin, stamped below it. The parked stop's own question
    /// (ADR-148), asked by the replay of a member's own origin after a pull, to
    /// learn whether the pull released what the replay stopped behind.
    pub fn stands_behind_a_parked_event(&self, stamp: &Stamp) -> Result<bool> {
        let txn = self.db().begin_read()?;
        crate::register::parked_below(&txn, stamp)
    }

    /// The spans of each origin's history this node holds as state at or below
    /// `witnessed` (ADR-172): per origin, its lowest and highest held mark
    /// that the vector covers. What a pull names in `AskEntries::marked` so
    /// the peer serves those entries and ADR-169 can release them.
    ///
    /// A mark above `witnessed` is left out: the skip does not pass over it,
    /// so an ordinary window serves it. A key this build cannot read is left
    /// out too, as the grant's release keeps one (ADR-160).
    pub fn held_ranges_covered_by(&self, witnessed: &VersionVector) -> Result<Vec<MarkedRange>> {
        Ok(self.held_marks_covered_by(witnessed)?.into_iter().map(|(span, _)| span).collect())
    }

    /// [`Self::held_ranges_covered_by`], with the stamps of the marks each span
    /// covers, ascending: what a pull's resume points are checked against,
    /// since a mark added below where a span last resumed is one no window has
    /// walked.
    ///
    /// **Cost.** A read of `OPLOG_HELD` on every pull that is not a repair,
    /// capped at the highest stamp the vector names. That stamp is about now,
    /// so in practice the cap excludes nothing and the whole table is read. The table is not
    /// empty on every member: a member that completed a whole-database
    /// snapshot against a busy sender holds the marks above the grant, and one
    /// mid-snapshot holds each page it has applied (see the table's note).
    /// Marks above `witnessed` for their origin are read and left out.
    pub fn held_marks_covered_by(
        &self,
        witnessed: &VersionVector,
    ) -> Result<Vec<(MarkedRange, Vec<Hlc>)>> {
        let Some(highest) = witnessed.iter().map(|(_, hlc)| hlc).max() else {
            return Ok(Vec::new());
        };
        // the largest key at `highest`: the largest node and the largest epoch, or the bound
        // would sit below the last key at that HLC
        let upper = crate::codec::oplog_key(&Stamp::new(
            highest,
            NodeId::from_bytes([0xFF; 16]),
            Epoch::MAX,
        ));
        let txn = self.db().begin_read()?;
        // Read for a pull this node makes, which no client asked for: it ends
        // at the signal.
        let held =
            open_walk_table(&txn, crate::tables::OPLOG_HELD, self.walk(WalkScope::Background))?;
        let mut marks: HashMap<Origin, Vec<Hlc>> = HashMap::new();
        for row in held.range(..=upper.as_slice())? {
            let (key, _) = row?;
            // not a row: a mark's key, which a newer build may write (ADR-160).
            let Ok(stamp) = crate::codec::decode_oplog_key(key.value()) else {
                continue;
            };
            if stamp.hlc > witnessed.get(stamp.origin()) {
                continue;
            }
            marks.entry(stamp.origin()).or_default().push(stamp.hlc);
        }
        let mut out: Vec<(MarkedRange, Vec<Hlc>)> = marks
            .into_iter()
            .filter_map(|(origin, mut stamps)| {
                stamps.sort_unstable();
                let span = MarkedRange { origin, from: *stamps.first()?, through: *stamps.last()? };
                Some((span, stamps))
            })
            .collect();
        out.sort_by_key(|(span, _)| (span.from, span.origin));
        Ok(out)
    }

    /// The stamps of the entries of `collection` this member's log holds under a held mark (`OPLOG_HELD`), stamped at or
    /// below `t` by `Hlc`, that a consumer is handed ([`Self::entries_for_delivery`]'s rule) and `takes` accepts, in stamp
    /// order.
    ///
    /// **What it is for**: by invariant I (`OPLOG_VERSIONS`) every entry above the version vector has a mark, so this is
    /// the part of the log at or below `t` that a delivery planned under a cap cannot see. A drop's `invalidate` waits
    /// for what it answers. The dispatcher reads it after the removal's time and BEFORE its cap: an entry not marked here
    /// is already at or below the version vector, so at or below a cap read later.
    /// Of flushed commits, as both of those are: `Self::webhook_collection_view` says why.
    ///
    /// `takes` is asked inside the read transaction, so it must be pure: a test of the entry alone, which calls no engine
    /// function and takes no lock.
    ///
    /// A key this build cannot read is passed over, as [`Self::held_marks_covered_by`] passes over one, and so is a mark
    /// whose entry the log does not hold.
    ///
    /// **Cost.** One seek, then for each mark at or below `t` its key and at most two point reads. The walk ends at the
    /// first mark above `t`, and retention takes a mark with its entry, so a removal older than the oplog's retention
    /// costs the one seek. A page can leave tens of thousands of marks, so it answers stamps: one entry's body is held at
    /// a time, and none is kept.
    pub fn held_stamps_through(
        &self,
        collections: &[CollectionId],
        t: Hlc,
        takes: impl Fn(&OplogEntry) -> bool,
    ) -> Result<Vec<Stamp>> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(crate::engine::FailPoint::HeldStampsRead)?;
        let txn = self.consumer_read()?;
        // Read for a webhook delivery, which no client waits on: it ends at the signal.
        let walk = self.walk(WalkScope::Background);
        let held = open_walk_table(&txn, crate::tables::OPLOG_HELD, walk)?;
        let oplog = open_walk_table(&txn, crate::tables::OPLOG, walk)?;
        let unapplied = open_walk_table(&txn, crate::tables::OPLOG_UNAPPLIED, walk)?;
        let mut out = Vec::new();
        for row in held.iter()? {
            let (key, _) = row?;
            // not a row: a mark's key, which a newer build may write (ADR-160).
            let Ok(stamp) = crate::codec::decode_oplog_key(key.value()) else {
                continue;
            };
            if stamp.hlc > t {
                break;
            }
            let Some(value) = oplog.get(key.value())? else {
                continue;
            };
            let entry = crate::codec::decode_oplog_entry_body(key.value(), value.value())?;
            if collections.contains(&entry.collection)
                && is_delivered_to_consumers(entry.kind)
                && takes(&entry)
                && unapplied.get(key.value())?.is_none()
            {
                out.push(stamp);
            }
        }
        Ok(out)
    }

    /// Merge a batch of entries received from a peer.
    ///
    /// Each document entry goes through `apply_remote_in_txn`, so
    /// last-writer-wins decides per document and re-delivery is harmless.
    /// Ordering within the batch does not matter to the *result* — that is the
    /// point of LWW, and it is what lets a peer send a range without
    /// coordinating — but the entries are applied in the order given, which is
    /// stamp order, so every per-entry check sees what the entries before it
    /// did.
    ///
    /// One transaction per **run** of consecutive document entries, and one
    /// commit per run; a batch with no schema change in it is exactly one
    /// commit. See [`Self::apply_batch_absorbing`] for the shape.
    pub fn apply_batch(&self, entries: &[OplogEntry]) -> Result<SyncOutcome> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(crate::engine::FailPoint::BatchApply)?;
        self.apply_batch_absorbing(entries, None)
    }

    /// [`Self::apply_batch`], also raising the witnessed vector by `extra`
    /// inside the batch's final transaction.
    ///
    /// The shape, and why (ADR-119). Before this, every entry in a batch was
    /// its own transaction: a client bulk insert of 1,000 documents was one
    /// commit on the node that accepted it and about 1,000 commits — each an
    /// fsync under `durable` — on every node that replicated it, plus one for
    /// the witnessed vector and one more for the coverage vector. Measured on
    /// a three-member cluster: `kimmy_commits` and `kimmy_fsyncs` rose one per
    /// replicated document, a 1,024-entry batch took about 145 s to apply, and
    /// replication ran at 8–13 documents a second.
    ///
    /// Now consecutive document entries share one write transaction, a *run*.
    /// A DDL entry ends the run — commit, apply the schema change through
    /// [`Self::apply_ddl`], which commits transactions of its own because the
    /// collection, index and vector `_inner` functions do, then start the next
    /// run — so a batch is one commit per run rather than per entry. The
    /// witnessed vector for the whole batch, and `extra` with it, is raised
    /// in the last run's transaction, so nothing is committed separately for
    /// bookkeeping. A run that fails to commit fails the round, as a failed
    /// entry did before; the next round re-delivers it, and re-delivery is
    /// idempotent.
    ///
    /// The per-entry checks are unchanged and still run per entry, in stamp
    /// order: a node's own `UniqueViolation` is refused, a drop tombstone or an
    /// incarnation floor supersedes what predates it, an unknown collection is
    /// counted. They read collection metadata through read transactions,
    /// which see the state *before* the open run.
    ///
    /// ADR-119 called that safe "because a run holds no schema change (a DDL
    /// entry ends it)". **That is false against a concurrent schema change on
    /// another thread**, which no property of the batch excludes: the answer
    /// is stale by the time the run holds the writer. So the first document
    /// of a run is judged again under the writer — see `apply_one` — and the
    /// read-transaction answer is relied on only where it cannot go stale.
    /// The one piece of metadata a document write does touch, the multikey
    /// flag, is read through the write transaction, once for a run's open set
    /// of tables, which keeps it up to date itself (ADR-302).
    ///
    /// What waits for the commit: publishing to change streams, and recording
    /// a unique violation, which mints a local entry in a transaction of its
    /// own. Both are done once per run, after it commits, in entry order.
    ///
    /// The per-entry checks resolve their collection through a memo that
    /// lives for the batch: `collection_by_id` opens a read transaction of its
    /// own, and a run holds the writer while it does, so without the memo a
    /// 1,024-entry batch paid a read transaction and a parsed definition per
    /// entry under the writer for
    /// answers that cannot change until the next schema change. The memo is
    /// cleared at every DDL entry, which is the only thing in a batch that can
    /// change them.
    ///
    /// **What a batch leaves rather than takes (ADR-148).** Two kinds of
    /// entry are not processed and not witnessed, so the position stays
    /// below them and the next window re-serves them. An entry above the
    /// vector the peer introduced the window with is left where it is and
    /// the batch goes on: see [`Self::apply_peer_batch`]. An entry for a
    /// collection this node has **no record of at all** — not here, and no
    /// tombstone for it either — **stops the batch**: it and everything
    /// after it are left, and the witnessed vector is raised only to just
    /// before it. A tombstone, whichever way its stamp falls against the
    /// entry, makes the entry history instead: it is superseded, witnessed
    /// and carried past, because a collection this node destroyed is not
    /// one that may still arrive (ADR-123).
    /// The old rule counted such an entry and moved on, which witnessed it
    /// away for good; but a collection this node lacks is not a fact about
    /// the data the way a lost concurrent write or a refused definition is
    /// (ADR-123). Its creation sorts before every document written into it,
    /// so a document arriving without it is a creation this node witnessed
    /// without applying — a hole — and the document can succeed once the
    /// collection is here. Stopping keeps the oplog this node serves onward
    /// contiguous per origin, which is what lets a peer trust an exhausted
    /// window's vector at all; witnessing past the stop would hand every
    /// peer the same hole. What brings the collection is the loop's
    /// business: the outcome names it, and the loop asks the peer for a
    /// snapshot.
    fn apply_batch_absorbing(
        &self,
        entries: &[OplogEntry],
        introduced: Option<Introduced<'_>>,
    ) -> Result<SyncOutcome> {
        let mut outcome = SyncOutcome::default();
        self.apply_batch_absorbing_into(entries, introduced, &mut outcome)?;
        Ok(outcome)
    }

    /// Apply `entries`, counting each decision in `outcome` only once a commit
    /// has made it final (ADR-177), on success and on error alike.
    ///
    /// - **A declined drop** is final when its tombstone commits, inside
    ///   [`Self::apply_ddl`]: counted as it returns.
    /// - **A refusal** writes nothing, so it is final once the witnessed vector
    ///   on disk covers it: at the batch's last commit, or earlier, at any
    ///   commit that raised its origin past it (an applied definition appends
    ///   its own entry, and a run commits the documents it wrote). The re-serve
    ///   starts above what is witnessed, so a refusal covered and not counted
    ///   would never be counted, and one counted and not covered would be
    ///   counted again.
    /// - **A deferred entry, and the entry the batch stopped at** are final
    ///   with the batch's last commit, which records the window as ending
    ///   before them.
    fn apply_batch_absorbing_into(
        &self,
        entries: &[OplogEntry],
        introduced: Option<Introduced<'_>>,
        outcome: &mut SyncOutcome,
    ) -> Result<()> {
        let (unknown, deferred, purging) =
            (outcome.unknown_collection, outcome.deferred, outcome.purge_pending);
        let (clock, clock_at) = (outcome.clock_refused, outcome.clock_refused_at.clone());
        let parked = (outcome.parked_stop, outcome.parked_stop_at);
        // A schema change is applied over more than one commit, its effect before its witness: no state check hashes while a batch
        // that holds one runs. A batch of document writes alone changes nothing the check hashes, and takes no guard.
        let _fence = entries
            .iter()
            .any(|entry| entry.kind.is_ddl())
            .then(|| self.register_apply_fence().enter());
        let mut run = Run::default();
        let applied = self.apply_batch_run(entries, introduced, outcome, &mut run);
        let refused = std::mem::take(&mut run.refused);
        match &applied {
            Ok(()) => {
                outcome.ddl_refused += refused.len();
                outcome.refused_at.extend(refused);
            }
            Err(_) => {
                if !run.last_committed {
                    outcome.unknown_collection = unknown;
                    outcome.deferred = deferred;
                    outcome.purge_pending = purging;
                    outcome.clock_refused = clock;
                    outcome.clock_refused_at = clock_at;
                    (outcome.parked_stop, outcome.parked_stop_at) = parked;
                }
                // Read after the error, so what landed before it is what
                // decides. A read that fails counts nothing: under-counting
                // an entry served again is the lesser error.
                if let Ok(covered) = self.witnessed_vector() {
                    let landed: Vec<_> = refused
                        .into_iter()
                        .filter(|stamp| stamp.hlc <= covered.get(stamp.origin()))
                        .collect();
                    outcome.ddl_refused += landed.len();
                    outcome.refused_at.extend(landed);
                }
            }
        }
        applied
    }

    fn apply_batch_run<'e>(
        &'e self,
        entries: &[OplogEntry],
        introduced: Option<Introduced<'_>>,
        outcome: &mut SyncOutcome,
        run: &mut Run<'e>,
    ) -> Result<()> {
        let mut witnessed = VersionVector::new();
        let mut memo = Memo::default();
        let mut stopped_at: Option<Stamp> = None;
        // The U1 refusal this batch ended at, if any: counted and said once its commit is final.
        let mut clock_stopped: Option<crate::clock_bound::ClockStop> = None;
        // A window a peer introduced is served from this node's own position,
        // so it is contiguous for every origin it carries (ADR-148); only then
        // may an entry already held as state be released (ADR-169). A batch
        // with no window behind it vouches for nothing.
        let position = match introduced {
            Some(Introduced { arrival, .. }) => {
                crate::engine::Position::InWindow(crate::engine::Window {
                    own: self.origin(),
                    arrival,
                })
            }
            None => crate::engine::Position::Raise,
        };
        // Whether this member holds any event parked, as last read; `None` until read. Asked only of a batch with no window.
        let mut anything_parked: Option<bool> = None;

        // Before the writer is taken, which the first entry that needs it does.
        let mut proofs = Proofs::of(entries);
        let mut next = 0;
        loop {
            // The writes of a run's open transaction that need nothing else are taken together, over tables held open from
            // one to the next (ADR-302). What stops that is the entry the rest of this loop takes.
            next += self.apply_open_run(
                (entries, next),
                &mut proofs,
                introduced,
                position,
                anything_parked,
                run,
                &mut memo,
                &mut witnessed,
                outcome,
            )?;
            let Some(entry) = entries.get(next) else { break };
            next += 1;
            if is_deferred(introduced, entry) {
                outcome.deferred += 1;
                continue;
            }
            // The parked stop (ADR-148, amended): with no window, an entry that stands behind an event of its origin this member
            // holds parked is left, and the batch ends before it. First, ahead of all the entry would do: it is neither applied
            // nor witnessed. Read from the store, so a later batch, and a restarted process, stop alike.
            if position == crate::engine::Position::Raise
                && self.asks_the_parked(&mut anything_parked, |txn| {
                    crate::register::parked_below(txn, &entry.stamp)
                })?
            {
                debug!(
                    kind = ?entry.kind,
                    "an entry stands behind an event this member holds parked; a batch with no \
                     window ends before it"
                );
                outcome.parked_stop += 1;
                outcome.parked_stop_at = Some(entry.stamp);
                stopped_at = Some(entry.stamp);
                break;
            }
            // **Every** entry the batch takes, on every path — applied,
            // superseded, DDL, or skipped by design — is observed here, once,
            // before `apply_one` branches on it. Doing this per branch is
            // exactly how the hole appeared: three of them forgot, and the
            // node then re-requested those entries on every round forever.
            // Observing before applying is safe: an error from `apply_one`
            // fails the whole batch, and the vector is dropped with it, so no
            // stamp is recorded for an entry that was not applied. See
            // ADR-054. The one entry not taken — a collection this node
            // lacks — is not observed, and the batch ends at it.
            // The lab's loss of one replicated entry: witnessed, not written (repair design
            // section 15.1). Not compiled into any build that ships.
            #[cfg(feature = "lab-hooks")]
            if crate::lab_hooks::drops(entry, || self.lab_hook_entry_would_write(entry)) {
                witnessed.observe(entry.stamp);
                continue;
            }
            let fresh = proofs.take(next - 1, entry);
            let step = match self.apply_one(entry, fresh, position, run, &mut memo, outcome) {
                Ok(step) => step,
                // U1: an entry or state of a `field` collection whose clock is past the bound. Nothing
                // was written and the entry is not observed: the batch ends here, so everything
                // stamped after it (from any origin) is left for the next window and the witnessed
                // vector stays just below it. It is re-served and applies once it is due.
                Err(crate::error::StorageError::ClockRefused(stop)) => {
                    outcome.clock_refused += 1;
                    outcome.clock_refused_at = Some((*stop).clone());
                    clock_stopped = Some(*stop);
                    stopped_at = Some(entry.stamp);
                    break;
                }
                Err(e) => return Err(e),
            };
            // Only a schema change can park an event, so what was read of the parked events may not hold after one. Renewed after
            // every one of them, not only after a park seen here: another batch may have parked the same entry under this one.
            if entry.kind.is_ddl() {
                anything_parked = None;
            }
            // An entry that is ITSELF held parked, given again with no window, is passed over unwitnessed: witnessed, it would raise
            // the vector to the very stamp held parked. Asked of the store and not of the apply's answer, which for a recreation can
            // be a refusal of the validator it carries, given before the register is reached.
            let passed_over = position == crate::engine::Position::Raise
                && matches!(step, Step::Taken)
                && self.asks_the_parked(&mut anything_parked, |txn| {
                    crate::register::is_parked(txn, &entry.stamp)
                })?;
            let step = if passed_over { Step::Held } else { step };
            match step {
                Step::Taken => witnessed.observe(entry.stamp),
                Step::Held => {}
                Step::Unknown { id, name, is_loss_record } => {
                    outcome.unknown_collection += 1;
                    outcome.unknown =
                        Some(UnknownCollection { id, name, stamp: entry.stamp, is_loss_record });
                    stopped_at = Some(entry.stamp);
                    break;
                }
                // Ended the same way, and for as long as the drop purger
                // takes to remove what the earlier life held: this node takes
                // nothing stamped after the creation, from any peer that holds
                // it, until then (ADR-189). `outcome.unknown` stays unset, so
                // no snapshot is planned for a collection that is not missing.
                // A creation overtaken while it was applied ends the window the
                // same way, until it is delivered again (ADR-257).
                wait @ (Step::PurgePending(_) | Step::Overtaken(_)) => {
                    if let Step::PurgePending(name) = &wait {
                        info!(
                            collection = %name,
                            "a replicated creation waits for the drop purger to remove what an \
                             earlier collection of that name held; this window ends before it"
                        );
                    }
                    if let Step::Overtaken(name) = &wait {
                        info!(
                            collection = %name,
                            "a replicated creation was overtaken while it was applied: its \
                             collection went, or changed, before the creation could be appended; \
                             this window ends before it, and it is judged again when it comes again"
                        );
                    }
                    outcome.purge_pending += 1;
                    outcome.purge_pending_at = Some(entry.stamp);
                    stopped_at = Some(entry.stamp);
                    break;
                }
            }
        }

        // What the window proved beyond the entries themselves: to its end
        // as the peer reported it, clamped to what it actually carried, or
        // to just before the entry the batch stopped at.
        if let Some(Introduced {
            theirs,
            scanned_to,
            exhausted,
            passed_through,
            asked_partial,
            ..
        }) = introduced
        {
            // A `passed_through` this node did not ask for is not believed.
            let partial = passed_through.filter(|_| asked_partial);
            let end = match (stopped_at, exhausted, partial) {
                (Some(stop), _, _) => WindowEnd::Before(stop),
                (None, true, _) => WindowEnd::Exhausted,
                // A partial window this node asked for (ADR-194): every row
                // the sender examined through `p` was delivered, withheld or
                // passed over as held, so the window reaches `p`, entries or
                // none. The transport checked `p` against the entries and the
                // floor before this ran.
                (None, false, Some(p)) => WindowEnd::Through(p),
                (None, false, None) => match entries.last() {
                    Some(last) if last.stamp.hlc <= scanned_to => WindowEnd::Through(last.stamp),
                    Some(last) => WindowEnd::Through(Stamp::new(
                        scanned_to,
                        last.stamp.node,
                        last.stamp.epoch,
                    )),
                    None => WindowEnd::Before(Stamp::new(
                        Hlc::ZERO,
                        NodeId::from_bytes([0; 16]),
                        Epoch::ZERO,
                    )),
                },
            };
            // What the peer says it has processed is believed up to the clock bound and no further
            // (the frame check): a claim past it would mark every real entry of that origin below it
            // as held, and they would never be asked for. A refused field entry already ended the
            // window below itself; this is the claim of a window that carried no such entry.
            witnessed.merge(&self.clamp_peer_vector(&coverage_up_to(theirs, end)));
        }

        // The witnessed vector rides in the last run's transaction. A batch
        // that ended in a schema change has no open run, so one is opened for
        // the vector alone — that is the one case a batch costs a commit of
        // bookkeeping, and it used to cost it every time.
        if !witnessed.is_empty() {
            let txn = self.witness_txn(run)?;
            Engine::absorb_witnessed_in_txn(txn, &witnessed)?;
        }
        // A window served from this node's own position has raised the servable vector over what it carried; a held
        // mark the vector now covers whose entry is superseded at its key is history, and is dropped (ADR-169's
        // addendum), not asked for again every `MARKS_REASK_AFTER`.
        if matches!(position, crate::engine::Position::InWindow(_))
            && let Some(txn) = run.txn.as_ref()
        {
            crate::engine::drop_superseded_covered_marks(txn)?;
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if count_hooks::fails(count_hooks::Fail::BeforeLastCommit) {
            return Err(count_hooks::injected());
        }
        run.last = true;
        self.commit_run(run)?;
        // A batch that wrote nothing at its end commits nothing: nothing
        // after this can fail, so its decisions stand as they are.
        run.last_committed = true;
        // Whether this batch's own coverage rose above `mine` -- the `held`
        // this pull's own `AskEntries` sent -- for an origin other than
        // this node's current one (its earlier epochs are origins like any
        // other here: a peer serves it what it lost of them): an applied
        // entry, a schema change, a released held mark and a superseded
        // entry all count alike (ADR-157's
        // ceiling). Set only now, after the commit above succeeded
        // (ADR-177). Skipped when there is no `mine` to compare against: a
        // push, a repair replay, or any other caller that does not read
        // `coverage_raised`.
        if let Some(Introduced { mine: Some(mine), .. }) = introduced {
            let local = self.origin();
            outcome.coverage_raised |=
                witnessed.iter().any(|(origin, hlc)| origin != local && hlc > mine.get(origin));
        }

        // Counted and said once the commit has made the stop final, once per batch, and not again for
        // the batch that re-serves it: the window ended before it, so it is the same entry each time
        // until it is due.
        if let Some(stop) = &clock_stopped {
            self.count_clock_refused(&stop.origin, 1);
            warn!(
                origin = %stop.origin.node,
                reason = %stop.reason,
                stamp = ?stop.stamp,
                due_in_ms = stop.due_in_ms,
                "refused a replicated entry whose clock is more than max_clock_skew_secs ahead of this \
                 member's clock; it was not applied or witnessed, nothing stamped after it was taken, \
                 and the window is re-served from here and applies once the entry is due"
            );
        }

        if let Some(unknown) = &outcome.unknown {
            warn!(
                collection = %unknown.id,
                name = unknown.name.as_deref().unwrap_or("unknown"),
                stamp = ?unknown.stamp,
                left = entries.len() - entries.iter().position(|e| e.stamp == unknown.stamp).unwrap_or(entries.len()),
                "stopped a replicated batch at an entry for a collection this node does not \
                 have and has no tombstone for; its creation was witnessed here without \
                 being applied, or has aged out of the peer's oplog. Nothing past it was \
                 witnessed, the window is re-served from here, and the loop asks the peer \
                 for a snapshot; counted in kimmy_sync_entries_skipped_total"
            );
        }
        if outcome.deferred > 0 {
            debug!(
                entries = outcome.deferred,
                "left entries above the vector the peer advertised for the next window"
            );
        }
        debug!(
            applied = outcome.applied,
            superseded = outcome.superseded,
            ddl = outcome.ddl,
            unknown_collection = outcome.unknown_collection,
            deferred = outcome.deferred,
            ddl_refused = outcome.ddl_refused,
            ddl_declined = outcome.ddl_declined,
            "merged a batch from a peer"
        );
        Ok(())
    }

    /// Take the entries of `entries` from the one at `from` on that write into the run's open transaction and into nothing else, over
    /// one set of tables held open from the first of them to the last (ADR-302): the document writes and the loss
    /// records of collections that stand here. -> how many were taken, none where the run has no transaction.
    ///
    /// Each is judged and applied as [`Self::apply_one`] does with a transaction open, in the same order; the set of
    /// tables is the only difference. The first entry that is anything else is left, with nothing of it done or
    /// counted, for the caller to take: a schema change, a write to a collection that does not stand here, an entry past
    /// the clock bound, and, with no window behind the batch, every entry while an event may be held parked.
    #[allow(clippy::too_many_arguments)]
    fn apply_open_run(
        &self,
        (entries, from): (&[OplogEntry], usize),
        proofs: &mut Proofs,
        introduced: Option<Introduced<'_>>,
        position: crate::engine::Position,
        anything_parked: Option<bool>,
        run: &mut Run<'_>,
        memo: &mut Memo,
        witnessed: &mut VersionVector,
        outcome: &mut SyncOutcome,
    ) -> Result<usize> {
        let Run { txn: Some(txn), pending, released, .. } = run else {
            return Ok(0);
        };
        if position == crate::engine::Position::Raise && anything_parked != Some(false) {
            return Ok(0);
        }
        #[cfg(test)]
        if run_hooks::is_set() {
            return Ok(0);
        }
        let mut tables = ReplicatedTables::new(txn);
        let mut taken = 0;
        for (nth, entry) in entries.iter().enumerate().skip(from) {
            if is_deferred(introduced, entry) {
                outcome.deferred += 1;
                taken += 1;
                continue;
            }
            if !entry.kind.is_document() && !entry.kind.is_loss_record() {
                break;
            }
            if self.memo_collection(memo, entry.collection)?.is_none() {
                break;
            }
            let fresh = proofs.take(nth, entry);
            // Asked again, and answered, by the caller.
            if self.refuse_entry_past_the_bound(entry, fresh.as_ref()).is_err() {
                break;
            }
            #[cfg(feature = "lab-hooks")]
            if crate::lab_hooks::drops(entry, || self.lab_hook_entry_would_write(entry)) {
                witnessed.observe(entry.stamp);
                taken += 1;
                continue;
            }
            let was_held = match self.judge_document(memo, entry, outcome)? {
                Judged::Apply(collection) => {
                    match self.apply_to_run(
                        &mut tables,
                        pending,
                        collection,
                        entry,
                        fresh,
                        position,
                        outcome,
                    ) {
                        Ok(was_held) => was_held,
                        // Past the bound by a clock that stepped back since it was asked above: nothing was written.
                        Err(crate::error::StorageError::ClockRefused(_)) => break,
                        Err(e) => return Err(e),
                    }
                }
                Judged::History => self.keep_history(&mut tables, entry, position)?,
                Judged::Decided(_) | Judged::ParkLoss { .. } => {
                    unreachable!("answered only of a collection that does not stand here")
                }
            };
            *released += u64::from(was_held);
            witnessed.observe(entry.stamp);
            taken += 1;
        }
        tables.close()?;
        Ok(taken)
    }

    /// The run's transaction, opened on first use.
    ///
    /// Opened lazily rather than at the start of the batch so that a batch
    /// which turns out to hold only schema changes, or nothing this node
    /// keeps, does not hold redb's single writer for the duration.
    fn run_txn<'r, 'e>(&'e self, run: &'r mut Run<'e>) -> Result<&'r WriteTxn<'e>> {
        if run.txn.is_none() {
            let txn = self.begin_write(WriterHolder::Replication)?;
            // Before any entry of the run raises it: what an entry's apply asks of the vector "before" (NR-27).
            txn.snapshot_witnessed()?;
            run.txn = Some(txn);
        }
        Ok(run.txn.as_ref().expect("opened just above"))
    }

    /// [`Self::run_txn`] for the window's witnessed vector at the end of a
    /// batch, which every window takes: the one bookkeeping transaction a
    /// batch costs, and the one the guard below subtracts rather than
    /// exempts. It is counted like every other replication write, in
    /// `begin_write`, because a guard that exempts a path is a guard a new
    /// path can walk past.
    fn witness_txn<'r, 'e>(&'e self, run: &'r mut Run<'e>) -> Result<&'r WriteTxn<'e>> {
        if run.txn.is_none() {
            run.txn = Some(self.begin_write(WriterHolder::Replication)?);
        }
        Ok(run.txn.as_ref().expect("opened just above"))
    }

    /// Commit the open run, if there is one, then do what had to wait for
    /// the commit: record each applied entry's unique violations, move the
    /// vector generation of each shadow collection written, and publish the
    /// run to change streams, in entry order.
    ///
    /// A commit that fails propagates and drops the pending work with it —
    /// nothing is published for a run that did not land, and the entries come
    /// again next round. A failure *after* the commit is different: the run
    /// is durable and witnessed, so a re-delivery of its entries is superseded
    /// and silent, and an entry whose report was skipped would never publish
    /// and never mint its `UniqueViolation` — the hole ADR-029 exists to
    /// close. So every pending entry is reported regardless, the run's
    /// publishes go out in full, and the first error is returned afterwards.
    fn commit_run(&self, run: &mut Run<'_>) -> Result<()> {
        let Some(txn) = run.txn.take() else {
            debug_assert!(run.pending.is_empty(), "applied entries without a transaction");
            debug_assert_eq!(run.released, 0, "released marks without a transaction");
            return Ok(());
        };
        txn.commit()?;
        if run.last {
            run.last_committed = true;
        }
        // Counted only now: a release in a run that failed to commit did not
        // happen, and the next window releases it again (ADR-169's addendum).
        self.count_held_marks_released(std::mem::take(&mut run.released));
        let mut published = Vec::with_capacity(run.pending.len());
        let mut failed = None;
        for Pending { collection, entry, id, violations, unkeyed } in run.pending.drain(..) {
            match self.report_remote_write(
                WriterHolder::Replication,
                &collection,
                &entry,
                &id,
                &violations,
                &unkeyed,
            ) {
                Ok(entries) => published.extend(entries),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        self.publish(published);
        #[cfg(any(test, feature = "test-hooks"))]
        if run.last && count_hooks::fails(count_hooks::Fail::AfterLastCommit) {
            failed.get_or_insert(count_hooks::injected());
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// The collection an entry names, as this batch last saw it.
    ///
    /// `None` is memoised too: a batch for a collection this node lacks would
    /// otherwise open a read transaction per entry to hear it again.
    pub(crate) fn memo_collection(
        &self,
        memo: &mut Memo,
        id: CollectionId,
    ) -> Result<Option<Arc<CollectionMeta>>> {
        if let Some(found) = memo.collections.get(&id) {
            return Ok(found.clone());
        }
        let found = self.collection_by_id(id)?.map(Arc::new);
        memo.collections.insert(id, found.clone());
        Ok(found)
    }

    /// When the collection was ended, as this batch last saw it (derived answers for register-decided ids, tombstone otherwise).
    pub(crate) fn memo_dropped_at(
        &self,
        memo: &mut Memo,
        id: CollectionId,
    ) -> Result<Option<Stamp>> {
        if let Some(found) = memo.dropped.get(&id) {
            return Ok(*found);
        }
        let found = self.ended_at(id)?;
        memo.dropped.insert(id, found);
        Ok(found)
    }

    /// Whether `OUT_LATE_FROM` holds a row for `id`, cached per batch or page.
    pub(crate) fn memo_late_from(&self, memo: &mut Memo, id: CollectionId) -> Result<bool> {
        if let Some(found) = memo.late_from.get(&id) {
            return Ok(*found);
        }
        let txn = self.db().begin_read()?;
        let found = crate::out_loss::has_late_from_read(&txn, id)?;
        memo.late_from.insert(id, found);
        Ok(found)
    }

    /// Whether the register has put a mark under `id`, cached per batch or page.
    pub(crate) fn memo_register_marks(&self, memo: &mut Memo, id: CollectionId) -> Result<bool> {
        if let Some(found) = memo.register_marked.get(&id) {
            return Ok(*found);
        }
        let found = self.the_register_marks(id)?;
        memo.register_marked.insert(id, found);
        Ok(found)
    }

    /// Whether the register has put a mark under `id` ([`crate::ended_marks::register_mark_present`]): the presence of the mark and never
    /// its value.
    pub(crate) fn the_register_marks(&self, id: CollectionId) -> Result<bool> {
        let txn = self.db().begin_read()?;
        crate::ended_marks::register_mark_present(&txn, id)
    }

    /// [`Self::memo_dropped_at`] for a database's drop, read once per database in a batch or a page.
    pub(crate) fn memo_database_dropped_at(
        &self,
        memo: &mut Memo,
        db: &str,
    ) -> Result<Option<Stamp>> {
        if let Some(found) = memo.databases.get(db) {
            return Ok(*found);
        }
        let found = self.database_dropped_at(db)?;
        memo.databases.insert(db.to_string(), found);
        Ok(found)
    }

    /// Whether a change stamped `stamp` and addressed to collection `id`
    /// belongs to a life of that collection this node has already buried.
    ///
    /// **The one place the rule is written.** Both routes a peer's data
    /// reaches this node by consult it: the entries path ([`Self::apply_one`])
    /// and the snapshot path (`Engine::apply_snapshot_page`). The snapshot
    /// repair was written beside the entries path and consulted neither
    /// tombstone nor floor, so a drop that had already been applied here came
    /// back through it, documents and all — the two paths drifting apart is
    /// the whole of that bug, and one predicate they share is what closes it.
    ///
    /// `collection` is what `id` resolves to here, or `None` when this node
    /// holds no collection under it; a caller that has resolved it already
    /// passes it rather than paying for the lookup twice. `None` is not
    /// itself an answer — a collection that is simply absent is the caller's
    /// business, because the entries path must tell "gone for good" from "not
    /// arrived yet" and the snapshot path counts them differently.
    ///
    /// Both comparisons are by `Hlc` and *not* strict: a tie goes to the drop
    /// (ADR-236), as every comparison of a stamp against a drop does.
    ///
    /// - Against the **tombstone**: a drop the sender has not heard about yet
    ///   must not be undone by the writes it is still replaying. Checked by
    ///   id, because a node that dropped the collection can no longer resolve
    ///   that id to a name.
    /// - Against the **incarnation floor**: a recreated collection derives the
    ///   same id as its predecessor
    ///   (`CollectionId::derive`), so an entry from the previous incarnation
    ///   resolves here rather than missing. Its creation recorded the
    ///   preceding drop's stamp as the floor; anything at or below it is the
    ///   previous life, however the stamps sort against the drop itself — a
    ///   peer's last pre-drop write can land in the same millisecond as the
    ///   drop, where a strict comparison ties and the document slips through
    ///   into the replacement. Collections created without a tombstone behind
    ///   them carry no floor: independent creation on two nodes is
    ///   convergence, not reincarnation.
    pub(crate) fn is_history(
        &self,
        memo: &mut Memo,
        collection: Option<&CollectionMeta>,
        id: CollectionId,
        stamp: Stamp,
    ) -> Result<bool> {
        // Presence-first for register-marked ids: an id ended by the register is permanently history at any stamp, with no
        // comparison against the mark's value. A non-standing physical whose register history was compacted stays in
        // `OUT_LATE_FROM` and is likewise permanently history.
        if self.memo_register_marks(memo, id)? {
            return Ok(true);
        }
        if collection.is_none() && self.memo_late_from(memo, id)? {
            return Ok(true);
        }
        if let Some(dropped_at) = self.memo_dropped_at(memo, id)?
            && stamp.hlc <= dropped_at.hlc
        {
            return Ok(true);
        }
        if let Some(floor) = collection.and_then(CollectionMeta::floor_in_force)
            && stamp.hlc <= floor
        {
            return Ok(true);
        }
        // The floor of a standing collection is the later of its own tombstone and its database's (B5): a write at or below the
        // database's drop is of a life that drop ended, whether or not this life's own floor says so.
        if let Some(collection) = collection
            && let Some(dropped) = self.memo_database_dropped_at(memo, &collection.db)?
            && stamp.hlc <= dropped.hlc
        {
            return Ok(true);
        }
        Ok(false)
    }
}

/// Whether a replicated definition change stamped `stamp` belongs to a life
/// of the collection before the one standing: at or below its incarnation
/// floor, the rule [`Engine::is_history`] applies to documents.
///
/// Not [`aims_at_a_previous_incarnation`], which is the drop's rule and also
/// counts a stamp below `created`: two members that create one name
/// independently stand at whichever creation arrived first, a `created` that
/// can be later than the other member's changes to the same life, which have
/// no floor between them to be history behind.
pub(crate) fn below_floor(standing: &CollectionMeta, stamp: Stamp) -> bool {
    standing.floor_in_force().is_some_and(|floor| stamp.hlc <= floor)
}

impl Engine {
    /// Whether a definition change stamped `stamp` (an index's creation, a vector
    /// configuration) belongs to a life of `standing`'s collection that a drop has
    /// ended: at or below its floor ([`below_floor`]), **or at or before the drop
    /// tombstone of the collection, or of its database, that this node holds** (`Hlc`,
    /// not strict: a tie is the drop's, ADR-236).
    ///
    /// **The one rule a definition is judged by on every route**: the replicated
    /// `CreateIndex` and `ConfigureVectors` arms and a snapshot page's restore call it,
    /// under the writer where they decide, and a definition repair should call it too.
    /// The floor alone has a window: a drop that reaches a life created before it, or a
    /// newer life that took in the one before's definitions, records the tombstone
    /// first, sweeps the old life's definitions, then its records a chunk at a time, and
    /// takes the floor in the last chunk. A definition of the ended life that arrived
    /// between two chunks (a re-served window, a count-half replay, a page) was judged
    /// live, built, and kept once the floor landed over it: a definition every other
    /// member refused, for good. The tombstone closes the window and changes nothing
    /// outside it: every life standing here began after the tombstones it holds (a drop
    /// aimed at it re-dates or buries it), so every definition it legitimately carries is
    /// stamped above them.
    pub(crate) fn definition_of_an_ended_life(
        &self,
        standing: &CollectionMeta,
        stamp: Stamp,
    ) -> Result<bool> {
        self.definition_judged(standing, stamp, true)
    }

    /// [`Self::definition_of_an_ended_life`] for a definition a snapshot page carries. A stage that no binding in effect names is not
    /// judged by its name's logical drop: its definitions are what its creation carried, and the creation's entry makes the stage with
    /// them whether or not the member holds the drop, so a page leaves them as the entry does. The flip that makes the stage visible
    /// floors them at the drop on every member. Every other judgment is the same, and a stage a binding in effect names, a served
    /// physical and any collection that is not a stage are judged exactly as on the entries route.
    pub(crate) fn definition_of_an_ended_life_on_a_page(
        &self,
        standing: &CollectionMeta,
        stamp: Stamp,
    ) -> Result<bool> {
        let by_the_names_drop = !self.is_a_stage_no_binding_in_effect_names(standing)?;
        self.definition_judged(standing, stamp, by_the_names_drop)
    }

    /// Whether `standing` is a stage that no binding in effect names: one that has not flipped here (a binding parked ahead of its
    /// position has not), so that its definitions are still the ones its creation carried.
    fn is_a_stage_no_binding_in_effect_names(&self, standing: &CollectionMeta) -> Result<bool> {
        if standing.stage.is_none() {
            return Ok(false);
        }
        let Some(logical) = kimmy_core::swap::logical_of_stage(&standing.name) else {
            return Ok(false);
        };
        let txn = self.db().begin_read()?;
        Ok(crate::register::timeline_read(&txn, &standing.db, logical)?
            .earliest_binding_of(&standing.name)
            .is_none())
    }

    fn definition_judged(
        &self,
        standing: &CollectionMeta,
        stamp: Stamp,
        by_the_names_drop: bool,
    ) -> Result<bool> {
        if below_floor(standing, stamp) {
            return Ok(true);
        }
        // the boundary a physical took from the life it replaced (decision 6, the definition floor): for definitions only, never documents
        if standing.definition_floor.is_some_and(|floor| stamp.hlc <= floor) {
            return Ok(true);
        }
        if self.the_register_marks(standing.id)? {
            return Ok(true);
        }
        let drops = [self.ended_at(standing.id)?, self.database_dropped_at(&standing.db)?];
        if drops.into_iter().flatten().any(|dropped| stamp.hlc <= dropped.hlc) {
            return Ok(true);
        }
        if !by_the_names_drop {
            return Ok(false);
        }
        // The newest logical drop in effect for the name this physical belongs to (decision 6, rule 4): a stage or a recreation that became
        // visible has no tombstone of its own and no incarnation floor, and what the register ended is history on it as it was on the
        // identity. On the `hlc`, a tie being the drop's. A name with no register event has no logical drop: answered as it always was.
        let logical = kimmy_core::swap::logical_of_stage(&standing.name)
            .or_else(|| kimmy_core::logical_of_recreation(&standing.name))
            .unwrap_or(&standing.name);
        let (newest_drop, stale) = {
            let txn = self.db().begin_read()?;
            crate::register::newest_logical_drop_read(&txn, &standing.db, logical)?
        };
        if stale {
            self.register_resolve_fallbacks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(newest_drop.is_some_and(|drop| stamp.hlc <= drop.hlc))
    }
}

/// Whether a definition change for a collection this node does not hold, under a
/// drop's tombstone `dropped` (the later of the collection's and its database's,
/// `Engine::drop_a_definition_is_judged_by`), belongs to a life of the name this node
/// has not had yet: a `CreateIndex`, `ConfigureVectors`, `ConfigureValidator` or
/// `CreateCollection` **stamped after the drop** (`Hlc`,
/// the creation rule's side of the tie, ADR-236). It is of a newer life whose
/// creation sorts after it in this node's window, or of the life the drop reached
/// elsewhere and that kept what was written after it (ADR-231, extended); taken as
/// history it was witnessed and never served again, and nothing replays a
/// definition, so the index never reached this member. It stops the batch, as a
/// collection with no record does.
///
/// A `DropIndex` is not one: the arm that meets the absent collection records the
/// index's tombstone, which is all of the drop a later life needs (a restored or
/// replicated creation of the index made before it is history), and a sender that
/// holds the drop and no collection would answer the scoped page with the same
/// tombstone for ever. A definition at or before the drop is of the life it ended,
/// as everywhere else.
///
/// No route of the `CreateCollection` arm answers `UnknownCollection`: a creation whose collection goes while it is
/// applied is `DdlOutcome::Overtaken`. The kind is named here so that, were one to, a creation stamped after a drop
/// would still not be taken as history.
pub(crate) fn defines_a_later_life(entry: &OplogEntry, dropped: Stamp) -> bool {
    matches!(
        entry.kind,
        OpKind::CreateIndex
            | OpKind::ConfigureVectors
            | OpKind::ConfigureSummaries
            | OpKind::ConfigureValidator
            | OpKind::CreateCollection
    ) && entry.stamp.hlc > dropped.hlc
}

/// Whether a collection's creation, stamped `created` at its origin, belongs to
/// a life a drop stamped `dropped` ended: `created <= dropped`, on `Hlc` and not
/// strict, so **a tie in one `Hlc` is the drop's** (ADR-236).
///
/// The one comparison of a creation against a collection drop, on every route:
/// the replicated `CreateCollection` arm (before the writer and under it), a
/// snapshot page's definition (`restore_collection`), a vector shadow created by
/// a replicated configuration, and, as its complement, the drop's own rule
/// ([`aims_at_a_previous_incarnation`]'s first clause). They used to disagree at
/// a tie: the entry compared `Stamp`s strictly, so a creation minted in the
/// drop's millisecond by a node sorting above the dropper's survived it on a
/// member that had the drop first, while the creating member, getting the drop
/// second, buried its life (`Hlc`, the drop not older than the creation), and a
/// page refused it (`Hlc`, not strict). The tie is a creation concurrent with
/// the drop within one millisecond; it goes to the drop everywhere, the
/// database's rule (ADR-229 item 3) already reads it so, and the alternative,
/// the creation's whole `Stamp` on the stored metadata and on the page, would
/// need a field on both.
pub(crate) fn creation_is_history(created: Hlc, dropped: Hlc) -> bool {
    created <= dropped
}

/// Whether a drop stamped `dropped` is aimed at a life of `current` that has
/// already ended, rather than at the collection standing here now.
///
/// **The one place that rule is written**, for the reason [`Engine::is_history`]
/// is: a drop is the only change that destroys state, so it is the only one
/// that has to know *which* incarnation it was aimed at, and a copy of the rule
/// that implemented one of its two clauses would delete a collection the other
/// copy defends. It has two callers — the replicated `DropCollection` arm of
/// [`Engine::apply_ddl`], and `Engine::restore_collection_drop`, which serves
/// both snapshot routes: the drop a SCOPED page carries in place of a
/// collection its sender no longer holds, and each of the tombstones a
/// WHOLE-DATABASE page carries so that it can convey absence at all
/// (ADR-162). The second is why this predicate has to judge against what
/// stands on the receiver rather than against what the sender sent: a
/// whole-database page carries every tombstone its sender holds, including
/// ones for collections it has since recreated.
///
/// Two clauses, and both are needed:
///
/// - It **predates the create** that produced this incarnation, origin stamps
///   on both sides: the complement of [`creation_is_history`], so a drop in the
///   creation's own `Hlc` is aimed at it, as the creation would be history
///   behind the drop had it arrived second.
/// - It is **at or before that incarnation's floor**, which is the drop it was
///   created after. Not redundant with the first, because `created` and the
///   floor can be the same `Hlc` in a store written before ADR-236: the
///   creation rule compared `Stamp` strictly then, so a create minted at
///   `(H, node)` by a node sorting above the node that stamped a drop at
///   `(H, other)` was applied with `created = H` from the origin and
///   `floor = H` from the surviving tombstone. The drop that produced that
///   floor then arrives again, as overlapping ranges and re-planned repairs
///   both deliver it, and only this clause turns it away. It is also the
///   clause a life re-dated above a drop is turned away by (ADR-231).
pub(crate) fn aims_at_a_previous_incarnation(current: &CollectionMeta, dropped: Hlc) -> bool {
    let predates_create = !creation_is_history(current.created, dropped);
    let at_or_before_floor = current.floor_in_force().is_some_and(|floor| dropped <= floor);
    predates_create || at_or_before_floor
}

/// Whether the floor a page names reaches the life standing here: the page's sender names a drop (its incarnation floor, named by its own
/// coverage, ADR-163) that this member has NOT taken, and that is at or after the standing life's creation. Own floor
/// absent or below the page's, AND the page's floor `>=` the standing creation: a floor below the creation is a drop the standing life
/// was made after, which this member knows by its own floor; one this member has already taken is no news. `floor` is `None` when the page
/// names none, or its coverage does not name it: no evidence of a drop. Nothing else is asked: not the arriving life's creation, not its
/// lineage (a life re-dated by the drop is the same life continuing, and what this member holds of it is judged by the keep test when the
/// floor is applied as a carried drop), and not the options row. The two sites that ask it, the burial of the life the page's life followed
/// and the routing of a repair at the first page, are therefore one question and cannot differ between members.
pub(crate) fn page_floor_reaches_the_standing_life(
    standing: &CollectionMeta,
    floor: Option<Hlc>,
) -> bool {
    let Some(floor) = floor else {
        return false;
    };
    standing.floor_in_force().is_none_or(|own| own < floor) && floor >= standing.created
}

/// Collection metadata as resolved during one batch.
///
/// Valid until the next schema change, which is the only thing *in this
/// batch* that can create, drop or recreate a collection — a document run
/// cannot — so it is cleared at every DDL entry. It is also cleared when a
/// run's transaction opens, because a schema change on **another thread** can
/// land between the judgement made before the writer and the writer itself,
/// and the memo filled before it would carry that stale answer into the run.
/// Those are the only two places, and the second is load-bearing: see
/// `apply_one`, and the correction on ADR-119. An entry's own
/// write may set an index's multikey flag, which the memoised copy will not
/// show; nothing here reads it (the index paths re-read the definition
/// through the write transaction), and `collection_by_id` returned the
/// pre-run copy before the memo existed too.
///
/// A snapshot page is one transaction too (ADR-152) and resolves the same
/// two questions over the same handful of collections, so it carries one of
/// these for the page rather than a lookup per document.
#[derive(Default)]
pub(crate) struct Memo {
    collections: HashMap<CollectionId, Option<Arc<CollectionMeta>>>,
    dropped: HashMap<CollectionId, Option<Stamp>>,
    register_marked: HashMap<CollectionId, bool>,
    late_from: HashMap<CollectionId, bool>,
    /// The drop of a database, by name (a standing collection's writes are judged by it too: B5).
    databases: HashMap<String, Option<Stamp>>,
    /// What is known of the collections that are not held here, read once each.
    pub(crate) gone: HashMap<CollectionId, crate::remake::GonePlan>,
    /// Whether any standing non-shadow parent derives this id as its vector shadow, read once each.
    pub(crate) shadow_parent: HashMap<CollectionId, bool>,
}

impl Memo {
    /// A collection made in the page's own transaction, which no read of the committed state can see yet.
    pub(crate) fn put_collection(&mut self, meta: CollectionMeta) -> Arc<CollectionMeta> {
        let meta = Arc::new(meta);
        self.collections.insert(meta.id, Some(Arc::clone(&meta)));
        meta
    }

    /// Forget what was read of a collection.
    pub(crate) fn forget_collection(&mut self, id: CollectionId) {
        self.collections.remove(&id);
    }
}

/// A run of consecutive document entries sharing one transaction.
///
/// `txn` is `None` between runs and before the first document entry.
/// `pending` is what each applied entry left for after the commit; it is
/// empty whenever `txn` is.
#[derive(Default)]
struct Run<'e> {
    txn: Option<WriteTxn<'e>>,
    pending: Vec<Pending>,
    /// Held marks released into `txn` (ADR-169), counted when it commits.
    released: u64,
    /// The stamps of the definitions the batch refused, counted once a commit
    /// covers them (ADR-177).
    refused: Vec<Stamp>,
    /// Whether the commit about to run is the batch's last, and whether that
    /// commit has landed, even if what follows it then failed.
    last: bool,
    last_committed: bool,
}

/// An entry applied into the open run, with what its commit owes.
///
/// One copy of the entry per applied entry until the run commits, bounded by
/// the batch size the transport asks for; the collection is shared with the
/// batch's memo rather than copied. A snapshot page, which is one transaction
/// too (ADR-152), keeps the same list for the same reason.
pub(crate) struct Pending {
    pub(crate) collection: Arc<CollectionMeta>,
    pub(crate) entry: OplogEntry,
    pub(crate) id: DocId,
    pub(crate) violations: Vec<UniqueViolation>,
    pub(crate) unkeyed: Vec<OplogEntry>,
}

/// How one replicated schema change went against this node's state.
pub(crate) enum Ddl<T> {
    /// Applied, or the world was already like this.
    Applied(T),
    /// It named a collection this node no longer has.
    Gone,
    /// The definition cannot be applied to this node's current state.
    Refused(kimmy_core::Error),
    /// It creates a collection whose name this node cannot create yet: a
    /// drop's rows remain under the id it derives (ADR-189).
    PurgePending(String),
}

impl<T> Ddl<T> {
    pub(crate) fn map<U>(self, f: impl FnOnce(T) -> U) -> Ddl<U> {
        match self {
            Ddl::Applied(value) => Ddl::Applied(f(value)),
            Ddl::Gone => Ddl::Gone,
            Ddl::Refused(e) => Ddl::Refused(e),
            Ddl::PurgePending(name) => Ddl::PurgePending(name),
        }
    }
}

/// What the batch step does with a register event beside the append of its entry, in the append's own transaction.
struct RegisterApply {
    db: String,
    logical: String,
    /// The event the entry is, or `None` for an entry that is no event but changes what the register decides: the creation of a stage,
    /// after which the burial by a later event is judged for the name (decision 5), in the transaction of the append.
    event: Option<kimmy_core::RegisterEvent>,
    mode: RegisterMode,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RegisterMode {
    /// In position: the event takes effect.
    Effect,
    /// Ahead of its position (no window behind it): known, not in effect, and its entry held out of position until it arrives
    /// in one.
    Park,
}

/// What a replicated creation that found its collection standing was judged by (ADR-257).
struct JudgedStanding {
    /// `db.name`, for the log line.
    name: String,
    /// The collection's row as the arm's last step left it, or `None` where it found none to judge.
    row: Option<CollectionMeta>,
}

/// What a batch counts a schema change as, once [`Engine::apply_ddl`] has
/// dealt with it.
#[derive(Debug)]
pub(crate) enum DdlOutcome {
    Applied,
    /// The change is already held here as sent — its entry is in the oplog
    /// under its stamp, byte for byte — so appending it would commit nothing
    /// new: no writer is kept for the append, nothing is committed there, and
    /// it is counted as held rather than applied. What the kind wrote before
    /// the append is its own (a drop's tombstone), and unchanged. See
    /// `Engine::append_replicated_ddl`.
    Held,
    /// Applied, and final: its commit landed. What had to follow the commit
    /// then failed — reporting a replicated unique index's backfill
    /// collisions — and the batch fails with it. Counted as applied all the
    /// same, because the count follows the commit (ADR-177): the
    /// re-delivery finds the entry held and is not counted again.
    AppliedThenFailed(crate::StorageError),
    /// It named a collection this node does not hold; `db.name` as the
    /// entry carried it, for the log line and the outcome.
    UnknownCollection(String),
    Refused,
    /// A drop older than the index standing under its name, and one this node
    /// has NOT already recorded: recorded as a tombstone and not applied
    /// (ADR-132), counted so a member whose peers have all dropped an index it
    /// keeps is visible (ADR-141).
    Declined,
    /// The same, for a drop this node has already seen — a re-served window
    /// carrying a drop past the recreation it preceded.
    ///
    /// Not counted, because it is not news. `kimmy_sync_ddl_declined_total` is
    /// read as "this member is holding an index its peers have dropped", and
    /// `operations.md` sends whoever reads a rise to look for a member whose
    /// clock ran ahead. A replay is neither: the drop was applied here when it
    /// was current, the tombstone proves it, and the index standing now is a
    /// later one of the same name. Counting it made the series rise on a
    /// healthy cluster and the diagnostic fire on correct behaviour — round
    /// 0270's one product finding, deterministic over three iterations.
    DeclinedReplay,
    /// A creation this node cannot make yet, because a drop's rows remain
    /// under the id its name derives (ADR-189): `db.name`, for the log line.
    /// The batch stops at it, and the next window takes it once the drop
    /// purger has removed them.
    PurgePending(String),
    /// A creation whose collection went, or changed, while it was applied: `db.name`, for the log line. Nothing of the creation is
    /// appended or witnessed, and the batch stops at it, so that the next delivery judges it from its top (ADR-257).
    Overtaken(String),
    /// A binding of a stage whose creation this node does not hold (ADR-272): `db.physical`. The batch stops at it, as it does at
    /// a creation that cannot be made yet, and nothing is appended or witnessed; the stage's creation comes before the binding
    /// that names it on every route, so the next window, or the scoped page for the stage, ends the wait.
    UnknownStage(CollectionId, String),
    /// Appended, and held out of position: a register event that arrived with no window behind it (ADR-272, rule B). Counted as a
    /// schema change taken; the batch does not witness its stamp, because a witnessed entry is one a peer's skip rule omits, and
    /// this one must still arrive in position to take effect.
    Parked,
}

/// Sort a schema change's result into applied, gone, or refused, leaving
/// every other error an error.
///
/// **Gone.** A replicated schema change names its collection by *name*, so
/// replaying one after the collection has been dropped locally raises
/// `CollectionNotFound`. Before this existed that error travelled all the way
/// out of `apply_batch`, which failed the whole round — and since the
/// offending entry stays in the peer's oplog forever, the position never
/// advanced and every later round died on the same entry. One dropped
/// collection permanently stopped replication between two nodes.
///
/// Skipping is correct, not merely convenient: `apply_one` already treats a
/// *document* for a missing collection this way, and a schema change for a
/// collection that is gone is history for the same reason. It cannot lose a
/// change that still matters, because the only ways to reach here are a drop
/// that already happened on this node — which supersedes anything older — or a
/// creation that aged out of the peer's oplog, which the caller already counts
/// and warns about.
///
/// **Refused.** The same wedge, from the other side (ADR-123). An index
/// definition this build cannot apply — a TTL over two fields, a partial
/// filter it cannot parse — raises `InvalidQuery` from the definition checks;
/// a name already taken here by a different definition, because two members
/// created it concurrently, raises `IndexExists`; an enforcement mode this
/// build does not implement raises `Unsupported`. A definition this node's
/// *documents* do not fit used to be the first of these and is now none of
/// them: the backfill files such a document unkeyed and builds (ADR-139). None of these is
/// `CollectionNotFound`, so each failed the round exactly as a dropped
/// collection once did — observed on a three-member cluster running 0.20.0,
/// where a replayed `CreateIndex` re-requested the same window with backoff
/// to 300 s for the life of the process, the `DropIndex` behind it in the
/// window never reached, and the lag gauge read 0 throughout because a failed
/// round reports no lag.
///
/// This class is different from every other error, and that is why it is
/// safe to skip: the refusal is a deterministic function of the definition
/// and this node's state, so re-delivering the entry unchanged can never
/// succeed, and failing the round buys nothing but the wedge. The entry is
/// still witnessed by `apply_batch_absorbing`, so it is not re-served; it is
/// not appended, so this node does not propagate a definition it does not
/// hold; and the skip is counted (`SyncOutcome::ddl_refused`), logged at
/// warning with the reason, and exported, so the divergence is a visible
/// state rather than a silent one. A compound index refused here is usually
/// followed in the same window by the drop that removed it on the origin —
/// the definition was refused *because* the documents that arrived once it
/// was gone are already here — and the drop still lands.
///
/// Deliberately narrow, in both directions. Only `CollectionNotFound` is gone,
/// and which errors are refusals of the *request* is decided by
/// `kimmy_core::Error::is_a_request_refusal`, beside the enum, as an exhaustive
/// match with no wildcard. It lived here as a list of three variants, and the
/// partial-filter parser returns a fourth that the list did not name, so a
/// definition this build refuses for its operator failed the whole round rather
/// than being skipped. A list cannot see a variant it does not name; a match
/// that will not compile until the variant is classified can.
///
/// A storage error that is not a `Core` one — redb, I/O, a record that will not
/// decode — is a failure of the *node*, may well succeed on retry, and still
/// fails the round, because a round that quietly skips what it cannot
/// understand is how corruption becomes convergence.
pub(crate) fn settle<T>(result: Result<T>) -> Result<Ddl<T>> {
    use kimmy_core::Error as Core;
    match result {
        Ok(value) => Ok(Ddl::Applied(value)),
        Err(crate::StorageError::Core(Core::CollectionNotFound { .. })) => Ok(Ddl::Gone),
        Err(crate::StorageError::Core(e)) if e.is_a_request_refusal() => Ok(Ddl::Refused(e)),
        Err(crate::StorageError::CollectionPurging { db, name, .. }) => {
            Ok(Ddl::PurgePending(format!("{db}.{name}")))
        }
        Err(e) => Err(e),
    }
}

/// What a replicated index creation left for its caller to do with the
/// entry that carried it.
enum RemoteIndex {
    /// Built, or settled on the entry's stamp, with the entry appended in the
    /// same commit (ADR-180's addendum), then witnessed and published.
    /// Nothing is left to append. The result is what came of reporting the
    /// backfill's unique collisions, which follows the commit: an error
    /// there fails the batch, but the apply stands and is counted (ADR-177).
    Logged(Result<()>),
    /// The definition was already standing here and nothing was written. The
    /// entry is appended if this node does not already hold it: a definition
    /// held without its entry (ADR-180), or a stamp older than the one held.
    Standing,
    /// The creation is history — older than the drop that removed the index,
    /// or than the definition this node holds under the same name — and
    /// nothing was done. Counted as applied, and not appended.
    History,
}

/// Whether `oplog` holds `sent` under `key`, byte for byte: what
/// `Engine::append_replicated_ddl` asks, once before the writer and once
/// under it.
fn held_as_sent(
    oplog: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
    key: &[u8],
    sent: &[u8],
) -> Result<bool> {
    Ok(oplog.get(key)?.is_some_and(|held| held.value() == sent))
}

/// What became of one entry in a batch: taken — applied, superseded, or
/// skipped for a reason that is a fact about this node's data — or left,
/// because it names a collection this node does not hold (ADR-148).
enum Step {
    Taken,
    /// Left, with the collection id to fetch and its `db.name` if known.
    Unknown {
        id: CollectionId,
        name: Option<String>,
        is_loss_record: bool,
    },
    /// Left, because it creates a collection whose drop is still being
    /// purged here (ADR-189); `db.name`.
    PurgePending(String),
    /// Left, because it is a creation that was overtaken while it was applied (ADR-257); `db.name`. Counted as a purge wait is.
    Overtaken(String),
    /// Taken, and held out of position (a register event parked by this apply, or given again while parked): not witnessed by the
    /// batch, so that it is served again in position.
    Held,
}

/// What judging a replicated document against its collection decided.
enum Judged {
    /// Decided without the writer and without writing: history, superseded
    /// by a drop, or *left* because the collection is not here and no
    /// tombstone says why -- which ADR-148 defines as left, not taken, and
    /// which the carried `Step` distinguishes.
    Decided(Step),
    /// History: superseded by a drop, or gone with its collection (decision 8's answer for an entry that lost to a register event is
    /// given where this one ends, [`Engine::history_answer`]).
    History,
    /// To be applied, into this definition.
    Apply(Arc<CollectionMeta>),
    /// A Q7 loss record above the floor of a gone `field` collection: appended and parked with this retention, and no collection
    /// is made.
    ParkLoss { retention_ms: u64 },
}

impl Engine {
    /// Whether a replicated document is history, gone with its collection,
    /// or to be applied, counting what is taken into `outcome`.
    fn judge_document(
        &self,
        memo: &mut Memo,
        entry: &OplogEntry,
        outcome: &mut SyncOutcome,
    ) -> Result<Judged> {
        let collection = self.memo_collection(memo, entry.collection)?;
        if self.is_history(memo, collection.as_deref(), entry.collection, entry.stamp)? {
            outcome.superseded += 1;
            return Ok(Judged::History);
        }

        let Some(collection) = collection else {
            // A Q7 loss record of a collection that is gone here is no fact that makes it again: at or below the
            // floor, or of a `document` name, it is history; above the floor of a `field` name it is parked with the row's `R`; with no row
            // the window stops; with the drop's rows still to be purged it is left untaken.
            if entry.kind.is_loss_record() {
                match self.judge_a_loss_record_of_a_gone_name(entry)? {
                    crate::remake::GoneLoss::Parks { retention_ms } => {
                        return Ok(Judged::ParkLoss { retention_ms });
                    }
                    crate::remake::GoneLoss::Stops => {
                        if self.answered_name_swapped(entry) {
                            outcome.superseded += 1;
                            return Ok(Judged::History);
                        }
                        return Ok(Judged::Decided(Step::Unknown {
                            id: entry.collection,
                            name: None,
                            is_loss_record: true,
                        }));
                    }
                    crate::remake::GoneLoss::Purging(name) => {
                        return Ok(Judged::Decided(Step::PurgePending(name)));
                    }
                    crate::remake::GoneLoss::History => {
                        outcome.superseded += 1;
                        return Ok(Judged::History);
                    }
                    crate::remake::GoneLoss::Old => {}
                }
            }
            // **For a vector chunk a record under the id is a bound, not a
            // verdict (ADR-231).** At or below it the chunk is history, which
            // [`Self::is_history`] has answered. Above it, it can be of a later
            // life of the name whose shadow has not arrived yet, so it is left:
            // the batch stops before it, it is not witnessed, and the pull of
            // the shadow is planned, as for a collection with no record. Taken
            // as history, a member that came back from a backup passed its own
            // replayed vector rows, counted itself caught up, and ended without
            // them. The stop ends when the shadow arrives, or when a page from
            // a member that holds no life of it leaves it absent here and
            // names the entry: then it is history, with a record or with none.
            let chunk = crate::vector_source::is_a_chunk_entry(entry);
            if chunk && self.answered_by_a_page(entry) {
                outcome.superseded += 1;
                return Ok(Judged::History);
            }
            // Gone here, and a tombstone says so: history, whichever way the
            // stamps fall (ADR-148). [`Self::is_history`] turns away a write
            // from *before* a drop even when the collection was recreated;
            // this one covers the collection that is simply not here,
            // including the ordinary race in which a peer wrote into it
            // before hearing the drop. Waiting for that collection would be
            // waiting for something that is never coming, which is ADR-123's
            // case and must not stop the batch.
            //
            // Register-marked ids (buried identities, ended stages/recreations, and their vector shadows) were already
            // returned as `Judged::History` at any stamp — vector chunks included — by `Self::is_history` above.
            if !chunk && self.memo_dropped_at(memo, entry.collection)?.is_some() {
                outcome.superseded += 1;
                return Ok(Judged::History);
            }
            // No tombstone of its own, and the database's drop covers the write, for a member that holds the name's row (both
            // floors): history at once, with no fetch. Without the row a member cannot say the name was never swapped, and stops.
            if !entry.kind.is_loss_record()
                && self
                    .memo_gone_plan(memo, entry.collection)?
                    .is_history_by_the_database(entry.stamp.hlc)
            {
                outcome.superseded += 1;
                return Ok(Judged::History);
            }
            if self.answered_name_swapped(entry) {
                outcome.superseded += 1;
                return Ok(Judged::History);
            }
            return Ok(Judged::Decided(Step::Unknown {
                id: entry.collection,
                name: None,
                is_loss_record: false,
            }));
        };
        // A vector chunk made from what its parent's bound has ended is
        // history, whatever its own stamp says (ADR-231, `vector_source`).
        if let Some(body) = &entry.body
            && self.refuses_chunk_of_history(&collection, body)?
        {
            outcome.superseded += 1;
            return Ok(Judged::History);
        }
        Ok(Judged::Apply(collection))
    }
}

/// Extract a Rule 2 shadow fact from a document/delete oplog entry, if the entry reads as a vector
/// chunk, empty set, or chunk delete.
fn shadow_fact_of_entry(entry: &OplogEntry) -> Option<crate::remake::ShadowFact<'_>> {
    if !crate::vector_source::is_a_chunk_entry(entry) {
        return None;
    }
    match entry.kind {
        OpKind::Delete => Some(crate::remake::ShadowFact::Delete),
        OpKind::Insert | OpKind::Update | OpKind::Replace => {
            entry.body.as_deref().map(crate::remake::ShadowFact::Document)
        }
        _ => None,
    }
}

impl Engine {
    /// After a replicated creation or vector configuration: where it names a vector shadow that does not stand, and its
    /// stamp is covered by what ended the parent's life, the record that says so ([`Engine::record_a_shadow_refused_as_history`],
    /// which asks both and writes nothing otherwise). A body that does not read names nothing.
    fn record_a_refused_shadow_of(&self, entry: &OplogEntry) -> Result<()> {
        let Some(body) = &entry.body else {
            return Ok(());
        };
        let named = match entry.kind {
            OpKind::CreateCollection => {
                bson::deserialize_from_slice::<kimmy_core::CollectionCreate>(body)
                    .ok()
                    .filter(|target| kimmy_core::summary_meta::is_any_shadow(&target.name))
                    .map(|target| (target.db, target.name))
            }
            OpKind::ConfigureVectors => {
                bson::deserialize_from_slice::<kimmy_core::VectorSet>(body).ok().map(|target| {
                    (target.db, kimmy_core::vector_meta::shadow_name(&target.collection))
                })
            }
            OpKind::ConfigureSummaries => {
                bson::deserialize_from_slice::<kimmy_core::SummarySet>(body).ok().map(|target| {
                    (target.db, kimmy_core::summary_meta::shadow_name(&target.collection))
                })
            }
            _ => None,
        };
        match named {
            Some((db, shadow)) => {
                self.record_a_shadow_refused_as_history(&db, &shadow, entry.stamp.hlc)
            }
            None => Ok(()),
        }
    }

    /// The drop a definition change for a collection this node does not hold is
    /// judged against (`defines_a_later_life`): the later of the collection's own
    /// tombstone and its database's, since no life of the name can begin at or
    /// before a database tombstone (ADR-229) and the database's drop takes what a
    /// covered life made at or before it (ADR-236). With the collection's alone, a
    /// definition between the two stopped the batch for a life that can never
    /// come, and a sender that buried the collection itself answered the scoped
    /// page with the same lower tombstone for ever. `None` when the collection's
    /// own tombstone is absent: a collection this node has no record of.
    fn drop_a_definition_is_judged_by(&self, entry: &OplogEntry) -> Result<Option<Stamp>> {
        #[derive(serde::Deserialize)]
        struct Names {
            db: String,
        }
        let Some(own) = self.ended_at(entry.collection)? else {
            return Ok(None);
        };
        let database = match entry.body.as_deref().map(bson::deserialize_from_slice::<Names>) {
            Some(Ok(names)) => self.database_dropped_at(&names.db)?,
            _ => None,
        };
        Ok(Some(database.map_or(own, |database| database.max(own))))
    }

    /// Whether a scoped page has answered a stop at this definition of a collection
    /// absent here (`defines_a_later_life`): its sender held no life of the collection,
    /// the page left the collection absent here, and the sender's coverage names the
    /// definition (ADR-236 item 4). The sender processed the definition and holds no
    /// life it belongs to, so it is history there, and here, whichever member serves
    /// it. A member that buried the life because nothing stamped after the drop still
    /// stood (an index created and dropped again before the drop arrived), or a 0.49.x
    /// member that buried a life its database's drop covered, definitions and all,
    /// still serves the entry; without this the stop asked for the same tombstone on
    /// every round, and nothing past the entry, in any collection, reached this member
    /// by entries. A sender that holds a life this member refuses (older than the drop
    /// here) leaves the stop standing: it keeps that life, re-dated, once it hears the
    /// drop, and its page then brings it.
    pub(crate) fn answered_by_a_page(&self, entry: &OplogEntry) -> bool {
        self.answered_absent
            .lock()
            .get(&entry.collection)
            .is_some_and(|coverage| entry.stamp.hlc <= coverage.get(entry.stamp.origin()))
    }

    /// Record that a scoped page of `id` from a sender holding no life of it left the
    /// collection absent here, through the sender's `coverage` (`answered_by_a_page`).
    /// The pages add up: each names definitions its own sender processed.
    pub(crate) fn record_answered_absent(&self, id: CollectionId, coverage: &VersionVector) {
        self.answered_absent.lock().entry(id).or_default().merge(coverage);
    }

    /// Whether a scoped page has answered that `entry.collection` is a swapped identity whose
    /// sender's coverage covers `entry.stamp`. Read by the gone arm of `judge_document` before
    /// `Step::Unknown`. Never populated for stage or recreation physicals.
    pub(crate) fn answered_name_swapped(&self, entry: &OplogEntry) -> bool {
        self.answered_name_swapped
            .lock()
            .get(&entry.collection)
            .is_some_and(|coverage| entry.stamp.hlc <= coverage.get(entry.stamp.origin()))
    }

    /// Record that a scoped page of `id` answered that `id` is a swapped identity, through the
    /// sender's `coverage`.
    pub(crate) fn record_answered_name_swapped(&self, id: CollectionId, coverage: &VersionVector) {
        self.answered_name_swapped.lock().entry(id).or_default().merge(coverage);
    }

    /// One question of the events this member holds parked, for an apply with no window (ADR-148, amended). `anything` keeps
    /// whether any is held, so that while none is a long run of documents costs one read; the batch forgets it after each schema
    /// change.
    fn asks_the_parked(
        &self,
        anything: &mut Option<bool>,
        question: impl FnOnce(&redb::ReadTransaction) -> Result<bool>,
    ) -> Result<bool> {
        if *anything == Some(false) {
            return Ok(false);
        }
        let txn = self.db().begin_read()?;
        if anything.is_none() {
            let any = crate::register::anything_parked(&txn)?;
            *anything = Some(any);
            if !any {
                return Ok(false);
            }
        }
        question(&txn)
    }

    /// Process one replicated entry. Witnessing is the caller's job, so that
    /// no branch here can forget it.
    ///
    /// A document entry is written into `run`'s transaction, opening one if
    /// none is open; a schema change first commits the run, because the DDL
    /// path commits transactions of its own and redb has one writer.
    ///
    /// `fresh` is what [`FreshInsert::of`] said of the entry.
    fn apply_one<'e>(
        &'e self,
        entry: &OplogEntry,
        fresh: Option<FreshInsert>,
        position: crate::engine::Position,
        run: &mut Run<'e>,
        memo: &mut Memo,
        outcome: &mut SyncOutcome,
    ) -> Result<Step> {
        // A node's own observation of its data, a broken constraint or a
        // document filed unkeyed, is not a fact about the data; refuse it
        // even if a peer sends one.
        if entry.kind.is_local_observation() {
            return Ok(Step::Taken);
        }

        // Schema changes come first in stamp order, so a collection exists
        // by the time documents for it arrive. One ends the current run:
        // the documents before it must be durable before the DDL path opens
        // its own transactions, and the ones after it start a new run.
        if entry.kind.is_ddl() {
            self.commit_run(run)?;
            // Whatever the batch knew about collections may be wrong after
            // this, whether or not the change turns out to apply.
            *memo = Memo::default();
            // A definition stamped above the floor of a collection that is gone here makes it again from its row, after the
            // bound and before the change is applied to what then stands; a remake that meets the drop's rows still to be purged leaves the
            // entry untaken
            if kimmy_core::register_function::is_a_touch(entry.kind)
                && self.memo_gone_plan(memo, entry.collection)?.wants(Some(entry.stamp.hlc))
            {
                self.refuse_if_past_the_bound(&entry.stamp, None)?;
                if let Some(name) =
                    self.remake_for_an_entry(memo, entry.collection, entry.stamp.hlc)?
                {
                    return Ok(Step::PurgePending(name));
                }
            } else if matches!(entry.kind, OpKind::CreateIndex | OpKind::DropIndex)
                && self.memo_collection(memo, entry.collection)?.is_none()
                && self.memo_has_standing_parent_for_shadow(memo, entry.collection)?
            {
                self.refuse_if_past_the_bound(&entry.stamp, None)?;
                if let crate::remake::ShadowRemake::Purging { db, name, .. } = self
                    .remake_shadow_for_entry(
                        memo,
                        entry.collection,
                        entry.stamp.hlc,
                        crate::remake::ShadowFact::Definition,
                    )?
                {
                    return Ok(Step::PurgePending(format!("{db}.{name}")));
                }
            }
            let applied = self.apply_ddl(entry, position)?;
            self.record_a_refused_shadow_of(entry)?;
            match applied {
                DdlOutcome::Applied => outcome.ddl += 1,
                DdlOutcome::Held => outcome.ddl_held += 1,
                DdlOutcome::AppliedThenFailed(e) => {
                    outcome.ddl += 1;
                    return Err(e);
                }
                DdlOutcome::UnknownCollection(name) => {
                    // A tombstone makes this history when the change is not
                    // stamped after it (ADR-148): addressed to the incarnation
                    // that is gone, it cannot be applied by waiting, so it is
                    // ADR-123's case exactly — witnessed, counted, and not
                    // re-served. A collection this node has *no* record of
                    // may still arrive, and so may the life a definition
                    // stamped after the drop belongs to (`defines_a_later_life`):
                    // both stop the batch, and the scoped page (ADR-148) brings
                    // the life with its definitions. Until a page has answered
                    // it: a sender whose page held no life of the collection and
                    // whose coverage names the definition has none to bring, and
                    // the definition is history (`answered_by_a_page`).
                    match self.drop_a_definition_is_judged_by(entry)? {
                        Some(dropped)
                            if !defines_a_later_life(entry, dropped)
                                || self.answered_by_a_page(entry) =>
                        {
                            // History, and taken: the entry may be held here (a
                            // restore re-logged it, ADR-180, before the drop), and
                            // arriving in position it is released all the same.
                            // Not on the `Unknown` arm below: that entry is left,
                            // so it has not arrived.
                            self.release_ddl_mark_if_held(&entry.stamp, position)?;
                            outcome.superseded += 1;
                        }
                        _ => {
                            return Ok(Step::Unknown {
                                id: entry.collection,
                                name: Some(name),
                                is_loss_record: false,
                            });
                        }
                    }
                }
                DdlOutcome::Refused => run.refused.push(entry.stamp),
                DdlOutcome::Declined => {
                    outcome.ddl_declined += 1;
                    outcome.refused_at.push(entry.stamp);
                }
                // Deliberately uncounted: see `DdlOutcome::DeclinedReplay`.
                DdlOutcome::DeclinedReplay => {}
                DdlOutcome::PurgePending(name) => return Ok(Step::PurgePending(name)),
                DdlOutcome::Overtaken(name) => return Ok(Step::Overtaken(name)),
                DdlOutcome::Parked => {
                    outcome.ddl += 1;
                    return Ok(Step::Held);
                }
                DdlOutcome::UnknownStage(stage_id, name) => {
                    // The wait is counted by origin (`kimmy_register_waiting_for_stage`): the stage's creation comes first on
                    // every route, so it ends with the next window that carries the creation.
                    self.count_register_waiting(&entry.stamp.origin());
                    return Ok(Step::Unknown {
                        id: stage_id,
                        name: Some(name),
                        is_loss_record: false,
                    });
                }
            }
            return Ok(Step::Taken);
        }

        // A swap's loss record (ADR-272) is a kind of its own: it merges into no document, it is not a schema change,
        // and it is not one of Q7's loss records, whose bytes are merge state. The bound is its first step, as it is
        // for a schema change: a stamp far ahead would move this member's clock when witnessed. Taken, it enters this
        // member's state by its position (`apply_out_loss_entry`), and it is served onward.
        if entry.kind.is_out_loss_record() {
            self.refuse_if_past_the_bound(&entry.stamp, None)?;
            self.commit_run(run)?;
            if let DdlOutcome::Applied = self.apply_out_loss_entry(entry, position)? {
                outcome.applied += 1;
            }
            return Ok(Step::Taken);
        }

        // A legacy `Collection` entry names nothing and cannot be acted on. A loss record goes on: it is
        // judged by its collection as a document is, and relayed (kept in the oplog, written to no document)
        // by `apply_remote_in_txn`.
        if !entry.kind.is_document() && !entry.kind.is_loss_record() {
            return Ok(Step::Taken);
        }

        // U1 (decision 14, ruling (c)): the bound is read for every document entry BEFORE it is judged. The two history answers of
        // `judge_document` (superseded by a drop, gone with its collection) return `Taken` with nothing written, and a taken entry is
        // witnessed into the batch's vector: the logical clock has no clamp, so an entry a day ahead for a collection this member
        // holds only a tombstone for was witnessed durably and dragged the clock at the next open. The bound inside
        // `apply_remote_in_txn` is never reached on those paths.
        self.refuse_entry_past_the_bound(entry, fresh.as_ref())?;
        // A document or a delete stamped above the floor of a collection that is gone here makes it again from its row, before it
        // is judged: the run is committed first, as for a schema change, since the remake takes the writer. A Q7 loss record does not (it is
        // parked by its own rule), and one that meets the drop's rows still to be purged is left untaken.
        if kimmy_core::register_function::is_a_touch(entry.kind)
            && self.memo_collection(memo, entry.collection)?.is_none()
        {
            if self.memo_gone_plan(memo, entry.collection)?.wants(Some(entry.stamp.hlc)) {
                self.commit_run(run)?;
                if let Some(name) =
                    self.remake_for_an_entry(memo, entry.collection, entry.stamp.hlc)?
                {
                    return Ok(Step::PurgePending(name));
                }
            } else if let Some(fact) = shadow_fact_of_entry(entry)
                && self.memo_has_standing_parent_for_shadow(memo, entry.collection)?
            {
                self.commit_run(run)?;
                match self.remake_shadow_for_entry(memo, entry.collection, entry.stamp.hlc, fact)? {
                    crate::remake::ShadowRemake::Purging { db, name, .. } => {
                        return Ok(Step::PurgePending(format!("{db}.{name}")));
                    }
                    crate::remake::ShadowRemake::History => {
                        outcome.superseded += 1;
                        return self.history_answer(run, memo, entry, position);
                    }
                    crate::remake::ShadowRemake::Made(_)
                    | crate::remake::ShadowRemake::Held
                    | crate::remake::ShadowRemake::Unwanted => {}
                }
            }
        }
        let collection = match self.judge_document(memo, entry, outcome)? {
            Judged::Decided(step) => return Ok(step),
            Judged::History => return self.history_answer(run, memo, entry, position),
            Judged::ParkLoss { retention_ms } => {
                return self.park_a_loss_record(run, memo, entry, position, retention_ms, outcome);
            }
            Judged::Apply(collection) => collection,
        };

        // The judgement above is made before the writer, for the first
        // document of a run, and a drop, or a drop and a recreation, can land
        // between it and the run's transaction. A tombstone and a floor only
        // move forward, so an answer of *history* stays true and needs no
        // writer: a window wholly superseded takes none. An answer of *apply*
        // can go stale, so it is judged again once the transaction is open,
        // from a memo cleared with it; applied on the stale answer, the
        // document landed in the buried collection, or below the floor of
        // the one recreated after it.
        let collection = if run.txn.is_none() {
            // Inside the guard, not before it. The competitor runs on this
            // thread, and `begin_write` takes `writer_gate` with no budget
            // outside a task-local scope, so reaching this with the run's
            // transaction already open would be an unbounded self-deadlock
            // rather than a bounded `WriterBusy`. Today `HOOK` is single-shot
            // and is consumed at the first applying document, where `run.txn`
            // is always `None`; placing it here makes that structural instead
            // of incidental.
            #[cfg(test)]
            race_hooks::reach(race_hooks::Race::DocumentRun);
            self.run_txn(run)?;
            *memo = Memo::default();
            match self.judge_document(memo, entry, outcome)? {
                Judged::Decided(step) => {
                    #[cfg(test)]
                    race_hooks::absorbed(race_hooks::Race::DocumentRun);
                    return Ok(step);
                }
                Judged::History => {
                    #[cfg(test)]
                    race_hooks::absorbed(race_hooks::Race::DocumentRun);
                    return self.history_answer(run, memo, entry, position);
                }
                Judged::ParkLoss { retention_ms } => {
                    #[cfg(test)]
                    race_hooks::absorbed(race_hooks::Race::DocumentRun);
                    return self.park_a_loss_record(
                        run,
                        memo,
                        entry,
                        position,
                        retention_ms,
                        outcome,
                    );
                }
                Judged::Apply(current) => {
                    #[cfg(test)]
                    if *current != *collection {
                        race_hooks::absorbed(race_hooks::Race::DocumentRun);
                    }
                    current
                }
            }
        } else {
            collection
        };
        self.run_txn(run)?;
        let Run { txn: Some(txn), pending, released, .. } = run else {
            unreachable!("opened just above");
        };
        let was_held = ReplicatedTables::within(txn, |tables| {
            self.apply_to_run(tables, pending, collection, entry, fresh, position, outcome)
        })?;
        *released += u64::from(was_held);
        Ok(Step::Taken)
    }

    /// Apply one document entry, or one loss record, of the collection that stands here into the run's transaction,
    /// keeping for the commit what waits for it. `fresh` is what [`FreshInsert::of`] said of the entry. -> whether a held
    /// mark was released, for the commit to count.
    #[allow(clippy::too_many_arguments)]
    fn apply_to_run(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        pending: &mut Vec<Pending>,
        collection: Arc<CollectionMeta>,
        entry: &OplogEntry,
        fresh: Option<FreshInsert>,
        position: crate::engine::Position,
        outcome: &mut SyncOutcome,
    ) -> Result<bool> {
        Ok(match self.apply_remote_over(tables, &collection, entry, fresh, position)? {
            RemoteApplied::Applied { id, violations, unkeyed, released } => {
                // decision 8's evaluation of a write applied to a physical that a register event superseded here, which is not buried yet
                self.judge_late_write_over(tables, entry)?;
                outcome.applied += 1;
                pending.push(Pending { collection, entry: entry.clone(), id, violations, unkeyed });
                released
            }
            // `Superseded`: nothing was written, so the run's transaction is exactly as it
            // was — save a held mark released — and the next entry carries on
            // in it.
            //
            // `Written`: the state stored for the document moved and the document did not: the row is in the run's
            // transaction, which commits whole (`commit_run`), so a window needs no more than it counted
            // before (a superseded entry).
            //
            // `Refused`: a vector row refused and named: written into the run's transaction, which commits whole.
            RemoteApplied::Superseded { released }
            | RemoteApplied::Written { released }
            | RemoteApplied::Refused { released } => {
                outcome.superseded += 1;
                released
            }
        })
    }

    /// Keep in the log, marked as never applied, an entry judged history ([`Self::history_answer`]). -> whether a held
    /// mark was released, for the commit to count.
    fn keep_history(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<bool> {
        let kept = crate::engine::keep_unapplied(tables, entry, position)?;
        // decision 8's evaluation of a write that is history here: late, it is reported
        self.judge_late_write_over(tables, entry)?;
        if kept.appended {
            self.witness(&entry.stamp);
        }
        Ok(kept.released)
    }

    /// [`Self::judge_late_write_in`] between two entries of a run: what it reads and mints for a late write it takes from
    /// the transaction, so the tables are closed for one, and for no other.
    fn judge_late_write_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        entry: &OplogEntry,
    ) -> Result<()> {
        if tables.is_judged_late(entry.collection)? {
            tables.close()?;
            self.judge_late_write_in(tables.txn(), entry)?;
        }
        Ok(())
    }

    /// A loss record above the floor of a gone `field` collection, appended and parked in the run's transaction. When this
    /// opens that transaction the batch's memo is forgotten, as wherever a run's transaction opens ([`Memo`]): what is judged after
    /// this is judged under the writer.
    fn park_a_loss_record<'e>(
        &'e self,
        run: &mut Run<'e>,
        memo: &mut Memo,
        entry: &OplogEntry,
        position: crate::engine::Position,
        retention_ms: u64,
        outcome: &mut SyncOutcome,
    ) -> Result<Step> {
        if run.txn.is_none() {
            #[cfg(test)]
            race_hooks::reach(race_hooks::Race::ParkRun);
            self.run_txn(run)?;
            *memo = Memo::default();
        }
        let txn = self.run_txn(run)?;
        match self.park_a_loss_record_of_a_gone_collection(txn, entry, position, retention_ms)? {
            // nothing is applied to any document: counted as the loss records a document row takes are (`Written` is a superseded entry)
            crate::docs::RemoteApplied::Applied { released, .. }
            | crate::docs::RemoteApplied::Written { released }
            | crate::docs::RemoteApplied::Refused { released }
            | crate::docs::RemoteApplied::Superseded { released } => {
                outcome.superseded += 1;
                run.released += u64::from(released);
            }
        }
        Ok(Step::Taken)
    }

    /// What becomes of a document entry or a loss record judged history (ADR-272). It is taken: witnessed, and not applied to any
    /// document. **Decision 8's evaluation of an entry that lost to a register event belongs here**, at the one place a history answer
    /// ends, so that no route to `Taken` can skip it. **And here the log keeps it, marked as never applied**
    /// ([`crate::engine::keep_unapplied`]): this member's vectors come to cover it, so a member behind this one must be able to take it
    /// from here and judge it by what it holds itself. An entry the log already holds under a held mark has the mark released, as a
    /// superseded entry in a contiguous window does (ADR-169).
    ///
    /// **The writer is taken only when there is something to write**, so history the log already holds still takes none. When this
    /// takes it, the batch's memo is forgotten, as wherever a run's transaction opens ([`Memo`]): what is judged after this is judged
    /// under the writer. The answer itself needs no second judgement, because what makes an entry history only moves forward.
    fn history_answer<'e>(
        &'e self,
        run: &mut Run<'e>,
        memo: &mut Memo,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<Step> {
        if run.txn.is_none() {
            if !crate::engine::keeping_would_write(&self.db().begin_read()?, entry, position)? {
                return Ok(Step::Taken);
            }
            #[cfg(test)]
            race_hooks::reach(race_hooks::Race::HistoryRun);
            self.run_txn(run)?;
            *memo = Memo::default();
        }
        let txn = self.run_txn(run)?;
        let released =
            ReplicatedTables::within(txn, |tables| self.keep_history(tables, entry, position))?;
        run.released += u64::from(released);
        Ok(Step::Taken)
    }

    /// The validator a `CreateCollection` entry carries, for a collection this node
    /// found standing when it met the entry: applied as a `ConfigureValidator` at the
    /// entry's stamp would be, so a validator already held at that stamp or a later one
    /// stands (ADR-257). Done, or with nothing to do, it answers what the creation was
    /// judged by, which its append is held to (`standing` where the entry carries no
    /// validator, the setter's row where it does); otherwise what the entry's outcome
    /// is. A collection gone from under the setter is not history: the creation may be
    /// newer than the drop that took it, so it is overtaken and judged again.
    fn validator_of_a_creation(
        &self,
        target: &kimmy_core::CollectionCreate,
        entry: &OplogEntry,
        standing: Option<CollectionMeta>,
    ) -> Result<std::result::Result<JudgedStanding, DdlOutcome>> {
        let name = format!("{}.{}", target.db, target.name);
        let Some(spec) = &target.validator else {
            return Ok(Ok(JudgedStanding { name, row: standing }));
        };
        #[cfg(test)]
        if self.refuse_the_next_adopted_validator.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Ok(Err(DdlOutcome::Refused));
        }
        // A stage's validator keeps its target's stamp, which its creation carries, on this route too: a creation met again
        // over the stage it made (or over the stage a page made) leaves the validator's stamp where it was
        let at = target.validator_changed.unwrap_or(entry.stamp);
        // Judged by the entries route's rule, the name's logical drop included, though a page spares a stage no binding names it: a
        // stage that stands already holds this validator at this stamp from its creation, so the drop has nothing here to refuse,
        // and once the stage is served its definition floor refuses first.
        let applied = settle(self.set_validator_inner(
            &target.db,
            &target.name,
            Some(spec.clone()),
            crate::validator::Validated::FromCreation(at),
            &|standing| self.definition_of_an_ended_life(standing, at),
        ))?;
        Ok(match applied {
            Ddl::Applied(row) => Ok(JudgedStanding { name, row: Some(row) }),
            Ddl::Gone => Err(DdlOutcome::Overtaken(name)),
            Ddl::Refused(reason) => {
                warn!(
                    db = %target.db,
                    collection = %target.name,
                    reason = %reason,
                    "skipped a replicated validator this node cannot apply; the divergence is \
                     counted in kimmy_sync_ddl_refused_total"
                );
                Err(DdlOutcome::Refused)
            }
            Ddl::PurgePending(name) => Err(DdlOutcome::PurgePending(name)),
        })
    }

    /// Whether the entry of a creation judged by a collection found standing may still be appended, asked in the writer
    /// that appends it: the row it was judged by is unchanged there, or a drop at or after the creation is recorded, which
    /// makes it history whatever stands. An append is final, since the entry is witnessed with it and not offered again.
    ///
    /// Unchanged, and not only "a collection of the name stands": the name can be dropped and made again in between, and
    /// what stands then was never judged. The collection's tombstone alone is read: every drop of a database buries each
    /// collection under a tombstone of its own. Between the database's record and a collection's burial, a creation whose
    /// row has changed is stopped and judged on a later delivery; one whose row is unchanged is appended, and the drop's
    /// burial of that collection then keeps or ends the life by its own rule.
    fn creation_may_still_be_appended(
        txn: &crate::capture::Txn,
        entry: &OplogEntry,
        judged: &JudgedStanding,
    ) -> Result<bool> {
        if let Some(row) = &judged.row
            && Self::definition_is(txn, row)?
        {
            return Ok(true);
        }
        if crate::ended_marks::register_mark_present(txn, entry.collection)? {
            return Ok(true);
        }
        if let Some(body) = entry.body.as_deref()
            && let Ok(create) = bson::deserialize_from_slice::<kimmy_core::CollectionCreate>(body)
            && Self::is_compacted_buried_in_write(txn, &create.db, &create.name, entry.collection)?
        {
            return Ok(true);
        }
        let Some(held) = crate::ended_marks::ended_at(txn, entry.collection)? else {
            return Ok(false);
        };
        Ok(creation_is_history(entry.stamp.hlc, held.hlc))
    }

    /// Apply a replicated schema change.
    ///
    /// Every arm is idempotent, because a peer resending an overlapping range
    /// is the normal case rather than an error. Idempotency is expressed as
    /// "is the world already like this?" rather than "have I seen this entry?"
    /// — the second would need per-entry bookkeeping that the oplog already
    /// provides, and would be wrong after a rebuild.
    ///
    /// The originating entry is appended either way, so this node's version
    /// vector advances and further peers learn of the change from it. That is
    /// the same rule `apply_remote` follows for documents.
    ///
    /// Commits transactions of its own — the collection, index and vector
    /// `_inner` functions each do — which is why a batch's document run is
    /// committed before one of these is applied (ADR-119).
    ///
    /// Returns what became of the change. `UnknownCollection` means it named
    /// a collection this node no longer has, which is history rather than an
    /// error; `Refused` means this node's current state cannot take the
    /// definition, which is a divergence to count rather than a round to fail
    /// — see [`settle`] for both. Neither appends the originating entry.
    pub(crate) fn apply_ddl(
        &self,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<DdlOutcome> {
        // A schema change is refused until due when its stamp is more than `max_clock_skew_secs` ahead of
        // this member's physical clock, whatever the collection's merge policy and before anything is
        // written (the frame check, as for a `field` entry): a drop stamped far ahead is the floor of the
        // collection on every member that takes it, kills the name until the clock passes it and moves the
        // member's own clock to it, and a creation stamped far ahead outlives every honest drop. The entry
        // is not witnessed and the window ends at it (`apply_batch_run` turns the error into the stop).
        self.refuse_if_past_the_bound(&entry.stamp, None)?;
        // To the end: the change and its entry are two commits.
        let _applying = self.applying_change(entry.kind);
        let Some(body) = &entry.body else {
            // A legacy `Collection` entry, which names nothing.
            return Ok(DdlOutcome::Applied);
        };

        // Tombstones the entry's own append writes in its commit (the drop arm's).
        let mut recorded_with_the_append: Vec<(CollectionId, Stamp)> = Vec::new();
        // What a register event does in the transaction of its own append.
        let mut register: Option<RegisterApply> = None;
        // What a creation that found its collection standing was judged by: its append is held to it.
        let mut judged: Option<JudgedStanding> = None;
        match entry.kind {
            OpKind::CreateCollection => {
                let target: kimmy_core::CollectionCreate = bson::deserialize_from_slice(body)?;

                // The name a database's drop is filed under is no collection
                // (ADR-229): a client cannot create it, and a peer that sends
                // its creation is wrong, not early.
                if target.name == kimmy_core::DATABASE_DROP_NAME {
                    warn!(
                        db = %target.db,
                        "ignored the creation of the reserved name a database's drop is filed under"
                    );
                    return Ok(DdlOutcome::Applied);
                }

                // A name the swap reserves (ADR-272) is made by the swap alone: a stage's creation carries the stage's information and a
                // recreation's name carries the stamp of its event, and a client cannot make either. One that arrives with neither is from
                // a member whose own check was bypassed, and would stand as a hidden collection the register knows nothing of (a backup
                // refuses it as damaged). Refused where it arrives, loudly, and what follows it in the window goes on.
                if self.refuse_a_reserved_name_of_no_swap(
                    &target.db,
                    &target.name,
                    target.stage.is_some(),
                    "a replicated creation",
                ) {
                    return Ok(DdlOutcome::Refused);
                }

                // The creation is SEEN, whatever becomes of it below (history under a drop, adopted by a collection standing, made): its
                // base options are kept for the name's id when they rise, with the creation's own `Hlc`, the entry's stamp. One
                // helper for every route, so the definition and the row cannot hold different creations' options.
                let seen = crate::register::BaseOptions::of_creation(
                    &target.db,
                    &target.name,
                    entry.stamp.hlc,
                    target.merge_policy,
                    target.join_retention_ms,
                    target.loss_limits,
                    target.stage,
                    target.append_only,
                );
                seen.warn_if_asked_options_are_not_kept(
                    "entries",
                    target.merge_policy,
                    target.join_retention_ms,
                    target.loss_limits,
                    target.append_only,
                );
                self.note_creation_seen(&seen)?;
                // The definition follows the row, compared every time a creation is seen (a standing life adopts here, from a creation judged
                // history too), after the row has committed on its own.
                #[cfg(test)]
                race_hooks::reach(race_hooks::Race::OptionsRowCommitted);
                self.follow_the_options_row(&target.db, &target.name)?;

                let is_hidden_physical = target.stage.is_some()
                    || kimmy_core::logical_of_recreation(&target.name).is_some();
                let recreation_apply = || -> Result<Option<RegisterApply>> {
                    let Some(logical) = kimmy_core::logical_of_recreation(&target.name) else {
                        return Ok(None);
                    };
                    let mode = match position {
                        crate::engine::Position::InWindow(_) => RegisterMode::Effect,
                        crate::engine::Position::Raise => RegisterMode::Park,
                        crate::engine::Position::Hold => {
                            return Err(crate::StorageError::Corrupt(
                                "a recreate reached a route that holds its entry out of position"
                                    .into(),
                            ));
                        }
                    };
                    Ok(Some(RegisterApply {
                        db: target.db.clone(),
                        logical: logical.to_string(),
                        event: Some(kimmy_core::RegisterEvent::Create {
                            physical: target.name.clone(),
                        }),
                        mode,
                    }))
                };

                // A creation older than the drop that removed it, or of an id already ended by the register, is history,
                // not an instruction. Without this a peer partitioned across the drop would recreate the collection on
                // rejoining. A tie on the `Hlc` is the drop's (`creation_is_history`, ADR-236).
                let compacted_buried =
                    self.is_compacted_buried(&target.db, &target.name, entry.collection)?;
                let ended_as_history = compacted_buried
                    || match self.floor_of_id(entry.collection)? {
                        Some(crate::ended_marks::Floor::Ended) => true,
                        Some(crate::ended_marks::Floor::At(hlc)) => {
                            creation_is_history(entry.stamp.hlc, hlc)
                        }
                        None => false,
                    };
                if ended_as_history {
                    debug!(
                        db = %target.db,
                        collection = %target.name,
                        "ignored a creation older than the drop or register event that ended it"
                    );
                    let reg = if compacted_buried { None } else { recreation_apply()? };
                    return self.append_replicated_ddl_recording(
                        entry,
                        &[],
                        position,
                        reg.as_ref(),
                        None,
                    );
                }
                // And older than the drop of its database (ADR-229): the
                // collection is history here, and so are its documents, which
                // name it by an id this node can only judge by a tombstone.
                if self.database_refusal(&target.db, entry.stamp.hlc)?.is_some() {
                    if !is_hidden_physical {
                        self.record_database_refusal(&target.db, &target.name, entry.stamp.hlc)?;
                    }
                    debug!(
                        db = %target.db,
                        collection = %target.name,
                        "ignored a creation older than the drop of its database"
                    );
                    let reg = recreation_apply()?;
                    return self.append_replicated_ddl_recording(
                        entry,
                        &[],
                        position,
                        reg.as_ref(),
                        None,
                    );
                }

                match self.get_collection(&target.db, &target.name) {
                    // Held already: by this entry applied before, or by another creation
                    // of the name. The validator it carries is then a change like a
                    // `ConfigureValidator`'s, last writer winning on the stamp.
                    Ok(found) => {
                        // The policy, `R` and `K` of a name are fixed by the later creation, on every member, whichever arrives first, and
                        // the definition follows the options row (`follow_the_options_row`, called above, where the creation is seen): a
                        // creation of a name that carries another `R` than the one held is no inconsistency of its sender, since the row
                        // orders them, and a shadow's creation that carries one is judged through the forcing the row already applies.
                        match self.validator_of_a_creation(&target, entry, Some(found))? {
                            Ok(by) => judged = Some(by),
                            Err(outcome) => return Ok(outcome),
                        }
                    }
                    Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                        ..
                    })) => {
                        // A vector shadow creation whose parent is already disabled at or above
                        // this stamp under a finite drop floor is superseded under Rule 2: if a
                        // later configuration wins LWW, `configure_vectors_inner` creates the
                        // shadow; if a post-floor chunk/delete/index arrives, `remake_shadow`
                        // remakes it.
                        if kimmy_core::vector_meta::is_shadow(&target.name)
                            && self.shadow_superseded_by_disable(
                                &target.db,
                                &target.name,
                                entry.stamp.hlc,
                                &target.indexes,
                                None,
                            )?
                        {
                            debug!(
                                db = %target.db,
                                collection = %target.name,
                                "ignored a vector shadow creation superseded by a newer disable under a drop floor"
                            );
                            return self.append_replicated_ddl_recording(
                                entry,
                                &[],
                                position,
                                None,
                                None,
                            );
                        }
                        #[cfg(test)]
                        race_hooks::reach(race_hooks::Race::ReplicatedCreate);
                        // The tombstone rule above, judged again under the
                        // writer: a drop can land between that check and here.
                        // A validator the entry carries is written with the
                        // collection, in the one transaction (ADR-257).
                        match self.create_collection_marked(
                            &target.db,
                            &target.name,
                            false,
                            Some(entry.stamp.hlc),
                            &|dropped_at| creation_is_history(entry.stamp.hlc, dropped_at.hlc),
                            None,
                            None,
                            // A stage's validator keeps its target's stamp, which its creation carries; any other creation's
                            // validator is stamped by the creation
                            target.validator.as_ref().map(|spec| {
                                (spec, Some(target.validator_changed.unwrap_or(entry.stamp)))
                            }),
                            target.merge_policy,
                            target.join_retention_ms,
                            target.loss_limits,
                            target.stage.map(|info| crate::engine::StageArg {
                                info,
                                created: Some(entry.stamp),
                                indexes: target.indexes.clone(),
                            }),
                            target.append_only,
                        ) {
                            Ok(Some(_)) => {
                                debug!(db = %target.db, collection = %target.name, "created a replicated collection");
                                // Made from this creation's own options: the row may hold a later creation's, seen and not applied (a stop
                                // after its row committed), and the definition follows the row.
                                self.follow_the_options_row(&target.db, &target.name)?;
                                // A drop of the name in effect here can hide the collection just made (ADR-272, decision 5):
                                // counted and warned of, where the members that serve it cannot see it.
                                self.report_a_creation_the_register_hides(
                                    &target.db,
                                    &target.name,
                                    entry.stamp.hlc,
                                    "a replicated creation",
                                );
                            }
                            Ok(None) => {
                                #[cfg(test)]
                                race_hooks::absorbed(race_hooks::Race::ReplicatedCreate);
                                // A database's drop that landed while this applied
                                // (ADR-229) leaves the collection's own tombstone
                                // here, as it does where it was seen first.
                                if !is_hidden_physical {
                                    self.record_database_refusal(
                                        &target.db,
                                        &target.name,
                                        entry.stamp.hlc,
                                    )?;
                                }
                                debug!(
                                    db = %target.db,
                                    collection = %target.name,
                                    "ignored a creation older than a drop that landed while it applied"
                                );
                            }
                            // The check above is not made under the writer, so a
                            // collection of this name can be created between it
                            // and the create: by another apply of this entry (a
                            // peer's push against this node's own pull, or two
                            // members' pushes), or by any other creation of the
                            // name, a local client's or a snapshot restore's.
                            // Found here, it is the case the check already
                            // treats as applied, and by the same name-only rule:
                            // whichever creation stands, the name is held.
                            // Refused, it failed the whole batch: a push
                            // answered with a closed connection and reported
                            // pending, and a pull lost its round to a backoff.
                            // A drop of an earlier life of this name still
                            // has rows here: the creation waits for the drop
                            // purger, and the batch stops at it (ADR-189).
                            Err(crate::StorageError::CollectionPurging { db, name, .. }) => {
                                return Ok(DdlOutcome::PurgePending(format!("{db}.{name}")));
                            }
                            Err(crate::StorageError::Core(
                                kimmy_core::Error::CollectionExists { .. },
                            )) => {
                                #[cfg(test)]
                                race_hooks::absorbed(race_hooks::Race::ReplicatedCreate);
                                debug!(
                                    db = %target.db,
                                    collection = %target.name,
                                    "a replicated collection was created by a concurrent apply"
                                );
                                // What stands was not made from this creation: its definition follows the options row, as the
                                // one this arm makes does, before the validator goes on it.
                                let standing =
                                    self.follow_the_options_row(&target.db, &target.name)?;
                                match self.validator_of_a_creation(&target, entry, standing)? {
                                    Ok(by) => judged = Some(by),
                                    Err(outcome) => return Ok(outcome),
                                }
                            }
                            Err(e) => return Err(e),
                        }
                    }
                    Err(e) => return Err(e),
                }
                // The creation of a recreation's physical is a register event too, a `Create` of the logical name it was made from
                // (decision 6; Q6.4 item 1c): in a window it takes effect and settles, with no window behind it it is information,
                // and the physical it made stays hidden until it is visible. The creation itself is applied as any is.
                // A stage's creation row is written in `append_replicated_ddl_recording`, which notes its logical name so the
                // commit's settle pass evaluates the register function for it.
                register = recreation_apply()?;
            }
            OpKind::DropCollection => {
                let target: kimmy_core::CollectionRef = bson::deserialize_from_slice(body)?;
                // A database's drop (ADR-229): in position it records its tombstone (settling every swapped name in the database)
                // and buries every plain collection it covers. Out of position (`Raise` or `Hold`), it is parked for any swapped
                // name in the database (never refused), while plain collections in the database are buried at once.
                if target.name == kimmy_core::DATABASE_DROP_NAME {
                    return match position {
                        crate::engine::Position::InWindow(_) => {
                            self.apply_positioned_database_drop(&target.db, entry, position)
                        }
                        crate::engine::Position::Raise | crate::engine::Position::Hold => {
                            self.apply_unpositioned_database_drop(&target.db, entry, position)
                        }
                    };
                }
                // The drop of a name that was swapped is a register event, a logical drop (decision 6; Q6.4 item 1b): in a
                // window it takes effect and buries what the name serves, whichever physical that is, in the same
                // transaction; ahead of its position it is information, and a held entry is refused by name, as a binding
                // is. Judged by the old rule (the identity is already buried, so the drop finds no collection of that name)
                // the bound successor would survive the drop on a member that made the binding visible and the identity
                // would go on one that did not.
                if self.drop_is_a_logical_drop(&target, entry)? {
                    let mode = match position {
                        crate::engine::Position::InWindow(_) => RegisterMode::Effect,
                        crate::engine::Position::Raise => RegisterMode::Park,
                        crate::engine::Position::Hold => {
                            return Err(crate::StorageError::Corrupt(
                                "a swapped name's drop reached a route that holds its entry out of position".into(),
                            ));
                        }
                    };
                    let apply = RegisterApply {
                        db: target.db,
                        logical: target.name,
                        event: Some(kimmy_core::RegisterEvent::LogicalDrop),
                        mode,
                    };
                    return self.append_replicated_ddl_recording(
                        entry,
                        &[],
                        position,
                        Some(&apply),
                        None,
                    );
                }
                // A drop is the one arm that destroys state, so it is the one
                // arm that has to know *which* incarnation it was aimed at. A
                // recreated collection derives the same id as the one that was
                // dropped, and overlapping ranges are re-delivered as a matter
                // of course — so a drop from the previous life arrives again
                // after the recreation, resolves to the current collection,
                // and without this check empties it. Seen on a three-member
                // cluster on 2026-08-28: one member left with 211 of 361
                // documents, every member missing vectors, lag 0 throughout.
                //
                // Which incarnation it is aimed at is
                // `aims_at_a_previous_incarnation`, which the snapshot route
                // asks the same question of.
                match self.get_collection(&target.db, &target.name) {
                    Ok(current) => {
                        if aims_at_a_previous_incarnation(&current, entry.stamp.hlc) {
                            debug!(
                                db = %target.db,
                                collection = %target.name,
                                "ignored a drop older than the collection's current incarnation"
                            );
                            // The tombstone is still worth remembering (it never
                            // moves backwards), so a straggling pre-drop write
                            // is superseded here as it would be anywhere else.
                            self.record_ids_at(
                                &crate::vector_source::ids_a_drop_is_recorded_under(
                                    &target.db,
                                    &target.name,
                                    entry.collection,
                                ),
                                entry.stamp,
                                crate::ended_marks::Cause::Drop,
                                Some((&target.db, &target.name)),
                            )?;
                            // And what the life standing here took in of the one
                            // that drop ended, before the drop was known (ADR-231).
                            self.sweep_after_an_ignored_drop(&current, entry.stamp)?;
                            // Held and served onward like an applied drop (ADR-236).
                            // Every receiver judges the entry for itself, so relaying
                            // it is harmless.
                            return self.append_replicated_ddl(entry, position);
                        }
                    }
                    Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                        ..
                    })) => {}
                    Err(e) => return Err(e),
                }
                // The originating stamp, not a local one: the tombstone has to
                // sort before any recreation that legitimately followed the
                // drop, or the name becomes unusable on this node forever.
                let dependent_shadows: Vec<(String, bool)> =
                    kimmy_core::summary_meta::dependent_shadow_names(&target.name)
                        .into_iter()
                        .map(|s| {
                            let held = self.get_collection(&target.db, &s).is_ok();
                            (s, held)
                        })
                        .collect();
                let buried = matches!(
                    self.drop_keeping_later_writes_as(
                        &target.db,
                        &target.name,
                        entry.stamp,
                        &|| self.check_walk(crate::WalkScope::Background),
                        crate::database_tombstone::Notify::Each,
                        crate::ended_marks::Cause::Drop,
                    )?,
                    crate::late_drop::Dropped::Buried(true)
                );
                let mut ids = vec![entry.collection];
                for (shadow_name, held) in dependent_shadows {
                    if !(buried && held) {
                        ids.push(CollectionId::derive(&target.db, &shadow_name));
                    }
                }
                // Written with the entry's append, in its commit, and not in
                // one of their own: the same tombstones at the same stamp, one
                // fsync less per drop. A database's sweep has usually buried
                // the collection already, and then this is all the work a
                // per-collection drop entry costs.
                recorded_with_the_append = ids.into_iter().map(|id| (id, entry.stamp)).collect();
            }
            OpKind::CreateIndex => {
                let target: kimmy_core::IndexCreate = bson::deserialize_from_slice(body)?;
                // A schema change addressed to a hidden physical is refused on the name alone, as the arms below refuse theirs: a
                // stage's definitions ride in its creation entry (ADR-272), and honest traffic names the LOGICAL name (decision 15).
                if self.refuse_a_schema_change_of_a_hidden_physical(
                    &target.db,
                    &target.collection,
                    "a replicated index creation",
                ) {
                    return Ok(DdlOutcome::Refused);
                }
                match settle(self.apply_remote_index(&target, entry))? {
                    // Built or settled with its entry in the same commit, and
                    // witnessed and published already: nothing is left to
                    // append (ADR-180's addendum).
                    Ddl::Applied(RemoteIndex::Logged(Ok(()))) => return Ok(DdlOutcome::Applied),
                    Ddl::Applied(RemoteIndex::Logged(Err(e))) => {
                        return Ok(DdlOutcome::AppliedThenFailed(e));
                    }
                    // Already standing here: its entry is appended below, if
                    // this node does not already hold it.
                    Ddl::Applied(RemoteIndex::Standing) => {}
                    // History: older than the drop that removed the index, or
                    // than the definition this node holds under the same name.
                    // Counted as applied and *not* appended, exactly as a
                    // `CreateCollection` older than its drop is above — this
                    // node does not re-serve onward an entry it has decided
                    // is history. The drop's own entry, which is appended
                    // whether it was applied or ignored (ADR-236), is what
                    // carries the ordering to a third member; nothing is lost
                    // by withholding the create.
                    //
                    // The entry may still be held here, a restore having re-logged
                    // it (ADR-180) before the drop: arriving in position, it is
                    // released all the same.
                    Ddl::Applied(RemoteIndex::History) => {
                        self.release_ddl_mark_if_held(&entry.stamp, position)?;
                        return Ok(DdlOutcome::Applied);
                    }
                    // A swapped name that a logical drop has made absent keeps the definition in its post-drop row (rule 2: never an unknown
                    // collection, never a stop); anything else is the unknown collection it was.
                    Ddl::Gone => match self.definition_for_an_absent_swapped_name(
                        &target.db,
                        &target.collection,
                        crate::join::Definition::Index(&target.index),
                        entry.stamp,
                    )? {
                        crate::join::Absent::NotSwapped => {
                            return Ok(DdlOutcome::UnknownCollection(format!(
                                "{}.{}",
                                target.db, target.collection
                            )));
                        }
                        crate::join::Absent::History => {
                            self.release_ddl_mark_if_held(&entry.stamp, position)?;
                            return Ok(DdlOutcome::Applied);
                        }
                        // its entry is appended below, as for one that stands
                        crate::join::Absent::Written => {}
                    },
                    Ddl::Refused(reason) => {
                        // The operator's signal: this node now lacks an index
                        // its peers hold, and nothing will retry it. Once per
                        // delivery: the entry is witnessed, so it comes round
                        // again only if a window is re-served for some other
                        // reason, and then it is refused and warned again.
                        warn!(
                            db = %target.db,
                            collection = %target.collection,
                            index = %target.index.name,
                            reason = %reason,
                            "skipped a replicated index this node cannot build; the \
                             definition stands on its peers and the divergence is counted \
                             in kimmy_sync_ddl_refused_total"
                        );
                        // Remembered, so that the definition digest can say the
                        // difference is this refusal (a hint, never a mask). A
                        // failure here fails the batch: the entry is then not
                        // witnessed and is served again, never swallowed.
                        // under the id of the physical that refused it, which is the one whose burial clears it (the entry names the logical name)
                        let hinted = self
                            .definition_target(&target.db, &target.collection)
                            .map_or(entry.collection, |physical| physical.id);
                        self.note_refused_index(hinted, &target.index, entry.stamp)?;
                        return Ok(DdlOutcome::Refused);
                    }
                    Ddl::PurgePending(name) => return Ok(DdlOutcome::PurgePending(name)),
                }
            }
            OpKind::DropIndex => {
                let target: kimmy_core::IndexDrop = bson::deserialize_from_slice(body)?;
                // A schema change addressed to a hidden physical (a stage's or a recreation's name) is refused on the name alone, whether or not this
                // member holds it: honest traffic names the LOGICAL name (decision 15). Before any resolution, tombstone or settle.
                if self.refuse_a_schema_change_of_a_hidden_physical(
                    &target.db,
                    &target.collection,
                    "a replicated index drop",
                ) {
                    return Ok(DdlOutcome::Refused);
                }

                // A drop is the one arm that destroys state, so it is the one
                // arm that has to know *which* index it was aimed at — the
                // `DropCollection` arm's incarnation rule, one level down. An
                // index recreated under the same name derives the same id, and
                // overlapping windows are re-served as a matter of course, so
                // a drop from before the recreation arrives again after it and
                // removes an index nobody dropped. Observed on a three-member
                // cluster on 2026-09-03: a collection listed no indexes on any
                // member, though three stood on all three an hour earlier
                // (ADR-132).
                //
                // An index carrying no creation stamp cannot arbitrate, and
                // reads as older than the drop: the drop applies, which is
                // what ADR-123 left and what a caller reading the reference
                // before this expects.
                if let Ok(current) = self.definition_target(&target.db, &target.collection)
                    && let Some(index) = current.index(&target.index)
                    && index.created.is_some_and(|created| entry.stamp < created)
                {
                    // Info, not warn: a re-served window carries a drop past
                    // the recreation it preceded as a matter of course, and
                    // that is the rule doing its job. Counted all the same,
                    // because the other way to reach here is a drop from a
                    // member whose clock trailed the creator's, which leaves
                    // this member holding an index its peers have all
                    // dropped, and nothing else reports that (ADR-141). The
                    // escape hatch is a local drop on this member, which
                    // mints a stamp ahead of the creation.
                    // Which of the two it is, and this node can tell. A drop
                    // it applied when the drop was current left a tombstone at
                    // that stamp, so a tombstone at or above this entry's
                    // stamp means the drop is one this node has ALREADY
                    // recorded -- a re-served window carrying it past the
                    // recreation it preceded. That is the rule doing its job
                    // and it is not news.
                    //
                    // Without a tombstone that covers it, the drop is
                    // information this node has never had: a member whose
                    // clock trailed the creator's, leaving this member holding
                    // an index its peers have all dropped, which nothing else
                    // reports (ADR-141). That is what the counter is read as
                    // meaning, and counting the replay as well made it rise on
                    // a healthy cluster and sent whoever read the rise looking
                    // for a clock problem that was not there.
                    let index_id = kimmy_core::IndexMeta::derive_id(&target.index);
                    let already_recorded = self
                        .index_dropped_at(current.id, index_id)?
                        .is_some_and(|seen| seen >= entry.stamp);
                    if already_recorded {
                        debug!(
                            db = %target.db,
                            collection = %target.collection,
                            index = %target.index,
                            drop = ?entry.stamp,
                            created = ?index.created,
                            "a re-served window carried a drop past the recreation it \
                             preceded; already recorded here, so not counted"
                        );
                        return Ok(DdlOutcome::DeclinedReplay);
                    }
                    info!(
                        db = %target.db,
                        collection = %target.collection,
                        index = %target.index,
                        drop = ?entry.stamp,
                        created = ?index.created,
                        "declined a drop older than the index it names, and had not seen it \
                         before; counted in kimmy_sync_ddl_declined_total"
                    );
                    // Still remembered, exactly as the `DropCollection` arm
                    // remembers a superseded drop: a tombstone never moves
                    // backwards, and this one is older than the creation that
                    // beat it, so it cannot touch the index standing here.
                    // It is this node's record that the drop was seen, and a
                    // second line of defence against the earlier index of the
                    // name — the comparison above turns that replay away too,
                    // so removing this would not by itself let the earlier
                    // index back.
                    self.record_index_drop(current.id, index_id, entry.stamp)?;
                    return Ok(DdlOutcome::Declined);
                }

                #[cfg(test)]
                race_hooks::reach(race_hooks::Race::ReplicatedIndexDrop);
                let dropped = self.drop_index_inner(
                    &target.db,
                    &target.collection,
                    &target.index,
                    Some(entry.stamp),
                );
                match settle(dropped)? {
                    // The check above, judged again under the writer, found
                    // the index created after the drop in between: declined
                    // exactly as it would have been here.
                    Ddl::Applied(crate::index::Dropped { declined: Some(replay), .. }) => {
                        info!(
                            db = %target.db,
                            collection = %target.collection,
                            index = %target.index,
                            drop = ?entry.stamp,
                            replay,
                            "declined a drop older than an index created while it applied"
                        );
                        return Ok(if replay {
                            DdlOutcome::DeclinedReplay
                        } else {
                            DdlOutcome::Declined
                        });
                    }
                    Ddl::Applied(_) => {}
                    Ddl::Gone => {
                        match self.definition_for_an_absent_swapped_name(
                            &target.db,
                            &target.collection,
                            crate::join::Definition::DropIndex(&target.index),
                            entry.stamp,
                        )? {
                            crate::join::Absent::NotSwapped => {}
                            crate::join::Absent::History => {
                                self.release_ddl_mark_if_held(&entry.stamp, position)?;
                                return Ok(DdlOutcome::Applied);
                            }
                            // a swapped name that a logical drop made absent: the drop is in its post-drop row, its entry appended below
                            crate::join::Absent::Written => {
                                return self.append_replicated_ddl(entry, position);
                            }
                        }
                        // The collection is gone, and with it the index; the
                        // drop is history. The tombstone is still recorded,
                        // for the reason the `DropCollection` arm records
                        // its own on a node that never had the collection: a
                        // replay of the create — after the collection has
                        // itself been recreated, say — must find the index
                        // already history here. The id is derived from the
                        // name, which is all a drop carries (and no physical stands
                        // here to name another: the entry's id is the logical name's).
                        self.record_index_drop(
                            entry.collection,
                            kimmy_core::IndexMeta::derive_id(&target.index),
                            entry.stamp,
                        )?;
                        return Ok(DdlOutcome::UnknownCollection(format!(
                            "{}.{}",
                            target.db, target.collection
                        )));
                    }
                    Ddl::Refused(reason) => {
                        warn!(
                            db = %target.db,
                            collection = %target.collection,
                            index = %target.index,
                            reason = %reason,
                            "skipped a replicated index drop this node could not apply"
                        );
                        // The opposite shape: this member holds an index the peer
                        // dropped and could not drop.
                        self.note_refused_index_drop(
                            &target.db,
                            &target.collection,
                            &target.index,
                            entry.stamp,
                        )?;
                        return Ok(DdlOutcome::Refused);
                    }
                    Ddl::PurgePending(name) => return Ok(DdlOutcome::PurgePending(name)),
                }
            }
            OpKind::ConfigureVectors => {
                let target: kimmy_core::VectorSet = bson::deserialize_from_slice(body)?;
                // A schema change addressed to a hidden physical (a stage's or a recreation's name) is refused on the name alone, whether or not this
                // member holds it: honest traffic names the LOGICAL name (decision 15). Before any resolution, tombstone or settle.
                if self.refuse_a_schema_change_of_a_hidden_physical(
                    &target.db,
                    &target.collection,
                    "a replicated vector configuration",
                ) {
                    return Ok(DdlOutcome::Refused);
                }
                // A swapped name keeps no vector configuration in this release (decision 12, "swap wins"): once the identity is not the
                // physical the name answers from, the entry is history on every member, whatever order it met the swap in. Taken, counted
                // (once per delivery: it is consumed and not appended, so it can arrive again), warned, and no shadow is made. While the
                // identity still answers (a stage held, a binding only known ahead of its position) it is applied as it always was, so an
                // abandoned `$out` leaves the configuration where the client put it.
                if self.vector_entry_is_for_a_swapped_name(&target.db, &target.collection)? {
                    self.record_vector_config_discarded();
                    warn!(
                        db = %target.db,
                        collection = %target.collection,
                        configured = target.config.is_some(),
                        "discarded a replicated vector configuration: a replacing $out has swapped this name, and a swapped name keeps no \
                         vector configuration in this release; counted in kimmy_out_vector_config_discarded_total"
                    );
                    self.release_ddl_mark_if_held(&entry.stamp, position)?;
                    return Ok(DdlOutcome::Applied);
                }
                let refused_config = target.config.clone();
                let applied = match target.config {
                    Some(config) => settle(self.configure_vectors_inner(
                        &target.db,
                        &target.collection,
                        config,
                        crate::vectors::Configured::FromEntry(entry.stamp),
                        &|standing| self.definition_of_an_ended_life(standing, entry.stamp),
                    ))?
                    .map(|_| ()),
                    // Never `drop_vectors`: discarding a peer's stored
                    // vectors is not something a configuration change from
                    // elsewhere should decide.
                    None => settle(self.disable_vectors_inner(
                        &target.db,
                        &target.collection,
                        false,
                        crate::vectors::Configured::FromEntry(entry.stamp),
                        &|standing| self.definition_of_an_ended_life(standing, entry.stamp),
                    ))?
                    .map(|_| ()),
                };
                match applied {
                    Ddl::Applied(()) => {}
                    Ddl::Gone => {
                        return Ok(DdlOutcome::UnknownCollection(format!(
                            "{}.{}",
                            target.db, target.collection
                        )));
                    }
                    Ddl::Refused(reason) => {
                        warn!(
                            db = %target.db,
                            collection = %target.collection,
                            reason = %reason,
                            "skipped a replicated vector configuration this node cannot apply; \
                             the divergence is counted in kimmy_sync_ddl_refused_total"
                        );
                        self.note_refused_vector(
                            &target.db,
                            &target.collection,
                            refused_config.as_ref(),
                            entry.stamp,
                        )?;
                        return Ok(DdlOutcome::Refused);
                    }
                    Ddl::PurgePending(name) => return Ok(DdlOutcome::PurgePending(name)),
                }
            }
            OpKind::ConfigureSummaries => {
                let target: kimmy_core::SummarySet = bson::deserialize_from_slice(body)?;
                if self.refuse_a_schema_change_of_a_hidden_physical(
                    &target.db,
                    &target.collection,
                    "a replicated summary configuration",
                ) {
                    return Ok(DdlOutcome::Refused);
                }
                if self.vector_entry_is_for_a_swapped_name(&target.db, &target.collection)? {
                    warn!(
                        db = %target.db,
                        collection = %target.collection,
                        configured = target.config.is_some(),
                        "discarded a replicated summary configuration: a replacing $out has \
                         swapped this name, and a swapped name keeps no summary configuration"
                    );
                    self.release_ddl_mark_if_held(&entry.stamp, position)?;
                    return Ok(DdlOutcome::Applied);
                }
                let applied = match target.config {
                    Some(config) => settle(self.configure_summaries_inner(
                        &target.db,
                        &target.collection,
                        config,
                        crate::summaries::SummaryConfigured::FromEntry(entry.stamp),
                        &|standing| self.definition_of_an_ended_life(standing, entry.stamp),
                    ))?
                    .map(|_| ()),
                    None => settle(self.disable_summaries_inner(
                        &target.db,
                        &target.collection,
                        false,
                        crate::summaries::SummaryConfigured::FromEntry(entry.stamp),
                        &|standing| self.definition_of_an_ended_life(standing, entry.stamp),
                    ))?
                    .map(|_| ()),
                };
                match applied {
                    Ddl::Applied(()) => {}
                    Ddl::Gone => {
                        return Ok(DdlOutcome::UnknownCollection(format!(
                            "{}.{}",
                            target.db, target.collection
                        )));
                    }
                    Ddl::Refused(reason) => {
                        warn!(
                            db = %target.db,
                            collection = %target.collection,
                            reason = %reason,
                            "skipped a replicated summary configuration this node cannot apply; \
                             the divergence is counted in kimmy_sync_ddl_refused_total"
                        );
                        return Ok(DdlOutcome::Refused);
                    }
                    Ddl::PurgePending(name) => return Ok(DdlOutcome::PurgePending(name)),
                }
            }
            OpKind::ConfigureValidator => {
                let target: kimmy_core::ValidatorSet = bson::deserialize_from_slice(body)?;
                // A schema change addressed to a hidden physical (a stage's or a recreation's name) is refused on the name alone, whether or not this
                // member holds it: honest traffic names the LOGICAL name (decision 15). Before any resolution, tombstone or settle.
                if self.refuse_a_schema_change_of_a_hidden_physical(
                    &target.db,
                    &target.collection,
                    "a replicated validator",
                ) {
                    return Ok(DdlOutcome::Refused);
                }
                // Last writer wins, on the stamp, and never refused for what the schema
                // says: a replicated change is applied as sent (ADR-257).
                let spec = target.validator.clone();
                let applied = settle(self.set_validator_inner(
                    &target.db,
                    &target.collection,
                    target.validator,
                    crate::validator::Validated::FromEntry(entry.stamp),
                    &|standing| self.definition_of_an_ended_life(standing, entry.stamp),
                ))?;
                match applied {
                    Ddl::Applied(_) => {}
                    Ddl::Gone => match self.definition_for_an_absent_swapped_name(
                        &target.db,
                        &target.collection,
                        crate::join::Definition::Validator(&spec),
                        entry.stamp,
                    )? {
                        crate::join::Absent::NotSwapped => {
                            return Ok(DdlOutcome::UnknownCollection(format!(
                                "{}.{}",
                                target.db, target.collection
                            )));
                        }
                        crate::join::Absent::History => {
                            self.release_ddl_mark_if_held(&entry.stamp, position)?;
                            return Ok(DdlOutcome::Applied);
                        }
                        crate::join::Absent::Written => {}
                    },
                    Ddl::Refused(reason) => {
                        warn!(
                            db = %target.db,
                            collection = %target.collection,
                            reason = %reason,
                            "skipped a replicated validator this node cannot apply; the \
                             divergence is counted in kimmy_sync_ddl_refused_total"
                        );
                        return Ok(DdlOutcome::Refused);
                    }
                    Ddl::PurgePending(name) => return Ok(DdlOutcome::PurgePending(name)),
                }
            }
            // A bind and an abandon are register entries and schema changes (ADR-272), decided here so that the bound
            // above is their first step. Their bodies are read now, so that one that does not decode stops the
            // round, as a malformed body of any other schema change does. Either is appended and served onward whether
            // or not it takes effect (ADR-236).
            OpKind::BindCollection => {
                let bind: kimmy_core::CollectionBind = bson::deserialize_from_slice(body)?;
                if kimmy_core::swap::logical_of_stage(&bind.physical) != Some(bind.name.as_str()) {
                    warn!(
                        db = %bind.db,
                        logical = %bind.name,
                        physical = %bind.physical,
                        "refused a replicated binding whose stage does not belong to the logical name"
                    );
                    return Ok(DdlOutcome::Refused);
                }
                // Rule B (decision 3): a register event takes effect only in position. In a window it does; with no window behind
                // it, it is information until it arrives in one; as a held entry it never arrives (decision 13): refused by name.
                let mode = match position {
                    crate::engine::Position::InWindow(_) => RegisterMode::Effect,
                    crate::engine::Position::Raise => RegisterMode::Park,
                    crate::engine::Position::Hold => {
                        return Err(crate::StorageError::Corrupt(
                            "a swap's register event reached a route that holds its entry out of position".into(),
                        ));
                    }
                };
                register = Some(RegisterApply {
                    db: bind.db,
                    logical: bind.name,
                    event: Some(kimmy_core::RegisterEvent::Bind { physical: bind.physical }),
                    mode,
                });
            }
            // An abandon is no event (decision 9). In position it withdraws its stage in the transaction of its own append; with no
            // window behind it, it is appended and takes no effect, then or at its release (ruled: an abandon the replay returns does
            // not bury what the replay may yet bind); as a held entry it never arrives (decision 13): refused by name, as a binding is.
            OpKind::AbandonStage => {
                let _: kimmy_core::StageAbandon = bson::deserialize_from_slice(body)?;
                if position == crate::engine::Position::Hold {
                    return Err(crate::StorageError::Corrupt(
                        "a swap's register event reached a route that holds its entry out of position".into(),
                    ));
                }
            }
            _ => {}
        }

        // The operations above deliberately logged nothing. Recording the
        // *originating* entry is what lets the change propagate onward with its
        // identity intact, and is what advances the version vector for its
        // origin node — while minting a local entry instead would send the
        // change back to the peer, which would apply it and mint another.
        self.append_replicated_ddl_recording(
            entry,
            &recorded_with_the_append,
            position,
            register.as_ref(),
            judged.as_ref(),
        )
    }

    /// Whether a replicated schema change addressed to `db.name` is refused because the name is a HIDDEN physical, a stage's or a recreation's:
    /// made by the swap alone, and named by no honest entry (they address the logical name). The name alone decides, by the predicate every
    /// local schema door asks (`Error::refuse_stage_name`), so a member that holds the stage and one that does not answer alike, and a local
    /// and a replicated change cannot disagree about what is hidden. Asked by all four schema arms (`CreateIndex`, `DropIndex`,
    /// `ConfigureVectors` and `ConfigureValidator`): a stage's definitions ride in its creation entry. Warned of; counted by the `Refused`
    /// the caller returns (`kimmy_sync_ddl_refused_total`).
    fn refuse_a_schema_change_of_a_hidden_physical(
        &self,
        db: &str,
        name: &str,
        what: &'static str,
    ) -> bool {
        if kimmy_core::Error::refuse_stage_name(name).is_ok() {
            return false;
        }
        warn!(
            db = %db,
            collection = %name,
            what,
            "refused a replicated schema change addressed to a hidden physical: a stage or a recreation is changed by the swap alone, and \
             honest traffic names the logical name; counted in kimmy_sync_ddl_refused_total"
        );
        true
    }

    /// Whether a replicated vector entry for `db.name` is for a name a replacing `$out` has swapped away from its identity: a binding or a
    /// recreation is the physical the name answers from, or the name is absent while an event of it is in effect. A name that only has a
    /// stage held, or a binding known ahead of its position, still answers from the identity, and the entry is applied to it.
    fn vector_entry_is_for_a_swapped_name(&self, db: &str, name: &str) -> Result<bool> {
        match self.resolve(db, name) {
            Ok(resolved) => Ok(resolved.visible.is_some()),
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                let txn = self.db().begin_read()?;
                crate::register::has_events_in_effect(&txn, db, name)
            }
            Err(e) => Err(e),
        }
    }

    /// Whether the replicated drop `entry` of `target` is a logical drop of the name (ADR-272, decision 6): **a past drop of a name
    /// is a logical drop only if a stage of the name was created below it**, so the drop buries what the swap made of the name and a
    /// stage the drop never concerned is left alone, whichever of the two a member met first.
    ///
    /// With an event of the name in effect it is one, as it always was. With none in effect, the name has been swapped here if a
    /// stage of it is held or a binding of it is known ahead of its position, and the drop is then a logical drop when one of
    /// those stages was created below it, **whether or not the identity stands**. A stage above the drop is one the swap began
    /// after, and the drop is an ordinary one. A life of the identity made after the drop by a member that did not know of the swap
    /// is the drop's to bury once a stage below it is known, as it is on every member that knew (lost and reported).
    fn drop_is_a_logical_drop(
        &self,
        target: &kimmy_core::CollectionRef,
        entry: &OplogEntry,
    ) -> Result<bool> {
        let txn = self.db().begin_read()?;
        let logical =
            crate::register::a_drop_is_logical(&txn, &target.db, &target.name, &entry.stamp)?;
        drop(txn);
        // Whether the identity stands changes nothing (an older stage makes the drop logical either way), but a failure to read it is still a failure
        match self.get_collection(&target.db, &target.name) {
            Ok(_) => Ok(logical),
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                Ok(logical)
            }
            Err(e) => Err(e),
        }
    }

    /// A swap's loss record that reaches this member (ADR-272, decision 8), its body judged first. It takes effect only in position:
    /// - **in a window** it is appended and enters this member's state in the same transaction (in effect and told, or waiting for its
    ///   physical's burial; one held already is not entered again);
    /// - **with no window behind it** it is information: appended under a held mark, which raises neither of this member's vectors,
    ///   and in no state, so it suppresses no mint of this member's own. A window this member serves can hold the entry, and the
    ///   receiver defers it there: it is above the vector the window is served under. The window that later brings it releases the
    ///   mark and enters it, in one transaction, and so does a grant that covers it;
    /// - **in a window that finds it held and unmarked** it enters this member's state if it is not there (the release of a mark that
    ///   did not enter it); one held already is left, and no writer is taken;
    /// - **on a route that holds its entry** it never arrives (decision 13): refused by name, nothing appended.
    pub(crate) fn apply_out_loss_entry(
        &self,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<DdlOutcome> {
        use crate::engine::Position;
        if position == Position::Hold {
            return Err(crate::StorageError::Corrupt(
                "a swap's loss record reached a route that holds its entry out of position".into(),
            ));
        }
        let record = crate::out_loss::Record::of_entry(entry)?;
        let key = crate::codec::oplog_key(&entry.stamp);
        let sent = crate::codec::encode_oplog_entry(entry);
        // held and nothing for a window to do: not in position, or unmarked with the record already in this member's state
        let settled = {
            let txn = self.db().begin_read()?;
            held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)?
                && match position {
                    Position::InWindow(_) => {
                        txn.open_table(crate::tables::OPLOG_HELD)?.get(key.as_slice())?.is_none()
                            && crate::out_loss::holds_read(&txn, &record)?
                    }
                    _ => true,
                }
        };
        let outcome = if settled {
            DdlOutcome::Held
        } else {
            let txn = self.begin_write(WriterHolder::Replication)?;
            let held = held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)?;
            match position {
                Position::InWindow(window) if held => {
                    let marked =
                        txn.open_table(crate::tables::OPLOG_HELD)?.get(key.as_slice())?.is_some();
                    // a marked entry enters once its mark is released in position; an unmarked one, whose mark was released without
                    // entering it, enters now
                    let wrote = if marked {
                        let released =
                            crate::engine::release_held_in_position(&txn, &entry.stamp, &window)?;
                        if released {
                            crate::out_loss::enter_in_txn(&txn, &record)?;
                        }
                        released
                    } else {
                        crate::out_loss::enter_in_txn(&txn, &record)?
                            != crate::out_loss::Entered::Held
                    };
                    if wrote {
                        txn.commit()?;
                    } else {
                        txn.abort()?;
                    }
                }
                Position::InWindow(_) => {
                    crate::engine::append_oplog_at(&txn, entry, position)?;
                    crate::out_loss::enter_in_txn(&txn, &record)?;
                    txn.commit()?;
                }
                _ if held => txn.abort()?,
                _ => {
                    crate::engine::append_oplog_at(&txn, entry, Position::Hold)?;
                    txn.commit()?;
                }
            }
            if held { DdlOutcome::Held } else { DdlOutcome::Applied }
        };
        self.witness(&entry.stamp);
        self.publish(vec![entry.clone()]);
        Ok(outcome)
    }

    /// Append a replicated schema change's originating entry, unless this
    /// node already holds it as sent. -> `Applied` when it committed the
    /// entry, `Held` when there was nothing to commit.
    ///
    /// **Why the check.** Every window re-carries what the member it came from
    /// cannot tell this node holds: a pull that read this node's vector before
    /// a push landed, a third member relaying what the origin pushed. Each
    /// such arrival used to take the writer and commit an append that
    /// changed nothing — one fsync per duplicate, 11–26 per member in a burst
    /// of 32 index creates. An entry held under its stamp with exactly these
    /// bytes is left as it is: no writer is kept, nothing is committed here.
    /// What the kind wrote before reaching this is its own and unchanged: a
    /// replicated index create found standing wrote nothing, but a replayed
    /// drop of an index already gone has recorded its tombstone.
    ///
    /// **Why bytes, not the key alone.** [`crate::engine::append_oplog`]
    /// inserts unconditionally, so a different value under the stamp is
    /// replaced by the arriving one, in either direction: the origin's entry
    /// over a snapshot restore's rebuild of it (ADR-180), and a rebuild a
    /// third member relays over the origin's. That is what happened before
    /// this check and still does; only a write that would change nothing is
    /// skipped. A definition held without its entry at all — restored, or
    /// from a store older than ADR-180 — finds no key, and its entry is
    /// appended as it always was.
    ///
    /// **Held marks.** An append releases a held mark (ADR-169) only under
    /// `Position::InWindow`. A schema change can be held: a restore re-logs
    /// the entry behind an index definition it built (`CreateIndex`, ADR-180)
    /// under `Position::Hold`. So the batch's `position` is passed on. When the
    /// entry arrives `InWindow` and is already held as sent, the first look
    /// also asks `OPLOG_HELD` and, if marked, releases it under the writer
    /// ([`Self::release_ddl_mark`]); an unmarked entry still takes no writer.
    /// The append of a different value over a held key goes through
    /// `append_oplog_at` with the same `position`, which releases it.
    ///
    /// **Why twice.** The first look is a read transaction and takes no
    /// writer, which is the point. It can race: a push and a pull applying the
    /// same entry both find it missing. So it is asked again under the
    /// writer, and the loser aborts — an abort does not reach the disk — and
    /// is held, not applied: the entry is applied once and counted once. The
    /// entry cannot vanish between the two looks: rewind, the one remover
    /// outside retention, runs only offline under `kimmyd restore --until`,
    /// and retention removes only what is below the horizon, which re-adding
    /// would be wrong anyway.
    ///
    /// Held, the entry is still witnessed and published: both are in memory
    /// and cost nothing, and the publish covers an arrival whose first apply
    /// committed and then failed before it woke the streams.
    fn append_replicated_ddl(
        &self,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<DdlOutcome> {
        self.append_replicated_ddl_recording(entry, &[], position, None, None)
    }

    /// Apply a replicated database drop that arrived in position (`Position::InWindow`): record the database tombstone
    /// and append the entry (raising `OPLOG_WITNESSED`, releasing any parked `REGISTER_INFO` rows for the drop, and
    /// settling every swapped name in `db`) in ONE transaction so `REGISTER` never holds a drop above `OPLOG_WITNESSED`,
    /// then bury plain collections covered by the database tombstone.
    fn apply_positioned_database_drop(
        &self,
        db: &str,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<DdlOutcome> {
        self.check_walk(crate::WalkScope::Background)?;
        let key = crate::codec::oplog_key(&entry.stamp);
        let sent = crate::codec::encode_oplog_entry(entry);
        let (held, marked) = {
            let txn = self.db().begin_read()?;
            let held = held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)?;
            let marked = match position {
                crate::engine::Position::InWindow(window)
                    if held
                        && txn
                            .open_table(crate::tables::OPLOG_HELD)?
                            .get(key.as_slice())?
                            .is_some() =>
                {
                    Some(window)
                }
                _ => None,
            };
            (held, marked)
        };
        let outcome = if held {
            if let Some(window) = marked {
                self.release_ddl_mark_with_effect(entry, &window)?;
            }
            self.record_database_tombstone(db, entry.stamp)?;
            DdlOutcome::Held
        } else {
            let txn = self.begin_write(WriterHolder::Replication)?;
            if held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)? {
                txn.abort()?;
                if let crate::engine::Position::InWindow(window) = position {
                    self.release_ddl_mark_with_effect(entry, &window)?;
                }
                self.record_database_tombstone(db, entry.stamp)?;
                DdlOutcome::Held
            } else {
                Self::record_database_tombstone_in(
                    &txn,
                    kimmy_core::database_drop_id(db),
                    Some(db),
                    entry.stamp,
                )?;
                crate::engine::append_oplog_at(&txn, entry, position)?;
                txn.commit()?;
                DdlOutcome::Applied
            }
        };
        self.bury_under_database_tombstones()?;
        self.witness(&entry.stamp);
        self.publish(vec![entry.clone()]);
        Ok(outcome)
    }

    /// Apply a replicated database drop that arrived out of position (`Position::Raise` or `Position::Hold`):
    /// park it in `REGISTER_INFO` for every swapped name in `db` (never refusing it), record the database drop
    /// tombstone/fact, bury plain collections in `db` at once while swapped names wait for release, and append the
    /// entry held if any swapped name parked it.
    fn apply_unpositioned_database_drop(
        &self,
        db: &str,
        entry: &OplogEntry,
        position: crate::engine::Position,
    ) -> Result<DdlOutcome> {
        self.check_walk(crate::WalkScope::Background)?;
        let key = crate::codec::oplog_key(&entry.stamp);
        let sent = crate::codec::encode_oplog_entry(entry);
        let already_held = {
            let txn = self.db().begin_read()?;
            held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)?
        };
        let outcome = if already_held {
            DdlOutcome::Held
        } else {
            let txn = self.begin_write(WriterHolder::Replication)?;
            if held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)? {
                txn.abort()?;
                DdlOutcome::Held
            } else {
                let parked = crate::register::park_database_drop_in(&txn, db, entry.stamp)?;
                Self::record_database_tombstone_in(
                    &txn,
                    kimmy_core::database_drop_id(db),
                    Some(db),
                    entry.stamp,
                )?;
                let append_at = if parked { crate::engine::Position::Hold } else { position };
                crate::engine::append_oplog_at(&txn, entry, append_at)?;
                txn.commit()?;
                if parked && position != crate::engine::Position::Hold {
                    DdlOutcome::Parked
                } else {
                    DdlOutcome::Applied
                }
            }
        };
        self.bury_under_database_tombstones()?;
        self.witness(&entry.stamp);
        self.publish(vec![entry.clone()]);
        Ok(outcome)
    }

    /// [`Self::append_replicated_ddl`], also writing `tombstones` (each only if
    /// newer than the one held) in the commit that appends the entry: a drop's
    /// tombstones and its entry are one commit rather than two. Written either
    /// way: when the entry is already held as sent, they are recorded on their
    /// own, which takes no writer if they are held too.
    fn append_replicated_ddl_recording(
        &self,
        entry: &OplogEntry,
        tombstones: &[(CollectionId, Stamp)],
        position: crate::engine::Position,
        register: Option<&RegisterApply>,
        judged: Option<&JudgedStanding>,
    ) -> Result<DdlOutcome> {
        // The names of the dropped collection, from the entry that drops it: the drop is recorded under them, and under its shadow's
        let named: Option<kimmy_core::CollectionRef> = (entry.kind == OpKind::DropCollection)
            .then_some(entry.body.as_deref())
            .flatten()
            .and_then(|body| bson::deserialize_from_slice(body).ok());
        let names = named.as_ref().map(|target| (target.db.as_str(), target.name.as_str()));
        let mut owed = Vec::new();
        let mut owed_facts = Vec::new();
        {
            let txn = self.db().begin_read()?;
            for (id, stamp) in tombstones {
                if crate::ended_marks::ended_at(&txn, *id)?.is_none_or(|held| held < *stamp) {
                    owed.push((*id, *stamp));
                } else if crate::ended_marks::cause_of_id(
                    crate::ended_marks::Cause::Drop,
                    *id,
                    names,
                ) == crate::ended_marks::Cause::Drop
                    && !crate::ended_marks::has_fact_read(&txn, *id, stamp)?
                {
                    owed_facts.push((*id, *stamp));
                }
            }
        }
        let key = crate::codec::oplog_key(&entry.stamp);
        let sent = crate::codec::encode_oplog_entry(entry);
        let (held, marked) = {
            let txn = self.db().begin_read()?;
            let held = held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)?;
            // Read only for an entry in position: nothing else may release it.
            let marked = match position {
                crate::engine::Position::InWindow(window)
                    if held
                        && txn
                            .open_table(crate::tables::OPLOG_HELD)?
                            .get(key.as_slice())?
                            .is_some() =>
                {
                    Some(window)
                }
                _ => None,
            };
            (held, marked)
        };
        let all_owed: Vec<(CollectionId, Stamp)> =
            owed.iter().chain(owed_facts.iter()).copied().collect();
        let outcome = if held {
            self.record_collection_drops_as(&all_owed, crate::ended_marks::Cause::Drop, names)?;
            if let Some(window) = marked {
                self.release_ddl_mark_with_effect(entry, &window)?;
            }
            DdlOutcome::Held
        } else {
            #[cfg(test)]
            race_hooks::reach(race_hooks::Race::DdlAppend);
            let txn = self.begin_write(WriterHolder::Replication)?;
            if held_as_sent(&txn.open_table(crate::tables::OPLOG)?, &key, &sent)? {
                txn.abort()?;
                #[cfg(test)]
                race_hooks::absorbed(race_hooks::Race::DdlAppend);
                self.record_collection_drops_as(&all_owed, crate::ended_marks::Cause::Drop, names)?;
                if let crate::engine::Position::InWindow(window) = position {
                    self.release_ddl_mark_with_effect(entry, &window)?;
                }
                DdlOutcome::Held
            } else {
                // Asked first, before anything this writer writes: what follows can change the row the creation was judged
                // by, and a change made here would fail the test on every delivery. An entry already held was appended by
                // another apply, and is not asked about.
                if let Some(judged) = judged
                    && !Self::creation_may_still_be_appended(&txn, entry, judged)?
                {
                    txn.abort()?;
                    return Ok(DdlOutcome::Overtaken(judged.name.clone()));
                }
                if !all_owed.is_empty() {
                    for (id, stamp) in &all_owed {
                        let _ = crate::ended_marks::record_collection_drop_in(
                            &txn,
                            crate::ended_marks::cause_of_id(
                                crate::ended_marks::Cause::Drop,
                                *id,
                                names,
                            ),
                            *id,
                            crate::ended_marks::names_of_id(*id, names),
                            stamp,
                        )?;
                    }
                }
                // A stage's creation writes its creation row whenever it is taken, in the transaction of its own append and whether
                // or not it makes the collection: the register judges every binding of the stage by this row, and a creation that a
                // database's drop or the stage's own tombstone refuses is still met, so a binding after it is not an unknown stage
                // for good (decisions 4 and 9). The same row the creation's own transaction writes, so a repeat is no change.
                if entry.kind == OpKind::CreateCollection
                    && let Some(body) = &entry.body
                    && let Ok(target) =
                        bson::deserialize_from_slice::<kimmy_core::CollectionCreate>(body)
                    && let Some(info) = target.stage
                {
                    crate::register::write_stage_row(
                        &txn,
                        &target.db,
                        &target.name,
                        &kimmy_core::StageMeta { created: entry.stamp, info },
                    )?;
                }
                // An abandon in position withdraws its stage here, in the transaction of its own append: the stage's row keeps it
                // when it is the creator's, and the commit's settle pass buries the stage unless a binding of it sorts below.
                if entry.kind == OpKind::AbandonStage
                    && matches!(position, crate::engine::Position::InWindow(_))
                    && let Some(body) = &entry.body
                    && let Ok(abandon) =
                        bson::deserialize_from_slice::<kimmy_core::StageAbandon>(body)
                {
                    crate::register::note_abandon(
                        &txn,
                        &abandon.db,
                        &abandon.physical,
                        entry.stamp,
                    )?;
                }
                // A register event is decided in the transaction of its own append, so that a member never holds the entry
                // without what it did, or what it did without the entry (decision 3).
                let mut append_at = position;
                if let Some(apply) = register {
                    let put = match (&apply.event, apply.mode) {
                        (None, _) => kimmy_core::register_state::Put::Stored,
                        (Some(event), RegisterMode::Effect) => crate::register::put(
                            &txn,
                            &apply.db,
                            &apply.logical,
                            entry.stamp,
                            event.clone(),
                        )?,
                        (Some(event), RegisterMode::Park) => crate::register::park(
                            &txn,
                            &apply.db,
                            &apply.logical,
                            entry.stamp,
                            event.clone(),
                        )?,
                    };
                    // A replicated drop that took effect as a logical drop buries a life of the name made after it: the loss of the decision,
                    // counted and reported by the commit
                    if put == kimmy_core::register_state::Put::Stored
                        && apply.mode == RegisterMode::Effect
                        && apply.event == Some(kimmy_core::RegisterEvent::LogicalDrop)
                    {
                        crate::register::note_drop_burial(
                            &txn,
                            &apply.db,
                            &apply.logical,
                            entry.stamp,
                        )?;
                    }
                    if put == kimmy_core::register_state::Put::UnknownStage {
                        txn.abort()?;
                        let physical = apply
                            .event
                            .as_ref()
                            .and_then(|event| event.physical())
                            .unwrap_or_default();
                        let stage_id = CollectionId::derive(&apply.db, physical);
                        return Ok(DdlOutcome::UnknownStage(
                            stage_id,
                            format!("{}.{physical}", apply.db),
                        ));
                    }
                    if apply.mode == RegisterMode::Park {
                        append_at = crate::engine::Position::Hold;
                    }
                    // When an event took effect in position, record its stamp so the commit's settle pass counts a swap if it
                    // made a binding visible.
                    if put.took_effect() && apply.mode == RegisterMode::Effect {
                        txn.note_register_effect(&apply.db, &apply.logical, entry.stamp);
                    }
                }
                // Over an existing key, in position, this also releases a mark
                // (`append_oplog_at`); a new key is raised and unmarked either way.
                crate::engine::append_oplog_at(&txn, entry, append_at)?;
                txn.commit()?;
                if append_at == crate::engine::Position::Hold && position != append_at {
                    DdlOutcome::Parked
                } else {
                    DdlOutcome::Applied
                }
            }
        };
        self.witness(&entry.stamp);
        // Published, like a replicated *document* is (`apply_remote`). Without
        // this, a replicated schema change sat in the arrival index until some
        // unrelated write happened to wake a stream — so a collection dropped
        // on one node ended its watchers there immediately and left the ones
        // on every other node waiting indefinitely for a nudge.
        //
        // Invisible until change streams had a reason to care about DDL: they
        // filter schema entries out, so "delivered late" and "not delivered"
        // looked the same. Found by the cluster harness, which is the only
        // thing that could have: a single node applies its own drop directly.
        self.publish(vec![entry.clone()]);
        #[cfg(test)]
        race_hooks::reach(race_hooks::Race::DdlPublished);
        Ok(outcome)
    }

    /// [`Self::release_ddl_mark`] for an entry that arrived `InWindow` and is
    /// marked; a read says so first, so an unmarked entry takes no writer.
    fn release_ddl_mark_if_held(
        &self,
        stamp: &Stamp,
        position: crate::engine::Position,
    ) -> Result<()> {
        let crate::engine::Position::InWindow(window) = position else {
            return Ok(());
        };
        let key = crate::codec::oplog_key(stamp);
        let marked = {
            let txn = self.db().begin_read()?;
            txn.open_table(crate::tables::OPLOG_HELD)?.get(key.as_slice())?.is_some()
        };
        if marked { self.release_ddl_mark(stamp, &window) } else { Ok(()) }
    }

    /// Release the held mark on a schema change's entry, which has just arrived
    /// in position ([`crate::engine::release_held_in_position`]). A no-op, with
    /// no commit, when the entry carries no mark.
    fn release_ddl_mark(&self, stamp: &Stamp, window: &crate::engine::Window<'_>) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Replication)?;
        if crate::engine::release_held_in_position(&txn, stamp, window)? {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    /// [`Self::release_ddl_mark`] for an entry that arrived in position and may be a register event: if its mark is released and
    /// it was parked ahead of its position, it takes effect IN THE SAME TRANSACTION (build item (a): releasing the mark alone
    /// would serve a coverage the register does not yet act on).
    fn release_ddl_mark_with_effect(
        &self,
        entry: &OplogEntry,
        window: &crate::engine::Window<'_>,
    ) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Replication)?;
        if crate::engine::release_held_in_position(&txn, &entry.stamp, window)? {
            if entry.kind == OpKind::DropCollection
                && let Some(body) = &entry.body
                && let Ok(target) = bson::deserialize_from_slice::<kimmy_core::CollectionRef>(body)
                && target.name == kimmy_core::DATABASE_DROP_NAME
            {
                let _ = crate::register::release_database_drop_in(&txn, &target.db, &entry.stamp)?;
                crate::register::check_released_took_effect(&txn, &entry.stamp)?;
            } else if matches!(
                entry.kind,
                OpKind::BindCollection | OpKind::DropCollection | OpKind::CreateCollection
            ) && let Some(body) = &entry.body
                && let Some((db, logical)) =
                    crate::register::parked_target(&txn, &entry.stamp, &entry.kind, body)?
            {
                if crate::register::release(&txn, &db, &logical, &entry.stamp)?
                    .is_some_and(|put| put.took_effect())
                {
                    txn.note_register_effect(&db, &logical, entry.stamp);
                }
                crate::register::check_released_took_effect(&txn, &entry.stamp)?;
            }
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    /// Create a replicated index from the `entry` that carried it.
    ///
    /// Idempotent through `create_index_inner`, which returns the existing
    /// definition when it matches. When the name is taken by a *different*
    /// definition — two members created it while they could not see each
    /// other — the later creation stamp wins, which is how two concurrent
    /// writes to one document already settle (ADR-132); the loser is removed
    /// in the transaction that builds the winner. Where either definition
    /// carries no creation stamp there is nothing to compare, and the
    /// arrival is refused with `IndexExists` and counted, as ADR-123 left it.
    ///
    /// A unique index whose backfill finds keys already shared is built in
    /// full and the collisions are recorded after the commit, the way a
    /// merged write's are (`report_remote_write`, ADR-020, ADR-029): count,
    /// warn, mint a `UniqueViolation` entry, publish.
    ///
    /// What it returns is what the caller still has to do with `entry`; see
    /// [`RemoteIndex`].
    fn apply_remote_index(
        &self,
        target: &kimmy_core::IndexCreate,
        entry: &OplogEntry,
    ) -> Result<RemoteIndex> {
        let stamp = entry.stamp;
        // Addressed to the logical name: resolved through the register as the door resolves it (Q6.5-1, rule 2).
        let meta = self.definition_target(&target.db, &target.collection)?;

        // A creation older than the drop that removed the index is history,
        // not an instruction — the same rule the `CreateCollection` arm
        // applies against the collection tombstone, for the same reason: a
        // re-served window, or a peer partitioned across the drop, would
        // otherwise rebuild it. And a rebuild is not merely a resurrection
        // here: it backfills over documents written legally once the index
        // was gone, and fails on them (ADR-123).
        let index_id = kimmy_core::IndexMeta::derive_id(&target.index.name);
        // And a creation from a life of the collection before the one that
        // stands is history too: a burial writes the collection's tombstone,
        // not the index's, so the index tombstone alone let a dropped life's
        // index onto the recreation.
        if self.definition_of_an_ended_life(&meta, stamp)? {
            debug!(
                db = %target.db,
                collection = %target.collection,
                index = %target.index.name,
                "ignored an index creation from a life of the collection dropped since"
            );
            return Ok(RemoteIndex::History);
        }
        if let Some(dropped_at) = self.index_dropped_at(meta.id, index_id)?
            && stamp < dropped_at
        {
            debug!(
                db = %target.db,
                collection = %target.collection,
                index = %target.index.name,
                "ignored an index creation older than the drop that removed it"
            );
            return Ok(RemoteIndex::History);
        }

        // The entry's stamp is the definition's creation stamp: the origin
        // recorded exactly this one on the index it minted the entry for, and
        // a replicated entry is appended under the stamp it arrived with, so
        // on this route the payload's copy can never differ from it. Read
        // from the payload first all the same, because that is the field the
        // *snapshot* route has to use — a snapshot carries definitions with
        // no entry behind them — and one rule for reading it is better than
        // two. A payload from a build that recorded no stamp falls back to
        // the entry's, which is the same value the origin would have used.
        #[cfg(test)]
        race_hooks::reach(race_hooks::Race::ReplicatedIndexCreate);
        let created = target.index.created.unwrap_or(stamp);
        let (created, violations) = self.create_index_inner(
            &target.db,
            &target.collection,
            target.index.fields.clone(),
            target.index.unique,
            target.index.enforcement,
            Some(target.index.name.clone()),
            target.index.expire_after_secs,
            target.index.partial_filter.clone(),
            crate::index::CreateOrigin::Replicated { created: Some(created), logged: Some(entry) },
            &|standing, dropped| {
                Ok(self.definition_of_an_ended_life(standing, stamp)?
                    || dropped.is_some_and(|dropped_at| stamp < dropped_at))
            },
        )?;
        match created {
            crate::index::IndexCreated::Built(_) => {}
            crate::index::IndexCreated::Standing(_) => return Ok(RemoteIndex::Standing),
            crate::index::IndexCreated::Older => return Ok(RemoteIndex::History),
        }
        // The entry committed with the definition. Witnessed and published
        // now, before anything that can fail: every later arrival of it is
        // held, and would never publish it (ADR-180's addendum).
        self.witness(&stamp);
        self.publish(vec![entry.clone()]);
        #[cfg(test)]
        if count_hooks::fails(count_hooks::Fail::ViolationReport) {
            return Ok(RemoteIndex::Logged(Err(count_hooks::injected())));
        }
        if !violations.is_empty() {
            return Ok(RemoteIndex::Logged(
                self.report_index_backfill_violations(&meta, &violations),
            ));
        }
        Ok(RemoteIndex::Logged(Ok(())))
    }
}

/// Test-only: a run on this thread that takes a set of tables of its own for every entry, which is what a run is held to
/// (`replicated_run_tests`). Never compiled into a build that ships.
#[cfg(test)]
pub(crate) mod run_hooks {
    use std::cell::Cell;

    thread_local! {
        static SET: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn each_entry_its_own_tables<T>(f: impl FnOnce() -> T) -> T {
        SET.with(|set| set.set(true));
        let out = f();
        SET.with(|set| set.set(false));
        out
    }

    pub(super) fn is_set() -> bool {
        SET.with(Cell::get)
    }
}

/// A failure injected on either side of a batch's last commit, for the count
/// rule (ADR-177). Per thread. Under `cfg(test)`, and under the `test-hooks`
/// feature, which only another crate's dev-dependency enables (the transport's
/// push tests), so it is absent from every build that ships.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod count_hooks {
    use std::cell::Cell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Fail {
        BeforeLastCommit,
        /// After the commit, where reporting what it applied can fail.
        AfterLastCommit,
        /// After a replicated index create's commit, where reporting its
        /// backfill's unique collisions can fail.
        ViolationReport,
    }

    thread_local! {
        static FAIL: Cell<Option<Fail>> = const { Cell::new(None) };
    }

    /// Fail the next batch applied on this thread at `at`, once.
    pub fn fail_next(at: Fail) {
        FAIL.with(|f| f.set(Some(at)));
    }

    pub fn armed() -> bool {
        FAIL.with(|f| f.get().is_some())
    }

    pub fn fails(at: Fail) -> bool {
        FAIL.with(|f| f.get() == Some(at) && f.take().is_some())
    }

    pub fn injected() -> crate::StorageError {
        crate::StorageError::Database("a failure injected for a test".into())
    }
}

/// Test-only points inside a collection's check-then-act, where a concurrent
/// creation or burial of the same name lands in production, and a record of
/// whether the losing side then took the branch that absorbs it. `cfg(test)`:
/// reachable from no other crate and absent from every other build.
/// Retention has walked the log for the expired collection tombstones it asked about and has not yet taken the writer to
/// remove them (ADR-275, B1): a race point for tests, nothing in a build that ships. Here rather than at the call, so that
/// `gc.rs` holds no test item above its tests.
pub(crate) fn at_the_tombstone_removal() {
    #[cfg(test)]
    race_hooks::reach(race_hooks::Race::TombstoneRemoval);
}

/// A resume from another member's token has passed its refusals by stamp and has not yet searched for where it starts
/// (fault 18, plan 4.1): a retention pass can commit in between. A race point for tests, nothing in a build that ships.
pub(crate) fn at_the_resume_start() {
    #[cfg(test)]
    race_hooks::reach(race_hooks::Race::ResumeStart);
}

/// An open has made every check of where its stream starts and has not yet returned it (row ST-19): a race
/// point for tests, nothing in a build that ships.
pub(crate) fn at_the_end_of_the_open() {
    #[cfg(test)]
    race_hooks::reach(race_hooks::Race::OpenEnd);
}

/// Retention kept a tombstone because a write of its collection arrived during its walk: the race absorbed, for tests.
pub(crate) fn the_tombstone_removal_kept(kept: bool) {
    #[cfg(test)]
    if kept {
        race_hooks::absorbed(race_hooks::Race::TombstoneRemoval);
    }
    #[cfg(not(test))]
    let _ = kept;
}

#[cfg(test)]
pub(crate) mod race_hooks {
    use std::cell::{Cell, RefCell};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Race {
        /// A replicated `CreateCollection` found no collection, and has not
        /// yet taken the writer to create it.
        ReplicatedCreate,
        /// A drop read the collection it will bury, and has not yet taken the
        /// writer to bury it.
        Burial,
        /// `create_system_collection` found no collection, and has not yet
        /// taken the writer to create it.
        SystemCreate,
        /// A snapshot restore found no collection, and has not yet taken the
        /// writer to create it.
        Restore,
        /// An index create read the collection's definition, and has not yet
        /// taken the writer to write it back.
        IndexCreation,
        /// An index drop read the collection's definition, likewise.
        IndexDrop,
        /// A vector configuration read the collection's definition, likewise.
        VectorConfiguration,
        /// Turning vectors off read the collection's definition, likewise.
        VectorRemoval,
        /// A replicated index creation found no newer drop of the name, and
        /// has not yet taken the writer to build it.
        ReplicatedIndexCreate,
        /// A replicated index drop found no index of the name created after
        /// it, and has not yet taken the writer to remove it.
        ReplicatedIndexDrop,
        /// Not a race point: an index creation judged history under the
        /// writer, whichever race brought it there.
        IndexHistory,
        /// A snapshot restore judged the page's life current, and has not yet
        /// restored its definitions.
        RestoreDefinitions,
        /// Not a race point of its own: a snapshot restore has done a collection's index definitions and has not yet read
        /// the collection again for its vector step. The point at which a purge's end can make a collection dropped during
        /// the indexes again, so that the later steps find the name standing.
        RestoreIndexed,
        /// Not a race point: a vector configuration judged history.
        VectorHistory,
        /// A vector configuration holds the writer and has not committed:
        /// not a race, a point to look at what is visible before its commit.
        VectorsWriting,
        /// A vector configuration has committed: not a race, a point to look
        /// at what the commit made visible.
        VectorsCommitted,
        /// A replicated document judged not history, before its run's write
        /// transaction is open.
        DocumentRun,
        /// A replicated loss record judged to be parked, before its run's
        /// write transaction is open.
        ParkRun,
        /// A replicated entry judged history that there is something to keep
        /// of, before its run's write transaction is open.
        HistoryRun,
        /// A replicated schema change found its entry not held here, and has
        /// not yet taken the writer to append it.
        DdlAppend,
        /// A replicated schema change has its entry in the log and is published, and is still being applied: not a race, a
        /// point at which a test reads a stream.
        DdlPublished,
        /// A `multi` write committed a chunk and has not yet taken the writer
        /// for the next one: not a race, the point between a request's
        /// commits (ADR-192).
        BetweenChunks,
        /// A database drop buried a collection and has not yet taken the
        /// writer for the next burial, likewise.
        BetweenBurials,
        /// A database drop buried every collection it found and has not yet
        /// taken the writer to decide whether the database row goes.
        BeforeRowRemoval,
        /// Turning vectors off found them already off and has not yet taken
        /// the writer to drop the shadow a partial disable left.
        LeftoverShadow,
        /// A definition repair chose the index it will build, and has not yet taken
        /// the writer to build it.
        DefinitionRepair,
        /// A document repair's page has been taken and judged to apply, and has not yet taken
        /// the writer: a retention pass can commit between a plan and the page.
        ConvergePage,
        /// A validator change read the collection's definition, and has not yet taken the writer to write it back.
        Validator,
        /// A snapshot restore has committed the collection it made and has done nothing more of it: not a race, a point at which a test stops
        /// the page (a failed write from here is a stop between the creation's commit and whatever the page writes next).
        RestoreCreated,
        /// A replicated creation has committed its options row, in a transaction of its own, and has done nothing more: not a race, a point at
        /// which a test stops the delivery (a failed write from here is a stop between the row's commit and the definition's adoption of it).
        OptionsRowCommitted,
        /// Retention has walked the log for the expired collection tombstones it asked about, and has not yet taken the writer to
        /// remove them (ADR-275, B1): a window can commit a write of one of those collections in between.
        TombstoneRemoval,
        /// A resume from another member's token has passed its refusals by stamp and has not yet searched for where it
        /// starts (fault 18): a retention pass can commit in between.
        ResumeStart,
        /// An open has made every check of where its stream starts and has not yet returned the stream: a
        /// sweep's chunk or a page can commit in between.
        OpenEnd,
        /// The state check has hashed what its read transaction holds and has not yet asked the fence whether an apply
        /// began or ended meanwhile: not a race, a point at which a test runs an apply.
        StateHashed,
    }

    type Hook = Box<dyn FnOnce()>;

    thread_local! {
        static HOOK: RefCell<Option<(Race, Hook)>> = const { RefCell::new(None) };
        /// Every race absorbed since the last `at`, one bit per `Race`: a
        /// change that absorbs one race and then another on its way (a vector
        /// configuration that finds its shadow made, then its definition
        /// changed) records both.
        static ABSORBED: Cell<u32> = const { Cell::new(0) };
        /// Set while the competitor runs. It runs on this thread, inside the
        /// side that loses, and may take an absorbing branch of its own; that
        /// is not the loser absorbing the race, so it records nothing.
        static COMPETING: Cell<u32> = const { Cell::new(0) };
        /// Write transactions this thread has opened as
        /// [`WriterHolder::Replication`], counted in `begin_write` — every
        /// one, including the batch's single bookkeeping transaction for the
        /// witnessed vector.
        static REPLICATION_WRITES: Cell<u64> = const { Cell::new(0) };
        /// Settle passes this thread has finished, counted at the end of `settle_register_in_txn` (the point after the pass and
        /// before the transaction's commit).
        static SETTLED: Cell<u64> = const { Cell::new(0) };
        /// Fail the transaction at the end of the next settle pass.
        static FAIL_AFTER_SETTLE: Cell<bool> = const { Cell::new(false) };
        /// Stage burials of a database drop that reached the point before their commit.
        static STAGE_BURIALS_BEFORE_COMMIT: Cell<u64> = const { Cell::new(0) };
        /// Fail the transaction of the next database-drop stage burial before its commit.
        static FAIL_STAGE_BURIAL: Cell<bool> = const { Cell::new(false) };
    }

    /// Called at the end of the settle pass, after the pass and before the transaction can commit: records that the pass ran, and fails
    /// the transaction once if [`fail_after_the_next_settle`] armed it.
    pub(crate) fn after_settle() -> crate::error::Result<()> {
        SETTLED.with(|s| s.set(s.get() + 1));
        if FAIL_AFTER_SETTLE.with(|f| f.replace(false)) {
            return Err(crate::StorageError::Transaction(
                "injected: the transaction fails after the settle pass".into(),
            ));
        }
        Ok(())
    }

    /// Fail the transaction at the end of the next settle pass this thread runs.
    pub(crate) fn fail_after_the_next_settle() {
        FAIL_AFTER_SETTLE.with(|f| f.set(true));
    }

    /// Settle passes this thread has finished.
    pub(crate) fn settle_passes() -> u64 {
        SETTLED.with(|s| s.get())
    }

    /// Called by a database drop's stage burial after the burial and before the commit: records that it was reached, and fails the
    /// transaction once if [`fail_the_next_stage_burial`] armed it.
    pub(crate) fn before_stage_burial_commit() -> crate::error::Result<()> {
        STAGE_BURIALS_BEFORE_COMMIT.with(|s| s.set(s.get() + 1));
        if FAIL_STAGE_BURIAL.with(|f| f.replace(false)) {
            return Err(crate::StorageError::Transaction(
                "injected: the stage burial fails before its commit".into(),
            ));
        }
        Ok(())
    }

    /// Fail the transaction of the next database-drop stage burial this thread makes, before its commit.
    pub(crate) fn fail_the_next_stage_burial() {
        FAIL_STAGE_BURIAL.with(|f| f.set(true));
    }

    /// Stage burials of a database drop this thread has taken to the point before their commit.
    pub(crate) fn stage_burials_before_commit() -> u64 {
        STAGE_BURIALS_BEFORE_COMMIT.with(|s| s.get())
    }

    /// Run `competitor` the first time this thread reaches `race`.
    ///
    /// Races do not nest: arming one while another is armed panics. The
    /// competing depth below counts nested hooks against the day they can;
    /// that day this assertion goes red, and the nesting it counts gets a
    /// test.
    pub(crate) fn at(race: Race, competitor: impl FnOnce() + 'static) {
        HOOK.with(|h| {
            if let Some((armed, _)) = h.borrow().as_ref() {
                panic!("a race is already armed ({armed:?}); races do not nest: {race:?}");
            }
        });
        ABSORBED.with(|a| a.set(0));
        HOOK.with(|h| *h.borrow_mut() = Some((race, Box::new(competitor))));
    }

    /// Record that the side that lost `race` found the other side's work
    /// under the writer and took it as done. Set only in that branch, so a
    /// hook that moves ahead of the check it races leaves it unset; and not
    /// while the competitor runs, whose own branches are not the loser's.
    pub(crate) fn absorbed(race: Race) {
        if COMPETING.with(|c| c.get()) > 0 {
            return;
        }
        ABSORBED.with(|a| a.set(a.get() | 1 << race as u32));
    }

    /// Count a `WriterHolder::Replication` write transaction opened on this
    /// thread. Called from `begin_write` alone, so nothing can open one
    /// without being counted.
    pub(crate) fn replication_write_opened() {
        REPLICATION_WRITES.with(|w| w.set(w.get() + 1));
    }

    /// Replication write transactions opened on this thread so far.
    pub(crate) fn replication_writes_opened() -> u64 {
        REPLICATION_WRITES.with(|w| w.get())
    }

    /// Whether this thread has absorbed `race` since the last `at`.
    pub(crate) fn was_absorbed(race: Race) -> bool {
        ABSORBED.with(|a| a.get()) & 1 << race as u32 != 0
    }

    /// Run `outer`, with `competitor` run inside it at `race`, and hand back
    /// both results. Fails if the competitor never ran, so a removed hook
    /// cannot pass; [`assert_absorbed`] catches one that has moved.
    pub(crate) fn race<T, C: 'static>(
        race: Race,
        competitor: impl FnOnce() -> C + 'static,
        outer: impl FnOnce() -> T,
    ) -> (T, C) {
        let slot = std::rc::Rc::new(RefCell::new(None));
        let into = std::rc::Rc::clone(&slot);
        at(race, move || *into.borrow_mut() = Some(competitor()));
        let outcome = outer();
        let competed = slot
            .take()
            .unwrap_or_else(|| panic!("the race was never reached, so nothing competed: {race:?}"));
        (outcome, competed)
    }

    /// For the end of a race test, after its outcomes are asserted: the side
    /// that lost took the branch that absorbs the race. Asserted last, so a
    /// fix that is removed fails on the outcome it breaks, and only a hook
    /// that has moved ahead of its check, where every outcome is fine because
    /// nothing raced, fails here.
    pub(crate) fn assert_absorbed(race: Race) {
        assert!(
            was_absorbed(race),
            "the competitor ran, but the side that lost did not take the branch that absorbs \
             it: the hook has moved away from the check it races: {race:?}"
        );
    }

    pub(crate) fn reach(race: Race) {
        let hook = HOOK.with(|h| {
            let mut h = h.borrow_mut();
            match h.take() {
                Some((at, hook)) if at == race => Some(hook),
                other => {
                    *h = other;
                    None
                }
            }
        });
        if let Some(hook) = hook {
            // A depth, not a flag: a competitor that reaches a hook of its
            // own is still competing when that inner one returns.
            COMPETING.with(|c| c.set(c.get() + 1));
            hook();
            COMPETING.with(|c| c.set(c.get() - 1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use kimmy_core::DocId;
    use kimmy_core::Epoch;

    const BATCH: usize = 1024;
    const DAY: u64 = 24 * 60 * 60;

    use crate::gc::RetentionPolicy;

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    /// The parked stop's two facts are final with the batch's last commit, as the other stops' are (ADR-148): a batch whose last
    /// commit fails reports neither. Here, because the door that returns nothing on an error takes no outcome of the caller's.
    #[test]
    fn a_batch_whose_last_commit_fails_reports_no_parked_stop() {
        use crate::parked_stop_tests::{Parks, world};
        let deliver = |fail: bool| {
            let w = world(Parks::Binding);
            w.m.apply_batch(std::slice::from_ref(&w.event)).unwrap();
            if fail {
                count_hooks::fail_next(count_hooks::Fail::BeforeLastCommit);
            }
            let mut outcome = SyncOutcome::default();
            let applied =
                w.m.apply_batch_absorbing_into(std::slice::from_ref(&w.write), None, &mut outcome);
            assert_eq!(applied.is_err(), fail, "{applied:?}");
            assert!(!count_hooks::armed(), "premise: the failure was taken");
            (outcome.parked_stop, outcome.parked_stop_at, w.write.stamp)
        };
        let (count, at, left) = deliver(false);
        assert_eq!((count, at), (1, Some(left)), "CONTROL: with no failure both are reported");
        let (count, at, _) = deliver(true);
        assert_eq!((count, at), (0, None), "the commit failed: neither is");
    }

    /// The race route of the release (mutant B11): a window and a bare batch apply one binding at once; both look before the writer and
    /// find it missing. The bare batch takes the writer first and parks it (information, its entry held out of position); the window
    /// then finds the entry held under the writer, aborts, and releases the mark: the binding takes effect in that release.
    #[test]
    fn a_window_that_finds_its_binding_held_by_a_competing_apply_releases_it_with_its_effect() {
        use kimmy_core::{CollectionBind, MergePolicy, OpKind};
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = Arc::new(b);
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        a.create_stage("app", "orders.__stg.a1", MergePolicy::Document, deadline).unwrap();
        let creation = a
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .pop()
            .unwrap();
        b.apply_batch(std::slice::from_ref(&creation)).unwrap();
        let bind = OplogEntry {
            stamp: Stamp::new(Hlc::new(creation.stamp.hlc.wall_ms + 1, 0), a.node_id(), a.epoch()),
            kind: OpKind::BindCollection,
            collection: CollectionId::derive("app", "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: "app".into(),
                    name: "orders".into(),
                    physical: "orders.__stg.a1".into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let competing = (Arc::clone(&b), bind.clone());
        let (outer, competitor) = race_hooks::race(
            race_hooks::Race::DdlAppend,
            move || competing.0.apply_ddl(&competing.1, crate::engine::Position::Raise).unwrap(),
            || b.apply_ddl(&bind, crate::engine::Position::pushed(b.origin())).unwrap(),
        );
        assert!(matches!(competitor, DdlOutcome::Parked), "{competitor:?}");
        assert!(matches!(outer, DdlOutcome::Held), "{outer:?}");
        assert_eq!(b.held_marks().unwrap(), 0, "released: the hold is gone");
        let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
        let in_effect = crate::register::timeline(&txn, "app", "orders").unwrap().events().len();
        let parked = crate::register::parked(&txn, "app", "orders").unwrap().events().len();
        txn.abort().unwrap();
        assert_eq!((in_effect, parked), (1, 0), "released: in effect, and no longer information");
        race_hooks::assert_absorbed(race_hooks::Race::DdlAppend);
    }

    /// A register event never arrives as a held entry (ADR-272, decision 13): under `Position::Hold` it is refused by name, and
    /// nothing is appended, stored or witnessed.
    #[test]
    fn a_binding_under_hold_is_refused_by_name_and_nothing_is_written() {
        use kimmy_core::{CollectionBind, MergePolicy, OpKind};
        let (a, _da) = engine();
        let (b, _db) = engine();
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        a.create_stage("app", "orders.__stg.a1", MergePolicy::Document, deadline).unwrap();
        let creation = a
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .pop()
            .unwrap();
        b.apply_batch(std::slice::from_ref(&creation)).unwrap();
        let bind = OplogEntry {
            stamp: Stamp::new(Hlc::new(creation.stamp.hlc.wall_ms + 1, 0), a.node_id(), a.epoch()),
            kind: OpKind::BindCollection,
            collection: CollectionId::derive("app", "orders"),
            doc_id: None,
            body: Some(
                bson::serialize_to_vec(&CollectionBind {
                    db: "app".into(),
                    name: "orders".into(),
                    physical: "orders.__stg.a1".into(),
                })
                .unwrap(),
            ),
            meta: None,
        };
        let refused = b.apply_ddl(&bind, crate::engine::Position::Hold);
        match refused {
            Err(crate::StorageError::Corrupt(why)) => {
                assert!(why.contains("holds its entry out of position"), "{why}")
            }
            other => panic!("expected a refusal by name, got {other:?}"),
        }
        let held =
            b.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        assert!(held.iter().all(|e| e.kind != OpKind::BindCollection), "nothing was appended");
        assert_eq!(b.held_marks().unwrap(), 0);
    }

    /// One direction of an anti-entropy round: pull into `into` from `from`.
    fn pull(into: &Engine, from: &Engine) -> SyncOutcome {
        let mine = into.version_vector().unwrap();
        let theirs = from.version_vector().unwrap();
        match mine.behind(&theirs) {
            Some(start) => {
                let entries = from
                    .entries_for_peer(start, BATCH, crate::WalkScope::Background)
                    .unwrap()
                    .entries;
                into.apply_batch(&entries).unwrap()
            }
            None => SyncOutcome::default(),
        }
    }

    /// A full round, both directions, as two peers would run it.
    fn sync(a: &Engine, b: &Engine) {
        pull(a, b);
        pull(b, a);
    }

    /// One direction of a *transport-shaped* round: what `sync_once` does,
    /// between two engines in one process. Unlike [`pull`], this asks against
    /// the witnessed vector and records what the batch proved, so it can show
    /// a round making progress — or failing to.
    fn round(into: &Engine, from: &Engine, limit: usize) -> SyncOutcome {
        round_window(into, from, limit).0
    }

    /// [`round`], also handing back the window the peer served, for tests that
    /// assert on where it ended rather than on what it carried.
    fn round_window(into: &Engine, from: &Engine, limit: usize) -> (SyncOutcome, OplogWindow) {
        let mine = into.witnessed_vector().unwrap();
        let theirs = from.version_vector().unwrap();
        match mine.behind(&theirs) {
            Some(start) => {
                let window =
                    from.entries_for_peer(start, limit, crate::WalkScope::Background).unwrap();
                let outcome = into
                    .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
                    .unwrap();
                let mine = into.witnessed_vector().unwrap();
                let now = crate::engine::physical_now_ms();
                (SyncOutcome { lag_ms: lag_behind_ms(&mine, &theirs, now), ..outcome }, window)
            }
            None => (SyncOutcome::default(), OplogWindow { exhausted: true, ..Default::default() }),
        }
    }

    /// A window ends by the bytes of what it holds, also within a commit, whichever walk reads it. It says that it is not
    /// the tail and how far it came, so a peer that takes one after the other gets every entry and never claims one that it
    /// was not sent. A peer that says what it holds gets each once, and one that does not gets the last one again.
    #[test]
    fn a_window_of_large_entries_ends_by_their_bytes_and_a_peer_gets_every_one() {
        const LARGE: i64 = 40;
        for policy in [kimmy_core::MergePolicy::Document, kimmy_core::MergePolicy::Field] {
            for by_keys in [false, true] {
                let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
                let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
                let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();
                let coll = a.create_collection_with_policy("app", "docs", policy, None).unwrap();
                round_window(&b, &a, BATCH);
                // One commit of many, two that are each about a window, and small ones behind them.
                let text = "x".repeat(1_000_000);
                let many = (0..LARGE).map(|id| doc! { "_id": id, "text": &text }).collect();
                a.insert_many(&coll, many).unwrap();
                let text = text.repeat(16);
                for id in [LARGE, LARGE + 1] {
                    a.insert(&coll, doc! { "_id": id, "text": &text, "more": "x".repeat(700_000) })
                        .unwrap();
                }
                let small = (LARGE + 2..LARGE + 30).map(|id| doc! { "_id": id }).collect();
                a.insert_many(&coll, small).unwrap();

                let what = format!("{policy:?}, by keys: {by_keys}");
                let theirs = a.version_vector().unwrap();
                let mut sent = Vec::new();
                let mut windows = Vec::new();
                loop {
                    let mine = b.witnessed_vector().unwrap();
                    let Some(from) = mine.behind(&theirs) else { break };
                    let held = by_keys.then_some(&mine);
                    let window = a
                        .entries_for_peer_holding(from, BATCH, held, WalkScope::Background)
                        .unwrap();
                    let last = window.entries.last().unwrap().stamp;
                    assert_eq!((window.scanned_to, window.passed_through), (last.hlc, None));
                    let held = |entries: &[OplogEntry]| -> usize {
                        entries
                            .iter()
                            .flat_map(|e| [&e.body, &e.meta])
                            .flatten()
                            .map(Vec::len)
                            .sum()
                    };
                    let again = window.entries.iter().filter(|e| e.stamp.hlc <= from).count();
                    assert_eq!(again, usize::from(!by_keys), "{what}");
                    let before_the_last = &window.entries[again..window.entries.len() - 1];
                    assert!(held(before_the_last) < SERVED_WINDOW_BYTES, "{what}");
                    assert_eq!(window.exhausted, held(&window.entries) < SERVED_WINDOW_BYTES);
                    assert!(last.hlc > from, "{what}: it comes further");
                    b.apply_peer_batch(
                        &theirs,
                        &window.entries,
                        window.scanned_to,
                        window.exhausted,
                    )
                    .unwrap();
                    // What it now claims is what it was sent, and no more.
                    let claimed = b.witnessed_vector().unwrap().get(a.origin());
                    if !window.exhausted {
                        assert_eq!(claimed, last.hlc, "{what}");
                    }
                    windows.push(window.entries.len());
                    let new = window.entries.into_iter().skip(again);
                    sent.extend(new.filter_map(|entry| entry.doc_id));
                }
                let all: Vec<DocId> = (0..LARGE + 30).map(DocId::Int64).collect();
                assert_eq!(sent, all, "{what}: each once, in order");
                assert!(windows.len() >= 4, "{what}: {windows:?}");
                assert_eq!(b.live_count(&coll).unwrap(), all.len() as u64, "{what}");
                for id in [0, LARGE - 1, LARGE, LARGE + 1] {
                    let id = DocId::Int64(id);
                    assert_eq!(b.get(&coll, &id).unwrap(), a.get(&coll, &id).unwrap(), "{what}");
                }
            }
        }
    }

    /// [`round_window`] with something happening on the peer *between* the
    /// two reads a transport round makes of it: the vector it advertises,
    /// then the window it serves. On the wire those are two frames, and the
    /// peer keeps applying batches of its own in between — under load, for
    /// seconds. `gap` is what the peer does in that interval.
    fn round_with_gap(
        into: &Engine,
        from: &Engine,
        limit: usize,
        gap: impl FnOnce(),
    ) -> (SyncOutcome, OplogWindow) {
        let mine = into.witnessed_vector().unwrap();
        let theirs = from.version_vector().unwrap();
        gap();
        match mine.behind(&theirs) {
            Some(start) => {
                let window =
                    from.entries_for_peer(start, limit, crate::WalkScope::Background).unwrap();
                let outcome = into
                    .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
                    .unwrap();
                (outcome, window)
            }
            None => (SyncOutcome::default(), OplogWindow { exhausted: true, ..Default::default() }),
        }
    }

    /// The highest stamp `into` has witnessed at any origin the peer
    /// advertised — what "the witness has not advanced past the window" is
    /// asserted against.
    ///
    /// Origins the peer never named are excluded deliberately: merging a
    /// colliding write mints the receiver's *own* `UniqueViolation` entry
    /// (ADR-029), stamped now, and that stamp is the receiver's business
    /// rather than anything the peer's window claimed.
    fn witnessed_of(into: &Engine, theirs: &VersionVector) -> Hlc {
        let mine = into.witnessed_vector().unwrap();
        theirs.iter().map(|(node, _)| mine.get(node)).max().unwrap_or(Hlc::ZERO)
    }

    /// A stamp just above everything `engine` holds.
    ///
    /// An injected entry has to sort *after* the collection it belongs to, or
    /// a peer reads it before it has the collection and counts it as an
    /// unknown one instead of applying it — which would make a document go
    /// missing for a reason that has nothing to do with what is under test.
    fn just_above(engine: &Engine) -> Hlc {
        let head =
            engine.version_vector().unwrap().iter().map(|(_, hlc)| hlc).max().unwrap_or(Hlc::ZERO);
        Hlc::new(head.wall_ms + 1, 0)
    }

    /// A window ending at `wall`, from a node that sorts at or after every
    /// origin these tests advertise — so they pin the rule itself, and not
    /// the tie-break at the window's end, which
    /// `coverage_at_a_windows_end_does_not_claim_a_tie_from_a_later_node`
    /// pins on its own.
    fn window_end(wall: u64) -> Stamp {
        Stamp::new(Hlc::new(wall, 0), kimmy_core::NodeId::from_bytes([0xff; 16]), Epoch::MAX)
    }

    /// The tie at a window's last HLC, by epoch (the Step 1 point of the review, D2): the entry
    /// of `(n, e2)` at the last HLC sorts after the window's last key `(h, n, e1)` when `e2 > e1`,
    /// so it was not examined and is raised only to the predecessor; `(n, e0)`, `e0 < e1`, sorts
    /// before it and was.
    #[test]
    fn a_tie_at_a_windows_end_is_decided_by_the_epoch_in_oplog_key_order() {
        let node = kimmy_core::NodeId::from_bytes([5; 16]);
        let at = Hlc::new(1_000, 3);
        let (e0, e1, e2) = (Epoch::from_u64(1), Epoch::from_u64(2), Epoch::from_u64(3));
        let (before, last, after) =
            (Origin::new(node, e0), Origin::new(node, e1), Origin::new(node, e2));
        let later_node = Origin::new(kimmy_core::NodeId::from_bytes([6; 16]), e0);
        let mut theirs = VersionVector::new();
        for origin in [before, last, after, later_node] {
            theirs.insert(origin, Hlc::new(5_000, 0));
        }

        let stop = Stamp::new(at, node, e1);
        let through = coverage_up_to(&theirs, WindowEnd::Through(stop));
        assert_eq!(through.get(before), at, "an earlier epoch's entry at the stamp was examined");
        assert_eq!(through.get(last), at, "the entry itself was delivered");
        assert_eq!(through.get(after), at.predecessor(), "a later epoch's tie was not examined");
        assert_eq!(through.get(later_node), at.predecessor(), "nor a later node's");

        let before_it = coverage_up_to(&theirs, WindowEnd::Before(stop));
        assert_eq!(before_it.get(before), at);
        assert_eq!(before_it.get(last), at.predecessor(), "the entry itself was not taken");
        assert_eq!(before_it.get(after), at.predecessor());
    }

    /// A node-only comparison would read the three epochs alike; whole origins do not, and
    /// the order of origins is the order of the oplog's keys.
    mod coverage_order {
        use proptest::prelude::*;

        use super::*;

        fn any_stamp() -> impl Strategy<Value = Stamp> {
            // few values on every axis, so ties at the same HLC and the same node are common
            (1u64..6, 0u16..2, 0u8..3, 0u64..3).prop_map(|(wall, counter, node, epoch)| {
                Stamp::new(
                    Hlc::new(wall * 100, counter),
                    kimmy_core::NodeId::from_bytes([node; 16]),
                    Epoch::from_u64(epoch),
                )
            })
        }

        proptest! {
            /// Against a brute-force served set: serve the first `limit` entries of a log in key
            /// order; every entry served is covered by the answer and no entry left out is.
            /// An entry the answer covered and the window left out would be skipped for good.
            #[test]
            fn a_window_covers_exactly_the_entries_it_served(
                stamps in prop::collection::btree_set(any_stamp(), 1..24),
                limit in 1usize..24,
                before in any::<bool>(),
            ) {
                let log: Vec<Stamp> = stamps.into_iter().collect(); // key order
                let mut theirs = VersionVector::new();
                for stamp in &log {
                    theirs.observe(*stamp);
                }
                let limit = limit.min(log.len());
                let (served, rest) = log.split_at(limit);
                // `Through` the last entry served, or `Before` the first one left out
                let end = match (before, rest.first()) {
                    (true, Some(next)) => WindowEnd::Before(*next),
                    _ => WindowEnd::Through(*served.last().unwrap()),
                };
                let covered = coverage_up_to(&theirs, end);
                for stamp in served {
                    prop_assert!(
                        stamp.hlc <= covered.get(stamp.origin()),
                        "served {stamp:?} is not covered by {covered:?}"
                    );
                }
                for stamp in rest {
                    prop_assert!(
                        stamp.hlc > covered.get(stamp.origin()),
                        "{stamp:?} was not served but {covered:?} covers it: a skip"
                    );
                }
            }
        }
    }

    #[test]
    fn an_exhausted_window_proves_the_whole_advertised_vector() {
        let mut theirs = VersionVector::new();
        let origin =
            kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
        theirs.insert(origin, Hlc::new(5_000, 0));
        assert_eq!(coverage_up_to(&theirs, WindowEnd::Exhausted), theirs);
    }

    #[test]
    fn a_truncated_window_proves_every_origin_up_to_the_stamp_it_reached() {
        // Three advertised origins: one whose coverage ends before the window
        // does, one inside it, one beyond. Only the last is clipped.
        let early = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([1; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let inside = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([2; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let beyond = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([3; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let mut theirs = VersionVector::new();
        theirs.insert(early, Hlc::new(1_000, 0));
        theirs.insert(inside, Hlc::new(2_500, 0));
        theirs.insert(beyond, Hlc::new(9_000, 0));
        let stranger =
            kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);

        // A window the peer stopped scanning at 3_000 because its batch filled.
        let covered = coverage_up_to(&theirs, WindowEnd::Through(window_end(3_000)));
        assert_eq!(covered.get(early), Hlc::new(1_000, 0), "never past what the peer holds");
        assert_eq!(covered.get(inside), Hlc::new(2_500, 0));
        assert_eq!(covered.get(beyond), Hlc::new(3_000, 0), "clipped to the window end");
        assert_eq!(covered.get(stranger), Hlc::ZERO, "an unadvertised origin is not claimed");
    }

    #[test]
    fn a_window_short_of_the_tail_claims_only_what_it_scanned() {
        // A window whose end lies far below what the peer advertises. Reading
        // that as "the whole tail" — which counting entries did, for any batch
        // under the limit — is finding 14 in one line, so the rule takes the
        // peer's stated end instead (ADR-127).
        //
        // This is the rule as a pure function, given what it is told. What a
        // *batch* is allowed to tell it is a separate question, decided in
        // `apply_peer_batch` and pinned by
        // `a_peer_that_over_reports_its_window_claims_only_what_it_sent` and
        // `a_window_that_carried_nothing_and_is_not_a_tail_claims_nothing`.
        let origin = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([1; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let mut theirs = VersionVector::new();
        theirs.insert(origin, Hlc::new(9_000, 0));

        let covered = coverage_up_to(&theirs, WindowEnd::Through(window_end(2_000)));
        assert_eq!(covered.get(origin), Hlc::new(2_000, 0));
        assert_ne!(covered, theirs, "an empty batch must not absorb the peer's vector");
    }

    fn entry_from(origin: kimmy_core::Origin, hlc: Hlc) -> OplogEntry {
        OplogEntry {
            stamp: kimmy_core::Stamp::new(hlc, origin.node, origin.epoch),
            kind: OpKind::Insert,
            collection: kimmy_core::CollectionId::derive("db", "c"),
            doc_id: Some(DocId::String("x".into())),
            body: None,
            meta: None,
        }
    }

    #[test]
    fn a_stamp_that_never_ships_cannot_pin_a_peer_behind_a_full_batch() {
        // The production livelock (ADR-082), at its smallest.
        //
        // A's newest own stamp is a unique-violation entry: locally stamped,
        // advertised in A's vector, and never shipped (ADR-029). *Before* it,
        // in stamp order, A holds more than one batch of entries replicated
        // from C — which B has already witnessed directly from C. So B trails
        // A at one origin, A itself, from a floor below all of C's entries;
        // every window served from that floor is full of entries B has seen,
        // and the violation that would end the window sits beyond it.
        //
        // The order matters for the *shape* of the reproduction, not for the
        // rule any more: the pin needs the unshippable stamp past a window the
        // batch limit truncates. A violation inside the window no longer
        // shortens the batch — the cap is spent after the filter (ADR-126) —
        // and the window's end is the peer's own report rather than a
        // deduction from the count (ADR-127).
        const LIMIT: usize = 8;
        const DOCS: usize = 3 * LIMIT + 1;

        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();

        // (1) A creates the schema and one document; B witnesses A that far.
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        assert!(round(&b, &a, LIMIT).total() > 0);
        let floor = b.witnessed_vector().unwrap().get(a.origin());
        assert!(floor > Hlc::ZERO);

        // (2) C writes more than a batch; A and B both take all of it from C.
        c.create_collection("shop", "orders").unwrap();
        let cc = c.get_collection("shop", "orders").unwrap();
        for i in 0..DOCS {
            c.insert(&cc, doc! { "_id": format!("c{i}"), "email": format!("{i}@c") }).unwrap();
        }
        for _ in 0..(DOCS / LIMIT + 2) {
            round(&a, &c, LIMIT);
            round(&b, &c, LIMIT);
        }
        assert!(a.witnessed_vector().unwrap().covers(&c.version_vector().unwrap()));
        assert!(b.witnessed_vector().unwrap().covers(&c.version_vector().unwrap()));

        // (3) A records a violation: its newest own stamp, never shipped, and
        // stamped after everything C wrote.
        let clash = OplogEntry {
            stamp: kimmy_core::Stamp::new(
                Hlc::new(9_000, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: ca.id,
            doc_id: Some(DocId::String("remote".into())),
            body: Some(
                bson::serialize_to_vec(&doc! { "_id": "remote", "email": "clash@x" }).unwrap(),
            ),
            meta: None,
        };
        a.apply_remote(&ca, &clash).unwrap();
        assert_eq!(a.unique_violations(), 1);
        let a_adv = a.version_vector().unwrap();
        assert!(a_adv.get(a.origin()) > c.version_vector().unwrap().get(c.origin()));
        let shippable =
            a.entries_for_peer(floor, usize::MAX, crate::WalkScope::Background).unwrap().entries;
        assert!(shippable.len() > LIMIT, "more than one full window lies under the violation");

        // B trails A, and the floor it would resume from is under all of it.
        assert!(b.witnessed_vector().unwrap().behind(&a_adv).is_some());

        // (4) Rounds from A must terminate, each consuming a window.
        let budget = DOCS / LIMIT + 4;
        let mut rounds = 0;
        let mut last = SyncOutcome::default();
        while rounds < budget {
            rounds += 1;
            last = round(&b, &a, LIMIT);
            if b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()) {
                break;
            }
        }
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "B never caught up with A in {budget} rounds; last round: {last:?}"
        );
        assert_eq!(last.lag_ms, 0, "and the gauge reads caught-up");
        assert_eq!(
            round(&b, &a, LIMIT),
            SyncOutcome::default(),
            "a further round transfers nothing"
        );
        // Nothing was invented and nothing lost: every document C wrote, A's
        // own, and the clashing remote one — a violation is reported, not
        // rejected (ADR-029), so it is a document on every node.
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap() as usize, DOCS + 2);
    }

    /// A peer holding a withheld `UniqueViolation` near the head of its oplog,
    /// with `docs` ordinary documents behind it: finding 14's preconditions,
    /// at engine scale.
    ///
    /// The oplog it leaves, in stamp order, is the merged colliding write, the
    /// collection, the index, the local document, **the violation**, and then
    /// the documents — so a window of eight or so entries read from the start
    /// contains the violation and is still truncated by the cap.
    fn peer_with_a_violation_in_its_first_window(a: &Engine, docs: usize) -> CollectionMeta {
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "local", "email": "clash@x" }).unwrap();

        // A merged write that collides on the unique index. It is applied like
        // any other — a violation is reported, not refused — and this node
        // mints its own `UniqueViolation` entry for it, which it will never
        // ship to a peer (ADR-029).
        let clash = OplogEntry {
            stamp: kimmy_core::Stamp::new(
                just_above(a),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: ca.id,
            doc_id: Some(DocId::String("remote".into())),
            body: Some(
                bson::serialize_to_vec(&doc! { "_id": "remote", "email": "clash@x" }).unwrap(),
            ),
            meta: None,
        };
        a.apply_remote(&ca, &clash).unwrap();
        assert_eq!(a.unique_violations(), 1, "the collision must have been recorded");

        for i in 0..docs {
            a.insert(&ca, doc! { "_id": format!("d{i}"), "email": format!("{i}@d") }).unwrap();
        }
        ca
    }

    #[test]
    fn a_withheld_violation_does_not_make_a_truncated_window_look_like_a_tail() {
        // Finding 14, at its smallest. The peer holds more than one window of
        // shippable entries and a withheld violation inside the first one.
        //
        // Spending the cap on entries that are then dropped made that first
        // window return `limit - 1`, and a batch shorter than the limit was
        // read as "the peer's whole tail" — so the receiver absorbed the
        // peer's entire vector, witnessing every entry behind the window
        // without applying one of them, and nothing ever re-served them.
        // Nothing errored, so no counter moved and no line was logged.
        const LIMIT: usize = 8;
        const DOCS: usize = 20;

        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = peer_with_a_violation_in_its_first_window(&a, DOCS);
        let theirs = a.version_vector().unwrap();

        // The first window, truncated at the cap.
        let (_, window) = round_window(&b, &a, LIMIT);
        assert_eq!(
            window.entries.len(),
            LIMIT,
            "the cap must be spent on entries that ship, not on one that is withheld"
        );
        assert!(!window.exhausted, "the peer's oplog is nowhere near its end");
        let delivered = window.entries.last().unwrap().stamp.hlc;

        assert!(
            witnessed_of(&b, &theirs) <= delivered,
            "the witness must not advance past the last stamp the window delivered"
        );
        assert!(
            !b.witnessed_vector().unwrap().covers(&theirs),
            "and the peer's tail must still be outstanding"
        );

        // The remainder arrives on the rounds that follow.
        let budget = (DOCS / LIMIT) + 4;
        for _ in 0..budget {
            round(&b, &a, LIMIT);
        }
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "B never caught up with A in {budget} rounds"
        );
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            DOCS + 2,
            "every document, the local one and the merged collision included"
        );
        assert_eq!(
            a.count(&ca, crate::WalkScope::Request).unwrap(),
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            "and the members agree"
        );
    }

    #[test]
    fn a_collection_created_inside_a_truncated_window_reaches_every_member() {
        // The end-to-end shape of finding 14 as it was observed: a collection
        // created on a member its peers were more than one batch behind, with
        // a violation already in the window. It existed on its origin holding
        // documents and answered 404 on the other two members forty-five
        // minutes later, which never list it — replication healthy throughout,
        // lag 0, every sync counter unmoved.
        const LIMIT: usize = 8;
        const DOCS: usize = 20;
        const LATE: usize = 3;

        let (a, _da) = engine();
        let (b, _db) = engine();
        peer_with_a_violation_in_its_first_window(&a, DOCS);

        // Created while the peer is behind by more than one window, so the
        // entry lands in the remainder the receiver used to witness away.
        let late = a.create_collection("shop", "late").unwrap();
        for i in 0..LATE {
            a.insert(&late, doc! { "_id": format!("n{i}") }).unwrap();
        }

        let budget = ((DOCS + LATE) / LIMIT) + 6;
        for _ in 0..budget {
            round(&b, &a, LIMIT);
        }

        let on_b = b
            .get_collection("shop", "late")
            .expect("the collection created behind the window must exist on the peer");
        assert_eq!(on_b.id, late.id, "and address the same storage");
        assert_eq!(
            b.count(&on_b, crate::WalkScope::Request).unwrap() as usize,
            LATE,
            "with the documents written into it"
        );
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "and the round has converged rather than merely got lucky"
        );
    }

    #[test]
    fn a_violation_stamp_does_not_pin_behind_for_ever() {
        // ADR-082's guard, kept honest. The fix above must not be reached by
        // reverting to "absorb only what was delivered": a stamp the peer
        // advertises and can never ship — its own `UniqueViolation` (ADR-029)
        // — would then pin `VersionVector::behind` at that origin's floor, and
        // once a full window of other entries sits after that floor every
        // round re-serves the same already-witnessed window for the life of
        // the cluster. Observed as `applied=0, superseded=1021` every five
        // seconds, with the lag gauge reading the cluster's age.
        //
        // Converging is necessary but not sufficient to show the fix is
        // there, and on its own it does not discriminate: once the scan
        // reaches the violation at the oplog's head, `scanned_to` is the
        // peer's newest stamp, so clipping each origin to it happens to give
        // the same answer as absorbing the peer's vector. The two rules only
        // differ where the peer advertises an origin **above** its own oplog
        // head, which is not a hypothetical — a snapshot grants coverage for
        // entries the node will never hold (ADR-036), and retention collects
        // the log out from under a vector that persists (ADR-097). The last
        // stage below puts the converged round's own window against exactly
        // that vector.
        const LIMIT: usize = 8;
        const DOCS: usize = 3 * LIMIT + 1;

        let (a, _da) = engine();
        let (b, _db) = engine();

        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        for i in 0..DOCS {
            a.insert(&ca, doc! { "_id": format!("d{i}"), "email": format!("{i}@d") }).unwrap();
        }

        // A's newest own stamp: minted now, so it sits after every entry above
        // and more than one window of shippable entries lies under it.
        let clash = OplogEntry {
            stamp: kimmy_core::Stamp::new(
                just_above(&a),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: ca.id,
            doc_id: Some(DocId::String("remote".into())),
            body: Some(
                bson::serialize_to_vec(&doc! { "_id": "remote", "email": "clash@x" }).unwrap(),
            ),
            meta: None,
        };
        a.apply_remote(&ca, &clash).unwrap();
        assert_eq!(a.unique_violations(), 1);

        let pinning = a.version_vector().unwrap().get(a.origin());
        let shippable = a
            .entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
            .unwrap()
            .entries;
        assert!(shippable.len() > LIMIT, "more than one full window lies under the violation");
        assert!(
            shippable.iter().all(|e| e.stamp.hlc < pinning),
            "the stamp that pins is the one A never ships"
        );

        let budget = DOCS / LIMIT + 6;
        let mut rounds = 0;
        let mut last = OplogWindow::default();
        while rounds < budget {
            rounds += 1;
            last = round_window(&b, &a, LIMIT).1;
            if b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()) {
                break;
            }
        }

        assert_eq!(
            b.witnessed_vector().unwrap().get(a.origin()),
            pinning,
            "B must absorb the advertised stamp it can never be sent, or it asks for ever"
        );
        assert_eq!(
            round(&b, &a, LIMIT),
            SyncOutcome::default(),
            "a further round transfers nothing"
        );
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            DOCS + 2,
            "and nothing was lost getting there"
        );

        // The discriminating half. The round that finished the catch-up ran
        // off the end of A's oplog, and *that* is what proves coverage of
        // everything A advertised — not the stamp the scan happened to stop
        // on. Put the same window against a peer advertising an origin above
        // its own log, the shape a snapshot or a retention pass leaves behind:
        // absorbing answers `granted`, and clipping to the window's end
        // answers `w.scanned_to`, which would pin `behind` at that origin's
        // floor for ever — the livelock ADR-082 exists to prevent.
        assert!(last.exhausted, "the round that caught B up must have reached A's tail");
        let mut advertised = a.version_vector().unwrap();
        let granted =
            kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
        let beyond = Hlc::new(last.scanned_to.wall_ms + 60_000, 0);
        advertised.insert(granted, beyond);
        assert!(beyond > last.scanned_to, "only above the window's end do the two rules differ");

        let covered = coverage_up_to(&advertised, WindowEnd::Exhausted);
        assert_eq!(
            covered.get(granted),
            beyond,
            "an exhausted window proves every origin the peer advertised, including one \
             whose entries are not in its oplog at all"
        );
        assert_ne!(
            covered.get(granted),
            last.scanned_to,
            "clipping to the window's end instead would leave that origin pinned"
        );
    }

    #[test]
    fn a_peer_that_over_reports_its_window_claims_only_what_it_sent() {
        // ADR-127 moved the window's end from something this node computes to
        // something the peer asserts, and nothing on the wire is checked by
        // being written down. A sender that trimmed a batch in place — the
        // temptation the `Fits::Only` path creates — while reporting the end
        // it had scanned to would hand the receiver finding 14 from one wrong
        // field: the entries it dropped witnessed away, `behind` reporting
        // nothing missing, and no round ever asking again.
        const DOCS: usize = 20;

        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..DOCS {
            a.insert(&ca, doc! { "_id": format!("d{i}") }).unwrap();
        }

        let theirs = a.version_vector().unwrap();
        let whole =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        assert!(whole.exhausted);
        let head = whole.scanned_to;

        // Three entries — the collection and two documents — served with the
        // oplog's head as the window's end.
        let trimmed = &whole.entries[..3];
        b.apply_peer_batch(&theirs, trimmed, head, false).unwrap();

        let cb = b.get_collection("shop", "orders").expect("the creation was in the three");
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            2,
            "only two documents were actually sent"
        );
        assert!(
            !b.witnessed_vector().unwrap().covers(&theirs),
            "so the peer's tail must still be outstanding, whatever the peer claimed"
        );
        assert_eq!(
            witnessed_of(&b, &theirs),
            trimmed.last().unwrap().stamp.hlc,
            "the window is worth exactly what it carried"
        );

        // And the rest is still served, which is the point of refusing the claim.
        let budget = DOCS + 2;
        for _ in 0..budget {
            round(&b, &a, 8);
        }
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            DOCS,
            "every document arrives on a later round"
        );
    }

    #[test]
    fn a_window_that_carried_nothing_and_is_not_a_tail_claims_nothing() {
        // The worse half of the same hole, and the one the exemption used to
        // let through: a peer that hands over *no* entries while naming a
        // window end absorbs the receiver's whole view of it in exchange for
        // nothing, and no later round asks again.
        //
        // A correct sender cannot produce this. `read_oplog_from_where` stops
        // only after keeping an entry, so a window that is not exhausted holds
        // exactly `limit` entries — never zero. So the state is always a
        // broken or hostile peer, which is the argument for clamping it rather
        // than for trusting it.
        const DOCS: usize = 20;

        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..DOCS {
            a.insert(&ca, doc! { "_id": format!("d{i}") }).unwrap();
        }

        let theirs = a.version_vector().unwrap();
        let whole =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        assert!(whole.exhausted);

        let outcome = b.apply_peer_batch(&theirs, &[], whole.scanned_to, false).unwrap();

        // The wait for the writer is a timing, not something the batch did:
        // an empty window still opens a transaction for its vector, so it is
        // not zero. Bounded rather than ignored, since nothing holds the
        // writer here.
        assert!(outcome.writer_wait < std::time::Duration::from_secs(1), "{outcome:?}");
        assert_eq!(
            outcome,
            SyncOutcome { writer_wait: outcome.writer_wait, ..SyncOutcome::default() },
            "nothing was applied, because nothing came"
        );
        assert_eq!(witnessed_of(&b, &theirs), Hlc::ZERO, "and nothing may be claimed for it");
        assert!(
            !b.witnessed_vector().unwrap().covers(&theirs),
            "the peer's whole vector must not be absorbed in exchange for an empty batch"
        );
        assert!(b.get_collection("shop", "orders").is_err(), "nothing arrived to create it");

        // Still fully servable afterwards, which is the property being bought.
        let budget = DOCS + 2;
        for _ in 0..budget {
            round(&b, &a, 8);
        }
        let cb = b.get_collection("shop", "orders").expect("a later round creates it");
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            DOCS,
            "and every document arrives"
        );
    }

    mod props {
        use kimmy_core::Epoch;
        use proptest::prelude::*;

        use super::*;

        proptest! {
            // Each case builds two real engines and runs a round per window,
            // so the count is modest; the deterministic tests above carry the
            // named shapes.
            #![proptest_config(ProptestConfig::with_cases(16))]

            /// However a peer's oplog mixes shippable entries with withheld
            /// ones, and whatever the batch limit, a window that did **not**
            /// exhaust the peer's oplog must never leave the receiver
            /// witnessing a stamp past the last one it was actually handed.
            ///
            /// That is the invariant finding 14 broke, stated without
            /// reference to how many entries happened to arrive — which is
            /// the whole point of ADR-127.
            #[test]
            fn a_window_that_is_not_a_tail_never_witnesses_past_what_it_delivered(
                collides in prop::collection::vec(any::<bool>(), 1..24),
                limit in 2usize..9,
            ) {
                let (a, _da) = engine();
                let (b, _db) = engine();
                a.create_collection("shop", "orders").unwrap();
                a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
                let ca = a.get_collection("shop", "orders").unwrap();
                a.insert(&ca, doc! { "_id": "seed", "email": "clash@x" }).unwrap();

                // `true` merges a colliding write, which appends the write and
                // then this node's withheld violation entry after it; `false`
                // is an ordinary local insert. So the withheld entries land
                // wherever the generator put them.
                let origin = kimmy_core::NodeId::generate();
                for (i, collides) in collides.iter().enumerate() {
                    if *collides {
                        let id = format!("r{i}");
                        let entry = OplogEntry {
                            stamp: kimmy_core::Stamp::new(just_above(&a), origin, Epoch::ZERO),
                            kind: OpKind::Insert,
                            collection: ca.id,
                            doc_id: Some(DocId::String(id.clone())),
                            body: Some(
                                bson::serialize_to_vec(
                                    &doc! { "_id": id, "email": "clash@x" },
                                )
                                .unwrap(),
                            ),
                            meta: None,
                        };
                        a.apply_batch(&[entry]).unwrap();
                    } else {
                        a.insert(&ca, doc! { "_id": format!("l{i}"), "email": format!("{i}@l") })
                            .unwrap();
                    }
                }

                // A is quiet from here, so the vector it advertises is fixed
                // for every round below.
                let theirs = a.version_vector().unwrap();
                let budget = collides.len() * 2 + 8;
                let mut rounds = 0;
                while b.witnessed_vector().unwrap().behind(&theirs).is_some() {
                    rounds += 1;
                    prop_assert!(rounds <= budget, "B never converged in {budget} rounds");

                    let (_, window) = round_window(&b, &a, limit);
                    if window.exhausted {
                        continue;
                    }
                    let delivered = window
                        .entries
                        .last()
                        .expect("a window that stopped at the cap shipped entries")
                        .stamp
                        .hlc;
                    prop_assert!(
                        witnessed_of(&b, &theirs) <= delivered,
                        "witnessed past the window: {:?} > {:?}",
                        witnessed_of(&b, &theirs),
                        delivered,
                    );
                }

                // And the point of the invariant: nothing was witnessed away.
                let cb = b.get_collection("shop", "orders").unwrap();
                prop_assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), a.count(&ca, crate::WalkScope::Request).unwrap());
            }
        }
    }

    #[test]
    fn a_fresh_engine_has_an_empty_vector() {
        let (engine, _dir) = engine();
        assert!(engine.version_vector().unwrap().is_empty());
    }

    #[test]
    fn lag_is_how_long_ago_the_newest_applied_entry_was_written() {
        use kimmy_core::{NodeId, Stamp};

        let origin = NodeId::generate();
        let mut mine = VersionVector::new();
        mine.observe(Stamp::new(Hlc::new(10_000, 0), origin, Epoch::ZERO));
        let mut theirs = VersionVector::new();
        theirs.observe(Stamp::new(Hlc::new(17_500, 0), origin, Epoch::ZERO));

        // The peer holds newer, and the newest we have is 12 s old.
        assert_eq!(lag_behind_ms(&mine, &theirs, 22_000), 12_000, "12 s behind the clock");
        // It keeps growing while nothing arrives: the backlog is the same
        // width, the node is further behind.
        assert_eq!(lag_behind_ms(&mine, &theirs, 40_000), 30_000);
        assert_eq!(lag_behind_ms(&theirs, &mine, 40_000), 0, "being ahead is not lag");
        assert_eq!(lag_behind_ms(&mine, &mine, 40_000), 0, "caught up is zero");
    }

    #[test]
    fn a_bulk_backlog_reads_the_time_since_it_started_not_the_width_of_its_stamps() {
        // The finding ADR-122 fixes: a bulk insert mints its stamps within a
        // few hundred milliseconds, so the span of history a replica lacks
        // is under a second however many minutes it takes to drain. Held at
        // the bulk's first stamp, the peer at its last, thirty seconds on.
        use kimmy_core::{NodeId, Stamp};

        let origin = NodeId::generate();
        let first = Hlc::new(1_000_000, 0);
        let last = Hlc::new(1_000_300, 0);
        let mut mine = VersionVector::new();
        mine.observe(Stamp::new(first, origin, Epoch::ZERO));
        let mut theirs = VersionVector::new();
        theirs.observe(Stamp::new(last, origin, Epoch::ZERO));
        let now = first.wall_ms + 30_000;

        let span = last.wall_ms - first.wall_ms;
        assert_eq!(span, 300, "the old formula read the width of the stamps: 0 s on the gauge");
        assert_eq!(lag_behind_ms(&mine, &theirs, now), 30_000, "the node is 30 s behind");
    }

    #[test]
    fn lag_takes_the_worst_origin_not_the_sum() {
        use kimmy_core::{NodeId, Stamp};

        let (a, b) = (NodeId::generate(), NodeId::generate());
        let mut mine = VersionVector::new();
        mine.observe(Stamp::new(Hlc::new(1_000, 0), a, Epoch::ZERO));
        mine.observe(Stamp::new(Hlc::new(8_000, 0), b, Epoch::ZERO));
        let mut theirs = mine.clone();
        theirs.observe(Stamp::new(Hlc::new(2_000, 0), a, Epoch::ZERO));
        theirs.observe(Stamp::new(Hlc::new(9_000, 0), b, Epoch::ZERO));

        // An alert cares how far behind the worst origin is; summing origins
        // would report a cluster-wide write burst as one enormous lag. At
        // 10 s, `a` was last applied 9 s ago and `b` 2 s ago.
        assert_eq!(lag_behind_ms(&mine, &theirs, 10_000), 9_000);

        // An origin the peer is level on does not count, whatever its age:
        // catch up on `a` and only `b` is left.
        let mut level = mine.clone();
        level.observe(Stamp::new(Hlc::new(2_000, 0), a, Epoch::ZERO));
        assert_eq!(lag_behind_ms(&level, &theirs, 10_000), 2_000);
    }

    #[test]
    fn a_discarded_entry_still_counts_as_witnessed() {
        // The bug ADR-054 fixes, at its smallest. A losing write is processed
        // correctly and changes nothing, and the *witnessed* vector must move
        // over it, or the node re-requests that entry on every sync round for
        // the rest of its life. The log keeps it, marked as never applied
        // (ADR-275), so the *servable* vector moves with it: it can be served,
        // and no consumer is handed it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let coll_a = a.create_collection("db", "c").unwrap();
        let coll_b = b.create_collection("db", "c").unwrap();

        // B writes second, so B's stamp wins.
        a.insert(&coll_a, doc! { "_id": 1, "v": "from-a" }).unwrap();
        b.insert(&coll_b, doc! { "_id": 1, "v": "from-b" }).unwrap();

        let losing =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries;
        let outcome = b.apply_batch(&losing).unwrap();
        assert_eq!(outcome.applied, 0, "A's write must lose");
        assert!(outcome.superseded > 0);

        let a_origin = a.origin();
        let servable = b.version_vector().unwrap();
        let witnessed = b.witnessed_vector().unwrap();

        let discarded = losing
            .iter()
            .find(|entry| entry.kind == kimmy_core::OpKind::Insert)
            .expect("premise: the losing insert");
        assert_eq!(
            (servable.get(a_origin), witnessed.get(a_origin)),
            (discarded.stamp.hlc, discarded.stamp.hlc),
            "the discarded insert is seen, and can be served"
        );
        assert!(b.has_oplog_entry(&discarded.stamp).unwrap(), "because the log keeps it");
        let delivered =
            b.entries_for_delivery(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap();
        assert!(
            !delivered.entries.iter().any(|entry| entry.stamp == discarded.stamp),
            "and no consumer is handed it"
        );
        assert!(
            witnessed.get(a_origin) > Hlc::ZERO,
            "but B has seen it, and must not ask for it again"
        );
        assert_eq!(
            witnessed.behind(&a.version_vector().unwrap()),
            None,
            "B is not behind A any more; a second round would be pointless"
        );
        assert_eq!(
            lag_behind_ms(
                &witnessed,
                &a.version_vector().unwrap(),
                crate::engine::physical_now_ms()
            ),
            0,
            "and the gauge must read caught-up, because it is"
        );
    }

    #[test]
    fn a_withheld_violation_still_counts_as_witnessed() {
        // ADR-054's ground, which the test above no longer stands on: since
        // ADR-275 the loser is logged, so the servable vector moves with it.
        // An entry taken and never appended still exists: the peer's own
        // `UniqueViolation`, which it advertises and never ships (ADR-029).
        // The window's coverage takes its stamp, so the witnessed vector moves
        // over it, the servable one cannot, and it is not asked for again.
        let (a, _da) = engine();
        let (b, _db) = engine();
        peer_with_a_violation_in_its_first_window(&a, 0);
        let minted = a.version_vector().unwrap().get(a.origin());
        let shipped = a
            .entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
            .unwrap()
            .entries;
        assert!(
            shipped.iter().all(|e| e.stamp.hlc < minted),
            "premise: A's newest stamp is its violation, which it never ships"
        );

        round(&b, &a, BATCH);

        let witnessed = b.witnessed_vector().unwrap();
        assert_eq!(witnessed.get(a.origin()), minted, "B has seen the violation's stamp");
        assert!(b.version_vector().unwrap().get(a.origin()) < minted, "and cannot serve it");
        assert_eq!(
            witnessed.behind(&a.version_vector().unwrap()),
            None,
            "so B does not ask A for it again"
        );
    }

    #[test]
    fn replicated_ddl_is_witnessed_and_not_re_requested() {
        // The universal case. Applying a peer's schema change appends the
        // originating entry under its own stamp (`apply_ddl`), so the
        // servable vector moves for it — but before ADR-054 `behind` was
        // asked of the servable vector, which the bootstrap `root` insert's
        // last-writer-wins loss pinned below every peer's advertised vector,
        // so *every* cluster re-requested every DDL entry on every round,
        // forever — an idle three-node cluster merged 40 times in 20 seconds.
        // What this checks is the witnessed side: the entry is seen, and a
        // second round asks for nothing.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("db", "c").unwrap();

        let ddl = a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries;
        assert!(!ddl.is_empty(), "creating a collection logs an entry");
        let outcome = b.apply_batch(&ddl).unwrap();
        assert!(outcome.ddl > 0);

        assert_eq!(
            b.witnessed_vector().unwrap().behind(&a.version_vector().unwrap()),
            None,
            "a second round must find nothing left to ask for"
        );
    }

    #[test]
    fn an_origin_never_seen_contributes_no_lag() {
        use kimmy_core::{NodeId, Stamp};

        let mut theirs = VersionVector::new();
        theirs.observe(Stamp::new(Hlc::new(1_786_000_000_000, 0), NodeId::generate(), Epoch::ZERO));

        // The peer's vector holds only the *newest* stamp per origin, so an
        // origin this node has never seen has no honest gap to report —
        // `now − zero` would be the age of the epoch, a fifty-year lie a
        // joining node would alert on. Its lag becomes real with the first
        // applied batch.
        assert_eq!(lag_behind_ms(&VersionVector::new(), &theirs, 1_786_000_005_000), 0);
    }

    #[test]
    fn a_synced_pair_reports_zero_lag() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let coll = a.create_collection("app", "docs").unwrap();
        for i in 0..5 {
            a.insert(&coll, doc! { "_id": i, "n": i }).unwrap();
        }
        sync(&a, &b);
        let (va, vb) = (a.version_vector().unwrap(), b.version_vector().unwrap());
        // Long after the writes: caught up is zero however much time passes.
        let later = crate::engine::physical_now_ms() + DAY * 1_000;
        assert_eq!(lag_behind_ms(&vb, &va, later), 0, "a caught-up pair must read zero");
        assert_eq!(lag_behind_ms(&va, &vb, later), 0);
    }

    #[test]
    fn writing_advances_this_nodes_entry() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();

        let vector = engine.version_vector().unwrap();
        assert_eq!(vector.len(), 1);
        assert!(vector.get(engine.origin()) > Hlc::ZERO);
    }

    #[test]
    fn the_vector_is_rebuilt_when_it_disagrees_with_the_oplog() {
        // Derived state, so a database written before it existed is repaired
        // rather than refused.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let (node, expected) = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("db", "c").unwrap();
            engine.insert(&coll, doc! { "_id": 1 }).unwrap();
            (engine.origin(), engine.version_vector().unwrap())
        };

        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut versions = txn.open_table(crate::tables::OPLOG_VERSIONS).unwrap();
                versions.retain(|_, _| false).unwrap();
            }
            // A database written before the vector existed has no record that
            // it was verified, so the open walks (`crate::verified`).
            txn.delete_table(crate::tables::VECTOR_VERIFIED).unwrap();
            txn.commit().unwrap();
        }

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.version_vector().unwrap(), expected);
        assert!(reopened.version_vector().unwrap().get(node) > Hlc::ZERO);
    }

    #[test]
    fn two_engines_converge_after_one_round() {
        let (a, dir_a) = engine();
        let (b, dir_b) = engine();
        // Same names, so both derive the same collection id — the property that
        // makes any of this work at all.
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();

        a.insert(&ca, doc! { "_id": "from-a", "v": 1 }).unwrap();
        b.insert(&cb, doc! { "_id": "from-b", "v": 2 }).unwrap();

        sync(&a, &b);

        for (engine, coll) in [(&a, &ca), (&b, &cb)] {
            assert!(engine.get(coll, &DocId::String("from-a".into())).unwrap().is_some());
            assert!(engine.get(coll, &DocId::String("from-b".into())).unwrap().is_some());
        }
        drop((dir_a, dir_b));
    }

    #[test]
    fn a_second_round_transfers_nothing() {
        // Convergence has to be stable, or peers would ship the same entries
        // forever.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        sync(&a, &b);
        let second = pull(&b, &a);

        assert_eq!(second, SyncOutcome::default(), "a converged pair must exchange nothing");
    }

    #[test]
    fn conflicting_writes_converge_to_the_same_document() {
        // Both nodes write the same _id concurrently. LWW decides, and both
        // sides must land on the same winner.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();

        a.replace(&ca, &DocId::Int64(1), doc! { "_id": 1, "who": "a" }, true).unwrap();
        b.replace(&cb, &DocId::Int64(1), doc! { "_id": 1, "who": "b" }, true).unwrap();

        sync(&a, &b);
        sync(&a, &b);

        let from_a = a.get(&ca, &DocId::Int64(1)).unwrap().unwrap();
        let from_b = b.get(&cb, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(from_a, from_b, "both nodes must agree on the winner");
    }

    #[test]
    fn a_deletion_replicates_as_a_deletion() {
        // The tombstone is what stops the delete being undone by a peer that
        // still holds the document.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();

        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        sync(&a, &b);
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some());

        a.delete(&ca, &DocId::Int64(1)).unwrap();
        sync(&a, &b);

        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_none(), "the delete must replicate");
    }

    #[test]
    fn a_pre_recreation_entry_is_suppressed_even_when_it_ties_with_the_drop() {
        // The deterministic form of the CI flake: the recreated collection
        // derives the same id, and an entry whose stamp ties with the drop
        // must still be filtered — by the incarnation floor (the drop's own
        // stamp, compared inclusively), not by millisecond luck in a strict
        // tombstone comparison.
        let (a, _da) = engine();
        let ca_old = {
            a.create_collection("shop", "orders").unwrap();
            a.get_collection("shop", "orders").unwrap()
        };

        a.drop_collection("shop", "orders").unwrap();
        let ca_new = a.create_collection("shop", "orders").unwrap();
        assert_eq!(ca_old.id, ca_new.id, "the id is derived from db and name");
        let dropped_at = a.collection_dropped_at(ca_new.id).unwrap().unwrap().hlc;
        assert_eq!(
            ca_new.incarnation_floor,
            Some(dropped_at),
            "the recreation carries the drop as its incarnation floor"
        );

        // Stamps at or below the floor are the previous life — including the
        // exact tie with the drop, which is where the old strict tombstone
        // comparison let a peer's final pre-drop write walk into the
        // replacement.
        for hlc in [ca_old.created, dropped_at] {
            let entry = OplogEntry {
                stamp: kimmy_core::Stamp::new(hlc, kimmy_core::NodeId::generate(), Epoch::ZERO),
                kind: OpKind::Insert,
                collection: ca_new.id,
                doc_id: Some(DocId::String("ghost".into())),
                body: Some(bson::serialize_to_vec(&doc! { "_id": "ghost" }).unwrap()),
                meta: None,
            };
            let outcome = a.apply_batch(&[entry]).unwrap();
            assert_eq!(
                outcome.superseded, 1,
                "hlc {hlc:?}: a pre-recreation entry must not enter the new incarnation"
            );
            assert_eq!(a.count(&ca_new, crate::WalkScope::Request).unwrap(), 0);
        }

        // And genuinely post-recreation writes still apply: the floor is not
        // a lid over the incarnation, only over its past.
        for offset in [1u64, 2] {
            let entry = OplogEntry {
                stamp: kimmy_core::Stamp::new(
                    Hlc::new(dropped_at.wall_ms + offset, 0),
                    kimmy_core::NodeId::generate(),
                    Epoch::ZERO,
                ),
                kind: OpKind::Insert,
                collection: ca_new.id,
                doc_id: Some(DocId::String(format!("live-{offset}"))),
                body: Some(
                    bson::serialize_to_vec(&doc! { "_id": format!("live-{offset}") }).unwrap(),
                ),
                meta: None,
            };
            let outcome = a.apply_batch(&[entry]).unwrap();
            assert_eq!(outcome.applied, 1, "post-recreation writes must apply (offset {offset})");
        }
        assert_eq!(a.count(&ca_new, crate::WalkScope::Request).unwrap(), 2);
    }

    #[test]
    fn unique_violation_entries_are_never_sent() {
        // They are this node's observation of a collision, and every node makes
        // the same observation when it merges. Sending them would report one
        // violation once per node.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "local", "email": "clash@x" }).unwrap();

        let entry = OplogEntry {
            stamp: kimmy_core::Stamp::new(
                Hlc::new(9_000, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: ca.id,
            doc_id: Some(DocId::String("remote".into())),
            body: Some(
                bson::serialize_to_vec(&doc! { "_id": "remote", "email": "clash@x" }).unwrap(),
            ),
            meta: None,
        };
        a.apply_remote(&ca, &entry).unwrap();
        assert_eq!(a.unique_violations(), 1, "the collision must have been recorded");

        let outgoing =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        assert!(
            outgoing.iter().all(|e| e.kind != OpKind::UniqueViolation),
            "a violation entry must not be replicated"
        );
        assert!(!outgoing.is_empty(), "ordinary entries must still be sent");
    }

    #[test]
    fn a_collection_created_on_one_node_appears_on_the_other() {
        // Schema changes replicate, so a peer no longer has to be told about a
        // collection out of band before documents for it can arrive.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        let outcome = pull(&b, &a);

        assert!(outcome.ddl > 0, "the creation must have been applied: {outcome:?}");
        assert_eq!(outcome.unknown_collection, 0, "nothing should be skipped: {outcome:?}");
        let cb = b.get_collection("shop", "orders").expect("the collection must exist on b");
        assert_eq!(cb.id, ca.id, "and address the same storage");
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some());
    }

    #[test]
    fn a_replicated_batch_is_one_commit_however_many_entries_it_holds() {
        // The replica's half of
        // `a_batch_is_one_commit_however_many_documents_it_holds` (ADR-119). A
        // bulk insert is one commit where it was accepted; before this it was
        // one commit *per document* on every node that replicated it, each an
        // fsync under `durable` — measured on a three-member cluster at 8–13
        // documents a second.
        const N: usize = 200;
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        let batch: Vec<_> = (0..N as i64).map(|n| doc! { "_id": n, "n": n }).collect();
        a.insert_many(&ca, batch).unwrap();

        // Only the documents: the creation entry is a schema change, which
        // ends a run by design and is measured separately below.
        let theirs = a.version_vector().unwrap();
        let entries: Vec<_> = a
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind.is_document())
            .collect();
        assert_eq!(entries.len(), N);

        let (commits, fsyncs) = (b.commits(), b.fsyncs());
        let end = entries.last().unwrap().stamp.hlc;
        let outcome = b.apply_peer_batch(&theirs, &entries, end, true).unwrap();
        assert_eq!(outcome.applied, N);
        assert_eq!(
            b.commits() - commits,
            1,
            "{N} replicated documents, the witnessed vector and the coverage vector \
             must be one commit"
        );
        assert_eq!(b.fsyncs() - fsyncs, 1, "and so one fsync");
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            N,
            "every document landed"
        );
        assert!(
            b.witnessed_vector().unwrap().covers(&theirs),
            "and the round's coverage was recorded in that same commit"
        );
    }

    #[test]
    fn a_schema_change_delivered_again_is_held_and_counted_as_held() {
        // `SyncOutcome::ddl` is what `kimmy_sync_ddl_applied_total` sums, and
        // it counts applies of what this node did not already hold. A window
        // carrying a collection and an index this node already holds, entries
        // and all, takes neither again and commits nothing for them; it counts
        // both under `ddl_held`, so the overlap stays visible. It used to be
        // counted as applied, each duplicate costing a commit that changed
        // nothing: 11-26 per member in a burst of 32 creates.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index(
            "shop",
            "orders",
            vec![kimmy_core::IndexField::ascending("email")],
            false,
            Some("by_email".into()),
        )
        .unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        assert_eq!(entries.iter().filter(|e| e.kind.is_ddl()).count(), 2, "{entries:?}");

        let first = b.apply_batch(&entries).unwrap();
        assert_eq!((first.ddl, first.ddl_held), (2, 0), "{first:?}");
        let indexes = b.list_indexes("shop", "orders").unwrap();
        let commits = b.commits();
        let again = b.apply_batch(&entries).unwrap();
        assert_eq!((again.ddl, again.ddl_held), (0, 2), "held already, and not again: {again:?}");
        assert_eq!(again.total(), 2, "and still merged from the peer: {again:?}");
        assert_eq!(
            b.commits() - commits,
            1,
            "nothing for the changes, one for the batch's witnessed vector"
        );
        assert_eq!(b.list_indexes("shop", "orders").unwrap(), indexes);
    }

    /// A collection `shop.orders` with an index `by_email` on `a`, and the
    /// entries `b` needs for them: the collection's creation, and the index's.
    fn index_entries(a: &Engine) -> (OplogEntry, OplogEntry) {
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let of = |kind| entries.iter().find(|e| e.kind == kind).cloned().unwrap();
        (of(OpKind::CreateCollection), of(OpKind::CreateIndex))
    }

    /// What `engine`'s oplog holds under `stamp`, as stored.
    fn held_bytes(engine: &Engine, stamp: &Stamp) -> Option<Vec<u8>> {
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(crate::tables::OPLOG).unwrap();
        let key = crate::codec::oplog_key(stamp);
        oplog.get(key.as_slice()).unwrap().map(|v| v.value().to_vec())
    }

    /// The definition `entry` carries, built on `engine` the way a snapshot
    /// restores one from a build that logged nothing: held, without its entry.
    fn hold_without_entry(engine: &Engine, entry: &OplogEntry) {
        let target: kimmy_core::IndexCreate =
            bson::deserialize_from_slice(entry.body.as_ref().unwrap()).unwrap();
        engine
            .create_index_inner(
                &target.db,
                &target.collection,
                target.index.fields.clone(),
                target.index.unique,
                target.index.enforcement,
                Some(target.index.name.clone()),
                None,
                None,
                crate::index::CreateOrigin::Replicated { created: Some(entry.stamp), logged: None },
                &|_, _| Ok(false),
            )
            .unwrap();
        assert_eq!(held_bytes(engine, &entry.stamp), None, "premise: no entry");
    }

    #[test]
    fn a_replicated_index_create_is_one_commit_with_its_entry_in_it() {
        // The build and the entry used to be two commits, two fsyncs, for
        // every index a peer created; the entry is now appended in the build.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, index) = index_entries(&a);
        b.apply_batch(std::slice::from_ref(&collection)).unwrap();
        let mut published = b.subscribe();
        let commits = b.commits();
        let writes = race_hooks::replication_writes_opened();
        assert!(matches!(
            b.apply_ddl(&index, crate::engine::Position::Raise).unwrap(),
            DdlOutcome::Applied
        ));
        assert_eq!(b.commits() - commits, 1, "the build carries the entry");
        assert_eq!(
            race_hooks::replication_writes_opened() - writes,
            0,
            "no separate transaction for the append"
        );
        assert_eq!(
            held_bytes(&b, &index.stamp),
            Some(crate::codec::encode_oplog_entry(&index)),
            "the origin's entry, as sent"
        );
        assert!(b.witnessed_vector().unwrap().get(index.stamp.origin()) >= index.stamp.hlc);
        assert!(b.version_vector().unwrap().get(index.stamp.origin()) >= index.stamp.hlc);
        assert_eq!(published.try_recv().unwrap().stamp, index.stamp, "and published");
        assert!(b.get_collection("shop", "orders").unwrap().index("by_email").is_some());
    }

    #[test]
    fn a_schema_change_held_as_sent_takes_no_writer_and_is_still_published() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, index) = index_entries(&a);
        b.apply_batch(&[collection.clone(), index.clone()]).unwrap();
        let mut published = b.subscribe();
        let commits = b.commits();
        let writes = race_hooks::replication_writes_opened();
        for entry in [&collection, &index] {
            assert!(
                matches!(
                    b.apply_ddl(entry, crate::engine::Position::Raise).unwrap(),
                    DdlOutcome::Held
                ),
                "{:?}",
                entry.kind
            );
            // Still woken: an earlier apply may have committed and failed
            // before it published, and every later arrival is held.
            assert_eq!(published.try_recv().unwrap().stamp, entry.stamp);
        }
        assert_eq!(b.commits() - commits, 0, "nothing committed");
        assert_eq!(race_hooks::replication_writes_opened() - writes, 0, "no writer taken");
    }

    #[test]
    fn a_definition_held_without_its_entry_has_the_entry_appended_when_it_arrives() {
        // A definition restored without an entry (ADR-180), or from a store
        // older than it: standing, so nothing is built, but its entry is not
        // held, so it is appended and counted.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, index) = index_entries(&a);
        b.apply_batch(std::slice::from_ref(&collection)).unwrap();
        hold_without_entry(&b, &index);
        let commits = b.commits();
        assert!(matches!(
            b.apply_ddl(&index, crate::engine::Position::Raise).unwrap(),
            DdlOutcome::Applied
        ));
        assert_eq!(b.commits() - commits, 1, "the append");
        assert_eq!(held_bytes(&b, &index.stamp), Some(crate::codec::encode_oplog_entry(&index)));
    }

    #[test]
    fn an_entry_held_with_other_bytes_is_replaced_by_the_one_that_arrives() {
        // A restore's rebuild of an entry need not match the origin's bytes
        // (ADR-180): an origin before it logged the multikey it observed. The
        // arriving entry replaces it, as it always did; only a write that
        // changes nothing is skipped.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, index) = index_entries(&a);
        b.apply_batch(std::slice::from_ref(&collection)).unwrap();
        hold_without_entry(&b, &index);
        let mut rebuilt: kimmy_core::IndexCreate =
            bson::deserialize_from_slice(index.body.as_ref().unwrap()).unwrap();
        rebuilt.index.multikey = !rebuilt.index.multikey;
        let rebuilt =
            crate::engine::ddl_entry(index.stamp, OpKind::CreateIndex, index.collection, &rebuilt)
                .unwrap();
        let txn = b.begin_write(WriterHolder::Replication).unwrap();
        assert!(crate::engine::relog(&txn, &rebuilt).unwrap());
        txn.commit().unwrap();
        assert_ne!(held_bytes(&b, &index.stamp), Some(crate::codec::encode_oplog_entry(&index)));

        let commits = b.commits();
        assert!(matches!(
            b.apply_ddl(&index, crate::engine::Position::Raise).unwrap(),
            DdlOutcome::Applied
        ));
        assert_eq!(b.commits() - commits, 1);
        assert_eq!(
            held_bytes(&b, &index.stamp),
            Some(crate::codec::encode_oplog_entry(&index)),
            "the origin's bytes"
        );
    }

    #[test]
    fn a_replicated_create_whose_append_fails_leaves_neither_definition_nor_entry() {
        // One transaction: the definition and its entry commit together or
        // not at all. Two commits could leave the definition without it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, index) = index_entries(&a);
        b.apply_batch(std::slice::from_ref(&collection)).unwrap();
        crate::index::append_hooks::fail_next();
        assert!(b.apply_ddl(&index, crate::engine::Position::Raise).is_err());
        assert!(b.get_collection("shop", "orders").unwrap().index("by_email").is_none());
        assert_eq!(held_bytes(&b, &index.stamp), None);
        assert!(b.witnessed_vector().unwrap().get(index.stamp.origin()) < index.stamp.hlc);
    }

    #[test]
    fn a_replicated_create_that_settles_a_later_stamp_appends_its_entry_in_that_commit() {
        // The same definition created on both members: the later stamp is
        // adopted here (ADR-132), and the entry that carried it goes in the
        // commit that adopts it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        b.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let (_, index) = index_entries(&a);
        let held = b.get_collection("shop", "orders").unwrap().index("by_email").unwrap().created;
        assert!(index.stamp.wins_over(&held.unwrap()), "premise: the arriving stamp is later");
        let commits = b.commits();
        assert!(matches!(
            b.apply_ddl(&index, crate::engine::Position::Raise).unwrap(),
            DdlOutcome::Applied
        ));
        assert_eq!(b.commits() - commits, 1, "one commit settles the stamp and logs the entry");
        assert_eq!(held_bytes(&b, &index.stamp), Some(crate::codec::encode_oplog_entry(&index)));
        let settled =
            b.get_collection("shop", "orders").unwrap().index("by_email").unwrap().created;
        assert_eq!(settled, Some(index.stamp));
    }

    #[test]
    fn duplicate_collection_and_drop_changes_are_held_without_a_writer_for_the_append() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (collection, _) = index_entries(&a);
        a.drop_index("shop", "orders", "by_email").unwrap();
        a.create_collection("shop", "gone").unwrap();
        a.drop_collection("shop", "gone").unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        let of = |kind| entries.iter().filter(|e| e.kind == kind).cloned().collect::<Vec<_>>();
        let replays: Vec<OplogEntry> = [of(OpKind::DropIndex), of(OpKind::DropCollection)]
            .concat()
            .into_iter()
            .chain([collection])
            .collect();
        assert_eq!(replays.len(), 3, "{entries:?}");
        let mut published = b.subscribe();
        for entry in &replays {
            let writes = race_hooks::replication_writes_opened();
            assert!(
                matches!(
                    b.apply_ddl(entry, crate::engine::Position::Raise).unwrap(),
                    DdlOutcome::Held
                ),
                "{:?}",
                entry.kind
            );
            assert_eq!(
                race_hooks::replication_writes_opened() - writes,
                0,
                "{:?}: no append transaction",
                entry.kind
            );
            // Still woken, whatever the kind: the publish is what covers an
            // earlier apply that committed and failed before it published.
            assert_eq!(
                published.try_recv().map(|e| e.stamp).ok(),
                Some(entry.stamp),
                "{:?}: published",
                entry.kind
            );
        }
    }

    #[test]
    fn a_report_that_fails_after_the_create_committed_counts_the_create_once() {
        // The build and its entry are durable; reporting the backfill's unique
        // collisions follows the commit and can fail. The batch fails, the
        // create is counted as applied because it committed (ADR-177), it is
        // published already, and its re-delivery is held, not counted again.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (_, index) = index_entries(&a);
        let (theirs, window) = window_for(&b, &a);
        assert_eq!(window.entries.len(), 2, "{window:?}");
        let mut published = b.subscribe();
        count_hooks::fail_next(count_hooks::Fail::ViolationReport);
        let mut outcome = SyncOutcome::default();
        assert!(
            b.apply_peer_batch_into(
                &theirs,
                &window.entries,
                window.scanned_to,
                window.exhausted,
                &mut outcome
            )
            .is_err()
        );
        assert_eq!(outcome.ddl, 2, "the collection and the index both committed: {outcome:?}");
        let stamps: Vec<Stamp> =
            std::iter::from_fn(|| published.try_recv().ok()).map(|e| e.stamp).collect();
        assert!(stamps.contains(&index.stamp), "published before the report: {stamps:?}");

        // Both entries were appended in their own commits and are witnessed,
        // so it is a push or a relay that carries them again, not a pull.
        let again = b
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
        assert_eq!((again.ddl, again.ddl_held), (0, 2), "{again:?}");
    }

    #[test]
    fn two_applies_of_one_entry_that_both_find_it_missing_commit_it_once() {
        // A push and a pull, or a third member's relay, applying one entry at
        // once: both look before the writer and find it missing. The one that
        // takes the writer second finds it held under the writer, aborts --
        // which does not reach the disk -- and is held, not applied.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = Arc::new(b);
        let (collection, _) = index_entries(&a);
        // The collection stands here without the entry, so the arm does
        // nothing and each apply goes straight to the append.
        b.create_collection("shop", "orders").unwrap();
        let commits = b.commits();
        let competing = (Arc::clone(&b), collection.clone());
        let (outer, competitor) = race_hooks::race(
            race_hooks::Race::DdlAppend,
            move || competing.0.apply_ddl(&competing.1, crate::engine::Position::Raise).unwrap(),
            || b.apply_ddl(&collection, crate::engine::Position::Raise).unwrap(),
        );
        assert!(matches!(competitor, DdlOutcome::Applied), "{competitor:?}");
        assert!(matches!(outer, DdlOutcome::Held), "{outer:?}");
        assert_eq!(b.commits() - commits, 1, "one commit between the two");
        race_hooks::assert_absorbed(race_hooks::Race::DdlAppend);
    }

    #[test]
    fn a_schema_change_mid_batch_splits_it_into_runs_that_commit_once_each() {
        // A DDL entry commits transactions of its own, so it cannot share the
        // documents' transaction: the documents before it are one run, the
        // ones after it another, and both sides of it must land.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orders_a = a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        for n in 0..3_i64 {
            a.insert(&orders_a, doc! { "_id": n }).unwrap();
        }
        let items_a = a.create_collection("shop", "items").unwrap();
        for n in 0..3_i64 {
            a.insert(&items_a, doc! { "_id": n }).unwrap();
        }
        // Stamp order: three documents, the creation of `items`, three more.
        let entries: Vec<_> = a
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind.is_document() || e.collection == items_a.id)
            .collect();
        assert_eq!(entries.len(), 7);
        assert!(entries[3].kind.is_ddl(), "the schema change sits between the two runs");

        // What the schema change costs on its own, on a third engine: its
        // transactions plus one for the witnessed vector, which a batch with
        // no document run has to commit by itself.
        let (c, _dc) = engine();
        let before = c.commits();
        c.apply_batch(&entries[3..4]).unwrap();
        let ddl_alone = c.commits() - before;

        let before = b.commits();
        let outcome = b.apply_batch(&entries).unwrap();
        assert_eq!((outcome.applied, outcome.ddl), (6, 1), "{outcome:?}");
        // Two runs, one commit each; the schema change's own commits are the
        // same as on `c`, and its witnessed-vector commit there stands in for
        // the second run here, which carries the vector.
        assert_eq!(
            b.commits() - before,
            ddl_alone + 1,
            "one commit per run of documents, not per document"
        );

        let orders_b = b.get_collection("shop", "orders").unwrap();
        let items_b = b.get_collection("shop", "items").expect("created mid-batch");
        assert_eq!(
            b.count(&orders_b, crate::WalkScope::Request).unwrap(),
            3,
            "the run before the schema change landed"
        );
        assert_eq!(
            b.count(&items_b, crate::WalkScope::Request).unwrap(),
            3,
            "and the run after it"
        );
        assert!(b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    #[test]
    fn a_superseded_entry_mid_batch_does_not_stop_the_rest_of_the_run() {
        // A losing entry used to abort its own transaction; in a shared one it
        // must simply write nothing, and the entries after it in the same
        // transaction must still land. And it is still witnessed (ADR-054).
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        for n in 1..=3_i64 {
            a.insert(&ca, doc! { "_id": n, "who": "a" }).unwrap();
        }
        // B writes _id 2 later, so A's version of it loses.
        b.insert(&cb, doc! { "_id": 2, "who": "b" }).unwrap();

        let entries: Vec<_> = a
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind.is_document())
            .collect();
        let before = b.commits();
        let outcome = b.apply_batch(&entries).unwrap();
        assert_eq!((outcome.applied, outcome.superseded), (2, 1), "{outcome:?}");
        assert_eq!(b.commits() - before, 1, "still one commit for the run");

        for (id, who) in [(1, "a"), (2, "b"), (3, "a")] {
            let got = b.get(&cb, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(got.get_str("who").unwrap(), who, "_id {id}");
        }
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "the discarded entry is covered, so it is never asked for again"
        );
    }

    #[test]
    fn a_unique_violation_mid_batch_is_still_recorded_and_the_batch_still_commits() {
        // Recording a violation mints a local entry in its own transaction,
        // which cannot happen while the run's transaction is open. It waits
        // for the commit and must still happen — a converged write with an
        // unreported violation is the failure ADR-029 exists to prevent.
        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        b.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let cb = b.get_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "local", "email": "clash@x" }).unwrap();

        let origin = kimmy_core::NodeId::generate();
        let remote = |ms: u64, id: &str, email: &str| OplogEntry {
            stamp: kimmy_core::Stamp::new(Hlc::new(ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: cb.id,
            doc_id: Some(DocId::String(id.into())),
            body: Some(bson::serialize_to_vec(&doc! { "_id": id, "email": email }).unwrap()),
            meta: None,
        };
        let entries = vec![
            remote(9_000, "before", "a@x"),
            remote(9_001, "remote", "clash@x"),
            remote(9_002, "after", "c@x"),
        ];

        let before = b.commits();
        let outcome = b.apply_batch(&entries).unwrap();
        assert_eq!(outcome.applied, 3, "the colliding write is merged, not refused: {outcome:?}");
        assert_eq!(b.commits() - before, 2, "the run, then the violation's own entry after it");
        assert_eq!(b.unique_violations(), 1);
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            4,
            "every document is present, the collision included"
        );
        let recorded = b
            .read_oplog_from(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == OpKind::UniqueViolation)
            .count();
        assert_eq!(recorded, 1, "a `UniqueViolation` entry exists for change streams");
    }

    #[test]
    fn a_document_whose_collection_creation_aged_out_is_counted() {
        // The remaining gap, and the reason the counter stays: if the peer's
        // CreateCollection entry has been collected by retention, a document
        // entry arrives for a collection this node cannot learn the name of.
        let (b, _db) = engine();

        let orphan = OplogEntry {
            stamp: kimmy_core::Stamp::new(
                Hlc::new(1_000, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: kimmy_core::CollectionId::derive("shop", "never-heard-of"),
            doc_id: Some(DocId::Int64(1)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 1 }).unwrap()),
            meta: None,
        };

        let outcome = b.apply_batch(&[orphan]).unwrap();

        assert_eq!(outcome.unknown_collection, 1, "the gap must be counted: {outcome:?}");
        assert_eq!(outcome.applied, 0);
    }

    #[test]
    fn an_index_replicates_with_its_definition() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();

        pull(&b, &a);

        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.indexes.iter().find(|i| i.name == "email_1").expect("the index must exist");
        assert!(index.unique, "a unique constraint must replicate as unique");
        assert_eq!(index.id, kimmy_core::IndexMeta::derive_id("email_1"));
    }

    #[test]
    fn concurrent_index_additions_both_survive() {
        // The reason schema changes are separate operations rather than one
        // metadata snapshot: whole-metadata last-writer-wins would keep only
        // the later of these two and silently lose the other.
        let (a, _da) = engine();
        let (b, _db) = engine();
        for engine in [&a, &b] {
            engine.create_collection("shop", "orders").unwrap();
        }

        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        b.create_index("shop", "orders", vec![field("status")], false, None).unwrap();

        sync(&a, &b);
        sync(&a, &b);

        for engine in [&a, &b] {
            let names: Vec<String> = engine
                .get_collection("shop", "orders")
                .unwrap()
                .indexes
                .iter()
                .map(|i| i.name.clone())
                .collect();
            assert!(names.contains(&"email_1".to_string()), "lost email_1: {names:?}");
            assert!(names.contains(&"status_1".to_string()), "lost status_1: {names:?}");
        }
    }

    #[test]
    fn dropping_an_index_replicates() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        sync(&a, &b);
        assert!(!b.get_collection("shop", "orders").unwrap().indexes.is_empty());

        a.drop_index("shop", "orders", "email_1").unwrap();
        sync(&a, &b);

        assert!(
            b.get_collection("shop", "orders").unwrap().indexes.is_empty(),
            "the drop must replicate too"
        );
    }

    /// An entry's kind, for picking a subset of a peer's oplog by hand.
    fn only(entries: &[OplogEntry], kinds: &[OpKind]) -> Vec<OplogEntry> {
        entries.iter().filter(|e| kinds.contains(&e.kind)).cloned().collect()
    }

    /// A compound index over two paths that may each hold an array.
    fn two_array_index(engine: &Engine) {
        engine
            .create_index("shop", "orders", vec![field("tags"), field("cats")], false, None)
            .expect("accepted: no document holds arrays at both paths yet");
    }

    #[test]
    fn a_replayed_index_over_a_document_this_node_cannot_key_is_built_and_the_entries_behind_it_arrive()
     {
        // The finding ADR-123 fixed, replayed under ADR-139. A created a
        // compound index over two array fields on a collection with no
        // document holding both, dropped it, and then took a two-array
        // document, which is legal once the index is gone. B, meanwhile,
        // holds such a document of its own. Replaying A's history on B, the
        // create's backfill meets B's document — and files it unkeyed rather
        // than refusing the definition. Nothing is counted, the drop behind
        // it lands, and so does everything A wrote afterwards.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        a.drop_index("shop", "orders", "tags_1_cats_1").unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "both-a", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();
        a.insert(&ca, doc! { "_id": "after" }).unwrap();

        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both-b", "tags": ["x"], "cats": ["p"] }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.ddl_refused, 0, "nothing to refuse: the index builds: {outcome:?}");
        assert_eq!(outcome.ddl, 3, "the create, the drop, and the collection: {outcome:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("tags_1_cats_1").is_none(),
            "built and then dropped, as on A"
        );
        for id in ["both-a", "after"] {
            assert!(
                b.get(&cb, &DocId::String(id.into())).unwrap().is_some(),
                "{id} must arrive behind the schema changes"
            );
        }
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default(), "and the window is not re-served");

        // The peers converge on the documents, both ways.
        sync(&a, &b);
        assert_eq!(a.count(&ca, crate::WalkScope::Request).unwrap(), 3);
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 3);
    }

    /// Whether `engine` holds `name` on `shop.orders`, and how many of its
    /// documents that index could not key.
    fn index_state(engine: &Engine, name: &str) -> Option<u64> {
        let coll = engine.get_collection("shop", "orders").unwrap();
        let index = coll.index(name)?;
        Some(engine.unkeyed_count(&coll, index.id).unwrap())
    }

    #[test]
    fn a_document_arriving_after_an_index_that_cannot_key_it_is_stored_unkeyed() {
        // The wedge, at its smallest. A holds a compound index over two
        // paths; B, which has not heard of it, legally accepts a document
        // holding arrays at both; the document replicates to A. Before
        // ADR-139 A could neither apply the entry nor skip it, and every
        // round failed for the life of the process. Now A stores the
        // document, files it unkeyed under the index it holds, and the
        // round is a round like any other.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "fine", "tags": ["x"], "cats": "p" }).unwrap();

        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();
        b.insert(&cb, doc! { "_id": "later" }).unwrap();

        // The documents alone, applied as a transport round would apply
        // them: the collection's creation entry is a schema change, which
        // ends a run by design, and what is measured here is the run
        // (ADR-119). A holds the collection already.
        let theirs = b.version_vector().unwrap();
        let entries: Vec<_> = b
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind.is_document())
            .collect();
        let end = entries.last().unwrap().stamp.hlc;
        let commits = a.commits();
        let outcome = a.apply_peer_batch(&theirs, &entries, end, true).unwrap();
        assert_eq!(outcome.applied, 2, "both of B's documents apply: {outcome:?}");
        assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
        assert_eq!(a.commits() - commits, 1, "one run, one commit, unkeyed document included");
        let reported: Vec<_> = a
            .read_oplog_from(Hlc::ZERO, 1_000, crate::WalkScope::Request)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == OpKind::UnkeyedDocument)
            .collect();
        assert_eq!(reported.len(), 1, "and reported in the same commit: {reported:?}");
        assert!(a.get(&ca, &DocId::String("both".into())).unwrap().is_some(), "stored on A");
        assert_eq!(index_state(&a, "tags_1_cats_1"), Some(1), "held, with one unkeyed document");
        assert_eq!(a.unkeyed_writes(), 1);
        assert_eq!(round(&a, &b, BATCH), SyncOutcome::default(), "witnessed, not re-served");

        // And A's own planner finds the document through that index, as a
        // scan would, so the two answer alike.
        let coll = a.get_collection("shop", "orders").unwrap();
        let filter = kimmy_query::filter::parse(&doc! { "tags": "x", "cats": "q" }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes).expect("the index applies");
        let mut found = Vec::new();
        for (lower, upper) in plan.ranges.iter() {
            for key in a.index_candidates(&coll, plan.index_id, &lower, &upper).unwrap() {
                if let Some(d) = a.get_by_encoded_key(&coll, &key).unwrap()
                    && kimmy_query::filter::matches(&filter, &d).unwrap()
                {
                    found.push(d.get_str("_id").unwrap().to_string());
                }
            }
        }
        assert_eq!(found, vec!["both"], "found through the index, by the recheck");
    }

    #[test]
    fn both_arrival_orders_converge_to_the_same_state() {
        // The pair can meet in two orders — definition first on the member
        // that built it, document first on the member that took the write
        // — and ADR-123 handled only one of them. Under ADR-139 both orders
        // land in one state: the index on every member, the document on
        // every member, filed unkeyed under it everywhere, nothing counted
        // as refused, and nothing left to re-serve.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

        // A takes the document (definition first, document second) ...
        let to_a = round(&a, &b, BATCH);
        // ... and B takes the definition (document first, definition second).
        let to_b = round(&b, &a, BATCH);
        assert_eq!(to_a.ddl_refused + to_b.ddl_refused, 0, "{to_a:?} / {to_b:?}");

        for (name, engine) in [("a", &a), ("b", &b)] {
            let coll = engine.get_collection("shop", "orders").unwrap();
            assert!(
                engine.get(&coll, &DocId::String("both".into())).unwrap().is_some(),
                "{name} holds the document"
            );
            assert_eq!(
                index_state(engine, "tags_1_cats_1"),
                Some(1),
                "{name} holds the index, with the document filed unkeyed under it"
            );
        }
        // Each member's report of the document it filed is a local entry, never
        // served, and it puts that member's vector one stamp ahead of the other's;
        // one round each way reads past it, and then there is nothing left.
        round(&a, &b, BATCH);
        round(&b, &a, BATCH);
        assert_eq!(round(&a, &b, BATCH), SyncOutcome::default(), "converged, a's side");
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default(), "converged, b's side");
    }

    #[test]
    fn an_index_arriving_after_a_document_it_cannot_key_is_built_over_it() {
        // The order ADR-123 answered by refusing the definition. It is now
        // built, over the document it cannot key, so the member ends with
        // what its peers have rather than without an index they hold.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
        assert_eq!(index_state(&b, "tags_1_cats_1"), Some(1));
        assert_eq!(b.unkeyed_writes(), 1, "the backfill counted the document it filed");
    }

    #[test]
    fn a_batch_holding_documents_an_index_cannot_key_applies_the_rest_of_the_run() {
        // ADR-119's property, under ADR-139: a run is one transaction
        // however many of its entries the index could not key, and every
        // entry in it lands.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        let cb = b.create_collection("shop", "orders").unwrap();
        for i in 0..20i64 {
            let doc = if i % 3 == 0 {
                doc! { "_id": i, "tags": ["x", "y"], "cats": ["p"] }
            } else {
                doc! { "_id": i, "tags": ["x"], "cats": "p" }
            };
            b.insert(&cb, doc).unwrap();
        }

        // The documents alone, as in `a_document_arriving_after_an_index…`
        // above: the run is what is measured, and A holds the collection.
        let theirs = b.version_vector().unwrap();
        let entries: Vec<_> = b
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind.is_document())
            .collect();
        let end = entries.last().unwrap().stamp.hlc;
        let commits = a.commits();
        let outcome = a.apply_peer_batch(&theirs, &entries, end, true).unwrap();
        assert_eq!(outcome.applied, 20, "{outcome:?}");
        assert_eq!(a.commits() - commits, 1, "one run, one commit");
        let ca = a.get_collection("shop", "orders").unwrap();
        assert_eq!(a.count(&ca, crate::WalkScope::Request).unwrap(), 20);
        assert_eq!(index_state(&a, "tags_1_cats_1"), Some(7), "0, 3, 6, …, 18");
    }

    #[test]
    fn a_dropped_index_never_comes_back_through_a_replayed_create() {
        // The first order: B took the create and the drop in one batch, and
        // then the two-array document written once the index was gone. Peers
        // re-serve overlapping windows as a matter of course, so the same
        // batch arrives again — and without a tombstone the create would
        // rebuild the index over a document it cannot be built for.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        a.drop_index("shop", "orders", "tags_1_cats_1").unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let first = b.apply_batch(&history).unwrap();
        assert_eq!(first.ddl_refused, 0, "nothing to refuse the first time: {first:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(cb.index("tags_1_cats_1").is_none());
        let index_id = kimmy_core::IndexMeta::derive_id("tags_1_cats_1");
        assert!(
            b.index_dropped_at(cb.id, index_id).unwrap().is_some(),
            "the drop left a tombstone"
        );

        let again = b.apply_batch(&history).unwrap();
        assert_eq!(again.ddl_refused, 0, "a create older than the drop is history, not a refusal");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("tags_1_cats_1").is_none(),
            "a dropped index must not come back through a replayed create"
        );
    }

    #[test]
    fn a_peer_that_receives_the_drop_before_the_create_never_builds_the_index() {
        // The second order: the drop arrives first, on a node that never held
        // the index. The tombstone has to be recorded even though there was
        // nothing to remove, or the create — arriving later from another
        // peer, or as an aged-out window re-served — builds it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        a.drop_index("shop", "orders", "tags_1_cats_1").unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;

        b.apply_batch(&only(&history, &[OpKind::CreateCollection, OpKind::DropIndex])).unwrap();
        let cb = b.get_collection("shop", "orders").unwrap();
        let index_id = kimmy_core::IndexMeta::derive_id("tags_1_cats_1");
        assert!(
            b.index_dropped_at(cb.id, index_id).unwrap().is_some(),
            "a drop for an index this node never held must still leave its tombstone"
        );

        b.apply_batch(&only(&history, &[OpKind::CreateIndex])).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().index("tags_1_cats_1").is_none(),
            "the create is older than the drop and must not build the index"
        );
    }

    #[test]
    fn a_drop_for_a_collection_this_node_no_longer_has_still_leaves_an_index_tombstone() {
        // The `DropCollection` arm's reasoning applied to indexes: a node
        // that dropped the collection cannot drop the index, but the
        // tombstone is what a later replay of the create checks against.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        two_array_index(&a);
        a.drop_index("shop", "orders", "tags_1_cats_1").unwrap();
        b.drop_collection("shop", "orders").unwrap();

        let outcome = pull(&b, &a);
        // History, not a hole: B's own drop is newer than every index entry
        // A serves, so they are superseded and witnessed rather than left
        // for a collection that may still arrive (ADR-148).
        assert!(outcome.superseded > 0, "{outcome:?}");
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let index_id = kimmy_core::IndexMeta::derive_id("tags_1_cats_1");
        assert!(b.index_dropped_at(id, index_id).unwrap().is_some());
    }

    #[test]
    fn a_local_drop_of_an_index_this_member_does_not_hold_mints_the_drop_and_the_tombstone() {
        // ADR-141: a drop is an instruction to the cluster, not a report on
        // this member. Nothing here to remove, and still an entry to
        // replicate and a tombstone to remember it by.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let dropped = a.drop_index_stamped("shop", "orders", "ghost").unwrap();
        assert!(!dropped.removed, "this member held nothing");
        let stamp = dropped.stamp.expect("the drop was recorded all the same");
        let index_id = kimmy_core::IndexMeta::derive_id("ghost");
        assert_eq!(a.index_dropped_at(ca.id, index_id).unwrap(), Some(stamp), "tombstone");
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let drop = history.iter().find(|e| e.kind == OpKind::DropIndex).expect("the entry");
        assert_eq!(drop.stamp, stamp, "under the stamp the tombstone records");
        assert!(!a.drop_index("shop", "orders", "ghost").unwrap(), "and `drop_index` says so");
        assert_eq!(
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
                .unwrap()
                .entries
                .len(),
            history.len() + 1,
            "a second drop of the same absent name is a second instruction"
        );
    }

    #[test]
    fn a_drop_issued_on_a_member_without_the_index_removes_it_on_the_holder() {
        // The finding, between two engines. A holds the index; B, which has
        // never heard of it, is asked to drop it — the request a front routes
        // to whichever member answers. B's drop replicates to A and removes
        // the index there; A's create, arriving at B afterwards, is older
        // than B's tombstone and reads as history. Both end without it, and
        // nothing is refused.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        // Strictly later wall time than A's create: the two engines share a
        // clock but not a counter, and the drop must sort after the creation
        // it removes (ADR-132).
        std::thread::sleep(std::time::Duration::from_millis(2));
        let dropped = b.drop_index_stamped("shop", "orders", "by_email").unwrap();
        assert!(!dropped.removed);

        let to_a = round(&a, &b, BATCH);
        assert_eq!(to_a.ddl_refused + to_a.ddl_declined, 0, "{to_a:?}");
        assert!(
            a.get_collection("shop", "orders").unwrap().index("by_email").is_none(),
            "the holder dropped it on B's instruction"
        );
        let to_b = round(&b, &a, BATCH);
        assert_eq!(to_b.ddl_refused + to_b.ddl_declined, 0, "{to_b:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_email").is_none(),
            "A's create is older than B's tombstone: history, not a rebuild"
        );
        assert_eq!(round(&a, &b, BATCH), SyncOutcome::default(), "converged, a's side");
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default(), "converged, b's side");
        let _ = cb;
    }

    #[test]
    fn a_recreation_after_a_drop_from_a_non_holder_stands_everywhere() {
        // The tombstone the non-holder recorded must not make the name
        // unusable: a creation stamped after it is a new index, and wins on
        // both members.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        b.create_collection("shop", "orders").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        b.drop_index("shop", "orders", "by_email").unwrap();
        sync(&a, &b);
        sync(&a, &b);
        assert!(a.get_collection("shop", "orders").unwrap().index("by_email").is_none());
        assert!(b.get_collection("shop", "orders").unwrap().index("by_email").is_none());

        std::thread::sleep(std::time::Duration::from_millis(2));
        a.create_index("shop", "orders", vec![field("email")], true, Some("by_email".into()))
            .unwrap();
        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.ddl_refused + outcome.ddl_declined, 0, "{outcome:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_email").is_some_and(|i| i.unique),
            "the re-creation is newer than B's tombstone and stands on B too"
        );
    }

    #[test]
    fn a_replicated_drop_older_than_the_index_is_declined_and_counted() {
        // The residual ADR-141 cannot reach, made visible: a drop whose stamp
        // trails the creation of the index it names is declined, the index
        // stays, and the decline is counted where an operator can see it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        // B's drop first, then A's create: the create is the newer of the two.
        let dropped = b.drop_index_stamped("shop", "orders", "by_email").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let drop = b.oplog_entry(&dropped.stamp.unwrap()).unwrap().expect("the drop entry");

        let outcome = a.apply_batch(&[drop]).unwrap();
        assert_eq!(outcome.ddl_declined, 1, "declined and counted: {outcome:?}");
        assert_eq!(outcome.ddl_refused, 0, "not a refusal: {outcome:?}");
        assert!(
            a.get_collection("shop", "orders").unwrap().index("by_email").is_some(),
            "the index it names is newer than the drop, and stands"
        );
    }

    #[test]
    fn a_re_served_drop_past_a_recreation_is_declined_but_not_counted() {
        // Round 0270's one product finding, and the control for the test
        // above: the SAME branch, the opposite count.
        //
        // Here the node applied the drop when it was current, so it holds a
        // tombstone at that stamp. A re-served window carrying the drop again,
        // after the name has been recreated, is the rule doing its job and is
        // not news -- `kimmy_sync_ddl_declined_total` is read as "this member
        // is holding an index its peers have dropped", and `operations.md`
        // sends whoever sees a rise looking for a member whose clock ran
        // ahead. Counting the replay made the series rise on a healthy cluster
        // and the diagnostic fire on correct behaviour.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();

        // A creates and drops the index; B applies both, so B holds the
        // tombstone at the drop's own stamp.
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let dropped = a.drop_index_stamped("shop", "orders", "by_email").unwrap();
        pull(&b, &a);
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_email").is_none(),
            "the fixture must leave B having applied the drop"
        );

        // The name is then recreated, and B takes that too.
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.create_index("shop", "orders", vec![field("email")], true, Some("by_email".into()))
            .unwrap();
        pull(&b, &a);
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_email").is_some(),
            "the fixture must leave B holding the recreation"
        );

        // Now the window is served again, as overlapping ranges are as a
        // matter of course.
        let drop = a.oplog_entry(&dropped.stamp.unwrap()).unwrap().expect("the drop entry");
        let outcome = b.apply_batch(&[drop]).unwrap();

        assert_eq!(
            outcome.ddl_declined, 0,
            "a drop this node already recorded is a replay, not a member holding an index its \
             peers dropped: {outcome:?}"
        );
        assert_eq!(outcome.ddl_refused, 0, "and not a refusal either: {outcome:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_email").is_some_and(|i| i.unique),
            "and the recreation still stands, which is the half that was never wrong"
        );
    }

    #[test]
    fn a_locally_recreated_index_with_the_same_name_beats_the_tombstone() {
        // A tombstone must not make a name permanently unusable: a creation
        // stamped after the drop is a new index, not a resurrection — on the
        // node that recreated it and on every peer that replays the three.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        a.drop_index("shop", "orders", "email_1").unwrap();
        let recreated = a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        assert!(recreated.unique, "the recreation is the new definition");
        let ca = a.get_collection("shop", "orders").unwrap();
        assert!(ca.index("email_1").is_some_and(|i| i.unique));

        pull(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.index("email_1").expect("the recreation must replicate");
        assert!(index.unique, "and it is the recreated definition, not the dropped one");

        // Re-served, the same history reaches the same state.
        pull(&b, &a);
        assert!(b.get_collection("shop", "orders").unwrap().index("email_1").is_some());
    }

    #[test]
    fn a_replayed_drop_does_not_remove_a_newer_index_of_the_same_name() {
        // The shape observed on a three-member cluster on 2026-09-03: a
        // collection listed *no* indexes on any member, though three stood on
        // all three an hour earlier. A name is created, dropped and created
        // again; the drop between the two creations is re-served after the
        // recreation has arrived, resolves to the index standing under the
        // name, and — with no creation stamp to compare — removes it
        // (ADR-132).
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        a.drop_index("shop", "orders", "email_1").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();

        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let kinds: Vec<OpKind> = history.iter().map(|e| e.kind).collect();
        assert_eq!(
            kinds,
            vec![
                OpKind::CreateCollection,
                OpKind::CreateIndex,
                OpKind::DropIndex,
                OpKind::CreateIndex
            ],
            "the fixture is create, drop, recreate"
        );

        // B takes the recreation without the drop that precedes it — the peer
        // served a window that started after it.
        b.apply_batch(&[history[0].clone(), history[3].clone()]).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().index("email_1").is_some_and(|i| i.unique),
            "the recreated definition is the one B holds"
        );

        // Now the older drop arrives, as an overlapping window re-serves it.
        let outcome = b.apply_batch(&[history[2].clone()]).unwrap();
        assert_eq!(outcome.ddl_refused, 0, "declining a stale drop is not a refusal: {outcome:?}");
        assert_eq!(outcome.ddl_declined, 1, "but it is counted as declined (ADR-141): {outcome:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("email_1").is_some_and(|i| i.unique),
            "a drop older than the index it names must not remove it"
        );
        // Declined, but not forgotten: the tombstone is this node's record
        // that the drop was seen, and it stands at the drop's own stamp — the
        // `DropCollection` arm keeps its superseded drops the same way.
        assert_eq!(
            b.index_dropped_at(
                kimmy_core::CollectionId::derive("shop", "orders"),
                kimmy_core::IndexMeta::derive_id("email_1")
            )
            .unwrap(),
            Some(history[2].stamp),
            "a declined drop still leaves its tombstone"
        );

        // And the whole history, in order and repeatedly, reaches the same
        // state: the older creation is history against the tombstone the
        // declined drop still recorded.
        for _ in 0..3 {
            b.apply_batch(&history).unwrap();
            assert!(
                b.get_collection("shop", "orders")
                    .unwrap()
                    .index("email_1")
                    .is_some_and(|i| i.unique),
                "the newer index stands through a re-served window"
            );
        }
    }

    #[test]
    fn a_drop_replayed_after_this_nodes_own_recreation_leaves_it_alone() {
        // The half ADR-123 recorded as not converging on its own: when the
        // newer creation is *this* node's, no peer can re-serve it, so a
        // replayed drop left the index gone here for ever while every peer
        // kept it. The creation stamp settles it locally.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        a.drop_index("shop", "orders", "email_1").unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        b.apply_batch(&history).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().index("email_1").is_none());

        // B recreates the name itself, after the drop.
        b.create_index("shop", "orders", vec![field("email")], true, None).unwrap();

        b.apply_batch(&history).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().index("email_1").is_some_and(|i| i.unique),
            "B's own recreation must survive the replay of the drop it followed"
        );
    }

    #[test]
    fn a_drop_that_follows_the_creation_it_names_still_removes_the_index() {
        // The ordinary case, which the rule above must not cost: a drop
        // stamped after the index it names removes it, whether it arrives in
        // the same batch or a later one.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        a.drop_index("shop", "orders", "email_1").unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;

        // The creation first, on its own, so the drop meets a live index.
        b.apply_batch(&history[..2]).unwrap();
        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.index("email_1").expect("the creation arrived").clone();
        assert!(index.created.is_some(), "a replicated creation records the origin's stamp");

        let outcome = b.apply_batch(&history[2..]).unwrap();
        assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("email_1").is_none(),
            "a drop newer than the index it names must still remove it"
        );
        let entries = crate::index::scan_range(
            &b,
            crate::WalkScope::Request,
            cb.id,
            index.id,
            &[],
            None,
            crate::index::Unkeyed::Exclude,
        )
        .unwrap();
        assert!(entries.is_empty(), "and with it every entry it held");
    }

    #[test]
    fn a_drop_still_removes_an_index_that_carries_no_creation_stamp() {
        // The stored-format rule on the drop side. An index written before
        // the stamp existed cannot say whether it predates a drop, and reads
        // as older than every one: the drop applies, which is what ADR-123
        // left and what a caller reading the reference before ADR-132
        // expects.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        b.apply_batch(&history).unwrap();
        restamp_index(&b, "shop", "orders", "email_1", None);

        a.drop_index("shop", "orders", "email_1").unwrap();
        pull(&b, &a);

        assert!(
            b.get_collection("shop", "orders").unwrap().index("email_1").is_none(),
            "an unstamped index is removed by a replicated drop, exactly as before"
        );
    }

    #[test]
    fn a_replicated_filter_the_order_cannot_compare_does_not_crash_the_peer() {
        // The reason this was a High and not a Medium: a replicated DDL takes the
        // same write-back path, so one client creating a NaN-filtered index could
        // abort **every** member, and each would abort again on the same entry
        // after restarting. The crash was reproduced locally first; this is the
        // half that makes it everyone's.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index_with(
            "shop",
            "orders",
            vec![field("z")],
            false,
            Default::default(),
            Some("z_nan".into()),
            None,
            Some(bson::doc! { "k": f64::NAN }),
        )
        .unwrap();

        // B learns the NaN-filtered definition, and then a second change on the
        // same collection: the drop is what used to abort, on whichever member
        // applied it.
        for _ in 0..3 {
            sync(&a, &b);
        }
        assert!(
            b.get_collection("shop", "orders").unwrap().index("z_nan").is_some(),
            "the peer holds the definition"
        );

        assert!(a.drop_index("shop", "orders", "z_nan").unwrap());
        for _ in 0..3 {
            sync(&a, &b);
        }
        assert!(
            b.get_collection("shop", "orders").unwrap().index("z_nan").is_none(),
            "and the peer applies the drop rather than aborting on it"
        );
    }

    #[test]
    fn a_peer_holding_a_nan_filter_applies_a_drop_minted_where_the_index_never_was() {
        // The peer's own path, alone. In the test above the origin holds the
        // NaN definition too, so with the comparison reverted it fails at the
        // origin's local drop before the peer applies anything. Here only the
        // peer holds it: the drop is minted on a member that never had the
        // index (ADR-141), so the one write-back that compares a NaN filter is
        // the peer applying the replicated drop.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.apply_batch(
            &a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries,
        )
        .unwrap();
        b.create_index_with(
            "shop",
            "orders",
            vec![field("z")],
            false,
            Default::default(),
            Some("z_nan".into()),
            None,
            Some(bson::doc! { "k": f64::NAN }),
        )
        .unwrap();
        // The drop must be stamped after the creation it removes, or it is
        // history to the peer and declined without reaching the write-back.
        std::thread::sleep(std::time::Duration::from_millis(2));

        assert!(!a.drop_index("shop", "orders", "z_nan").unwrap(), "the origin never held it");
        assert!(
            a.get_collection("shop", "orders").unwrap().indexes.is_empty(),
            "and holds no filter the comparison could meet"
        );
        pull(&b, &a);
        assert!(
            b.get_collection("shop", "orders").unwrap().index("z_nan").is_none(),
            "the peer applies the drop rather than failing on its own definition"
        );
    }

    #[test]
    fn an_identical_nan_definition_created_twice_is_one_index_not_a_conflict() {
        // `IndexMeta::differences`, the idempotence check, compared filters
        // with `Document`'s `==`, which is `f64`'s. The same NaN-filtered
        // index asked for twice was refused as "a different
        // partialFilterExpression".
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let create = |filter: bson::Document| {
            a.create_index_with(
                "shop",
                "orders",
                vec![field("z")],
                false,
                Default::default(),
                Some("z_nan".into()),
                None,
                Some(filter),
            )
        };
        let first = create(bson::doc! { "k": f64::NAN }).expect("the first create");
        let again = create(bson::doc! { "k": f64::NAN }).expect("the same definition again");
        assert_eq!(again.created, first.created, "idempotent: nothing moved");
        // So the test can see a conflict at all.
        let err = create(bson::doc! { "k": 1.5 }).expect_err("a different filter under the name");
        assert!(err.to_string().contains("partialFilterExpression"), "{err}");
    }

    #[test]
    fn a_nan_definition_arriving_again_at_its_own_stamp_is_the_one_held() {
        // The replicated half of the same comparison. A re-delivery of the
        // creation this member holds, or a snapshot page restoring it, carries
        // the stamp it is held at — so a comparison that called it a different
        // definition sent it to the conflict arm, where a stamp that does not
        // win is history: `Older`, which also skips the restore's relog
        // (ADR-180).
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let nan = || Some(bson::doc! { "k": f64::NAN });
        let held = a
            .create_index_with(
                "shop",
                "orders",
                vec![field("z")],
                false,
                Default::default(),
                Some("z_nan".into()),
                None,
                nan(),
            )
            .unwrap();
        let at = held.created.expect("a local create is stamped");
        for origin in [
            crate::index::CreateOrigin::Replicated { created: Some(at), logged: None },
            crate::index::CreateOrigin::Restored(at),
        ] {
            let (created, _) = a
                .create_index_inner(
                    "shop",
                    "orders",
                    vec![field("z")],
                    false,
                    crate::meta::Enforcement::Local,
                    Some("z_nan".into()),
                    None,
                    nan(),
                    origin,
                    &|_, _| Ok(false),
                )
                .unwrap();
            match created {
                crate::index::IndexCreated::Built(index)
                | crate::index::IndexCreated::Standing(index) => {
                    assert_eq!(index.created, Some(at), "{origin:?}: the definition held")
                }
                crate::index::IndexCreated::Older => {
                    panic!("{origin:?} of the definition held, at its own stamp, read as history")
                }
            }
        }
    }

    #[test]
    fn two_members_creating_one_identical_nan_definition_merge_rather_than_supersede() {
        // Two members that create the same definition independently settle it
        // by the stamp merge: one index, the later stamp, nothing rebuilt. A
        // comparison that called a NaN filter different from itself settled it
        // as a conflict instead — the earlier member's entries cleared and
        // rebuilt, a drop recorded under the winner's stamp, and a warning that
        // a peer's definition had replaced its own.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let create = |e: &Engine| {
            e.create_collection("shop", "orders").unwrap();
            e.create_index_with(
                "shop",
                "orders",
                vec![field("z")],
                false,
                Default::default(),
                Some("z_nan".into()),
                None,
                Some(bson::doc! { "k": f64::NAN }),
            )
            .unwrap()
            .created
            .unwrap()
        };
        let first = create(&a);
        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = create(&b);
        assert!(first < second, "the fixture needs two independent creations, A's first");

        for _ in 0..3 {
            sync(&a, &b);
        }
        let collection = kimmy_core::CollectionId::derive("shop", "orders");
        for (member, e) in [("A", &a), ("B", &b)] {
            let held = e.get_collection("shop", "orders").unwrap();
            assert_eq!(held.index("z_nan").unwrap().created, Some(second), "{member}: the later");
            assert_eq!(
                e.index_dropped_at(collection, kimmy_core::IndexMeta::derive_id("z_nan")).unwrap(),
                None,
                "{member}: settled by the merge, so no drop was recorded to replace an index"
            );
        }
    }

    #[test]
    fn a_replicated_decimal_moving_across_the_filter_is_refiled_on_the_peer() {
        // The old-image unfile on the replicated path. A peer applying a
        // document's moves across a partial filter must hold it where the
        // origin does after each one -- a stale entry is a candidate for every
        // query for ever. Through schema 4 the decimal moved the document into
        // ADR-185's undecidable run; since ADR-238 the filter decides it on
        // both members, by its value.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index_with(
            "shop",
            "orders",
            vec![field("a")],
            false,
            Default::default(),
            Some("a_gt5".into()),
            None,
            Some(bson::doc! { "k": { "$gt": 5 } }),
        )
        .unwrap();
        pull(&b, &a);
        // Every entry the index holds, sentinel runs included, and its unkeyed
        // run alone.
        let held = |e: &Engine| {
            let coll = e.get_collection("shop", "orders").unwrap();
            let id = coll.index("a_gt5").expect("the index is held").id;
            let all = crate::index::scan_range(
                e,
                crate::WalkScope::Request,
                coll.id,
                id,
                &[],
                None,
                crate::index::Unkeyed::Exclude,
            )
            .unwrap();
            (all.len(), e.unkeyed_count(&coll, id).unwrap())
        };
        let dec = |s: &str| bson::Bson::Decimal128(s.parse().unwrap());
        let coll = a.get_collection("shop", "orders").unwrap();
        a.insert(&coll, bson::doc! { "_id": 1_i64, "k": dec("1"), "a": 1 }).unwrap();
        pull(&b, &a);
        assert_eq!(held(&b), (0, 0), "a decimal the filter does not select: absent on the peer");

        for (k, inside) in [
            (dec("9"), 1),
            (bson::Bson::Int32(9), 1),
            (dec("5.0"), 0),
            (dec("5.000000000000000000000000000000001"), 1),
            (bson::Bson::Int32(1), 0),
        ] {
            a.replace(
                &coll,
                &DocId::Int64(1),
                bson::doc! { "_id": 1_i64, "k": k.clone(), "a": 1 },
                false,
            )
            .unwrap();
            pull(&b, &a);
            assert_eq!(held(&a), (inside, 0), "the origin, at k = {k:?}");
            assert_eq!(held(&b), held(&a), "the peer holds it where the origin does, at k = {k:?}");
        }
    }

    #[test]
    fn a_merged_pair_of_selected_decimals_is_a_reported_violation() {
        // The money field on the replicated path. Each member accepts its own
        // `{email: "x", balance: Decimal128("10")}` before it has seen the
        // other's, which a leaderless store cannot prevent. Through schema 4
        // both were undecidable under `{balance: {$gt: 0}}` and nothing was
        // recorded; decided by value, both are selected and keyed under "x", so
        // the merge reports the collision on each member rather than refusing
        // it (ADR-020).
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "accounts").unwrap();
        a.create_index_with(
            "shop",
            "accounts",
            vec![field("email")],
            true,
            Default::default(),
            Some("money_once".into()),
            None,
            Some(bson::doc! { "balance": { "$gt": 0 } }),
        )
        .unwrap();
        pull(&b, &a);
        let dec = |s: &str| bson::Bson::Decimal128(s.parse().unwrap());
        let ca = a.get_collection("shop", "accounts").unwrap();
        let cb = b.get_collection("shop", "accounts").unwrap();
        a.insert(&ca, bson::doc! { "_id": 1_i64, "email": "x", "balance": dec("10") }).unwrap();
        b.insert(&cb, bson::doc! { "_id": 2_i64, "email": "x", "balance": dec("10.00") }).unwrap();
        // And one each that the filter does not select: never a violation.
        a.insert(&ca, bson::doc! { "_id": 3_i64, "email": "y", "balance": dec("-1") }).unwrap();
        b.insert(&cb, bson::doc! { "_id": 4_i64, "email": "y", "balance": dec("0E+3") }).unwrap();
        pull(&b, &a);
        pull(&a, &b);
        assert_eq!(a.unique_violations(), 1, "the selected pair, once, on the member that merged");
        assert_eq!(b.unique_violations(), 1, "and on the other");
        for (e, coll) in [(&a, &ca), (&b, &cb)] {
            for id in 1..=4 {
                assert!(e.get(coll, &DocId::Int64(id)).unwrap().is_some(), "{id} converged");
            }
        }
    }

    #[test]
    fn a_nested_key_order_is_part_of_the_filter() {
        // `find` compares an embedded document field by field, in order, so these
        // two filters select different documents — and the definition check
        // called them one, answering a re-create with the old filter.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let create = |filter: bson::Document| {
            a.create_index_with(
                "shop",
                "orders",
                vec![field("z")],
                false,
                Default::default(),
                Some("z".into()),
                None,
                Some(filter),
            )
        };
        let held = bson::doc! { "k": { "a": 1, "b": 2 } };
        let swapped = bson::doc! { "k": { "b": 2, "a": 1 } };
        let document = bson::doc! { "k": { "a": 1, "b": 2 } };
        assert_ne!(
            kimmy_core::PartialFilter::parse(&held).unwrap().selects(&document),
            kimmy_core::PartialFilter::parse(&swapped).unwrap().selects(&document),
            "premise: the two filters select different documents"
        );
        create(held).expect("the first create");
        let err = create(swapped).expect_err("a filter selecting other documents is a conflict");
        assert!(err.to_string().contains("partialFilterExpression"), "{err}");
    }

    /// `name`'s filter on `shop.orders` as `e` holds it, in the form two
    /// definitions are compared in.
    fn held_filter(e: &Engine, name: &str) -> Option<String> {
        let coll = e.get_collection("shop", "orders").unwrap();
        let index = coll.index(name).expect("the index is held");
        kimmy_core::index_meta::stored_filter::compared(&index.partial_filter)
    }

    /// The documents `name` holds on `e`, by their keys.
    ///
    /// The documents rather than their number: two filters that each select one
    /// document of two hold the same *count* and different documents, and it is
    /// which documents that a rebuild has to get right.
    fn held_documents(e: &Engine, name: &str) -> Vec<Vec<u8>> {
        let coll = e.get_collection("shop", "orders").unwrap();
        let index = coll.index(name).expect("the index is held");
        let mut keys = e.index_candidates(&coll, index.id, &[], &[0xFF]).unwrap();
        keys.sort();
        keys
    }

    /// `z` on `shop.orders`, created on `e` with `filter`, and its stamp.
    fn create_z(e: &Engine, filter: bson::Document) -> Stamp {
        e.create_index_with(
            "shop",
            "orders",
            vec![field("z")],
            false,
            Default::default(),
            Some("z".into()),
            None,
            Some(filter),
        )
        .unwrap()
        .created
        .unwrap()
    }

    #[test]
    fn two_members_creating_one_index_with_a_nested_order_swapped_settle_on_one_filter() {
        // The two filters select different documents, so they are two
        // definitions, and two members holding them must settle on one — the
        // later, as any two rival definitions do (ADR-132). A check that called
        // them one stamp-merged them instead, and each member kept its own
        // filter for good: one entry on A, none on B, with no warning.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let coll = a.get_collection("shop", "orders").unwrap();
        // One document for each filter, so that the loser's index is not merely
        // cleared on its way to agreement: the winning filter selects a
        // document, so a rebuild that did not happen reads as an empty index.
        a.insert(&coll, bson::doc! { "_id": 1_i64, "k": { "a": 1, "b": 2 }, "z": 1 }).unwrap();
        a.insert(&coll, bson::doc! { "_id": 2_i64, "k": { "b": 2, "a": 1 }, "z": 2 }).unwrap();
        pull(&b, &a);

        let first = create_z(&a, bson::doc! { "k": { "a": 1, "b": 2 } });
        std::thread::sleep(std::time::Duration::from_millis(2));
        let later = bson::doc! { "k": { "b": 2, "a": 1 } };
        let second = create_z(&b, later.clone());
        assert!(first < second, "the fixture needs two independent creations, A's first");
        // Both halves of the premise, separately: a tuple comparison passes on
        // the filter alone, with the two memberships equal.
        assert_ne!(held_filter(&a, "z"), held_filter(&b, "z"), "premise: two definitions");
        assert_ne!(
            held_documents(&a, "z"),
            held_documents(&b, "z"),
            "premise: and two memberships — each filter selects the document the other does not"
        );

        for _ in 0..3 {
            sync(&a, &b);
        }
        assert_eq!(held_filter(&a, "z"), held_filter(&b, "z"), "one definition on both members");
        assert_eq!(
            held_filter(&a, "z"),
            kimmy_core::index_meta::stored_filter::compared(&Some(later)),
            "the later one"
        );
        let held = held_documents(&a, "z");
        assert_eq!(held, held_documents(&b, "z"), "and one membership");
        assert_eq!(
            held,
            vec![crate::index::doc_key_for(&DocId::Int64(2)).unwrap()],
            "which is what the definition that stands selects: the loser's index was rebuilt, \
             not merely cleared"
        );
    }

    #[test]
    fn two_members_creating_one_index_with_its_top_level_order_swapped_merge() {
        // The control. The top level is a conjunction, so its order selects
        // nothing: the same definition, settled by the stamp merge, with
        // nothing replaced.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let coll = a.get_collection("shop", "orders").unwrap();
        a.insert(&coll, bson::doc! { "_id": 1_i64, "k": 9, "x": 1, "z": 1 }).unwrap();
        pull(&b, &a);

        let first = create_z(&a, bson::doc! { "x": { "$exists": true }, "k": { "$gt": 5 } });
        std::thread::sleep(std::time::Duration::from_millis(2));
        let second = create_z(&b, bson::doc! { "k": { "$gt": 5 }, "x": { "$exists": true } });
        assert!(first < second, "the fixture needs two independent creations, A's first");

        for _ in 0..3 {
            sync(&a, &b);
        }
        let collection = kimmy_core::CollectionId::derive("shop", "orders");
        for (member, e) in [("A", &a), ("B", &b)] {
            let held = e.get_collection("shop", "orders").unwrap();
            assert_eq!(held.index("z").unwrap().created, Some(second), "{member}: the later stamp");
            assert_eq!(
                e.index_dropped_at(collection, kimmy_core::IndexMeta::derive_id("z")).unwrap(),
                None,
                "{member}: merged, so no drop was recorded to replace an index"
            );
            assert_eq!(
                held_documents(e, "z"),
                vec![crate::index::doc_key_for(&DocId::Int64(1)).unwrap()],
                "{member}: and the document is held"
            );
        }
    }

    #[test]
    fn two_members_creating_one_identical_definition_converge_on_one_creation_stamp() {
        // The stamp has to converge, not only the definition. After ADR-132
        // it is the sole arbiter of whether a replayed drop applies, so two
        // members holding the same definition under two stamps answer the
        // same drop differently — and nothing re-serves the creations, both
        // having been witnessed, so the split is permanent and silent: the
        // drop is `Applied` on both sides, no counter moves and lag reads 0.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        // Two creations in one millisecond leave no stamp between them for
        // the drop below to occupy — the interesting case is the partition
        // that lasts, so the fixture makes the gap real rather than hoping
        // the scheduler provides one.
        std::thread::sleep(std::time::Duration::from_millis(2));
        b.create_collection("shop", "orders").unwrap();
        b.create_index("shop", "orders", vec![field("email")], true, None).unwrap();

        let stamps = |e: &Engine| {
            e.get_collection("shop", "orders").unwrap().index("email_1").unwrap().created.unwrap()
        };
        let (first, second) = (stamps(&a), stamps(&b));
        assert!(first < second, "the fixture needs two independent creations, A's first");

        // Heal, both ways and to quiescence.
        for _ in 0..3 {
            sync(&a, &b);
        }
        assert_eq!(stamps(&a), second, "the later creation is the one that stands");
        assert_eq!(stamps(&b), second, "on both members");

        // And a drop stamped between the two creations — which is exactly
        // what anti-entropy delivers on heal — now resolves the same way on
        // each of them.
        let between = Stamp::new(
            Hlc::new(first.hlc.wall_ms + 1, 0),
            kimmy_core::NodeId::from_bytes([9; 16]),
            Epoch::ZERO,
        );
        assert!(between > first && between < second, "the fixture's drop sits between them");
        let drop = crate::engine::ddl_entry(
            between,
            OpKind::DropIndex,
            kimmy_core::CollectionId::derive("shop", "orders"),
            &kimmy_core::IndexDrop {
                db: "shop".into(),
                collection: "orders".into(),
                index: "email_1".into(),
            },
        )
        .unwrap();
        for engine in [&a, &b] {
            engine.apply_batch(std::slice::from_ref(&drop)).unwrap();
        }
        let holds =
            |e: &Engine| e.get_collection("shop", "orders").unwrap().index("email_1").is_some();
        assert_eq!(holds(&a), holds(&b), "the members must answer one drop alike");
        assert!(holds(&a), "and the drop precedes the creation that stands, so it is history");
    }

    #[test]
    fn an_identical_definition_is_not_re_stamped_by_a_local_recreation() {
        // The merge is for definitions arriving from a peer. A client asking
        // again for an index it already has is idempotent and mints no entry,
        // so moving the stamp here would be a decision no peer ever hears of
        // — which is the divergence the merge exists to close, from the other
        // side.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let first = a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let again = a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        assert_eq!(again.created, first.created, "an idempotent local create moves nothing");
        assert_eq!(
            a.get_collection("shop", "orders").unwrap().index("email_1").unwrap().created,
            first.created
        );
    }

    #[test]
    fn an_unstamped_index_learns_its_stamp_from_the_peer_that_has_one() {
        // The other half of the merge: an index stored before the stamp
        // existed is ambiguous, and a peer holding the same definition with a
        // stamp has the answer. Adopting it ends the ambiguity rather than
        // inventing one, and is what stops the two from answering a drop
        // differently for as long as the pair lives.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let created = a.get_collection("shop", "orders").unwrap().index("email_1").unwrap().created;
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        b.apply_batch(&history).unwrap();
        restamp_index(&b, "shop", "orders", "email_1", None);

        b.apply_batch(&history).unwrap();

        assert_eq!(
            b.get_collection("shop", "orders").unwrap().index("email_1").unwrap().created,
            created,
            "the definition's true creation stamp is learned from the peer that carries it"
        );
    }

    #[test]
    fn a_losing_definition_is_not_re_served_to_a_third_member() {
        // Why `IndexCreated::Older` exists at all. A creation this node has
        // decided is history must not be appended: appending it would
        // propagate through this node a definition this node does not hold,
        // to every member that pulls from it, for ever. ADR-123's rule for a
        // refusal, and ADR-132's for a loser.
        let node = |n: u8| kimmy_core::NodeId::from_bytes([n; 16]);
        let earlier = Stamp::new(Hlc::new(1_000, 0), node(1), Epoch::ZERO);
        let later = Stamp::new(Hlc::new(2_000, 0), node(2), Epoch::ZERO);
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let loser = create_index_entry(
            id,
            "shop",
            "orders",
            definition("by_email", vec![field("email")], false, Some(earlier)),
            earlier,
        );
        let winner = create_index_entry(
            id,
            "shop",
            "orders",
            definition("by_email", vec![field("email")], true, Some(later)),
            later,
        );

        let (m, _dm) = engine();
        m.create_collection("shop", "orders").unwrap();
        m.apply_batch(&[winner]).unwrap();
        let outcome = m.apply_batch(&[loser]).unwrap();
        assert_eq!(outcome.ddl_refused, 0, "history, not a refusal: {outcome:?}");

        let served =
            m.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        assert!(
            !served.iter().any(|e| e.kind == OpKind::CreateIndex && e.stamp == earlier),
            "this node must not serve onward a definition it decided was history: {served:?}"
        );
        assert!(
            served.iter().any(|e| e.kind == OpKind::CreateIndex && e.stamp == later),
            "and it must still serve the one it holds"
        );
    }

    #[test]
    fn a_replicated_unique_index_whose_backfill_collides_is_built_with_the_collision_recorded() {
        // ADR-020 for a definition rather than a document: A created a unique
        // index over its one document; B, partitioned, holds a document with
        // the same value. When A's create reaches B the backfill finds the
        // two sharing a key. Refusing the create would leave B without the
        // index for ever — every later write A checks would go unchecked on
        // B, and index-backed queries would answer differently on the two
        // members — so the index is built in full and the collision is
        // recorded, exactly as a merged write's is.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a", "email": "clash@x" }).unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, None).unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "b", "email": "clash@x" }).unwrap();

        let outcome = pull(&b, &a);
        assert_eq!(outcome.ddl_refused, 0, "built, not refused: {outcome:?}");
        assert_eq!(outcome.ddl, 2, "the collection and the index: {outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.index("email_1").expect("the unique index must exist on B");
        assert!(index.unique);

        // Built in full: both holders are in the index, so an index-backed
        // query finds both.
        let entries = crate::index::scan_range(
            &b,
            crate::WalkScope::Request,
            cb.id,
            index.id,
            &[],
            None,
            crate::index::Unkeyed::Exclude,
        )
        .unwrap();
        assert_eq!(entries.len(), 2, "every document is indexed, the colliding one included");

        // Recorded the way a merged write's collision is.
        assert_eq!(b.unique_violations(), 1, "counted once per shared key");
        let live = b.live_unique_violations(&cb, None, crate::WalkScope::Request).unwrap();
        assert_eq!(live.len(), 1, "the violations route reports it: {live:?}");
        assert_eq!(live[0].index, "email_1");
        let mut ids: Vec<String> = live[0].ids.iter().map(|id| id.to_string()).collect();
        ids.sort();
        assert_eq!(ids, vec!["a", "b"], "naming every holder");
        let recorded = b
            .read_oplog_from(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == OpKind::UniqueViolation)
            .count();
        assert_eq!(recorded, 1, "a `UniqueViolation` entry exists for change streams");

        // And the constraint is live for what comes next: a local write
        // through it is checked.
        let refused = b.insert(&cb, doc! { "_id": "c", "email": "clash@x" });
        assert!(
            matches!(
                refused,
                Err(crate::StorageError::Core(kimmy_core::Error::UniqueViolation { .. }))
            ),
            "a later local write through the index must be checked: {refused:?}"
        );
        assert!(b.insert(&cb, doc! { "_id": "d", "email": "free@x" }).is_ok());
    }

    /// An index definition as a peer would put it on the wire, stamped where
    /// a test says it was created.
    ///
    /// Hand-built rather than replicated out of a second engine so that the
    /// two definitions of a concurrent creation sit in a *known* order: two
    /// engines creating an index microseconds apart land in the same
    /// millisecond, where the node id breaks the tie and the winner is
    /// whichever `NodeId::generate` happened to produce.
    fn create_index_entry(
        collection: kimmy_core::CollectionId,
        db: &str,
        name: &str,
        index: crate::meta::IndexMeta,
        stamp: Stamp,
    ) -> OplogEntry {
        crate::engine::ddl_entry(
            stamp,
            OpKind::CreateIndex,
            collection,
            &kimmy_core::IndexCreate { db: db.to_string(), collection: name.to_string(), index },
        )
        .unwrap()
    }

    /// A definition under `name`, stamped `created`.
    fn definition(
        name: &str,
        fields: Vec<crate::meta::IndexField>,
        unique: bool,
        created: Option<Stamp>,
    ) -> crate::meta::IndexMeta {
        crate::meta::IndexMeta {
            id: kimmy_core::IndexMeta::derive_id(name),
            name: name.to_string(),
            fields,
            unique,
            enforcement: Default::default(),
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created,
        }
    }

    /// Rewrite an index's creation stamp in place: `None` stands in for one
    /// stored by a build that recorded none, and an explicit stamp puts a
    /// local definition in a known order against an arriving one without
    /// racing the wall clock.
    fn restamp_index(
        engine: &Engine,
        db: &str,
        collection: &str,
        name: &str,
        created: Option<Stamp>,
    ) {
        let mut meta = engine.get_collection(db, collection).unwrap();
        meta.indexes.iter_mut().find(|i| i.name == name).expect("the index is here").created =
            created;
        // Straight at the database, the way a test that means to write what
        // another build would have written does — the engine's own chokepoint
        // is for writes the engine makes.
        let db = engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::COLLECTIONS)
            .unwrap()
            .insert((meta.db.as_str(), collection), serde_json::to_vec(&meta).unwrap().as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    #[test]
    fn a_definition_refused_for_its_operator_is_refused_rather_than_failing_the_round() {
        // The mixed-version case. A later release grows the partial-filter
        // language, an upgraded member creates an index with a new operator, and
        // the entry reaches a member whose parser does not know it.
        // `PartialFilter::parse` refuses that filter with `UnsupportedOperator`,
        // which is a different variant from `Unsupported`: `settle` carried a
        // hand-written list of three variants that did not name it, so the whole
        // round failed on that entry, and failed again on every retry, instead
        // of skipping the one index as designed.
        //
        // The entry is built by hand because no door of this build stores such a
        // filter -- `create_index_inner` parses for every origin. That is the
        // case: the entry comes from a build whose parser accepted it.
        let node = kimmy_core::NodeId::from_bytes([7; 16]);
        let stamp = Stamp::new(Hlc::new(1_000, 0), node, Epoch::ZERO);
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let mut index = definition("by_shape", vec![field("size")], false, Some(stamp));
        let filter = doc! {"size": {"$sameShapeAs": 5}};
        // Premise: refused *for its operator*. Without this the test would pass
        // just as well on a filter refused as `InvalidQuery`, which was always
        // on settle's list and so proves nothing about this defect.
        assert!(
            matches!(
                kimmy_core::PartialFilter::parse(&filter),
                Err(kimmy_core::Error::UnsupportedOperator { .. })
            ),
            "premise: this build refuses that filter for its operator: {:?}",
            kimmy_core::PartialFilter::parse(&filter)
        );
        index.partial_filter = Some(filter);
        let entry = create_index_entry(id, "shop", "orders", index, stamp);

        let (m, _dm) = engine();
        m.create_collection("shop", "orders").unwrap();
        let outcome = m.apply_batch(&[entry]).expect("the round completes rather than failing");

        assert_eq!(outcome.ddl_refused, 1, "the one index is skipped and counted: {outcome:?}");
        assert!(
            m.get_collection("shop", "orders").unwrap().index("by_shape").is_none(),
            "and it is not built"
        );
    }

    #[test]
    fn a_definition_holding_a_regex_value_is_refused_rather_than_failing_the_round() {
        // A bare regular expression as a field's value is a pattern in a filter
        // (ADR-267) and the partial-filter language has no patterns, so this build
        // refuses a definition that holds one, with `InvalidQuery`, which settles
        // as a request refusal: skipped and counted, not a failed round. No
        // released build stores one, so the entry is built by hand.
        let node = kimmy_core::NodeId::from_bytes([7; 16]);
        let stamp = Stamp::new(Hlc::new(1_000, 0), node, Epoch::ZERO);
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let mut index = definition("by_pattern", vec![field("size")], false, Some(stamp));
        let filter = doc! {"size": bson::Bson::RegularExpression(bson::Regex {
            pattern: "^a".try_into().unwrap(),
            options: "".try_into().unwrap(),
        })};
        assert!(
            matches!(
                kimmy_core::PartialFilter::parse(&filter),
                Err(kimmy_core::Error::InvalidQuery(_))
            ),
            "premise: refused as an invalid query: {:?}",
            kimmy_core::PartialFilter::parse(&filter)
        );
        index.partial_filter = Some(filter);
        let entry = create_index_entry(id, "shop", "orders", index, stamp);

        let (m, _dm) = engine();
        m.create_collection("shop", "orders").unwrap();
        let outcome = m.apply_batch(&[entry]).expect("the round completes rather than failing");

        assert_eq!(outcome.ddl_refused, 1, "the one index is skipped and counted: {outcome:?}");
        assert!(
            m.get_collection("shop", "orders").unwrap().index("by_pattern").is_none(),
            "and it is not built"
        );
    }

    #[test]
    fn concurrent_definitions_under_one_name_settle_on_the_later_stamp() {
        // Two members created one name with different definitions while they
        // could not see each other. ADR-123 left both standing, counted; a
        // schema that stays divergent for ever is not a resting state, and
        // the round of 2026-09-03 watched two collections sit that way. They
        // settle the way two concurrent writes to one document settle: the
        // later stamp wins, on whichever member the entries reach in
        // whichever order (ADR-132).
        let node = |n: u8| kimmy_core::NodeId::from_bytes([n; 16]);
        let earlier = Stamp::new(Hlc::new(1_000, 0), node(1), Epoch::ZERO);
        let later = Stamp::new(Hlc::new(2_000, 0), node(2), Epoch::ZERO);
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let loser = definition("by_email", vec![field("email")], false, Some(earlier));
        let winner = definition("by_email", vec![field("email")], true, Some(later));
        let entries = [
            create_index_entry(id, "shop", "orders", loser, earlier),
            create_index_entry(id, "shop", "orders", winner, later),
        ];

        // Both orders, because a member cannot choose which reaches it first.
        for order in [[0, 1], [1, 0]] {
            let (m, _dm) = engine();
            m.create_collection("shop", "orders").unwrap();
            for i in order {
                let outcome = m.apply_batch(&[entries[i].clone()]).unwrap();
                assert_eq!(outcome.ddl_refused, 0, "neither definition is refused: {outcome:?}");
            }

            let index = m
                .get_collection("shop", "orders")
                .unwrap()
                .index("by_email")
                .cloned()
                .expect("the name still holds an index");
            assert!(index.unique, "the later definition wins, arriving {order:?}");
            assert_eq!(index.created, Some(later), "and it keeps the stamp that won");
        }
    }

    #[test]
    fn the_loser_of_a_concurrent_creation_does_not_come_back_through_a_replayed_create() {
        // The resolution has to hold against a re-served window, which
        // anti-entropy produces routinely — otherwise the two definitions
        // would trade places on every round for ever.
        let node = |n: u8| kimmy_core::NodeId::from_bytes([n; 16]);
        let earlier = Stamp::new(Hlc::new(1_000, 0), node(1), Epoch::ZERO);
        let later = Stamp::new(Hlc::new(2_000, 0), node(2), Epoch::ZERO);
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        let loser = create_index_entry(
            id,
            "shop",
            "orders",
            definition("by_email", vec![field("email")], false, Some(earlier)),
            earlier,
        );
        let winner = create_index_entry(
            id,
            "shop",
            "orders",
            definition("by_email", vec![field("email")], true, Some(later)),
            later,
        );

        let (m, _dm) = engine();
        let cm = m.create_collection("shop", "orders").unwrap();
        m.apply_batch(&[loser.clone(), winner.clone()]).unwrap();
        // The tombstone the replacement records stands at the *winner's*
        // stamp. Above it, the winner's own re-delivery would read as history
        // and the definition could never be rebuilt after a later drop; below
        // it, the loser's replay reaches the comparison instead of being
        // stopped here. Recorded rather than inferred, so neither bound can
        // move unnoticed.
        assert_eq!(
            m.index_dropped_at(cm.id, kimmy_core::IndexMeta::derive_id("by_email")).unwrap(),
            Some(later),
            "the supersede's tombstone is the winner's stamp"
        );
        for _ in 0..3 {
            let outcome = m.apply_batch(&[loser.clone(), winner.clone()]).unwrap();
            assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
            let index =
                m.get_collection("shop", "orders").unwrap().index("by_email").unwrap().clone();
            assert!(index.unique, "the winner stands through a re-served window");
        }
    }

    #[test]
    fn a_rival_definition_with_no_creation_stamp_is_still_refused_and_counted() {
        // The stored-format rule. An index written before the creation stamp
        // existed carries none, and a stamp invented for it here would decide
        // a comparison this node knows nothing about — so there is nothing to
        // compare, and the arrival is skipped, counted and named exactly as
        // ADR-123 left it. The ambiguity ends the first time the index is
        // recreated.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, Some("by_email".into()))
            .unwrap();
        b.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        restamp_index(&b, "shop", "orders", "by_email", None);
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "after" }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.ddl_refused, 1, "{outcome:?}");
        assert!(
            !b.get_collection("shop", "orders").unwrap().index("by_email").unwrap().unique,
            "B keeps the definition it cannot arbitrate away"
        );
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(
            b.get(&cb, &DocId::String("after".into())).unwrap().is_some(),
            "and the refusal does not stop the entries behind it"
        );
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default(), "witnessed, not re-served");
    }

    #[test]
    fn a_definition_that_wins_the_stamp_but_cannot_be_applied_leaves_the_one_it_would_replace() {
        // ADR-123's guard, kept honest against the rule that replaces its
        // `IndexExists` case. A refusal is still a refusal: the winning
        // definition is one this build cannot apply — a TTL over two fields,
        // which no member can mint but a re-served or hand-built entry can
        // carry — so the whole replacement aborts. B keeps the index it had
        // rather than ending with neither, and the round goes on, skipped
        // and counted, rather than wedging. Under ADR-139 no *document* can
        // make a non-unique definition unbuildable any more, which is why
        // the winner here is unbuildable by shape.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();
        b.create_index("shop", "orders", vec![field("tags")], false, Some("probe".into())).unwrap();
        // B's definition is older than anything A can mint, so a winner's
        // stamp beats it.
        restamp_index(
            &b,
            "shop",
            "orders",
            "probe",
            Some(Stamp::new(Hlc::new(1, 0), kimmy_core::NodeId::from_bytes([0; 16]), Epoch::ZERO)),
        );
        let held = b.get_collection("shop", "orders").unwrap().index("probe").unwrap().id;
        let before = crate::index::scan_range(
            &b,
            crate::WalkScope::Request,
            cb.id,
            held,
            &[],
            None,
            crate::index::Unkeyed::Exclude,
        )
        .unwrap();
        assert!(!before.is_empty(), "the fixture gave the index entries to lose");

        let ca = a.get_collection("shop", "orders").unwrap();
        let stamp = a.next_stamp();
        let mut winner =
            definition("probe", vec![field("tags"), field("cats")], false, Some(stamp));
        winner.expire_after_secs = Some(60);
        a.insert(&ca, doc! { "_id": "after" }).unwrap();
        let mut batch = vec![create_index_entry(ca.id, "shop", "orders", winner, stamp)];
        batch.extend(
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries,
        );
        batch.sort_by_key(|e| e.stamp);

        let outcome = b.apply_batch(&batch).unwrap();
        assert_eq!(outcome.ddl_refused, 1, "skipped and counted, not applied: {outcome:?}");
        let index = b.get_collection("shop", "orders").unwrap().index("probe").cloned().unwrap();
        assert_eq!(
            index.fields.len(),
            1,
            "the replacement aborted whole: B keeps its own definition, not neither"
        );
        let after = crate::index::scan_range(
            &b,
            crate::WalkScope::Request,
            cb.id,
            index.id,
            &[],
            None,
            crate::index::Unkeyed::Exclude,
        )
        .unwrap();
        for key in &before {
            assert!(
                after.contains(key),
                "every entry the index held is still there: the transaction that removed them \
                 aborted with the failed build"
            );
        }
        assert!(
            b.get(&cb, &DocId::String("after".into())).unwrap().is_some(),
            "the entries behind the refusal still arrive"
        );
        assert!(
            b.witnessed_vector().unwrap().get(stamp.origin()) >= stamp.hlc,
            "witnessed, so it would not be re-requested"
        );
    }

    #[test]
    fn vector_configuration_replicates_and_can_be_turned_off() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();

        sync(&a, &b);
        assert!(
            b.get_collection("shop", "orders").unwrap().vector.is_some(),
            "embedding settings must replicate, or nodes would disagree about what to embed"
        );

        a.disable_vectors("shop", "orders", false).unwrap();
        sync(&a, &b);

        assert!(
            b.get_collection("shop", "orders").unwrap().vector.is_none(),
            "turning it off must replicate as well"
        );
    }

    #[test]
    fn a_replicated_chunk_bumps_the_vector_generation_on_the_applier() {
        // The index cache reads the generation to notice a write. On a member
        // that does not own a collection's embedding every chunk arrives by
        // replication, so if only a local `put_vectors` moved the counter a
        // graph built there would be served as fresh for as long as the
        // process lived — the 30 s staleness bound docs/vectors.md promises
        // would not exist on exactly the members reads are routed to.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        sync(&a, &b);
        let shadow_b = b.vector_collection("shop", "orders").unwrap().unwrap();
        assert_eq!(b.vector_generation(shadow_b.id), 0, "nothing written yet");

        let shadow_a = a.vector_collection("shop", "orders").unwrap().unwrap();
        let source = DocId::Int64(1);
        a.put_vectors(
            &shadow_a,
            &source,
            &[kimmy_core::VectorRecord {
                source: source.clone(),
                chunk: 0,
                source_hlc: Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![1.0, 0.0, 0.0, 0.0],
                text: "t".into(),
                config: None,
                text_fp: None,
            }],
        )
        .unwrap();
        sync(&a, &b);
        assert_eq!(
            b.count(&shadow_b, crate::WalkScope::Request).unwrap(),
            1,
            "the chunk must have replicated"
        );
        let after_put = b.vector_generation(shadow_b.id);
        assert!(after_put > 0, "a replicated chunk write must bump the applier's generation");

        // Peers resend overlapping ranges by design. A re-delivery is
        // superseded — nothing is written — so nothing has changed for the
        // index to notice, and the counter must hold still.
        let entries =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let outcome = b.apply_batch(&entries).unwrap();
        assert_eq!(outcome.applied, 0, "the whole window was already applied");
        assert_eq!(
            b.vector_generation(shadow_b.id),
            after_put,
            "a superseded re-delivery writes nothing and must not bump"
        );

        // A replicated delete is a tombstone into the shadow collection. It
        // removes a chunk from what a search can find, so it has to count
        // exactly as a local removal of the chunk by its name does.
        let chunk = kimmy_core::VectorRecord::id(&kimmy_core::ChunkSource::from(&source), 0);
        assert!(a.delete(&shadow_a, &chunk).unwrap());
        sync(&a, &b);
        assert_eq!(
            b.count(&shadow_b, crate::WalkScope::Request).unwrap(),
            0,
            "the tombstone must have replicated"
        );
        assert!(
            b.vector_generation(shadow_b.id) > after_put,
            "a replicated chunk delete must bump the applier's generation"
        );
    }

    #[test]
    fn replicated_schema_changes_are_idempotent() {
        // Peers resend overlapping ranges, so applying the same creation twice
        // must not error or duplicate anything.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();

        let entries =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        b.apply_batch(&entries).unwrap();

        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(cb.indexes.len(), 1, "a resend must not duplicate the index");
    }

    #[test]
    fn a_replicated_database_drop_takes_an_orphan_shadow_off_the_peer() {
        // The orphan ADR-138 describes lives on a peer, not only where the
        // drop is issued. A database drop that skipped it locally would mint
        // nothing for it, and the peer would keep listing a database the
        // issuer had just been told was gone.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orphan = b
            .create_system_collection("shop", &kimmy_core::vector_meta::shadow_name("docs"))
            .unwrap();
        a.create_collection("shop", "orders").unwrap();
        sync(&a, &b);
        assert_eq!(a.list_collections("shop").unwrap().len(), 2, "a holds orders and the orphan");
        assert_eq!(b.list_collections("shop").unwrap().len(), 2, "so does b");

        assert!(a.drop_database("shop").unwrap());
        assert!(a.list_collections("shop").unwrap().is_empty());
        assert!(
            b.get_collection("shop", &orphan.name).is_ok(),
            "nothing has reached b yet; the round below is what removes it"
        );

        sync(&a, &b);
        assert!(
            b.list_collections("shop").unwrap().is_empty(),
            "the peer still lists {:?}",
            b.list_collections("shop").unwrap().iter().map(|c| &c.name).collect::<Vec<_>>()
        );
        assert!(!b.database_exists("shop").unwrap());
        assert!(b.collection_by_id(orphan.id).unwrap().is_none());
    }

    #[test]
    fn replicating_a_schema_change_does_not_amplify_it() {
        // Applying a replicated DDL entry must not mint a local one. If it did,
        // the peer would pull that back, apply it, mint another, and the two
        // nodes would trade the same change forever — the oplog growing on
        // every round while nothing changed.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, None).unwrap();

        sync(&a, &b);
        let after_first = (
            a.read_arrival_from(0, 10_000).unwrap().len(),
            b.read_arrival_from(0, 10_000).unwrap().len(),
        );

        for _ in 0..5 {
            sync(&a, &b);
        }
        let after_five_more = (
            a.read_arrival_from(0, 10_000).unwrap().len(),
            b.read_arrival_from(0, 10_000).unwrap().len(),
        );

        assert_eq!(
            after_first, after_five_more,
            "repeated rounds must transfer nothing new; the oplog grew from {after_first:?} \
             to {after_five_more:?}"
        );
    }

    #[test]
    fn a_replicated_change_keeps_its_originating_stamp() {
        // The entry a peer stores has to be the one that was sent, not a
        // re-stamped copy: version vectors are keyed by originating node, so a
        // local stamp would make the peer look like the author and leave the
        // real origin permanently outstanding.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();

        sync(&a, &b);

        let vector = b.version_vector().unwrap();
        assert!(
            vector.get(a.origin()) > Hlc::ZERO,
            "b must record coverage of a's writes under a's node id"
        );
        assert!(b.version_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    #[test]
    fn a_partitioned_peer_cannot_resurrect_a_dropped_collection() {
        // The scenario collection tombstones exist for.
        //
        // The partitioned peer has to keep *writing* for this to arise: only
        // then does the dropper fall behind it, and only then does it request
        // from the beginning and receive the peer's copy of the original
        // CreateCollection entry. Without that, the dropper is ahead of the
        // peer on every node and asks for nothing — which is why an earlier
        // version of this test passed even with the check removed.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "v": "original" }).unwrap();
        sync(&a, &b);

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some(), "b must start out holding it");

        // A drops the collection while B is unreachable...
        a.drop_collection("shop", "orders").unwrap();
        // ...and B, still partitioned, keeps serving writes to it.
        b.insert(&cb, doc! { "_id": 2, "v": "written during the partition" }).unwrap();

        // The drop ages out of A's oplog, leaving *only* the tombstone.
        // Tombstone retention is deliberately unbounded here: the point is the
        // window in which the oplog has forgotten and the tombstone has not.
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

        // B rejoins. A is now behind on B, so it asks from the beginning and
        // receives B's copy of the creation.
        pull(&a, &b);

        assert!(
            a.get_collection("shop", "orders").is_err(),
            "the dropped collection must not come back"
        );
    }

    #[test]
    fn documents_written_before_a_drop_do_not_return_to_a_recreated_collection() {
        // Recreating the collection is one route back; replaying its documents
        // into a node that has since recreated it is another.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        sync(&a, &b);

        // B keeps writing into the doomed collection while partitioned.
        let cb = b.get_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 2 }).unwrap();

        a.drop_collection("shop", "orders").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        a.finish_purges_now().unwrap();
        let ca = a.create_collection("shop", "orders").unwrap();

        pull(&a, &b);

        assert_eq!(
            a.count(&ca, crate::WalkScope::Request).unwrap(),
            0,
            "documents written before the drop must not flow back into the recreated collection"
        );
    }

    #[test]
    fn a_drop_still_replicates_to_a_peer_that_never_had_the_collection() {
        // The tombstone has to be recorded even when there is nothing local to
        // remove, or a third node could later reintroduce the collection.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.drop_collection("shop", "orders").unwrap();

        pull(&b, &a);

        let id = kimmy_core::CollectionId::derive("shop", "orders");
        assert!(
            b.collection_dropped_at(id).unwrap().is_some(),
            "b must remember the drop even though it never held the collection"
        );
        assert!(b.get_collection("shop", "orders").is_err());
    }

    #[test]
    fn recreating_after_a_drop_beats_the_tombstone() {
        // A tombstone must not make a name permanently unusable: a creation
        // stamped after the drop is a new collection, not a resurrection.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let recreated = a.create_collection("shop", "orders").unwrap();
        a.insert(&recreated, doc! { "_id": "new" }).unwrap();

        pull(&b, &a);

        let cb = b.get_collection("shop", "orders").expect("the recreation must replicate");
        assert!(b.get(&cb, &DocId::String("new".into())).unwrap().is_some());
    }

    #[test]
    fn a_replayed_drop_from_the_previous_incarnation_does_not_empty_the_recreation() {
        // The 2026-08-28 data loss. A creates, drops and recreates `orders`
        // and writes into the recreation; B has followed all of it. Then the
        // range containing the old drop is delivered again — the normal case
        // for overlapping batches — and must change nothing.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let recreated = a.create_collection("shop", "orders").unwrap();
        a.insert(&recreated, doc! { "_id": "kept" }).unwrap();
        pull(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "kept-on-b" }).unwrap();
        pull(&a, &b);
        assert_eq!(a.count(&recreated, crate::WalkScope::Request).unwrap(), 2);
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 2);

        // Re-deliver A's whole history to B, and B's whole history to A,
        // twice: the old drop rides along both times.
        for _ in 0..2 {
            let everything = a
                .entries_for_peer(Hlc::new(0, 0), BATCH, crate::WalkScope::Background)
                .unwrap()
                .entries;
            assert!(everything.iter().any(|e| e.kind == OpKind::DropCollection));
            b.apply_batch(&everything).unwrap();
            let everything = b
                .entries_for_peer(Hlc::new(0, 0), BATCH, crate::WalkScope::Background)
                .unwrap()
                .entries;
            a.apply_batch(&everything).unwrap();
        }

        let ca = a.get_collection("shop", "orders").expect("a still has the recreation");
        let cb = b.get_collection("shop", "orders").expect("b still has the recreation");
        assert_eq!(
            a.count(&ca, crate::WalkScope::Request).unwrap(),
            2,
            "a replayed drop must not empty the recreation"
        );
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            2,
            "a replayed drop must not empty the recreation"
        );
    }

    #[test]
    fn a_replayed_drop_is_ignored_on_a_peer_that_only_ever_saw_the_recreation() {
        // C never recorded the first drop, so it has no incarnation floor;
        // the guard has to fall back to the create's origin stamp.
        let (a, _da) = engine();
        let (c, _dc) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let recreated = a.create_collection("shop", "orders").unwrap();
        a.insert(&recreated, doc! { "_id": "kept" }).unwrap();

        let everything = a
            .entries_for_peer(Hlc::new(0, 0), BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries;
        let old_drop =
            everything.iter().find(|e| e.kind == OpKind::DropCollection).cloned().unwrap();
        let after_the_drop: Vec<_> =
            everything.iter().filter(|e| e.stamp > old_drop.stamp).cloned().collect();

        // C learns the recreation and the document first…
        c.apply_batch(&after_the_drop).unwrap();
        let cc = c.get_collection("shop", "orders").unwrap();
        assert_eq!(c.count(&cc, crate::WalkScope::Request).unwrap(), 1);
        // …and the old drop only afterwards.
        c.apply_batch(std::slice::from_ref(&old_drop)).unwrap();
        let cc = c.get_collection("shop", "orders").expect("the stale drop must not apply");
        assert_eq!(c.count(&cc, crate::WalkScope::Request).unwrap(), 1);
    }

    #[test]
    fn a_later_drop_still_drops_a_recreated_collection() {
        // The guard must not turn every drop after a recreation into a no-op.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        pull(&b, &a);
        assert!(b.get_collection("shop", "orders").is_ok());

        a.drop_collection("shop", "orders").unwrap();
        pull(&b, &a);
        assert!(b.get_collection("shop", "orders").is_err(), "a genuinely later drop applies");
    }

    #[test]
    fn collection_tombstones_are_collected_on_the_tombstone_window() {
        // They answer the same question as document tombstones over the same
        // window, so they expire on the same setting rather than on the oplog's.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let id = kimmy_core::CollectionId::derive("shop", "orders");
        assert!(a.collection_dropped_at(id).unwrap().is_some());
        assert!(
            a.collect_the_oplog_of_for_test(id) > 0,
            "premise: the log held entries of it; taken out as retention takes them, so B1 (ADR-275) keeps no tombstone for them"
        );

        let outcome = a
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                RetentionPolicy::new(DAY, 0),
            )
            .unwrap();

        assert!(outcome.tombstones_removed > 0);
        assert!(a.collection_dropped_at(id).unwrap().is_none());
    }

    fn vector_config() -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig {
            fields: vec!["text".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    #[test]
    fn a_node_joining_late_receives_the_whole_history() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        for i in 0..50i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        sync(&a, &b);

        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            50,
            "an empty peer must catch up from zero"
        );
    }

    #[test]
    fn three_nodes_converge_through_a_middle_peer() {
        // A and C never talk directly. Convergence has to be transitive, or a
        // partially connected cluster silently diverges.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        let cc = c.create_collection("shop", "orders").unwrap();

        a.insert(&ca, doc! { "_id": "a" }).unwrap();
        c.insert(&cc, doc! { "_id": "c" }).unwrap();

        sync(&a, &b);
        sync(&b, &c);
        sync(&a, &b);

        for (engine, coll) in [(&a, &ca), (&b, &cb), (&c, &cc)] {
            assert!(engine.get(coll, &DocId::String("a".into())).unwrap().is_some());
            assert!(engine.get(coll, &DocId::String("c".into())).unwrap().is_some());
        }
    }

    #[test]
    fn a_node_behind_on_two_peers_at_different_points_receives_both() {
        // The case the simpler convergence tests miss, and the reason the
        // request threshold is the *lowest* deficient point rather than any
        // other: C is behind on both A and B, and what it is missing from B is
        // stamped EARLIER than what it already holds from A.
        //
        // Starting the request at C's position for A would skip B's older entry
        // entirely — silently, since nothing else would notice.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        let cc = c.create_collection("shop", "orders").unwrap();

        // Oldest write in the cluster, and C never hears of it directly.
        b.insert(&cb, doc! { "_id": "b-oldest" }).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));

        // C catches up with A, so its vector holds a *non-zero* mark for A that
        // is later than B's write.
        a.insert(&ca, doc! { "_id": "a-first" }).unwrap();
        sync(&a, &c);
        std::thread::sleep(std::time::Duration::from_millis(5));

        // A writes again, so C is behind on A as well — but only slightly.
        a.insert(&ca, doc! { "_id": "a-second" }).unwrap();

        // B learns everything, so a single peer can serve both histories.
        sync(&a, &b);
        pull(&c, &b);

        for id in ["b-oldest", "a-first", "a-second"] {
            assert!(
                c.get(&cc, &DocId::String(id.into())).unwrap().is_some(),
                "{id} was skipped; the request started later than the earliest gap"
            );
        }
    }

    fn field(path: &str) -> crate::meta::IndexField {
        crate::meta::IndexField { path: path.into(), descending: false }
    }

    #[test]
    fn the_same_lag_measure_reversed_says_how_long_ago_a_peer_last_saw_us() {
        // Roles swapped, the measure is how long ago the peer last applied
        // an entry of an origin *this* node is ahead on, per origin, ignoring
        // origins it has never seen at all. Not what the stale-rejoiner
        // verdict runs on — that is `lag_beyond_horizon_ms` — but the same
        // rules about which origins count.
        use kimmy_core::{NodeId, Stamp};
        let a = NodeId::from_bytes([1; 16]);
        let b = NodeId::from_bytes([2; 16]);
        let c = NodeId::from_bytes([3; 16]);

        let mut mine = VersionVector::default();
        mine.observe(Stamp::new(Hlc::new(100_000, 0), a, Epoch::ZERO));
        mine.observe(Stamp::new(Hlc::new(90_000, 0), b, Epoch::ZERO));
        mine.observe(Stamp::new(Hlc::new(50_000, 0), c, Epoch::ZERO));

        // The peer last saw `a` at 10s, `b` at 90s (level), never `c`.
        let mut theirs = VersionVector::default();
        theirs.observe(Stamp::new(Hlc::new(10_000, 0), a, Epoch::ZERO));
        theirs.observe(Stamp::new(Hlc::new(90_000, 0), b, Epoch::ZERO));

        let now = 100_000;
        assert_eq!(
            lag_behind_ms(&theirs, &mine, now),
            90_000,
            "90 s behind on `a`; `c` does not count"
        );
        assert_eq!(lag_behind_ms(&mine, &theirs, now), 0, "and we trail it by nothing");

        // A fresh member trails nobody: it holds nothing old enough to resurrect.
        assert_eq!(lag_behind_ms(&VersionVector::default(), &mine, now), 0);
    }

    const HOUR_MS: u64 = 60 * 60 * 1000;

    #[test]
    fn a_gap_holding_nothing_collected_is_not_a_stale_rejoiner() {
        // The false verdict from the rolling restart (ADR-097). A wrote once,
        // idled 36 hours, wrote again; B holds the first write and has not yet
        // pulled the second. The span is 36 hours, but nothing in it was
        // collected: B can still be served the one entry it lacks.
        let a = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
        let first = Hlc::new(1_000, 0);
        let second = Hlc::new(1_000 + 36 * HOUR_MS, 0);
        let mut theirs = VersionVector::new();
        theirs.insert(a, first);
        let mut mine = VersionVector::new();
        mine.insert(a, second);

        // Five seconds after the second write, the age-behind measure reads
        // the whole silence too: the one-round spike ADR-122 keeps, because
        // the head vector cannot say the gap holds one entry five seconds
        // old. The verdict below cannot afford that, and does not use it.
        let now = second.wall_ms + 5_000;
        assert_eq!(lag_behind_ms(&theirs, &mine, now), 36 * HOUR_MS + 5_000);

        let mut collected = VersionVector::new();
        collected.insert(a, first);
        assert_eq!(
            lag_beyond_horizon_ms(&theirs, &mine, &collected),
            0,
            "B holds everything of A's that was collected, so it is not stale"
        );
        assert!(!lacks_collected(&theirs, &mine, &collected), "and it can be served");

        // Had A written in between and had that write been collected, B would
        // lack it, and the same span is then what it says it is.
        collected.insert(a, Hlc::new(1_000 + HOUR_MS, 0));
        assert_eq!(lag_beyond_horizon_ms(&theirs, &mine, &collected), 36 * HOUR_MS);
        assert!(lacks_collected(&theirs, &mine, &collected));

        // An origin the peer has never seen still counts for nothing, as in
        // `lag_behind_ms`: a brand-new member holds nothing to resurrect.
        assert_eq!(lag_beyond_horizon_ms(&VersionVector::default(), &mine, &collected), 0);
        // ...but a peer that holds *nothing* does lack what was collected, so
        // it is served a snapshot rather than a silent gap.
        assert!(lacks_collected(&VersionVector::default(), &mine, &collected));
    }

    #[test]
    fn an_origin_that_wrote_once_after_a_long_silence_is_still_servable() {
        // Two engines, the restart shape without a network. A writes, both
        // converge, B writes twice more, and everything ages past retention on
        // A — everything but B's last entry, which is the tail. Then A writes
        // once. B asks from A's *previous* write, which A collected along
        // with B's first, so by the threshold B is beyond the horizon and gets
        // a snapshot for a gap that holds exactly one servable entry.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1" }).unwrap();
        sync(&a, &b);
        let cb = b.get_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "b-1" }).unwrap();
        b.insert(&cb, doc! { "_id": "b-2" }).unwrap();
        sync(&a, &b);

        let a_previous = b.witnessed_vector().unwrap().get(a.origin());
        a.collect_garbage_at(
            crate::physical_now_ms() + 365 * 24 * HOUR_MS,
            RetentionPolicy::new(DAY, DAY),
        )
        .unwrap();
        assert!(
            a.oplog_collected_through().unwrap() > a_previous,
            "B's first write was collected after A's, so the coarse horizon is above A's previous write"
        );
        assert_eq!(
            a.oplog_collected().unwrap().get(a.origin()),
            a_previous,
            "the per-origin record names A's previous write as the last of A's collected"
        );

        a.insert(&ca, doc! { "_id": "a-2" }).unwrap();
        let held = b.witnessed_vector().unwrap();
        let from = held.behind(&a.version_vector().unwrap()).expect("B trails A now");
        assert_eq!(from, a_previous);

        assert!(
            !a.can_serve_from_oplog(from).unwrap(),
            "by the threshold, B is beyond the horizon"
        );
        assert!(
            a.can_serve_peer_holding(&held).unwrap(),
            "per origin, B lacks nothing A collected: it can be served the one entry"
        );

        // And it is exactly what a stale-rejoiner verdict must not fire on.
        let mine = a.witnessed_vector().unwrap();
        let theirs = b.version_vector().unwrap();
        assert_eq!(lag_beyond_horizon_ms(&theirs, &mine, &a.oplog_collected().unwrap()), 0);
    }

    #[test]
    fn a_peer_that_missed_a_collected_entry_is_beyond_the_horizon_per_origin_too() {
        // The control. B holds A's first write but not its second; A collects
        // the second along with the rest. B lacks something gone, at A's
        // origin, and both the threshold and the per-origin check say so.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1" }).unwrap();
        sync(&a, &b);
        a.insert(&ca, doc! { "_id": "a-2" }).unwrap();
        let cb = b.get_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "b-1" }).unwrap();
        b.insert(&cb, doc! { "_id": "b-2" }).unwrap();
        pull(&a, &b);

        a.collect_garbage_at(
            crate::physical_now_ms() + 365 * 24 * HOUR_MS,
            RetentionPolicy::new(DAY, DAY),
        )
        .unwrap();
        a.insert(&ca, doc! { "_id": "a-3" }).unwrap();

        let held = b.witnessed_vector().unwrap();
        let from = held.behind(&a.version_vector().unwrap()).unwrap();
        assert!(!a.can_serve_from_oplog(from).unwrap());
        assert!(!a.can_serve_peer_holding(&held).unwrap(), "B lacks A's collected second write");

        // A fresh peer against a node that has collected: a snapshot, as
        // before. Against one that has not: served, as before.
        assert!(!a.can_serve_peer_holding(&VersionVector::default()).unwrap());
        assert!(b.can_serve_peer_holding(&VersionVector::default()).unwrap());
    }
    /// Every `_id` a collection holds on `engine`, as strings, so two members
    /// can be compared document by document rather than by count.
    fn ids_on(engine: &Engine, db: &str, name: &str) -> std::collections::BTreeSet<String> {
        let Ok(coll) = engine.get_collection(db, name) else {
            return Default::default();
        };
        engine
            .snapshot_page(None, Some(coll.id))
            .unwrap()
            .documents
            .iter()
            .map(|d| d.id.to_string())
            .collect()
    }

    /// The hole a three-member cluster lost three runs of one origin's
    /// documents into, network-free.
    ///
    /// `from` is one threshold: this node's position on whichever advertised
    /// origin it trails most. When the peer advertises nothing new of a
    /// third origin, that origin does not set the threshold, and the window
    /// starts wherever this node stands on the *peer's* origin — which can
    /// be above its position on the third one. The peer keeps replicating
    /// between advertising its vector and serving the window, and under
    /// load that interval is seconds; if it appends the third origin's
    /// entries in it, the window carries the ones above the threshold and
    /// not the ones below. Observing the ones it carried raised this node's
    /// witnessed position over the ones it did not, and nothing ever asked
    /// for them again: a contiguous run of one origin's stamps, gone, with
    /// lag 0 and every round reporting success.
    ///
    /// The rule that closes it: a window is trusted only up to the vector
    /// that introduced it. An entry above what the peer advertised for its
    /// origin is left for the next window, which the peer will advertise
    /// and this node will ask from its own position for.
    #[test]
    fn entries_above_the_advertised_vector_are_left_for_the_next_window() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let on_a = a.create_collection("app", "docs").unwrap();
        round(&b, &a, BATCH);
        round(&c, &a, BATCH);
        let on_b = b.get_collection("app", "docs").unwrap();
        let on_c = c.get_collection("app", "docs").unwrap();

        // A's first run, which C never pulls directly before the race.
        a.insert_many(&on_a, (0..100).map(|i| doc! { "_id": i }).collect()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        // B writes after it, so C's position on B sorts above A's run.
        b.insert(&on_b, doc! { "_id": "b1" }).unwrap();
        round(&c, &b, BATCH);
        assert_eq!(
            c.count(&on_c, crate::WalkScope::Request).unwrap(),
            1,
            "C has B's write and none of A's yet"
        );

        // A's second run, above C's position on B; then B writes again so C
        // has something to pull from B.
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.insert_many(&on_a, (100..200).map(|i| doc! { "_id": i }).collect()).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        b.insert(&on_b, doc! { "_id": "b2" }).unwrap();

        // The race: C asks B for its vector — B advertises nothing of A's
        // that C lacks — and B pulls both of A's runs before serving C the
        // window. The window starts at C's position on B, so it carries A's
        // second run and not the first.
        let (outcome, window) = round_with_gap(&c, &b, BATCH, || {
            round(&b, &a, BATCH);
        });
        assert!(window.exhausted, "the shape needs a window the peer calls its whole tail");
        assert!(
            window.entries.iter().any(|e| e.stamp.node == a.node_id()),
            "and the window did carry entries of A's that B advertised none of"
        );
        assert!(
            outcome.deferred > 0,
            "entries above what B advertised for A are left for the next window: {outcome:?}"
        );
        let a_on_c = c.witnessed_vector().unwrap().get(a.origin());
        let a_advertised = window.entries.iter().find(|e| e.stamp.node == b.node_id());
        assert!(a_advertised.is_some());
        assert!(
            a_on_c < a.version_vector().unwrap().get(a.origin()),
            "C's witnessed position on A must not have jumped over the run it was not sent"
        );

        // From here every round succeeds, every window is exhausted, and the
        // lag gauge reads 0: whatever C still lacks has to arrive anyway.
        for _ in 0..4 {
            round(&c, &a, BATCH);
            round(&c, &b, BATCH);
        }
        let (on_a, on_c) = (ids_on(&a, "app", "docs"), ids_on(&c, "app", "docs"));
        assert!(
            on_a.is_subset(&on_c),
            "C must hold every document A holds; missing {:?}",
            on_a.difference(&on_c).collect::<Vec<_>>()
        );
        assert_eq!(on_c.len(), 202, "A's two runs and B's two writes");
        assert!(c.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }
    /// The window end named exactly (ADR-148): with the full stamp of the
    /// last entry examined, an origin that sorts after that stamp's node is
    /// raised only to the stamp's predecessor, because its entry at that
    /// very stamp — routine under a bulk load, where every member mints
    /// counters from zero in the same millisecond — was not examined.
    #[test]
    fn coverage_at_a_windows_end_does_not_claim_a_tie_from_a_later_node() {
        let early = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([1; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let last = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([5; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let later = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([9; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let at = Hlc::new(1_000, 3);
        let mut theirs = VersionVector::new();
        theirs.insert(early, Hlc::new(5_000, 0));
        theirs.insert(last, Hlc::new(5_000, 0));
        theirs.insert(later, Hlc::new(5_000, 0));

        let through =
            coverage_up_to(&theirs, WindowEnd::Through(Stamp::new(at, last.node, last.epoch)));
        assert_eq!(through.get(early), at, "an earlier node's entry at the stamp was examined");
        assert_eq!(through.get(last), at, "the entry itself was delivered");
        assert_eq!(through.get(later), at.predecessor(), "a later node's tie was not examined");

        let before =
            coverage_up_to(&theirs, WindowEnd::Before(Stamp::new(at, last.node, last.epoch)));
        assert_eq!(before.get(early), at);
        assert_eq!(before.get(last), at.predecessor(), "the entry itself was not taken");
        assert_eq!(before.get(later), at.predecessor());

        assert_eq!(coverage_up_to(&theirs, WindowEnd::Exhausted), theirs);
    }

    /// The same tie through a batch: a window truncated at an entry of one
    /// origin, with another origin's entry at exactly the same stamp behind
    /// it. That entry has to be re-served next round, which it is only if
    /// the position stays below it.
    #[test]
    fn an_entry_tied_at_a_truncated_windows_end_from_a_later_node_is_served_next_round() {
        let (b, _db) = engine();
        b.create_collection("db", "c").unwrap();
        let first = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([1; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let second = kimmy_core::Origin::new(
            kimmy_core::NodeId::from_bytes([2; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let at = Hlc::new(1_000, 0);
        let mut theirs = VersionVector::new();
        theirs.insert(first, at);
        theirs.insert(second, at);

        // The peer's window of one: `(at, first)` delivered, `(at, second)`
        // behind it, unexamined.
        let outcome = b.apply_peer_batch(&theirs, &[entry_from(first, at)], at, false).unwrap();
        assert_eq!(outcome.applied, 1);
        let mine = b.witnessed_vector().unwrap();
        assert_eq!(mine.get(first), at);
        assert!(mine.get(second) < at, "the tied entry was never served: {mine:?}");
        assert_eq!(mine.behind(&theirs), Some(at.predecessor()), "and is asked for next round");
    }

    /// A document for a collection this node does not hold stops the batch
    /// (ADR-148): nothing past it is witnessed, the same window comes round
    /// again and stops at the same entry, and once the collection is here
    /// everything behind it lands. The old rule counted the entry and
    /// witnessed it away, and the document was gone for good.
    #[test]
    fn a_document_for_a_collection_this_node_lacks_stops_the_batch_until_the_collection_arrives() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let docs = a.create_collection("app", "docs").unwrap();
        for i in 0..3 {
            a.insert(&docs, doc! { "_id": i }).unwrap();
        }
        let later = a.create_collection("app", "later").unwrap();
        for i in 0..2 {
            a.insert(&later, doc! { "_id": i }).unwrap();
        }
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let first_doc = history.iter().find(|e| e.kind == OpKind::Insert).unwrap().stamp;
        let later_create = history
            .iter()
            .find(|e| e.kind == OpKind::CreateCollection && e.collection == later.id)
            .unwrap()
            .stamp;

        // A hole, as an upgrade finds one: B's position on A already sits
        // above the creation of `docs` without B having applied it.
        let mut hole = VersionVector::new();
        hole.insert(a.origin(), first_doc.hlc);
        b.absorb_witnessed(&hole).unwrap();

        for round_no in 0..3 {
            let outcome = round(&b, &a, BATCH);
            assert_eq!(outcome.unknown_collection, 1, "round {round_no}: {outcome:?}");
            let unknown = outcome.unknown.as_ref().expect("names the collection");
            assert_eq!(unknown.id, docs.id);
            assert_eq!(unknown.name, None, "a document names only the id");
            assert_eq!(unknown.stamp, first_doc);
            assert_eq!(outcome.applied + outcome.ddl, 0, "nothing past the stop was taken");
            assert!(
                b.get_collection("app", "later").is_err(),
                "the later creation was not reached"
            );
            let position = b.witnessed_vector().unwrap().get(a.origin());
            assert!(position < later_create.hlc, "and not witnessed either: {position:?}");
        }

        // The collection arrives — here by the operator recreating it, in
        // the loop by a snapshot the stop asks the peer for.
        b.create_collection("app", "docs").unwrap();
        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        assert_eq!(outcome.applied, 5, "every document behind the stop: {outcome:?}");
        assert!(b.get_collection("app", "later").is_ok());
        assert_eq!(ids_on(&b, "app", "docs"), ids_on(&a, "app", "docs"));
        assert_eq!(ids_on(&b, "app", "later"), ids_on(&a, "app", "later"));
        assert!(b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    /// The same stop for a schema change, which carries the collection's
    /// name, and the case that is *not* a stop: a change for a collection
    /// this node dropped, which is history and witnessed as such.
    #[test]
    fn a_schema_change_for_a_collection_this_node_lacks_stops_the_batch_unless_it_is_dropped_here()
    {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        a.create_index("shop", "orders", vec![field], false, None).unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap().entries;
        let index = history.iter().find(|e| e.kind == OpKind::CreateIndex).unwrap().clone();

        let outcome = b.apply_batch(std::slice::from_ref(&index)).unwrap();
        assert_eq!(outcome.unknown_collection, 1, "{outcome:?}");
        let unknown = outcome.unknown.expect("names the collection");
        assert_eq!(unknown.id, orders.id);
        assert_eq!(unknown.name.as_deref(), Some("shop.orders"));
        assert_eq!(b.witnessed_vector().unwrap().get(a.origin()), Hlc::ZERO, "not witnessed");

        // Dropped here, newer than the change: history.
        b.create_collection("shop", "orders").unwrap();
        b.drop_collection("shop", "orders").unwrap();
        let outcome = b.apply_batch(&[index]).unwrap();
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        assert_eq!(outcome.superseded, 1, "{outcome:?}");
        assert!(b.witnessed_vector().unwrap().get(a.origin()) > Hlc::ZERO, "and witnessed");
    }

    /// A small deterministic pseudo-random source, so the load below is the
    /// same on every run and a failure names a seed.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            self.0 >> 33
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Every stamp `engine` holds in its oplog.
    fn stamps_held(engine: &Engine) -> std::collections::BTreeSet<Stamp> {
        engine
            .read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .map(|e| e.stamp)
            .collect()
    }

    /// ADR-148's invariant, checked against the members' actual state: for
    /// every member and every origin, no stamp of that origin at or below
    /// the member's *witnessed* position is missing from the member's
    /// oplog, and none at or below its *servable* position is either. Under
    /// this load nothing is ever deliberately superseded — inserts of
    /// distinct ids, creations, index creations — so "missing" is a hole.
    fn assert_no_holes(members: &[&Engine]) {
        for member in members {
            let held = stamps_held(member);
            let witnessed = member.witnessed_vector().unwrap();
            let servable = member.version_vector().unwrap();
            for origin in members {
                let own: Vec<Stamp> = stamps_held(origin)
                    .into_iter()
                    .filter(|s| s.node == origin.node_id())
                    .collect();
                for stamp in own {
                    if stamp.hlc <= servable.get(origin.origin()) {
                        assert!(
                            held.contains(&stamp),
                            "member {} advertises origin {} up to {:?} but lacks {:?}",
                            member.node_id(),
                            origin.node_id(),
                            servable.get(origin.origin()),
                            stamp
                        );
                    }
                    if stamp.hlc <= witnessed.get(origin.origin()) {
                        assert!(
                            held.contains(&stamp),
                            "member {} has witnessed origin {} up to {:?} but never applied {:?}",
                            member.node_id(),
                            origin.node_id(),
                            witnessed.get(origin.origin()),
                            stamp
                        );
                    }
                }
            }
        }
    }

    /// The bulk load that lost three runs of documents on one member, as
    /// three engines in one process: one member originates a fast stream so
    /// its peers' windows from it are always truncated at the cap, the
    /// other two originate slower ones, schema changes land in between,
    /// every member contacts its peers in an order that rotates each tick
    /// (as `PeerHealth::select` rotates it), writes keep landing on every
    /// member between one contact and the next, and on every contact the
    /// peer may replicate from the third member between advertising its
    /// vector and serving the window. The real threshold derivation, the
    /// real coverage rule. After the load, ADR-148's invariant must hold on
    /// every member — no position above a stamp the member does not hold —
    /// and after rounds with nothing in the way every member must hold
    /// every document.
    ///
    /// Each step sleeps a millisecond so stamps sort the way events
    /// happened: three engines in one process would otherwise mint in the
    /// same millisecond and the tie-break by counter would hide the very
    /// ordering the hole depends on.
    #[test]
    fn a_bulk_load_with_rotating_contacts_and_relays_leaves_no_member_a_hole() {
        const LIMIT: usize = 24;
        const TICKS: usize = 24;
        let mut rng = Lcg(0x5eed_c0ff_ee00_1234);

        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let members = [&a, &b, &c];
        let mut names = vec!["c0".to_string()];
        a.create_collection("app", "c0").unwrap();
        for m in &members[1..] {
            round(m, &a, BATCH);
        }
        let mut next_id = 0u64;

        // Every member writes a little; C writes about three times as much,
        // so every window from C overflows the cap while windows from A and
        // B are exhausted, the shape of the field cluster.
        let mut write_burst = |rng: &mut Lcg, names: &mut Vec<String>| {
            for (i, m) in members.iter().enumerate() {
                let burst = if i == 2 { 4 + rng.below(4) } else { 1 + rng.below(2) };
                for _ in 0..burst {
                    let name = &names[rng.below(names.len() as u64) as usize];
                    if let Ok(coll) = m.get_collection("app", name) {
                        m.insert(&coll, doc! { "_id": next_id as i64 }).unwrap();
                        next_id += 1;
                    }
                }
                if rng.below(12) == 0 {
                    let name = format!("c{}", names.len());
                    m.create_collection("app", &name).unwrap();
                    names.push(name);
                }
                if rng.below(15) == 0 {
                    let name = &names[rng.below(names.len() as u64) as usize];
                    if m.get_collection("app", name).is_ok() {
                        let field = format!("f{}", rng.below(3));
                        let fields =
                            vec![crate::meta::IndexField { path: field, descending: false }];
                        let _ = m.create_index("app", name, fields, false, None);
                    }
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        };

        for tick in 0..TICKS {
            // Contacts, one member after another, its two peers in an order
            // that rotates with the tick; writes land on every member before
            // each contact. On each contact, with some probability, the peer
            // pulls from the third member in the gap.
            for (i, m) in members.iter().enumerate() {
                let others = [(i + 1) % 3, (i + 2) % 3];
                let order = if tick % 2 == 0 { others } else { [others[1], others[0]] };
                for j in order {
                    write_burst(&mut rng, &mut names);
                    let peer = members[j];
                    let third = members[3 - i - j];
                    let relay = rng.below(2) == 0;
                    round_with_gap(m, peer, LIMIT, || {
                        if relay {
                            std::thread::sleep(std::time::Duration::from_millis(1));
                            round(peer, third, LIMIT);
                        }
                    });
                }
            }
        }

        assert_no_holes(&members);

        // Nothing in the way any more: rounds until every member covers
        // every other, bounded so a wedge fails rather than hangs.
        for _ in 0..200 {
            let mut moved = false;
            for m in &members {
                for peer in &members {
                    if m.node_id() != peer.node_id() {
                        let outcome = round(m, peer, BATCH);
                        moved |= outcome.applied + outcome.ddl + outcome.unknown_collection > 0;
                    }
                }
            }
            if !moved {
                break;
            }
        }
        for name in &names {
            let ids: Vec<_> = members.iter().map(|m| ids_on(m, "app", name)).collect();
            assert_eq!(ids[0], ids[1], "collection {name}: a and b disagree");
            assert_eq!(ids[0], ids[2], "collection {name}: a and c disagree");
        }
        assert_no_holes(&members);
        for m in &members {
            for peer in &members {
                assert!(m.witnessed_vector().unwrap().covers(&peer.version_vector().unwrap()));
            }
        }
    }
    /// The ordinary concurrent drop-and-write, which must **not** stop a
    /// batch (ADR-148). B drops a collection; A, which has not heard the
    /// drop yet, writes into it, so the write is stamped *after* the drop.
    /// Since 0.62.0 the write is a fact above the collection's floor, so it
    /// makes the collection again from the row B kept (the write-after-a-drop
    /// ruling): the write lands, nothing is stranded, and everything behind it
    /// in the window lands too. (Before, a tombstone at all made the write
    /// history here, and it was lost on B while A kept it.)
    ///
    /// Stopping instead is ADR-123's wedge wearing this ADR's clothes: the
    /// entry can never succeed, the window is re-served for ever, and the
    /// only way past it is a full-database snapshot whose completion
    /// witnesses the entry anyway.
    #[test]
    fn a_write_stamped_after_the_drop_makes_the_dropped_collection_again_and_does_not_stop_the_batch()
     {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let doomed = a.create_collection("app", "doomed").unwrap();
        let other = a.create_collection("app", "other").unwrap();
        round(&b, &a, BATCH);
        b.drop_collection("app", "doomed").unwrap();

        // A writes into the collection after B dropped it, and into another
        // collection after that: the second write is what a stop would
        // strand.
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.insert(&doomed, doc! { "_id": "written-after-the-drop" }).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "a drop is not a stop: {outcome:?}");
        assert_eq!(
            outcome.applied, 2,
            "the write above the drop and the entry behind it: {outcome:?}"
        );
        let other_on_b = b.get_collection("app", "other").unwrap();
        assert_eq!(
            ids_on(&b, "app", "other"),
            ids_on(&a, "app", "other"),
            "nothing behind the dropped collection's write was stranded"
        );
        assert_eq!(b.count(&other_on_b, crate::WalkScope::Request).unwrap(), 1);
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "and the round converged rather than re-serving the same window for ever"
        );
        assert_eq!(
            ids_on(&b, "app", "doomed"),
            ids_on(&a, "app", "doomed"),
            "the write above the drop made the collection again, and B holds what A holds"
        );

        // And it stays converged: a further round moves nothing.
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default());
    }
    /// The DDL twin of
    /// `a_write_into_a_collection_dropped_here_is_history_however_the_stamps_fall`,
    /// and where the two part (ADR-236): a schema change stamped **after** a local
    /// drop. A creates an index on a collection B has just dropped, so the
    /// `CreateIndex` is newer than B's tombstone. A document in that position is
    /// history here, and the count half's replay brings it back where it belongs;
    /// nothing replays a definition, so a definition stamped after the drop stops
    /// the batch, as a collection B has no record of does, until the life it
    /// belongs to arrives. Since 0.62.0 a member that holds the row of the name does
    /// not stop: the definition is a fact above the collection's floor, so it makes
    /// the collection again from the row, dated just above the drop and re-dated (the
    /// remains of the life the drop ended, which A keeps in the same shape once it
    /// hears the drop, ADR-231 extended), with the index, and what followed the
    /// definition in the window lands in the same round. (A member with no row of the
    /// name still stops and fetches: `pg1` in the page-and-order file.)
    ///
    /// Taken as history, as it was before that, the definition was witnessed and never
    /// served again: A held the index and B the same collection without it, for good.
    #[test]
    fn a_schema_change_stamped_after_a_local_drop_makes_the_collection_again_and_does_not_stop_the_batch()
     {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        round(&b, &a, BATCH);
        b.drop_collection("shop", "orders").unwrap();

        // A has not heard the drop, so its index creation is stamped after
        // B's tombstone; the write behind it is what the stop holds back.
        std::thread::sleep(std::time::Duration::from_millis(2));
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        a.create_index("shop", "orders", vec![field], false, None).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(
            outcome.unknown_collection, 0,
            "a definition above the drop is no stop: {outcome:?}"
        );
        assert_eq!(outcome.applied, 1, "and what is behind it lands: {outcome:?}");
        let on_b = b.get_collection("shop", "orders").expect("the definition made the collection");
        assert!(on_b.is_redated(), "the remains of the life the drop ended: {on_b:?}");
        assert_eq!(on_b.indexes.len(), 1, "with the index");
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "and the round claims all of A"
        );

        // A hears the drop and keeps its life, with the index stamped after it: the same life.
        round(&a, &b, BATCH);
        let kept = a.get_collection("shop", "orders").expect("the life keeps its later index");
        assert!(kept.is_redated(), "re-dated above the drop: {kept:?}");
        assert_eq!(kept.indexes.len(), 1, "with the index");
        assert_eq!(kept.created, on_b.created, "A and B hold the one life");
        assert_eq!(
            on_b.indexes.iter().map(|i| &i.name).collect::<Vec<_>>(),
            kept.indexes.iter().map(|i| &i.name).collect::<Vec<_>>(),
            "with its index"
        );
        assert_eq!(ids_on(&b, "shop", "other"), ids_on(&a, "shop", "other"), "nothing stranded");
        assert!(
            b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()),
            "and the round converged rather than re-serving the same window for ever"
        );
        assert_eq!(round(&b, &a, BATCH), SyncOutcome::default(), "and stays converged");
    }

    /// A page that carries a life this member refuses brings nothing of it back over the collection a
    /// definition above the drop made (this was the bound on the later-life stop, ADR-236 item
    /// 4, which a member that holds the row no longer meets): B dropped and purged `orders`, and A, which
    /// has not heard the drop, made an index above it, so B made the collection again from the row,
    /// re-dated, with the index and none of the rows the drop removed. A's scoped page carries A's life
    /// (created below the drop) and its rows below the drop: history here, so they do not come back. A
    /// then hears the drop and keeps its life, re-dated with the index, and the two hold one life.
    #[test]
    fn a_page_carrying_a_life_this_member_refuses_does_not_bring_it_back_over_the_remade_life() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        // Enough for a second page, which carries no definition.
        let docs = (0..crate::SNAPSHOT_PAGE as i64 + 8).map(|i| doc! { "_id": i }).collect();
        a.insert_many(&orders, docs).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        round(&b, &a, 4 * BATCH);
        b.drop_collection("shop", "orders").unwrap();
        b.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        a.create_index("shop", "orders", vec![field], false, None).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();
        let scoped = |b: &Engine, a: &Engine, id| {
            let mut progress = crate::SnapshotProgress::of_collection(id);
            let mut pages_applied = 0;
            while !progress.is_complete() {
                let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
                crate::test_pull::counted(
                    &mut pages_applied,
                    8,
                    b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
                );
            }
        };

        // The definition above the drop makes the collection again: no stop.
        let outcome = round(&b, &a, BATCH);
        assert_eq!(
            outcome.unknown_collection, 0,
            "no stop for a member that holds the row: {outcome:?}"
        );
        let made = b.get_collection("shop", "orders").expect("the definition made the collection");
        assert_eq!(made.indexes.len(), 1, "with the index");
        assert_eq!(
            b.count(&made, crate::WalkScope::Request).unwrap(),
            0,
            "and none of the old rows"
        );
        // A's page carries A's life and its rows, which are history here.
        scoped(&b, &a, orders.id);
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, made.created, "the life B made stands");
        assert_eq!(b.count(&held, crate::WalkScope::Request).unwrap(), 0, "no row came back");

        // A hears the drop and keeps the life; the two hold one life.
        round(&a, &b, BATCH);
        let kept = a.get_collection("shop", "orders").unwrap();
        assert!(kept.is_redated(), "premise: kept");
        scoped(&b, &a, orders.id);
        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        let on_b = b.get_collection("shop", "orders").unwrap();
        assert_eq!(on_b.indexes.len(), 1, "with its index");
        assert_eq!(on_b.created, kept.created, "A and B hold the one life");
        assert_eq!(ids_on(&b, "shop", "other"), ids_on(&a, "shop", "other"), "nothing stranded");
        assert!(b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    /// a definition made above a drop never stops a member that holds the row of the name, and an index
    /// created and dropped again above the drop leaves a tombstone that is itself a fact above it, so the life that made it is KEPT, re-dated
    /// and empty, and not buried. C made and dropped an index before it heard B's drop: it keeps its life; B makes the collection again from its
    /// row at C's `CreateIndex`; A, which has not heard the drop either, makes an index and then keeps its life; and every member ends holding
    /// the one life with A's index. (This was "the answer a page holding no life gives is bounded by its sender's coverage": C buried its life,
    /// B stopped at C's index and a page answered the stop. The stop and the answer no longer arise for a member that holds the row.)
    #[test]
    fn an_index_created_and_dropped_above_a_drop_keeps_the_life_and_stops_no_member() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        a.create_collection("shop", "orders").unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        round(&b, &a, BATCH);
        round(&c, &a, BATCH);
        b.drop_collection("shop", "orders").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let field = |p: &str| crate::meta::IndexField { path: p.into(), descending: false };

        // C makes an index and drops it before it hears the drop; the tombstone of that index is above the drop, so its life is kept.
        let index = c.create_index("shop", "orders", vec![field("n")], false, None).unwrap();
        c.drop_index("shop", "orders", &index.name).unwrap();
        round(&c, &b, BATCH);
        let kept_on_c = c.get_collection("shop", "orders").expect("C keeps its life");
        assert!(kept_on_c.is_redated(), "re-dated above the drop: {kept_on_c:?}");
        // B takes C's index and its drop: no stop, the collection is made again from the row.
        let outcome = round(&b, &c, BATCH);
        assert_eq!(
            outcome.unknown_collection, 0,
            "no stop for a member that holds the row: {outcome:?}"
        );
        let on_b = b.get_collection("shop", "orders").expect("B holds the life again");
        assert_eq!(on_b.indexes.len(), 0, "the index was dropped");

        // A, which has not heard the drop either, makes an index and then keeps its life.
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.create_index("shop", "orders", vec![field("m")], false, None).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();
        round(&a, &b, BATCH);
        assert!(a.get_collection("shop", "orders").unwrap().is_redated(), "premise: kept");
        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "no stop: {outcome:?}");
        round(&c, &a, BATCH);
        for (member, e) in [("A", &a), ("B", &b), ("C", &c)] {
            let held = e.get_collection("shop", "orders").expect("every member holds the life");
            assert_eq!(held.indexes.len(), 1, "{member} holds A's index");
            assert_eq!(held.created, on_b.created, "{member} holds the one life");
        }
        assert_eq!(ids_on(&b, "shop", "other"), ids_on(&a, "shop", "other"), "nothing stranded");
    }

    /// the resumed-page shape. A made an index on its life and dropped it again after B's drop; B takes the index and its drop
    /// by entries without a stop (it makes the collection again from its row, empty), and A, which then hears the drop, KEEPS its life:
    /// the index's tombstone is above the drop, so the keep test spares it, and the sweep removes the rows the drop ended. Both hold one empty,
    /// re-dated life. (This was "the answer is read from a resumed page too": B stopped at A's index, a pull cut short and resumed was
    /// answered by pages whose sender had buried the life, and no member held the collection at the end.)
    #[test]
    fn a_definition_made_and_dropped_above_a_drop_does_not_stop_and_both_sides_keep_the_life() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        // Enough for a second page.
        let docs = (0..crate::SNAPSHOT_PAGE as i64 + 8).map(|i| doc! { "_id": i }).collect();
        a.insert_many(&orders, docs).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        round(&b, &a, 4 * BATCH);
        b.drop_collection("shop", "orders").unwrap();
        b.finish_purges_now().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        let index = a.create_index("shop", "orders", vec![field], false, None).unwrap();
        a.drop_index("shop", "orders", &index.name).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(
            outcome.unknown_collection, 0,
            "no stop for a member that holds the row: {outcome:?}"
        );
        let on_b = b.get_collection("shop", "orders").expect("B makes the collection again");
        assert!(on_b.is_redated(), "the remains of the life the drop ended: {on_b:?}");
        assert_eq!(
            b.count(&on_b, crate::WalkScope::Request).unwrap(),
            0,
            "and none of the old rows"
        );
        // A hears the drop and keeps its life: the index's tombstone is above it.
        round(&a, &b, BATCH);
        let kept = a.get_collection("shop", "orders").expect("the keep test spares the life");
        assert!(kept.is_redated(), "re-dated: {kept:?}");
        assert_eq!(
            a.count(&kept, crate::WalkScope::Request).unwrap(),
            0,
            "the rows the drop ended are swept"
        );
        assert_eq!(kept.created, on_b.created, "A and B hold the one life");
        assert_eq!(ids_on(&b, "shop", "other"), ids_on(&a, "shop", "other"), "nothing stranded");
        assert!(b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    /// A drop of an index on a collection this node dropped, stamped after the drop,
    /// does not stop the batch (ADR-236): the index's tombstone is recorded, which is
    /// all of it a later life needs, and a sender holding the drop and no collection
    /// would answer a scoped page with the same tombstone for ever.
    #[test]
    fn an_index_drop_stamped_after_a_local_drop_is_history_and_records_its_tombstone() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        let index = a.create_index("shop", "orders", vec![field], false, None).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        round(&b, &a, BATCH);
        b.drop_collection("shop", "orders").unwrap();

        std::thread::sleep(std::time::Duration::from_millis(2));
        a.drop_index("shop", "orders", &index.name).unwrap();
        a.insert(&other, doc! { "_id": "behind-it" }).unwrap();

        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "the entry behind it landed: {outcome:?}");
        let orders = CollectionId::derive("shop", "orders");
        let index_id = kimmy_core::IndexMeta::derive_id(&index.name);
        assert!(b.index_dropped_at(orders, index_id).unwrap().is_some(), "its tombstone is held");
        assert!(b.witnessed_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    /// The tie is the drop's under the writer too (ADR-236): a drop in the creation's own
    /// `Hlc`, from a node below the creator's, that lands between the creation's check and
    /// its writer makes the creation history.
    #[test]
    fn a_drop_in_the_creations_own_hlc_that_lands_while_it_applies_makes_it_history() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        let (_, window) = window_for(&b, &a);
        let create = window
            .entries
            .iter()
            .find(|e| e.kind == OpKind::CreateCollection)
            .cloned()
            .expect("the creation's entry");
        let below =
            Stamp::new(create.stamp.hlc, kimmy_core::NodeId::from_bytes([0; 16]), Epoch::ZERO);
        assert!(below < create.stamp, "premise: the drop sorts below the creation");
        let landing = Arc::clone(&b);
        let id = create.collection;
        let (applied, ()) = race_hooks::race(
            race_hooks::Race::ReplicatedCreate,
            move || landing.record_collection_drop(id, below).unwrap(),
            || b.apply_batch(std::slice::from_ref(&create)),
        );
        applied.unwrap();
        assert!(b.get_collection("shop", "orders").is_err(), "a creation in the drop's Hlc stood");
        race_hooks::assert_absorbed(race_hooks::Race::ReplicatedCreate);
    }

    /// A creation in a held drop's own `Hlc` is refused before the writer, as one older
    /// than the drop is (ADR-236): no collection is made, and the apply never reaches the
    /// point from which it would take the writer to make one. The entry is held and served
    /// onward all the same, as every replicated creation is. A member without the drop does
    /// reach that point, so the hook this is read by still stands on the path.
    #[test]
    fn a_creation_in_a_held_drops_own_hlc_is_refused_before_the_writer() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        a.create_collection("shop", "orders").unwrap();
        let (_, window) = window_for(&b, &a);
        let create = window
            .entries
            .iter()
            .find(|e| e.kind == OpKind::CreateCollection)
            .cloned()
            .expect("the creation's entry");
        let below =
            Stamp::new(create.stamp.hlc, kimmy_core::NodeId::from_bytes([0; 16]), Epoch::ZERO);
        let (made, ()) = race_hooks::race(
            race_hooks::Race::ReplicatedCreate,
            || (),
            || c.apply_batch(std::slice::from_ref(&create)),
        );
        made.unwrap();
        assert!(c.get_collection("shop", "orders").is_ok(), "premise: with no drop it is made");
        b.record_collection_drop(create.collection, below).unwrap();
        let reached = std::rc::Rc::new(std::cell::Cell::new(false));
        let at_the_hook = std::rc::Rc::clone(&reached);
        race_hooks::at(race_hooks::Race::ReplicatedCreate, move || at_the_hook.set(true));
        b.apply_batch(std::slice::from_ref(&create)).unwrap();
        let judged_under_the_writer = reached.get();
        // disarm it: a hook left armed would run for whatever reached it next on this thread
        race_hooks::reach(race_hooks::Race::ReplicatedCreate);
        assert!(b.get_collection("shop", "orders").is_err(), "a creation in the drop's Hlc stood");
        assert!(!judged_under_the_writer, "judged under the writer");
        assert!(b.oplog_entry(&create.stamp).unwrap().is_some(), "held, to be served onward");
    }

    /// A vector shadow is a collection: a peer's configuration in the shadow's drop's own
    /// `Hlc`, from a node above the dropper's, makes no shadow (ADR-236), as a creation in
    /// a drop's `Hlc` is history everywhere; the configuration itself still applies.
    #[test]
    fn a_configuration_in_its_shadows_drop_hlc_makes_no_shadow() {
        let (b, _db) = engine();
        let orders = b.create_collection("shop", "orders").unwrap();
        b.configure_vectors("shop", "orders", vector_config()).unwrap();
        b.disable_vectors("shop", "orders", true).unwrap();
        b.finish_purges_now().unwrap();
        let shadow = kimmy_core::vector_meta::shadow_name("orders");
        let dropped = b
            .collection_dropped_at(CollectionId::derive("shop", &shadow))
            .unwrap()
            .expect("the shadow's drop");
        let tied = Stamp::new(dropped.hlc, kimmy_core::NodeId::from_bytes([0xff; 16]), Epoch::ZERO);
        let entry = crate::engine::ddl_entry(
            tied,
            OpKind::ConfigureVectors,
            orders.id,
            &kimmy_core::VectorSet {
                db: "shop".into(),
                collection: "orders".into(),
                config: Some(vector_config()),
            },
        )
        .unwrap();
        b.apply_batch(std::slice::from_ref(&entry)).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some(), "premise: applied");
        assert!(b.get_collection("shop", &shadow).is_err(), "a shadow made in its drop's Hlc");
    }

    /// The definition rule is judged again under the writer (ADR-236): a database's drop
    /// recorded between the early check and the writer makes an index of a life it covers
    /// history, before its sweep reaches the collection.
    #[test]
    fn a_database_drop_recorded_while_an_index_creation_applies_makes_it_history() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        round(&b, &a, BATCH);
        a.create_index("shop", "orders", vec![field("n")], false, Some("by_n".into())).unwrap();
        let (_, window) = window_for(&b, &a);
        let index = window
            .entries
            .iter()
            .find(|e| e.kind == OpKind::CreateIndex)
            .cloned()
            .expect("the index's entry");
        let covering = Stamp::new(
            Hlc::new(index.stamp.hlc.wall_ms + 1, 0),
            kimmy_core::NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        let landing = Arc::clone(&b);
        let (applied, ()) = race_hooks::race(
            race_hooks::Race::ReplicatedIndexCreate,
            move || {
                landing
                    .record_database_tombstone_for_test(
                        kimmy_core::database_drop_id("shop"),
                        covering,
                    )
                    .unwrap()
            },
            || b.apply_batch(std::slice::from_ref(&index)),
        );
        applied.unwrap();
        let orders = b.get_collection("shop", "orders").unwrap();
        assert!(orders.index("by_n").is_none(), "an index the database's drop covers was built");
        race_hooks::assert_absorbed(race_hooks::Race::IndexHistory);
    }

    /// And decided before the writer where it can be (ADR-236): a definition at or before
    /// a tombstone this node holds, in the window before the drop's sweep takes the floor,
    /// takes no writer.
    #[test]
    fn a_definition_at_or_before_a_held_tombstone_is_decided_before_the_writer() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        round(&b, &a, BATCH);
        a.create_index("shop", "orders", vec![field("n")], false, Some("by_n".into())).unwrap();
        let (_, window) = window_for(&b, &a);
        let index = window
            .entries
            .iter()
            .find(|e| e.kind == OpKind::CreateIndex)
            .cloned()
            .expect("the index's entry");
        // The state a drop's sweep leaves between its tombstone and its floor.
        let at = Stamp::new(
            Hlc::new(index.stamp.hlc.wall_ms + 1, 0),
            kimmy_core::NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        b.record_collection_drop(index.collection, at).unwrap();
        let holds = |e: &Engine| {
            let count = e.writer_hold().count;
            [crate::engine::WriterHolder::Ddl, crate::engine::WriterHolder::IndexBuild]
                .map(|holder| count[holder.slot()])
        };
        let before = holds(&b);
        b.apply_batch(std::slice::from_ref(&index)).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().index("by_n").is_none());
        assert_eq!(holds(&b), before, "a definition of an ended life took the writer");
    }

    /// A definition in the drop's own `Hlc`, from a node above the dropper's, is of the
    /// life the drop ended (ADR-236: a tie is the drop's), so it is history for a
    /// collection this node dropped and does not stop the batch: no later life can carry
    /// it, and stopped at it the batch would wait for one for ever.
    #[test]
    fn a_definition_in_the_drops_own_hlc_is_history_and_does_not_stop_the_batch() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        round(&b, &a, BATCH);
        b.drop_collection("shop", "orders").unwrap();
        let orders = CollectionId::derive("shop", "orders");
        let dropped = b.collection_dropped_at(orders).unwrap().expect("the drop's tombstone");
        let field = crate::meta::IndexField { path: "n".into(), descending: false };
        a.create_index("shop", "orders", vec![field], false, None).unwrap();
        let (_, window) = window_for(&b, &a);
        let mut index = window
            .entries
            .iter()
            .find(|e| e.kind == OpKind::CreateIndex)
            .cloned()
            .expect("the index's entry");
        index.stamp =
            Stamp::new(dropped.hlc, kimmy_core::NodeId::from_bytes([0xff; 16]), Epoch::ZERO);
        assert!(index.stamp > dropped, "premise: the tie sorts above the drop");
        let outcome = b.apply_batch(std::slice::from_ref(&index)).unwrap();
        assert_eq!(outcome.unknown_collection, 0, "a tie stopped the batch: {outcome:?}");
        assert_eq!(outcome.superseded, 1, "{outcome:?}");
    }

    /// A vector configuration stamped after a local drop is a definition above the collection's
    /// floor too, and makes it again from the row as an index creation does: no stop.
    #[test]
    fn a_vector_configuration_stamped_after_a_local_drop_makes_the_collection_again() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        round(&b, &a, BATCH);
        b.drop_collection("shop", "orders").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(2));
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let outcome = round(&b, &a, BATCH);
        assert_eq!(outcome.unknown_collection, 0, "{outcome:?}");
        let on_b = b.get_collection("shop", "orders").expect("the configuration made it again");
        assert!(on_b.vector.is_some(), "with the vector configuration");
        assert!(on_b.is_redated(), "the remains of the life the drop ended");
    }

    /// What a peer serves `into`'s position from `from`: the window, and the
    /// vector it was served under, as a push or a pull would carry them.
    fn window_for(into: &Engine, from: &Engine) -> (VersionVector, OplogWindow) {
        let theirs = from.version_vector().unwrap();
        let start = into.witnessed_vector().unwrap().behind(&theirs).expect("behind the peer");
        (theirs, from.entries_for_peer(start, BATCH, crate::WalkScope::Background).unwrap())
    }

    /// Apply `window` into `engine` twice, the second apply running inside
    /// the first at `race`: the interleaving of two applies of one entry that
    /// both passed a check made outside the writer.
    fn apply_racing(
        engine: &Arc<Engine>,
        theirs: &VersionVector,
        window: &OplogWindow,
        race: race_hooks::Race,
    ) -> (Result<SyncOutcome>, Result<SyncOutcome>) {
        let apply = |engine: &Engine, theirs: &VersionVector, window: &OplogWindow| {
            engine.apply_peer_batch(theirs, &window.entries, window.scanned_to, window.exhausted)
        };
        let (competing, theirs_c, window_c) = (Arc::clone(engine), theirs.clone(), window.clone());
        race_hooks::race(
            race,
            move || apply(&competing, &theirs_c, &window_c),
            || apply(engine, theirs, window),
        )
    }

    #[test]
    fn a_race_counts_what_the_losing_side_absorbs_and_not_what_the_competitor_does() {
        // The competitor runs inside the loser, on this thread; a branch it
        // takes must not stand in for one the loser did not.
        let (outer, ()) = race_hooks::race(
            race_hooks::Race::Restore,
            || race_hooks::absorbed(race_hooks::Race::Restore),
            || {
                race_hooks::reach(race_hooks::Race::Restore);
                race_hooks::was_absorbed(race_hooks::Race::Restore)
            },
        );
        assert!(!outer, "an absorb inside the competitor records nothing");
        race_hooks::absorbed(race_hooks::Race::Restore);
        race_hooks::assert_absorbed(race_hooks::Race::Restore);
        // And `at` clears what an earlier race recorded, before the next
        // competitor can run.
        let ((), ()) = race_hooks::race(
            race_hooks::Race::Burial,
            || {},
            || {
                race_hooks::reach(race_hooks::Race::Burial);
            },
        );
        assert!(!race_hooks::was_absorbed(race_hooks::Race::Restore));
    }

    #[test]
    fn a_push_that_loses_its_collection_to_a_concurrent_pull_is_applied_not_refused() {
        // A collection and its index pushed together (ADR-143), while this
        // node's own sync round applies the same window: the round takes the
        // writer between the push's check that the collection is absent and
        // its create. The push used to fail its whole batch on
        // `CollectionExists`, and the pusher read a closed connection and
        // reported the member pending though it held both.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        let (theirs, window) = window_for(&b, &a);

        let (pushed, pulled) =
            apply_racing(&b, &theirs, &window, race_hooks::Race::ReplicatedCreate);
        let pulled = pulled.expect("the round that won applies the window");
        assert_eq!(pulled.ddl, 2, "{pulled:?}");
        let pushed = pushed.expect("the push that lost is answered, not refused");
        // The round that won appended both entries, so the push holds them:
        // each change is applied, and counted, once between the two.
        assert_eq!(
            (pushed.ddl, pushed.ddl_held),
            (0, 2),
            "the collection and the index count as held: {pushed:?}"
        );
        assert_eq!(pushed.ddl_refused, 0, "{pushed:?}");
        assert!(b.get_collection("shop", "orders").unwrap().index("by_email").is_some());
        assert_eq!(b.witnessed_vector().unwrap().behind(&theirs), None, "{pushed:?}");
        race_hooks::assert_absorbed(race_hooks::Race::ReplicatedCreate);
    }

    #[test]
    fn a_pull_that_loses_its_collection_to_a_concurrent_push_applies_the_rest_of_its_window() {
        // The other way round: a member's push takes the writer inside this
        // node's pull. The pull's window carries documents after the creation,
        // and they used to go down with it, the round backing off and serving
        // them again on the next.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        a.insert(&orders, doc! { "_id": 2 }).unwrap();
        let (theirs, window) = window_for(&b, &a);

        let (pulled, pushed) =
            apply_racing(&b, &theirs, &window, race_hooks::Race::ReplicatedCreate);
        pushed.expect("the push that won applies the window");
        let pulled = pulled.expect("the pull that lost applies its window, not fails it");
        // The push that won appended the creation, so the pull holds it.
        assert_eq!((pulled.ddl, pulled.ddl_held), (0, 1), "{pulled:?}");
        assert_eq!(pulled.applied + pulled.superseded, 2, "{pulled:?}");
        assert_eq!(
            b.count(&b.get_collection("shop", "orders").unwrap(), crate::WalkScope::Request)
                .unwrap(),
            2
        );
        assert_eq!(b.witnessed_vector().unwrap().behind(&theirs), None, "{pulled:?}");
        race_hooks::assert_absorbed(race_hooks::Race::ReplicatedCreate);
    }

    #[test]
    fn two_applies_of_one_drop_that_both_find_the_collection_both_succeed() {
        // The drop arm checks outside the writer too, and so does the burial
        // under it: two applies of one drop can both read the collection, and
        // the second then buries one that is already gone. Neither may fail,
        // and the tombstone must stand at the drop's stamp.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        let (theirs, window) = window_for(&b, &a);
        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted).unwrap();
        assert_eq!(
            b.count(&b.get_collection("shop", "orders").unwrap(), crate::WalkScope::Request)
                .unwrap(),
            1
        );

        a.drop_collection("shop", "orders").unwrap();
        let dropped_at = a.collection_dropped_at(orders.id).unwrap().expect("a tombstone");
        let (theirs, window) = window_for(&b, &a);

        let (second, first) = apply_racing(&b, &theirs, &window, race_hooks::Race::Burial);
        first.expect("the first drop applies");
        second.expect("the second drop, of a collection already buried, applies too");
        assert!(b.get_collection("shop", "orders").is_err(), "dropped");
        assert_eq!(b.collection_dropped_at(orders.id).unwrap(), Some(dropped_at));
        assert_eq!(b.witnessed_vector().unwrap().behind(&theirs), None);
        race_hooks::assert_absorbed(race_hooks::Race::Burial);
    }

    #[test]
    fn two_applies_of_one_vector_configuration_both_create_or_find_its_shadow() {
        // `ConfigureVectors` creates the shadow collection through
        // `create_system_collection` when the member does not hold it, which
        // checks outside the writer as the `CreateCollection` arm does: two
        // applies of one entry could both find the shadow absent, and the
        // second failed its batch on `CollectionExists` for the shadow. The
        // shadow's own creation entry is left out of the window, so the
        // configuration is what creates it here.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let (theirs, mut window) = window_for(&b, &a);
        let shadow = CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"));
        window.entries.retain(|e| !(e.kind == OpKind::CreateCollection && e.collection == shadow));
        assert!(window.entries.iter().any(|e| e.kind == OpKind::ConfigureVectors));

        let (second, first) = apply_racing(&b, &theirs, &window, race_hooks::Race::SystemCreate);
        first.expect("the first apply creates the shadow");
        second.expect("the second apply finds the shadow, not fails its batch");
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some());
        assert!(b.vector_collection("shop", "orders").unwrap().is_some(), "the shadow stands");
        assert_eq!(b.witnessed_vector().unwrap().behind(&theirs), None);
        race_hooks::assert_absorbed(race_hooks::Race::SystemCreate);
    }

    #[test]
    fn two_callers_setting_up_one_system_collection_both_get_it() {
        // The same check-then-create reached from a request path: two
        // requests setting up a system collection on first use.
        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let competing = Arc::clone(&engine);
        let (second, first) = race_hooks::race(
            race_hooks::Race::SystemCreate,
            move || competing.create_system_collection("__kimmy", "__nodes"),
            || engine.create_system_collection("__kimmy", "__nodes"),
        );
        let first = first.expect("the first caller creates it");
        let second = second.expect("the second caller gets it, not CollectionExists");
        assert_eq!(first.id, second.id);
        race_hooks::assert_absorbed(race_hooks::Race::SystemCreate);
    }

    /// A collection holding a few documents, for the definition races below.
    fn collection_with_documents() -> (Arc<Engine>, tempfile::TempDir) {
        let (engine, dir) = engine();
        let orders = engine.create_collection("shop", "orders").unwrap();
        for i in 0..5 {
            engine.insert(&orders, doc! { "_id": i, "a": i, "b": i, "text": "x" }).unwrap();
        }
        (Arc::new(engine), dir)
    }

    fn index_names(engine: &Engine) -> Vec<String> {
        let mut names: Vec<String> = engine
            .get_collection("shop", "orders")
            .unwrap()
            .indexes
            .into_iter()
            .map(|i| i.name)
            .collect();
        names.sort();
        names
    }

    #[test]
    fn two_index_creates_at_once_both_stand() {
        // Each read the definition before the writer and wrote its copy back
        // under it with its own index added: the second erased the first,
        // whose entries were left behind with no definition over them.
        let (engine, _dir) = collection_with_documents();
        let competing = Arc::clone(&engine);
        let (outer, first) = race_hooks::race(
            race_hooks::Race::IndexCreation,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    Some("by_a".into()),
                )
            },
            || engine.create_index("shop", "orders", vec![field("b")], false, Some("by_b".into())),
        );
        first.expect("the first create");
        outer.expect("the second create");
        assert_eq!(index_names(&engine), ["by_a", "by_b"], "both definitions stand");
        race_hooks::assert_absorbed(race_hooks::Race::IndexCreation);
    }

    #[test]
    fn settling_an_index_creation_stamp_does_not_erase_an_index_created_meanwhile() {
        // A replicated create of a definition already held here, under a
        // winning creation stamp, only moves the held definition's stamp; it
        // wrote the definition read before the writer back all the same.
        let (engine, _dir) = collection_with_documents();
        engine
            .create_index("shop", "orders", vec![field("a")], false, Some("by_a".into()))
            .unwrap();
        let later = Stamp::new(Hlc::new(u64::MAX / 2, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        let competing = Arc::clone(&engine);
        let (settled, created) = race_hooks::race(
            race_hooks::Race::IndexCreation,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("b")],
                    false,
                    Some("by_b".into()),
                )
            },
            || {
                engine.create_index_inner(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    crate::meta::Enforcement::Local,
                    Some("by_a".into()),
                    None,
                    None,
                    crate::index::CreateOrigin::Replicated { created: Some(later), logged: None },
                    &|_, _| Ok(false),
                )
            },
        );
        created.expect("the create");
        settled.expect("the settle");
        assert_eq!(index_names(&engine), ["by_a", "by_b"], "both definitions stand");
        let held = engine.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_a").unwrap().created, Some(later), "at the winning stamp");
        race_hooks::assert_absorbed(race_hooks::Race::IndexCreation);
    }

    #[test]
    fn a_creation_that_merges_its_stamp_forward_is_history_below_a_drop_recorded_meanwhile() {
        // The merge path's own history check, under the writer: a replicated
        // creation of an index already held, under a winning stamp, settles the
        // stamp only if no drop of the index is newer than the creation. The
        // drop lands after the outside checks and leaves the definition alone,
        // so the definition read is still current and only the tombstone says
        // the creation is history. The closure is the one the replicated route
        // passes, for a stamp below the drop.
        let (engine, _dir) = collection_with_documents();
        engine
            .create_index("shop", "orders", vec![field("a")], false, Some("by_a".into()))
            .unwrap();
        let coll = engine.get_collection("shop", "orders").unwrap();
        let held_at = coll.index("by_a").unwrap().created;
        let index_id = coll.index("by_a").unwrap().id;
        let arriving =
            Stamp::new(Hlc::new(u64::MAX / 4, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        let dropped_at =
            Stamp::new(Hlc::new(u64::MAX / 2, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        let competing = Arc::clone(&engine);
        let (outcome, ()) = race_hooks::race(
            race_hooks::Race::IndexCreation,
            move || competing.record_index_drop(coll.id, index_id, dropped_at).unwrap(),
            || {
                engine.create_index_inner(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    crate::meta::Enforcement::Local,
                    Some("by_a".into()),
                    None,
                    None,
                    crate::index::CreateOrigin::Replicated {
                        created: Some(arriving),
                        logged: None,
                    },
                    &|_, dropped| Ok(dropped.is_some_and(|dropped_at| arriving < dropped_at)),
                )
            },
        );
        let (created, _) = outcome.expect("the create");
        assert!(matches!(created, crate::index::IndexCreated::Older), "settled, not Older");
        let held = engine.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_a").unwrap().created, held_at, "the stamp was not settled");
    }

    #[test]
    fn an_index_create_does_not_bring_back_an_index_dropped_meanwhile() {
        let (engine, _dir) = collection_with_documents();
        engine
            .create_index("shop", "orders", vec![field("a")], false, Some("by_a".into()))
            .unwrap();
        let competing = Arc::clone(&engine);
        let (created, dropped) = race_hooks::race(
            race_hooks::Race::IndexCreation,
            move || competing.drop_index("shop", "orders", "by_a"),
            || engine.create_index("shop", "orders", vec![field("b")], false, Some("by_b".into())),
        );
        assert!(dropped.unwrap(), "the drop removed it");
        created.expect("the create");
        assert_eq!(index_names(&engine), ["by_b"], "the dropped index stays dropped");
        race_hooks::assert_absorbed(race_hooks::Race::IndexCreation);
    }

    #[test]
    fn an_index_drop_does_not_erase_an_index_created_meanwhile() {
        let (engine, _dir) = collection_with_documents();
        engine
            .create_index("shop", "orders", vec![field("a")], false, Some("by_a".into()))
            .unwrap();
        let competing = Arc::clone(&engine);
        let (dropped, created) = race_hooks::race(
            race_hooks::Race::IndexDrop,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("b")],
                    false,
                    Some("by_b".into()),
                )
            },
            || engine.drop_index("shop", "orders", "by_a"),
        );
        created.expect("the create");
        assert!(dropped.unwrap(), "the drop removed what it named");
        assert_eq!(index_names(&engine), ["by_b"], "and nothing else");
        race_hooks::assert_absorbed(race_hooks::Race::IndexDrop);
    }

    #[test]
    fn a_replicated_drop_of_an_index_not_held_removes_one_created_meanwhile() {
        // "Not held here" was read before the writer, and the drop recorded
        // only its tombstone. An index of that name created in between stood
        // under a tombstone newer than it, which the members that applied the
        // two the other way round do not hold.
        let (engine, _dir) = collection_with_documents();
        let later = Stamp::new(Hlc::new(u64::MAX / 2, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        let competing = Arc::clone(&engine);
        let (dropped, created) = race_hooks::race(
            race_hooks::Race::IndexDrop,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    Some("by_a".into()),
                )
            },
            || engine.drop_index_inner("shop", "orders", "by_a", Some(later)),
        );
        created.expect("the create");
        assert!(dropped.unwrap().removed, "the later drop removed the index created before it");
        assert!(index_names(&engine).is_empty());
        race_hooks::assert_absorbed(race_hooks::Race::IndexDrop);
    }

    #[test]
    fn a_vector_configuration_does_not_erase_an_index_created_meanwhile() {
        let (engine, _dir) = collection_with_documents();
        let competing = Arc::clone(&engine);
        let (configured, created) = race_hooks::race(
            race_hooks::Race::VectorConfiguration,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    Some("by_a".into()),
                )
            },
            || engine.configure_vectors("shop", "orders", vector_config()),
        );
        created.expect("the create");
        configured.expect("the configuration");
        assert_eq!(index_names(&engine), ["by_a"], "the index stands");
        assert!(engine.get_collection("shop", "orders").unwrap().vector.is_some());
        race_hooks::assert_absorbed(race_hooks::Race::VectorConfiguration);
    }

    #[test]
    fn turning_vectors_off_does_not_erase_an_index_created_meanwhile() {
        let (engine, _dir) = collection_with_documents();
        engine.configure_vectors("shop", "orders", vector_config()).unwrap();
        let competing = Arc::clone(&engine);
        let (disabled, created) = race_hooks::race(
            race_hooks::Race::VectorRemoval,
            move || {
                competing.create_index(
                    "shop",
                    "orders",
                    vec![field("a")],
                    false,
                    Some("by_a".into()),
                )
            },
            || engine.disable_vectors("shop", "orders", false),
        );
        created.expect("the create");
        assert!(disabled.unwrap());
        assert_eq!(index_names(&engine), ["by_a"], "the index stands");
        assert!(engine.get_collection("shop", "orders").unwrap().vector.is_none());
        race_hooks::assert_absorbed(race_hooks::Race::VectorRemoval);
    }

    /// `into`'s window from `from`, passed over what `into` holds.
    fn held_window(into: &Engine, from: &Engine) -> (VersionVector, OplogWindow) {
        let theirs = from.version_vector().unwrap();
        let held = into.witnessed_vector().unwrap();
        let start = held.behind(&theirs).expect("behind the peer");
        (
            theirs,
            from.entries_for_peer_holding(start, BATCH, Some(&held), crate::WalkScope::Background)
                .unwrap(),
        )
    }

    /// `window` cut after its first `n` entries, as a pull truncated there.
    fn first(window: &OplogWindow, n: usize) -> OplogWindow {
        OplogWindow {
            entries: window.entries[..n].to_vec(),
            scanned_to: window.entries[n - 1].stamp.hlc,
            exhausted: false,
            passed_through: None,
        }
    }

    #[test]
    fn a_replicated_index_create_does_not_build_under_a_drop_recorded_while_it_applied() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        let (theirs, window) = held_window(&b, &a);
        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted).unwrap();
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        a.drop_index("shop", "orders", "by_a").unwrap();
        let (theirs, whole) = held_window(&b, &a);
        let kinds: Vec<OpKind> = whole.entries.iter().map(|e| e.kind).collect();
        assert_eq!(kinds, [OpKind::CreateIndex, OpKind::DropIndex]);
        let create = first(&whole, 1);

        let competing = (Arc::clone(&b), theirs.clone(), whole.clone());
        let (created, both) = race_hooks::race(
            race_hooks::Race::ReplicatedIndexCreate,
            move || {
                let (b, theirs, whole) = competing;
                b.apply_peer_batch(&theirs, &whole.entries, whole.scanned_to, whole.exhausted)
            },
            || b.apply_peer_batch(&theirs, &create.entries, create.scanned_to, create.exhausted),
        );
        both.expect("the creation and the drop apply");
        created.expect("the creation applies, as history");
        assert!(index_names(&b).is_empty(), "the drop stands: {:?}", index_names(&b));
        race_hooks::assert_absorbed(race_hooks::Race::IndexHistory);
    }

    #[test]
    fn a_replicated_index_drop_does_not_remove_the_index_recreated_while_it_applied() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        let (theirs, window) = held_window(&b, &a);
        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted).unwrap();
        a.drop_index("shop", "orders", "by_a").unwrap();
        let recreated =
            a.create_index("shop", "orders", vec![field("b")], false, Some("by_a".into())).unwrap();
        let (theirs, whole) = held_window(&b, &a);
        let kinds: Vec<OpKind> = whole.entries.iter().map(|e| e.kind).collect();
        assert_eq!(kinds, [OpKind::DropIndex, OpKind::CreateIndex]);
        let drop = first(&whole, 1);

        let competing = (Arc::clone(&b), theirs.clone(), whole.clone());
        let (dropped, both) = race_hooks::race(
            race_hooks::Race::ReplicatedIndexDrop,
            move || {
                let (b, theirs, whole) = competing;
                b.apply_peer_batch(&theirs, &whole.entries, whole.scanned_to, whole.exhausted)
            },
            || b.apply_peer_batch(&theirs, &drop.entries, drop.scanned_to, drop.exhausted),
        );
        both.expect("the drop and the recreation apply");
        dropped.expect("the drop applies, declined");
        let held = b.get_collection("shop", "orders").unwrap();
        let index = held.index("by_a").expect("the recreation stands");
        assert_eq!(index.created, recreated.created, "and it is the recreation");
        race_hooks::assert_absorbed(race_hooks::Race::ReplicatedIndexDrop);
    }

    #[test]
    fn of_two_local_drops_of_one_collection_one_drops_it_and_one_answers_not_dropped() {
        // Two clients dropping one collection at once on one member. The one
        // that takes the writer second finds nothing standing: it answers
        // `dropped: false`, as a retried drop does, and logs no entry of its
        // own. It used to answer `true` and log a second drop, whose later
        // stamp moved the tombstone past the first.
        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let orders = engine.create_collection("shop", "orders").unwrap();
        let competing = Arc::clone(&engine);
        let (second, first) = race_hooks::race(
            race_hooks::Race::Burial,
            move || competing.drop_collection("shop", "orders"),
            || engine.drop_collection("shop", "orders"),
        );
        assert!(first.unwrap(), "the first drop drops it");
        assert!(!second.unwrap(), "the second answers that it dropped nothing");
        let drops: Vec<Stamp> = engine
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .iter()
            .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders.id)
            .map(|e| e.stamp)
            .collect();
        assert_eq!(drops.len(), 1, "one drop replicates: {drops:?}");
        assert_eq!(engine.collection_dropped_at(orders.id).unwrap(), Some(drops[0]));
        race_hooks::assert_absorbed(race_hooks::Race::Burial);
    }

    #[test]
    fn a_replicated_create_does_not_resurrect_a_collection_dropped_while_it_applied() {
        // The creation's tombstone check is made before the writer. A
        // concurrent apply of the creation and the drop after it can land in
        // between; the creation then found no collection and no reason to
        // refuse, and made one: this member held a collection its peers had
        // dropped, created below the tombstone that should have kept it out,
        // and nothing served the difference again.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let orders = a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let (theirs, whole) = window_for(&b, &a);
        let kinds: Vec<OpKind> = whole.entries.iter().map(|e| e.kind).collect();
        assert_eq!(kinds, [OpKind::CreateCollection, OpKind::DropCollection]);
        let through_create = OplogWindow {
            entries: whole.entries[..1].to_vec(),
            scanned_to: whole.entries[0].stamp.hlc,
            exhausted: false,
            passed_through: None,
        };

        let competing = (Arc::clone(&b), theirs.clone(), whole.clone());
        let (created, dropped) = race_hooks::race(
            race_hooks::Race::ReplicatedCreate,
            move || {
                let (b, theirs, whole) = competing;
                b.apply_peer_batch(&theirs, &whole.entries, whole.scanned_to, whole.exhausted)
            },
            || {
                b.apply_peer_batch(
                    &theirs,
                    &through_create.entries,
                    through_create.scanned_to,
                    through_create.exhausted,
                )
            },
        );
        dropped.expect("the creation and the drop apply");
        created.expect("the creation applies, as history");
        assert!(b.get_collection("shop", "orders").is_err(), "the drop stands");
        assert_eq!(
            b.collection_dropped_at(orders.id).unwrap(),
            a.collection_dropped_at(orders.id).unwrap()
        );
        race_hooks::assert_absorbed(race_hooks::Race::ReplicatedCreate);
    }

    /// A replicated drop and recreation of one name in one window, on a
    /// member still holding the first life's rows (ADR-189, the second
    /// ruling's H1 and N5). The drop applies and only buries. The recreation
    /// waits for this member's purge, and the batch ends before it: nothing
    /// stamped after it is taken, whichever collection it is for, no snapshot
    /// is planned for a collection that is not missing, and a window served
    /// again stops at the same entry. Once the purge is done the same window
    /// applies whole.
    #[test]
    fn a_replicated_drop_and_recreation_in_one_window_waits_at_the_creation() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let first = a.create_collection("shop", "orders").unwrap();
        for i in 0..5i64 {
            a.insert(&first, doc! { "_id": i }).unwrap();
        }
        let (theirs, window) = window_for(&b, &a);
        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted).unwrap();
        assert_eq!(b.rows_under(first.id).unwrap(), 5);

        a.drop_collection("shop", "orders").unwrap();
        a.finish_purges_now().unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        a.insert(&second, doc! { "_id": "new" }).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        a.insert(&other, doc! { "_id": "unrelated" }).unwrap();
        let (theirs, window) = window_for(&b, &a);

        for round in 0..2 {
            let outcome = b
                .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
                .unwrap();
            assert_eq!(outcome.purge_pending, 1, "round {round}: {outcome:?}");
            assert_eq!(outcome.unknown_collection, 0, "not a missing collection: {outcome:?}");
            assert!(outcome.unknown.is_none(), "so no snapshot is planned: {outcome:?}");
            assert!(b.get_collection("shop", "orders").is_err(), "the drop applied, and buried");
            assert!(
                b.get_collection("shop", "other").is_err(),
                "round {round}: nothing stamped after the creation was taken"
            );
        }
        assert_eq!(b.queued_purges().first(), Some(&first.id), "the purge was asked for");

        b.finish_purges_now().unwrap();
        let outcome = b
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
        assert_eq!(outcome.purge_pending, 0, "{outcome:?}");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created);
        assert_eq!(
            b.count(&held, crate::WalkScope::Request).unwrap(),
            1,
            "the second life's one document"
        );
        assert_eq!(
            b.count(&b.get_collection("shop", "other").unwrap(), crate::WalkScope::Request)
                .unwrap(),
            1
        );
    }

    #[test]
    fn a_drop_that_reads_the_collection_before_a_recreation_does_not_bury_the_recreation() {
        // A drop reads the collection, then takes the writer to bury it. A
        // concurrent apply of the same drop, the recreation after it, and a
        // write into the new incarnation can all land in between. The burial
        // used to remove whatever stood under the name once it held the
        // writer: the recreation and its documents went, both applies
        // returned Ok, and the window that carried them was witnessed, so
        // nothing served them again.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let first = a.create_collection("shop", "orders").unwrap();
        let (theirs, window) = window_for(&b, &a);
        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted).unwrap();

        a.insert(&first, doc! { "_id": 1 }).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        a.finish_purges_now().unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        a.insert(&second, doc! { "_id": 2 }).unwrap();
        let theirs = a.version_vector().unwrap();
        let held = b.witnessed_vector().unwrap();
        let start = held.behind(&theirs).unwrap();
        let whole = a
            .entries_for_peer_holding(start, BATCH, Some(&held), crate::WalkScope::Background)
            .unwrap();
        let kinds: Vec<OpKind> = whole.entries.iter().map(|e| e.kind).collect();
        assert_eq!(
            kinds,
            [OpKind::Insert, OpKind::DropCollection, OpKind::CreateCollection, OpKind::Insert]
        );
        // The same window cut after the drop, as a pull truncated there would
        // carry it.
        let through_drop = OplogWindow {
            entries: whole.entries[..2].to_vec(),
            scanned_to: whole.entries[1].stamp.hlc,
            exhausted: false,
            passed_through: None,
        };

        let competing = (Arc::clone(&b), theirs.clone(), whole.clone());
        let (dropped, recreated) = race_hooks::race(
            race_hooks::Race::Burial,
            move || {
                let (b, theirs, whole) = competing;
                let first =
                    b.apply_peer_batch(&theirs, &whole.entries, whole.scanned_to, whole.exhausted)?;
                // The recreation waits for this node's purge of the first
                // life (ADR-189): the purger runs, and the window comes again,
                // still inside the race.
                if first.purge_pending == 0 {
                    return Ok(first);
                }
                b.finish_purges_now()?;
                b.apply_peer_batch(&theirs, &whole.entries, whole.scanned_to, whole.exhausted)
            },
            || {
                b.apply_peer_batch(
                    &theirs,
                    &through_drop.entries,
                    through_drop.scanned_to,
                    through_drop.exhausted,
                )
            },
        );
        recreated.expect("the whole window applies");
        dropped.expect("the drop applies");
        let held = b.get_collection("shop", "orders").expect("the recreation stands");
        assert_eq!(held.created, second.created, "and it is the new incarnation");
        assert_eq!(b.count(&held, crate::WalkScope::Request).unwrap(), 1, "with its document");
        race_hooks::assert_absorbed(race_hooks::Race::Burial);
    }

    /// `window` cut to its entries `from..to`, as a window serving only them.
    fn slice(window: &OplogWindow, from: usize, to: usize) -> OplogWindow {
        OplogWindow {
            entries: window.entries[from..to].to_vec(),
            scanned_to: window.entries[to - 1].stamp.hlc,
            exhausted: to == window.entries.len() && window.exhausted,
            passed_through: None,
        }
    }

    fn apply(engine: &Engine, theirs: &VersionVector, window: &OplogWindow) -> Result<SyncOutcome> {
        engine.apply_peer_batch(theirs, &window.entries, window.scanned_to, window.exhausted)
    }

    fn kinds(window: &OplogWindow) -> Vec<OpKind> {
        window.entries.iter().map(|e| e.kind).collect()
    }

    #[test]
    fn a_reserved_vector_configuration_of_a_dropped_life_does_not_configure_the_next() {
        // No race: a window re-served, as overlapping windows are routinely.
        // The `ConfigureVectors` arm had no incarnation rule, so the first
        // life's configuration landed on the second and minted it a shadow.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &theirs, &whole).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_none());
        let configure =
            whole.entries.iter().position(|e| e.kind == OpKind::ConfigureVectors).unwrap();

        apply(&b, &theirs, &slice(&whole, configure, configure + 1)).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().vector.is_none(),
            "the first life's configuration stays with the first life"
        );
        assert!(b.vector_collection("shop", "orders").unwrap().is_none(), "and mints no shadow");
    }

    #[test]
    fn a_reserved_vector_removal_of_a_dropped_life_does_not_turn_off_the_next() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        a.disable_vectors("shop", "orders", false).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &theirs, &whole).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some());
        let removal = whole
            .entries
            .iter()
            .position(|e| {
                e.kind == OpKind::ConfigureVectors
                    && bson::deserialize_from_slice::<kimmy_core::VectorSet>(
                        e.body.as_ref().unwrap(),
                    )
                    .unwrap()
                    .config
                    .is_none()
            })
            .unwrap();

        apply(&b, &theirs, &slice(&whole, removal, removal + 1)).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().vector.is_some(),
            "the first life's removal does not turn off the second life's vectors"
        );
    }

    #[test]
    fn a_vector_configuration_does_not_write_a_dropped_lifes_definition_over_the_next() {
        // Raced: the configuration read the first life's definition, a drop
        // and the recreation after it landed before the writer, and the
        // definition it wrote back was the first life's, created stamp and
        // no floor, over the second. A drop of the first life re-served after
        // that would have buried the second.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let at = |kind: OpKind| whole.entries.iter().position(|e| e.kind == kind).unwrap();
        let (create, configure, drop) = (
            at(OpKind::CreateCollection),
            at(OpKind::ConfigureVectors),
            at(OpKind::DropCollection),
        );
        apply(&b, &theirs, &slice(&whole, create, create + 1)).unwrap();
        // Everything from the drop on, the recreation included, without the
        // shadow's own entries.
        let after = OplogWindow {
            entries: whole.entries[drop..]
                .iter()
                .filter(|e| e.collection == second.id)
                .cloned()
                .collect(),
            scanned_to: whole.scanned_to,
            exhausted: whole.exhausted,
            passed_through: None,
        };
        assert_eq!(kinds(&after), [OpKind::DropCollection, OpKind::CreateCollection]);

        let competing = (Arc::clone(&b), theirs.clone(), after.clone());
        let (configured, recreated) = race_hooks::race(
            race_hooks::Race::VectorConfiguration,
            move || {
                let (b, theirs, after) = competing;
                apply(&b, &theirs, &after)
            },
            || apply(&b, &theirs, &slice(&whole, configure, configure + 1)),
        );
        recreated.expect("the drop and the recreation apply");
        configured.expect("the configuration applies, as history");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created, "the second life's definition stands");
        assert!(held.incarnation_floor.is_some(), "with its floor");
        assert!(held.vector.is_none(), "and without the first life's configuration");
        assert!(
            b.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders")).is_err(),
            "and no shadow minted for a configuration that was history"
        );
        race_hooks::assert_absorbed(race_hooks::Race::VectorConfiguration);
    }

    #[test]
    fn a_vector_configuration_holds_on_a_collection_two_members_created_independently() {
        // A creates `orders` and configures vectors; C creates `orders` a
        // moment later, not having heard; B hears C's creation first, so B's
        // `orders` stands at C's `created`, later than A's configuration. That
        // is one life, with no floor between the two creations, and A's
        // configuration is not history on it: judged against `created`, B
        // turned vectors off where A had them on, while documents, judged on
        // the floor, converged.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let (c, _c_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        c.create_collection("shop", "orders").unwrap();
        let from_c = c.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &c.version_vector().unwrap(), &from_c).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().created
                > a.get_collection("shop", "orders").unwrap().created
        );

        let from_a = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &a.version_vector().unwrap(), &from_a).unwrap();
        assert!(
            b.get_collection("shop", "orders").unwrap().vector.is_some(),
            "A's configuration holds on the one life B stands at"
        );
    }

    #[test]
    fn a_reserved_index_creation_of_a_dropped_life_does_not_land_on_the_next() {
        // A burial writes the collection's tombstone, not the index's, so the
        // index tombstone alone let a dropped life's index onto the recreation
        // when a window carrying its creation was served again.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("a")], false, Some("life1_only".into()))
            .unwrap();
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &theirs, &whole).unwrap();
        let create = whole.entries.iter().position(|e| e.kind == OpKind::CreateIndex).unwrap();

        apply(&b, &theirs, &slice(&whole, create, create + 1)).unwrap();
        assert!(index_names(&b).is_empty(), "{:?}", index_names(&b));
    }

    #[test]
    fn a_replicated_index_creation_does_not_land_on_a_life_recreated_while_it_applied() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("a")], false, Some("life1_only".into()))
            .unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        assert_eq!(
            kinds(&whole),
            [
                OpKind::CreateCollection,
                OpKind::CreateIndex,
                OpKind::DropCollection,
                OpKind::CreateCollection
            ]
        );
        apply(&b, &theirs, &slice(&whole, 0, 1)).unwrap();

        let competing = (Arc::clone(&b), theirs.clone(), slice(&whole, 2, 4));
        let (created, recreated) = race_hooks::race(
            race_hooks::Race::ReplicatedIndexCreate,
            move || {
                let (b, theirs, after) = competing;
                apply(&b, &theirs, &after)
            },
            || apply(&b, &theirs, &slice(&whole, 1, 2)),
        );
        recreated.expect("the drop and the recreation apply");
        created.expect("the index creation applies, as history");
        assert_eq!(b.get_collection("shop", "orders").unwrap().created, second.created);
        assert!(index_names(&b).is_empty(), "{:?}", index_names(&b));
        race_hooks::assert_absorbed(race_hooks::Race::IndexHistory);
    }

    #[test]
    fn a_vector_configuration_whose_collection_is_dropped_while_it_applies_mints_no_shadow() {
        // An index created and the collection dropped between the
        // configuration's read and its writer: the configuration is decided
        // again, finds no collection, and must leave no shadow behind whose
        // creation would replicate.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let orders = a.get_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("a")], false, Some("by_a".into())).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let mine: Vec<usize> = (0..whole.entries.len())
            .filter(|&i| whole.entries[i].collection == orders.id)
            .collect();
        let pick =
            |kind: OpKind| mine.iter().copied().find(|&i| whole.entries[i].kind == kind).unwrap();
        let (create, configure, index, drop) = (
            pick(OpKind::CreateCollection),
            pick(OpKind::ConfigureVectors),
            pick(OpKind::CreateIndex),
            pick(OpKind::DropCollection),
        );
        apply(&b, &theirs, &slice(&whole, create, create + 1)).unwrap();
        let after = OplogWindow {
            entries: vec![whole.entries[index].clone(), whole.entries[drop].clone()],
            scanned_to: whole.scanned_to,
            exhausted: whole.exhausted,
            passed_through: None,
        };

        let competing = (Arc::clone(&b), theirs.clone(), after);
        let (_configured, dropped) = race_hooks::race(
            race_hooks::Race::VectorConfiguration,
            move || {
                let (b, theirs, after) = competing;
                apply(&b, &theirs, &after)
            },
            || apply(&b, &theirs, &slice(&whole, configure, configure + 1)),
        );
        dropped.expect("the index and the drop apply");
        assert!(b.get_collection("shop", "orders").is_err(), "dropped");
        assert!(
            b.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders")).is_err(),
            "no shadow for a configuration whose collection is gone"
        );
        race_hooks::assert_absorbed(race_hooks::Race::VectorConfiguration);
    }

    #[test]
    fn a_vector_removal_does_not_turn_off_a_life_recreated_while_it_applied() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let first = a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        a.disable_vectors("shop", "orders", false).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let of = |id: CollectionId, kind: OpKind| -> Vec<usize> {
            (0..whole.entries.len())
                .filter(|&i| whole.entries[i].collection == id && whole.entries[i].kind == kind)
                .collect()
        };
        let configures = of(first.id, OpKind::ConfigureVectors);
        let (configure1, disable1, configure2) = (configures[0], configures[1], configures[2]);
        let creates = of(first.id, OpKind::CreateCollection);
        let drop = of(first.id, OpKind::DropCollection)[0];
        // B holds the first life with vectors on.
        let held = OplogWindow {
            entries: vec![whole.entries[creates[0]].clone(), whole.entries[configure1].clone()],
            scanned_to: whole.entries[configure1].stamp.hlc,
            exhausted: false,
            passed_through: None,
        };
        apply(&b, &theirs, &held).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some());
        let after = OplogWindow {
            entries: vec![
                whole.entries[drop].clone(),
                whole.entries[creates[1]].clone(),
                whole.entries[configure2].clone(),
            ],
            scanned_to: whole.scanned_to,
            exhausted: whole.exhausted,
            passed_through: None,
        };

        let competing = (Arc::clone(&b), theirs.clone(), after);
        let (disabled, recreated) = race_hooks::race(
            race_hooks::Race::VectorRemoval,
            move || {
                let (b, theirs, after) = competing;
                apply(&b, &theirs, &after)
            },
            || apply(&b, &theirs, &slice(&whole, disable1, disable1 + 1)),
        );
        recreated.expect("the drop, the recreation and its configuration apply");
        disabled.expect("the removal applies, as history");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created);
        assert!(held.vector.is_some(), "the second life's vectors stay on");
        race_hooks::assert_absorbed(race_hooks::Race::VectorRemoval);
    }

    fn shadow_held(engine: &Engine) -> bool {
        engine.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders")).is_ok()
    }

    fn vectors_on(engine: &Engine) -> bool {
        engine.get_collection("shop", "orders").is_ok_and(|c| c.vector.is_some())
    }

    #[test]
    fn a_vector_configuration_and_its_shadow_are_never_visible_one_without_the_other() {
        // One commit for both. Looked at while the configuration holds the
        // writer and has not committed, neither is there; looked at the
        // instant it has committed, both are. Committed apart, a crash between the two left a shadow
        // without a configuration, or a configuration the embedding worker
        // skips for want of a shadow.
        let (first, _first_dir) = engine();
        let first = Arc::new(first);
        first.create_collection("shop", "orders").unwrap();

        let looking = Arc::clone(&first);
        let (configured, before) = race_hooks::race(
            race_hooks::Race::VectorsWriting,
            move || (vectors_on(&looking), shadow_held(&looking)),
            || first.configure_vectors("shop", "orders", vector_config()),
        );
        configured.unwrap();
        assert_eq!(before, (false, false), "before the commit: neither");

        let (fresh, _fresh_dir) = engine();
        let fresh = Arc::new(fresh);
        fresh.create_collection("shop", "orders").unwrap();
        let looking = Arc::clone(&fresh);
        let (configured, after) = race_hooks::race(
            race_hooks::Race::VectorsCommitted,
            move || (vectors_on(&looking), shadow_held(&looking)),
            || fresh.configure_vectors("shop", "orders", vector_config()),
        );
        configured.unwrap();
        assert_eq!(after, (true, true), "at the commit: both");
    }

    #[test]
    fn a_multikey_flag_set_while_a_configuration_waits_does_not_keep_its_shadow_from_being_made() {
        // A document write marking an index multikey changes the collection's
        // definition between the configuration's read and its writer. The
        // configuration is decided again and still makes its shadow in the
        // same commit.
        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let orders = engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index("shop", "orders", vec![field("tags")], false, Some("by_tags".into()))
            .unwrap();

        let writing = Arc::clone(&engine);
        let (configured, written) = race_hooks::race(
            race_hooks::Race::SystemCreate,
            move || writing.insert(&orders, doc! { "_id": 1, "tags": [1, 2] }),
            || engine.configure_vectors("shop", "orders", vector_config()),
        );
        written.unwrap();
        configured.unwrap();
        let held = engine.get_collection("shop", "orders").unwrap();
        assert!(held.index("by_tags").unwrap().multikey, "the flag was set meanwhile");
        assert!(held.vector.is_some());
        assert!(shadow_held(&engine), "and the shadow was made");
        race_hooks::assert_absorbed(race_hooks::Race::VectorConfiguration);
    }

    #[test]
    fn a_peers_own_shadow_and_the_origins_shadow_creation_resolve_to_one_shadow() {
        // A member that applies a configuration without the shadow's own
        // creation entry makes the shadow itself, at the configuration's
        // stamp and unlogged (ADR-178); the origin's creation of it, served
        // afterwards, finds it standing.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let shadow = CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"));
        let is_shadow_create =
            |e: &OplogEntry| e.kind == OpKind::CreateCollection && e.collection == shadow;
        let position = whole.entries.iter().position(is_shadow_create).unwrap();
        let configure =
            whole.entries.iter().position(|e| e.kind == OpKind::ConfigureVectors).unwrap();
        assert!(
            position < configure,
            "the origin logs the shadow's creation before the configuration"
        );
        let mut without = whole.clone();
        without.entries.retain(|e| !is_shadow_create(e));
        apply(&b, &theirs, &without).unwrap();
        assert!(shadow_held(&b), "made by the member itself");

        let again = apply(&b, &theirs, &slice(&whole, position, position + 1)).unwrap();
        assert_eq!(again.ddl_refused, 0, "{again:?}");
        assert!(shadow_held(&b));
        assert_eq!(
            b.list_collections("shop").unwrap().iter().filter(|c| c.id == shadow).count(),
            1
        );
    }

    fn shadow_id() -> CollectionId {
        CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"))
    }

    /// The stamps of every creation of the shadow in `engine`'s oplog.
    fn shadow_creations(engine: &Engine) -> Vec<Stamp> {
        engine
            .entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background)
            .unwrap()
            .entries
            .iter()
            .filter(|e| e.kind == OpKind::CreateCollection && e.collection == shadow_id())
            .map(|e| e.stamp)
            .collect()
    }

    #[test]
    fn one_configuration_across_three_members_is_one_shadow_creation_at_one_stamp() {
        // Each member used to mint its own shadow at its own clock and log it:
        // three creations of one shadow, three `created` stamps.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let (c, _c_dir) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let from_a = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &a.version_vector().unwrap(), &from_a).unwrap();
        let from_b = b.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&c, &b.version_vector().unwrap(), &from_b).unwrap();

        let mut creations: Vec<Stamp> =
            [&a, &b, &c].iter().flat_map(|e| shadow_creations(e)).collect();
        creations.sort();
        creations.dedup();
        assert_eq!(creations.len(), 1, "one creation of the shadow, logged once: {creations:?}");
        let created: Vec<Hlc> = [&a, &b, &c]
            .iter()
            .map(|e| {
                e.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
                    .unwrap()
                    .created
            })
            .collect();
        assert!(created.windows(2).all(|w| w[0] == w[1]), "one `created` everywhere: {created:?}");
    }

    #[test]
    fn a_member_away_while_a_shadow_was_dropped_does_not_bring_it_back() {
        // X configures, then turns vectors off and drops them, which drops the
        // shadow. Y, away, is served X's configuration without the shadow's
        // own creation, and makes the shadow itself. Made at its own later
        // clock, the shadow outlived X's drop of it when that arrived, and its
        // creation replicated back to the members that had dropped it. Made at
        // the configuration's stamp, the drop buries it, whichever of the two
        // Y is served first.
        let (x, _x_dir) = engine();
        x.create_collection("shop", "orders").unwrap();
        x.configure_vectors("shop", "orders", vector_config()).unwrap();
        x.disable_vectors("shop", "orders", true).unwrap();
        let theirs = x.version_vector().unwrap();
        let whole = x.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let shadow_create =
            |e: &OplogEntry| e.kind == OpKind::CreateCollection && e.collection == shadow_id();
        let configure =
            whole.entries.iter().position(|e| e.kind == OpKind::ConfigureVectors).unwrap();
        let before: Vec<OplogEntry> =
            whole.entries[..=configure].iter().filter(|e| !shadow_create(e)).cloned().collect();
        let after: Vec<OplogEntry> = whole.entries[configure + 1..].to_vec();
        assert!(
            after.iter().any(|e| e.kind == OpKind::DropCollection && e.collection == shadow_id())
        );
        let window = |entries: Vec<OplogEntry>| OplogWindow {
            scanned_to: entries.last().unwrap().stamp.hlc,
            entries,
            exhausted: false,
            passed_through: None,
        };

        // The configuration first, then the drop.
        let (y, _y_dir) = engine();
        apply(&y, &theirs, &window(before.clone())).unwrap();
        assert!(shadow_held(&y), "made from the configuration");
        assert!(shadow_creations(&y).is_empty(), "and not logged");
        apply(&y, &theirs, &window(after.clone())).unwrap();
        assert!(!shadow_held(&y), "the drop buries it");

        // The drop first, then the configuration served again.
        let (z, _z_dir) = engine();
        apply(&z, &theirs, &window(before.clone())).unwrap();
        apply(&z, &theirs, &window(after)).unwrap();
        apply(&z, &theirs, &window(before)).unwrap();
        assert!(!shadow_held(&z), "a configuration older than the drop makes no shadow");
        assert!(shadow_creations(&z).is_empty());
    }

    #[test]
    fn a_replayed_configuration_makes_no_shadow_under_a_drop_of_it_landed_meanwhile() {
        // The shadow's creation is judged against its tombstone inside the
        // configuration's own transaction: a drop of the shadow landing between
        // the configuration's read and its writer is seen there.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let configure =
            whole.entries.iter().position(|e| e.kind == OpKind::ConfigureVectors).unwrap();
        // Everything before the configuration, the shadow's creation included: the
        // configuration then applies for the first time, as it must to be racing the
        // drop. (Applied once already, its replay is a no-op by the stamp -- ADR-226.)
        apply(&b, &theirs, &slice(&whole, 0, configure)).unwrap();
        assert!(shadow_held(&b));

        let dropping = Arc::clone(&b);
        let (configured, disabled) = race_hooks::race(
            race_hooks::Race::VectorConfiguration,
            move || dropping.disable_vectors("shop", "orders", true),
            || apply(&b, &theirs, &slice(&whole, configure, configure + 1)),
        );
        disabled.expect("vectors off, shadow dropped");
        configured.expect("the replayed configuration applies");
        assert!(!shadow_held(&b), "no shadow under the newer drop of it");
        race_hooks::assert_absorbed(race_hooks::Race::VectorConfiguration);
    }

    /// `b` holding `orders` as `a` created it, and `a` with a document written
    /// into it that `b` has not applied yet: the window position of that
    /// document, and the collection.
    fn a_document_behind(a: &Engine, b: &Engine) -> CollectionMeta {
        let orders = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        apply(
            b,
            &theirs,
            &a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap(),
        )
        .unwrap();
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        orders
    }

    fn rows_under(engine: &Engine, id: CollectionId) -> usize {
        let txn = engine.db().begin_read().unwrap();
        let docs = txn.open_table(crate::tables::DOCS).unwrap();
        docs.range(crate::engine::doc_range(id)).unwrap().count()
    }

    #[test]
    fn a_document_judged_before_a_drop_lands_is_not_written_into_the_buried_collection() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let orders = a_document_behind(&a, &b);
        a.drop_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        assert_eq!(
            kinds(&whole),
            [OpKind::CreateCollection, OpKind::Insert, OpKind::DropCollection]
        );

        let competing = (Arc::clone(&b), theirs.clone(), slice(&whole, 2, 3));
        let (inserted, dropped) = race_hooks::race(
            race_hooks::Race::DocumentRun,
            move || {
                let (b, theirs, drop) = competing;
                apply(&b, &theirs, &drop)
            },
            || apply(&b, &theirs, &slice(&whole, 1, 2)),
        );
        dropped.expect("the drop applies");
        let inserted = inserted.expect("the document applies, as history");
        assert_eq!((inserted.applied, inserted.superseded), (0, 1), "{inserted:?}");
        assert_eq!(rows_under(&b, orders.id), 0, "nothing is written under the buried collection");
        race_hooks::assert_absorbed(race_hooks::Race::DocumentRun);
    }

    #[test]
    fn a_document_judged_before_a_drop_and_recreation_land_is_not_written_below_the_new_floor() {
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        a_document_behind(&a, &b);
        a.drop_collection("shop", "orders").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        a.finish_purges_now().unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        assert_eq!(
            kinds(&whole),
            [
                OpKind::CreateCollection,
                OpKind::Insert,
                OpKind::DropCollection,
                OpKind::CreateCollection
            ]
        );

        let competing = (Arc::clone(&b), theirs.clone(), slice(&whole, 2, 4));
        let (inserted, recreated) = race_hooks::race(
            race_hooks::Race::DocumentRun,
            move || {
                let (b, theirs, after) = competing;
                apply(&b, &theirs, &after)
            },
            || apply(&b, &theirs, &slice(&whole, 1, 2)),
        );
        recreated.expect("the drop and the recreation apply");
        inserted.expect("the document applies, as history");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created);
        assert_eq!(
            b.count(&held, crate::WalkScope::Request).unwrap(),
            0,
            "the first life's document stays out of the second"
        );
        assert_eq!(a.count(&second, crate::WalkScope::Request).unwrap(), 0);
        race_hooks::assert_absorbed(race_hooks::Race::DocumentRun);
    }

    #[test]
    fn a_window_of_documents_that_are_history_or_gone_opens_no_run() {
        // A document judged history (below a newer life's floor) or gone (its
        // collection dropped) is skipped on the judgement made before the
        // writer, which a tombstone and a floor moving only forward keep true:
        // no run is opened for it. Only a document to be applied opens one,
        // and is judged again there.
        //
        // Counted as an allowlist, not a blacklist. `begin_write` counts
        // **every** `WriterHolder::Replication` transaction, so the assertion
        // below is not "nothing called `run_txn`" -- which a future path
        // opening one another way would pass silently -- but "this batch
        // opened exactly the one transaction it cannot avoid": the
        // bookkeeping one that carries the window's witnessed vector. A
        // second write transaction of any origin fails it.
        const BOOKKEEPING: u64 = 1;
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        for i in 0..3 {
            a.insert(&orders, doc! { "_id": i }).unwrap();
        }
        a.drop_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        apply(&b, &theirs, &whole).unwrap();
        let documents = slice(&whole, 1, 4);
        assert!(documents.entries.iter().all(|e| e.kind == OpKind::Insert));

        // Gone: the collection is dropped here.
        let before = race_hooks::replication_writes_opened();
        let gone = apply(&b, &theirs, &documents).unwrap();
        assert_eq!(gone.superseded, 3, "{gone:?}");
        assert_eq!(
            race_hooks::replication_writes_opened() - before,
            BOOKKEEPING,
            "documents of a dropped collection open no write transaction of their own"
        );

        // History: below the floor of the collection recreated since. Both
        // drops' purges finished: this test is about what comes after them.
        a.finish_purges_now().unwrap();
        b.finish_purges_now().unwrap();
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        apply(
            &b,
            &theirs,
            &a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap(),
        )
        .unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().incarnation_floor.is_some());
        let before = race_hooks::replication_writes_opened();
        let history = apply(&b, &theirs, &documents).unwrap();
        assert_eq!(history.superseded, 3, "{history:?}");
        assert_eq!(
            race_hooks::replication_writes_opened() - before,
            BOOKKEEPING,
            "documents below the floor open no write transaction of their own"
        );

        // And the allowlist can tell the difference: a window that does apply
        // opens the run's transaction beside the bookkeeping one.
        let live = a.create_collection("shop", "live").unwrap();
        a.insert(&live, doc! { "_id": 1 }).unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        let before = race_hooks::replication_writes_opened();
        apply(&b, &theirs, &whole).unwrap();
        assert!(
            race_hooks::replication_writes_opened() - before > BOOKKEEPING,
            "a window that applies must open more than the bookkeeping transaction, \
             or this guard cannot fail"
        );
    }

    #[test]
    fn a_whole_run_is_re_judged_by_its_first_document_not_only_that_document() {
        // The defect was whole-run, not first-document: with the drop landing
        // between the judgement and the writer, every document of the run
        // used to land in the buried collection. One re-judgement suffices --
        // the later documents take the `run.txn.is_some()` branch and read a
        // memo refilled under the writer -- so this pins that the run as a
        // whole is covered, not merely the document the race is armed at.
        let (a, _a_dir) = engine();
        let (b, _b_dir) = engine();
        let b = Arc::new(b);
        let orders = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        apply(
            &b,
            &theirs,
            &a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap(),
        )
        .unwrap();
        for i in 0..3 {
            a.insert(&orders, doc! { "_id": i }).unwrap();
        }
        a.drop_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let whole = a.entries_for_peer(Hlc::ZERO, BATCH, crate::WalkScope::Background).unwrap();
        assert_eq!(
            kinds(&whole),
            [
                OpKind::CreateCollection,
                OpKind::Insert,
                OpKind::Insert,
                OpKind::Insert,
                OpKind::DropCollection
            ]
        );

        let competing = (Arc::clone(&b), theirs.clone(), slice(&whole, 4, 5));
        let (inserted, dropped) = race_hooks::race(
            race_hooks::Race::DocumentRun,
            move || {
                let (b, theirs, drop) = competing;
                apply(&b, &theirs, &drop)
            },
            || apply(&b, &theirs, &slice(&whole, 1, 4)),
        );
        dropped.expect("the drop applies");
        let inserted = inserted.expect("the documents apply, as history");
        assert_eq!(
            (inserted.applied, inserted.superseded),
            (0, 3),
            "every document of the run is judged again, not just the first: {inserted:?}"
        );
        assert_eq!(rows_under(&b, orders.id), 0, "nothing is written under the buried collection");
        race_hooks::assert_absorbed(race_hooks::Race::DocumentRun);
    }

    /// What one delivery recorded, as the transport records it: whatever the
    /// outcome holds, whether or not the batch then errored (ADR-177).
    #[derive(Debug, Default, PartialEq, Eq)]
    struct Counted {
        refused: usize,
        declined: usize,
        unknown: usize,
    }

    /// A transport-shaped delivery from `from` into `into`, the window passed
    /// through `serve`, failing at `fail`, then the re-serve the peer makes
    /// from what `into` then witnesses. The two deliveries' counts, in order.
    fn delivered_then_re_served(
        into: &Engine,
        from: &Engine,
        fail: Option<count_hooks::Fail>,
        serve: impl Fn(Vec<OplogEntry>) -> Vec<OplogEntry>,
    ) -> [Counted; 2] {
        let deliver = |fail: Option<count_hooks::Fail>| {
            let theirs = from.version_vector().unwrap();
            let Some(start) = into.witnessed_vector().unwrap().behind(&theirs) else {
                return (Ok(()), Counted::default());
            };
            let window = from.entries_for_peer(start, BATCH, crate::WalkScope::Background).unwrap();
            let entries = serve(window.entries);
            if let Some(at) = fail {
                count_hooks::fail_next(at);
            }
            let mut outcome = SyncOutcome::default();
            let applied = into.apply_peer_batch_into(
                &theirs,
                &entries,
                window.scanned_to,
                window.exhausted,
                &mut outcome,
            );
            assert!(!count_hooks::armed(), "the injected failure was never reached");
            let counted = Counted {
                refused: outcome.ddl_refused,
                declined: outcome.ddl_declined,
                unknown: outcome.unknown_collection,
            };
            (applied, counted)
        };
        let (first, delivered) = deliver(fail);
        assert_eq!(first.is_err(), fail.is_some(), "{first:?}");
        let (again, re_served) = deliver(None);
        again.unwrap();
        [delivered, re_served]
    }

    const FAILS: [Option<count_hooks::Fail>; 3] =
        [None, Some(count_hooks::Fail::BeforeLastCommit), Some(count_hooks::Fail::AfterLastCommit)];

    /// B holds `by_email` with no creation stamp, so A's definition of the
    /// name is refused there (ADR-123).
    fn refusing_pair() -> ((Engine, tempfile::TempDir), (Engine, tempfile::TempDir)) {
        let (a, da) = engine();
        let (b, db) = engine();
        a.create_collection("shop", "orders").unwrap();
        b.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("email")], true, Some("by_email".into()))
            .unwrap();
        b.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
            .unwrap();
        restamp_index(&b, "shop", "orders", "by_email", None);
        ((a, da), (b, db))
    }

    #[test]
    fn a_refusal_is_counted_once_across_a_failed_delivery_and_its_re_serve() {
        for fail in FAILS {
            let ((a, _da), (b, _db)) = refusing_pair();
            let ca = a.get_collection("shop", "orders").unwrap();
            a.insert(&ca, doc! { "_id": "after" }).unwrap();
            let [delivered, re_served] = delivered_then_re_served(&b, &a, fail, |w| w);
            assert_eq!(
                delivered.refused + re_served.refused,
                1,
                "{fail:?}: {delivered:?} then {re_served:?}"
            );
        }
    }

    #[test]
    fn a_refusal_covered_by_a_later_definition_is_counted_once_across_a_failed_delivery() {
        // The definition applied after the refusal appends its own entry, which
        // raises A in what B witnesses past the refusal: the re-serve starts
        // above it, so it is counted by the delivery that refused it or never.
        for fail in FAILS {
            let ((a, _da), (b, _db)) = refusing_pair();
            a.create_index("shop", "orders", vec![field("name")], false, Some("by_name".into()))
                .unwrap();
            let [delivered, re_served] = delivered_then_re_served(&b, &a, fail, |w| w);
            assert_eq!(
                delivered.refused + re_served.refused,
                1,
                "{fail:?}: {delivered:?} then {re_served:?}"
            );
            assert!(b.get_collection("shop", "orders").unwrap().index("by_name").is_some());
        }
    }

    #[test]
    fn a_decline_is_counted_once_across_a_failed_delivery_and_its_re_serve() {
        // The decline's tombstone commits as it is declined, so the re-serve
        // carries a replay, which is not counted.
        for fail in FAILS {
            let (a, _da) = engine();
            let (b, _db) = engine();
            a.create_collection("shop", "orders").unwrap();
            b.create_collection("shop", "orders").unwrap();
            b.drop_index_stamped("shop", "orders", "by_email").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(2));
            a.create_index("shop", "orders", vec![field("email")], false, Some("by_email".into()))
                .unwrap();
            let [delivered, re_served] = delivered_then_re_served(&a, &b, fail, |w| w);
            assert_eq!(
                delivered.declined + re_served.declined,
                1,
                "{fail:?}: {delivered:?} then {re_served:?}"
            );
        }
    }

    #[test]
    fn a_stop_at_an_unknown_collection_is_counted_by_each_delivery_whose_last_commit_lands() {
        // Served again whatever happens, by design (ADR-148): counted once per
        // delivery that records the window as ending before it, and not by one
        // that failed before recording that.
        for (fail, counts) in FAILS.into_iter().zip([[1, 1], [0, 1], [1, 1]]) {
            let (a, _da) = engine();
            let (b, _db) = engine();
            let ca = a.create_collection("shop", "orders").unwrap();
            a.create_collection("shop", "known").unwrap();
            a.insert(&ca, doc! { "_id": "lost" }).unwrap();
            let [delivered, re_served] = delivered_then_re_served(&b, &a, fail, |window| {
                window
                    .into_iter()
                    .filter(|e| e.collection != ca.id || e.kind.is_document())
                    .collect()
            });
            assert_eq!(
                [delivered.unknown, re_served.unknown],
                counts,
                "{fail:?}: {delivered:?} then {re_served:?}"
            );
        }
    }
}

/// A served window ended by its budget, and what the requester keeps of it
/// (ADR-194): at the unit level, with the budget's time at zero, so every
/// window ends at its floor.
#[cfg(test)]
mod budget_tests {
    use super::*;
    use crate::watch::ExamineBudget;
    use bson::doc;
    use kimmy_core::Epoch;
    use kimmy_core::{CollectionId, DocId, NodeId};

    /// A budget with no time: every window ends at the first row past its
    /// floor.
    const NO_TIME: ExamineBudget =
        ExamineBudget { time: std::time::Duration::ZERO, rows: u64::MAX };

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
    }

    fn origin(byte: u8) -> Origin {
        Origin::new(NodeId::from_bytes([byte; 16]), Epoch::ZERO)
    }

    fn insert(collection: CollectionId, origin: Origin, hlc: Hlc) -> OplogEntry {
        let id = format!("{}-{}-{}", origin, hlc.wall_ms, hlc.counter);
        OplogEntry {
            stamp: Stamp::new(hlc, origin.node, origin.epoch),
            kind: OpKind::Insert,
            collection,
            doc_id: Some(DocId::String(id.clone())),
            body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
            meta: None,
        }
    }

    /// A sender holding `db.c`, and three origins' inserts above its
    /// creation, their walls from four milliseconds and counters from three,
    /// so the origins tie at every stamp. The stamps, ascending.
    fn sender() -> (Engine, tempfile::TempDir, Vec<Stamp>) {
        let (sender, dir) = engine();
        let coll = sender.create_collection("db", "c").unwrap();
        let base =
            sender.version_vector().unwrap().iter().map(|(_, h)| h.wall_ms).max().unwrap() + 1;
        let mut stamps = Vec::new();
        for node in [origin(0x10), origin(0x80), origin(0xf0)] {
            for wall in base..base + 4 {
                for counter in 0..3 {
                    let entry = insert(coll.id, node, Hlc::new(wall, counter));
                    sender.apply_remote(&coll, &entry).unwrap();
                    stamps.push(entry.stamp);
                }
            }
        }
        stamps.sort();
        (sender, dir, stamps)
    }

    /// With no time, a window ends at the first row whose timestamp is past
    /// the floor, `start`'s successor, which ties there do not pass: every row
    /// at the floor is examined first, and the next row ends it.
    #[test]
    fn with_no_time_a_window_ends_at_the_first_row_past_its_floor() {
        let (sender, _dir, stamps) = sender();
        for start in stamps.iter().map(|s| s.hlc).collect::<std::collections::BTreeSet<_>>() {
            let floor = start.successor();
            let window =
                sender.serve_entries_to_peer(start, usize::MAX, None, &[], Some(NO_TIME)).unwrap();
            match stamps.iter().find(|s| s.hlc > floor) {
                Some(first_past) => {
                    let p = window.passed_through.expect("ended by the budget");
                    assert_eq!(p, *first_past, "from {start:?}");
                    assert_eq!(window.scanned_to, p.hlc);
                    assert!(!window.exhausted);
                    assert!(window.entries.iter().all(|e| e.stamp <= p));
                    let examined = stamps.iter().filter(|s| s.hlc >= start && **s <= p).count();
                    assert_eq!(window.entries.len(), examined, "every row through p was served");
                }
                None => {
                    assert_eq!(window.passed_through, None, "from {start:?}");
                    assert!(window.exhausted);
                }
            }
        }
    }

    /// A requester draining at no time, against the vector the sender
    /// advertised once: each pull's start is past the last, the drain ends,
    /// and the requester holds everything, with no entry skipped.
    #[test]
    fn with_no_time_a_drain_rises_on_every_pull_and_ends_with_everything() {
        let (sender, _dir, stamps) = sender();
        let (requester, _rdir) = engine();
        // The collection, as a first whole window would bring it.
        let theirs = sender.version_vector().unwrap();
        let mut last_start = None;
        let mut pulls = 0;
        loop {
            let mine = requester.witnessed_vector().unwrap();
            let Some(start) = mine.behind(&theirs) else { break };
            assert!(last_start.is_none_or(|last| start > last), "{start:?} after {last_start:?}");
            last_start = Some(start);
            let window = sender
                .serve_entries_to_peer(start, usize::MAX, Some(&mine), &[], Some(NO_TIME))
                .unwrap();
            let peer_window = PeerWindow {
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                passed_through: window.passed_through,
                asked_partial: true,
            };
            let mut outcome = SyncOutcome::default();
            requester
                .apply_peer_window_into(
                    &theirs,
                    Some(&mine),
                    &window.entries,
                    peer_window,
                    &mut outcome,
                )
                .unwrap();
            pulls += 1;
            assert!(pulls <= stamps.len() + 2, "the drain did not end");
            if window.exhausted {
                break;
            }
        }
        let coll = requester.get_collection("db", "c").expect("the collection arrived");
        let mut held = 0;
        requester
            .for_each_doc(&coll, crate::WalkScope::Request, |_, _| {
                held += 1;
                Ok(true)
            })
            .unwrap();
        assert_eq!(held, stamps.len(), "every insert arrived");
        assert!(requester.witnessed_vector().unwrap().covers(&theirs));
    }

    /// A `passed_through` the requester did not ask for is not believed: the
    /// window is read as a sender before ADR-194 would have meant it, and an
    /// empty one that did not reach the tail claims nothing.
    #[test]
    fn an_end_nobody_asked_for_claims_nothing() {
        let (sender, _dir, stamps) = sender();
        let (requester, _rdir) = engine();
        let theirs = sender.version_vector().unwrap();
        let p = stamps[10];
        let window = PeerWindow {
            scanned_to: p.hlc,
            exhausted: false,
            passed_through: Some(p),
            asked_partial: false,
        };
        let mut outcome = SyncOutcome::default();
        let mine = requester.witnessed_vector().unwrap();
        requester.apply_peer_window_into(&theirs, Some(&mine), &[], window, &mut outcome).unwrap();
        let claimed = requester.witnessed_vector().unwrap();
        assert!(claimed.iter().all(|(_, hlc)| hlc == Hlc::ZERO), "nothing claimed: {claimed:?}");
        let asked = PeerWindow { asked_partial: true, ..window };
        requester.apply_peer_window_into(&theirs, Some(&mine), &[], asked, &mut outcome).unwrap();
        assert!(
            requester.witnessed_vector().unwrap().get(p.origin()) >= p.hlc,
            "asked for, the same window covers its origin through p"
        );
    }

    /// A partial window that carries an entry for a collection this node
    /// lacks ends before that entry, not at `p`: the batch stops there, and
    /// a claim through `p` would cover the entries after it that were never
    /// applied (ADR-148's hole). The stop's arm must come before the partial
    /// window's.
    #[test]
    fn a_partial_window_stopped_at_a_collection_this_node_lacks_ends_before_it() {
        let (requester, _dir) = engine();
        let held = requester.create_collection("db", "c").unwrap();
        let lacked = CollectionId::derive("db", "lacked");
        let base =
            requester.version_vector().unwrap().iter().map(|(_, h)| h.wall_ms).max().unwrap() + 1;
        let (a, b, c) = (origin(0x10), origin(0x80), origin(0xf0));
        let before = insert(held.id, a, Hlc::new(base, 0));
        let stop = insert(lacked, b, Hlc::new(base + 1, 0));
        let after = insert(held.id, a, Hlc::new(base + 2, 0));
        let p = Stamp::new(Hlc::new(base + 3, 0), c.node, c.epoch);
        let theirs: VersionVector =
            [(a, after.stamp.hlc), (b, stop.stamp.hlc), (c, p.hlc)].into_iter().collect();
        let window = PeerWindow {
            scanned_to: p.hlc,
            exhausted: false,
            passed_through: Some(p),
            asked_partial: true,
        };
        let entries = [before.clone(), stop.clone(), after];
        let mut outcome = SyncOutcome::default();
        let mine = requester.witnessed_vector().unwrap();
        requester
            .apply_peer_window_into(&theirs, Some(&mine), &entries, window, &mut outcome)
            .unwrap();
        assert_eq!(outcome.unknown.as_ref().map(|u| u.stamp), Some(stop.stamp), "{outcome:?}");
        assert_eq!(outcome.applied, 1, "only the entry before the stop");
        let witnessed = requester.witnessed_vector().unwrap();
        for node in [a, b, c] {
            let reached = Stamp::new(witnessed.get(node), node.node, node.epoch);
            assert!(reached < stop.stamp, "{node} is covered to {reached:?}, past the stop");
        }
        assert!(witnessed.get(a) >= before.stamp.hlc, "the entry before the stop is covered");
    }

    /// A pull that names a span below where it asks from, and one that only
    /// names spans, asking from the highest stamp the sender advertises: the
    /// scan starts at the lowest span, and the floor is measured from there.
    #[test]
    fn the_floor_is_measured_from_the_lowest_span_not_from_from() {
        let (sender, _dir, stamps) = sender();
        let theirs = sender.version_vector().unwrap();
        let lowest = stamps[3];
        let top = theirs.iter().map(|(_, hlc)| hlc).max().unwrap();
        // The requester holds everything: only the span is asked for.
        let held = theirs.clone();
        let span = MarkedRange { origin: lowest.origin(), from: lowest.hlc, through: top };
        for from in [top, stamps[20].hlc] {
            let window = sender
                .serve_entries_to_peer(from, usize::MAX, Some(&held), &[span], Some(NO_TIME))
                .unwrap();
            let p = window.passed_through.expect("ended by the budget");
            assert!(p.hlc > lowest.hlc.successor(), "{p:?} is past the span's floor");
            let first_past = stamps.iter().find(|s| s.hlc > lowest.hlc.successor()).unwrap();
            assert_eq!(p, *first_past, "from {from:?}: the first row past the span's floor");
        }
    }
}
