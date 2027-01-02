//! Change streams.
//!
//! A change stream is a durable oplog replay spliced onto a live broadcast. The
//! splice is the whole difficulty, and the order matters:
//!
//! 1. **Subscribe to the live channel first.** Anything committed from this
//!    moment on is buffered for us.
//! 2. **Then replay the oplog** from the resume point to its tail.
//! 3. **Then switch to live**, discarding anything already delivered during
//!    replay.
//!
//! Doing it the other way round — read the oplog, then subscribe — leaves a
//! window between the read and the subscription in which committed events reach
//! nobody. That gap is silent, intermittent, and load-dependent, so it gets a
//! dedicated test rather than a comment.
//!
//! This works on a single node with no peers, because the oplog exists whether
//! or not the node has ever seen one. That is the reason change streams here do
//! not require a replica set.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;

use kimmy_core::{
    CollectionId, Hlc, MergePolicy, OpKind, OplogEntry, Origin, ResumeToken, Stamp, VersionVector,
};
use redb::{ReadableDatabase, ReadableTable};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast};
use tracing::{debug, info, warn};

use crate::codec;
use crate::collection_names::Feature;
use crate::engine::Engine;
use crate::error::{Result, StorageError};
use crate::meta::{CollectionMark, CollectionMeta};
use crate::tables;
use crate::walk::{Rows, WalkScope, WalkTable, open_walk_table};

/// How many oplog entries are read per replay batch.
const REPLAY_BATCH: usize = 1024;

/// A batch also ends with the entry with which their documents come to this much, which is what as many of 4 KB take. A
/// stream has its batch for as long as its client takes to receive it (ADR-323).
const REPLAY_BATCH_BYTES: usize = 4 << 20;

/// How long a stream read for a feature that nothing uses rests once it has moved to the end of the log. Every write
/// wakes it, and one move covers all that came meanwhile. An entry after a quiet time is not kept waiting.
const UNUSED_REST: std::time::Duration = std::time::Duration::from_millis(100);

/// What a stream is watching.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WatchScope {
    /// Every change on this node.
    Cluster,
    /// Every change in one database.
    Database(String),
    Collection(CollectionId),
    /// A single collection together with its vector shadow collection (`{coll}.__vectors`),
    /// used by collection-scoped semantic subscriptions. Collection lifecycle (chain, mark,
    /// drop/replace invalidation, incarnation floor) follows `collection`, while oplog filtering
    /// admits entries of both `collection` and `shadow`.
    CollectionWithVectors {
        collection: CollectionId,
        shadow: CollectionId,
    },
}

impl WatchScope {
    /// The primary collection id for collection-scoped watches (`Collection` or
    /// `CollectionWithVectors`).
    fn primary_collection(&self) -> Option<CollectionId> {
        match self {
            Self::Collection(id) | Self::CollectionWithVectors { collection: id, .. } => Some(*id),
            Self::Cluster | Self::Database(_) => None,
        }
    }

    /// Whether `id` is the vector shadow collection watched alongside the primary collection.
    fn is_shadow(&self, id: CollectionId) -> bool {
        matches!(self, Self::CollectionWithVectors { shadow, .. } if *shadow == id)
    }
}

/// Where a stream starts.
#[derive(Clone, Debug, Default)]
pub struct WatchOptions {
    /// Resume immediately *after* this token.
    pub resume_after: Option<ResumeToken>,
    /// Start at this logical time, inclusive. Ignored if `resume_after` is set.
    pub start_at: Option<Hlc>,
    /// Who reads the stream (plan 3.5.7).
    pub reader: Reader,
}

/// Who reads a stream: the open says.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Reader {
    /// A stream whose events can be shown to a client, of any scope: each `field` document event is made from what the
    /// member holds (S2), and a resume's vector passes over no `field` document entry at or after its boundary (S3).
    #[default]
    Shown,
    /// The embedding worker, which acts on each ENTRY and is shown no document: no S2 read, and pair C's boundary (no
    /// document entry of any policy passed over by the vector at or after it), whatever the scope.
    WakeUp,
}

impl WatchOptions {
    /// The options of the one reader whose events are never shown to a client, the embedding worker (WAKE-UP;
    /// every other open is SHOWN), resuming after `resume_after` when one is given.
    pub fn wake_up(resume_after: Option<ResumeToken>) -> Self {
        WatchOptions { resume_after, start_at: None, reader: Reader::WakeUp }
    }
}

/// Where a stream opens, and what it starts out able to claim.
struct Opened {
    /// The arrival position of the first entry the stream reads.
    start: u64,
    /// The delivered vector its tokens carry until it first reaches the tail.
    delivered: VersionVector,
    /// Entries at or below this, per origin, are passed over for the life of
    /// the stream: the client was already sent them (ADR-173).
    skip: Option<VersionVector>,
    /// The token that set `skip` was issued by ANOTHER member (`issued.by != this origin`), whose vector says nothing about what
    /// this member's own loss entries were rendered as: see `ChangeStream::accept`.
    foreign: bool,
    /// The arrival position from which `skip` passes over no document entry on a stream of the whole cluster
    /// (`ChangeStream::spares_documents_from`).
    boundary: Option<u64>,
    /// The retention pass the stream is judged after (fault 18, `crate::retention_record`): a resume from this
    /// member's own token goes on under the token's; every other open takes the member's present pass.
    pass: u64,
}

/// What one replay read of a change stream found ([`Engine::read_arrival_batch_until`]).
struct ReplayRead {
    /// The entries to hand out, in arrival order, each with its arrival position.
    entries: Vec<(u64, OplogEntry)>,
    /// This member's witnessed vector, where the read reached the tail.
    witnessed: Option<VersionVector>,
    /// The last arrival position the read passed.
    last: Option<u64>,
    /// The stamp of the last entry passed over for the feature read for, where no entry handed out comes after it.
    passed: Option<Stamp>,
    /// Whether the read moved to the end of the log without looking at its entries ([`Engine::end_if_unused`]).
    unread: bool,
    /// How often a collection had ceased to use that feature, taken before the read's snapshot was opened.
    ceased: u64,
    /// The present retention pass, read in the read's transaction.
    pass: u64,
    /// The watched collection's mark, read in the same transaction (plan 1.5), for a collection stream; `None`
    /// where the stream has none to compare, or the row is gone.
    mark: Option<crate::meta::CollectionMark>,
}

/// Whose entries a read by arrival is for ([`ChangeStream::next_concerning`]).
#[derive(Clone, Copy)]
struct Concerning {
    feature: Feature,
    /// How often a collection had ceased to use the feature when this reader last reached the end of the log
    /// ([`Engine::ceased_to_use`]); `None` before it has.
    ceased: Option<u64>,
}

/// What [`ChangeStream::next_concerning`] met.
#[derive(Debug)]
// One is on the stack at a time, and an event is not worth an allocation more.
#[allow(clippy::large_enum_variant)]
pub enum Met {
    Event(ChangeEvent),
    /// Entries that do not concern the feature, and none that does after them: the position past the last of them.
    Passed(ResumeToken),
}

/// A collection stream's chain (R2): when it was opened, and the mark and `created` its open read.
#[derive(Clone, Debug)]
struct Chain {
    /// The row the mark is read from: database and name.
    row: (String, String),
    /// The issuing member's clock when the first stream of this chain was opened; a resumed chain keeps its token's.
    opened: Hlc,
    /// The mark the open read; a later time ends the stream.
    mark: crate::meta::CollectionMark,
    /// The `created` the open read; a lagged stream ends where it moved (plan 1.7).
    created: Hlc,
    /// The lowest stamp this chain has delivered for the collection, creations apart: carried for R3.
    lowest: Option<Hlc>,
}

/// Test seam (row ST-35): how many times, on this thread, a stream's read of the burial notices found it had
/// lagged them.
#[cfg(test)]
pub(crate) mod lag_seam {
    thread_local! {
        pub(crate) static BURIED_LAGGED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}

/// Test seam (the wake's row): run once when a stream on this thread next enters its wait, nothing new on disk,
/// before it waits. A row that changes the store from there knows the stream is blocked, and only a wake can end it.
#[cfg(test)]
pub(crate) mod wait_seam {
    use std::cell::RefCell;

    thread_local! {
        static ENTERING: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(crate) fn run_when_a_stream_next_waits(f: impl FnOnce() + 'static) {
        ENTERING.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn entering() {
        if let Some(f) = ENTERING.with(|c| c.borrow_mut().take()) {
            f();
        }
    }
}

/// Test seam (N1): the members a "not yet" answer names, where `error` is one, and `None` for any
/// other.
#[cfg(test)]
pub(crate) fn not_yet_of(error: &StorageError) -> Option<Vec<kimmy_core::NodeId>> {
    match error {
        StorageError::Core(kimmy_core::Error::ResumeNotYet { behind }) => Some(behind.clone()),
        _ => None,
    }
}

fn expired() -> StorageError {
    StorageError::Core(kimmy_core::Error::ResumeTokenExpired)
}
/// One item from a change stream.
// `Change` is nearly every item and `Invalidate` ends a stream once: boxing the token would allocate per event.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum ChangeEvent {
    Change {
        entry: Arc<OplogEntry>,
        token: ResumeToken,
        /// What a document event shows a client (S2): made from the member's stored document, read when the
        /// entry was handed over, on a SHOWN stream; no document on the WAKE-UP reader's. `None` for an entry
        /// that is no document's.
        shown: Option<Shown>,
        /// What a `conflictResolved` event reports: read with the event, in its one read, on a SHOWN
        /// stream, for a loss entry of this member's own. `None` for any other entry, and on the WAKE-UP reader.
        report: Option<crate::conflict_winner::ConflictReport>,
    },
    /// This stream is over; the client must decide what to do rather than wait.
    /// Delivered rather than silently dropping events, or silently delivering
    /// none.
    ///
    /// Two shapes of reason, and they are different in kind. Retention
    /// collecting the range is a *gap*: events existed and cannot be read.
    /// The collection being dropped is an *end*: there is nothing further to
    /// watch. Falling behind the live channel is neither — that channel is
    /// only a wake-up, so a slow consumer re-reads from disk.
    Invalidate { reason: InvalidateReason },
}

/// What a document event shows a client (plan 3.1): the name of its operation and the document, where one is
/// sent.
#[derive(Clone, Debug, PartialEq)]
pub struct Shown {
    /// `insert`, `update`, `replace` or `delete`.
    pub operation: &'static str,
    /// The document the event carries, if any.
    pub document: Option<bson::Document>,
}

impl ChangeEvent {
    /// What this event shows a client, for a document event; `None` for any other.
    pub fn shown(&self) -> Option<Shown> {
        match self {
            ChangeEvent::Change { shown, .. } => shown.clone(),
            ChangeEvent::Invalidate { .. } => None,
        }
    }
}

/// The name a document entry's own operation is shown by; `None` for an entry that is no document's.
fn operation_of(kind: OpKind) -> Option<&'static str> {
    match kind {
        OpKind::Insert => Some("insert"),
        OpKind::Update => Some("update"),
        OpKind::Replace => Some("replace"),
        OpKind::Delete => Some("delete"),
        _ => None,
    }
}

impl Shown {
    /// The entry's own image: its operation and the document it carries (a standing `document` life's under S2).
    fn of_entry(entry: &OplogEntry) -> Option<Shown> {
        Some(Shown {
            operation: operation_of(entry.kind)?,
            document: entry.document().ok().flatten(),
        })
    }

    /// The entry's own operation and no document (S2-H: an entry of a life that has ended, or of a collection with no
    /// row; and the WAKE-UP reader's).
    fn bare(entry: &OplogEntry) -> Option<Shown> {
        Some(Shown { operation: operation_of(entry.kind)?, document: None })
    }
}

/// What [`Engine::told_report`] found for a loss entry.
enum ToldReport {
    /// The report, and the term it adds to H (`None`: none).
    Reported(crate::conflict_winner::ConflictReport, Option<VersionVector>),
    /// A loss entry this member cannot tell (no document, or a body that does not decode): sent with no report.
    Unreadable,
    /// The life's mark differs from the one the chain kept: the stream ends, here.
    Ended(InvalidateReason),
}

/// What S2's one read gives a document entry on a SHOWN stream (plan 3.2).
enum Told {
    /// The event shows this; for a `field` document shown, the oldest counted cell of the state it was made from (R3);
    /// and the term the event adds to the stream's H (N1, H-R), `None` where it adds none.
    Shown(Option<Shown>, Option<Hlc>, Option<VersionVector>),
    /// The collection's mark rose over the one the stream kept: the stream ends, and nothing is sent for the entry
    ///.
    Ended(InvalidateReason),
    /// **N1-D** (plan 3.5.4): a `document` entry below the resume's boundary that the stored record says the
    /// client must not be sent (an older write under a standing document, or anything but a delete where none stands).
    /// Nothing is sent for it.
    PassedOver,
}

/// The count of S2's reads of a stored document record (FS-9 and WH-30 read it from the dispatcher's tests): how many
/// reads of a stored document, on this thread, made an event. Test builds and `test-hooks` only, and it changes nothing
/// it counts: a build without them has no counter and no bump.
#[cfg(any(test, feature = "test-hooks"))]
pub mod document_read_seam {
    thread_local! {
        pub(crate) static DOCUMENT_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    /// How many reads of a stored document, on this thread, have made an event so far.
    pub fn document_reads_for_tests() -> usize {
        DOCUMENT_READS.with(std::cell::Cell::get)
    }
}

/// Test seam: every id a database or cluster stream on this thread read [`Engine::served_of`] for, in order.
#[cfg(test)]
pub(crate) mod served_seam {
    thread_local! {
        pub(crate) static READS: std::cell::RefCell<Vec<kimmy_core::CollectionId>> =
            const { std::cell::RefCell::new(Vec::new()) };
    }
}

/// Test seam: how many times a stream on this thread read the log for what has arrived.
#[cfg(test)]
pub(crate) mod replay_seam {
    type Step = Box<dyn FnOnce(&crate::Engine)>;

    thread_local! {
        pub(crate) static READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        static STEP: std::cell::RefCell<Option<Step>> = const { std::cell::RefCell::new(None) };
    }

    /// Run `step` once, in the next of those reads on this thread, after its snapshot is open.
    pub(crate) fn after_the_snapshot(step: impl FnOnce(&crate::Engine) + 'static) {
        STEP.with(|held| *held.borrow_mut() = Some(Box::new(step)));
    }

    pub(super) fn opened(engine: &crate::Engine) {
        if let Some(step) = STEP.with(|held| held.borrow_mut().take()) {
            step(engine);
        }
    }
}

/// How many entries the streams of this thread have decoded from the log, for the tests that hold a worker with nothing
/// to do to none.
pub mod entry_reads {
    #[cfg(any(test, feature = "test-hooks"))]
    thread_local! {
        static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn note() {
        #[cfg(any(test, feature = "test-hooks"))]
        READ.with(|read| read.set(read.get() + 1));
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn on_this_thread() -> u64 {
        READ.with(std::cell::Cell::get)
    }
}

/// Test seams (S2): how many reads of a stored document, on this thread, made an event (FS-9; the count is
/// [`document_read_seam`]'s, named here as before); and a hook run once, the next time a stream on this thread has read a
/// batch and is about to make the event of an entry of it, ahead of any read of that entry's document (ST-31).
#[cfg(test)]
pub(crate) mod shown_seam {
    use std::cell::RefCell;

    pub(crate) use super::document_read_seam::DOCUMENT_READS;

    thread_local! {
        static BEFORE_THE_READ: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(crate) fn run_before_the_next_document_read(f: impl FnOnce() + 'static) {
        BEFORE_THE_READ.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn before_the_read() {
        if let Some(f) = BEFORE_THE_READ.with(|c| c.borrow_mut().take()) {
            f();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum InvalidateReason {
    /// The stream's position was collected before it could be read.
    ConsumerLagged,
    /// The resume point has been collected from the oplog.
    ResumeTokenExpired,
    /// The collection being watched was dropped.
    ///
    /// Only a stream scoped to *that* collection ends. A `Cluster` or
    /// `Database` stream keeps going, because for those a dropped collection
    /// is one of the things they are watching for rather than the end of what
    /// they watch.
    ///
    /// **Ids are derived from `(database, name)`** ([ADR-031]), so a
    /// collection recreated under the same name has the same id — and without
    /// this, a stream opened before the drop would silently resume delivering
    /// for the new collection, bridging two different collections that merely
    /// share a name. The stall was the visible half of that; this was the
    /// dangerous one.
    ///
    /// [ADR-031]: ../../../docs/decisions.md
    CollectionDropped,
    /// The physical collection being watched was replaced by a replacing `$out`
    /// binding its logical name to a newer physical collection (ADR-272).
    CollectionReplaced,
    /// State this member applied with no event of its own changed what a read of the watched collection returns: a
    /// snapshot page, or a change delivered again (R2). The client reads again. A collection stream alone.
    StateApplied,
}

impl InvalidateReason {
    /// The name on the wire.
    ///
    /// Written out rather than derived from `Debug`, which is what the HTTP
    /// layer used to format. A type that crosses a format boundary needs a
    /// *chosen* representation: `NodeId` and `CollectionId` have each cost a
    /// replication outage by inheriting one, and a `Debug` string means
    /// renaming a variant silently renames a value clients branch on.
    ///
    /// The two existing names are kept exactly as `Debug` rendered them, so
    /// this changes nothing already on the wire.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ConsumerLagged => "ConsumerLagged",
            Self::ResumeTokenExpired => "ResumeTokenExpired",
            Self::CollectionDropped => "CollectionDropped",
            Self::CollectionReplaced => "CollectionReplaced",
            Self::StateApplied => "StateApplied",
        }
    }
}

/// Why a token cannot be resumed from on this member: [`Engine::resume_verdict`]'s refusals, which a stream's
/// resume answers as an expired token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResumeRefusal {
    /// A rewind discarded the token's entry.
    Rewound,
    /// Retention collected an origin past the token's vector (capped at the witnessed vector).
    Collected,
    /// A span this member holds only as state stands above the token's vector (ADR-224). A stream's resume is refused
    /// for it; [`Engine::resume_verdict`], a webhook's, never answers it.
    HeldSpan,
    /// The token's entry, or the lowest stamp its chain delivered, is at or below the collection's floor in force
    /// (ADR-278).
    BelowTheFloor,
}

/// [`Engine::resume_verdict`]'s answer.
#[derive(Clone, Debug)]
pub struct ResumeVerdict {
    /// The one read's next arrival position.
    pub position: u64,
    /// The one read's witnessed vector: N1's test reads it, and nothing above it is planned.
    pub witnessed: VersionVector,
    /// The first refusal, in the stream's order; `None`: none. `Rewound` too where the only H components this member
    /// lacks are ones its own rewind discarded, and where the token does not know of a rewind and lacks anything.
    pub refused: Option<ResumeRefusal>,
    /// **N1:** the members at whose origins the witnessed vector is below the token's H (its delivered vector where it
    /// carries none), leaving out what a rewind of this member discarded. Empty: nothing else is lacked, or the token
    /// does not know of a rewind.
    pub behind: Vec<kimmy_core::NodeId>,
    /// The members `behind` would name, where the token does not know of a rewind: nothing of them is waited for.
    pub not_waited_for: Vec<kimmy_core::NodeId>,
}

/// [`Engine::shown_for_delivery`]'s answer for one entry.
#[derive(Clone, Debug, Default)]
pub struct ShownForDelivery {
    /// The term the event adds to H: the shown record's vector (or the no-record term), a `document` event's stamp, a
    /// report's record vector. `None`: it adds none (a bare event).
    pub h_term: Option<VersionVector>,
    /// For a `field` document shown: the oldest counted cell of the state it was made from, which the chain's `lowest`
    /// takes where it is below the entry's stamp.
    pub oldest: Option<Hlc>,
    /// For a loss entry: what its `conflictResolved` reports. `None` for any other, or one that cannot be told.
    pub report: Option<crate::conflict_winner::ConflictReport>,
    /// **S2 in the webhook's render**: for a document entry, what the event shows, from the same read as `h_term`: the
    /// name and the document a SHOWN stream sends for it (bare, under its own name, for an entry that is history here
    /// or whose collection has no row; a `document` standing life's own image; a `field` entry's member document where
    /// it stands, `delete` where it does not). `None` for any other entry.
    pub shown: Option<Shown>,
    /// **N2-D**: the entry arrived below the boundary it was judged by, and the stored record says the receiver must
    /// not be sent it. No event is sent for it, and it is covered as an entry that is not wanted is.
    pub passed_over: bool,
}

/// ADR-278 and R3: a token is refused where its entry, or the lowest stamp its chain delivered, is at or below the
/// collection's floor in force, by `Hlc`, a tie the floor's.
fn below_the_floor(token: Hlc, lowest: Option<Hlc>, floor: Option<Hlc>) -> bool {
    floor.is_some_and(|floor| token <= floor || lowest.is_some_and(|lowest| lowest <= floor))
}

/// N1's test: the members at whose origins `witnessed` is below the token's H, or its delivered vector where it
/// carries none. Private: a caller reaches it only through a verdict that has made every refusal first.
fn behind_h(issued: &kimmy_core::Issued, witnessed: &VersionVector) -> Vec<kimmy_core::NodeId> {
    let h = issued.h.as_ref().unwrap_or(&issued.delivered);
    let behind: std::collections::BTreeSet<kimmy_core::NodeId> = h
        .iter()
        .filter(|(origin, hlc)| witnessed.get(*origin) < *hlc)
        .map(|(origin, _)| origin.node)
        .collect();
    behind.into_iter().collect()
}

/// **N1's lacks, sorted by cause** (the rule "after a rewind, read again"): each origin at which `witnessed` is below
/// the token's H (its delivered vector where it carries none) is the REWIND'S where a recorded rewind of this member
/// discarded the stamp `(o, H[o])` ([`crate::rewind::Rewound::discarded`]), and a MEMBER'S otherwise. A member cannot
/// know that no member holds a write; it can know that it discarded it. The verdict waits for the members' lacks
/// alone, and refuses a token whose only lacks are the rewind's. A stream's resume can ask the same sort.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Lacks {
    /// The members whose writes this member lacks and no rewind of its own discarded: N1 waits for these alone.
    pub members: Vec<kimmy_core::NodeId>,
    /// Whether any lack is one a recorded rewind of this member discarded.
    pub rewound: bool,
}

/// [`Lacks`] of `issued` against `witnessed`, given every rewind this member has taken.
fn lacks_by_cause(
    issued: &kimmy_core::Issued,
    witnessed: &VersionVector,
    rewinds: &[crate::rewind::Rewound],
) -> Lacks {
    let h = issued.h.as_ref().unwrap_or(&issued.delivered);
    let mut members = std::collections::BTreeSet::new();
    let mut rewound = false;
    for (origin, hlc) in h.iter().filter(|(origin, hlc)| witnessed.get(*origin) < *hlc) {
        let stamp = kimmy_core::Stamp::new(hlc, origin.node, origin.epoch);
        if rewinds.iter().any(|rewind| rewind.discarded(&stamp)) {
            rewound = true;
        } else {
            members.insert(origin.node);
        }
    }
    Lacks { members: members.into_iter().collect(), rewound }
}

impl Engine {
    /// Open a change stream.
    ///
    /// All of it is read of flushed state (ADR-303), so a caller that has a name and not an id resolves it there too
    /// ([`Self::flushed_resolve`]).
    ///
    /// Fails only if the resume token predates the retained oplog, which is a
    /// condition the caller must handle rather than silently skip past.
    pub fn watch(&self, scope: WatchScope, options: WatchOptions) -> Result<ChangeStream> {
        // Step 1: subscribe *before* reading the oplog. Reversing these two
        // lines reintroduces the gap this whole module exists to avoid.
        let rx = self.published.subscribe();
        // And the notices of collections buried without an entry (ADR-229), for
        // a stream of one collection: the sweep under a database's tombstone, a
        // snapshot page's drop. Before the resolve below for the same reason as
        // the line above: one sent between the two is lost.
        let buried = scope.primary_collection().map(|id| (id, self.subscribe_buried()));
        // And the signal that a mark rose, before the resolve for the same reason.
        let marked = scope.primary_collection().map(|_| self.marked.subscribe());

        // Step 2: find where the stream starts. A resume on a member that did
        // not issue the token walks the arrival index, and with a large oplog
        // on a cold page cache that walk ran for 30 s and more before a
        // client's upgrade was answered (round 0420). So it runs off the async
        // worker (ADR-153), here rather than in each caller, and a slow one is
        // logged: nothing else on the member records it.
        let began = std::time::Instant::now();
        let mut walked = Walked::default();
        let resolved =
            crate::engine::blocking(|| self.resolve_start(&scope, &options, &mut walked));
        report_resolve(self, began.elapsed(), &scope, &walked, resolved.is_ok());
        let Resolved {
            opened,
            start,
            incarnation_floor,
            floor_in_force,
            passes_drops_below,
            chain,
            one_read_at,
            bound_at,
        } = resolved?;

        // **Pair C's boundary is the WAKE-UP reader's, whatever its scope** (plan 3.5.7): the embedding worker
        // reads the stored document an entry names, so no document entry of any policy is passed over by the vector at
        // or after it. A SHOWN stream of any scope takes S3 instead, by the entry's collection's policy.
        let (spares_documents_from, spares_field_documents_from) = match options.reader {
            Reader::WakeUp => (opened.boundary, None),
            Reader::Shown => (None, opened.boundary),
        };
        // **H (N1)**, on a SHOWN stream alone. A new chain starts empty; a resumed one from its token's H, or,
        // for a token that carries none, from its delivered vector (it errs toward waiting).
        let h = match options.reader {
            Reader::WakeUp => None,
            Reader::Shown => {
                Some(match options.resume_after.as_ref().and_then(|token| token.issued.as_ref()) {
                    Some(issued) => issued.h.clone().unwrap_or_else(|| issued.delivered.clone()),
                    None => VersionVector::new(),
                })
            }
        };

        Ok(ChangeStream {
            turn: None,
            in_line: None,
            caught_up: options.resume_after.is_none() && options.start_at.is_none(),
            rx,
            buried,
            spares_documents_from,
            spares_field_documents_from,
            reader: options.reader,
            named: HashMap::new(),
            watched_name: None,
            batch_spares_documents: false,
            scope,
            next_replay_from: Some(start),
            resume_floor: start,
            replay: Vec::new().into_iter(),
            last_delivered: None,
            chain_pass: opened.pass,
            batch_pass: opened.pass,
            last_delivered_pass: opened.pass,
            last_filtered: None,
            passed: None,
            ceased: None,
            rests_until: None,
            issuer: self.origin(),
            delivered: opened.delivered,
            pending: None,
            skip: opened.skip,
            foreign_resume: opened.foreign,
            incarnation_floor,
            floor_in_force,
            passes_drops_below,
            bound_at,
            served: HashMap::new(),
            served_at: 0,
            finished: false,
            ended_by: None,
            chain,
            marked,
            h,
            // N1-D's boundary, on a SHOWN resume (plan 3.5.4): the one read's position, the member's own token
            // too. An open with no token passes nothing over.
            judged_below: match options.reader {
                Reader::Shown => one_read_at,
                Reader::WakeUp => None,
            },
        })
    }

    /// Where a stream opened with `options` starts, what it may claim, and the
    /// floor of its collection's incarnation: every read [`Engine::watch`]
    /// makes before it returns, and so all of what it runs off the worker.
    fn resolve_start(
        &self,
        scope: &WatchScope,
        options: &WatchOptions,
        walked: &mut Walked,
    ) -> Result<Resolved> {
        // Taken out of the lock before it runs, as `continuing_hook` is: a
        // hook that sleeps must not hold the mutex while it does.
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let hook = self.watch_resolve_hook.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }

        // **The one read**, for every resume: this member's next
        // arrival position and its witnessed vector, in one read transaction, before anything else of the resume is
        // read. N1's test is made on this witnessed vector, and the resume's boundary is this position: every entry at
        // or above it was appended by a member that already held what the test found. Every read a refusal rests on is
        // made after it.
        let one_read = match &options.resume_after {
            Some(_) => Some(self.position_and_witnessed()?),
            None => None,
        };

        // The member's present retention pass, read before every refusal of the open (fault 18, K1-A): a removal a
        // refusal by stamp did not see is made after it, and judged; one made before it, the stream may read over.
        let present = self.present_retention_pass()?;

        // **The mark (plan 1.4 and 1.6), for a collection stream:** read inside its lock, so that no marking
        // commit lands between this read and the mint of `opened`. A resume is refused where its chain was opened at or
        // before either time, this member's token or another's; a token with no `opened` (a database or cluster
        // token) is judged by its own stamp, and the stream it opens keeps that stamp as its `opened`. A new chain's
        // `opened` is minted here: above the mark, because every time of it was minted by this clock, and a restart
        // resumes the clock above the marks it holds (`Engine::metadata_high_water`). No row: nothing to compare.
        let chain = match scope.primary_collection() {
            Some(id) => {
                let held = self.lock_the_mark();
                // Its own read, inside the lock, and not the read the start is found by: a mark committed between the
                // two is above the one kept here, so the stream ends at its first batch. It can end a stream that need
                // not end; it never misses a mark.
                let chain = match self.flushed_collection_by_id(id)? {
                    None => None,
                    Some(row) => {
                        let opened = match &options.resume_after {
                            Some(token) => {
                                let opened = token
                                    .issued
                                    .as_ref()
                                    .and_then(|issued| issued.opened)
                                    .unwrap_or(token.hlc);
                                if row.mark.latest().is_some_and(|marked| opened <= marked) {
                                    return Err(expired());
                                }
                                opened
                            }
                            None => self.next_stamp().hlc,
                        };
                        // **R3 (plan 2):** the lowest stamp the chain delivered. A collection stream's token
                        // carries it (`opened` says it is one); a token with none, a database's or a cluster's
                        // takes its own stamp as the lowest.
                        let lowest =
                            options.resume_after.as_ref().and_then(|token| match &token.issued {
                                Some(issued) if issued.opened.is_some() => issued.lowest,
                                _ => Some(token.hlc),
                            });
                        Some(Chain {
                            row: (row.db, row.name),
                            opened,
                            mark: row.mark,
                            created: row.created,
                            lowest,
                        })
                    }
                };
                drop(held);
                chain
            }
            _ => None,
        };

        // Streams follow *arrival* order, not stamp order. A replicated entry
        // keeps its origin stamp and so lands behind the local tail; following
        // stamp order would mean a subscriber already past that point never
        // saw it. See `tables::OPLOG_ARRIVAL`.
        let opened = match (&options.resume_after, options.start_at) {
            // Resuming is exclusive of the token itself, so a client never sees
            // the last event it already acknowledged twice.
            (Some(token), _) => {
                // **V1** (plan 3.5.8), on a SHOWN stream: the vector it skips by and hands on is the token's,
                // lowered to the witnessed vector of the one read. The WAKE-UP reader takes no V1.
                let lowered_to = match options.reader {
                    Reader::Shown => one_read.as_ref().map(|(_, witnessed)| witnessed),
                    Reader::WakeUp => None,
                };
                self.resume_point(
                    token,
                    walked,
                    present,
                    one_read.as_ref().map(|(at, _)| *at),
                    lowered_to,
                )?
            }
            // Nothing delivered yet, so nothing is claimed: a token issued
            // before this stream first reaches the tail says so.
            (None, Some(at)) => {
                walked.kind = if at == Hlc::ZERO { "from_start" } else { "start_at" };
                Opened {
                    start: self.first_arrival_at_or_after(at, walked)?,
                    delivered: VersionVector::new(),
                    skip: None,
                    foreign: false,
                    boundary: None,
                    pass: present,
                }
            }
            // No resume point: start live, skipping all history.
            (None, None) => {
                walked.kind = "tail";
                self.tail_open(present)?
            }
        };
        let start = opened.start;

        // Step 3: never read across a drop.
        //
        // Ids are derived from `(database, name)` (ADR-031), so a collection
        // recreated under the same name has the same id — and the oplog is
        // keyed by id, so entries from the *previous* incarnation are still
        // there and still match. Without this floor, `from_start` on a healthy
        // recreated collection replayed a dead collection's history and then
        // ended, and never showed the live data at all.
        //
        // A resume token from before the drop is **refused** rather than
        // quietly moved forward: there is a real gap between where the client
        // was and where this collection begins, and hiding a gap is the thing
        // `Invalidate` exists to avoid.
        let (start, incarnation_floor) = match scope.primary_collection() {
            Some(id) => self.clamp_to_incarnation(id, start, options, walked)?,
            None => (start, None),
        };
        // The standing row of the collection, read once and after the clamp, so that no
        // arm of the clamp can return past what it bounds. An absent collection has no
        // row and no floor.
        let standing = match scope.primary_collection() {
            Some(id) => self.flushed_collection_by_id(id)?,
            None => None,
        };
        // **The second bound: the standing life's floor in force** (ADR-173, addendum),
        // the greater of its floor and what a sweep still owes (ADR-231). A snapshot
        // page can name a drop by a life's floor alone, and an ordinary creation takes
        // a drop as its floor, which outlives the drop record: in both, records at or
        // below the floor are gone with no record to ask. A floor has no origin, so no
        // vector says whether a token's client was told: a token at or below it, by
        // `Hlc`, a tie the drop's, is refused, this member's or another's.
        let floor_in_force = standing.as_ref().and_then(|live| live.floor_in_force());
        let lowest = chain.as_ref().and_then(|chain| chain.lowest);
        // **The binding's clamp** (ADR-272, decision 10): a stream on the hidden physical its name answers from
        // begins above the event that made it so, as a stream on a life begins after the drop before it. What the
        // physical held at or below that event (a stage's creation and its staged rows) was never the name's, so a
        // token at or below it is refused as a token from before a drop is. So is a token whose chain began, or
        // delivered something, at or below it: that chain followed what the name answered from before, the
        // collection the binding replaced, though its last entry be stamped above the binding.
        let bound_at = match &standing {
            Some(row) => self.made_visible_at(row)?,
            None => None,
        };
        if let (Some(at), Some(token)) = (bound_at, &options.resume_after) {
            let opened = chain.as_ref().map(|chain| chain.opened);
            if token.to_stamp() <= at
                || opened.is_some_and(|opened| opened <= at.hlc)
                || lowest.is_some_and(|lowest| lowest <= at.hlc)
            {
                return Err(expired());
            }
        }
        // **R3 (plan 2): a token whose chain delivered something at or below the floor in force is refused**,
        // this member's or another's, by `Hlc`, a tie the floor's: what it delivered may be what that floor took away.
        // Both in [`below_the_floor`], which a keeping webhook's verdict reads too.
        if let Some(token) = &options.resume_after
            && below_the_floor(token.to_stamp().hlc, lowest, floor_in_force)
        {
            return Err(expired());
        }
        // **N1 (plan 3.5.1 and 3.5.3): a SHOWN resume is served only once this member holds the token's H**,
        // tested on the witnessed vector of the one read, and answered after every refusal above: "not
        // yet", naming the members it is behind at. A token with no H is judged by its delivered vector
        //. The member that issued the token holds everything it showed, so its own token never waits. It
        // stays after the start's search: the clamp, the floor in force and R3 are read after that search and can refuse.
        if options.reader == Reader::Shown
            && let Some(token) = &options.resume_after
            && let Some(issued) = &token.issued
            && issued.by != self.origin()
            && let Some((_, witnessed)) = &one_read
        {
            let behind = behind_h(issued, witnessed);
            if !behind.is_empty() {
                return Err(StorageError::Core(kimmy_core::Error::ResumeNotYet { behind }));
            }
        }
        // The life the stream follows, for the drops of earlier ones a member relays
        // (`ChangeStream::passes_drops_below`). A resumed chain's `lowest` lowers it too: a drop that arrives later by
        // its entry ends a stream whose chain delivered what that drop ended.
        let passes_drops_below = standing.map(|live| {
            let resumed = options.resume_after.as_ref().map(|token| token.to_stamp().hlc);
            let below = resumed.map_or(live.created, |at| at.min(live.created));
            lowest.map_or(below, |lowest| lowest.min(below))
        });
        crate::sync::at_the_end_of_the_open();
        let one_read_at = one_read.as_ref().map(|(at, _)| *at);
        Ok(Resolved {
            opened,
            start,
            incarnation_floor,
            floor_in_force,
            passes_drops_below,
            chain,
            one_read_at,
            bound_at,
        })
    }

    /// Move a start position forward past a drop of this collection.
    ///
    /// Returns the arrival position of the drop's successor when the requested
    /// start predates the collection's most recent drop, and the requested
    /// position otherwise. A resume token that predates it is an error: the
    /// client asked to continue from a point in a collection that no longer
    /// exists, and everything between that point and now is a gap.
    ///
    /// **Only a token is ever refused.** The tombstone can outlive the drop's
    /// oplog entry — collected under an `oplog_retention_secs` shorter than
    /// `tombstone_retention_secs`, or never held at all where a snapshot
    /// recorded the sender's tombstone — and resolving that entry the way a
    /// token is resolved answered `ResumeTokenExpired` for opens that carried
    /// no token, so every recreated collection under the name was unwatchable
    /// until the tombstone went. Found in round 0330.
    ///
    /// Also returns a floor by stamp, set only for a token another member
    /// issued: that stream passes over every entry of this collection stamped
    /// at or before the drop.
    fn clamp_to_incarnation(
        &self,
        id: CollectionId,
        start: u64,
        options: &WatchOptions,
        walked: &mut Walked,
    ) -> Result<(u64, Option<(CollectionId, Stamp)>)> {
        let Some(dropped_at) = crate::ended_marks::ended_at(&*self.consumer_read()?, id)? else {
            return Ok((start, None));
        };
        // A token another member issued starts from its vector, and this
        // member's positions are not the issuer's: an entry of another
        // collection that arrived here before the drop can put the start below
        // it. So the incarnation is bounded by the drop's stamp, as it is for a
        // drop this member never held, and the stream is floored at that stamp
        // instead of at a position (ADR-173). The token is from this
        // incarnation when its entry is stamped after the drop, and only then.
        // That its vector covers the drop is not enough: a collection stream
        // that is sent the drop ends there, or passes it over having delivered
        // nothing at or before it, so a token at or before the drop whose vector
        // covers it is the earlier life's, or got that coverage from state a
        // snapshot gave, where its client may hold a record that is gone.
        if let Some(token) = &options.resume_after
            && let Some(issued) = &token.issued
            && issued.by != self.origin()
        {
            let after_the_drop = token.to_stamp() > dropped_at;
            return match after_the_drop {
                true => Ok((start, Some((id, dropped_at)))),
                false => Err(expired()),
            };
        }
        // A collection whose life began at or after the tombstone (ADR-229; a
        // creation at the tombstone's own `Hlc` is stamped above it by the node). The
        // tombstone does not say when the drop reached this member, and the
        // life's own entries may have arrived before it did: a collection that
        // survived a database's drop learned of the drop late, and a position
        // taken from the drop's entry would skip them, or refuse a token this
        // member issued for them. So the incarnation is bounded by the
        // tombstone's **stamp** alone, as it is for a drop this member never
        // held: a token naming an entry at or before it is of the life before
        // (refused), anything else resumes, and an entry of the life before that
        // arrives later is passed over by the floor. A start with no token
        // begins just after the drop's entry for a recreate, and at the first
        // entry stamped after the tombstone only where no position says (the
        // fallbacks below). Exact because every entry of the live life is
        // stamped above the tombstone and every one of the life before is
        // refused by it.
        if let Some(live) = self.flushed_collection_by_id(id)?
            && live.created >= dropped_at.hlc
        {
            return match &options.resume_after {
                Some(token) if token.to_stamp() <= dropped_at => Err(expired()),
                Some(_) => Ok((start, Some((id, dropped_at)))),
                // A creation that arrived after the drop's entry is a recreate,
                // and the life begins just after that entry, where 0.46.0 began
                // it: two point lookups, where the stamp walk reads the retained
                // log from the start to the first entry above the tombstone
                // (round 0500: 1.8 M rows, 62 s). One that arrived before it is
                // a survivor of a database's drop, and what of its life arrived
                // before the sentinel is only recognisable by stamp, so it is
                // placed by the walk. So is a collection with no creation entry
                // here (retention took it, or a snapshot brought the collection)
                // and one whose drop's entry is not held.
                None => {
                    // A life a collection's drop re-dated to keep what was written
                    // after it has no creation entry. The sweep that finished it
                    // recorded where the first entry it kept arrived, with the
                    // `created` that marks it, and a start reads that. Where it
                    // is missing (a sweep still running, no kept entry still
                    // held) the walk below places the stream, as it does for a
                    // collection a snapshot brought.
                    if let Some(first) = live.redated_first_arrival(live.created) {
                        return Ok((start.max(first), Some((id, dropped_at))));
                    }
                    let recreated = match self.arrival_of(&dropped_at)? {
                        Some(drop_seq) => match self.creation_arrival(id, live.created, walked)? {
                            Some(created_at) if created_at > drop_seq => Some(drop_seq + 1),
                            _ => None,
                        },
                        None => None,
                    };
                    let begin = match recreated {
                        Some(after_the_drop) => start.max(after_the_drop),
                        None => self.first_arrival_stamped_after(start, dropped_at, walked)?,
                    };
                    Ok((begin, Some((id, dropped_at))))
                }
            };
        }
        // From here the collection is absent (dropped and not recreated here) or,
        // for the moment a burial is under way, older than its tombstone, and the
        // incarnation is bounded by where the drop's entry arrived: the
        // stream starts just after it. An entry of the life before that is
        // stamped after the drop (a write on a member whose clock ran ahead)
        // and arrived before it is still the life before's, which only the
        // position says. Every live collection with a tombstone began at or
        // after it (ADR-229), and was placed by its stamp above.
        let Some(drop_seq) = self.arrival_of(&dropped_at)? else {
            // The drop is not in the log, so its position is not known. The
            // tombstone's stamp still bounds the incarnation: a token at or
            // before it is from the previous one, and a start without a token
            // begins at the first entry stamped after it.
            return match &options.resume_after {
                Some(token) if token.to_stamp() <= dropped_at => {
                    Err(kimmy_core::Error::ResumeTokenExpired.into())
                }
                Some(_) => Ok((start, None)),
                None => Ok((self.first_arrival_stamped_after(start, dropped_at, walked)?, None)),
            };
        };
        // The incarnation begins just after the drop entry.
        let after_drop = drop_seq + 1;
        if start >= after_drop {
            return Ok((start, None));
        }
        if options.resume_after.is_some() {
            return Err(kimmy_core::Error::ResumeTokenExpired.into());
        }
        Ok((after_drop, None))
    }

    /// The arrival position of the entry stamped `stamp`, if this node holds it.
    /// The arrival sequence position of `stamp` in `OPLOG_ARRIVAL_SEQ`, if still retained.
    pub fn arrival_of(&self, stamp: &Stamp) -> Result<Option<u64>> {
        let txn = self.consumer_read()?;
        let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
        Ok(by_stamp.get(codec::oplog_key(stamp).as_slice())?.map(|seq| seq.value()))
    }

    /// The arrival position of the entry that created collection `id` at
    /// `created`, if this node holds it: a seek over the keys of that `Hlc`,
    /// whatever node stamped it, so it reads the entries of one instant and not
    /// the log. `None` where retention took the entry or a snapshot brought the
    /// collection without it.
    fn creation_arrival(
        &self,
        id: CollectionId,
        created: Hlc,
        walked: &mut Walked,
    ) -> Result<Option<u64>> {
        let txn = self.consumer_read()?;
        let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let low = codec::oplog_key_lower_bound(created);
        let mut high = low;
        high[kimmy_core::HLC_ENCODED_LEN..].fill(0xff);
        walked.walks += 1;
        for row in by_stamp.range(low.as_slice()..=high.as_slice())? {
            let (key, seq) = row?;
            walked.rows += 1;
            let Some(entry) = oplog.get(key.value())? else { continue };
            let (kind, collection) = codec::decode_oplog_kind_and_collection(entry.value())?;
            if kind == OpKind::CreateCollection && collection == id {
                return Ok(Some(seq.value()));
            }
        }
        Ok(None)
    }

    /// The first arrival position at or after `from` whose entry is stamped
    /// after `stamp`, or the position the next appended entry will take.
    ///
    /// Read in one transaction, so the fallback cannot land past an entry
    /// appended after the walk. The walk starts at `from`, so a tail open reads
    /// nothing; a replay from the start walks the prefix older than the drop,
    /// which retention bounds, once per stream.
    fn first_arrival_stamped_after(
        &self,
        from: u64,
        stamp: Stamp,
        walked: &mut Walked,
    ) -> Result<u64> {
        let txn = self.consumer_read()?;
        // A change stream is no request the drain waits for: its pump and
        // upgrade are aborted after it, and its walks end at the signal.
        let arrival =
            open_walk_table(&txn, tables::OPLOG_ARRIVAL, self.walk(WalkScope::Background))?;
        walked.walks += 1;
        for row in arrival.range(from..)? {
            let (seq, key) = row?;
            walked.rows += 1;
            if codec::decode_oplog_key(key.value())? > stamp {
                return Ok(seq.value());
            }
        }
        let next = crate::arrival_high_water::next_position_in(
            &txn,
            arrival.last()?.map(|(seq, _)| seq.value()),
        )?;
        Ok(from.max(next))
    }

    /// Where a stream resumed after `token` starts, and what it may take as
    /// already delivered (ADR-173).
    ///
    /// Three cases, by who issued the token:
    ///
    /// - **This member.** The stamp names a position in this member's own
    ///   arrival order, which is exact: the stream starts just after it.
    /// - **Another member.** That member ordered the same writes differently,
    ///   so the stamp's position here means nothing. The token's delivered
    ///   vector says instead what the client has: every entry at or below it,
    ///   per origin. The stream delivers every entry above it, in this member's
    ///   arrival order, from the first one, and passes over everything at or
    ///   below it — here and on every later arrival.
    /// - **Nobody**: a single-stamp token issued before 0.30.0. As before when
    ///   this member holds the entry; when it does not and the stamp is inside
    ///   the retained range, from the first entry stamped after it rather than
    ///   at the tail.
    ///
    /// A token naming an entry a rewind discarded is refused in every case, whether
    /// or not this member holds the entry again: the client saw history this member
    /// rewound away, and an entry a peer sent back since is held at a new place in
    /// this member's arrival order, after entries the client was never sent
    /// (ADR-173, ADR-246).
    ///
    /// `present` is the member's retention pass, read before this: the pass every open but a resume from this member's
    /// own token is judged after. That one goes on under the token's own (fault 18, K1-A): a removal made before its
    /// chain began is one it may read over, at every later resume too. A single-stamp token held here carries none,
    /// and is judged on every removal.
    ///
    /// `boundary` is the next arrival position the one read found, for an issued token.
    ///
    /// **V1** (plan 3.5.8): with `lowered_to`, the witnessed vector of the one read, the stream's delivered
    /// vector, the vector it skips by and the one its search for the start reads are the token's delivered vector
    /// lowered to it, origin by origin: a member skips, and hands on, only what it holds. What the token covers and this
    /// member lacks is above the stream's vector when it arrives, and is judged as any arrival is, of every kind. An
    /// origin the member has nothing of has no component. Its refusals still read the token's own vector: they are about
    /// what the client was sent.
    fn resume_point(
        &self,
        token: &ResumeToken,
        walked: &mut Walked,
        present: u64,
        boundary: Option<u64>,
        lowered_to: Option<&VersionVector>,
    ) -> Result<Opened> {
        let held_by_this_member = |delivered: &VersionVector| match lowered_to {
            Some(witnessed) => delivered.meet(witnessed),
            None => delivered.clone(),
        };
        let stamp = token.to_stamp();
        let held = self.arrival_of(&stamp)?;
        walked.kind = match (&token.issued, held) {
            (Some(issued), _) if issued.by == self.origin() => "issuer",
            (Some(_), _) => "foreign_vector",
            (None, Some(_)) => "single_stamp_held",
            (None, None) => "single_stamp_not_held",
        };
        if self.rewinds()?.iter().any(|rewind| rewind.discarded(&stamp)) {
            return Err(expired());
        }
        match &token.issued {
            Some(issued) if issued.by == self.origin() => match held {
                Some(seq) => Ok(Opened {
                    start: seq + 1,
                    delivered: held_by_this_member(&issued.delivered),
                    skip: Some(held_by_this_member(&issued.delivered)),
                    foreign: false,
                    boundary: Some(seq + 1),
                    pass: issued.pass,
                }),
                // This member held every entry its streams delivered, until
                // retention collected it. Whatever came between is gone.
                None => Err(expired()),
            },
            Some(issued) => {
                // The one read's, read before anything else of this resume: what arrives from
                // here on is not what the issuer's vector can be taken to have covered here.
                let boundary = match boundary {
                    Some(boundary) => boundary,
                    None => self.next_arrival_seq()?,
                };
                // An origin collected past what the client has: entries above
                // the token's vector may be gone from here, and nothing can
                // say whether the client was sent them.
                //
                // Capped at what this member witnessed of the origin. The
                // record is seeded from the coarse horizon on a database an
                // earlier build collected from, which can put a quiet origin's
                // entry above anything it ever wrote; nothing of it above what
                // was witnessed can have been collected.
                //
                // And a span this member holds only as the state a snapshot gave it
                // (ADR-224): the events inside it, a delete of a document it never held
                // among them, are not here to send, and nothing says the client was sent
                // them. Only what the client's own vector covers is safe.
                //
                // Both in [`Self::refuses_a_foreign_vector`], which a keeping webhook's verdict reads too.
                if self.refuses_a_foreign_vector(&issued.delivered)?.is_some() {
                    return Err(expired());
                }
                crate::sync::at_the_resume_start();
                // **The start is the lesser of the search's answer and the boundary**:
                // an entry the token covers, appended between the boundary's read and the search's, lies at or after
                // the boundary; the search would pass it, and the stream would never read it. Read from the boundary,
                // `accept` judges it (S3 for a `field` document entry, pair C's boundary for the WAKE-UP reader).
                let vector = held_by_this_member(&issued.delivered);
                Ok(Opened {
                    start: self.first_arrival_beyond(&vector, walked)?.min(boundary),
                    delivered: vector.clone(),
                    skip: Some(vector),
                    foreign: true,
                    boundary: Some(boundary),
                    pass: present,
                })
            }
            None => {
                let pass = if held.is_some() { 0 } else { present };
                let start = match held {
                    // Held here, but a token naming an entry a member holds says nothing
                    // about the events above it that this member lacks: retention may have
                    // collected some (an old entry that arrived late can be held, with the
                    // collected range above it), and a snapshot's hole holds none. Both are
                    // refused for a held token as for one not held.
                    Some(_) if self.stamp_beyond_the_horizon(&stamp)? => return Err(expired()),
                    Some(seq) => seq + 1,
                    None if self.stamp_collected(&stamp)? => return Err(expired()),
                    None => self.first_arrival_stamped_after(0, stamp, walked)?,
                };
                Ok(Opened {
                    start,
                    delivered: VersionVector::new(),
                    skip: None,
                    foreign: false,
                    boundary: None,
                    pass,
                })
            }
        }
    }

    /// A stream opened at the tail: the next arrival position, and this
    /// member's witnessed vector read in the same transaction.
    ///
    /// Everything the vector covers has either been appended below that
    /// position or was superseded without being appended, so a stream that
    /// starts there can claim it from its first token.
    fn tail_open(&self, present: u64) -> Result<Opened> {
        let (start, delivered) = self.position_and_witnessed()?;
        Ok(Opened { start, delivered, skip: None, foreign: false, boundary: None, pass: present })
    }

    /// The next arrival position and this member's witnessed vector, read in one transaction: a tail's start and what
    /// it claims, and a resume's one read. Public for a keeping webhook's pass, and still ONE
    /// read transaction returning both.
    pub fn position_and_witnessed(&self) -> Result<(u64, VersionVector)> {
        let txn = self.consumer_read()?;
        let start = {
            let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            crate::arrival_high_water::next_position(
                arrival.last()?.map(|(seq, _)| seq.value()),
                &txn.open_table(tables::META)?,
            )?
        };
        Ok((start, Engine::read_versions_in(&txn, tables::OPLOG_WITNESSED)?))
    }

    /// This member's present retention pass counter.
    pub fn present_retention_pass(&self) -> Result<u64> {
        let txn = self.consumer_read()?;
        crate::retention_record::present_pass_in(&txn)
    }

    /// Whether this member still retains the oplog arrival entry stamped `stamp`.
    pub fn has_arrival(&self, stamp: &Stamp) -> Result<bool> {
        Ok(self.arrival_of(stamp)?.is_some())
    }

    /// The first arrival position holding an entry above `delivered` for its
    /// origin, or the position the next appended entry will take. Once per
    /// stream opened from a token another member issued.
    ///
    /// Two ways to find it, raced a row at a time in one read transaction,
    /// and the first to finish answers; both compute the same position over
    /// the same snapshot (see [`Seek`]):
    ///
    /// - the **walk**, in arrival order from the oldest entry, which stops at
    ///   the first entry above the vector. Its cost is the prefix before that
    ///   entry, which for a client that was caught up is most of the retained
    ///   oplog: past 30 s on a cold store in round 0420.
    /// - the **seek**, in stamp order through `OPLOG_ARRIVAL_SEQ`, over only
    ///   the entries stamped above the lowest vector component of an origin
    ///   that can have anything above it. For a client caught up with this
    ///   member it reads no row of the index, only the state marks (H of
    ///   them: often none, but a caught-up node on a busy sender holds some,
    ///   and a repair can leave tens of thousands, see `tables::OPLOG_HELD`),
    ///   so a caught-up resume reads at most about 2·H rows between the two;
    ///   it cannot stop early.
    ///
    /// So a resume costs at most about twice the cheaper of the two. The walk
    /// wins where the seek's bound is low: a vector that names no position
    /// for an origin this member holds, which is every stream opened with
    /// `from_start`, `start_at` or an old single-stamp token until it catches
    /// up, a vector cut at `MAX_TOKEN_ORIGINS`, or an origin that joined after
    /// the vector was taken.
    fn first_arrival_beyond(&self, delivered: &VersionVector, walked: &mut Walked) -> Result<u64> {
        let txn = self.consumer_read()?;
        let arrival =
            open_walk_table(&txn, tables::OPLOG_ARRIVAL, self.walk(WalkScope::Background))?;
        let by_stamp =
            open_walk_table(&txn, tables::OPLOG_ARRIVAL_SEQ, self.walk(WalkScope::Background))?;
        let held = open_walk_table(&txn, tables::OPLOG_HELD, self.walk(WalkScope::Background))?;
        let servable = Engine::read_versions_in(&txn, tables::OPLOG_VERSIONS)?;
        walked.walks += 1;
        let mut walk = Walk::new(&arrival, delivered)?;
        let mut seek = Seek::new(&by_stamp, &held, &servable, delivered)?;
        let found = loop {
            // The seek first: for a caught-up client it answers before the
            // walk has read a row.
            if let Some(found) = seek.step(walked)? {
                walked.found_by = "seek";
                break found;
            }
            if let Some(found) = walk.step(walked)? {
                walked.found_by = "walk";
                break found;
            }
        };
        match found {
            Some(seq) => Ok(seq),
            None => crate::arrival_high_water::next_position_in(
                &txn,
                arrival.last()?.map(|(seq, _)| seq.value()),
            ),
        }
    }

    /// Whether `stamp` is older than what this member can resume from: it is
    /// older than the oldest entry the oplog retains, **or** retention has
    /// collected an entry above it.
    ///
    /// The second test is the recorded horizon, per origin, capped at what this
    /// member witnessed of the origin (the record is seeded from the coarse
    /// horizon on a database an earlier build collected from, which can put a
    /// quiet origin above anything it wrote; the vector-token branch of
    /// `resume_point` caps it the same way). The first test alone is the oplog's
    /// *first key*, and an entry stamped before everything retention collected
    /// can arrive late (a delete of a document this member never held, by
    /// entries) and become it, which lowers the bar: a token inside the
    /// collected range then read as "not collected" and resumed with the
    /// events retention removed skipped, silently. The record is raised in the
    /// transaction that removes the entries and only moves forward, so a late
    /// arrival cannot lower it (ADR-173's addendum).
    fn stamp_collected(&self, stamp: &Stamp) -> Result<bool> {
        let below_the_oldest = {
            let txn = self.consumer_read()?;
            let oplog = txn.open_table(tables::OPLOG)?;
            match oplog.first()? {
                Some((oldest, _)) => *stamp < codec::decode_oplog_key(oldest.value())?,
                // An empty log cannot have collected anything.
                None => false,
            }
        };
        if below_the_oldest {
            return Ok(true);
        }
        self.stamp_beyond_the_horizon(stamp)
    }

    /// Whether this member lacks events above `stamp` that retention collected or that it
    /// holds only as a snapshot's state: for some origin, the recorded collected stamp
    /// (capped at what was witnessed of the origin) or the hole is above it. Equal is not
    /// above: the client has seen that event.
    fn stamp_beyond_the_horizon(&self, stamp: &Stamp) -> Result<bool> {
        let witnessed = self.witnessed_vector()?;
        if self.oplog_collected()?.iter().any(|(origin, hlc)| {
            Stamp::new(hlc.min(witnessed.get(origin)), origin.node, origin.epoch) > *stamp
        }) {
            return Ok(true);
        }
        // A span held only as a snapshot's state is as unservable as one retention took:
        // the oplog's first key can sit below it (the snapshot's documents are entries at
        // their own old stamps), and the events inside it, a delete of a document this
        // member never held among them, are not here to send.
        Ok(self
            .state_held()?
            .iter()
            .any(|(origin, hlc)| Stamp::new(hlc, origin.node, origin.epoch) > *stamp))
    }

    /// The first arrival position whose entry is stamped at or after `at`.
    ///
    /// `start_at` is expressed in logical time, so it has to be resolved
    /// against arrival order. Scanning is acceptable because this runs once per
    /// stream and only for the explicit `start_at` form.
    fn first_arrival_at_or_after(&self, at: Hlc, walked: &mut Walked) -> Result<u64> {
        let txn = self.consumer_read()?;
        let arrival =
            open_walk_table(&txn, tables::OPLOG_ARRIVAL, self.walk(WalkScope::Background))?;
        walked.walks += 1;
        for row in arrival.iter()? {
            let (seq, key) = row?;
            walked.rows += 1;
            if codec::decode_oplog_key(key.value())?.hlc >= at {
                return Ok(seq.value());
            }
        }
        drop(arrival);
        self.next_arrival_seq()
    }

    /// The position the next appended entry will take.
    fn next_arrival_seq(&self) -> Result<u64> {
        let txn = self.consumer_read()?;
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        crate::arrival_high_water::next_position(
            arrival.last()?.map(|(seq, _)| seq.value()),
            &txn.open_table(tables::META)?,
        )
    }

    /// The time of the entry `rows` arrival positions before the newest one, or
    /// zero when the oplog holds fewer: where a drain that covers only the
    /// newest `rows` entries starts. Two bounded reads, no walk. For the serve
    /// walk's bench (`examples/serve_walk_bench.rs`), which times a requester
    /// that trails the tail by about that many rows; not a public contract.
    #[doc(hidden)]
    pub fn arrival_tail_start(&self, rows: u64) -> Result<Hlc> {
        let txn = self.db().begin_read()?;
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        let Some((last, _)) = arrival.last()? else {
            return Ok(Hlc::ZERO);
        };
        let target = last.value().saturating_sub(rows);
        if target == 0 {
            return Ok(Hlc::ZERO);
        }
        match arrival.range(target..)?.next() {
            Some(row) => Ok(codec::decode_oplog_key(row?.1.value())?.hlc),
            None => Ok(Hlc::ZERO),
        }
    }

    /// Read up to `limit` entries in arrival order, starting at `from`.
    ///
    /// It reads every row present and judges no removal: a hole retention left is read over in silence (fault 18). For
    /// tests and tools, not for a stream, which reads through [`Self::read_arrival_batch_until`].
    pub fn read_arrival_from(&self, from: u64, limit: usize) -> Result<Vec<OplogEntry>> {
        let txn = self.db().begin_read()?;
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        let oplog = txn.open_table(tables::OPLOG)?;

        let mut out = Vec::new();
        for row in arrival.range(from..)? {
            let (_, key) = row?;
            // The two tables are written in one transaction, so a missing entry
            // means the index outlived what it points at — a bug rather than a
            // race. Skipping keeps the stream serving; the count mismatch is
            // repaired on the next open.
            let Some(raw) = oplog.get(key.value())? else {
                warn!("arrival index points at a missing oplog entry");
                continue;
            };
            out.push(codec::decode_oplog_entry(key.value(), raw.value())?);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    /// The turns of the streams (ADR-327): as many work at one time as there are processors, and no more than have a
    /// whole batch each in what the documents of one commit may take. The others wait, in the order in which they came.
    /// Counted once, when the first stream reads.
    fn stream_turns(&self) -> &StreamTurns {
        self.stream_turns.get_or_init(|| {
            let processors = std::thread::available_parallelism().map_or(1, usize::from);
            let batches = self.memory_of_a_commit() / REPLAY_BATCH_BYTES;
            let turns = || Arc::new(Semaphore::new(batches.clamp(1, processors)));
            StreamTurns { behind: turns(), caught_up: turns() }
        })
    }

    /// The turns of the streams that are behind, for a test that takes them.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn turns_of_streams_that_are_behind(&self) -> Arc<Semaphore> {
        Arc::clone(&self.stream_turns().behind)
    }

    /// With how many bytes a stream's batch ends: [`REPLAY_BATCH_BYTES`], and less where so many streams are open that
    /// their batches would take more than the documents of one commit may ([`Engine::memory_of_a_commit`]).
    fn bytes_of_a_replay_batch(&self) -> usize {
        let streams = self.published.receiver_count().max(1);
        REPLAY_BATCH_BYTES.min(self.memory_of_a_commit() / streams).max(1)
    }

    /// [`Self::read_arrival_batch_until`] with nowhere to stop short, for a reader no removal ends.
    #[cfg(test)]
    fn read_arrival_batch(
        &self,
        from: u64,
        limit: usize,
    ) -> Result<(Vec<OplogEntry>, Option<VersionVector>, Option<u64>)> {
        let read = self
            .read_arrival_batch_until(from, None, limit, u64::MAX, None, None)?
            .expect("no pass comes after the last one");
        Ok((read.entries.into_iter().map(|(_, entry)| entry).collect(), read.witnessed, read.last))
    }

    /// [`Self::read_arrival_from`], and — when the read reached the end of the
    /// arrival index — this member's witnessed vector, from the same
    /// transaction.
    ///
    /// The vector is what a stream's tokens may claim once it has taken every
    /// entry the read returned (ADR-173). Read in the same transaction, it
    /// covers only entries at arrival positions the read has already passed,
    /// or entries that were superseded here without being appended.
    ///
    /// Also returns the last arrival position the read passed, which is where
    /// the next read starts after. Positions are not contiguous: a rewind and
    /// retention both remove rows from the middle of the index, so the count of
    /// entries read says nothing about how far the read went.
    ///
    /// It reads no position at or past `until`, which is past `from`. A read that stops there has not reached the
    /// tail, and answers the position before it as the last it passed.
    ///
    /// This is the one read by arrival that hands entries to a consumer, so it passes over an entry the log keeps and
    /// this member never applied (`tables::OPLOG_UNAPPLIED`): the last position moves past it, and it does not count
    /// towards `limit`, so a run of them longer than a batch neither ends the read short of the tail with nothing to
    /// hand nor reads as the tail.
    ///
    /// **`None`: a retention pass after `since`, the reader's own, removed a position at or ahead of `from`** (fault
    /// 18, `crate::retention_record`). Asked in this read's transaction, before its rows: the reader is ended there,
    /// never handed the rows around the gap. Otherwise the read answers the present pass, read in the same
    /// transaction, which every token of its entries carries.
    ///
    /// It also ends, short of `limit`, by what its entries hold ([`Engine::bytes_of_a_replay_batch`]), with one entry at
    /// the least.
    ///
    /// **For one feature** (`concerning`) it passes over the entries of every collection that does not use it by the
    /// kind and the collection at the head of the row, and nothing else of them is read. They count towards `limit`.
    /// Whether a collection uses it is asked after the snapshot was opened, so an entry passed over was committed
    /// before any change that turns the feature on, and the change's own entry comes after it
    /// ([`Engine::may_concern_vectors`]).
    fn read_arrival_batch_until(
        &self,
        from: u64,
        until: Option<u64>,
        limit: usize,
        since: u64,
        mark_of: Option<(&str, &str)>,
        concerning: Option<Concerning>,
    ) -> Result<Option<ReplayRead>> {
        // Before the snapshot: a collection that ceased to use the feature after this is found to have, next time.
        let ceased = concerning.map_or(0, |of| self.ceased_to_use(of.feature));
        let txn = self.consumer_read()?;
        #[cfg(test)]
        replay_seam::opened(self);
        if crate::retention_record::lagged_in(&txn, since, from)? {
            return Ok(None);
        }
        let pass = crate::retention_record::present_pass_in(&txn)?;
        // The watched collection's mark, in this read's transaction, an empty read's too (plan 1.5).
        let mark = match mark_of {
            Some((db, name)) => crate::collection_mark::mark_in(&txn, db, name)?,
            None => None,
        };
        if until.is_none()
            && let Some((end, passed)) = self.end_if_unused(&txn, concerning, from)?
        {
            let witnessed = Some(Engine::read_versions_in(&txn, tables::OPLOG_WITNESSED)?);
            let (entries, last, passed) = (Vec::new(), Some(end), Some(passed));
            return Ok(Some(ReplayRead {
                entries,
                witnessed,
                last,
                passed,
                unread: true,
                ceased,
                pass,
                mark,
            }));
        }
        let mut out = Vec::new();
        let mut last = None;
        let mut passed = None;
        let mut passed_over = 0;
        let (mut bytes, room) = (0, self.bytes_of_a_replay_batch());
        // The last collection asked about: entries of one come in runs.
        let mut asked: Option<(CollectionId, bool)> = None;
        let mut reached_tail = true;
        {
            let arrival =
                open_walk_table(&txn, tables::OPLOG_ARRIVAL, self.walk(WalkScope::Background))?;
            let oplog = open_walk_table(&txn, tables::OPLOG, self.walk(WalkScope::Background))?;
            let unapplied =
                open_walk_table(&txn, tables::OPLOG_UNAPPLIED, self.walk(WalkScope::Background))?;
            for row in arrival.range(from..)? {
                let (seq, key) = row?;
                if let Some(until) = until
                    && seq.value() >= until
                {
                    last = until.checked_sub(1);
                    reached_tail = false;
                    break;
                }
                last = Some(seq.value());
                if unapplied.get(key.value())?.is_some() {
                    continue;
                }
                let Some(raw) = oplog.get(key.value())? else {
                    warn!("arrival index points at a missing oplog entry");
                    continue;
                };
                let concerns = match concerning {
                    None => true,
                    Some(of) => {
                        let (kind, id) = codec::decode_oplog_kind_and_collection(raw.value())?;
                        of.feature.is_told_of(kind)
                            || match asked {
                                Some((known, uses)) if known == id => uses,
                                _ => {
                                    let uses = self.may_concern(id, of.feature);
                                    asked = Some((id, uses));
                                    uses
                                }
                            }
                    }
                };
                if concerns {
                    entry_reads::note();
                    // Without its merge state: what a stream shows of a `field` document is read from the document's row.
                    let entry = codec::decode_oplog_entry_body(key.value(), raw.value())?;
                    let entry_len = entry.body.as_ref().map_or(0, Vec::len);
                    out.push((seq.value(), entry));
                    bytes += entry_len;
                    passed = None;
                } else {
                    passed = Some(codec::decode_oplog_key(key.value())?);
                    passed_over += 1;
                }
                if out.len() + passed_over >= limit || bytes >= room {
                    reached_tail = arrival.range(seq.value() + 1..)?.next().transpose()?.is_none();
                    break;
                }
            }
        }
        let witnessed = match reached_tail {
            true => Some(Engine::read_versions_in(&txn, tables::OPLOG_WITNESSED)?),
            false => None,
        };
        Ok(Some(ReplayRead {
            entries: out,
            witnessed,
            last,
            passed,
            unread: false,
            ceased,
            pass,
            mark,
        }))
    }

    /// The last position of the log in `txn` and its entry's stamp, where there is one at or past `from` and none of
    /// those entries is for the feature read for: no collection uses it, nor has since the reader was last at the end
    /// of the log. `None` where the entries have to be looked at.
    ///
    /// **It is asked after `txn` was opened, and that order is what makes the move safe.** A configuration that `txn`
    /// holds was announced before its commit, so it is found here and its entry is read. One that is not found here
    /// lands after `txn`, and its entry lies past the end that is moved to. Asked before `txn`, a configuration could
    /// land between the two, and the move would pass its entry unread.
    fn end_if_unused(
        &self,
        txn: &redb::ReadTransaction,
        concerning: Option<Concerning>,
        from: u64,
    ) -> Result<Option<(u64, Stamp)>> {
        let Some(Concerning { feature, ceased: Some(ceased) }) = concerning else {
            return Ok(None);
        };
        if !self.none_used_since(feature, ceased) {
            return Ok(None);
        }
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        let Some((end, key)) = arrival.last()? else {
            return Ok(None);
        };
        // A position names an entry that this member applied, as it does where the entries are read.
        if end.value() < from
            || txn.open_table(tables::OPLOG_UNAPPLIED)?.get(key.value())?.is_some()
        {
            return Ok(None);
        }
        Ok(Some((end.value(), codec::decode_oplog_key(key.value())?)))
    }

    /// Walk `OPLOG_ARRIVAL` starting at arrival sequence `from_seq` (inclusive),
    /// returning up to `limit` entries matching `keep(seq, entry)`, bounded by
    /// `budget` and stop-aware under `scope`. They come without their documents,
    /// for a caller that counts them (ADR-323).
    pub fn entries_after_arrival_bounded(
        &self,
        from_seq: u64,
        limit: usize,
        scope: WalkScope,
        budget: ExamineBudget,
        keep: impl Fn(u64, &OplogEntry) -> bool,
    ) -> Result<ArrivalWindow> {
        let txn = self.consumer_read()?;
        let arrival = open_walk_table(&txn, tables::OPLOG_ARRIVAL, self.walk(scope))?;
        let oplog = open_walk_table(&txn, tables::OPLOG, self.walk(scope))?;
        let unapplied = open_walk_table(&txn, tables::OPLOG_UNAPPLIED, self.walk(scope))?;
        let mut window = ArrivalWindow { entries: Vec::new(), exhausted: true };
        let mut examined = 0u64;
        let mut first_row: Option<std::time::Instant> = None;
        for row in arrival.range(from_seq..)? {
            let (seq, key) = row?;
            let started = *first_row.get_or_insert_with(std::time::Instant::now);
            examined += 1;
            if unapplied.get(key.value())?.is_none()
                && let Some(raw) = oplog.get(key.value())?
            {
                let mut entry = codec::decode_oplog_entry_body(key.value(), raw.value())?;
                if keep(seq.value(), &entry) {
                    entry.body = None;
                    window.entries.push((seq.value(), entry));
                    if window.entries.len() >= limit {
                        window.exhausted = false;
                        break;
                    }
                }
            }
            if budget.spent(examined, started.elapsed()) {
                window.exhausted = false;
                break;
            }
        }
        Ok(window)
    }

    /// Reject a resume token whose position has already been collected.
    ///
    /// A token that is simply *newer* than everything on disk is fine — it just
    /// means nothing has happened since — so only a token older than the oldest
    /// retained entry is expired.
    fn check_resume_point(&self, token: &ResumeToken) -> Result<()> {
        let txn = self.db().begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let Some((oldest_key, _)) = oplog.first()? else {
            // An empty oplog cannot have collected anything.
            return Ok(());
        };
        let oldest = codec::decode_oplog_key(oldest_key.value())?;
        if token.to_stamp() < oldest {
            return Err(StorageError::Core(kimmy_core::Error::ResumeTokenExpired));
        }
        Ok(())
    }

    fn current_tail(&self) -> Result<Option<Hlc>> {
        let txn = self.db().begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        match oplog.last()? {
            Some((key, _)) => Ok(Some(codec::decode_oplog_key(key.value())?.hlc)),
            None => Ok(None),
        }
    }

    /// Read up to `limit` oplog entries at or after `from`, in **stamp** order.
    ///
    /// This is the replication view, not the stream view: anti-entropy asks
    /// "what do you hold after this logical time", which is a question about
    /// origin stamps. Change streams use [`Self::read_arrival_from`] instead —
    /// see [`tables::OPLOG_ARRIVAL`] for why the two differ.
    pub fn read_oplog_from(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
    ) -> Result<Vec<OplogEntry>> {
        Ok(self.read_oplog_from_where(from, limit, scope, |_| true)?.entries)
    }

    /// [`Self::read_oplog_from`], counting only the entries `keep` retains
    /// towards `limit`, and reporting where the scan stopped.
    ///
    /// **The cap is spent on what is actually returned.** Reading `limit`
    /// entries and filtering afterwards makes a window that was *truncated* at
    /// the cap indistinguishable from one that ran off the end of the oplog,
    /// and the receiver's coverage rule reads the difference as "I have the
    /// peer's whole tail" — so it witnesses everything past the window without
    /// ever being sent it. Counting after the predicate removes the ambiguity
    /// at its source (ADR-126). The scan may read past `limit` raw entries to
    /// fill the window; the excess is exactly the entries `keep` rejects, on a
    /// range read that was happening anyway.
    ///
    /// `scanned_to` and `exhausted` say the same thing directly rather than by
    /// inference, which is what the coverage rule now runs on (ADR-127).
    pub fn read_oplog_from_where(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
        keep: impl Fn(&OplogEntry) -> bool,
    ) -> Result<OplogWindow> {
        self.read_oplog_from_skipping(from, limit, scope, |_| false, keep)
    }

    /// [`Self::read_oplog_from_where`], passing over every entry whose stamp
    /// `skip` names without decoding it.
    ///
    /// A skipped entry is examined like one `keep` rejects: it moves
    /// `scanned_to` and does not count towards `limit`. It is judged on its
    /// key alone, which is its stamp, so passing over one costs a key decode
    /// rather than a body. The caller that uses this is a window served to a
    /// peer that has already processed part of what the range holds (ADR-171).
    pub fn read_oplog_from_skipping(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
        skip: impl Fn(&Stamp) -> bool,
        keep: impl Fn(&OplogEntry) -> bool,
    ) -> Result<OplogWindow> {
        self.read_oplog_budgeted(from, limit, scope, skip, keep, None)
    }

    /// [`Self::read_oplog_from_skipping`], ending the scan at `budget` once it
    /// has passed the budget's floor: the window then ends at the last row it
    /// examined, which it names in [`OplogWindow::passed_through`], however
    /// few entries it kept (ADR-194).
    ///
    /// **Every row examined counts**, kept, withheld or passed over: a walk
    /// costs what it reads, and passing over what a peer holds is where one
    /// spent 2 GB of reads on nothing (round 0430). The budget is checked
    /// after a row is examined, never before, and only once the row's stamp
    /// is past `floor`, so a budgeted walk always gets past where it began
    /// and the next one starts further on.
    pub fn read_oplog_budgeted(
        &self,
        from: Hlc,
        limit: usize,
        scope: WalkScope,
        skip: impl Fn(&Stamp) -> bool,
        keep: impl Fn(&OplogEntry) -> bool,
        budget: Option<(ExamineBudget, Hlc)>,
    ) -> Result<OplogWindow> {
        let txn = self.db().begin_read()?;
        self.read_oplog_linear_in(&txn, from, limit, scope, skip, keep, budget)
    }

    /// [`Self::read_oplog_budgeted`] in a read transaction the caller holds:
    /// one linear walk of `OPLOG`, every row's key decoded, a body read only
    /// for a row the skip does not name.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_oplog_linear_in(
        &self,
        txn: &redb::ReadTransaction,
        from: Hlc,
        room: impl Into<WindowRoom>,
        scope: WalkScope,
        skip: impl Fn(&Stamp) -> bool,
        keep: impl Fn(&OplogEntry) -> bool,
        budget: Option<(ExamineBudget, Hlc)>,
    ) -> Result<OplogWindow> {
        let decode = codec::decode_oplog_entry;
        let keep = |entry: &mut OplogEntry| keep(entry);
        self.read_oplog_linear_decoding(txn, (from, room.into(), scope), skip, keep, budget, decode)
    }

    /// [`Self::read_oplog_linear_in`] with the function that makes an entry of a row: [`codec::decode_oplog_entry`], or
    /// [`codec::decode_oplog_entry_body`] for a reader of no merge state. `keep` may take out of an entry what its reader
    /// has no use for.
    pub(crate) fn read_oplog_linear_decoding(
        &self,
        txn: &redb::ReadTransaction,
        (from, room, scope): (Hlc, WindowRoom, WalkScope),
        skip: impl Fn(&Stamp) -> bool,
        keep: impl Fn(&mut OplogEntry) -> bool,
        budget: Option<(ExamineBudget, Hlc)>,
        decode: fn(&[u8], &[u8]) -> Result<OplogEntry>,
    ) -> Result<OplogWindow> {
        let oplog = open_walk_table(txn, tables::OPLOG, self.walk(scope))?;
        let lower = codec::oplog_key_lower_bound(from);

        // Exhausted until something stops the scan short: an empty range is the
        // end of the oplog as much as a range that runs out is.
        let mut window = OplogWindow { exhausted: true, ..OplogWindow::default() };
        let mut held = 0;
        let mut examined = 0u64;
        let mut first_row: Option<std::time::Instant> = None;
        for entry in oplog.range(lower.as_slice()..)? {
            let (key, value) = entry?;
            let stamp = codec::decode_oplog_key(key.value())?;
            let started = *first_row.get_or_insert_with(std::time::Instant::now);
            examined += 1;
            if skip(&stamp) {
                window.scanned_to = stamp.hlc;
            } else {
                let mut entry = decode(key.value(), value.value())?;
                // Every entry the scan *examines* moves the window's end, kept or
                // not: the peer has read past it either way, and a stamp it will
                // never ship must not be able to hold the window open.
                window.scanned_to = entry.stamp.hlc;
                if keep(&mut entry) {
                    held += bytes_of(&entry);
                    window.entries.push(entry);
                    if room.is_full(from, &window, held) {
                        window.exhausted = false;
                        break;
                    }
                }
            }
            if let Some((budget, floor)) = budget
                && stamp.hlc > floor
                && budget.spent(examined, started.elapsed())
            {
                window.exhausted = false;
                window.passed_through = Some(stamp);
                break;
            }
        }
        Ok(window)
    }

    /// The same window as [`Self::read_oplog_linear_in`], read from the keys of
    /// `OPLOG_ARRIVAL_SEQ`, which hold the same stamps in the same order in
    /// pages about twenty times denser: a body is read from `OPLOG` only for a
    /// row the skip does not name. **`None` means the two tables disagreed**,
    /// and says which way, for the caller to walk linearly instead.
    ///
    /// **Why the rest is unchanged.** The loop body is the linear one with the
    /// row source swapped: the same `skip` on the key, the same `keep` on the
    /// decoded entry *before* a row counts towards `limit` (ADR-126), the same
    /// `scanned_to` after every examined row, the same budget check after it
    /// with the caller's floor, and the same `examined` count, so a row-budget
    /// window ends at the same row in both. Point reads of bodies are inside the
    /// timed loop, so they count towards the time budget; the stop is checked
    /// by the key iterator before every row, so it is honoured between them.
    /// The merge states that rows leave out are built inside it too, in parts
    /// ([`STATES_AT_ONCE`]): all but the last part count towards the budget, and
    /// a row whose state does not come to its hash is an error of the walk.
    ///
    /// **The guard.** In this transaction the two tables must hold the same
    /// number of rows (each table's count is in its header: no page is read),
    /// and every key of a row not skipped must have a body. A short
    /// `OPLOG_ARRIVAL_SEQ` fails the first; a dangling key fails the second. The
    /// pair it cannot see, a row missing from the index made up by a dangling
    /// key that is skipped or lies beyond the window, is one no live build
    /// writes (every writer maintains both in one transaction and the open
    /// repairs a short stamp half, `rebuild_arrival_index_if_stale`); ADR-197
    /// states the residual.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_oplog_by_arrival_keys_in(
        &self,
        txn: &redb::ReadTransaction,
        from: Hlc,
        room: impl Into<WindowRoom>,
        scope: WalkScope,
        skip: impl Fn(&Stamp) -> bool,
        keep: impl Fn(&OplogEntry) -> bool,
        budget: Option<(ExamineBudget, Hlc)>,
    ) -> Result<std::result::Result<OplogWindow, KeyWalkFallback>> {
        let oplog = open_walk_table(txn, tables::OPLOG, self.walk(scope))?;
        let by_stamp = open_walk_table(txn, tables::OPLOG_ARRIVAL_SEQ, self.walk(scope))?;
        if by_stamp.len()? != oplog.len()? {
            return Ok(Err(KeyWalkFallback::Length));
        }
        let lower = codec::oplog_key_lower_bound(from);

        let room = room.into();
        let mut held = 0;
        let mut window = OplogWindow { exhausted: true, ..OplogWindow::default() };
        // The entries whose rows leave out the merge state, by their place in the window, and the bytes of their bodies.
        let (mut left_out, mut bytes) = (Vec::new(), 0);
        let mut examined = 0u64;
        let mut first_row: Option<std::time::Instant> = None;
        for row in by_stamp.range(lower.as_slice()..)? {
            let (key, _) = row?;
            let stamp = codec::decode_oplog_key(key.value())?;
            let started = *first_row.get_or_insert_with(std::time::Instant::now);
            examined += 1;
            if skip(&stamp) {
                window.scanned_to = stamp.hlc;
            } else {
                let Some(body) = oplog.get(key.value())? else {
                    return Ok(Err(KeyWalkFallback::MissingBody));
                };
                let (entry, state) =
                    codec::decode_oplog_entry_leaving_out(key.value(), body.value())?;
                window.scanned_to = entry.stamp.hlc;
                if keep(&entry) {
                    if let Some(hash) = state {
                        left_out.push((window.entries.len(), hash));
                        bytes += entry.body.as_ref().map_or(0, Vec::len);
                    }
                    held += bytes_of(&entry);
                    window.entries.push(entry);
                    if bytes >= STATES_AT_ONCE {
                        held += build_the_states(&mut window.entries, &mut left_out)?;
                        bytes = 0;
                    }
                    if room.is_full(from, &window, held) {
                        window.exhausted = false;
                        break;
                    }
                }
            }
            if let Some((budget, floor)) = budget
                && stamp.hlc > floor
                && budget.spent(examined, started.elapsed())
            {
                window.exhausted = false;
                window.passed_through = Some(stamp);
                break;
            }
        }
        build_the_states(&mut window.entries, &mut left_out)?;
        Ok(Ok(window))
    }
}

/// How many bytes of bodies a key walk reads before it builds the merge states that their rows leave out. A full window of
/// small documents is built at once, on several threads. Of large ones, whose states take longest, few are: the walk asks its
/// budget and the stop again after each part, and what it builds after the last one is no more than a part.
const STATES_AT_ONCE: usize = 1 << 20;

/// Build the merge states that the rows of these entries leave out ([`codec::state_left_out`]), and forget them. The bytes
/// of these states.
fn build_the_states(
    entries: &mut [OplogEntry],
    left_out: &mut Vec<(usize, [u8; 16])>,
) -> Result<usize> {
    #[cfg(test)]
    BUILT_AT_ONCE.with(|built| {
        let bytes = left_out.iter().map(|(nth, _)| entries[*nth].body.as_ref().map_or(0, Vec::len));
        built.borrow_mut().push(bytes.collect());
    });
    let states = crate::side_by_side::each(left_out, |(nth, hash)| {
        codec::state_left_out(&entries[*nth], hash)
    });
    let mut bytes = 0;
    for ((nth, _), state) in left_out.drain(..).zip(states) {
        let state = state?;
        bytes += state.len();
        entries[nth].meta = Some(state);
    }
    Ok(bytes)
}

#[cfg(test)]
thread_local! {
    /// The lengths of the bodies whose states were built together, for each time any were.
    pub(crate) static BUILT_AT_ONCE: std::cell::RefCell<Vec<Vec<usize>>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Why a key walk of `OPLOG_ARRIVAL_SEQ` gave up for a linear walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyWalkFallback {
    /// The two tables held a different number of rows.
    Length,
    /// A key of a row that was not skipped had no body in `OPLOG`.
    MissingBody,
    /// The walk failed for a reason other than the stop, an error reading the
    /// index or a key of it that does not decode among them. That is not the
    /// serve's failure while the oplog can be read directly, so the caller
    /// answers from the oplog, and if the oplog fails the same way, that is the
    /// error.
    Index,
}

/// Where a window is full: at so many entries, or with the entry with which their documents and merge states come to so
/// many bytes. It holds one entry at the least, however large that is, and one two stamps past where it began.
#[derive(Clone, Copy, Debug)]
pub struct WindowRoom {
    pub entries: usize,
    pub bytes: usize,
}

impl From<usize> for WindowRoom {
    fn from(entries: usize) -> Self {
        Self { entries, bytes: usize::MAX }
    }
}

impl WindowRoom {
    /// Whether a window that began at `from` ends with the last entry it was given, with `held` bytes in it.
    ///
    /// The bytes end it only above the stamp after `from`, the floor that the budget of a serve walk has (ADR-194), and
    /// for the same reason. The end raises its reader's place for each member that sorts after the member of the last
    /// entry only to the stamp before it ([`crate::coverage_up_to`]). One stamp above `from` that is `from` itself, where
    /// the next window would begin again, with the same entries.
    fn is_full(self, from: Hlc, window: &OplogWindow, held: usize) -> bool {
        window.entries.len() >= self.entries
            || (held >= self.bytes && window.scanned_to > from.successor())
    }
}

/// What an entry of a window holds beside its key.
fn bytes_of(entry: &OplogEntry) -> usize {
    [&entry.body, &entry.meta].into_iter().flatten().map(Vec::len).sum()
}

/// One window of the oplog, read from a starting stamp: what the caller keeps,
/// how far the scan reached, and whether it ran out of oplog or out of budget.
///
/// The last two are facts the *reading* side knows exactly and the receiving
/// side used to guess at from the number of entries that arrived. See
/// [`crate::sync::coverage_up_to`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OplogWindow {
    /// The entries the predicate retained, in stamp order.
    pub entries: Vec<OplogEntry>,
    /// The stamp of the last entry the scan examined — retained or skipped —
    /// or `Hlc::ZERO` when it examined none.
    pub scanned_to: Hlc,
    /// Whether the scan reached the end of the oplog rather than stopping
    /// because the window was full ([`WindowRoom`]).
    pub exhausted: bool,
    /// The full stamp of the last row the scan examined, when its
    /// [`ExamineBudget`] ended it: every row from where it began through this
    /// one was kept, withheld, or passed over (ADR-194). `None` for a window
    /// that filled or reached the end.
    pub passed_through: Option<Stamp>,
}

/// Result of [`Engine::entries_after_arrival_bounded`].
#[derive(Clone, Debug, Default)]
pub struct ArrivalWindow {
    /// Kept `(arrival_seq, entry)` pairs in arrival order.
    pub entries: Vec<(u64, OplogEntry)>,
    /// Whether the scan reached the tail of `OPLOG_ARRIVAL` rather than stopping
    /// at `limit` or `budget`.
    pub exhausted: bool,
}

/// How much of the oplog one served window may examine before it ends
/// (ADR-194): whichever of the two runs out first. Every row examined
/// counts, kept or passed over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExamineBudget {
    /// From the walk's first row.
    pub time: std::time::Duration,
    pub rows: u64,
}

impl ExamineBudget {
    /// The time a window served to a peer that asked for a partial one may
    /// take: well inside a sync round's thirty seconds and inside the ten seconds
    /// of silence its reply may have (ADR-177's addendum), and about two pulls
    /// per five-second tick (ADR-157).
    pub const SERVE_TIME: std::time::Duration = std::time::Duration::from_secs(2);
    /// And the rows, 64 batches' worth: what bounds a warm walk, which reads
    /// fast enough that the time would let it churn the page cache.
    pub const SERVE_ROWS: u64 = 65_536;

    /// The budget a window served to a peer gets: [`Self::SERVE_TIME`] and
    /// [`Self::SERVE_ROWS`], or what `KIMMY_TEST_SERVE_WALK_MS` and
    /// `KIMMY_TEST_SERVE_WALK_ROWS` set ([`set_test_serve_walk_budget`]).
    pub fn serve() -> Self {
        use std::sync::atomic::Ordering;
        let rows = match TEST_SERVE_WALK_ROWS.load(Ordering::Relaxed) {
            0 => Self::SERVE_ROWS,
            rows => rows,
        };
        let time = match TEST_SERVE_WALK_MS.load(Ordering::Relaxed) {
            u64::MAX => Self::SERVE_TIME,
            ms => std::time::Duration::from_millis(ms),
        };
        Self { time, rows }
    }

    /// A budget of `time` alone, for a walk that no row count should end.
    pub fn time(time: std::time::Duration) -> Self {
        Self { time, rows: u64::MAX }
    }

    fn spent(&self, examined: u64, elapsed: std::time::Duration) -> bool {
        examined >= self.rows || elapsed >= self.time
    }

    /// [`Self::spent`], for another walk that budgets the way a served one does
    /// (the violations table's backfill, ADR-200).
    pub(crate) fn spent_after(&self, examined: u64, elapsed: std::time::Duration) -> bool {
        self.spent(examined, elapsed)
    }
}

/// `KIMMY_TEST_SERVE_WALK_ROWS`: [`ExamineBudget::serve`]'s rows, 0 for the
/// default.
static TEST_SERVE_WALK_ROWS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// `KIMMY_TEST_SERVE_WALK_MS`: its time, `u64::MAX` for the default.
static TEST_SERVE_WALK_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);

/// `KIMMY_TEST_SERVE_WALK_PATH=linear`: every served window is read by the
/// linear walk, whatever the requester holds, so one binary can be timed on
/// both paths.
static TEST_SERVE_WALK_LINEAR: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Force the linear walk for every served window, for the whole process. In
/// the shipped binary, like the switches above; the daemon logs it when set.
pub fn set_test_serve_walk_linear(linear: bool) {
    TEST_SERVE_WALK_LINEAR.store(linear, std::sync::atomic::Ordering::Relaxed);
}

/// Whether [`set_test_serve_walk_linear`] is in force.
pub(crate) fn serve_walk_forced_linear() -> bool {
    TEST_SERVE_WALK_LINEAR.load(std::sync::atomic::Ordering::Relaxed)
}

/// Set what [`ExamineBudget::serve`] gives, for the whole process: `rows`
/// and `ms`, each `None` for its default. In the shipped binary, like
/// `KIMMY_TEST_WALK_ROW_MS`, so that a test of a real node can make a served
/// walk end within a known number of rows; the daemon logs it when set.
pub fn set_test_serve_walk_budget(rows: Option<u64>, ms: Option<u64>) {
    use std::sync::atomic::Ordering;
    TEST_SERVE_WALK_ROWS.store(rows.unwrap_or(0), Ordering::Relaxed);
    TEST_SERVE_WALK_MS.store(ms.unwrap_or(u64::MAX), Ordering::Relaxed);
}

/// Where a stream starts, as [`Engine::watch`]'s resolve found it.
struct Resolved {
    opened: Opened,
    /// The arrival position of the first entry the stream reads, after the
    /// incarnation's clamp.
    start: u64,
    /// See `ChangeStream::incarnation_floor`.
    incarnation_floor: Option<(CollectionId, Stamp)>,
    /// See `ChangeStream::floor_in_force`.
    floor_in_force: Option<Hlc>,
    /// See `ChangeStream::passes_drops_below`.
    passes_drops_below: Option<Hlc>,
    /// See `ChangeStream::chain`.
    chain: Option<Chain>,
    /// The next arrival position the resume's one read found, for every resume.
    one_read_at: Option<u64>,
    /// See `ChangeStream::bound_at`.
    bound_at: Option<Stamp>,
}

/// What a stream's resolve of where it starts did, for [`report_resolve`].
struct Walked {
    /// Which of the resolve's paths the open took.
    kind: &'static str,
    /// Walks of the arrival index, and the rows of the index they examined
    /// between them, in arrival order and in stamp order alike.
    walks: u32,
    rows: u64,
    /// State marks a seek read to find its bound.
    held_rows: u64,
    /// Which of [`Engine::first_arrival_beyond`]'s two answered, if it ran.
    found_by: &'static str,
}

impl Default for Walked {
    fn default() -> Self {
        Self { kind: "unresolved", walks: 0, rows: 0, held_rows: 0, found_by: "" }
    }
}

/// [`Engine::first_arrival_beyond`] in arrival order: the first entry above
/// the vector, one row per step.
struct Walk<'t> {
    rows: Rows<'t, redb::Range<'t, u64, &'static [u8]>>,
    delivered: &'t VersionVector,
}

impl<'t> Walk<'t> {
    fn new(
        arrival: &'t WalkTable<'t, redb::ReadOnlyTable<u64, &'static [u8]>>,
        delivered: &'t VersionVector,
    ) -> Result<Self> {
        Ok(Self { rows: arrival.iter()?, delivered })
    }

    /// `Some` once finished: the position found, or `None` for no entry
    /// above the vector.
    fn step(&mut self, walked: &mut Walked) -> Result<Option<Option<u64>>> {
        let Some(row) = self.rows.next() else { return Ok(Some(None)) };
        let (seq, key) = row?;
        walked.rows += 1;
        let stamp = codec::decode_oplog_key(key.value())?;
        Ok((stamp.hlc > self.delivered.get(stamp.origin())).then_some(Some(seq.value())))
    }
}

/// [`Engine::first_arrival_beyond`] in stamp order, one row per step.
///
/// The answer is the lowest arrival position over the **candidates**, the
/// entries with `hlc > v[origin]`. `OPLOG_ARRIVAL_SEQ` holds the same entries
/// as `OPLOG_ARRIVAL`, keyed by stamp (`hlc ‖ node`), so every candidate lies
/// at or above the key of `L`, the lowest `v[o]` over the origins that can
/// have one, and the seek reads only from there.
///
/// Which origins can have one rests on invariant **I** (ADR-173's addendum of
/// 2026-09-26): every entry in the oplog is at or below `OPLOG_VERSIONS` for
/// its origin, or its key is in `OPLOG_HELD`. So a candidate's origin `o` has
/// `V[o] > v[o]`, or the candidate is a held mark above `v[o]`. Those
/// origins are the **active** ones. When there are none, no entry is above
/// the vector and the seek answers without reading the index. It has read the
/// H marks to know that, and the race has let the walk take one row of the
/// index per mark meanwhile, so a caught-up resume reads at most about 2·H
/// rows, and nothing with no marks. When the marks outnumber the index, the
/// walk reaches the end of the index first and answers the same position.
///
/// A `V` that overstates what the oplog holds, or a mark left on no entry,
/// only adds origins, which costs rows and never changes the answer.
struct Seek<'t> {
    by_stamp: &'t WalkTable<'t, redb::ReadOnlyTable<&'static [u8], u64>>,
    servable: &'t VersionVector,
    delivered: &'t VersionVector,
    phase: SeekPhase<'t>,
    /// The bound so far: the lowest `v[o]` over the active origins found.
    bound: Option<Hlc>,
    /// The lowest candidate position seen by the range.
    best: Option<u64>,
}

enum SeekPhase<'t> {
    /// Reading the state marks, for the active origins among them.
    Held(Rows<'t, redb::Range<'t, &'static [u8], ()>>),
    /// Reading the candidates' range.
    Range(Rows<'t, redb::Range<'t, &'static [u8], u64>>),
}

impl<'t> Seek<'t> {
    fn new(
        by_stamp: &'t WalkTable<'t, redb::ReadOnlyTable<&'static [u8], u64>>,
        held: &'t WalkTable<'t, redb::ReadOnlyTable<&'static [u8], ()>>,
        servable: &'t VersionVector,
        delivered: &'t VersionVector,
    ) -> Result<Self> {
        Ok(Self {
            by_stamp,
            servable,
            delivered,
            phase: SeekPhase::Held(held.iter()?),
            bound: None,
            best: None,
        })
    }

    fn lower(&mut self, v: Hlc) {
        self.bound = Some(self.bound.map_or(v, |b| b.min(v)));
    }

    /// `Some` once finished: the position found, or `None` for no entry
    /// above the vector. Reads at most one row per step.
    fn step(&mut self, walked: &mut Walked) -> Result<Option<Option<u64>>> {
        match &mut self.phase {
            SeekPhase::Held(marks) => {
                if let Some(row) = marks.next() {
                    let (key, _) = row?;
                    walked.held_rows += 1;
                    match codec::decode_oplog_key(key.value()) {
                        Ok(stamp) => {
                            let v = self.delivered.get(stamp.origin());
                            if stamp.hlc > v {
                                self.lower(v);
                            }
                        }
                        // A mark that does not decode names no origin to rule
                        // out, and refusing every resume from another member's
                        // token over it would be worse than the cost: the bound
                        // drops to the start of the range, and the race keeps
                        // the resume at the walk's price. Such keys are kept
                        // on purpose (`release_held_under`).
                        Err(_) => self.lower(Hlc::ZERO), // not a row: a mark's key.
                    }
                    return Ok(None);
                }
                for (origin, servable) in self.servable.iter() {
                    let v = self.delivered.get(origin);
                    if servable > v {
                        self.lower(v);
                    }
                }
                let Some(bound) = self.bound else { return Ok(Some(None)) };
                let lower = codec::oplog_key_lower_bound(bound);
                self.phase = SeekPhase::Range(self.by_stamp.range(lower.as_slice()..)?);
                Ok(None)
            }
            SeekPhase::Range(rows) => {
                let Some(row) = rows.next() else { return Ok(Some(self.best)) };
                let (key, seq) = row?;
                walked.rows += 1;
                let stamp = codec::decode_oplog_key(key.value())?;
                if stamp.hlc > self.delivered.get(stamp.origin()) {
                    let seq = seq.value();
                    self.best = Some(self.best.map_or(seq, |b| b.min(seq)));
                }
                Ok(None)
            }
        }
    }
}

/// A resolve this long is logged at `info`.
const SLOW_RESOLVE: std::time::Duration = std::time::Duration::from_secs(1);
/// And this long at `warn`: a client waiting on its upgrade may have given up.
const STALLED_RESOLVE: std::time::Duration = std::time::Duration::from_secs(10);

/// Log a resolve that took long enough for a client to notice.
///
/// Until the resolve ends, a client that asked for an upgrade sees nothing at
/// all, and one that gives up leaves no trace on the member but one long
/// request in the duration histogram. So the line is written here, where what
/// the resolve did is known. The held-mark count is read only for a line that
/// is written.
fn report_resolve(
    engine: &Engine,
    elapsed: std::time::Duration,
    scope: &WatchScope,
    walked: &Walked,
    resolved: bool,
) {
    if elapsed < SLOW_RESOLVE {
        return;
    }
    let scope = match scope {
        WatchScope::Cluster => "cluster".to_string(),
        WatchScope::Database(db) => format!("database {db}"),
        WatchScope::Collection(id) => format!("collection {id}"),
        WatchScope::CollectionWithVectors { collection, shadow } => {
            format!("collection {collection} (vectors {shadow})")
        }
    };
    let held = engine.held_marks().ok();
    let elapsed_ms = elapsed.as_millis() as u64;
    if elapsed < STALLED_RESOLVE {
        info!(
            elapsed_ms,
            token_kind = walked.kind,
            scope,
            walks = walked.walks,
            rows_examined = walked.rows,
            held_rows = walked.held_rows,
            found_by = walked.found_by,
            held = ?held,
            resolved,
            "a change stream was slow to find where it starts"
        );
    } else {
        warn!(
            elapsed_ms,
            token_kind = walked.kind,
            scope,
            walks = walked.walks,
            rows_examined = walked.rows,
            held_rows = walked.held_rows,
            found_by = walked.found_by,
            held = ?held,
            resolved,
            "a change stream took over 10 s to find where it starts; a client waiting on its \
             upgrade may have given up"
        );
    }
}

/// What ended a stream's wait.
enum Woken {
    /// A mark rose: read again. `true` where the channel closed.
    Marked(bool),
    Published(std::result::Result<(), broadcast::error::RecvError>),
    Buried(
        std::result::Result<Arc<crate::database_tombstone::Buried>, broadcast::error::RecvError>,
    ),
}

/// The database and the logical name a collection stream on `name` is told `outReplaced` events of: a stage's or a recreation's physical
/// name is the name it was made for. A vector shadow (`<name>.__vectors`) is a collection of its own that a stream can be opened on, and
/// it is no collection a lost write was addressed to: it hears none, as it hears none of its base's document events.
pub(crate) fn told_name_of(db: String, name: &str) -> Option<(String, String)> {
    if kimmy_core::summary_meta::is_any_shadow(name) {
        return None;
    }
    let logical = kimmy_core::swap::logical_of_stage(name)
        .or_else(|| kimmy_core::logical_of_recreation(name))
        .unwrap_or(name);
    Some((db, logical.to_owned()))
}

/// The turns to read. A stream that has caught up has something to read when a client writes, and that is little: it
/// does not stand behind those that read all of the log.
#[derive(Debug)]
pub(crate) struct StreamTurns {
    behind: Arc<Semaphore>,
    caught_up: Arc<Semaphore>,
}

/// A place in the line for a turn.
type WaitForTurn =
    std::pin::Pin<Box<dyn Future<Output = Option<OwnedSemaphorePermit>> + Send + Sync>>;

/// The turn of a stream whose reader works on each event before it asks for the next ([`ChangeStream::keep_turns`]).
///
/// The read of a batch costs a task its place in the runtime, and until it waits for something the task goes on beside the
/// others: it reads what the event shows, and makes a text of it. Of large documents that is some megabytes for each stream,
/// so the turn to read lasts as long as this does, and no longer: a stream whose client does not read has none.
#[derive(Clone, Debug, Default)]
pub struct Turn(Arc<parking_lot::Mutex<Option<OwnedSemaphorePermit>>>);

impl Turn {
    /// Do `work`, which reads the stream and sends its events, and leave the turn to others whenever it waits, whatever for.
    pub async fn during<W: Future>(self, work: W) -> W::Output {
        let mut work = std::pin::pin!(work);
        std::future::poll_fn(|cx| {
            let polled = work.as_mut().poll(cx);
            if polled.is_pending() {
                self.leave();
            }
            polled
        })
        .await
    }

    fn leave(&self) {
        drop(self.0.lock().take());
    }
}

/// A gap-free stream of changes.
pub struct ChangeStream {
    /// Where the turn of the last read is kept, for a reader that says when it is over. Otherwise it ends with the read.
    turn: Option<Turn>,
    /// The place of such a reader's stream in the line, which it keeps when a call to [`Self::next`] is abandoned.
    in_line: Option<WaitForTurn>,
    /// Whether the last read came to the end of the log, or the stream was opened there.
    caught_up: bool,
    /// Told of each publication, and of nothing that is in it (see [`Self::next`]).
    rx: broadcast::Receiver<()>,
    /// For a stream of one collection: the notices of collections buried with no
    /// entry to say so (ADR-229). A notice naming the collection ends the stream
    /// as the entry of a drop would.
    buried: Option<(CollectionId, broadcast::Receiver<Arc<crate::database_tombstone::Buried>>)>,
    scope: WatchScope,
    /// Arrival position the next replay batch starts at, or `None` once replay
    /// is exhausted.
    next_replay_from: Option<u64>,
    /// The earliest position this stream may ever rewind to. A stream that
    /// deliberately started late must not be rewound into history it skipped.
    resume_floor: u64,
    /// The batch being handed out, each entry with its arrival position.
    replay: std::vec::IntoIter<(u64, OplogEntry)>,
    /// The last stamp handed to the caller, which is what a resume token names.
    last_delivered: Option<Stamp>,
    /// The retention pass this stream is judged after (fault 18): a pass after it that removed a position at or
    /// ahead of the next one it reads ends it (`ConsumerLagged`).
    chain_pass: u64,
    /// The present pass read in the transaction of the batch now being handed out: the pass every token of its
    /// entries carries, and never one read later (a pass between the read and the token was judged by nobody).
    batch_pass: u64,
    /// `batch_pass` as it was when `last_delivered` was handed out, for [`Self::resume_token`].
    last_delivered_pass: u64,
    /// The newest entry this stream passed over without delivering (filtered out by `accept`
    /// without ending the stream) since the last delivered event or taken checkpoint, along with
    /// the `batch_pass` it was read in. Tracked only for the cluster `WakeUp` reader
    /// (`embedding_worker`) so long runs of filtered-out entries still advance its persisted
    /// consumer position past oplog retention without changing [`Self::resume_token`].
    last_filtered: Option<(Stamp, u64)>,
    /// The last entry of the batch now being handed out, where it was passed over for the feature read for.
    passed: Option<Stamp>,
    /// [`Concerning::ceased`], kept between reads.
    ceased: Option<u64>,
    /// Until when [`UNUSED_REST`] keeps the stream from reading.
    rests_until: Option<tokio::time::Instant>,
    /// This member, which issues every token the stream hands out.
    issuer: Origin,
    /// Per origin, a stamp at or below which this stream has taken every entry
    /// this member holds: delivered it, or passed over it. Every token carries
    /// it (ADR-173).
    ///
    /// It moves only when the stream has taken everything up to the end of the
    /// arrival index as some read found it, and then to the witnessed vector
    /// that read saw. Until then it holds what the stream opened with, which
    /// is lower than it could be and never higher.
    delivered: VersionVector,
    /// The witnessed vector of the last read that reached the tail, waiting
    /// for the stream to take every entry that read returned.
    pending: Option<VersionVector>,
    /// Entries at or below this are never delivered: the token the stream
    /// resumed from says the client already has them.
    skip: Option<VersionVector>,
    /// `skip` came from another member's token (see [`Opened::foreign`]).
    foreign_resume: bool,
    /// On a resumed stream of the whole cluster, the arrival position from which `skip` passes over no document entry,
    /// of any merge policy (ADR-231): the stream's own start for a token this member issued, so none is passed over,
    /// and for another member's the next position as it was at the resume. A member's vector can claim an entry its
    /// log lacks, and the entry, brought later, takes a new place here that nothing else tells the stream's reader of.
    spares_documents_from: Option<u64>,
    /// Whether the batch being handed over was read from that position on.
    batch_spares_documents: bool,
    /// **S3** (plan 3.3), on a SHOWN stream resumed from a token: the arrival position from which the vector
    /// passes over no `field` document entry. For a token this member issued it is the stream's own start, so none is
    /// passed over; for another member's, the next position as it was read first at the resume.
    spares_field_documents_from: Option<u64>,
    /// Who reads the stream: a SHOWN stream's document events are made by S2's read; the WAKE-UP reader's are the
    /// entries' own.
    reader: Reader,
    /// The database and name of each collection an event was made for: derived with the id, so they do not change,
    /// and S2's read is then a point read of the row.
    named: HashMap<CollectionId, (String, String)>,
    /// For a collection stream: the database and the logical name of its collection (a stage's or a recreation's name is the name it
    /// was made for), read once, for the `outReplaced` events a name tells. `Some(None)`: a vector shadow, which hears none.
    watched_name: Option<Option<(String, String)>>,
    /// For a collection stream resumed from another member's token, the drop
    /// its incarnation began after: entries of the collection stamped at or
    /// before it belong to the previous one, and so does a creation in the
    /// drop's own `Hlc`.
    incarnation_floor: Option<(CollectionId, Stamp)>,
    /// For a collection stream on a life with a floor in force: every entry of the
    /// collection stamped at or below it, by `Hlc`, is passed over, with a token or
    /// without. Beside `incarnation_floor` and not in it: that one is a drop's whole
    /// stamp, and a floor has no node to build one from (a made-up node would lose the
    /// tie to every real one). Read at the open: a floor taken while the stream is open
    /// does not reach it.
    floor_in_force: Option<Hlc>,
    /// For a collection stream opened on a life that stands: a drop of the collection
    /// stamped below this is of a life before the one the stream follows, and is passed
    /// over (ADR-236). A member that ignores a drop because its own life is newer appends
    /// and serves it, so its peers hear the drop, and a stream on the life that stands
    /// would otherwise end at it. The life's `created` at the open, lowered to the token
    /// it resumed from and to every stamp it delivers but a creation's: a stream that has
    /// delivered a change at or before the drop holds history of the life the drop ended,
    /// and ends.
    passes_drops_below: Option<Hlc>,
    /// For a collection stream opened on the hidden physical its name answers from: the stamp of the event that made
    /// it so. Every entry stamped at or below it is passed over (the binding's clamp). Read at the open.
    bound_at: Option<Stamp>,
    /// For a database or cluster stream: what [`Engine::served_of`] said of each collection met, by id, read at the
    /// register generation `served_at`. Dropped as soon as the generation is found moved: valid across batches while
    /// the register is quiet, so a stream reads each collection once.
    served: HashMap<CollectionId, Served>,
    /// The `Engine::register_generation` `served` was read at, read before any of it.
    served_at: u64,
    finished: bool,
    /// The storage error that ended the stream, when a failed read did; `None` for a stream
    /// that has not ended or that ended for another reason.
    ended_by: Option<StorageError>,
    /// A collection stream's chain: its `opened`, the mark and `created` its open read (R2).
    chain: Option<Chain>,
    /// For a collection stream: the signal that a mark rose, which wakes it to read again (plan 1.5).
    marked: Option<broadcast::Receiver<()>>,
    /// **H** (N1), on a SHOWN stream: a vector at or above every write that shaped a document its client was
    /// shown, joined at each event by H-R. Every token carries it. `None` on the WAKE-UP reader's, whose tokens carry
    /// none.
    h: Option<VersionVector>,
    /// **N1-D** (plan 3.5.4), on a SHOWN stream resumed from any token, a single stamp's too: the arrival
    /// position its one read found. A `document` entry below it is judged by the record this member stores for its `_id`.
    judged_below: Option<u64>,
}

impl ChangeStream {
    /// Keep the turn of each read until the next one, for a reader that does all it does with this stream in
    /// [`Turn::during`].
    pub fn keep_turns(&mut self) -> Turn {
        self.turn.get_or_insert_default().clone()
    }

    /// The storage error that ended the stream, if a failed read did: what a caller that
    /// gets `None` from [`ChangeStream::next`] can say about why. `None` while the stream
    /// is open, and for a stream that ended with no read failing.
    pub fn ended_by(&self) -> Option<&StorageError> {
        self.ended_by.as_ref()
    }

    /// The next change, or `None` once the engine is dropped.
    ///
    /// Safe to abandon at each of its awaits, and to call again: every event is
    /// read from the arrival index, and at the wake-up channel, at the budget
    /// point before each replay read and in the wait for its turn to read, the
    /// last batch read has been handed over in full and where to read next is
    /// kept on the stream.
    /// An abandoned call costs a wake-up, which the next call makes up by
    /// reading the index again (see below).
    ///
    /// # Why the broadcast channel is only a wake-up
    ///
    /// Every entry delivered here is read from the arrival index. The channel
    /// carries none: it says that there may be more on disk. A stream whose
    /// client is slow does not come for what waits in it, and entries would be
    /// held there for as long, up to 1,024 of them with their documents.
    ///
    /// That is what makes ordering exact. Publication happens after the commit
    /// that assigned an arrival position, so two concurrent writers can publish
    /// in the opposite order from the one they committed in. A stream that
    /// trusted publication order would deliver those two events reversed, and a
    /// stream that de-duplicated by comparing stamps would drop the second one
    /// outright — which is exactly what a replicated entry looks like, since it
    /// carries an older stamp than the local tail.
    ///
    /// Reading from the index instead makes falling behind the channel buffer a
    /// non-event: the data is on disk either way, so a `Lagged` receiver is
    /// just a wake-up that arrived late.
    pub async fn next(&mut self, engine: &Engine) -> Option<ChangeEvent> {
        loop {
            // Nothing is passed over for a stream that is read for everything.
            if let Met::Event(event) = self.advance(engine, None, None).await? {
                return Some(event);
            }
        }
    }

    /// [`Self::next`] that does not wait at the end of the log: `Some(None)` says that everything up to there was handed
    /// over. That it takes long says no such thing: a stream that is behind waits for its turn to read.
    pub async fn next_or_end(&mut self, engine: &Engine) -> Option<Option<ChangeEvent>> {
        let mut at_end = false;
        loop {
            match self.advance(engine, None, Some(&mut at_end)).await {
                Some(Met::Event(event)) => return Some(Some(event)),
                Some(Met::Passed(_)) => {}
                None if at_end => return Some(None),
                None => return None,
            }
        }
    }

    /// [`Self::next`] for the worker of `feature`: only what can concern it, and where the stream has got to when
    /// entries that cannot were passed over. For a [`Reader::WakeUp`] stream of the whole cluster, read for one feature
    /// throughout.
    ///
    /// An entry of a collection that does not use the feature is passed over unread but for the head of its row, and
    /// while no collection uses it the stream moves to the end of the log at most once in [`UNUSED_REST`], with none of
    /// the entries looked at. A change of a collection's configuration is always handed over, unless it changed nothing
    /// here, where one made after it had already turned the feature off.
    ///
    /// Safe to abandon where [`Self::next`] is, and while it rests.
    pub async fn next_concerning(&mut self, engine: &Engine, feature: Feature) -> Option<Met> {
        self.advance(engine, Some(feature), None).await
    }

    /// The turn to read. A stream of one of the member's own workers takes none: there are as many of these as workers.
    async fn turn_to_read(&mut self, engine: &Engine) -> Option<OwnedSemaphorePermit> {
        if self.reader == Reader::WakeUp {
            return None;
        }
        let turns = engine.stream_turns();
        let turns = if self.caught_up { &turns.caught_up } else { &turns.behind };
        if self.in_line.is_none()
            && let Ok(turn) = Arc::clone(turns).try_acquire_owned()
        {
            return Some(turn);
        }
        // The semaphore is never closed.
        let turn = Arc::clone(turns).acquire_owned();
        if self.turn.is_none() {
            return turn.await.ok();
        }
        // Such a reader comes again at once, so a turn that comes meanwhile is not kept from the others.
        let turn = self.in_line.get_or_insert_with(|| Box::pin(async { turn.await.ok() })).await;
        self.in_line = None;
        turn
    }

    /// With `at_end` it does not wait at the end of the log: it says so there and returns `None`.
    async fn advance(
        &mut self,
        engine: &Engine,
        feature: Option<Feature>,
        at_end: Option<&mut bool>,
    ) -> Option<Met> {
        if self.finished {
            return None;
        }

        loop {
            // Phase 1: drain the batch already read.
            if let Some((position, entry)) = self.replay.next() {
                #[cfg(test)]
                shown_seam::before_the_read();
                if let Some(event) = self.accept(engine, position, Arc::new(entry)) {
                    return Some(Met::Event(event));
                }
                // S2's read failed: nothing of the entry is sent, and the stream ends.
                if self.finished {
                    return None;
                }
                continue;
            }

            // Every entry the last read returned has been taken, so what that
            // read's vector covers is behind the stream now.
            if let Some(witnessed) = self.pending.take() {
                self.delivered.merge(&witnessed);
            }
            if let Some(stamp) = self.passed.take() {
                self.last_filtered = Some((stamp, self.batch_pass));
                if let Some(token) = self.take_filtered_checkpoint() {
                    return Some(Met::Passed(token));
                }
            }
            if let Some(until) = self.rests_until {
                tokio::time::sleep_until(until).await;
                self.rests_until = None;
                // What the wake-ups of the meantime are of is found by the read below, as in phase 3.
                self.rx = self.rx.resubscribe();
            }

            let from = self.next_replay_from.unwrap_or(self.resume_floor);
            // One batch is wholly below the boundary, or wholly from it on.
            let until = self.spares_documents_from.filter(|boundary| from < *boundary);

            // Phase 2: read whatever has arrived since we last looked.
            //
            // The read first asks whether retention removed, in a pass after this stream's, a position at or ahead of
            // `from`: in its own transaction, so no pass can commit between that answer and the rows it reads (fault
            // 18). Such a stream is ended (`ConsumerLagged`) rather than read on past a gap. A removal behind it, or
            // one made before its pass, is none of its business: what it was owed there it was handed.
            //
            // One call can read batch after batch without awaiting: a stream
            // resumed from another member's token passes over every entry its
            // token covers, and a scoped stream over every entry out of scope.
            // So each read runs off the worker (ADR-153), and each counts
            // against the task's budget, so that a caller racing this against
            // its client in a `select!` sees the client go between batches.
            if let Some(kept) = &self.turn {
                kept.leave();
            }
            tokio::task::consume_budget().await;
            // One that waits for its turn holds no entry.
            let turn = self.turn_to_read(engine).await;
            let since = self.chain_pass;
            let mark_of = self.chain.as_ref().map(|chain| chain.row.clone());
            let concerning = feature.map(|feature| Concerning { feature, ceased: self.ceased });
            #[cfg(test)]
            replay_seam::READS.with(|reads| reads.set(reads.get() + 1));
            let read = crate::engine::blocking(|| {
                #[cfg(any(test, feature = "test-hooks"))]
                {
                    let hook = engine.replay_read_hook.lock().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                    if engine.fail_next_replay_read.swap(false, std::sync::atomic::Ordering::AcqRel)
                    {
                        return Err(StorageError::Corrupt("injected replay read failure".into()));
                    }
                }
                engine.read_arrival_batch_until(
                    from,
                    until,
                    REPLAY_BATCH,
                    since,
                    mark_of.as_ref().map(|(db, name)| (db.as_str(), name.as_str())),
                    concerning,
                )
            });
            match read {
                Ok(None) => {
                    self.finished = true;
                    return Some(Met::Event(ChangeEvent::Invalidate {
                        reason: InvalidateReason::ConsumerLagged,
                    }));
                }
                Ok(Some(ReplayRead {
                    entries: batch,
                    witnessed,
                    last,
                    passed,
                    unread,
                    ceased,
                    pass,
                    mark,
                })) => {
                    // **A mark that rose ends the stream before anything of this batch is handed over**:
                    // something changed what a read of the collection returns with no event of its own.
                    if let (Some(chain), Some(now)) = (&self.chain, mark)
                        && let Some(reason) = now.risen_over(&chain.mark)
                    {
                        self.finished = true;
                        return Some(Met::Event(ChangeEvent::Invalidate { reason }));
                    }
                    self.batch_pass = pass;
                    self.caught_up = witnessed.is_some();
                    // At the end of the log, with every change of a configuration up to there handed over.
                    if witnessed.is_some() {
                        self.ceased = Some(ceased);
                    }
                    if unread {
                        self.rests_until = Some(tokio::time::Instant::now() + UNUSED_REST);
                    }
                    // Past the last position the read reached, not past as
                    // many positions as it returned entries: a hole left by a
                    // rewind or by retention would otherwise put the next read
                    // back inside this one, and deliver its tail again.
                    if let Some(last) = last {
                        self.next_replay_from = Some(last + 1);
                    }
                    if !batch.is_empty() || passed.is_some() {
                        self.passed = passed;
                        self.batch_spares_documents =
                            self.spares_documents_from.is_some_and(|boundary| from >= boundary);
                        self.replay = batch.into_iter();
                        self.pending = witnessed;
                        if let Some(kept) = &self.turn {
                            *kept.0.lock() = turn;
                        }
                        continue;
                    }
                    // Nothing left below the boundary and more past it: read on, with nothing to wait for.
                    if witnessed.is_none() && until.is_some() && self.next_replay_from == until {
                        continue;
                    }
                    // Nothing past the stream's position: it has taken
                    // everything the vector covers already.
                    if let Some(witnessed) = witnessed {
                        self.delivered.merge(&witnessed);
                    }
                }
                Err(e) => {
                    debug!(error = %e, "oplog replay failed; ending stream");
                    self.finished = true;
                    self.ended_by = Some(e);
                    return None;
                }
            }

            // Phase 3: nothing new on disk. Wait to be told to look again, and leave the turn to others.
            drop(turn);
            self.next_replay_from.get_or_insert(from);
            if let Some(at_end) = at_end {
                *at_end = true;
                return None;
            }
            #[cfg(test)]
            wait_seam::entering();
            let closed = |marked: std::result::Result<(), broadcast::error::RecvError>| {
                matches!(marked, Err(broadcast::error::RecvError::Closed))
            };
            let woken = match (&mut self.buried, &mut self.marked) {
                (Some((_, buried)), Some(marked)) => tokio::select! {
                    woken = self.rx.recv() => Woken::Published(woken),
                    notice = buried.recv() => Woken::Buried(notice),
                    rose = marked.recv() => Woken::Marked(closed(rose)),
                },
                (Some((_, buried)), None) => tokio::select! {
                    woken = self.rx.recv() => Woken::Published(woken),
                    notice = buried.recv() => Woken::Buried(notice),
                },
                (None, _) => Woken::Published(self.rx.recv().await),
            };
            match woken {
                // A mark rose, or its signal lagged: read again, where the row is compared.
                Woken::Marked(closed) => {
                    if closed {
                        self.marked = None;
                    }
                }
                // The wake-ups that wait behind it are of the same read: it finds all that these are of, each having been
                // sent once its entries could be read. Left there, each would cost a read of its own, of a log already
                // read to the end.
                Woken::Published(Ok(_)) => {
                    for _ in 0..self.rx.len() {
                        if self.rx.try_recv().is_err() {
                            break;
                        }
                    }
                }
                Woken::Published(Err(broadcast::error::RecvError::Lagged(skipped))) => {
                    debug!(skipped, "wake-up channel lagged; re-reading from the arrival index");
                }
                Woken::Published(Err(broadcast::error::RecvError::Closed)) => {
                    self.finished = true;
                    return None;
                }
                // A collection buried with no entry (ADR-229, ADR-272). Ended here as the
                // entry of a drop ends it in `accept`, and for the same reason:
                // everything the client has is of a collection that is gone.
                Woken::Buried(Ok(notice)) => {
                    if let Some(cause) =
                        self.buried.as_ref().and_then(|(id, _)| notice.cause_of(*id))
                    {
                        self.finished = true;
                        let reason = match cause {
                            crate::BuryCause::BoundOut => InvalidateReason::CollectionReplaced,
                            crate::BuryCause::Drop
                            | crate::BuryCause::Doomed
                            | crate::BuryCause::Orphan => InvalidateReason::CollectionDropped,
                        };
                        return Some(Met::Event(ChangeEvent::Invalidate { reason }));
                    }
                }
                // Missed notices: which collections they named is unknown, so
                // the collection is looked for instead of trusted.
                Woken::Buried(Err(broadcast::error::RecvError::Lagged(_))) => {
                    #[cfg(test)]
                    lag_seam::BURIED_LAGGED.with(|lagged| lagged.set(lagged.get() + 1));
                    let id = self.buried.as_ref().map(|(id, _)| *id);
                    // **Absent, OR standing with another `created` than the open read** (plan 1.7): every
                    // write that moves a standing row's `created` sends a notice, so the stream missed one that
                    // concerned it.
                    let kept = self.chain.as_ref().map(|chain| chain.created);
                    let gone_reason = match id {
                        Some(id) => {
                            crate::engine::blocking(|| -> Result<Option<InvalidateReason>> {
                                // Flushed, as the answer below is: a notice missed was sent after its flush.
                                let found = engine.flushed_collection_by_id(id)?;
                                if found
                                    .is_none_or(|row| kept.is_some_and(|kept| kept != row.created))
                                {
                                    let reason = if engine.was_bound_out_by_replace(id)? {
                                        InvalidateReason::CollectionReplaced
                                    } else {
                                        InvalidateReason::CollectionDropped
                                    };
                                    Ok(Some(reason))
                                } else {
                                    Ok(None)
                                }
                            })
                            .ok()
                            .flatten()
                        }
                        None => None,
                    };
                    if let Some(reason) = gone_reason {
                        self.finished = true;
                        return Some(Met::Event(ChangeEvent::Invalidate { reason }));
                    }
                }
                Woken::Buried(Err(broadcast::error::RecvError::Closed)) => self.buried = None,
            }
        }
    }

    /// Record that `accept` passed over an entry cleanly (without ending the stream) on the
    /// cluster `WakeUp` reader, so [`Self::take_filtered_checkpoint`] can advance its stored
    /// consumer position past filtered-out entries.
    fn note_filtered(&mut self, stamp: Stamp) {
        if self.reader == Reader::WakeUp && matches!(self.scope, WatchScope::Cluster) {
            self.last_filtered = Some((stamp, self.batch_pass));
        }
    }

    /// Decide whether an entry should be delivered.
    ///
    /// Only scope filtering: arrival positions are consumed strictly in order
    /// and never revisited, so there is no overlap to de-duplicate.
    fn accept(
        &mut self,
        engine: &Engine,
        position: u64,
        entry: Arc<OplogEntry>,
    ) -> Option<ChangeEvent> {
        match self.in_scope(engine, &entry) {
            Ok(true) => {}
            Ok(false) => {
                self.note_filtered(entry.stamp);
                return None;
            }
            Err(e) => {
                debug!(error = %e, "the read of what a name answers from failed; ending stream");
                self.finished = true;
                self.ended_by = Some(e);
                return None;
            }
        }

        // Swap register entries (`BindCollection`, `AbandonStage`) are never yielded raw to any
        // stream: a bound-out collection stream ends with a single `CollectionReplaced`
        // invalidate from the burial notice.
        if matches!(entry.kind, OpKind::BindCollection | OpKind::AbandonStage) {
            self.note_filtered(entry.stamp);
            return None;
        }

        // A loss record is told to a client by the member that minted it, once: the entry of its OWN, appended in the transaction
        // in which the record entered its state (`conflictResolved`). A loss entry of another member's is that member's report, kept
        // here to be served onward; telling it too would repeat the own entry of a record that entered, and tell records that
        // were refused or parked here.
        if entry.kind.is_loss_record() && entry.stamp.node != engine.node_id() {
            self.note_filtered(entry.stamp);
            return None;
        }

        // The previous incarnation's history, older drops included. A creation is read by its `Hlc`: one in the drop's own `Hlc`
        // is of the life the drop ended, whichever of the two stamps sorts first (the tie is the drop's, ADR-236), and a member
        // serves it onward past the life that stands.
        if let Some((collection, floor)) = self.incarnation_floor
            && entry.collection == collection
            && (entry.stamp <= floor
                || (entry.kind == OpKind::CreateCollection && entry.stamp.hlc <= floor.hlc))
        {
            self.note_filtered(entry.stamp);
            return None;
        }

        // At or below the standing life's floor: of the life before it, whatever the
        // entry's node. Set for a collection stream alone, and `in_scope` has already
        // dropped every other collection's entry.
        if self.floor_in_force.is_some_and(|floor| entry.stamp.hlc <= floor) {
            self.note_filtered(entry.stamp);
            return None;
        }

        // At or below the event that made the watched hidden physical the one its name answers from: a collection
        // stream alone, like the floor above.
        if self.bound_at.is_some_and(|at| entry.stamp <= at) {
            self.note_filtered(entry.stamp);
            return None;
        }

        // The client already has it: the token this stream resumed from was
        // issued by a stream that had taken it. Before the drop check, so a
        // drop the issuing stream had already taken does not end this one.
        //
        // A local observation is never passed over. Each member reports a
        // merge's violation, or a document it filed unkeyed, under its own
        // stamp and peers never serve one another's, so the vector can cover
        // this member's report without the issuing member ever having held it
        // (ADR-173). Delivering it can only repeat a report of the same
        // event.
        //
        // Nor is an own loss entry when the token is another member's: that vector counts what the issuer's stream sent, and the
        // issuer sends only ITS OWN loss entries, so it can cover this member's stamps without the client ever having been told
        // this member's records. A token this member issued itself (`issued.by == origin`) skips them as it skips any entry.
        //
        // **S3** (plan 3.3): on a SHOWN stream, a `field` document entry at or after the resume's boundary is
        // not passed over by the vector either. Its event is what this member holds, so sending it can only bring the
        // client to the member's document; passing it over would leave the client behind a change it never saw here.
        let covered = self.skip.as_ref().is_some_and(|skip| {
            !(self.batch_spares_documents && entry.kind.is_document())
                && !entry.kind.is_local_observation()
                && !(self.foreign_resume && entry.kind.is_loss_record())
                && entry.stamp.hlc <= skip.get(entry.stamp.origin())
        });
        if covered && !self.spares_a_field_document(engine, position, &entry) {
            self.note_filtered(entry.stamp);
            return None;
        }

        // The collection this stream is watching has gone. Ending here rather
        // than at the edge that renders events, because *this* is where
        // `finished` lives: a consumer of `Engine::watch` that is not the HTTP
        // layer would otherwise keep a stream it believes is live.
        //
        // Scoped deliberately. A `Cluster` or `Database` stream sees drops of
        // collections it is not defined by, and ending those would take the
        // embedding worker down with the first dropped collection.
        if entry.kind == OpKind::DropCollection
            && self.scope.primary_collection() == Some(entry.collection)
        {
            // A relayed drop of a life before the one this stream follows.
            if self.passes_drops_below.is_some_and(|below| entry.stamp.hlc < below) {
                self.note_filtered(entry.stamp);
                return None;
            }
            self.finished = true;
            return Some(ChangeEvent::Invalidate { reason: InvalidateReason::CollectionDropped });
        }

        // **What the event shows** (S2): on a SHOWN stream, a document entry's event is made from one read of
        // what this member holds, now. No document is made for the WAKE-UP reader, which takes what it needs from the
        // entry: it meets every write of the member, most of them of collections it has nothing to do for.
        let (shown, oldest, term, report) = match (self.reader, entry.kind.is_document()) {
            // **A `conflictResolved` is a shown image**: its winner is read here, in the event's one
            // read, with the mark it is judged by and the term it adds to H.
            (Reader::Shown, false) if entry.kind.is_loss_record() => {
                let named = self.named.get(&entry.collection).cloned();
                let kept = self.chain.as_ref().map(|chain| chain.mark);
                match engine.told_report(&entry, named.as_ref(), kept.as_ref()) {
                    Ok((told, found)) => {
                        if let Some(found) = found {
                            self.named.insert(entry.collection, found);
                        }
                        match told {
                            ToldReport::Reported(report, term) => (None, None, term, Some(report)),
                            ToldReport::Unreadable => (None, None, None, None),
                            ToldReport::Ended(reason) => {
                                self.finished = true;
                                return Some(ChangeEvent::Invalidate { reason });
                            }
                        }
                    }
                    Err(e) => {
                        debug!(error = %e, "the read of a report for its event failed; ending stream");
                        self.finished = true;
                        self.ended_by = Some(e);
                        return None;
                    }
                }
            }
            (_, false) => (None, None, None, None),
            (Reader::WakeUp, true) => (Shown::bare(&entry), None, None, None),
            (Reader::Shown, true) => {
                let named = self.named.get(&entry.collection).cloned();
                let kept = if self.scope.is_shadow(entry.collection) {
                    None
                } else {
                    self.chain.as_ref().map(|chain| chain.mark)
                };
                let judged = self.judged_below.is_some_and(|boundary| position < boundary);
                match engine.told(&entry, named.as_ref(), kept.as_ref(), judged) {
                    Ok((told, found)) => {
                        if let Some(found) = found {
                            self.named.insert(entry.collection, found);
                        }
                        match told {
                            Told::Shown(shown, oldest, term) => (shown, oldest, term, None),
                            Told::PassedOver => return None,
                            Told::Ended(reason) => {
                                self.finished = true;
                                return Some(ChangeEvent::Invalidate { reason });
                            }
                        }
                    }
                    Err(e) => {
                        debug!(error = %e, "the read of a document for its event failed; ending stream");
                        self.finished = true;
                        self.ended_by = Some(e);
                        return None;
                    }
                }
            }
        };

        // A creation is not history the client holds: a member relays a creation of an
        // earlier life past the one that stands, as it relays its drop.
        if let Some(below) = &mut self.passes_drops_below
            && entry.kind != OpKind::CreateCollection
        {
            *below = (*below).min(entry.stamp.hlc);
        }
        // The chain's `lowest`: the entry's stamp, or the oldest counted cell of what its event showed where that is lower
        // (R3); a creation apart.
        if let Some(chain) = &mut self.chain
            && entry.kind != OpKind::CreateCollection
        {
            let at = oldest.map_or(entry.stamp.hlc, |cell| cell.min(entry.stamp.hlc));
            chain.lowest = Some(chain.lowest.map_or(at, |low| low.min(at)));
        }
        // H takes the event's term before its token is made (N1).
        if let (Some(h), Some(term)) = (&mut self.h, &term) {
            h.merge(term);
        }
        self.last_delivered = Some(entry.stamp);
        self.last_delivered_pass = self.batch_pass;
        self.last_filtered = None;
        let token = ResumeToken::issued(entry.stamp, self.issuer, self.delivered.clone())
            .in_pass(self.batch_pass)
            .in_chain(
                self.chain.as_ref().map(|chain| chain.opened),
                self.chain.as_ref().and_then(|chain| chain.lowest),
            )
            .in_h(self.h.clone());
        Some(ChangeEvent::Change { entry, token, shown, report })
    }

    /// S3: whether `entry`, at arrival position `position`, is a `field` document entry at or after this SHOWN stream's
    /// boundary, which the vector does not pass over. The policy is the standing row's; with no row, nothing is spared.
    ///
    /// **It judges by the row's policy at the read, not the policy of the life the entry was written in.** That is safe
    /// across a change of policy: an entry of an ended life is sent bare by S2-H whatever this answers, and of a
    /// standing life the event is made from what the member holds now, by the policy it holds now.
    fn spares_a_field_document(
        &mut self,
        engine: &Engine,
        position: u64,
        entry: &OplogEntry,
    ) -> bool {
        if self.reader != Reader::Shown
            || !entry.kind.is_document()
            || self.spares_field_documents_from.is_none_or(|boundary| position < boundary)
        {
            return false;
        }
        let row = engine.flushed_collection_by_id(entry.collection).ok().flatten();
        let Some(row) = row else {
            return false;
        };
        self.named.insert(entry.collection, (row.db.clone(), row.name.clone()));
        row.merge_policy == MergePolicy::Field
    }

    /// Whether `entry` is this stream's. A collection stream takes its collection's entries. A database or cluster
    /// stream takes an entry only where the register says it is a change of what a name answers from on this member
    /// ([`Served`]), and a database stream only of a collection of its database.
    fn in_scope(&mut self, engine: &Engine, entry: &OplogEntry) -> Result<bool> {
        // A write lost to a swap is told by the name the swap replaced, whose identity is buried here by the time it is told, so the
        // register has no answer for it: it is the stream's by the names it carries.
        if entry.kind == OpKind::OutReplaced {
            return self.out_replaced_in_scope(engine, entry);
        }
        if entry.kind == OpKind::CollectionReplaced {
            return self.collection_replaced_in_scope(entry);
        }
        match self.scope {
            WatchScope::Collection(id) => return Ok(entry.collection == id),
            WatchScope::CollectionWithVectors { collection, shadow } => {
                return Ok(entry.collection == collection || entry.collection == shadow);
            }
            _ => {}
        }
        let served = self.served(engine, entry)?;
        let delivered = match &served {
            Served::Plain(_) | Served::Unnamed(_) => true,
            Served::Above(_, at) => entry.stamp > *at,
            Served::Never(_) => false,
        };
        Ok(match &self.scope {
            WatchScope::Database(db) => delivered && served.database() == Some(db.as_str()),
            _ => delivered,
        })
    }

    /// Whether a `collectionReplaced` observation is this stream's: collection streams end with
    /// `Invalidate { reason: CollectionReplaced }` from the burial notice and never take this
    /// non-terminal event; a cluster stream takes it, and a database stream takes it when the
    /// replaced collection belongs to its database. An observation whose body does not decode is
    /// no stream's.
    pub(crate) fn collection_replaced_in_scope(&self, entry: &OplogEntry) -> Result<bool> {
        let Some(body) = entry.body.as_deref() else { return Ok(false) };
        let Ok(detail) = bson::deserialize_from_slice::<kimmy_core::CollectionReplacedDetail>(body)
        else {
            return Ok(false);
        };
        Ok(match &self.scope {
            WatchScope::Collection(_) | WatchScope::CollectionWithVectors { .. } => false,
            WatchScope::Database(db) => detail.db == *db,
            WatchScope::Cluster => true,
        })
    }

    /// Whether an `outReplaced` observation is this stream's: a cluster stream takes it, a database stream takes it when the name it
    /// tells of is of its database, and a collection stream when the collection serves that name here (it is the name's own
    /// collection, or the physical a swap made the name answer from). An observation whose body does not decode is no stream's.
    pub(crate) fn out_replaced_in_scope(
        &mut self,
        engine: &Engine,
        entry: &OplogEntry,
    ) -> Result<bool> {
        let Some(body) = entry.body.as_deref() else { return Ok(false) };
        let Ok(loss) = bson::deserialize_from_slice::<kimmy_core::OutLoss>(body) else {
            return Ok(false);
        };
        Ok(match &self.scope {
            WatchScope::Cluster => true,
            WatchScope::Database(db) => loss.db == *db,
            WatchScope::Collection(id)
            | WatchScope::CollectionWithVectors { collection: id, .. } => {
                let id = *id;
                // The database and the logical name of the collection are derived with its id and do not change, so the row is read
                // once for the stream. A collection that is gone is read again: nothing is kept of it.
                if self.watched_name.is_none() {
                    let Some(row) =
                        crate::engine::blocking(|| engine.flushed_collection_by_id(id))?
                    else {
                        return Ok(false);
                    };
                    self.watched_name = Some(told_name_of(row.db, &row.name));
                }
                self.watched_name
                    .as_ref()
                    .and_then(Option::as_ref)
                    .is_some_and(|(db, logical)| *db == loss.db && *logical == loss.name)
            }
        })
    }

    /// What the register says of `entry`'s collection, for a database or cluster stream: [`Engine::served_of`],
    /// kept in `served` while the register generation is the one it was read at. The generation is read before the
    /// read it tags and bumped after every commit that can change an answer (a creation and a drop are schema changes,
    /// and move it too), so a kept answer is never older than the state of the register when it is used. The answer is
    /// of flushed state, as the entry is: a drop or a swap that a crash could take back must not pass over an entry that
    /// it leaves in the log. The generation moves as such a commit lands, so what is answered until it is flushed is not
    /// kept. A binding and
    /// an abandon are the register's own entries and never a change.
    fn served(&mut self, engine: &Engine, entry: &OplogEntry) -> Result<Served> {
        let generation = engine.register_generation.load(std::sync::atomic::Ordering::SeqCst);
        if generation != self.served_at {
            self.served.clear();
            self.served_at = generation;
        }
        if matches!(entry.kind, OpKind::BindCollection | OpKind::AbandonStage) {
            return Ok(Served::Never(None));
        }
        if let Some(known) = self.served.get(&entry.collection) {
            return Ok(known.clone());
        }
        let named = self.named.get(&entry.collection).cloned();
        #[cfg(test)]
        served_seam::READS.with(|reads| reads.borrow_mut().push(entry.collection));
        let (served, found) =
            crate::engine::blocking(|| engine.served_of(entry.collection, named.as_ref()))?;
        if let Some(found) = found {
            self.named.insert(entry.collection, found);
        }
        self.served.insert(entry.collection, served.clone());
        Ok(served)
    }

    /// The token to resume from, reflecting everything delivered so far.
    pub fn resume_token(&self) -> Option<ResumeToken> {
        self.last_delivered.map(|stamp| {
            ResumeToken::issued(stamp, self.issuer, self.delivered.clone())
                .in_pass(self.last_delivered_pass)
                .in_chain(
                    self.chain.as_ref().map(|chain| chain.opened),
                    self.chain.as_ref().and_then(|chain| chain.lowest),
                )
                .in_h(self.h.clone())
        })
    }

    /// Take a resume token covering entries filtered out since the last delivered event or
    /// previous checkpoint, if any.
    ///
    /// Returns `None` when no filtered entries were passed over since the last delivered event
    /// or checkpoint, or while a replay batch is still draining (so `delivered` always reflects
    /// everything up to the returned token). Only populated on the cluster `WakeUp` reader so
    /// long stretches of filtered-out entries advance the persisted consumer position past oplog
    /// retention without changing [`Self::resume_token`].
    pub fn take_filtered_checkpoint(&mut self) -> Option<ResumeToken> {
        if self.replay.len() != 0 || self.pending.is_some() {
            return None;
        }
        let (stamp, pass) = self.last_filtered.take()?;
        Some(
            ResumeToken::issued(stamp, self.issuer, self.delivered.clone())
                .in_pass(pass)
                .in_chain(
                    self.chain.as_ref().map(|chain| chain.opened),
                    self.chain.as_ref().and_then(|chain| chain.lowest),
                )
                .in_h(self.h.clone()),
        )
    }
}

impl Engine {
    /// **What a `conflictResolved` event reports**, read in one read
    /// transaction with the collection's row: a mark that differs from the one the chain kept ends the stream before the
    /// report is sent; a report of an ended life (its entry or its lost write history, or no row) leaves its winner and
    /// loser out and adds nothing to H; any other is the winner as the record holds it now, with the record's vector
    /// (or, with no record, the no-record term) for H. `named`, and the name the answer gives, are as for [`Self::told`].
    fn told_report(
        &self,
        entry: &OplogEntry,
        named: Option<&(String, String)>,
        kept: Option<&CollectionMark>,
    ) -> Result<(ToldReport, Option<(String, String)>)> {
        let txn = self.consumer_read()?;
        let row = {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            match named {
                Some((db, name)) => match rows.get((db.as_str(), name.as_str()))? {
                    Some(raw) => Some(crate::codec::from_row::<CollectionMeta>(raw.value())?),
                    None => None,
                },
                None => self.row_by_id_in(&rows, txn.seen(), entry.collection)?,
            }
        };
        let found = row.as_ref().map(|row| (row.db.clone(), row.name.clone()));
        if let (Some(row), Some(kept)) = (&row, kept)
            && let Some(reason) = row.mark.risen_over(kept)
        {
            return Ok((ToldReport::Ended(reason), found));
        }
        Ok(match self.conflict_report_in(&txn, row.as_ref(), entry)? {
            Some((report, term)) => (ToldReport::Reported(report, term), found),
            None => (ToldReport::Unreadable, found),
        })
    }

    /// **S2's one read** (plan 3.1 and 3.2): what a SHOWN stream sends for the document entry `entry`, from
    /// one read transaction of the collection's row (its mark and floor), the drop records the history test reads,
    /// and the stored record. In this order:
    /// - a mark risen over `kept` (a collection stream's) ends the stream, nothing sent for the entry;
    /// - an entry with no row, or one that is history here (at or below the id's or its database's drop record, or the
    ///   row's floor in force), is sent BARE: its own operation, no document (S2-H);
    /// - a `document` collection's entry of a standing life is its own image, and no document is read;
    /// - a `field` collection's entry is the member's document where it stands (a `Delete` entry then shown as
    ///   `replace`), and `delete` where it does not.
    ///
    /// `named` is the collection's database and name where the stream knows them; the answer names them where they
    /// were found. A record that does not decode is an error: the stream ends, with nothing of the entry's body sent.
    fn told(
        &self,
        entry: &OplogEntry,
        named: Option<&(String, String)>,
        kept: Option<&CollectionMark>,
        judged: bool,
    ) -> Result<(Told, Option<(String, String)>)> {
        let txn = self.consumer_read()?;
        let row = {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            match named {
                Some((db, name)) => match rows.get((db.as_str(), name.as_str()))? {
                    Some(raw) => Some(crate::codec::from_row::<CollectionMeta>(raw.value())?),
                    None => None,
                },
                None => self.row_by_id_in(&rows, txn.seen(), entry.collection)?,
            }
        };
        let Some(row) = row else {
            return Ok((Told::Shown(Shown::bare(entry), None, None), None));
        };
        let found = Some((row.db.clone(), row.name.clone()));
        if let Some(kept) = kept
            && let Some(reason) = row.mark.risen_over(kept)
        {
            return Ok((Told::Ended(reason), found));
        }
        // An event sent bare shows no document: it adds nothing to H (plan 3.5.2).
        let floor = crate::ended_marks::floor_for(&*txn, &row)?;
        if floor.is_some_and(|floor| floor.covers(entry.stamp.hlc)) {
            return Ok((Told::Shown(Shown::bare(entry), None, None), found));
        }
        // **The term where no record stands (H-R, A1): the member's version vector, with each of its
        // own origins (its past epochs included) at the figure, read in this transaction.** The figure is the
        // version vector as it would stand had the member appended no observation, so H stands on no entry that no
        // window carries, and a member that holds every write the shown member can hand on serves the resume.
        let no_record = || Engine::figure_vector_in(&txn);
        if row.merge_policy != MergePolicy::Field {
            // A `document` event is the entry's own image: H takes its stamp. A delete takes, as well, the stored
            // tombstone's stamp where one stands, and the term with no record where none does (plan 3.5.2, draft 12).
            let mut term = VersionVector::new();
            term.observe(entry.stamp);
            let is_delete = entry.kind == OpKind::Delete;
            if (judged || is_delete)
                && let Some(id) = &entry.doc_id
            {
                let key = crate::docs::doc_key(id)?;
                let record = match txn.open_table(tables::DOCS)?.get((row.id.0, key.as_slice()))? {
                    Some(raw) => Some(codec::doc_record_header(raw.value())?),
                    None => None,
                };
                // **N1-D** (plan 3.5.4), below the resume's boundary: does a document stand? Where one does,
                // the entry is sent only if it does not stand below the record (the apply's own order,
                // `kimmy_core::Place`), and every older entry is passed over, a delete among them: an expiry too that had not
                // seen the document, whatever its stamp. Where none does (a tombstone, or
                // no record), every delete is sent and anything else is passed over. In the transaction that read the
                // mark above, so a sweep's removal ends the stream rather than reading as no record.
                if judged {
                    let sent = match record {
                        Some((stamp, true)) => entry.place() >= kimmy_core::Place::at(stamp),
                        Some((_, false)) | None => is_delete,
                    };
                    if !sent {
                        return Ok((Told::PassedOver, found));
                    }
                }
                // Even without a boundary (a live keeping webhook or live stream), an expiry that
                // a standing version with an older stamp outlived must not emit a trailing delete
                // after that version's replace (ADR-335).
                if is_delete
                    && entry.place().expired_version().is_some()
                    && matches!(
                        record,
                        Some((stamp, true))
                            if stamp < entry.stamp && entry.place() < kimmy_core::Place::at(stamp)
                    )
                {
                    return Ok((Told::PassedOver, found));
                }
                if is_delete {
                    match record {
                        Some((stamp, false)) => term.observe(stamp),
                        Some((_, true)) => {}
                        None => term.merge(&no_record()?),
                    }
                }
            }
            return Ok((Told::Shown(Shown::of_entry(entry), None, Some(term)), found));
        }
        let Some(id) = &entry.doc_id else {
            return Ok((Told::Shown(Shown::bare(entry), None, None), found));
        };
        #[cfg(any(test, feature = "test-hooks"))]
        document_read_seam::DOCUMENT_READS.with(|reads| reads.set(reads.get() + 1));
        let key = crate::docs::doc_key(id)?;
        // The document; the oldest counted cell of the state it is made from (R3): an event can
        // carry cells older than its entry, and the chain's `lowest` takes them. Counted as the embedding worker reads a
        // field (`vector_source::oldest_counted_cell`, whose contract names that read): a change to one is a change to
        // the other. And H's term (H-R): the vector of the state the document is made from, the record's own; with no
        // record, or a record whose state names no writer, the term with no record.
        let (stored, oldest, term) =
            match txn.open_table(tables::DOCS)?.get((row.id.0, key.as_slice()))? {
                Some(raw) => {
                    let record = codec::decode_doc_record_with_meta(raw.value())?;
                    let document = record.document()?;
                    let state = match record.meta.as_deref() {
                        Some(meta) => Some(self.read_state(Some(meta), |state| {
                            let oldest = document.as_ref().and_then(|_| {
                                crate::vector_source::oldest_counted_cell(state, &[])
                            });
                            (oldest, state.vv.clone())
                        })?),
                        None => None,
                    };
                    let (oldest, vv) = state.unwrap_or_default();
                    let term = if vv.is_empty() { no_record()? } else { vv.into_iter().collect() };
                    (document, oldest, term)
                }
                None => (None, None, no_record()?),
            };
        let Some(operation) = operation_of(entry.kind) else {
            return Ok((Told::Shown(None, None, None), found));
        };
        let shown = match stored {
            Some(document) => Shown {
                operation: if entry.kind == OpKind::Delete { "replace" } else { operation },
                document: Some(document),
            },
            None => Shown { operation: "delete", document: None },
        };
        Ok((Told::Shown(Some(shown), oldest, Some(term)), found))
    }

    /// A token another member issued, refused by what this member's log no longer holds for it (ADR-173, ADR-224): an
    /// origin retention collected past the token's vector (the record capped at the witnessed vector), or a span held
    /// only as state above it. The stream's resume reads both; a keeping webhook's verdict reads the first alone
    /// ([`Self::collected_past`]), because a webhook is told of a span by a notice ahead of its changes and not refused
    /// for it.
    fn refuses_a_foreign_vector(&self, delivered: &VersionVector) -> Result<Option<ResumeRefusal>> {
        if self.collected_past(delivered)? {
            return Ok(Some(ResumeRefusal::Collected));
        }
        if self.state_held()?.iter().any(|(origin, hlc)| hlc > delivered.get(origin)) {
            return Ok(Some(ResumeRefusal::HeldSpan));
        }
        Ok(None)
    }

    /// Whether retention collected an origin past the token's vector `delivered`, the record capped at the witnessed
    /// vector.
    fn collected_past(&self, delivered: &VersionVector) -> Result<bool> {
        let collected = self.oplog_collected()?;
        let witnessed = self.witnessed_vector()?;
        Ok(collected
            .iter()
            .any(|(origin, hlc)| hlc.min(witnessed.get(origin)) > delivered.get(origin)))
    }

    /// **The verdict on a keeping webhook's token**: ONE function, in the stream's order. First the ONE read
    /// ([`Self::position_and_witnessed`]); then the refusals a stream's resume makes (a rewind that discarded the
    /// token's entry; for another member's token, an origin collected past its vector; then ADR-278's floor: the
    /// token's entry, or the lowest stamp its chain delivered, at or below the collection's floor in force); then N1's
    /// test on the one read's witnessed vector. **A span held only as state above the token's vector is not a refusal
    /// here**: a stream cannot be served it, but a webhook is told of it by a notice, which the dispatcher asks of
    /// [`Self::state_held`] and the token, and the floor is judged in the same pass.
    ///
    /// Every refusal is read after the one read (ADR-279), and the verdict says both what refuses and what N1 lacks: the
    /// caller answers N1's wait first (E4), then a refusal. N1's test itself stays private: a caller cannot ask it
    /// alone. Unlike a stream, a member tests its OWN token too: after a restore it may not hold the H of its own.
    ///
    /// **After a rewind, read again**: N1's lacks are sorted by cause ([`Lacks`]). A lack a recorded rewind of this
    /// member discarded is not waited for: no member may ever send it back (a rewound database runs alone or seeds a
    /// new cluster, ADR-044). So `behind` names only the members whose writes this member lacks and did not discard;
    /// where it lacks nothing else and some lack is the rewind's, the token is refused `Rewound`, and the receiver is
    /// told to read again. Where it lacks nothing, the refusals stand in their order.
    ///
    /// **A token that does not know of a rewind is not waited for at all.** `rewinds` is the origin of each rewind the
    /// caller asks for, and a token knows one that its mark times told name: its receiver has read since. Where it does
    /// not know them all, what it lacks may be a write that no member holds any more, and the receiver is owed a
    /// read-again in any case. So any lack refuses it `Rewound`, whoever wrote what is lacked: the receiver is told at
    /// once, and a write that a member still holds is sent when it comes. `not_waited_for` names those members.
    ///
    /// The collection's mark (T) is not judged here: the dispatcher judges it.
    pub fn resume_verdict(
        &self,
        collection: CollectionId,
        token: &ResumeToken,
        rewinds: &[kimmy_core::Origin],
    ) -> Result<ResumeVerdict> {
        let (position, witnessed) = self.position_and_witnessed()?;
        let mut refused = self.refusal_of(collection, token)?;
        let (mut behind, mut not_waited_for) = (Vec::new(), Vec::new());
        if let Some(issued) = &token.issued {
            let lacks = lacks_by_cause(issued, &witnessed, &self.rewinds()?);
            if rewinds.iter().all(|rewind| issued.mark_told.names(*rewind)) {
                if lacks.members.is_empty() && lacks.rewound {
                    refused = Some(ResumeRefusal::Rewound);
                }
                behind = lacks.members;
            } else {
                if lacks.rewound || !lacks.members.is_empty() {
                    refused = Some(ResumeRefusal::Rewound);
                }
                not_waited_for = lacks.members;
            }
        }
        Ok(ResumeVerdict { position, witnessed, refused, behind, not_waited_for })
    }

    /// [`Self::resume_verdict`]'s refusals, in order.
    fn refusal_of(
        &self,
        collection: CollectionId,
        token: &ResumeToken,
    ) -> Result<Option<ResumeRefusal>> {
        let stamp = token.to_stamp();
        if self.rewinds()?.iter().any(|rewind| rewind.discarded(&stamp)) {
            return Ok(Some(ResumeRefusal::Rewound));
        }
        if let Some(issued) = &token.issued
            && issued.by != self.origin()
            && self.collected_past(&issued.delivered)?
        {
            return Ok(Some(ResumeRefusal::Collected));
        }
        // A webhook's chain carries its `lowest` with no `opened`; a token with none takes its own stamp, as a stream's
        // with no chain does.
        let lowest = token.issued.as_ref().and_then(|issued| issued.lowest).or(Some(token.hlc));
        let floor = self.flushed_collection_by_id(collection)?.and_then(|row| row.floor_in_force());
        if below_the_floor(token.hlc, lowest, floor) {
            return Ok(Some(ResumeRefusal::BelowTheFloor));
        }
        Ok(None)
    }

    /// **What a keeping webhook's event shows, from S2's one read**: the read a SHOWN stream makes for the same entry
    /// ([`Self::told`] for a document entry, [`Self::told_report`] for a loss entry), so that the dispatcher and the
    /// stream take H, `lowest`, a `conflictResolved` report and the event a document entry shows from the same function.
    /// Read where the pass plans, one entry at a time, as the stream reads them. The mark is not judged here.
    ///
    /// **N2-D**: `judged_below` is the arrival boundary the member's progress record holds, if any. An entry that
    /// arrived below it is judged as a SHOWN stream judges one below its resume's boundary (N1-D, in [`Self::told`]):
    /// where the stored record says the receiver must not be sent it, the answer is `passed_over`, and the dispatcher
    /// covers it without an event. A `field` collection's entry is never passed over.
    pub fn shown_for_delivery(
        &self,
        entry: &OplogEntry,
        judged_below: Option<u64>,
    ) -> Result<ShownForDelivery> {
        if entry.kind.is_loss_record() {
            return Ok(match self.told_report(entry, None, None)?.0 {
                ToldReport::Reported(report, term) => ShownForDelivery {
                    h_term: term,
                    oldest: None,
                    report: Some(report),
                    shown: None,
                    passed_over: false,
                },
                ToldReport::Unreadable | ToldReport::Ended(_) => ShownForDelivery::default(),
            });
        }
        if !entry.kind.is_document() {
            return Ok(ShownForDelivery::default());
        }
        // Arrival positions are never reused, so the entry's position read here is the one it arrived at, whatever read
        // comes after it.
        let judged = match judged_below {
            Some(boundary) => self.arrival_of(&entry.stamp)?.is_some_and(|at| at < boundary),
            None => false,
        };
        Ok(match self.told(entry, None, None, judged)?.0 {
            Told::Shown(shown, oldest, term) => {
                ShownForDelivery { h_term: term, oldest, report: None, shown, passed_over: false }
            }
            Told::PassedOver => {
                ShownForDelivery { passed_over: true, ..ShownForDelivery::default() }
            }
            Told::Ended(_) => ShownForDelivery::default(),
        })
    }

    /// Whether the delete `entry` is an expiry of a document that stands here by a version that had not seen it (ADR-335): a
    /// newer version came first, or came back. Such an expiry ended nothing that a receiver should let go of, and no later event
    /// need say so. One that ended the standing document before it was made again was a delete like any other.
    pub fn is_an_expiry_outlived(&self, entry: &OplogEntry) -> Result<bool> {
        let (OpKind::Delete, Some(id)) = (entry.kind, &entry.doc_id) else { return Ok(false) };
        let txn = self.consumer_read()?;
        let row = {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            self.row_by_id_in(&rows, txn.seen(), entry.collection)?
        };
        let Some(row) = row else { return Ok(false) };
        let key = crate::docs::doc_key(id)?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((row.id.0, key.as_slice()))? else { return Ok(false) };
        if row.merge_policy != MergePolicy::Field {
            if entry.place().expired_version().is_none() {
                return Ok(false);
            }
            let (stamp, live) = codec::doc_record_header(raw.value())?;
            return Ok(live && stamp < entry.stamp && entry.place() < kimmy_core::Place::at(stamp));
        }
        let record = codec::decode_doc_record_with_meta(raw.value())?;
        if record.deleted {
            return Ok(false);
        }
        self.read_state(record.meta.as_deref(), |state| state.outlives(&entry.stamp.into()))
    }

    /// Whether `id` was buried by a register replacement (`Visible::Bound` now serving its logical
    /// name), used when a collection stream lagged behind [`Engine::subscribe_buried`].
    pub(crate) fn was_bound_out_by_replace(&self, id: CollectionId) -> Result<bool> {
        let txn = self.consumer_read()?;
        if crate::ended_marks::marks_of(&txn, id)?.by_register.is_none() {
            return Ok(false);
        }
        let Some((db, logical, _physical)) = crate::register::names_for_id_read(&txn, id)? else {
            return Ok(false);
        };
        drop(txn);
        let view = self.webhook_collection_view(&db, &logical)?;
        Ok(view.cause == crate::RemovalCause::Replaced && view.physicals.iter().any(|s| s.id == id))
    }

    /// What the register says of the entries of the collection `id` on this member, for a database or cluster stream
    /// (ADR-272, decision 10), with the collection's database and name where they were read from its row. `named`
    /// is its database and name where the stream knows them, which never change for an id; the row is a point read
    /// either way.
    ///
    /// - A collection that stands and is not hidden: [`Served::Plain`].
    /// - A hidden one (a stage, a recreation's physical): [`Served::Above`] the event that made it the physical its
    ///   name answers from here, where it is that physical, and [`Served::Never`] where it is not: a stage being
    ///   filled, one that lost, one bound away.
    /// - None stands under the id: [`Served::Never`] where the register buried it (presence of its mark decides, and
    ///   a buried physical is never alive again), and [`Served::Unnamed`] otherwise (a collection dropped).
    ///
    pub(crate) fn served_of(
        &self,
        id: CollectionId,
        named: Option<&(String, String)>,
    ) -> Result<(Served, NameFound)> {
        let txn = self.consumer_read()?;
        let row = {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            match named {
                Some((db, name)) => match rows.get((db.as_str(), name.as_str()))? {
                    Some(raw) => Some(crate::codec::from_row::<CollectionMeta>(raw.value())?),
                    None => None,
                },
                None => self.row_by_id_in(&rows, txn.seen(), id)?,
            }
        };
        let Some(row) = row else {
            let db = named.map(|(db, _)| db.clone());
            return Ok(match crate::ended_marks::register_mark_present(&*txn, id)? {
                true => (Served::Never(db), None),
                false => (Served::Unnamed(db), None),
            });
        };
        let found = Some((row.db.clone(), row.name.clone()));
        if !kimmy_core::is_hidden_name(&row.name) {
            return Ok((Served::Plain(row.db), found));
        }
        Ok(match self.made_visible_in(&txn, &row)? {
            Some(at) => (Served::Above(row.db, at), found),
            None => (Served::Never(Some(row.db)), found),
        })
    }

    /// For the hidden physical `row`: the stamp of the event that made it the physical its name answers from on this
    /// member, or `None` where it is not that physical. `None` too for a collection that is not hidden.
    pub fn made_visible_at(&self, row: &CollectionMeta) -> Result<Option<Stamp>> {
        if !kimmy_core::is_hidden_name(&row.name) {
            return Ok(None);
        }
        self.made_visible_in(&*self.consumer_read()?, row)
    }

    /// A hidden physical's vector shadow (`{physical}.__vectors`) is its parent's: it answers where the parent does,
    /// above the same event.
    fn made_visible_in(
        &self,
        txn: &redb::ReadTransaction,
        row: &CollectionMeta,
    ) -> Result<Option<Stamp>> {
        let physical =
            kimmy_core::summary_meta::parent_chain(&row.name).last().copied().unwrap_or(&row.name);
        let Some(logical) = kimmy_core::swap::logical_of_stage(physical)
            .or_else(|| kimmy_core::logical_of_recreation(physical))
        else {
            return Ok(None);
        };
        match self.resolve_in(txn, &row.db, logical) {
            Ok(served) if served.physical == physical => Ok(served.visible),
            Ok(_) | Err(StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }
}

/// A collection's database and name, where a read found its row.
type NameFound = Option<(String, String)>;

/// What the register says of a collection's entries on a database or cluster stream ([`Engine::served_of`]). Each
/// names the collection's database where it is known.
#[derive(Clone, Debug)]
pub(crate) enum Served {
    /// A collection that is not hidden: every entry.
    Plain(String),
    /// A hidden physical its name answers from here: the entries stamped above the event that made it so.
    Above(String, Stamp),
    /// None: a hidden physical its name does not answer from, or one the register buried.
    Never(Option<String>),
    /// No collection stands under the id and the register buried none (one dropped): every entry, as before the
    /// register.
    Unnamed(Option<String>),
}

impl Served {
    fn database(&self) -> Option<&str> {
        match self {
            Served::Plain(db) | Served::Above(db, _) => Some(db),
            Served::Never(db) | Served::Unnamed(db) => db.as_deref(),
        }
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::Epoch;
    use kimmy_core::NodeId;
    use kimmy_core::OpKind;

    use super::*;
    use crate::log_capture::logs_of;
    use crate::meta::CollectionMeta;

    fn setup() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        (engine, coll, dir)
    }

    /// Where a stream resumes is found by walks that serve no client, so
    /// they end at the signal: a resume from another member's token walked
    /// for 30 s and more on a cold store (round 0420), holding the engine.
    #[test]
    fn a_resumes_walks_end_at_the_signal() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "orders").unwrap();
        for n in 0..5 {
            engine.insert(&coll, bson::doc! { "_id": n }).unwrap();
        }
        engine.stop_walks();
        let mut walked = Walked::default();
        let beyond = engine.first_arrival_beyond(&VersionVector::new(), &mut walked);
        assert!(matches!(beyond, Err(StorageError::Stopping(_))), "{beyond:?}");
        let at = engine.first_arrival_at_or_after(Hlc::MAX, &mut walked);
        assert!(matches!(at, Err(StorageError::Stopping(_))), "{at:?}");
        let batch = engine.read_arrival_batch(0, 100);
        assert!(matches!(batch, Err(StorageError::Stopping(_))), "{batch:?}");
    }

    /// And each is stopped at every row it reads, not only before its first:
    /// one that ended its loop on the stop would answer a position or a batch
    /// from what it had read, and a stream would resume from there. The
    /// resume's race stops inside both of its walks, its seek through the
    /// marks and then the range, and a batch inside its look past the limit.
    #[test]
    fn a_resumes_walks_end_at_the_signal_on_every_row() {
        type Fixture = (Engine, tempfile::TempDir, Stamp);
        let fixture = || -> Fixture {
            let dir = tempfile::tempdir().unwrap();
            let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let coll = engine.create_collection("shop", "orders").unwrap();
            for n in 0..12 {
                engine.insert(&coll, bson::doc! { "_id": n }).unwrap();
            }
            // A peer's marks, for the seek's first phase.
            let peer = NodeId::from_bytes([7; 16]);
            let db = engine.db();
            let txn = db.begin_write().unwrap();
            {
                let mut held = txn.open_table(tables::OPLOG_HELD).unwrap();
                for wall_ms in 1..=4 {
                    let stamp = Stamp::new(Hlc::new(wall_ms, 0), peer, Epoch::ZERO);
                    held.insert(codec::oplog_key(&stamp).as_slice(), ()).unwrap();
                }
            }
            txn.commit().unwrap();
            let entries =
                engine.read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Request).unwrap();
            let middle = entries[entries.len() - 4].stamp;
            (engine, dir, middle)
        };
        type Walk = fn(&Fixture) -> Result<()>;
        let walks: &[(&str, Walk)] = &[
            // covers: watch::Seek::new, watch::Seek::step, watch::Walk::new, watch::Walk::step
            ("first_arrival_beyond", |(e, _, middle)| {
                let delivered: VersionVector =
                    [(middle.origin(), middle.hlc)].into_iter().collect();
                e.first_arrival_beyond(&delivered, &mut Walked::default()).map(drop)
            }),
            // covers: watch::Engine::first_arrival_at_or_after
            ("first_arrival_at_or_after", |(e, _, middle)| {
                e.first_arrival_at_or_after(middle.hlc, &mut Walked::default()).map(drop)
            }),
            // covers: watch::Engine::first_arrival_stamped_after
            ("first_arrival_stamped_after", |(e, _, middle)| {
                e.first_arrival_stamped_after(0, *middle, &mut Walked::default()).map(drop)
            }),
            // covers: watch::Engine::read_arrival_batch_until
            ("read_arrival_batch to the tail", |(e, _, _)| e.read_arrival_batch(0, 100).map(drop)),
            // covers: watch::Engine::read_arrival_batch_until
            ("read_arrival_batch short of it", |(e, _, _)| e.read_arrival_batch(0, 5).map(drop)),
            // covers: watch::Engine::entries_after_arrival_bounded
            ("entries_after_arrival_bounded", |(e, _, _)| {
                e.entries_after_arrival_bounded(
                    0,
                    100,
                    crate::WalkScope::Background,
                    ExamineBudget { time: std::time::Duration::from_secs(60), rows: 100_000 },
                    |_, _| true,
                )
                .map(drop)
            }),
        ];
        for (name, walk) in walks {
            let rows = crate::walk::every_row::assert_stops_at_every_row(
                name,
                crate::WalkScope::Background,
                false,
                fixture,
                |f| &f.0,
                walk,
            );
            assert!(rows > 3, "{name} read {rows} rows: nothing to stop among");
        }
    }

    /// Every invalidate reason's wire name, pinned where the choice is made.
    ///
    /// `as_str` exists so a variant rename cannot silently rename a value
    /// clients branch on — but the strings themselves were asserted only
    /// downstream, in the three client suites and the conformance scenarios,
    /// and only for `CollectionDropped`. The other two were held by prose in
    /// `docs/openapi.yaml` and nothing else, which is the arrangement this
    /// method was added to end.
    ///
    /// Exhaustive by construction: a new variant does not compile until its
    /// wire name is decided here too.
    #[test]
    fn every_invalidate_reason_has_the_name_the_protocol_promises() {
        use InvalidateReason::*;

        // The literals `docs/openapi.yaml` documents and the clients branch on.
        assert_eq!(ConsumerLagged.as_str(), "ConsumerLagged");
        assert_eq!(ResumeTokenExpired.as_str(), "ResumeTokenExpired");
        assert_eq!(CollectionDropped.as_str(), "CollectionDropped");
        assert_eq!(CollectionReplaced.as_str(), "CollectionReplaced");
        assert_eq!(StateApplied.as_str(), "StateApplied");

        // Exhaustive by construction: a new variant does not compile until its
        // wire name is decided, and the names must stay distinguishable —
        // two reasons sharing a string is a client that cannot tell "nothing
        // left to watch" from "events existed and you missed them".
        let all = [
            ConsumerLagged,
            ResumeTokenExpired,
            CollectionDropped,
            CollectionReplaced,
            StateApplied,
        ];
        for reason in all {
            match reason {
                ConsumerLagged | ResumeTokenExpired | CollectionDropped | CollectionReplaced
                | StateApplied => {}
            }
        }
        let mut names: Vec<_> = all.iter().map(|r| r.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), all.len(), "each reason needs its own name");
    }

    #[test]
    fn a_window_ends_at_the_last_entry_the_scan_read_not_the_last_it_kept() {
        // `scanned_to` counts entries the predicate rejects. That is the whole
        // reason it is a separate fact from "the last entry returned": a stamp
        // this node holds and will never ship — a `UniqueViolation` (ADR-029)
        // — must not be able to hold the window open, or it pins the reader's
        // `behind` at that origin's floor for ever (ADR-082, ADR-127).
        //
        // Only visible when the rejected entry is the *last* one read. While
        // the scan stops on a kept entry the two coincide, which is why this
        // needs a test of its own rather than falling out of the sync suite.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        engine.insert(&coll, doc! { "_id": 2 }).unwrap();
        let tail = engine.read_oplog_from(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap();
        let last = tail.last().expect("the oplog holds entries").stamp;

        let window = engine
            .read_oplog_from_where(Hlc::ZERO, 100, crate::WalkScope::Request, |entry| {
                entry.stamp != last
            })
            .unwrap();

        assert!(window.exhausted, "the scan ran to the end of the oplog");
        assert!(
            !window.entries.iter().any(|e| e.stamp == last),
            "the predicate withheld the last entry"
        );
        assert_eq!(window.entries.len(), tail.len() - 1);
        assert_eq!(
            window.scanned_to, last.hlc,
            "the window still ends where the scan read to, not where it last kept something"
        );
        assert!(
            window.scanned_to > window.entries.last().unwrap().stamp.hlc,
            "which is strictly past the last entry delivered"
        );
    }

    /// Per-event wait bound for positive stream assertions: generous enough that
    /// concurrent fsynced writes under heavy parallel test load do not cause
    /// false timeouts, while still failing promptly rather than hanging forever.
    const EVENT_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

    /// Collect the next `n` *document* changes, failing rather than hanging.
    ///
    /// Schema-change entries share the collection id and would otherwise be
    /// counted alongside document changes.
    async fn take(engine: &Engine, stream: &mut ChangeStream, n: usize) -> Vec<ChangeEvent> {
        let mut out = Vec::new();
        while out.len() < n {
            let event = tokio::time::timeout(EVENT_WAIT, stream.next(engine))
                .await
                .unwrap_or_else(|_| panic!("timed out after {} of {n} events", out.len()))
                .expect("stream ended early");
            if let ChangeEvent::Change { entry, .. } = &event
                && !entry.kind.is_document()
            {
                continue;
            }
            out.push(event);
        }
        out
    }

    fn doc_ids(events: &[ChangeEvent]) -> Vec<i64> {
        events
            .iter()
            .filter_map(|e| match e {
                ChangeEvent::Change { entry, .. } => match entry.doc_id.as_ref() {
                    Some(kimmy_core::DocId::Int64(n)) => Some(*n),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn delivers_changes_as_they_happen() {
        let (engine, coll, _dir) = setup();
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64 }).unwrap();

        let events = take(&engine, &mut stream, 2).await;
        assert_eq!(doc_ids(&events), vec![1, 2]);
    }

    #[tokio::test]
    async fn a_fresh_stream_skips_prior_history() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64 }).unwrap();

        let events = take(&engine, &mut stream, 1).await;
        assert_eq!(doc_ids(&events), vec![2], "history predating the stream must not replay");
    }

    #[tokio::test]
    async fn start_at_replays_history() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();

        let events = take(&engine, &mut stream, 2).await;
        assert_eq!(doc_ids(&events), vec![1, 2]);
    }

    #[tokio::test]
    async fn dropping_the_collection_ends_a_stream_watching_it() {
        // Before this, the stream simply went quiet: no event, no end, nothing
        // to observe. Worse than the silence, ids are derived from
        // `(database, name)` — so a collection recreated under the same name
        // has the same id, and the stream would resume delivering for it,
        // bridging two different collections with nothing in between.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![1]);

        engine.drop_collection("app", "docs").unwrap();

        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
            .await
            .expect("a dropped collection must end the stream rather than stall it")
            .expect("an event");
        assert!(
            matches!(
                event,
                ChangeEvent::Invalidate { reason: InvalidateReason::CollectionDropped }
            ),
            "expected an invalidate, got {event:?}"
        );

        // And it stays ended: recreating the collection must not silently
        // adopt the stream that was watching the old one.
        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        assert_eq!(recreated.id, coll.id, "the id is derived from the name");
        engine.insert(&recreated, doc! { "_id": 2i64 }).unwrap();
        assert!(stream.next(&engine).await.is_none(), "the stream is over");
    }

    /// Take the floor off a standing row: the row of a life made before the member held any drop of the name.
    fn forget_the_floor(engine: &Engine, db: &str, name: &str) {
        assert!(
            engine.get_collection(db, name).unwrap().incarnation_floor.is_some(),
            "premise: the creation after the drop took a floor"
        );
        let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
        {
            let mut collections = txn.open_table(crate::tables::COLLECTIONS).unwrap();
            let mut row: serde_json::Value = serde_json::from_slice(
                collections.get((db, name)).unwrap().expect("premise: the row").value(),
            )
            .unwrap();
            row.as_object_mut().unwrap().remove("incarnation_floor");
            let bytes = serde_json::to_vec(&row).unwrap();
            collections.insert((db, name), bytes.as_slice()).unwrap();
        }
        txn.commit().unwrap();
        assert_eq!(
            engine.get_collection(db, name).unwrap().incarnation_floor,
            None,
            "premise: no floor"
        );
    }

    /// A member relays a drop it ignored (ADR-236), and a stream on the life that stands
    /// passes over it; the pass is bounded by what the stream has delivered. A stream
    /// that has delivered a change of the life the drop ended still ends at the drop.
    /// The world: a life made before the member held any drop of the name, so it has no
    /// floor, and no tombstone is held; nothing floors a `from_start` stream, which
    /// replays the earlier life and its drop before the life that stands. (A life made
    /// after the member held the drop takes it as its floor, which bounds the stream:
    /// `stream_floor_tests`.)
    #[tokio::test]
    async fn a_stream_that_delivered_the_earlier_lifes_history_still_ends_at_its_drop() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.drop_collection("app", "docs").unwrap();
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        engine.insert(&recreated, doc! { "_id": 99i64 }).unwrap();
        engine.forget_collection_drop_for_test(coll.id).unwrap();
        assert!(engine.collection_dropped_at(coll.id).unwrap().is_none(), "premise: aged out");
        forget_the_floor(&engine, "app", "docs");

        let mut stream = engine
            .watch(
                WatchScope::Collection(recreated.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![1], "premise");
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
            .await
            .expect("the stream answered")
            .expect("an event");
        assert!(
            matches!(
                event,
                ChangeEvent::Invalidate { reason: InvalidateReason::CollectionDropped }
            ),
            "the earlier life's drop ends a stream that delivered that life: {event:?}"
        );
    }

    /// And a stream resumed from a token of the earlier life, whose next entry is that
    /// life's drop, ends there: the token is history of the life the drop ended.
    /// The world is the one above: no floor and no tombstone. Where either stands, the
    /// token is refused at the open.
    #[tokio::test]
    async fn a_stream_resumed_from_the_earlier_lifes_last_change_still_ends_at_its_drop() {
        let (engine, coll, _dir) = setup();
        let mut first = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut first, 1).await), vec![1], "premise");
        let token = first.resume_token().expect("a delivered event yields a token");
        engine.drop_collection("app", "docs").unwrap();
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        engine.insert(&recreated, doc! { "_id": 99i64 }).unwrap();
        engine.forget_collection_drop_for_test(coll.id).unwrap();
        forget_the_floor(&engine, "app", "docs");

        let mut stream = engine
            .watch(
                WatchScope::Collection(recreated.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
            .await
            .expect("the stream answered")
            .expect("an event");
        assert!(
            matches!(
                event,
                ChangeEvent::Invalidate { reason: InvalidateReason::CollectionDropped }
            ),
            "a stream resumed inside the earlier life ends at its drop: {event:?}"
        );
    }

    /// A drop in the standing life's own `Hlc` ends it (the tie is the drop's, ADR-236),
    /// so it is not one the stream passes over.
    #[tokio::test]
    async fn a_drop_in_the_lifes_own_hlc_ends_a_stream_on_it() {
        let (engine, coll, _dir) = setup();
        let mut stream = engine.watch(WatchScope::Collection(coll.id), Default::default()).unwrap();
        let tied =
            Stamp::new(coll.created, kimmy_core::NodeId::from_bytes([0xff; 16]), Epoch::ZERO);
        let drop = crate::engine::ddl_entry(
            tied,
            OpKind::DropCollection,
            coll.id,
            &kimmy_core::CollectionRef::new("app", "docs"),
        )
        .unwrap();
        engine.apply_batch(std::slice::from_ref(&drop)).unwrap();
        assert!(engine.get_collection("app", "docs").is_err(), "premise: the tie is the drop's");
        // And a life after it, before the stream reads: the drop must end the stream
        // there, not pass it over into the next life's changes.
        engine.finish_purges_now().unwrap();
        let next = engine.create_collection("app", "docs").unwrap();
        engine.insert(&next, doc! { "_id": 7i64 }).unwrap();
        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
            .await
            .expect("the stream answered")
            .expect("an event");
        assert!(
            matches!(
                event,
                ChangeEvent::Invalidate { reason: InvalidateReason::CollectionDropped }
            ),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn a_recreated_collection_does_not_serve_the_dead_one_s_history() {
        // Ids are derived from `(database, name)`, so the recreated collection
        // has the same id and the old entries still match it. Before this, a
        // `from_start` stream on a perfectly healthy collection replayed a
        // dead collection's documents and then invalidated — never showing the
        // live data at all. Found by driving a real node.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.drop_collection("app", "docs").unwrap();

        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        assert_eq!(recreated.id, coll.id, "the id is derived from the name");
        engine.insert(&recreated, doc! { "_id": 99i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(recreated.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();

        // Only this incarnation's data, and no invalidate for a drop that
        // happened before the stream existed.
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![99]);
    }

    #[tokio::test]
    async fn a_resume_token_from_before_a_drop_is_refused() {
        // Not clamped forward silently: between that token and this
        // collection's first event there is a gap the client would otherwise
        // never learn about — which is the failure `Invalidate` exists to
        // prevent, so producing it here would be inconsistent.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        take(&engine, &mut stream, 1).await;
        let token = stream.resume_token().expect("a delivered event yields a token");

        engine.drop_collection("app", "docs").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        engine.insert(&recreated, doc! { "_id": 99i64 }).unwrap();

        let refused = engine.watch(
            WatchScope::Collection(recreated.id),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(
            matches!(
                refused,
                Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "a token from a previous incarnation must be refused"
        );
    }

    #[tokio::test]
    async fn dropping_one_collection_does_not_end_a_cluster_stream() {
        // The scope condition, stated as a test. A cluster-wide stream is the
        // embedding worker's, and ending it on the first dropped collection
        // anywhere would stop embedding for the whole node.
        let (engine, coll, _dir) = setup();
        let other = engine.create_collection("app", "other").unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();

        engine.drop_collection("app", "docs").unwrap();
        engine.insert(&other, doc! { "_id": 7i64 }).unwrap();

        // The drop is not delivered as a document change, and the stream is
        // still live enough to deliver the write that followed it.
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![7]);
        let _ = coll;
    }

    #[tokio::test]
    async fn resuming_is_exclusive_of_the_token() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64 }).unwrap();

        let mut first = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        let events = take(&engine, &mut first, 1).await;
        assert_eq!(doc_ids(&events), vec![1]);
        let token = first.resume_token().expect("a delivered event yields a token");

        // Resuming must not redeliver document 1.
        let mut resumed = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        let events = take(&engine, &mut resumed, 1).await;
        assert_eq!(doc_ids(&events), vec![2]);
    }

    /// The reason this module is structured the way it is.
    ///
    /// A subscriber disconnects, writes continue during the gap, and it then
    /// resumes from its token. The delivered sequence must contain every write
    /// exactly once — no gap where the replay met the live feed, and no
    /// duplicate across the overlap.
    #[tokio::test]
    async fn resuming_under_continuous_writes_has_no_gaps_and_no_duplicates() {
        let (engine, coll, _dir) = setup();
        const TOTAL: i64 = 500;
        const DISCONNECT_AFTER: usize = 20;

        // redb permits only one handle per file, so the writer shares this one
        // rather than opening its own.
        let engine = std::sync::Arc::new(engine);
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        // Writes run concurrently with reading, so the replay-to-live splice
        // happens under real contention rather than against a quiet log.
        let writer = std::thread::spawn({
            let engine = std::sync::Arc::clone(&engine);
            move || {
                for i in 0..TOTAL {
                    engine.insert(&coll, doc! { "_id": i }).unwrap();
                }
            }
        });

        // Read a prefix, then "disconnect".
        let mut seen: Vec<i64> = Vec::new();
        while seen.len() < DISCONNECT_AFTER {
            let events = take(&engine, &mut stream, 1).await;
            seen.extend(doc_ids(&events));
        }
        let token = stream.resume_token().expect("delivered events yield a token");
        drop(stream);

        writer.join().unwrap();

        // Resume from the token and drain the rest.
        let mut resumed = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();

        while (seen.len() as i64) < TOTAL {
            let events = take(&engine, &mut resumed, 1).await;
            seen.extend(doc_ids(&events));
        }

        let expected: Vec<i64> = (0..TOTAL).collect();
        assert_eq!(seen.len(), expected.len(), "wrong number of events delivered");
        assert_eq!(seen, expected, "events must arrive exactly once, in order");
    }

    #[tokio::test]
    async fn collection_scope_filters_other_collections() {
        let (engine, coll, _dir) = setup();
        let other = engine.create_collection("app", "other").unwrap();

        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();

        engine.insert(&other, doc! { "_id": 99i64 }).unwrap();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let events = take(&engine, &mut stream, 1).await;
        assert_eq!(doc_ids(&events), vec![1], "the other collection must be filtered out");
    }

    #[tokio::test]
    async fn database_scope_filters_other_databases() {
        let (engine, coll, _dir) = setup();
        let elsewhere = engine.create_collection("other", "docs").unwrap();

        let mut stream =
            engine.watch(WatchScope::Database("app".into()), WatchOptions::default()).unwrap();

        engine.insert(&elsewhere, doc! { "_id": 99i64 }).unwrap();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let events = take(&engine, &mut stream, 1).await;
        assert_eq!(doc_ids(&events), vec![1]);
    }

    #[tokio::test]
    async fn deletes_and_replaces_appear_with_their_kind() {
        let (engine, coll, _dir) = setup();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();

        let id = engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        engine.replace(&coll, &id, doc! { "v": 2 }, false).unwrap();
        engine.delete(&coll, &id).unwrap();

        let events = take(&engine, &mut stream, 3).await;
        let kinds: Vec<OpKind> = events
            .iter()
            .filter_map(|e| match e {
                ChangeEvent::Change { entry, .. } => Some(entry.kind),
                _ => None,
            })
            .collect();
        assert_eq!(kinds, vec![OpKind::Insert, OpKind::Replace, OpKind::Delete]);
    }

    #[tokio::test]
    async fn an_expired_resume_token_is_reported_rather_than_skipped() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        // A token from before the oldest retained entry: silently starting from
        // the beginning would hide the fact that events were missed.
        let ancient = ResumeToken::new(Hlc::new(1, 0), engine.origin());
        let result = engine.watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(ancient), ..Default::default() },
        );
        assert!(matches!(
            result.err(),
            Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
        ));
    }

    #[tokio::test]
    async fn a_token_newer_than_the_oplog_is_accepted() {
        // Nothing has happened since; that is not the same as expiry.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();

        let future = ResumeToken::new(Hlc::new(u64::MAX / 2, 0), engine.origin());
        assert!(
            engine
                .watch(
                    WatchScope::Cluster,
                    WatchOptions { resume_after: Some(future), ..Default::default() }
                )
                .is_ok()
        );
    }

    /// A consumer that falls far behind the in-memory buffer must still receive
    /// every event, because the oplog can supply what the buffer dropped.
    #[tokio::test]
    async fn a_lagging_consumer_recovers_from_the_oplog_without_losing_events() {
        let (engine, coll, _dir) = setup();
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        // Several times the live buffer, written without anyone reading.
        const TOTAL: i64 = 2_500;
        for i in 0..TOTAL {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        let mut seen = Vec::new();
        while (seen.len() as i64) < TOTAL {
            match tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
                .await
                .expect("timed out")
            {
                Some(ChangeEvent::Change { entry, .. }) => {
                    if let Some(kimmy_core::DocId::Int64(n)) = entry.doc_id.as_ref() {
                        seen.push(*n);
                    }
                }
                Some(ChangeEvent::Invalidate { reason }) => {
                    panic!("lag should recover from the oplog, got {reason:?}")
                }
                None => panic!("stream ended early after {} events", seen.len()),
            }
        }

        assert_eq!(seen, (0..TOTAL).collect::<Vec<_>>(), "lag must not create a gap");
    }

    /// Recovery must not rewind past where the client asked to start.
    #[tokio::test]
    async fn lag_recovery_does_not_resurrect_skipped_history() {
        let (engine, coll, _dir) = setup();
        for i in 0..10i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        // A default stream deliberately skips everything above.
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
        for i in 100..2_500i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        let events = take(&engine, &mut stream, 1).await;
        assert_eq!(doc_ids(&events), vec![100], "must not replay pre-stream history");
    }
    // -----------------------------------------------------------------------
    // Arrival order
    // -----------------------------------------------------------------------

    /// A remote entry stamped *behind* the local tail, as replication produces.
    fn remote_entry(coll: &CollectionMeta, id: &str, wall_ms: u64) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(wall_ms, 0), kimmy_core::NodeId::generate(), Epoch::ZERO),
            kind: OpKind::Insert,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::String(id.into())),
            body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
            meta: None,
        }
    }

    /// The bug this whole index exists for.
    #[tokio::test]
    async fn a_replicated_entry_reaches_a_subscriber_already_past_its_stamp() {
        let (engine, coll, _dir) = setup();

        // Local history, so the tail is well above where the remote entry will
        // be stamped.
        for i in 0..5i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        // A live subscriber, caught up to the tail.
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        // Now apply a remote write stamped in 1970 — far behind everything the
        // subscriber has already read past. Under stamp ordering it would land
        // behind the stream position and never be delivered.
        let entry = remote_entry(&coll, "from-a-peer", 1);
        engine.apply_remote(&coll, &entry).unwrap();

        let events = take(&engine, &mut stream, 1).await;
        match &events[0] {
            ChangeEvent::Change { entry, .. } => {
                assert_eq!(
                    entry.doc_id,
                    Some(kimmy_core::DocId::String("from-a-peer".into())),
                    "a replicated write must reach a live subscriber"
                );
            }
            other => panic!("expected a change, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_replicated_entry_is_delivered_after_a_resume() {
        // Same property across a disconnect: the token is a stamp, and the
        // entry sorts below it, so translating the token to an arrival position
        // is what keeps this working.
        let (engine, coll, _dir) = setup();
        for i in 0..5i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        let mut stream = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();
        let events = take(&engine, &mut stream, 5).await;
        let token = stream.resume_token().expect("a token after delivery");
        drop(stream);

        engine.apply_remote(&coll, &remote_entry(&coll, "late", 1)).unwrap();

        let mut resumed = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        let after = take(&engine, &mut resumed, 1).await;

        assert_eq!(doc_ids(&events), vec![0, 1, 2, 3, 4]);
        match &after[0] {
            ChangeEvent::Change { entry, .. } => {
                assert_eq!(entry.doc_id, Some(kimmy_core::DocId::String("late".into())))
            }
            other => panic!("expected a change, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn re_applying_a_remote_entry_does_not_deliver_it_twice() {
        // Peers resend overlapping ranges routinely. A second append must not
        // take a second arrival position.
        let (engine, coll, _dir) = setup();
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();

        let entry = remote_entry(&coll, "dup", 1);
        engine.apply_remote(&coll, &entry).unwrap();
        engine.apply_remote(&coll, &entry).unwrap();
        engine.insert(&coll, doc! { "_id": "after" }).unwrap();

        let events = take(&engine, &mut stream, 2).await;
        let ids = doc_ids_str(&events);
        assert_eq!(ids, vec!["dup", "after"], "the resend must not be redelivered");
    }

    #[test]
    fn the_arrival_index_is_rebuilt_when_it_does_not_cover_the_oplog() {
        // The index is derived state, so a database written without it — or by
        // a build that stopped maintaining it — is repaired rather than refused.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let entries = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "docs").unwrap();
            for i in 0..10i64 {
                engine.insert(&coll, doc! { "_id": i }).unwrap();
            }
            engine.read_arrival_from(0, 1000).unwrap().len()
        };

        // Wipe the index, simulating a database that predates it.
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
                let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ).unwrap();
                arrival.retain(|_, _| false).unwrap();
                by_stamp.retain(|_, _| false).unwrap();
            }
            txn.commit().unwrap();
        }

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(
            reopened.read_arrival_from(0, 1000).unwrap().len(),
            entries,
            "reopening must rebuild the index from the oplog"
        );
    }

    #[tokio::test]
    async fn a_stream_whose_range_was_collected_is_invalidated() {
        // Retention can remove the range a live stream was about to read. That
        // used to be a silent gap; it is now an event the client can act on.
        use crate::gc::RetentionPolicy;

        let (engine, coll, _dir) = setup();
        let mut stream = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .unwrap();

        for i in 0..10i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                RetentionPolicy::new(0, 0),
            )
            .unwrap();

        let event = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
            .await
            .expect("timed out")
            .expect("stream ended instead of invalidating");

        assert!(
            matches!(event, ChangeEvent::Invalidate { reason: InvalidateReason::ConsumerLagged }),
            "expected an invalidate, got {event:?}"
        );
    }

    /// String document ids from a batch of events.
    fn doc_ids_str(events: &[ChangeEvent]) -> Vec<String> {
        events
            .iter()
            .filter_map(|e| match e {
                ChangeEvent::Change { entry, .. } => match &entry.doc_id {
                    Some(kimmy_core::DocId::String(s)) => Some(s.clone()),
                    _ => None,
                },
                _ => None,
            })
            .collect()
    }

    /// The newest stamp in the oplog.
    fn newest_stamp(engine: &Engine) -> Stamp {
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        let (key, _) = oplog.last().unwrap().expect("a non-empty oplog");
        codec::decode_oplog_key(key.value()).unwrap()
    }

    /// A stamp `ms` milliseconds past `stamp`, from the same node.
    fn later_by(stamp: Stamp, ms: u64) -> Stamp {
        Stamp::new(Hlc::new(stamp.hlc.wall_ms + ms, 0), stamp.node, stamp.epoch)
    }

    /// Drop `app.docs`, collect the drop's oplog entry while keeping its
    /// tombstone, and recreate it: the shape of an oplog retention shorter than
    /// the tombstone's, one retention pass after the drop.
    fn recreate_after_the_drop_entry_is_collected(
        engine: &Engine,
        coll: &CollectionMeta,
    ) -> CollectionMeta {
        engine.insert(coll, doc! { "_id": 1i64 }).unwrap();
        engine.drop_collection("app", "docs").unwrap();
        // Something after the drop: retention never collects the newest entry,
        // so a drop at the tail would survive and this would test nothing.
        let other = engine.create_collection("app", "other").unwrap();
        engine.insert(&other, doc! { "_id": 7i64 }).unwrap();

        let an_hour_on = crate::engine::physical_now_ms() + 60 * 60 * 1000;
        engine
            .collect_garbage_at(an_hour_on, crate::gc::RetentionPolicy::new(300, 86_400))
            .unwrap();
        let dropped_at = engine.collection_dropped_at(coll.id).unwrap().expect("tombstone kept");
        {
            let txn = engine.db().begin_read().unwrap();
            let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ).unwrap();
            assert!(
                by_stamp.get(codec::oplog_key(&dropped_at).as_slice()).unwrap().is_none(),
                "the drop's oplog entry is collected"
            );
        }

        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "docs").unwrap();
        assert_eq!(recreated.id, coll.id, "the id is derived from the name");
        recreated
    }

    #[tokio::test]
    async fn from_start_after_a_collected_drop_entry_yields_the_recreate_s_events() {
        // A drop tombstone outlives its oplog entry whenever
        // `tombstone_retention_secs` exceeds `oplog_retention_secs`. Resolving
        // the collected entry's position answered `ResumeTokenExpired` for an
        // open that carried no token, and the route returned 410 — found in
        // round 0330, on members running a shorter oplog retention.
        let (engine, coll, _dir) = setup();
        let recreated = recreate_after_the_drop_entry_is_collected(&engine, &coll);
        engine.insert(&recreated, doc! { "_id": 99i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(recreated.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .expect("an open without a token is never refused");
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![99]);
    }

    #[tokio::test]
    async fn a_tail_open_after_a_collected_drop_entry_opens() {
        let (engine, coll, _dir) = setup();
        let recreated = recreate_after_the_drop_entry_is_collected(&engine, &coll);

        let mut stream = engine
            .watch(WatchScope::Collection(recreated.id), WatchOptions::default())
            .expect("an open without a token is never refused");
        engine.insert(&recreated, doc! { "_id": 5i64 }).unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![5]);
    }

    #[tokio::test]
    async fn from_start_after_a_tombstone_whose_entry_this_node_never_held() {
        // A snapshot install records the sender's tombstones without their
        // entries, so no retention setting is needed for this: a tombstone
        // older than everything retained here refused the open outright.
        let (engine, coll, _dir) = setup();
        let first = newest_stamp(&engine);
        let before = Stamp::new(Hlc::new(first.hlc.wall_ms - 1_000, 0), first.node, first.epoch);
        engine.record_collection_drop(coll.id, before).unwrap();
        engine.insert(&coll, doc! { "_id": 99i64 }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .expect("an open without a token is never refused");
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![99]);
    }

    #[tokio::test]
    async fn from_start_after_an_unheld_tombstone_inside_the_oplog_starts_after_it() {
        // The other half of the same lookup: a stamp newer than the oldest
        // retained entry, but not held, resolved to the *tail*, so `from_start`
        // silently skipped every retained event of the incarnation. It starts
        // at the first entry stamped after the drop, and no earlier.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        let before_drop = newest_stamp(&engine);
        std::thread::sleep(std::time::Duration::from_millis(10));
        engine.insert(&coll, doc! { "_id": 99i64 }).unwrap();
        engine.record_collection_drop(coll.id, later_by(before_drop, 1)).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
            )
            .expect("an open without a token is never refused");
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![99]);
    }

    #[tokio::test]
    async fn a_token_from_before_an_unheld_drop_is_still_refused() {
        // With the drop's entry gone, the token is compared with the
        // tombstone's stamp instead: one from the previous incarnation is still
        // a gap, and still 410.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        let token = ResumeToken::from_stamp(newest_stamp(&engine));
        std::thread::sleep(std::time::Duration::from_millis(10));
        engine.insert(&coll, doc! { "_id": 99i64 }).unwrap();
        engine.record_collection_drop(coll.id, later_by(token.to_stamp(), 1)).unwrap();

        let refused = engine.watch(
            WatchScope::Collection(coll.id),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(
            matches!(
                refused,
                Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "a token from a previous incarnation must be refused"
        );
    }

    #[tokio::test]
    async fn a_token_from_after_an_unheld_drop_resumes() {
        // And not over-refused: a token from this incarnation resumes after it.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        let before_drop = newest_stamp(&engine);
        std::thread::sleep(std::time::Duration::from_millis(10));
        engine.insert(&coll, doc! { "_id": 2i64 }).unwrap();
        let token = ResumeToken::from_stamp(newest_stamp(&engine));
        engine.insert(&coll, doc! { "_id": 3i64 }).unwrap();
        engine.record_collection_drop(coll.id, later_by(before_drop, 1)).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("a token from this incarnation resumes");
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), vec![3]);
    }

    // -- A token resumed on a member other than the one that issued it ------
    //
    // Each member orders its own arrivals, and a token issued by one names a
    // position in that member's order. These are the ways another member's
    // order leaves that position out (ADR-173).

    /// The next document change on `stream`, with the token it carried.
    async fn next_change(
        engine: &Engine,
        stream: &mut ChangeStream,
    ) -> (Arc<OplogEntry>, ResumeToken) {
        loop {
            let event =
                tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(engine))
                    .await
                    .expect("timed out waiting for a change")
                    .expect("stream ended early");
            if let ChangeEvent::Change { entry, token, .. } = event
                && entry.kind.is_document()
            {
                return (entry, token);
            }
        }
    }

    /// A batch of large entries ends by their bytes, also within a commit, and nothing of that shows: every event comes
    /// once and in order, the token of each resumes with the next, and none claims an entry that is still to come.
    #[tokio::test]
    async fn a_batch_ends_by_the_bytes_of_its_entries_and_shows_no_seam() {
        const EVENTS: usize = 60;
        for policy in [MergePolicy::Document, MergePolicy::Field] {
            let dir = tempfile::tempdir().unwrap();
            let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let coll = engine.create_collection_with_policy("db", "c", policy, None).unwrap();
            let start = engine.next_arrival_seq().unwrap();
            // Ten in one commit, of which three are a batch; one that is more than a batch; and small ones.
            let third = "x".repeat(REPLAY_BATCH_BYTES / 3);
            let ten = (0..10).map(|id| doc! { "_id": id, "text": &third }).collect();
            engine.insert_many(&coll, ten).unwrap();
            engine.insert(&coll, doc! { "_id": 10, "text": third.repeat(7) }).unwrap();
            let small = (11..EVENTS as i32).map(|id| doc! { "_id": id }).collect();
            engine.insert_many(&coll, small).unwrap();

            let mut from = start;
            let mut batches = Vec::new();
            loop {
                let (entries, witnessed, last) = engine.read_arrival_batch(from, 1024).unwrap();
                let bytes: Vec<usize> =
                    entries.iter().map(|e| e.body.as_ref().unwrap().len()).collect();
                assert!(bytes[..bytes.len() - 1].iter().sum::<usize>() < REPLAY_BATCH_BYTES);
                batches.push(entries.len());
                // Only the read that has reached the end says what the stream has then taken.
                assert_eq!(witnessed.is_some(), batches.iter().sum::<usize>() == EVENTS);
                from = last.unwrap() + 1;
                if witnessed.is_some() {
                    break;
                }
            }
            assert_eq!(batches, [3, 3, 3, 2, 49], "{policy:?}");

            let all: Vec<i64> = (0..EVENTS as i64).collect();
            for reader in [Reader::Shown, Reader::WakeUp] {
                let options =
                    WatchOptions { start_at: Some(Hlc::ZERO), reader, ..Default::default() };
                let mut stream = engine.watch(WatchScope::Cluster, options).unwrap();
                let events = take(&engine, &mut stream, EVENTS).await;
                assert_eq!(doc_ids(&events), all, "{policy:?} {reader:?}");
                for (nth, event) in events.iter().enumerate() {
                    let ChangeEvent::Change { token, .. } = event else { panic!("{event:?}") };
                    if let Some(ChangeEvent::Change { entry: next, .. }) = events.get(nth + 1) {
                        let claimed = token.issued.as_ref().unwrap().delivered.get(engine.origin());
                        assert!(claimed < next.stamp.hlc, "{policy:?} {reader:?} {nth}");
                    }
                    let options = WatchOptions {
                        resume_after: Some(token.clone()),
                        reader,
                        ..Default::default()
                    };
                    let mut resumed = engine.watch(WatchScope::Cluster, options).unwrap();
                    let left = EVENTS - nth - 1;
                    // The small ones are one batch: a few of its tokens are enough.
                    if nth < 13 || left < 2 {
                        let rest = take(&engine, &mut resumed, left).await;
                        assert_eq!(doc_ids(&rest), all[nth + 1..], "{policy:?} {reader:?} {nth}");
                    }
                }
            }
        }
    }

    /// The batches of all open streams are held together to what the documents of one commit may take: the more streams, the
    /// shorter each, down to one entry.
    #[test]
    fn the_batches_of_many_streams_share_what_one_commit_may_take() {
        let (engine, coll, _dir) = setup();
        let start = engine.next_arrival_seq().unwrap();
        let text = "x".repeat(400_000);
        engine
            .insert_many(&coll, (0..30).map(|id| doc! { "_id": id, "text": &text }).collect())
            .unwrap();
        let of_a_batch = || engine.read_arrival_batch(start, 1024).unwrap().0.len();
        assert_eq!(of_a_batch(), 11, "nothing says what a commit may take");
        engine.set_merge_state_memory(16 << 20);
        let mut open = Vec::new();
        for (streams, entries) in [(0, 11), (2, 11), (4, 6), (16, 2), (30, 1), (100, 1)] {
            open.resize_with(streams, || {
                engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap()
            });
            assert_eq!(of_a_batch(), entries, "{streams} streams");
        }
        open.clear();
        assert_eq!(of_a_batch(), 11, "a stream that is closed counts no more");
    }

    /// Of many streams that are all behind no more make an event at one time than have a turn, though each does it on a
    /// thread of its own, where the read of its batch left it.
    #[test]
    fn many_streams_that_are_behind_work_in_their_turns() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        const STREAMS: usize = 40;
        const ENTRIES: usize = 6;
        const TURNS: usize = 3;
        let (engine, coll, _dir) = setup();
        let docs = (0..ENTRIES as i64).map(|id| doc! { "_id": id }).collect();
        engine.insert_many(&coll, docs).unwrap();
        // Among so many streams a batch is one entry.
        engine.set_merge_state_memory(2 * TURNS * REPLAY_BATCH_BYTES);
        let turns = engine.stream_turns().behind.available_permits();
        assert_eq!(turns, TURNS.min(std::thread::available_parallelism().unwrap().get()));
        let (at_work, most) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let shared = Arc::new((engine, at_work, most));
        let of = Arc::clone(&shared);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let streams: Vec<_> = (0..STREAMS)
                .map(|_| {
                    let of = Arc::clone(&of);
                    let options = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
                    let scope = WatchScope::Collection(coll.id);
                    let mut stream = of.0.watch(scope, options).unwrap();
                    tokio::spawn(stream.keep_turns().during(async move {
                        let (engine, at_work, most) = &*of;
                        let mut ids = Vec::new();
                        while ids.len() < ENTRIES {
                            let event = stream.next(engine).await.unwrap();
                            // What the member does with an event before it waits for the client.
                            most.fetch_max(at_work.fetch_add(1, SeqCst) + 1, SeqCst);
                            std::thread::sleep(std::time::Duration::from_millis(2));
                            at_work.fetch_sub(1, SeqCst);
                            ids.extend(doc_ids(&[event]));
                        }
                        ids
                    }))
                })
                .collect();
            for stream in streams {
                assert_eq!(stream.await.unwrap(), (0..ENTRIES as i64).collect::<Vec<_>>());
            }
        });
        let most = shared.2.load(SeqCst);
        assert!(most <= turns, "{most} streams made an event at one time");
        assert_eq!(shared.0.stream_turns().behind.available_permits(), turns);
    }

    /// A stream reads in its turn, and has none while it waits at the end of the log. Its reader does what it likes with the
    /// batch: the turn is over, or, where the reader keeps it, ends when that waits for anything.
    #[tokio::test]
    async fn a_stream_has_a_turn_only_while_it_reads() {
        let (engine, coll, _dir) = setup();
        let all = engine.stream_turns().behind.available_permits();
        assert!(all > 0);
        engine.insert_many(&coll, (0..3).map(|id| doc! { "_id": id }).collect()).unwrap();
        let options = || WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
        let scope = WatchScope::Collection(coll.id);
        let mut stream = engine.watch(scope.clone(), options()).unwrap();
        let mut other = engine.watch(scope, options()).unwrap();

        // The others have every turn: it waits, and an abandoned call loses nothing.
        let turns = engine.stream_turns().behind.acquire_many(all as u32).await.unwrap();
        for _ in 0..2 {
            let waits = std::time::Duration::from_millis(30);
            assert!(tokio::time::timeout(waits, stream.next(&engine)).await.is_err());
        }
        drop(turns);
        // One of a batch taken, and the rest not.
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), [0]);
        assert_eq!(engine.stream_turns().behind.available_permits(), all);
        assert_eq!(doc_ids(&take(&engine, &mut stream, 2).await), [1, 2]);
        // At the end of the log.
        {
            let mut waits = std::pin::pin!(stream.next(&engine));
            let soon = std::time::Duration::from_millis(30);
            assert!(tokio::time::timeout(soon, &mut waits).await.is_err());
            assert_eq!(engine.stream_turns().behind.available_permits(), all);
        }
        // This one's client reads one event and no more.
        let (sent, mut client) = tokio::sync::mpsc::channel(1);
        let mut slow = Box::pin(other.keep_turns().during(async {
            loop {
                let event = other.next(&engine).await.unwrap();
                assert_eq!(
                    engine.stream_turns().behind.available_permits(),
                    all - 1,
                    "it has a turn"
                );
                sent.send(event).await.unwrap();
            }
        }));
        let soon = std::time::Duration::from_millis(30);
        assert!(tokio::time::timeout(soon, &mut slow).await.is_err());
        assert_eq!(
            engine.stream_turns().behind.available_permits(),
            all,
            "and none while it waits"
        );
        assert!(client.try_recv().is_ok());
        drop(slow);
        engine.insert(&coll, doc! { "_id": 3 }).unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), [3]);
    }

    /// The end of the log is said once everything before it was handed over, and not while the stream waits for its turn.
    #[tokio::test]
    async fn the_end_of_the_log_is_not_a_wait_for_a_turn() {
        let (engine, coll, _dir) = setup();
        engine.insert_many(&coll, (0..2).map(|id| doc! { "_id": id }).collect()).unwrap();
        let options = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(coll.id), options).unwrap();
        let soon = std::time::Duration::from_millis(30);
        let all = engine.stream_turns().behind.available_permits() as u32;
        let turns = engine.stream_turns().behind.acquire_many(all).await.unwrap();
        assert!(tokio::time::timeout(soon, stream.next_or_end(&engine)).await.is_err());
        drop(turns);
        let mut before_the_end = Vec::new();
        while let Some(event) = stream.next_or_end(&engine).await.unwrap() {
            before_the_end.push(event);
        }
        assert_eq!(doc_ids(&before_the_end), [0, 1]);
        assert!(stream.next_or_end(&engine).await.unwrap().is_none(), "the end, asked again");
        // It goes on from there.
        engine.insert(&coll, doc! { "_id": 2 }).unwrap();
        let event = stream.next_or_end(&engine).await.unwrap().expect("an event");
        assert_eq!(doc_ids(&[event]), [2]);
        assert!(tokio::time::timeout(soon, stream.next(&engine)).await.is_err());
    }

    /// Streams that read all of the log keep none waiting that has read it, or was opened at its end, and the member's own
    /// workers wait for nobody.
    #[tokio::test]
    async fn a_stream_that_has_caught_up_does_not_wait_for_those_that_are_behind() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 0 }).unwrap();
        let scope = WatchScope::Collection(coll.id);
        let from_start =
            |reader| WatchOptions { start_at: Some(Hlc::ZERO), reader, ..Default::default() };
        let mut caught_up = engine.watch(scope.clone(), from_start(Reader::Shown)).unwrap();
        assert_eq!(doc_ids(&take(&engine, &mut caught_up, 1).await), [0]);
        let mut opened = engine.watch(scope.clone(), WatchOptions::default()).unwrap();
        let mut worker = engine.watch(WatchScope::Cluster, from_start(Reader::WakeUp)).unwrap();
        let mut behind = engine.watch(scope, from_start(Reader::Shown)).unwrap();
        let all = engine.stream_turns().behind.available_permits() as u32;
        let _turns = engine.stream_turns().behind.acquire_many(all).await.unwrap();

        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let soon = std::time::Duration::from_secs(20);
        for stream in [&mut caught_up, &mut opened] {
            let event = tokio::time::timeout(soon, stream.next(&engine)).await.expect("no wait");
            assert_eq!(doc_ids(&[event.unwrap()]), [1]);
        }
        tokio::time::timeout(soon, worker.next(&engine)).await.expect("no wait").unwrap();
        let waits = std::time::Duration::from_millis(30);
        assert!(tokio::time::timeout(waits, behind.next(&engine)).await.is_err());
    }

    /// A stream whose client says something meanwhile keeps its place in the line.
    #[tokio::test]
    async fn an_abandoned_call_does_not_lose_its_place_in_the_line() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 0 }).unwrap();
        let options = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(coll.id), options).unwrap();
        let _turn = stream.keep_turns();
        let soon = std::time::Duration::from_millis(30);
        let all = engine.stream_turns().behind.available_permits() as u32;
        let turns = engine.stream_turns().behind.acquire_many(all).await.unwrap();
        assert!(tokio::time::timeout(soon, stream.next(&engine)).await.is_err());
        let mut later = std::pin::pin!(engine.stream_turns().behind.acquire_many(all));
        assert!(tokio::time::timeout(soon, &mut later).await.is_err());
        assert!(tokio::time::timeout(soon, stream.next(&engine)).await.is_err());
        drop(turns);
        // The turn is this stream's, and who came after it has to wait.
        assert!(tokio::time::timeout(soon, &mut later).await.is_err());
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), [0]);
    }

    /// Whoever reads the log window after window names the last stamp it has, and is given that entry again. An entry that is
    /// more than a window on its own does not keep it there.
    #[test]
    fn a_window_comes_past_an_entry_that_is_larger_than_it() {
        let (engine, coll, _dir) = setup();
        let large = "x".repeat(50_000);
        for id in 0..9 {
            let text = if (3..6).contains(&id) { large.as_str() } else { "" };
            engine.insert(&coll, doc! { "_id": id, "text": text }).unwrap();
            // No two of them at stamps that follow each other: see the next test.
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let room = WindowRoom { entries: 100, bytes: 20_000 };
        let (mut from, mut given, mut windows) = (Hlc::ZERO, Vec::new(), Vec::new());
        loop {
            let window = engine
                .entries_for_delivery_passing(
                    from,
                    room,
                    WalkScope::Background,
                    |_| false,
                    |entry| !entry.kind.is_document(),
                    |_| true,
                )
                .unwrap();
            windows.push(window.entries.len());
            let new = window.entries.into_iter().filter(|entry| entry.stamp.hlc > from);
            given.extend(new.filter_map(|entry| entry.doc_id));
            if window.exhausted {
                break;
            }
            assert!(window.scanned_to > from, "it comes further: {windows:?}");
            from = window.scanned_to;
        }
        assert_eq!(given, (0..9).map(kimmy_core::DocId::Int64).collect::<Vec<_>>());
        assert_eq!(windows, [4, 2, 2, 2, 3], "each begins with the last of the one before");
    }

    /// The bytes end a window two stamps above where it began, and no sooner: whose place is raised only to the stamp before
    /// the end would stay where it was. The number of entries ends it anywhere, as before.
    #[test]
    fn a_window_ends_by_its_bytes_two_stamps_above_where_it_began() {
        let (engine, coll, _dir) = setup();
        // Stamps that follow each other, which those of a batch do only within one millisecond.
        let all: Vec<Hlc> =
            std::iter::successors(Some(Hlc::new(crate::physical_now_ms(), 0)), |at| {
                Some(at.successor())
            })
            .take(7)
            .collect();
        for (id, hlc) in (0i64..).zip(&all) {
            let entry = OplogEntry {
                stamp: Stamp::new(*hlc, NodeId::from_bytes([7; 16]), Epoch::ZERO),
                kind: OpKind::Insert,
                collection: coll.id,
                doc_id: Some(kimmy_core::DocId::Int64(id)),
                body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
                meta: None,
            };
            assert!(engine.apply_remote(&coll, &entry).unwrap(), "premise: applied");
        }
        let read = |from: Hlc, room: WindowRoom| {
            let scope = WalkScope::Background;
            let dropped = |entry: &OplogEntry| !entry.kind.is_document();
            engine
                .entries_for_delivery_passing(from, room, scope, |_| false, dropped, |_| true)
                .unwrap()
        };
        let logged = read(Hlc::ZERO, 100.into()).entries;
        assert_eq!(logged.iter().map(|e| e.stamp.hlc).collect::<Vec<_>>(), all, "premise");
        for (nth, from) in all.iter().enumerate() {
            let window = read(*from, WindowRoom { entries: 100, bytes: 1 });
            assert_eq!(window.entries.len(), 3.min(all.len() - nth), "{nth}");
            assert_eq!(window.exhausted, nth > all.len() - 3, "{nth}");
            assert_eq!(read(*from, WindowRoom { entries: 1, bytes: 1 }).entries.len(), 1, "{nth}");
        }
    }

    /// What is read to be counted comes without the documents.
    #[test]
    fn a_window_that_is_counted_holds_no_documents() {
        let (engine, coll, _dir) = setup();
        engine.insert_many(&coll, (0..5).map(|id| doc! { "_id": id }).collect()).unwrap();
        let budget = ExamineBudget { time: std::time::Duration::from_secs(60), rows: 100_000 };
        let scope = WalkScope::Request;
        let by_arrival = engine
            .entries_after_arrival_bounded(0, 4, scope, budget, |_, entry| entry.body.is_some())
            .unwrap();
        let by_arrival: Vec<_> = by_arrival.entries.into_iter().map(|(_, entry)| entry).collect();
        let dropped = |entry: &OplogEntry| entry.body.is_none();
        let by_stamp = engine
            .entries_for_delivery_bounded(Hlc::ZERO, 4, scope, budget, |_| false, dropped)
            .unwrap();
        for entries in [by_arrival, by_stamp.entries] {
            assert_eq!(entries.len(), 4);
            assert!(entries.iter().all(|entry| entry.body.is_none() && entry.meta.is_none()));
        }
    }

    /// A stream that does not come for what was written, because its client does not read, holds none of it: it is told
    /// that something was, and reads it from the log when it comes.
    #[tokio::test]
    async fn a_stream_that_does_not_come_for_its_entries_holds_none_of_them() {
        let (engine, coll, _dir) = setup();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        let quiet = std::time::Duration::from_millis(20);
        assert!(tokio::time::timeout(quiet, stream.next(&engine)).await.is_err(), "it waits");
        let mut live = engine.subscribe();
        engine.insert_many(&coll, (0..3).map(|id| doc! { "_id": id }).collect()).unwrap();
        for _ in 0..3 {
            let entry = Arc::downgrade(&live.try_recv().unwrap());
            assert!(entry.upgrade().is_none(), "nothing else keeps it");
        }
        assert_eq!(doc_ids(&take(&engine, &mut stream, 3).await), [0, 1, 2]);
    }

    /// What is written after a stream has read the log to its end, and before it waits, ends that wait at once.
    #[tokio::test]
    async fn what_is_written_between_a_streams_read_and_its_wait_is_not_waited_for() {
        let (engine, coll, _dir) = setup();
        let engine = Arc::new(engine);
        let scope = WatchScope::Collection(coll.id);
        let mut stream = engine.watch(scope, WatchOptions::default()).unwrap();
        let writer = Arc::clone(&engine);
        wait_seam::run_when_a_stream_next_waits(move || {
            writer.insert(&coll, doc! { "_id": 1 }).unwrap();
        });
        assert_eq!(doc_ids(&take(&engine, &mut stream, 1).await), [1]);
    }

    /// Every publication sends a wake-up, and a stream that has read them all is left with one for each. They cost it one
    /// read of the log between them, not one each.
    #[tokio::test]
    async fn the_wake_ups_of_entries_already_read_cost_one_read_between_them() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("db", "c").unwrap();
        let many = |from: i32| (from..from + 300).map(|id| doc! { "_id": id }).collect::<Vec<_>>();
        for options in [WatchOptions::default(), WatchOptions::wake_up(None)] {
            let mut stream = engine.watch(WatchScope::Cluster, options).unwrap();
            let from = engine.live_count(&coll).unwrap() as i32;
            let reads = || replay_seam::READS.with(std::cell::Cell::get);
            let before = reads();
            engine.insert_many(&coll, many(from)).unwrap();
            for id in from..from + 300 {
                let (entry, _) = next_change(&engine, &mut stream).await;
                assert_eq!(entry.doc_id, Some(kimmy_core::DocId::Int64(i64::from(id))));
            }
            let quiet = std::time::Duration::from_millis(50);
            assert!(tokio::time::timeout(quiet, stream.next(&engine)).await.is_err(), "no more");
            let read = reads() - before;
            assert!(read <= 4, "CLAIM: 300 entries, and {read} reads of the log");

            // And none is lost by it: a write after the stream has gone back to waiting wakes it.
            engine.insert(&coll, doc! { "_id": from + 300 }).unwrap();
            let (entry, _) = next_change(&engine, &mut stream).await;
            assert_eq!(entry.doc_id, Some(kimmy_core::DocId::Int64(i64::from(from + 300))));
        }
    }

    /// The reader that acts on entries is handed no document made for it: it meets every write of the member.
    #[tokio::test]
    async fn no_document_is_made_for_the_reader_that_acts_on_entries() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("db", "c").unwrap();
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::wake_up(None)).unwrap();
        engine.insert(&coll, doc! { "_id": 1, "v": "x" }).unwrap();
        let Some(ChangeEvent::Change { entry, shown, .. }) = stream.next(&engine).await else {
            panic!("a change");
        };
        assert_eq!(shown, Some(Shown { operation: "insert", document: None }));
        assert!(entry.document().unwrap().is_some(), "the entry carries it");
    }

    /// Document changes from `stream`, in delivery order, until every id in
    /// `wanted` has been delivered.
    async fn changes_until(
        engine: &Engine,
        stream: &mut ChangeStream,
        wanted: &[&str],
    ) -> Vec<Arc<OplogEntry>> {
        let mut delivered: Vec<Arc<OplogEntry>> = Vec::new();
        let id_of = |entry: &OplogEntry| match &entry.doc_id {
            Some(kimmy_core::DocId::String(s)) => s.clone(),
            other => format!("{other:?}"),
        };
        while !wanted.iter().all(|w| delivered.iter().any(|e| id_of(e) == *w)) {
            let seen: Vec<String> = delivered.iter().map(|e| id_of(e)).collect();
            let event =
                tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(engine))
                    .await
                    .unwrap_or_else(|_| {
                        panic!("timed out waiting for {wanted:?}; delivered {seen:?}")
                    })
                    .expect("stream ended early");
            if let ChangeEvent::Change { entry, .. } = event
                && entry.kind.is_document()
            {
                delivered.push(entry);
            }
        }
        delivered
    }

    fn ids(entries: &[Arc<OplogEntry>]) -> Vec<String> {
        entries
            .iter()
            .map(|e| match &e.doc_id {
                Some(kimmy_core::DocId::String(s)) => s.clone(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn a_token_for_a_write_the_resuming_member_superseded_resumes_without_a_gap() {
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();

        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "x", "v": 1 }).unwrap();
        let (written_on_a, token) = next_change(&a, &mut on_a).await;

        // B writes the same document later, so A's write loses there and B
        // never appends it: the token names an entry B will never hold.
        std::thread::sleep(std::time::Duration::from_millis(5));
        b.insert(&coll_b, doc! { "_id": "x", "v": 2 }).unwrap();
        b.insert(&coll_b, doc! { "_id": "y" }).unwrap();
        assert!(!b.apply_remote(&coll_b, &written_on_a).unwrap(), "A's write must lose on B");

        let mut on_b = b
            .watch(
                WatchScope::Collection(coll_b.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("the token resumes on B");
        let delivered = changes_until(&b, &mut on_b, &["x", "y"]).await;
        assert_eq!(
            ids(&delivered),
            vec!["x", "y"],
            "B's own write to x and its insert of y never reached the client through A"
        );
    }

    /// `a` wrote `x` (the write the token names), then, while the client was away,
    /// replaced it and wrote `z`; `b` is built from `a`'s snapshot, which carries `x` as
    /// it is now and never the version the token names. Returns `a`, `b`, the token
    /// `a` issued at `x`, and the collection.
    async fn a_member_built_from_a_snapshot_of_a_write_after_the_token()
    -> (Engine, Engine, ResumeToken, CollectionMeta, tempfile::TempDir, tempfile::TempDir) {
        let (a, coll, da) = setup();
        let dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&dir.path().join("kimmy.redb")).unwrap();

        let mut on_a = a.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        a.insert(&coll, doc! { "_id": "x", "v": 1 }).unwrap();
        let (_, token) = next_change(&a, &mut on_a).await;
        drop(on_a);

        a.replace(
            &coll,
            &kimmy_core::DocId::String("x".into()),
            doc! { "_id": "x", "v": 2 },
            false,
        )
        .unwrap();
        a.insert(&coll, doc! { "_id": "z" }).unwrap();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        (a, b, token, coll, da, dir)
    }

    #[tokio::test]
    async fn a_token_below_a_span_a_snapshot_gave_a_member_as_state_is_refused() {
        // Was `..._resumes_without_a_gap`: the client got the current version of every
        // document above its token. That is convergence of versions, not delivery of
        // events: a delete of a document the member never held, and every intermediate
        // version, are not here to send, and nothing says the client was sent them
        // (ADR-173's addendum, ADR-224). The client re-lists.
        let (_a, b, token, _coll, _da, _dir) =
            a_member_built_from_a_snapshot_of_a_write_after_the_token().await;
        assert!(!b.state_held().unwrap().is_empty(), "premise: b holds the span as state");

        let refused = b.watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );

        assert!(
            matches!(
                refused.err(),
                Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "a token below the span must be refused"
        );
    }

    #[tokio::test]
    async fn a_token_whose_vector_covers_the_span_resumes_on_the_member_built_from_the_snapshot() {
        // The same member, a client that had already read everything the snapshot
        // summarised: its vector covers the hole, so nothing the member holds only as
        // state lies above it. It resumes and receives what follows.
        let (a, b, _stale, coll, _da, _dir) =
            a_member_built_from_a_snapshot_of_a_write_after_the_token().await;
        let covering =
            ResumeToken::issued(newest_stamp(&a), a.origin(), a.version_vector().unwrap());
        let cb = b.get_collection("app", "docs").unwrap();
        assert_eq!(cb.id, coll.id, "premise: the same collection");
        b.insert(&cb, doc! { "_id": "after" }).unwrap();

        let mut stream = b
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(covering), ..Default::default() },
            )
            .expect("the token resumes on b");
        let delivered = changes_until(&b, &mut stream, &["after"]).await;

        assert_eq!(ids(&delivered), vec!["after"]);
    }

    #[tokio::test]
    async fn a_token_for_a_write_the_resuming_member_has_not_yet_received_waits_and_then_resumes_without_a_gap()
     {
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();
        b.insert(&coll_b, doc! { "_id": "b0" }).unwrap();

        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "a1" }).unwrap();
        let (first, _) = next_change(&a, &mut on_a).await;
        a.insert(&coll_a, doc! { "_id": "a2" }).unwrap();
        let (second, token) = next_change(&a, &mut on_a).await;

        // The client fails over to B before replication has carried A's writes
        // there, and B has taken a write of its own that never reached A. B does
        // not hold what the client was shown, so it answers "not yet", naming A
        // (N1).
        std::thread::sleep(std::time::Duration::from_millis(5));
        b.insert(&coll_b, doc! { "_id": "b1" }).unwrap();
        let waiting = b.watch(
            WatchScope::Collection(coll_b.id),
            WatchOptions { resume_after: Some(token.clone()), ..Default::default() },
        );
        assert_eq!(
            waiting.err().as_ref().and_then(super::not_yet_of),
            Some(vec![a.node_id()]),
            "B waits for A's writes"
        );

        // Replication catches up, and the same token resumes. a1 was delivered
        // before the token's own event and is not delivered again; a2 is the
        // token's event, which a member other than the issuer may repeat.
        assert!(b.apply_remote(&coll_b, &first).unwrap());
        assert!(b.apply_remote(&coll_b, &second).unwrap());
        let mut on_b = b
            .watch(
                WatchScope::Collection(coll_b.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("the token resumes on B");
        let delivered = changes_until(&b, &mut on_b, &["b0", "b1"]).await;
        assert_eq!(ids(&delivered), vec!["b0", "b1"], "neither of B's writes ever reached A");
        b.insert(&coll_b, doc! { "_id": "b2" }).unwrap();
        let after = ids(&changes_until(&b, &mut on_b, &["b2"]).await);
        assert!(!after.contains(&"a1".to_string()), "a1 was delivered before the token: {after:?}");
        assert!(after.iter().all(|id| id == "a2" || id == "b2"), "{after:?}");
    }

    /// The same world on the WAKE-UP reader, which shows no client a document and does not wait (N1): the
    /// resume opens on B BEFORE A's writes reach it, and nothing that arrives later is missed. The worker is handed
    /// every document entry at or after its resume's boundary (pair C), so a1, which the token covers, may come too.
    #[tokio::test]
    async fn a_wake_up_token_for_a_write_the_resuming_member_has_not_yet_received_resumes_without_a_gap()
     {
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();
        b.insert(&coll_b, doc! { "_id": "b0" }).unwrap();

        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "a1" }).unwrap();
        let (first, _) = next_change(&a, &mut on_a).await;
        a.insert(&coll_a, doc! { "_id": "a2" }).unwrap();
        let (second, token) = next_change(&a, &mut on_a).await;

        std::thread::sleep(std::time::Duration::from_millis(5));
        b.insert(&coll_b, doc! { "_id": "b1" }).unwrap();

        let mut on_b = b
            .watch(WatchScope::Collection(coll_b.id), WatchOptions::wake_up(Some(token)))
            .expect("the worker's token resumes on B at once");
        let delivered = changes_until(&b, &mut on_b, &["b0", "b1"]).await;
        assert_eq!(ids(&delivered), vec!["b0", "b1"], "neither of B's writes ever reached A");

        assert!(b.apply_remote(&coll_b, &first).unwrap());
        assert!(b.apply_remote(&coll_b, &second).unwrap());
        b.insert(&coll_b, doc! { "_id": "b2" }).unwrap();
        let after = ids(&changes_until(&b, &mut on_b, &["b2"]).await);
        assert!(
            after.contains(&"a2".to_string()) && after.contains(&"b2".to_string()),
            "nothing that arrived after the resume is missed: {after:?}"
        );
        assert!(after.iter().all(|id| ["a1", "a2", "b2"].contains(&id.as_str())), "{after:?}");
    }

    #[tokio::test]
    async fn a_single_stamp_token_naming_an_entry_this_member_lacks_resumes_after_its_stamp() {
        // What every member issued before 0.30.0, still accepted. It names an
        // entry this member does not hold, inside the retained range, and
        // resumes at the first entry stamped after it rather than at the tail.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": "before" }).unwrap();
        let unheld = later_by(newest_stamp(&engine), 1);
        std::thread::sleep(std::time::Duration::from_millis(10));
        engine.insert(&coll, doc! { "_id": "after" }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions {
                    resume_after: Some(ResumeToken::from_stamp(unheld)),
                    ..Default::default()
                },
            )
            .expect("the token resumes");
        let delivered = changes_until(&engine, &mut stream, &["after"]).await;
        assert_eq!(ids(&delivered), vec!["after"]);
    }

    fn first_retained_stamp(engine: &Engine) -> Stamp {
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        let (key, _) = oplog.first().unwrap().expect("a non-empty oplog");
        codec::decode_oplog_key(key.value()).unwrap()
    }

    #[tokio::test]
    async fn a_single_stamp_token_inside_what_retention_collected_is_refused_after_an_old_entry_arrives()
     {
        // Retention has collected entries up to S1. An entry stamped before them then
        // arrives (a delete of a document this member never held, by entries) and
        // becomes the oplog's first, so "older than the oldest retained entry" no longer
        // says where retention reached. A token inside what retention collected, above the old entry, names a span
        // whose events retention removed: it must be refused, not resumed with a silent
        // gap.
        let (engine, coll, _dir) = setup();
        let mut written = Vec::new();
        for i in 0..3i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
            written.push(newest_stamp(&engine));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                crate::gc::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        // Retention keeps the origin's newest entry and collected the first write.
        assert_eq!(first_retained_stamp(&engine), written[2], "premise");
        let between = written[0];
        let refused = |engine: &Engine| {
            matches!(
                engine
                    .watch(
                        WatchScope::Cluster,
                        WatchOptions {
                            resume_after: Some(ResumeToken::from_stamp(between)),
                            ..Default::default()
                        },
                    )
                    .err(),
                Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            )
        };
        assert!(refused(&engine), "premise: refused while the first retained entry is above it");

        let old = OplogEntry {
            stamp: Stamp::new(Hlc::new(1_000, 0), NodeId::from_bytes([7; 16]), Epoch::ZERO),
            kind: OpKind::Delete,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::Int64(99)),
            body: None,
            meta: None,
        };
        engine.apply_batch(std::slice::from_ref(&old)).unwrap();
        assert_eq!(first_retained_stamp(&engine), old.stamp, "premise: the old entry leads");

        assert!(
            refused(&engine),
            "still refused: retention reached past it, whatever leads the log"
        );
    }

    #[tokio::test]
    async fn a_single_stamp_token_above_everything_collected_still_resumes_after_an_old_entry_arrives()
     {
        // The recorded horizon only adds refusals where retention reached: a token above
        // every collected stamp lost nothing and resumes, whatever leads the log.
        let (engine, coll, _dir) = setup();
        for i in 0..3i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                crate::gc::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let newest = first_retained_stamp(&engine);
        let above_the_collected =
            Stamp::new(newest.hlc.predecessor(), engine.node_id(), engine.epoch());
        let old = OplogEntry {
            stamp: Stamp::new(Hlc::new(1_000, 0), NodeId::from_bytes([7; 16]), Epoch::ZERO),
            kind: OpKind::Delete,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::Int64(99)),
            body: None,
            meta: None,
        };
        engine.apply_batch(std::slice::from_ref(&old)).unwrap();
        assert_eq!(first_retained_stamp(&engine), old.stamp, "premise: the old entry leads");

        assert!(
            engine
                .watch(
                    WatchScope::Cluster,
                    WatchOptions {
                        resume_after: Some(ResumeToken::from_stamp(above_the_collected)),
                        ..Default::default()
                    },
                )
                .is_ok(),
            "nothing above this token was collected"
        );
    }

    #[tokio::test]
    async fn a_collected_record_above_what_was_witnessed_of_its_origin_refuses_nothing() {
        // The record is seeded from the coarse horizon on a database an earlier build
        // collected from, which can put an origin this member never saw above anything
        // it wrote. Nothing of it above what was witnessed can have been collected.
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1i64 }).unwrap();
        let held = newest_stamp(&engine);
        let stranger =
            Stamp::new(Hlc::new(u64::MAX / 2, 0), NodeId::from_bytes([9; 16]), Epoch::ZERO);
        let txn = engine.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        crate::engine::raise_version(&txn, tables::OPLOG_COLLECTED, &stranger).unwrap();
        txn.commit().unwrap();

        let token = Stamp::new(held.hlc.predecessor(), held.node, held.epoch);
        assert!(
            engine
                .watch(
                    WatchScope::Cluster,
                    WatchOptions {
                        resume_after: Some(ResumeToken::from_stamp(token)),
                        ..Default::default()
                    },
                )
                .is_ok()
        );
    }

    /// `a` wrote `old`, `y`, then deleted `y`, then wrote `z`; the client's tokens name
    /// the insert of `y`. `a`'s oplog is intact when `keep_a_oplog`, else aged out and
    /// `p` took `a`'s snapshot (so it holds the span as state and has no entry for the
    /// delete of `y`). Returns the member the client resumes on, the bare and the
    /// vector token at `y`.
    fn a_client_that_saw_y_and_a_member_to_resume_on(
        keep_a_oplog: bool,
    ) -> (Engine, ResumeToken, ResumeToken, Stamp, tempfile::TempDir, tempfile::TempDir) {
        let (a, coll, da) = setup();
        a.insert(&coll, doc! { "_id": "old" }).unwrap();
        a.insert(&coll, doc! { "_id": "y" }).unwrap();
        let at_y = newest_stamp(&a);
        let issued = ResumeToken::issued(at_y, a.origin(), a.version_vector().unwrap());
        assert!(a.delete(&coll, &kimmy_core::DocId::String("y".into())).unwrap());
        a.insert(&coll, doc! { "_id": "z" }).unwrap();
        let dir = tempfile::tempdir().unwrap();
        if keep_a_oplog {
            return (a, ResumeToken::from_stamp(at_y), issued, at_y, da, dir);
        }
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        let p = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                p.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert!(!p.state_held().unwrap().is_empty(), "premise: p holds a hole");
        (p, ResumeToken::from_stamp(at_y), issued, at_y, da, dir)
    }

    /// The document entries delivered to a client resuming with `token`, in a short window.
    async fn resumed_with(engine: &Engine, token: ResumeToken) -> Result<Vec<String>> {
        let mut stream = engine.watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), ..Default::default() },
        )?;
        let mut seen = Vec::new();
        while let Ok(Some(event)) =
            tokio::time::timeout(std::time::Duration::from_millis(400), stream.next(engine)).await
        {
            if let ChangeEvent::Change { entry, .. } = event
                && entry.kind.is_document()
            {
                seen.push(format!("{:?}:{:?}", entry.kind, entry.doc_id));
            }
        }
        Ok(seen)
    }

    fn is_expired<T: std::fmt::Debug>(outcome: &Result<T>) -> bool {
        matches!(outcome, Err(StorageError::Core(kimmy_core::Error::ResumeTokenExpired)))
    }

    #[tokio::test]
    async fn a_bare_stamp_token_inside_a_state_held_hole_is_refused() {
        let (p, token, _issued, _at_y, _da, _dir) =
            a_client_that_saw_y_and_a_member_to_resume_on(false);
        let outcome = resumed_with(&p, token).await;
        assert!(is_expired(&outcome), "a token inside a hole must be refused, got {outcome:?}");
    }

    #[tokio::test]
    async fn a_vector_token_inside_a_state_held_hole_is_refused() {
        let (p, _bare, issued, _at_y, _da, _dir) =
            a_client_that_saw_y_and_a_member_to_resume_on(false);
        let outcome = resumed_with(&p, issued).await;
        assert!(is_expired(&outcome), "a token inside a hole must be refused, got {outcome:?}");
    }

    #[tokio::test]
    async fn the_same_tokens_resume_on_the_member_whose_oplog_is_intact_and_get_the_delete() {
        // The control: on `a`, with the delete an entry above both tokens, nothing is
        // withheld, which is what the refusal above protects.
        let (a, bare, issued, _at_y, _da, _dir) =
            a_client_that_saw_y_and_a_member_to_resume_on(true);
        for (name, token) in [("bare", bare), ("vector", issued)] {
            let delivered = resumed_with(&a, token).await.unwrap_or_else(|e| panic!("{name}: {e}"));
            assert!(
                delivered.iter().any(|d| d.starts_with("Delete:") && d.contains("\"y\"")),
                "{name}: the delete of y is delivered: {delivered:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_token_above_every_hole_stamp_still_resumes_on_a_member_that_holds_one() {
        let (p, _bare, _issued, _at_y, _da, _dir) =
            a_client_that_saw_y_and_a_member_to_resume_on(false);
        let top = p.state_held().unwrap();
        let (origin, hlc) = top.iter().next().expect("a hole");
        let above = Stamp::new(hlc.successor(), origin.node, origin.epoch);
        let delivered = resumed_with(&p, ResumeToken::from_stamp(above)).await;
        assert!(delivered.is_ok(), "nothing above this token is held only as state: {delivered:?}");
    }

    #[tokio::test]
    async fn a_held_bare_token_inside_a_state_held_hole_is_refused() {
        // The reviewer's probe: the token names an entry the member HOLDS (a live
        // document the snapshot carried), with a delete of another document above it that
        // the member never held.
        let (a, coll, _da) = setup();
        a.insert(&coll, doc! { "_id": "y" }).unwrap();
        a.insert(&coll, doc! { "_id": "w" }).unwrap();
        let at_w = newest_stamp(&a);
        assert!(a.delete(&coll, &kimmy_core::DocId::String("y".into())).unwrap());
        a.insert(&coll, doc! { "_id": "z" }).unwrap();
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let p = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                p.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert!(p.arrival_of(&at_w).unwrap().is_some(), "premise: p holds the entry at w");
        assert!(!p.state_held().unwrap().is_empty(), "premise: and a hole above it");

        let outcome = resumed_with(&p, ResumeToken::from_stamp(at_w)).await;

        assert!(is_expired(&outcome), "a held token below a hole must be refused: {outcome:?}");
    }

    #[tokio::test]
    async fn a_held_late_entry_with_collected_events_above_it_is_refused() {
        let (engine, coll, _dir) = setup();
        let mut written = Vec::new();
        for i in 0..3i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
            written.push(newest_stamp(&engine));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                crate::gc::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let late = OplogEntry {
            stamp: Stamp::new(Hlc::new(1_000, 0), NodeId::from_bytes([7; 16]), Epoch::ZERO),
            kind: OpKind::Delete,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::Int64(99)),
            body: None,
            meta: None,
        };
        engine.apply_batch(std::slice::from_ref(&late)).unwrap();
        assert!(engine.arrival_of(&late.stamp).unwrap().is_some(), "premise: held");
        assert!(written[1] > late.stamp, "premise: collected events lie above it");

        let outcome = resumed_with(&engine, ResumeToken::from_stamp(late.stamp)).await;

        assert!(is_expired(&outcome), "a held token below collected events must be refused");
    }

    #[tokio::test]
    async fn an_ordinary_held_bare_token_still_resumes() {
        // No hole, and nothing collected above it: with nothing collected at all, and
        // after a collection whose horizon lies below the token.
        let (engine, coll, _dir) = setup();
        let mut written = Vec::new();
        for i in 0..3i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
            written.push(newest_stamp(&engine));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(
            resumed_with(&engine, ResumeToken::from_stamp(written[0])).await.is_ok(),
            "nothing collected"
        );
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                crate::gc::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        assert!(engine.arrival_of(&written[2]).unwrap().is_some(), "premise: the newest is kept");
        assert!(
            resumed_with(&engine, ResumeToken::from_stamp(written[2])).await.is_ok(),
            "the horizon lies below the token"
        );
    }

    #[tokio::test]
    async fn a_token_exactly_at_the_collected_horizon_resumes() {
        // The client has seen the event the horizon stamp names, so nothing it lacks was
        // collected. A late old entry leads the oplog so the first key does not decide.
        let (engine, coll, _dir) = setup();
        let mut written = Vec::new();
        for i in 0..3i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
            written.push(newest_stamp(&engine));
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        engine
            .collect_garbage_at(
                crate::engine::physical_now_ms() + 1_000_000_000,
                crate::gc::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let late = OplogEntry {
            stamp: Stamp::new(Hlc::new(1_000, 0), NodeId::from_bytes([7; 16]), Epoch::ZERO),
            kind: OpKind::Delete,
            collection: coll.id,
            doc_id: Some(kimmy_core::DocId::Int64(99)),
            body: None,
            meta: None,
        };
        engine.apply_batch(std::slice::from_ref(&late)).unwrap();
        let horizon = engine.oplog_collected().unwrap().get(engine.origin());
        assert_eq!(horizon, written[1].hlc, "premise: retention reached the second write");

        let outcome = resumed_with(&engine, ResumeToken::from_stamp(written[1])).await;

        assert!(outcome.is_ok(), "a token at the horizon stamp resumes: {outcome:?}");
    }

    #[tokio::test]
    async fn a_token_exactly_at_the_top_of_a_hole_resumes() {
        // The last event of the span is a delete the member never held, and the client's
        // token names it: it has seen everything the member holds only as state.
        let (a, coll, _da) = setup();
        a.insert(&coll, doc! { "_id": "old" }).unwrap();
        a.insert(&coll, doc! { "_id": "y" }).unwrap();
        assert!(a.delete(&coll, &kimmy_core::DocId::String("y".into())).unwrap());
        let top = newest_stamp(&a);
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let p = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let mut progress = crate::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                p.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert_eq!(p.state_held().unwrap().get(a.origin()), top.hlc, "premise: top of the hole");
        assert!(p.arrival_of(&top).unwrap().is_none(), "premise: not held");

        let outcome = resumed_with(&p, ResumeToken::from_stamp(top)).await;

        assert!(outcome.is_ok(), "a token at the hole's top resumes: {outcome:?}");
    }

    #[tokio::test]
    async fn a_token_naming_an_entry_a_rewind_discarded_is_refused() {
        let (engine, coll, _dir) = setup();
        let mut stream = engine.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": "kept" }).unwrap();
        next_change(&engine, &mut stream).await;
        let until = newest_stamp(&engine).hlc;
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.insert(&coll, doc! { "_id": "undone" }).unwrap();
        let (_, token) = next_change(&engine, &mut stream).await;
        drop(stream);

        engine.rewind_to(until).unwrap();

        // The client saw an event the database no longer holds. Nothing after
        // it can be delivered as a continuation of what the client saw.
        let refused = engine.watch(
            WatchScope::Cluster,
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(
            matches!(
                refused.err(),
                Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "a token naming a rewound entry must be refused"
        );
    }

    #[tokio::test]
    async fn a_token_claims_nothing_its_stream_had_read_but_not_yet_handed_over() {
        // One read returns both writes and reaches the tail. The token for the
        // first cannot claim the second: the client may never get it.
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();
        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "a1" }).unwrap();
        a.insert(&coll_a, doc! { "_id": "a2" }).unwrap();
        let (first, token) = next_change(&a, &mut on_a).await;
        let (second, _) = next_change(&a, &mut on_a).await;
        assert_eq!(ids(&[first.clone(), second.clone()]), vec!["a1", "a2"]);
        drop(on_a);

        // B takes a1 first: the client was shown it, and a SHOWN resume is served only where that is held (N1).
        // a2 still reaches B only after the resume.
        assert!(b.apply_remote(&coll_b, &first).unwrap());
        let mut on_b = b
            .watch(
                WatchScope::Collection(coll_b.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        assert!(b.apply_remote(&coll_b, &second).unwrap());
        changes_until(&b, &mut on_b, &["a2"]).await;
    }

    /// The same claim where B HOLDS a2 at the resume, below the resume's boundary, so that only the token's vector
    /// decides whether a2 is sent: the lowering to B's witnessed vector (V1) uncovers nothing B holds. a1, the
    /// token's own event, may be sent again by a member other than the issuer.
    #[tokio::test]
    async fn a_token_claims_nothing_its_stream_had_read_but_not_yet_handed_over_where_the_member_holds_it()
     {
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();
        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "a1" }).unwrap();
        a.insert(&coll_a, doc! { "_id": "a2" }).unwrap();
        let (first, token) = next_change(&a, &mut on_a).await;
        let (second, _) = next_change(&a, &mut on_a).await;
        assert_eq!(ids(&[first.clone(), second.clone()]), vec!["a1", "a2"]);
        drop(on_a);

        assert!(b.apply_remote(&coll_b, &first).unwrap());
        assert!(b.apply_remote(&coll_b, &second).unwrap());
        assert!(
            token.issued.as_ref().is_some_and(
                |issued| issued.delivered.get(second.stamp.origin()) < second.stamp.hlc
            ),
            "CLAIM: the token does not claim a2: it claims nothing its stream read but did not hand over"
        );
        let mut on_b = b
            .watch(
                WatchScope::Collection(coll_b.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        let mut sent = Vec::new();
        while let Ok(Some(ChangeEvent::Change { entry, .. })) =
            tokio::time::timeout(std::time::Duration::from_millis(700), on_b.next(&b)).await
        {
            if entry.kind.is_document() {
                sent.push(entry);
            }
        }
        assert!(
            ids(&sent).contains(&"a2".to_string()),
            "CLAIM: a2, which the token does not claim, is sent: {:?}",
            ids(&sent)
        );
    }

    #[tokio::test]
    async fn a_token_from_another_member_is_refused_where_this_member_collected_past_it() {
        let collect = |engine: &Engine| {
            engine
                .collect_garbage_at(
                    crate::physical_now_ms() + 1_000_000_000,
                    crate::RetentionPolicy::new(0, 24 * 60 * 60),
                )
                .unwrap();
        };
        let (a, coll_a, _da) = setup();
        let (b, coll_b, _db) = setup();

        // A has taken B's first write, so a stream opened on A claims it.
        b.insert(&coll_b, doc! { "_id": "b1" }).unwrap();
        let b1 = b.read_arrival_from(0, 100).unwrap().pop().unwrap();
        a.apply_remote(&coll_a, &b1).unwrap();
        let mut on_a = a.watch(WatchScope::Collection(coll_a.id), WatchOptions::default()).unwrap();
        a.insert(&coll_a, doc! { "_id": "a1" }).unwrap();
        let (a1, _) = next_change(&a, &mut on_a).await;
        // B takes a1, which the client was shown: a SHOWN resume is served only where that is held (N1). B's
        // retention then collects a1 too, so the token is taken past a1's batch, from an index of A's (an event with no
        // document, which adds nothing to H): its vector covers a1, and only what the client lacks can refuse it. The
        // index's token is engine-level (the API renders no DDL event, so no client is handed one); its vector is the one
        // a document event's token in a later batch would carry.
        assert!(b.apply_remote(&coll_b, &a1).unwrap());
        a.create_index("app", "docs", vec![crate::meta::IndexField::ascending("n")], false, None)
            .unwrap();
        let token = loop {
            let event = tokio::time::timeout(std::time::Duration::from_secs(5), on_a.next(&a))
                .await
                .expect("timed out waiting for the index")
                .expect("stream ended early");
            if let ChangeEvent::Change { entry, token, .. } = event
                && !entry.kind.is_document()
            {
                break token;
            }
        };
        assert!(
            token
                .issued
                .as_ref()
                .is_some_and(|i| i.delivered.get(a1.stamp.origin()) >= a1.stamp.hlc),
            "premise: the token's vector covers a1"
        );

        // B collects exactly what the token claims of it: b1, and its
        // collection's creation below it. The client has all of that.
        b.insert(&coll_b, doc! { "_id": "b2" }).unwrap();
        collect(&b);
        let mut on_b = b
            .watch(
                WatchScope::Collection(coll_b.id),
                WatchOptions { resume_after: Some(token.clone()), ..Default::default() },
            )
            .expect("nothing the client lacks has been collected");
        assert_eq!(ids(&changes_until(&b, &mut on_b, &["b2"]).await), vec!["b2"]);
        drop(on_b);

        // One more write, and B collects b2, which the client was never sent.
        b.insert(&coll_b, doc! { "_id": "b3" }).unwrap();
        collect(&b);
        let refused = b.watch(
            WatchScope::Collection(coll_b.id),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(
            matches!(
                refused.err(),
                Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "b2 is gone from B, and the client was never sent it"
        );
    }

    /// A token for "t", issued by a stream of `engine`; then a replicated write stamped below
    /// "t" but taken in after it, a local write after that, and a rewind to "t" that undoes the
    /// local one and keeps the other two. The engine is returned still open.
    async fn a_token_issued_before_a_rewind(
        path: &std::path::Path,
    ) -> (Engine, CollectionMeta, ResumeToken) {
        let engine = Engine::open(path).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": "t" }).unwrap();
        let (t, token) = next_change(&engine, &mut stream).await;
        drop(stream);
        engine.apply_remote(&coll, &remote_entry(&coll, "late", t.stamp.hlc.wall_ms - 1)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.insert(&coll, doc! { "_id": "undone" }).unwrap();
        engine.rewind_to(t.stamp.hlc).unwrap();
        (engine, coll, token)
    }

    #[tokio::test]
    async fn a_rewind_leaves_the_issuing_members_order_as_its_streams_saw_it() {
        // A replicated write stamped below the token's entry but taken in after
        // it. A rewind that keeps both must not reorder them, or the issuing
        // member resumes past it. The rewind clears the epoch row, which only a
        // reopened engine notices (`rewind_to`): this engine keeps writing, and
        // issuing, under the epoch it had, so it is still the token's issuer.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (engine, coll, token) = a_token_issued_before_a_rewind(&path).await;
        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("the token's entry survived the rewind");
        assert_eq!(ids(&changes_until(&engine, &mut stream, &["late"]).await), vec!["late"]);
    }

    /// After a rewind and a restart, a token issued before is **foreign**: the restart mints a
    /// new epoch (D13), the token's issuer is the origin of the old one (U3), and an origin that
    /// is no longer this member's names an arrival order this member no longer keeps. So the
    /// token resumes through its vector, not as an exact position, and the stream may deliver
    /// an entry the client already has ("t", here). That is at-least-once: the consumer
    /// deduplicates. Before epochs the same restart resumed exactly.
    #[tokio::test]
    async fn after_a_rewind_and_a_restart_a_token_issued_before_is_foreign_and_may_redeliver() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (before, token) = {
            let (engine, _, token) = a_token_issued_before_a_rewind(&path).await;
            (engine.origin(), token)
        };

        let engine = Engine::open(&path).unwrap();
        assert_ne!(engine.origin(), before, "the restart minted a new epoch");
        assert_eq!(engine.origin().node, before.node);
        assert_eq!(token.issued.as_ref().map(|i| i.by), Some(before));
        let coll = engine.get_collection("app", "docs").unwrap();
        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("the token's entry survived the rewind");
        assert_eq!(
            ids(&changes_until(&engine, &mut stream, &["late"]).await),
            vec!["t", "late"],
            "through the vector: the entry the client has is delivered again"
        );
    }

    #[tokio::test]
    async fn a_hole_a_rewind_leaves_in_the_arrival_index_is_read_across_once() {
        // The mirror order of the rebuild test above: after the token's entry,
        // a local write stamped after it, then a replicated one stamped before
        // it. The rewind discards the first and keeps the second, leaving a
        // hole in the arrival positions between the token's entry and the
        // replicated one.
        let (engine, coll, _dir) = setup();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": "t" }).unwrap();
        let (t, token) = next_change(&engine, &mut stream).await;
        drop(stream);
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.insert(&coll, doc! { "_id": "undone" }).unwrap();
        engine.apply_remote(&coll, &remote_entry(&coll, "late", t.stamp.hlc.wall_ms - 1)).unwrap();
        engine.rewind_to(t.stamp.hlc).unwrap();
        engine.insert(&coll, doc! { "_id": "marker" }).unwrap();
        engine.insert(&coll, doc! { "_id": "after" }).unwrap();

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("the token's entry survived the rewind");
        let mut delivered = ids(&changes_until(&engine, &mut stream, &["after"]).await);
        // One write more, taken only once everything above is delivered: a read
        // put back inside the last one delivers its tail again before this.
        engine.insert(&coll, doc! { "_id": "final" }).unwrap();
        delivered.extend(ids(&changes_until(&engine, &mut stream, &["final"]).await));
        assert_eq!(
            delivered,
            vec!["late", "marker", "after", "final"],
            "each entry after the token once, across the hole"
        );
    }

    #[tokio::test]
    async fn a_rewound_entry_a_peer_sends_back_stays_refused() {
        let (engine, coll, _dir) = setup();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": "kept" }).unwrap();
        next_change(&engine, &mut stream).await;
        let until = newest_stamp(&engine).hlc;
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.insert(&coll, doc! { "_id": "undone" }).unwrap();
        let (undone, token) = next_change(&engine, &mut stream).await;
        drop(stream);
        engine.rewind_to(until).unwrap();

        // A peer that still holds it sends it back. The rewind left no tombstone
        // (ADR-246), so it is held here again, at a new place in the arrival
        // order: the token naming it still describes history this member rewound
        // away, and stays refused.
        assert!(engine.apply_remote(&coll, &undone).unwrap(), "held again");
        let refused = engine.watch(
            WatchScope::Collection(coll.id),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(matches!(
            refused.err(),
            Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
        ));
    }

    #[tokio::test]
    async fn a_token_from_another_member_resumes_on_a_recreated_collection_by_the_drops_stamp() {
        let (engine, coll, _dir) = setup();
        let elsewhere = engine.create_collection("app", "elsewhere").unwrap();
        let before_the_drop = newest_stamp(&engine).hlc.wall_ms;
        // Arrived before the drop, above anything the issuing member had sent:
        // a write to another collection, which puts this member's start below
        // the drop, and a third member's write to the old incarnation.
        engine.apply_remote(&elsewhere, &remote_entry(&elsewhere, "y", before_the_drop)).unwrap();
        engine.apply_remote(&coll, &remote_entry(&coll, "old", before_the_drop)).unwrap();
        engine.drop_collection("app", "docs").unwrap();
        let dropped_at = newest_stamp(&engine);
        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! { "_id": "n1" }).unwrap();

        assert_eq!(
            engine.get_collection("app", "docs").unwrap().incarnation_floor,
            Some(dropped_at.hlc),
            "premise: the creation took the drop as its floor"
        );
        // The issuing member had sent everything of this member's through the
        // drop. Its token is stamped one tick above the drop: the floor refuses
        // one at the drop's own `Hlc`.
        let mut delivered = VersionVector::new();
        delivered.insert(dropped_at.origin(), dropped_at.hlc);
        let issuer = Origin::new(NodeId::generate(), Epoch::ZERO);
        let token = ResumeToken::issued(
            Stamp::new(dropped_at.hlc.successor(), dropped_at.node, dropped_at.epoch),
            issuer,
            delivered.clone(),
        );

        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("a token from this incarnation resumes");
        assert_eq!(
            ids(&changes_until(&engine, &mut stream, &["n1"]).await),
            vec!["n1"],
            "nothing from the dropped incarnation"
        );

        // A vector that covers the drop does not resume a token stamped at it.
        let at_the_drop = engine.watch(
            WatchScope::Collection(coll.id),
            WatchOptions {
                resume_after: Some(ResumeToken::issued(dropped_at, issuer, delivered)),
                ..Default::default()
            },
        );
        assert!(
            matches!(
                at_the_drop,
                Err(crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "CLAIM: a token at the drop's stamp is refused: {:?}",
            at_the_drop.as_ref().err()
        );
    }

    /// A member's report of a document it filed unkeyed is its own and no peer
    /// serves it, so a resume token's vector covering its stamp says nothing of
    /// whether the client was sent it: it is delivered, where the document write
    /// the vector covers is passed over (ADR-173, ADR-258).
    #[tokio::test]
    async fn a_resume_whose_vector_covers_an_unkeyed_report_still_delivers_it() {
        let (engine, _coll, _dir) = setup();
        engine
            .create_index(
                "app",
                "docs",
                vec![
                    crate::meta::IndexField::ascending("a"),
                    crate::meta::IndexField::ascending("b"),
                ],
                false,
                Some("ab".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let now = crate::physical_now_ms();
        // Not covered by the token, and arriving first: where the resume starts.
        engine.apply_remote(&coll, &remote_entry(&coll, "first", now - 10_000)).unwrap();
        let mut unkeyed = remote_entry(&coll, "u", now - 9_000);
        unkeyed.body =
            Some(bson::serialize_to_vec(&doc! { "_id": "u", "a": [1, 2], "b": [3, 4] }).unwrap());
        engine.apply_remote(&coll, &unkeyed).unwrap();
        let report = newest_stamp(&engine);
        assert_eq!(report.node, engine.node_id(), "the report is this member's own");

        let mut delivered = VersionVector::new();
        delivered.insert(unkeyed.stamp.origin(), unkeyed.stamp.hlc);
        delivered.insert(report.origin(), report.hlc);
        let token =
            ResumeToken::issued(report, Origin::new(NodeId::generate(), Epoch::ZERO), delivered);
        let mut stream = engine
            .watch(
                WatchScope::Cluster,
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();
        let mut seen = Vec::new();
        while let Ok(Some(event)) =
            tokio::time::timeout(std::time::Duration::from_millis(400), stream.next(&engine)).await
        {
            if let ChangeEvent::Change { entry, .. } = event {
                seen.push((entry.kind, entry.doc_id.clone()));
            }
        }
        assert_eq!(
            seen,
            vec![
                (OpKind::Insert, Some(kimmy_core::DocId::String("first".into()))),
                (OpKind::UnkeyedDocument, None)
            ],
            "the covered document write is passed over and its report is not"
        );
    }

    #[tokio::test]
    async fn a_seeded_retention_record_does_not_refuse_a_token_covering_a_quiet_origin() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (quiet, newest) = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "docs").unwrap();
            // An origin that wrote once and went quiet.
            let quiet = remote_entry(&coll, "quiet", newest_stamp(&engine).hlc.wall_ms);
            engine.apply_remote(&coll, &quiet).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
            engine.insert(&coll, doc! { "_id": "b1" }).unwrap();
            engine.insert(&coll, doc! { "_id": "b2" }).unwrap();
            engine
                .collect_garbage_at(
                    crate::physical_now_ms() + 1_000_000_000,
                    crate::RetentionPolicy::new(0, 24 * 60 * 60),
                )
                .unwrap();
            let newest = newest_stamp(&engine);
            // What an earlier build left behind: the horizon, no record. The
            // next start seeds every origin, the quiet one included, with it.
            let db = engine.db();
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::OPLOG_COLLECTED).unwrap().retain(|_, _| false).unwrap();
            txn.commit().unwrap();
            (quiet, newest)
        };
        let engine = Engine::open(&path).unwrap();
        assert!(
            engine.oplog_collected().unwrap().get(quiet.stamp.origin()) > quiet.stamp.hlc,
            "the fixture must seed the quiet origin above its only write"
        );

        // A token whose vector holds everything the quiet origin ever wrote,
        // and everything of this member's.
        let mut delivered = VersionVector::new();
        delivered.insert(quiet.stamp.origin(), quiet.stamp.hlc);
        delivered.insert(newest.origin(), newest.hlc);
        let token =
            ResumeToken::issued(newest, Origin::new(NodeId::generate(), Epoch::ZERO), delivered);
        let coll = engine.get_collection("app", "docs").unwrap();
        engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .expect("nothing the client lacks was collected");
    }

    #[tokio::test]
    async fn a_token_this_member_issued_is_refused_once_its_entry_is_collected() {
        let (engine, coll, _dir) = setup();
        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        engine.insert(&coll, doc! { "_id": "e1" }).unwrap();
        let (_, token) = next_change(&engine, &mut stream).await;
        drop(stream);
        engine.insert(&coll, doc! { "_id": "e2" }).unwrap();
        engine.insert(&coll, doc! { "_id": "e3" }).unwrap();
        engine
            .collect_garbage_at(
                crate::physical_now_ms() + 1_000_000_000,
                crate::RetentionPolicy::new(0, 24 * 60 * 60),
            )
            .unwrap();

        let refused = engine.watch(
            WatchScope::Collection(coll.id),
            WatchOptions { resume_after: Some(token), ..Default::default() },
        );
        assert!(
            matches!(
                refused.err(),
                Some(StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
            ),
            "e2 was collected before the client was sent it"
        );
    }

    /// A token another member issued, covering nothing: the resume that walks
    /// the arrival index (round 0420's stall).
    fn foreign_token(engine: &Engine) -> ResumeToken {
        let first =
            engine.read_oplog_from(Hlc::ZERO, 1, crate::WalkScope::Background).unwrap().remove(0);
        ResumeToken::issued(
            first.stamp,
            Origin::new(NodeId::generate(), Epoch::ZERO),
            VersionVector::new(),
        )
    }

    /// Run `step` on the runtime's one worker, with `hook` installed to hold the
    /// storage read it reaches, and return when a task spawned while the read
    /// was held was polled, and when `step` finished.
    ///
    /// One worker, as in ADR-153's own test: the smallest runtime on which
    /// "the other task ran during the read" and "it ran after" are different
    /// observations. `started` is raised inside the held read, so once the test
    /// body sees it the worker is in the read, not before it.
    async fn polled_and_finished<F>(
        install: impl FnOnce(Box<dyn FnOnce() + Send>),
        step: F,
    ) -> (std::time::Instant, std::time::Instant)
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        use std::sync::atomic::{AtomicBool, Ordering};
        let started = Arc::new(AtomicBool::new(false));
        install(Box::new({
            let started = Arc::clone(&started);
            move || {
                started.store(true, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(300));
            }
        }));
        let stepping = tokio::spawn(async move {
            step.await;
            std::time::Instant::now()
        });
        while !started.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        let bystander = tokio::spawn(async { std::time::Instant::now() });
        let polled = bystander.await.unwrap();
        let finished = stepping.await.unwrap();
        (polled, finished)
    }

    /// Resolving where a stream starts gives its worker up while it reads.
    ///
    /// A resume on a member that did not issue the token walks the arrival
    /// index before `watch` returns, and the HTTP handler answers the upgrade
    /// only after that. Inline on the worker, a walk of a large cold index held
    /// it for 30 s and more in round 0420, and every task queued behind it with
    /// it. The walk runs under `blocking` inside `watch`, so every caller —
    /// the handler and the embedding worker alike — gets it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_task_spawned_during_a_resume_resolve_is_polled_before_the_resolve_ends() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let engine = Arc::new(engine);
        let token = foreign_token(&engine);

        let (polled, finished) =
            polled_and_finished(|hook| engine.during_next_watch_resolve(hook), {
                let engine = Arc::clone(&engine);
                async move {
                    let options = WatchOptions { resume_after: Some(token), ..Default::default() };
                    engine.watch(WatchScope::Collection(coll.id), options).unwrap();
                }
            })
            .await;
        assert!(
            polled < finished,
            "the bystander was polled {:?} after the resolve ended: the resolve held the only \
             worker",
            polled - finished
        );
    }

    /// A replay read gives its worker up too.
    ///
    /// One call of `next` can read batch after batch without awaiting: a stream
    /// resumed from another member's token passes over everything its token
    /// covers, and a scoped stream everything out of scope.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_task_spawned_during_a_replay_read_is_polled_before_the_read_ends() {
        let (engine, coll, _dir) = setup();
        engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        let engine = Arc::new(engine);
        let options = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(coll.id), options).unwrap();

        let (polled, finished) =
            polled_and_finished(|hook| engine.during_next_replay_read(hook), {
                let engine = Arc::clone(&engine);
                async move {
                    assert!(stream.next(&engine).await.is_some(), "the insert is replayed");
                }
            })
            .await;
        assert!(
            polled < finished,
            "the bystander was polled {:?} after the replay read ended: the read held the only \
             worker",
            polled - finished
        );
    }

    /// A replay that passes over batch after batch gives its task up between
    /// batches, rather than reading to the tail in one poll.
    ///
    /// A collection stream passes over every entry of another collection, so
    /// with more batches of those than a task's budget allows, one poll of
    /// `next` used to read them all before it first returned `Pending`. The
    /// budget point stops it part way: the caller's `select!` gets to poll its
    /// other branch, and the pump sees a client that has gone. Counted, not
    /// timed: the poll either stopped short of the tail or it did not.
    #[tokio::test]
    async fn one_poll_of_a_long_replay_stops_before_the_tail() {
        let (engine, coll, _dir) = setup();
        let other = engine.create_collection("app", "other").unwrap();
        // Comfortably more batches than tokio's per-task budget of 128.
        let entries = REPLAY_BATCH * 160;
        for chunk in 0..entries / 1_000 {
            let docs = (0..1_000).map(|i| doc! { "_id": (chunk * 1_000 + i) as i64 }).collect();
            engine.insert_many(&other, docs).unwrap();
        }
        let tail = engine.next_arrival_seq().unwrap();
        let options = WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(coll.id), options).unwrap();

        // One poll of the task: take what `next` delivers at once (the
        // collection's own creation is in scope) until it first returns
        // `Pending`, all under the one budget.
        std::future::poll_fn(|cx| {
            loop {
                let next = std::pin::pin!(stream.next(&engine));
                match next.poll(cx) {
                    std::task::Poll::Ready(Some(_)) => continue,
                    std::task::Poll::Ready(None) => panic!("the stream ended"),
                    std::task::Poll::Pending => return std::task::Poll::Ready(()),
                }
            }
        })
        .await;
        let reached = stream.next_replay_from.expect("the replay recorded where it got to");
        assert!(
            reached < tail,
            "one poll read to position {reached} of {tail}: the replay did not yield between \
             batches"
        );

        // And the abandoned call cost nothing: the stream carries on and
        // delivers what comes next in scope.
        engine.insert(&coll, doc! { "_id": "after" }).unwrap();
        let events = take(&engine, &mut stream, 1).await;
        assert_eq!(doc_ids_str(&events), vec!["after"]);
    }

    /// A resolve slow enough for a client to notice says so, with what it did.
    ///
    /// Before the upgrade is answered the client sees nothing, and one that
    /// gives up left no trace on the member in round 0420.
    #[test]
    fn a_slow_resolve_is_logged_with_what_it_walked() {
        let (engine, coll, _dir) = setup();
        for id in 0..3 {
            engine.insert(&coll, doc! { "_id": id }).unwrap();
        }
        let token = foreign_token(&engine);
        engine.during_next_watch_resolve(|| {
            std::thread::sleep(SLOW_RESOLVE + std::time::Duration::from_millis(50))
        });

        let logged = logs_of(|| {
            let options = WatchOptions { resume_after: Some(token), ..Default::default() };
            engine.watch(WatchScope::Collection(coll.id), options).unwrap();
        });

        assert!(logged.contains("a change stream was slow to find where it starts"), "{logged}");
        assert!(logged.contains("INFO"), "{logged}");
        for field in [
            "elapsed_ms=",
            "token_kind=\"foreign_vector\"",
            &format!("scope=\"collection {}\"", coll.id),
            "walks=1",
            "rows_examined=",
            "held=Some(0)",
            "resolved=true",
        ] {
            assert!(logged.contains(field), "the line carries {field}: {logged}");
        }

        // A resolve that is not slow writes nothing.
        let quiet = logs_of(|| {
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();
        });
        assert!(!quiet.contains("find where it starts"), "{quiet}");
    }

    // -- Where a tokenless open on a collection with a tombstone starts --

    /// The start a stream opened at the beginning of history resolves to, and
    /// what the resolve read to find it.
    fn open_from_start(engine: &Engine, id: CollectionId) -> (Resolved, Walked) {
        let mut walked = Walked::default();
        let options =
            WatchOptions { resume_after: None, start_at: Some(Hlc::ZERO), ..Default::default() };
        let resolved =
            engine.resolve_start(&WatchScope::Collection(id), &options, &mut walked).unwrap();
        (resolved, walked)
    }

    /// An oplog of `rows` entries, all older than whatever is written next.
    fn an_old_oplog(engine: &Engine, rows: usize) {
        let bulk = engine.create_collection("app", "bulk").unwrap();
        for chunk in 0..(rows / 1_000) {
            let docs = (0..1_000).map(|i| doc! { "_id": format!("d{chunk}-{i}") }).collect();
            engine.insert_many(&bulk, docs).unwrap();
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    /// Round 0500: a stream opened with no token on a recreated collection read
    /// the arrival index from its start to the first entry above the tombstone,
    /// 1.8 M rows and 62 s on a real log. What it reads is a few rows, however
    /// long the log: the life begins just after the drop's entry.
    #[test]
    fn a_tokenless_open_on_a_recreated_collection_does_not_walk_the_log() {
        let (engine, _coll, _dir) = setup();
        an_old_oplog(&engine, 4_000);
        let x = engine.create_collection("app", "x").unwrap();
        engine.insert(&x, doc! { "_id": "old" }).unwrap();
        assert!(engine.drop_collection("app", "x").unwrap());
        engine.purge_dropped_collection(x.id).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let x = engine.create_collection("app", "x").unwrap();
        engine.insert(&x, doc! { "_id": "new" }).unwrap();

        let (resolved, walked) = open_from_start(&engine, x.id);
        assert!(walked.rows <= 4, "the open read {} rows of a 4,000-entry log", walked.rows);
        let dropped_at = engine.collection_dropped_at(x.id).unwrap().expect("tombstone");
        let drop_seq = engine.arrival_of(&dropped_at).unwrap().expect("the drop is in the log");
        assert_eq!(resolved.start, drop_seq + 1, "a recreate begins where 0.46.0 began it");
        assert_eq!(resolved.incarnation_floor, Some((x.id, dropped_at)), "the floor is kept");
    }

    /// A member `a` creates `app.x` with a document and drops it; `e`, which had
    /// the life, writes `o` after the drop and then takes the drop: the life it
    /// keeps is re-dated above the drop (ADR-231, extended) and has no creation
    /// entry. Returns the drop's tombstone.
    fn a_kept_life_on(engine: &Engine) -> (CollectionId, Stamp, tempfile::TempDir) {
        a_kept_life_with(engine, false)
    }

    /// [`a_kept_life_on`], where `e` also writes and deletes `t` after the drop
    /// and before `o`, so the first entry the life keeps is a delete.
    fn a_kept_life_with(
        engine: &Engine,
        deletes_first: bool,
    ) -> (CollectionId, Stamp, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir.path().join("a.redb")).unwrap();
        let pull = |into: &Engine, from: &Engine| {
            let mine = into.version_vector().unwrap();
            if let Some(start) = mine.behind(&from.version_vector().unwrap()) {
                let entries =
                    from.entries_for_peer(start, 4_096, crate::WalkScope::Background).unwrap();
                into.apply_batch(&entries.entries).unwrap();
            }
        };
        let on_a = a.create_collection("app", "x").unwrap();
        a.insert(&on_a, doc! { "_id": "old" }).unwrap();
        pull(engine, &a);
        assert!(a.drop_collection("app", "x").unwrap());
        std::thread::sleep(std::time::Duration::from_millis(5));
        let on_e = engine.get_collection("app", "x").unwrap();
        if deletes_first {
            engine.insert(&on_e, doc! { "_id": "t" }).unwrap();
            assert!(engine.delete(&on_e, &kimmy_core::DocId::String("t".into())).unwrap());
        }
        engine.insert(&on_e, doc! { "_id": "o" }).unwrap();
        pull(engine, &a);
        let dropped = engine.collection_dropped_at(on_a.id).unwrap().expect("the drop is held");
        (on_a.id, dropped, dir)
    }

    /// D-5. A life a collection's drop kept has no creation entry, and a stream
    /// opened with no token on it is placed by the arrival the sweep recorded:
    /// a few rows however long the log, and it hears the write kept and nothing
    /// of the life before.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_tokenless_open_on_a_kept_life_does_not_walk_the_log_and_hears_only_what_was_kept() {
        let (engine, _coll, _dir) = setup();
        an_old_oplog(&engine, 4_000);
        let (id, dropped, _a_dir) = a_kept_life_on(&engine);
        let kept = engine.get_collection("app", "x").unwrap();
        assert!(kept.is_redated(), "premise: re-dated");
        assert!(kept.created > dropped.hlc);
        let first =
            kept.redated_first_arrival(kept.created).expect("the sweep recorded an arrival");

        let (resolved, walked) = open_from_start(&engine, id);
        assert!(walked.rows <= 4, "the open read {} rows of a 4,000-entry log", walked.rows);
        assert_eq!(resolved.start, first);
        assert_eq!(resolved.incarnation_floor, Some((id, dropped)));

        let from_start =
            WatchOptions { resume_after: None, start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(id), from_start).unwrap();
        let heard =
            tokio::time::timeout(std::time::Duration::from_millis(500), stream.next(&engine))
                .await
                .expect("the write kept is heard");
        let Some(ChangeEvent::Change { entry, .. }) = heard else {
            panic!("expected the kept write, heard {heard:?}")
        };
        assert_eq!(entry.kind, OpKind::Insert);
        assert_eq!(entry.doc_id, Some(kimmy_core::DocId::String("o".into())));
        let more =
            tokio::time::timeout(std::time::Duration::from_millis(300), stream.next(&engine)).await;
        assert!(more.is_err(), "nothing of the life before is heard: {more:?}");
    }

    /// A delete stamped after the drop is something the life kept: a stream that
    /// began after it would show a document the life no longer has.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_first_entry_a_kept_life_keeps_may_be_a_delete() {
        let (engine, _coll, _dir) = setup();
        let (id, _dropped, _a_dir) = a_kept_life_with(&engine, true);
        let kept = engine.get_collection("app", "x").unwrap();
        let first = kept.redated_first_arrival(kept.created).expect("recorded");
        let (resolved, _walked) = open_from_start(&engine, id);
        assert_eq!(resolved.start, first);
        let from_start =
            WatchOptions { resume_after: None, start_at: Some(Hlc::ZERO), ..Default::default() };
        let mut stream = engine.watch(WatchScope::Collection(id), from_start).unwrap();
        let heard =
            tokio::time::timeout(std::time::Duration::from_millis(500), stream.next(&engine))
                .await
                .expect("the life's first entry is heard");
        let Some(ChangeEvent::Change { entry, .. }) = heard else { panic!("heard {heard:?}") };
        assert_eq!(entry.kind, OpKind::Delete, "the stream begins at the delete of `t`");
    }

    /// A marker left for another `created` (the life was re-dated again, or
    /// re-created, since) is not read: the open falls back to the walk and still
    /// places the stream.
    #[test]
    fn a_marker_of_another_created_is_ignored_by_a_tokenless_open() {
        let (engine, _coll, _dir) = setup();
        let (id, dropped, _a_dir) = a_kept_life_on(&engine);
        let mut kept = engine.get_collection("app", "x").unwrap();
        let recorded = kept.redated.expect("premise").first_arrival.expect("premise");
        kept.redated = kept.redated.map(|r| crate::meta::Redated {
            created: Hlc::new(r.created.wall_ms + 1, 0),
            first_arrival: Some(recorded + 1_000_000),
            ..r
        });
        {
            let txn = engine.begin_write(crate::WriterHolder::Ddl).unwrap();
            Engine::put_collection_meta(&txn, &kept).unwrap();
            txn.commit().unwrap();
        }
        let (resolved, walked) = open_from_start(&engine, id);
        assert!(resolved.start < recorded + 1_000_000, "the stale position was used");
        assert!(walked.walks > 0, "placed by the walk instead");
        assert_eq!(resolved.incarnation_floor, Some((id, dropped)));
    }

    /// A collection that arrived before the tombstone's entry did (a survivor of
    /// a database's drop) is placed by the stamps: what of its life arrived
    /// before the sentinel is only recognisable by them, and the position after
    /// the sentinel would skip it.
    #[test]
    fn a_tokenless_open_on_a_survivor_is_placed_by_stamps() {
        let (engine, _coll, _dir) = setup();
        an_old_oplog(&engine, 4_000);
        let late = engine.create_collection("app", "late").unwrap();
        engine.insert(&late, doc! { "_id": 1 }).unwrap();
        let created_at = engine
            .creation_arrival(late.id, late.created, &mut Walked::default())
            .unwrap()
            .expect("the creation is in the log");
        // The drop's entry arrives after the collection's own, as it does on a
        // member that learned of a database's drop late.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let sentinel = Stamp::new(
            Hlc::new(late.created.wall_ms - 1, 0),
            NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        engine.record_collection_drop(late.id, sentinel).unwrap();
        let drop = crate::engine::ddl_entry(
            sentinel,
            OpKind::DropCollection,
            kimmy_core::database_drop_id("app"),
            &kimmy_core::CollectionRef::new("app", kimmy_core::DATABASE_DROP_NAME),
        )
        .unwrap();
        // And entries stamped at the creation's instant by another node, sorting
        // before its own, arrive after it: another collection's creation, and
        // an entry of this collection that is no creation. Neither is the
        // creation, and taking one would put it after the sentinel.
        let neighbour =
            |node: u8| Stamp::new(late.created, NodeId::from_bytes([node; 16]), Epoch::ZERO);
        let other = crate::engine::ddl_entry(
            neighbour(0),
            OpKind::CreateCollection,
            CollectionId::derive("app", "z"),
            &kimmy_core::CollectionCreate {
                db: "app".into(),
                name: "z".into(),
                merge_policy: kimmy_core::MergePolicy::Document,
                validator: None,
                join_retention_ms: None,
                loss_limits: None,
                stage: None,
                indexes: Vec::new(),
                validator_changed: None,
                append_only: false,
            },
        )
        .unwrap();
        let document = kimmy_core::OplogEntry {
            stamp: neighbour(1),
            kind: OpKind::Insert,
            collection: late.id,
            doc_id: Some(kimmy_core::DocId::Int64(2)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 2 }).unwrap()),
            meta: None,
        };
        let txn = engine.begin_write(crate::WriterHolder::Replication).unwrap();
        crate::engine::append_oplog(&txn, &drop).unwrap();
        txn.commit().unwrap();
        engine.apply_batch(&[other, document]).unwrap();
        let drop_seq = engine.arrival_of(&sentinel).unwrap().expect("the sentinel is in the log");
        assert!(created_at < drop_seq, "premise: the creation arrived before the drop");

        let (resolved, walked) = open_from_start(&engine, late.id);
        assert!(walked.rows >= 4_000, "the stamps were not walked: {} rows", walked.rows);
        assert_eq!(
            resolved.start, created_at,
            "the survivor's entries before the sentinel are kept"
        );
        assert_eq!(resolved.incarnation_floor, Some((late.id, sentinel)));
    }

    /// A tail open takes no history, and the clamp does not move it back to the
    /// life's first entry: the drop's entry held, and not.
    #[test]
    fn a_tail_open_on_a_recreated_collection_is_not_moved_back() {
        let (engine, _coll, _dir) = setup();
        let x = engine.create_collection("app", "x").unwrap();
        assert!(engine.drop_collection("app", "x").unwrap());
        engine.purge_dropped_collection(x.id).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let x = engine.create_collection("app", "x").unwrap();
        engine.insert(&x, doc! { "_id": "new" }).unwrap();
        let tail = engine.next_arrival_seq().unwrap();
        let mut walked = Walked::default();
        let options = WatchOptions::default();
        let held = engine.resolve_start(&WatchScope::Collection(x.id), &options, &mut walked);
        assert_eq!(held.unwrap().start, tail, "with the drop's entry held");

        // The same where only the tombstone is held, as after a snapshot.
        let y = CollectionId::derive("app", "y");
        let dropped_at = Stamp::new(
            Hlc::new(crate::physical_now_ms(), 0),
            NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        engine.record_collection_drop(y, dropped_at).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let y = engine.create_collection("app", "y").unwrap();
        engine.insert(&y, doc! { "_id": 1 }).unwrap();
        let tail = engine.next_arrival_seq().unwrap();
        let mut walked = Walked::default();
        let bare = engine.resolve_start(&WatchScope::Collection(y.id), &options, &mut walked);
        assert_eq!(bare.unwrap().start, tail, "with only the tombstone held");
    }

    /// Where this member holds no creation entry for the collection (a snapshot
    /// brought it, or retention took the entry), or holds the tombstone without
    /// the drop's entry, nothing says where the life began but the stamps, and
    /// the open is placed by them as on 0.46.0.
    #[test]
    fn a_tokenless_open_without_the_entries_that_place_it_is_placed_by_stamps() {
        let (engine, _coll, _dir) = setup();
        an_old_oplog(&engine, 4_000);
        let dropped_at = Stamp::new(
            Hlc::new(crate::physical_now_ms(), 0),
            NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        let y = CollectionId::derive("app", "y");
        let z = CollectionId::derive("app", "z");
        engine.record_collection_drop(y, dropped_at).unwrap();
        engine.record_collection_drop(z, dropped_at).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        // No creation entry: made without logging, as a snapshot makes one.
        let created = Hlc::new(crate::physical_now_ms(), 0);
        engine
            .create_collection_inner("app", "y", false, Some(created), &|_| false)
            .unwrap()
            .expect("created");
        engine.insert(&engine.get_collection("app", "y").unwrap(), doc! { "_id": 1 }).unwrap();
        // A creation entry, and no drop's entry.
        engine.create_collection("app", "z").unwrap();
        let first_after =
            engine.first_arrival_stamped_after(0, dropped_at, &mut Walked::default()).unwrap();

        for (id, held) in [(y, "no creation entry"), (z, "no drop entry")] {
            let (resolved, walked) = open_from_start(&engine, id);
            assert!(
                walked.rows >= 4_000,
                "{held}: the stamps were not walked: {} rows",
                walked.rows
            );
            assert_eq!(resolved.start, first_after, "{held}");
            assert_eq!(resolved.incarnation_floor, Some((id, dropped_at)), "{held}");
        }
    }

    /// One measurement, not a guard: what a stream opened with no token costs on
    /// a collection dropped and recreated after a long log, whose creation is
    /// the last entry (the worst case for a walk from the start), on a store
    /// just reopened so the engine's own cache is cold.
    /// `KIMMY_MEASURE_ROWS=1800000 cargo test --release -p kimmy-storage --lib the_open_of_a_recreated_collection -- --ignored --nocapture`
    #[test]
    #[ignore = "a measurement"]
    fn the_open_of_a_recreated_collection_after_a_long_log_costs_one_seek() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let rows: usize = std::env::var("KIMMY_MEASURE_ROWS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(500_000);
        let x = {
            let engine = Engine::open(&path).unwrap();
            let bulk = engine.create_collection("other", "bulk").unwrap();
            let started = std::time::Instant::now();
            for chunk in 0..(rows / 10_000) {
                let docs = (0..10_000).map(|i| doc! { "_id": format!("d{chunk}-{i}") }).collect();
                engine.insert_many(&bulk, docs).unwrap();
            }
            eprintln!("MEASURE wrote {rows} entries in {:?}", started.elapsed());
            std::thread::sleep(std::time::Duration::from_millis(5));
            let x = engine.create_collection("shop", "x").unwrap();
            engine.insert(&x, doc! { "_id": "old" }).unwrap();
            assert!(engine.drop_collection("shop", "x").unwrap());
            engine.purge_dropped_collection(x.id).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
            let x = engine.create_collection("shop", "x").unwrap();
            engine.insert(&x, doc! { "_id": "new" }).unwrap();
            x
        };
        let engine = Engine::open(&path).unwrap();
        let began = std::time::Instant::now();
        let (resolved, walked) = open_from_start(&engine, x.id);
        eprintln!(
            "MEASURE open after {rows} entries: {:?}, rows_examined={}, walks={}, start={}",
            began.elapsed(),
            walked.rows,
            walked.walks,
            resolved.start
        );
    }

    /// Where a stream resumed from another member's token starts: the race
    /// between the walk and the seek against today's walk, over stores built
    /// by every writer of the oplog, the arrival index and the vectors.
    mod first_arrival {
        use kimmy_core::Epoch;
        use kimmy_core::NodeId;
        use proptest::prelude::*;
        use redb::ReadableTableMetadata;

        use super::*;
        use crate::engine::{Position, WriterHolder};

        /// `first_arrival_beyond` as it was before the seek: the oracle.
        fn oracle(engine: &Engine, delivered: &VersionVector) -> u64 {
            let txn = engine.db().begin_read().unwrap();
            let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
            for row in arrival.iter().unwrap() {
                let (seq, key) = row.unwrap();
                let stamp = codec::decode_oplog_key(key.value()).unwrap();
                if stamp.hlc > delivered.get(stamp.origin()) {
                    return seq.value();
                }
            }
            // Past every position ever given (fault 18), as the product's own fallback.
            next_in(&txn, arrival.last().unwrap().map(|(seq, _)| seq.value()))
        }

        /// The position the next appended entry takes, read in `txn`.
        fn next_in(txn: &redb::ReadTransaction, last: Option<u64>) -> u64 {
            crate::arrival_high_water::next_position(last, &txn.open_table(tables::META).unwrap())
                .unwrap()
        }

        /// The race, as a resume runs it, and what it examined.
        fn raced(engine: &Engine, delivered: &VersionVector) -> (u64, Walked) {
            let mut walked = Walked::default();
            let at = engine.first_arrival_beyond(delivered, &mut walked).unwrap();
            (at, walked)
        }

        /// One side of the race run to its end alone.
        fn alone(engine: &Engine, delivered: &VersionVector, seek: bool) -> u64 {
            let txn = engine.db().begin_read().unwrap();
            let walk = engine.walk(crate::WalkScope::Background);
            let arrival = open_walk_table(&txn, tables::OPLOG_ARRIVAL, walk).unwrap();
            let by_stamp = open_walk_table(&txn, tables::OPLOG_ARRIVAL_SEQ, walk).unwrap();
            let held = open_walk_table(&txn, tables::OPLOG_HELD, walk).unwrap();
            let servable = Engine::read_versions_in(&txn, tables::OPLOG_VERSIONS).unwrap();
            let mut walked = Walked::default();
            let found = if seek {
                let mut side = Seek::new(&by_stamp, &held, &servable, delivered).unwrap();
                loop {
                    if let Some(found) = side.step(&mut walked).unwrap() {
                        break found;
                    }
                }
            } else {
                let mut side = Walk::new(&arrival, delivered).unwrap();
                loop {
                    if let Some(found) = side.step(&mut walked).unwrap() {
                        break found;
                    }
                }
            };
            found.unwrap_or_else(|| {
                next_in(&txn, arrival.last().unwrap().map(|(seq, _)| seq.value()))
            })
        }

        /// Invariant I, read straight off the tables: every entry is at or
        /// below `OPLOG_VERSIONS` for its origin, or held. And the two halves
        /// of the arrival index name the same entries at the same positions.
        fn audit(engine: &Engine) -> std::result::Result<(), String> {
            let txn = engine.db().begin_read().unwrap();
            let oplog = txn.open_table(tables::OPLOG).unwrap();
            let held = txn.open_table(tables::OPLOG_HELD).unwrap();
            let servable = Engine::read_versions_in(&txn, tables::OPLOG_VERSIONS).unwrap();
            for row in oplog.iter().unwrap() {
                let (key, _) = row.unwrap();
                let stamp = codec::decode_oplog_key(key.value()).unwrap();
                if stamp.hlc > servable.get(stamp.origin())
                    && held.get(key.value()).unwrap().is_none()
                {
                    return Err(format!("I is broken at {stamp:?}: above V and not held"));
                }
            }
            let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
            let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ).unwrap();
            if arrival.len().unwrap() != by_stamp.len().unwrap() {
                return Err("the arrival index's halves differ in length".into());
            }
            for row in arrival.iter().unwrap() {
                let (seq, key) = row.unwrap();
                let back = by_stamp.get(key.value()).unwrap().map(|s| s.value());
                if back != Some(seq.value()) {
                    return Err(format!("position {} maps back to {back:?}", seq.value()));
                }
            }
            Ok(())
        }

        /// A store, and what the generator needs to keep building it.
        struct Store {
            _dirs: Vec<tempfile::TempDir>,
            path: std::path::PathBuf,
            engine: Option<Engine>,
            coll: CollectionMeta,
            origins: [NodeId; 3],
            applied: Vec<OplogEntry>,
            next_id: u64,
        }

        impl Store {
            fn new() -> Self {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("kimmy.redb");
                let engine = Engine::open(&path).unwrap();
                let coll = engine.create_collection("app", "docs").unwrap();
                Self {
                    _dirs: vec![dir],
                    path,
                    engine: Some(engine),
                    coll,
                    origins: [NodeId::generate(), NodeId::generate(), NodeId::generate()],
                    applied: Vec::new(),
                    next_id: 0,
                }
            }

            fn engine(&self) -> &Engine {
                self.engine.as_ref().unwrap()
            }

            fn id(&mut self) -> String {
                self.next_id += 1;
                format!("d{}", self.next_id)
            }

            fn remote(&mut self, origin: usize, wall: u64, position: Position) {
                let id = self.id();
                let entry = OplogEntry {
                    stamp: Stamp::new(Hlc::new(wall, 0), self.origins[origin], Epoch::ZERO),
                    kind: OpKind::Insert,
                    collection: self.coll.id,
                    doc_id: Some(kimmy_core::DocId::String(id.clone())),
                    body: Some(bson::serialize_to_vec(&doc! { "_id": id }).unwrap()),
                    meta: None,
                };
                self.apply(&entry, position);
                self.applied.push(entry);
            }

            fn apply(&self, entry: &OplogEntry, position: Position) {
                let engine = self.engine();
                let txn = engine.begin_write(WriterHolder::Replication).unwrap();
                engine.apply_remote_in_txn(&txn, &self.coll, entry, position).unwrap();
                txn.commit().unwrap();
            }

            /// Close the engine, run `f` on the raw store, and open it again,
            /// which runs every repair the open makes.
            fn reopen(&mut self, f: impl FnOnce(&redb::Database)) {
                drop(self.engine.take());
                {
                    let db = redb::Database::create(&self.path).unwrap();
                    f(&db);
                }
                self.engine = Some(Engine::open(&self.path).unwrap());
                self.coll = self.engine().get_collection("app", "docs").unwrap();
            }

            fn run(&mut self, op: &Op) {
                match *op {
                    Op::Local(n) => {
                        for _ in 0..n {
                            let id = self.id();
                            self.engine().insert(&self.coll, doc! { "_id": id }).unwrap();
                        }
                    }
                    Op::Remote { origin, wall, position } => {
                        let position = match position {
                            0 => Position::Raise,
                            1 => Position::pushed(self.engine().origin()),
                            _ => Position::Hold,
                        };
                        self.remote(origin, wall, position);
                    }
                    Op::Release(pick) => {
                        if !self.applied.is_empty() {
                            let entry = self.applied[pick % self.applied.len()].clone();
                            self.apply(&entry, Position::pushed(self.engine().origin()));
                        }
                    }
                    Op::Absorb { mask, wall } => {
                        let mut granted = VersionVector::new();
                        for (i, origin) in self.origins.iter().enumerate() {
                            if mask & (1 << i) != 0 {
                                granted
                                    .insert(Origin::new(*origin, Epoch::ZERO), Hlc::new(wall, 0));
                            }
                        }
                        self.engine().absorb_version_vector(&granted).unwrap();
                    }
                    Op::Orphan { origin, wall } => {
                        let stamp =
                            Stamp::new(Hlc::new(wall, 7), self.origins[origin], Epoch::ZERO);
                        let db = self.engine().db();
                        let txn = db.begin_write().unwrap();
                        txn.open_table(tables::OPLOG_HELD)
                            .unwrap()
                            .insert(codec::oplog_key(&stamp).as_slice(), ())
                            .unwrap();
                        txn.commit().unwrap();
                    }
                    Op::Collect(wall) => {
                        self.engine()
                            .collect_garbage_at(wall, crate::gc::RetentionPolicy::new(0, 0))
                            .unwrap();
                    }
                    Op::Rewind(pick) => {
                        // To a local stamp, at or after the collection's
                        // creation, so the rewind is one the engine takes.
                        let local = self.engine().node_id();
                        let stamps: Vec<Hlc> = self
                            .engine()
                            .read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                            .unwrap()
                            .into_iter()
                            .filter(|e| e.stamp.node == local)
                            .map(|e| e.stamp.hlc)
                            .collect();
                        let until = stamps[pick % stamps.len()];
                        // Refusals leave the store as it was; either way I
                        // must hold after.
                        let _ = self.engine().rewind_to(until);
                    }
                    Op::Restore => {
                        let mut backup = Vec::new();
                        self.engine().backup_to(&mut backup, crate::WalkScope::Request).unwrap();
                        drop(self.engine.take());
                        let dir = tempfile::tempdir().unwrap();
                        self.path = dir.path().join("kimmy.redb");
                        crate::backup::restore(&self.path, &mut backup.as_slice()).unwrap();
                        self._dirs.push(dir);
                        self.engine = Some(Engine::open(&self.path).unwrap());
                        self.coll = self.engine().get_collection("app", "docs").unwrap();
                    }
                    Op::WipeStampHalf => self.reopen(|db| {
                        let txn = db.begin_write().unwrap();
                        txn.open_table(tables::OPLOG_ARRIVAL_SEQ)
                            .unwrap()
                            .retain(|_, _| false)
                            .unwrap();
                        txn.commit().unwrap();
                    }),
                    Op::Reopen => self.reopen(|_| {}),
                }
            }

            /// The vectors every step is checked with: empty, servable,
            /// witnessed, each origin missing, lowered to one of its own
            /// entries, just below it, and above everything, plus `random`.
            fn vectors(&self, random: &[(usize, u8)]) -> Vec<VersionVector> {
                let engine = self.engine();
                let servable = engine.version_vector().unwrap();
                let witnessed = engine.witnessed_vector().unwrap();
                let entries = engine
                    .read_oplog_from(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                    .unwrap();
                let mut all_origins: Vec<Origin> =
                    self.origins.iter().map(|n| Origin::new(*n, Epoch::ZERO)).collect();
                all_origins.push(engine.origin());
                let of = |o: Origin| -> Vec<Hlc> {
                    entries.iter().filter(|e| e.stamp.origin() == o).map(|e| e.stamp.hlc).collect()
                };
                let mut out = vec![VersionVector::new(), servable.clone(), witnessed];
                for &o in &all_origins {
                    let mut missing = VersionVector::new();
                    for (n, h) in servable.iter() {
                        if n != o {
                            missing.insert(n, h);
                        }
                    }
                    out.push(missing);
                    let hlcs = of(o);
                    for pick in [0, hlcs.len() / 2, hlcs.len().saturating_sub(1)] {
                        if let Some(&h) = hlcs.get(pick) {
                            let mut exact = servable.clone();
                            exact.insert(o, h);
                            out.push(exact);
                            if h > Hlc::ZERO {
                                let mut below = servable.clone();
                                below.insert(o, Hlc::new(h.wall_ms.saturating_sub(1), 0));
                                out.push(below);
                            }
                        }
                    }
                }
                let mut above = VersionVector::new();
                for &o in &all_origins {
                    above.insert(o, Hlc::new(u64::MAX / 2, 0));
                }
                out.push(above);
                let mut chosen = VersionVector::new();
                for &(origin, choice) in random {
                    let o = all_origins[origin % all_origins.len()];
                    let hlcs = of(o);
                    let h = match choice % 5 {
                        0 => continue,
                        1 => Hlc::ZERO,
                        2 => servable.get(o),
                        3 => hlcs.get(origin % hlcs.len().max(1)).copied().unwrap_or(Hlc::ZERO),
                        _ => Hlc::new(u64::MAX / 2, 0),
                    };
                    chosen.insert(o, h);
                }
                out.push(chosen);
                out
            }

            /// A vector caught up with this member: at or above `V` and every
            /// held mark, for every origin.
            fn caught_up(&self) -> VersionVector {
                let engine = self.engine();
                let mut v = engine.version_vector().unwrap();
                let txn = engine.db().begin_read().unwrap();
                let held = txn.open_table(tables::OPLOG_HELD).unwrap();
                for row in held.iter().unwrap() {
                    let (key, _) = row.unwrap();
                    v.observe(codec::decode_oplog_key(key.value()).unwrap());
                }
                v
            }
        }

        #[derive(Clone, Debug)]
        enum Op {
            Local(u8),
            Remote { origin: usize, wall: u64, position: u8 },
            Release(usize),
            Absorb { mask: u8, wall: u64 },
            Orphan { origin: usize, wall: u64 },
            Collect(u64),
            Rewind(usize),
            Restore,
            WipeStampHalf,
            Reopen,
        }

        fn op() -> impl Strategy<Value = Op> {
            // Walls from a narrow range, so origins collide on equal stamps'
            // hlcs and arrive out of stamp order.
            prop_oneof![
                4 => (1u8..4).prop_map(Op::Local),
                8 => (0usize..3, 1u64..60, 0u8..3)
                    .prop_map(|(origin, wall, position)| Op::Remote { origin, wall, position }),
                2 => any::<usize>().prop_map(Op::Release),
                2 => (1u8..8, 1u64..60).prop_map(|(mask, wall)| Op::Absorb { mask, wall }),
                1 => (0usize..3, 1u64..60).prop_map(|(origin, wall)| Op::Orphan { origin, wall }),
                1 => (1u64..60).prop_map(Op::Collect),
                1 => any::<usize>().prop_map(Op::Rewind),
                1 => Just(Op::Restore),
                1 => Just(Op::WipeStampHalf),
                1 => Just(Op::Reopen),
            ]
        }

        fn check(store: &Store, random: &[(usize, u8)], after: &Op) {
            let engine = store.engine();
            audit(engine).unwrap_or_else(|e| panic!("after {after:?}: {e}"));
            for v in store.vectors(random) {
                let want = oracle(engine, &v);
                let (got, _) = raced(engine, &v);
                assert_eq!(got, want, "the race, after {after:?}, for {v:?}");
                assert_eq!(alone(engine, &v, true), want, "the seek, after {after:?}, for {v:?}");
                assert_eq!(alone(engine, &v, false), want, "the walk, after {after:?}, for {v:?}");
            }
            // Caught up: the seek answers once it has read the held marks,
            // with no row of the index, and the walk took at most one row per
            // mark meanwhile. With no marks, nothing is read at all.
            let caught_up = store.caught_up();
            let (got, walked) = raced(engine, &caught_up);
            assert_eq!(got, oracle(engine, &caught_up));
            // The seek answers, unless the marks outnumber the index and the
            // walk reached its end first, answering the same position.
            let index_rows = {
                let txn = engine.db().begin_read().unwrap();
                txn.open_table(tables::OPLOG_ARRIVAL).unwrap().len().unwrap()
            };
            assert!(
                walked.found_by == "seek" || walked.rows == index_rows,
                "a caught-up vector was answered by the walk before it read the index, after \
                 {after:?}: {} of {index_rows} rows",
                walked.rows
            );
            assert!(
                walked.rows <= walked.held_rows,
                "a caught-up vector read {} rows of the index past {} held marks, after {after:?}",
                walked.rows,
                walked.held_rows
            );
        }

        proptest! {
            // Each case builds a real store through up to 24 operations and
            // checks some twenty vectors after every one.
            #![proptest_config(ProptestConfig::with_cases(48))]

            /// Whatever wrote the store, the seek, the walk and the race all
            /// find where the old walk found, and invariant I holds throughout.
            #[test]
            fn the_seek_and_the_race_find_what_the_walk_found(
                ops in prop::collection::vec(op(), 1..24),
                random in prop::collection::vec((0usize..4, 0u8..5), 0..4),
            ) {
                let mut store = Store::new();
                for op in &ops {
                    store.run(op);
                    check(&store, &random, op);
                }
            }
        }

        /// A client caught up with this member, on a store with no held
        /// marks, is answered without reading a row: round 0420's resume.
        #[test]
        fn a_caught_up_resume_reads_nothing() {
            let mut store = Store::new();
            store.run(&Op::Local(3));
            for wall in 1..40 {
                store.run(&Op::Remote { origin: (wall % 3) as usize, wall, position: 0 });
            }
            let engine = store.engine();
            let v = engine.version_vector().unwrap();
            let (got, walked) = raced(engine, &v);
            assert_eq!(got, oracle(engine, &v));
            assert_eq!((walked.rows, walked.held_rows, walked.found_by), (0, 0, "seek"));
        }

        /// A writer that appends without raising `V` or leaving a mark breaks
        /// I, and the seek then misses the entry: the audit and the
        /// comparison above are what would catch such a writer.
        #[test]
        fn an_entry_outside_the_invariant_is_what_the_seek_misses() {
            let mut store = Store::new();
            store.run(&Op::Local(3));
            // A held append (a relog), then its mark removed by hand: the
            // entry is in the oplog and the index, above `V`, and not held.
            let stranger = NodeId::generate();
            let entry = OplogEntry {
                stamp: Stamp::new(Hlc::new(5, 0), stranger, Epoch::ZERO),
                kind: OpKind::Insert,
                collection: store.coll.id,
                doc_id: Some(kimmy_core::DocId::String("stray".into())),
                body: Some(bson::serialize_to_vec(&doc! { "_id": "stray" }).unwrap()),
                meta: None,
            };
            store.apply(&entry, Position::Hold);
            let db = store.engine().db();
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::OPLOG_HELD)
                .unwrap()
                .remove(codec::oplog_key(&entry.stamp).as_slice())
                .unwrap();
            txn.commit().unwrap();

            let engine = store.engine();
            assert!(audit(engine).is_err(), "the audit sees I broken");
            // Caught up by `V`, which does not name the stranger: its entry is
            // the only one above the vector, and outside every active origin.
            let v = engine.version_vector().unwrap();
            let want = oracle(engine, &v);
            assert_ne!(
                alone(engine, &v, true),
                want,
                "the seek alone misses the stray entry, so the comparison catches the writer"
            );
            assert_eq!(alone(engine, &v, false), want);
        }

        /// A stamp half that lost rows is rebuilt at open. Before the check
        /// compared it, a store whose stamp half alone was short opened as it
        /// was, and the seek would have missed what it lost.
        #[test]
        ///
        /// From the positions, which stay: a remote entry stamped in 1970 arrived
        /// after the local writes, so renumbering from the oplog in stamp order
        /// would move every position, and with them this member's tokens.
        fn a_short_stamp_half_is_rebuilt_at_open() {
            let mut store = Store::new();
            store.run(&Op::Local(3));
            store.run(&Op::Remote { origin: 0, wall: 9, position: 0 });
            let positions = |engine: &Engine| -> Vec<(u64, Vec<u8>)> {
                let txn = engine.db().begin_read().unwrap();
                let arrival = txn.open_table(tables::OPLOG_ARRIVAL).unwrap();
                arrival
                    .iter()
                    .unwrap()
                    .map(|row| {
                        let (seq, key) = row.unwrap();
                        (seq.value(), key.value().to_vec())
                    })
                    .collect()
            };
            let before = positions(store.engine());
            store.run(&Op::WipeStampHalf);
            audit(store.engine()).unwrap();
            assert_eq!(positions(store.engine()), before, "the positions stayed as they were");
        }

        /// More held marks than rows in the index: while the seek reads the
        /// marks, the walk reaches the end of the index and answers first, with
        /// the same position. The case that made the property test's caught-up
        /// check flaky when it required the seek to answer.
        #[test]
        fn with_more_marks_than_entries_the_walk_answers_a_caught_up_resume() {
            let mut store = Store::new();
            for op in [Op::Orphan { origin: 0, wall: 1 }, Op::Orphan { origin: 0, wall: 2 }] {
                store.run(&op);
                check(&store, &[], &op);
            }
            let engine = store.engine();
            let v = store.caught_up();
            let (got, walked) = raced(engine, &v);
            assert_eq!(got, oracle(engine, &v));
            assert_eq!(walked.found_by, "walk");
            assert!(
                walked.rows <= walked.held_rows,
                "{} rows, {} marks",
                walked.rows,
                walked.held_rows
            );
        }

        /// A mark whose key does not decode does not fail the resume: the seek's
        /// bound drops to the start, and the answer is the walk's.
        #[test]
        fn an_undecodable_mark_does_not_fail_a_resume() {
            let mut store = Store::new();
            store.run(&Op::Local(3));
            store.run(&Op::Remote { origin: 1, wall: 9, position: 0 });
            {
                let db = store.engine().db();
                let txn = db.begin_write().unwrap();
                txn.open_table(tables::OPLOG_HELD)
                    .unwrap()
                    .insert(&b"\x01\x02\x03"[..], ())
                    .unwrap();
                txn.commit().unwrap();
            }
            let engine = store.engine();
            for v in [VersionVector::new(), engine.version_vector().unwrap()] {
                let want = oracle(engine, &v);
                assert_eq!(raced(engine, &v).0, want, "the race, for {v:?}");
                assert_eq!(alone(engine, &v, true), want, "the seek, for {v:?}");
            }
        }
    }
}
