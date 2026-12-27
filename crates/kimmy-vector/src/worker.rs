//! The embedding worker.
//!
//! This is where the oplog design pays off. "Keep vectors in sync with
//! documents" reduces to "consume the change stream", which already works —
//! including resume-after-restart, gap-free delivery, and recovery from
//! falling behind. The worker holds no special privileges and uses no
//! machinery a WebSocket subscriber could not.
//!
//! ```text
//!   document write ──► oplog ──► change stream ──► worker ──► {coll}.__vectors
//!                                                    │
//!                                          extract → chunk → embed
//! ```
//!
//! **Off the write path.** A write returns as soon as its oplog entry is
//! durable; embedding happens behind it. That is the only reason a remote
//! provider — which can be slow, rate-limited, or briefly down — is tolerable
//! at all.
//!
//! **One provider call carries many documents.** The provider takes a batch,
//! and the worker fills it from consecutive documents of the same collection
//! rather than from one document's chunks (ADR-095). Staleness stays per
//! document — one document's HLC, checked again after the call — but the
//! storage write is per batch: every document the call answered for is
//! written in one commit, with the worker's oplog position in the same
//! commit when the flush that sent the batch had one to record (ADR-149).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use kimmy_core::{ChunkConfig, ChunkSource, Hlc, OpKind, Unstamped, VectorConfig, VectorRecord};
use kimmy_storage::class_step;
use kimmy_storage::{
    ChangeEvent, CollectionMeta, Engine, Feature, Met, Reader, SourceRead, VectorWrite,
    WatchOptions, WatchScope, WriterHolder, extract_text, source_version, text_fingerprint,
};
use tracing::{debug, error, info, warn};

use crate::error::{Result, TransportKind, VectorError};
use crate::policy::ProviderPolicy;
use crate::provider::{self, EmbeddingProvider};

/// Name under which the worker records its oplog position.
pub const CONSUMER: &str = "embedding-worker";

/// How long to wait before retrying after a provider failure.
///
/// A remote provider being briefly unavailable must not cost the position:
/// the worker retries the same entry rather than skipping it, so a rate limit
/// delays embedding but never silently loses it.
pub const RETRY_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

/// The longest a collection whose provider keeps failing waits between two
/// attempts: its delay starts at [`RETRY_DELAY`] and doubles per failed
/// attempt up to this, the shape of a webhook subscription's backoff.
const BACKOFF_CAP: Duration = Duration::from_secs(300);

/// How long a non-owner waits before re-checking a document it did not embed.
///
/// Every node runs a worker and every node sees every write, so before
/// ownership existed all of them embedded the same document at once. The stored result
/// was still correct — `vectors_are_stale` makes a losing write a no-op, which
/// is why the shadow collection holds one chunk per document and not one per
/// node — but the *provider calls* were not deduplicated. Measured against a
/// live three-node cluster: 23 embedding requests for 10 documents. Against a
/// metered API that is the bill; locally it is CPU and latency; either way it
/// scales with the number of nodes.
///
/// The collection's rendezvous owner embeds every write it sees immediately,
/// whether it wrote the document or not (ADR-077, as amended 2026-08-28).
/// Everyone else holds the document and, this long later, asks one question:
/// *am I the owner now?* Ownership is a pure function of the live member set,
/// so the answer changes exactly when the owner has left — and then the
/// survivor that inherited the collection embeds what the owner never got to.
/// While the owner is alive the re-check embeds nothing, however far behind
/// the owner is, which is what keeps a bulk load at one provider call per
/// document: a 2026-08-28 ingest of 361 documents cost 570 under the old
/// rule, where the originator embedded immediately *and* the owner took over
/// everything the originator had not reached within this grace.
///
/// It has to exceed one anti-entropy round comfortably — the default sync
/// interval is 5s — so that a re-check on a new owner finds the vectors the
/// old owner did write before it left.
const FOREIGN_GRACE: Duration = Duration::from_secs(30);

/// How long a non-owner keeps re-checking a deferred document before letting
/// it go. Long enough to outlast a member's failure detection and the first
/// rounds of replication onto whoever inherits the collection; bounded so a
/// sustained bulk load on a healthy cluster does not pin its whole history in
/// every non-owner's queue. Past this, the document is the owner's alone —
/// and the owner's own oplog stream, or a lost-position rescan, still has it.
const DEFERRAL_MAX_AGE: Duration = Duration::from_secs(10 * 60);

/// How often the worker wakes to re-check deferred documents when no writes
/// are arriving to wake it anyway.
pub const DEFERRAL_TICK: Duration = Duration::from_secs(5);

/// How often the worker asks again which embedded collections it owns.
pub const OWNERSHIP_TICK: Duration = Duration::from_secs(5);

/// What a scan does for a collection this member has no configuration
/// fingerprint for: it has never completed a scan of it, which is every member
/// but the one that owned the collection when its configuration was set, since
/// a non-owner skips that backfill and records nothing.
///
/// A record says which configuration made it (ADR-203), and a record made
/// under another is stale on every scan, forced or not; so what this decides
/// is only how a record **with no fingerprint** is read: one a client stored
/// into a collection the server embeds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unscanned {
    /// Read such a record as stale: a configuration change's own backfill, and
    /// the recovery for a lost position, which must not trust what is there.
    Force,
    /// Trust such a record's version: an ownership rescan (ADR-201). The
    /// previous owner's vectors replicated here and are almost always current,
    /// and forcing would send every such document to the provider on every
    /// member that gains the collection. A reindex the previous owner left
    /// unfinished is still completed, since what it had not reached carries the
    /// old configuration's fingerprint, unless those records carry none.
    Check,
}

/// How long a collection's ownership must have held, once it moved to this
/// member, before it is rescanned: a membership view that flaps must not start a
/// rescan each time it swings, so a gain counts only after the answer has held
/// this long (ADR-201).
const OWNERSHIP_SETTLE: Duration = Duration::from_secs(30);

/// How long the worker may hold its oplog position before writing it.
///
/// The position is pending work with a deadline, exactly as a partial batch
/// is (ADR-125). Every entry the worker sees moves the position, including
/// the ones it has nothing to do with — a collection with no vector
/// configuration, a document another node owns, a delete — and
/// `put_consumer_position` is a write transaction of its own, so under
/// `durable` it is an fsync of its own. Written per entry, that was one
/// commit per oplog entry on every member, for the writer's own entries and
/// the replicated ones alike: on a three-member cluster running 0.20.0 a
/// 1,000-document bulk insert converged everywhere in 3–5 s and then every
/// member, the writer included, committed at a steady ~18/s for about 75 s
/// until it had added roughly 1.3 commits per document — the single-writer
/// fsync rate, with nothing throttling the stream. Held instead, a burst of
/// N entries is one position write however large N is; the burst is
/// coalesced by any wait at all, so it is the *trickle* — one entry every
/// so often — that sets this bound, at one commit per second at most.
///
/// What holding costs is the window a crash re-processes: at most this much
/// of the stream, plus whatever a batch was holding. That is safe because
/// embedding is idempotent — `vectors_are_stale` makes a replayed embed a
/// no-op — and every other outcome an entry can have (skip, delete, defer,
/// backfill) is re-derived from what is stored, not from having seen the
/// entry. One second of replay on a restart is a handful of storage reads;
/// one fsync per entry was a second copy of every write the cluster makes.
///
/// Not a setting. An operator knows nothing that would move it: it is the
/// trade between restart replay and commit amplification, both of which
/// are the worker's own, and a bound of a second decides that trade the
/// same way on every deployment.
const POSITION_WAIT: Duration = Duration::from_secs(1);

/// The deferral tick the loop waits on: [`DEFERRAL_TICK`], except that a test
/// can raise it on its own thread so that only the loop's other deadlines can
/// explain something happening soon.
fn deferral_tick() -> Duration {
    #[cfg(test)]
    if let Some(tick) = test_hooks::TICK.with(|t| t.get()) {
        return tick;
    }
    DEFERRAL_TICK
}

/// [`POSITION_WAIT`], with the same test-only override as [`deferral_tick`].
fn position_wait() -> Duration {
    #[cfg(test)]
    if let Some(wait) = test_hooks::POSITION.with(|t| t.get()) {
        return wait;
    }
    POSITION_WAIT
}

/// Per-thread overrides for the loop's timed waits. A `#[tokio::test]` runs
/// the worker's task on the test's own thread, so a thread-local reaches it
/// and cannot leak into a test running beside it.
#[cfg(test)]
mod test_hooks {
    use std::cell::Cell;
    use std::time::Duration;

    thread_local! {
        pub(super) static TICK: Cell<Option<Duration>> = const { Cell::new(None) };
        pub(super) static POSITION: Cell<Option<Duration>> = const { Cell::new(None) };
    }
}

/// The most documents held for a later re-check.
///
/// Bounded because this is memory a burst of remote writes can grow. On
/// overflow the *oldest* deferral is embedded immediately rather than dropped:
/// spending a duplicate provider call is the right way to lose this race, and
/// silently forgetting a document would leave it unembedded with nothing to
/// notice.
const MAX_DEFERRED: usize = 4096;

/// The injected ownership test. See [`EmbeddingWorker::set_owner_check`].
pub type OwnerCheck = Box<dyn Fn(&str) -> bool + Send>;

/// How the worker gathers documents into one provider call (ADR-095).
///
/// [`EmbeddingProvider::embed`] has always taken a batch; until this the
/// worker handed it one document's chunks at a time, so a document short
/// enough to be one chunk was a batch of one and paid a whole round trip —
/// HTTP, tokenisation, the provider's own scheduling — by itself. Measured
/// against a llama.cpp CPU server with ~43-character inputs: 32 calls of one
/// input took 394 ms; one call of 32 inputs took 18 ms. Under a steady
/// arrival rate a little above the per-document service rate the backlog
/// grows without bound (Little's law), which is what a live ingest showed.
///
/// These bound the call, not the collection: they are about the provider
/// round trip this node makes, which is why they are process settings
/// (`[vector.batch]` in `kimmyd`) and not part of a collection's vector
/// configuration. A batch only ever holds documents of one collection, so
/// the per-collection provider, model and prefix are respected without
/// being repeated here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BatchSettings {
    /// The most chunks one provider call carries.
    ///
    /// 32 is the size the measurement above was taken at; it is below every
    /// hosted provider's per-request input cap (Cohere accepts 96 texts,
    /// Gemini 100) so the worker's batch is never re-split by the provider.
    pub max_chunks: usize,
    /// The most *estimated* tokens one provider call carries, by the same
    /// estimate `chunk.max_tokens` cuts on ([`ChunkConfig::estimate_tokens`]:
    /// one token per two bytes, an overestimate for every common script).
    ///
    /// 32 768 is `max_chunks` chunks at the default chunk ceiling — 2 000
    /// characters is at most 1 000 estimated tokens — so with default
    /// chunking the count bound is the one that binds, and a collection
    /// with `chunk.max_tokens = 1024` fills a call exactly. That is about
    /// 64 KiB of text per request, well inside every hosted provider's
    /// per-request token limit.
    ///
    /// One document's chunks always travel together, because the storage
    /// write behind them replaces the document's chunks as one. A single
    /// document over this bound goes alone rather than being split across
    /// calls, exactly as it did before batching.
    pub max_tokens: usize,
    /// How long the streaming path holds a partial batch for company before
    /// sending it.
    ///
    /// The wait only happens when the stream is idle: on a backlog the next
    /// entry is already there and the batch fills without waiting. So this
    /// costs a quiet collection at most this much added latency per
    /// document, and 100 ms is less than the remote round trip it saves.
    /// Zero sends whatever has queued the moment the stream is idle.
    pub max_wait: Duration,
}

impl Default for BatchSettings {
    fn default() -> Self {
        Self { max_chunks: 32, max_tokens: 32_768, max_wait: Duration::from_millis(100) }
    }
}

/// One document's share of a provider call: what was prepared from its text,
/// and the version that text belongs to.
struct Job {
    source: kimmy_core::DocId,
    /// What the chunk ids name (ADR-239): the document's own id, a binary's
    /// subtype included.
    chunk_source: ChunkSource,
    /// The document version this work is for. Checked again after the
    /// provider call: a document that moved meanwhile has its own entry
    /// behind this one, and a deleted one has nothing to store vectors for.
    hlc: Hlc,
    /// The whole stamp of that version: the chunks carry it as the stamp of the version they were made from.
    stamp: kimmy_core::Stamp,
    /// The fingerprint of the text the chunks were cut from, as they will
    /// carry it. Compared with the stored document's after the provider call
    /// too: under merge policy `field` the text can change and the stamp stay.
    text_fp: [u8; 16],
    /// The oldest cell of the state the text was read from that the
    /// configuration's fields read, as the chunks will carry it
    /// ([`VectorRecord::source_oldest`]), from the same read as the text.
    oldest: Option<Hlc>,
    /// The lives alive in the state the text was read from, as the chunks will carry them
    /// ([`VectorRecord::source_lives`]), from the same read as the text and the stamp.
    lives: Vec<kimmy_core::Stamp>,
    /// Bare chunk text, as stored.
    chunks: Vec<String>,
    /// What the provider is sent: the chunks behind the document prefix.
    inputs: Vec<String>,
    /// Estimated tokens across `inputs`, for the batch's token bound.
    tokens: usize,
    /// How the document's records with no fingerprint were read when it was
    /// judged stale, so that a permanent refusal removes what that judgement
    /// called another configuration's vectors, and nothing else.
    unstamped: Unstamped,
}

/// What a scan did.
struct Scanned {
    /// Documents embedded.
    embedded: usize,
    /// This member stopped owning the collection part-way, and left the rest
    /// to its new owner.
    handed_over: bool,
}

/// What a scan re-embeds, fixed at its start except for `handed_over`.
#[derive(Clone, Copy, Debug)]
struct Judgement {
    /// The fingerprint of the configuration the scan runs under.
    fingerprint: u64,
    /// How a record with no fingerprint is read.
    unstamped: Unstamped,
    /// This member stopped owning the collection part-way through a forced
    /// scan, so only what the new owner will not re-embed is left to it: a
    /// document whose records have no fingerprint and are current by version,
    /// which the new owner's rescan trusts (ADR-203).
    handed_over: bool,
}

/// Documents of one collection gathered for one provider call.
///
/// One collection per batch, always: the collection names the provider, the
/// model and the prefix, and a call can only go to one of those.
struct Batch {
    collection: CollectionMeta,
    shadow: CollectionMeta,
    config: VectorConfig,
    jobs: Vec<Job>,
    chunks: usize,
    tokens: usize,
}

impl Batch {
    fn new(collection: CollectionMeta, shadow: CollectionMeta, config: VectorConfig) -> Self {
        Self { collection, shadow, config, jobs: Vec::new(), chunks: 0, tokens: 0 }
    }

    /// A batch of exactly these jobs, which a batch put back together to be
    /// held for a retry needs.
    fn of(
        collection: CollectionMeta,
        shadow: CollectionMeta,
        config: VectorConfig,
        jobs: Vec<Job>,
    ) -> Self {
        let mut batch = Self::new(collection, shadow, config);
        for job in jobs {
            batch.push(job);
        }
        batch
    }

    /// Whether a job fits under both bounds. An empty batch takes anything:
    /// a document too large for the bounds still has to be embedded, and it
    /// goes alone.
    fn accepts(&self, job: &Job, limits: &BatchSettings) -> bool {
        self.jobs.is_empty()
            || (self.chunks + job.chunks.len() <= limits.max_chunks
                && self.tokens + job.tokens <= limits.max_tokens)
    }

    fn full(&self, limits: &BatchSettings) -> bool {
        self.chunks >= limits.max_chunks || self.tokens >= limits.max_tokens
    }

    fn push(&mut self, job: Job) {
        // A document written twice before the batch went out needs only its
        // latest version embedded; the older version's vectors would fail
        // the stamp check after the call and be discarded unread.
        if let Some(i) = self.jobs.iter().position(|j| j.source == job.source) {
            let stale = self.jobs.remove(i);
            self.chunks -= stale.chunks.len();
            self.tokens -= stale.tokens;
        }
        self.chunks += job.chunks.len();
        self.tokens += job.tokens;
        self.jobs.push(job);
    }
}

/// A prepared document together with where its vectors go.
struct Item {
    collection: CollectionMeta,
    shadow: CollectionMeta,
    config: VectorConfig,
    job: Job,
}

/// What looking at one oplog entry decided.
enum Prepared {
    /// Handled in full: nothing to embed, or the work was not a provider call.
    Done(Outcome),
    /// A document to embed, ready to join a batch.
    Embed(Box<Item>),
}

/// What the streaming path holds between flushes: the batches, the newest
/// position seen, and when each began waiting.
///
/// Two things wait here, each with its own deadline. A partial batch waits
/// `max_wait` for company; a held position waits [`POSITION_WAIT`] for more
/// entries to cover. The position is recorded only by a flush — in the
/// commit of the last batch the flush stores, or in a commit of its own
/// when there is no batch — so the recorded position never runs ahead of an
/// entry whose vectors are still in a batch. The crash-replay guarantee is
/// unchanged; it just covers a window of entries at once rather than one.
#[derive(Default)]
struct Pending {
    /// At most one per collection, in the order the collections first
    /// appeared.
    batches: Vec<Batch>,
    /// The position of the newest entry seen since the last flush — the one
    /// to record once everything before it has landed.
    token: Option<kimmy_core::ResumeToken>,
    /// When `token` went from none to some; the position wait is measured
    /// from here, not from the newest entry, so a steady trickle still
    /// checkpoints once per [`POSITION_WAIT`] rather than never.
    held_since: Option<Instant>,
    /// When the first job now waiting arrived; the batch wait is measured
    /// from here.
    opened: Option<Instant>,
}

impl Pending {
    /// Note an entry's position as the newest to record.
    fn hold(&mut self, token: kimmy_core::ResumeToken, now: Instant) {
        self.token = Some(token);
        self.held_since.get_or_insert(now);
    }

    /// When whatever is waiting must go out: the earlier of the batch wait
    /// and the position wait, or `None` when nothing is waiting at all — no
    /// batch and no held position.
    ///
    /// The earlier, never the later: a batch's wait is the freshness a
    /// document's vectors are promised, and a position that happens to be
    /// waiting alongside it must not stretch that. It does not, because the
    /// flush a batch deadline triggers writes the position too.
    fn deadline(&self, wait: Duration) -> Option<Instant> {
        let batch = self.opened.map(|opened| opened + wait);
        let position = self.held_since.map(|since| since + position_wait());
        match (batch, position) {
            (Some(batch), Some(position)) => Some(batch.min(position)),
            (batch, position) => batch.or(position),
        }
    }

    /// Whether the item fits its collection's batch without a flush first.
    fn accepts(&self, item: &Item, limits: &BatchSettings) -> bool {
        self.batches
            .iter()
            .find(|b| b.collection.id == item.collection.id)
            .is_none_or(|b| b.accepts(&item.job, limits))
    }

    /// Add a job to its collection's batch, opening one if needed. Returns
    /// whether that batch is now full.
    fn push(&mut self, item: Item, now: Instant, limits: &BatchSettings) -> bool {
        self.opened.get_or_insert(now);
        let Item { collection, shadow, config, job } = item;
        let batch = match self.batches.iter().position(|b| b.collection.id == collection.id) {
            Some(i) => &mut self.batches[i],
            None => {
                self.batches.push(Batch::new(collection, shadow, config));
                self.batches.last_mut().expect("just pushed")
            }
        };
        batch.push(job);
        batch.full(limits)
    }
}

/// A position on its way into a batch's commit.
///
/// `flush` hands this down to the last batch it stores, so the position is
/// written by the same commit as that batch's vectors rather than by a
/// commit of its own: the ADR-125 rule that the position is recorded only
/// after the work before it has landed is then kept by one transaction
/// rather than by the order of two. `token` is the position still to
/// write, `None` once a store has committed it. `failed` records that a
/// store failed somewhere in the flush — a storage error, or a provider
/// answer with the wrong number of vectors, which `store` refuses before it
/// opens a scope; the flush then writes no position
/// at all — a failed flush commits nothing — and the token goes back to
/// [`Pending`] with its deadline untouched, for the next flush to write.
#[derive(Default)]
struct Checkpoint {
    token: Option<kimmy_core::ResumeToken>,
    failed: bool,
    /// The node's stop ended the work: nothing more is done, and nothing is
    /// recorded as done. The documents are embedded after the restart.
    stopped: Option<kimmy_storage::StopReason>,
    /// The batch was not embedded because its collection's provider failed,
    /// or is backing off from failing: it is held for a retry ([`Backoff`]).
    /// A scan reads it to stop where its provider fails, and a flush to tell
    /// a turn that only held work from one that embedded.
    deferred: bool,
}

/// How one document sent alone ended.
enum Alone {
    /// The provider's answer was stored; how many documents that wrote (none
    /// when the document moved meanwhile).
    Stored(usize),
    /// The provider refused the document as input
    /// ([`VectorError::refuses_the_input`]); the job comes back to be judged
    /// against its split ([`EmbeddingWorker::settle_refusals`]).
    RefusedAsInput(Job),
    /// The provider failed in a way a later attempt may fix; the job comes
    /// back, with the failure, to be held for one ([`Backoff`]).
    Deferred(Job, VectorError),
    /// Anything else: skipped, left stale, or ended by the stop.
    Failed,
}

/// What one collection's failing provider has left undone, and when the worker
/// next tries it.
///
/// **A collection whose provider fails waits alone.** The worker is one task
/// per node, and it used to retry a failed batch in place, every five seconds
/// for as long as the failure lasted, so one collection's provider being down
/// stopped embedding for every other collection on the node. Now the failed
/// batch is held here and the worker goes back to its loop; the collection's
/// next attempt is made from that loop when `due` comes, and the worker's only
/// waits are the loop's own, so nothing is held open between attempts and a
/// stop does not wait on a held batch.
///
/// `due` starts at [`RETRY_DELAY`] after the first failure and doubles with each
/// further one up to [`BACKOFF_CAP`]; one answered call resets it. Until `due`,
/// the collection's other batches are not sent, and not kept either: a
/// `rescan` is noted, and a scan of the collection embeds what they would have,
/// once the held batch has gone through.
///
/// **The debt is durable.** What is held is in memory, so the collection is
/// also *marked* in the store (`marked`, [`Engine::put_vector_rescan`]) before
/// the oplog position is recorded past the entries it came from. A restart
/// loads the marks and scans the marked collections, so the position advances
/// as it always does and a restart costs a scan per marked collection, not a
/// replay of the oplog. The mark is cleared when the entry is gone: recovered,
/// reconfigured, no longer owned, or dropped.
struct Backoff {
    /// Failed attempts since the provider last answered.
    failures: u32,
    due: tokio::time::Instant,
    /// The batch whose attempt failed, to try again at `due`.
    held: Option<Batch>,
    /// A scan to run once the provider answers, for what the batches skipped
    /// meanwhile, or a scan this one cut short, would have embedded.
    rescan: Option<Unscanned>,
    /// What the store holds for this collection. Only ever raised until the
    /// entry is removed, so a failed attempt cannot lower it.
    marked: Option<Unscanned>,
    /// A mark that could not be written. While there is one the position is
    /// held back instead, as the last resort: nothing durable says what a
    /// restart must scan.
    unwritten: Option<Unscanned>,
    /// The number of the mark this entry read or wrote last (ADR-231). It is
    /// the one the entry clears when it is gone: the store writes marks too,
    /// and one written since, behind where a running scan had read, stays.
    sequence: Option<u64>,
}

impl Backoff {
    fn new(now: tokio::time::Instant) -> Self {
        Self {
            failures: 0,
            due: now,
            held: None,
            rescan: None,
            marked: None,
            unwritten: None,
            sequence: None,
        }
    }
}

/// The scan a stored mark asks for.
fn scan_kind(force: bool) -> Unscanned {
    if force { Unscanned::Force } else { Unscanned::Check }
}

/// The stronger of two scan kinds: `Force` stays over `Check`.
fn stronger(a: Option<Unscanned>, b: Unscanned) -> Unscanned {
    match (a, b) {
        (Some(Unscanned::Force), _) | (_, Unscanned::Force) => Unscanned::Force,
        _ => Unscanned::Check,
    }
}

/// How long a collection waits after its `failures`th failed attempt.
fn backoff_delay(failures: u32) -> Duration {
    RETRY_DELAY.saturating_mul(1 << failures.saturating_sub(1).min(6)).min(BACKOFF_CAP)
}

/// The error the worker returns once the node's stop has ended its work.
fn stopped(reason: kimmy_storage::StopReason) -> VectorError {
    VectorError::Storage(kimmy_storage::StorageError::Stopping(reason))
}

/// The last error the worker told the class cell about, by its text. An error that
/// `call_provider` or `store` noted can still travel up through `?` and leave `run`;
/// [`note_ending`] must not say it a second time.
#[derive(Default)]
struct Noted(std::sync::Mutex<Option<String>>);

impl Noted {
    /// Tell the cell about `error` and remember that it was told.
    fn note(&self, error: &VectorError) {
        error.note_fault();
        if let Ok(mut last) = self.0.lock() {
            *last = Some(error.to_string());
        }
    }

    /// Whether `error` is the one noted last, which it is when it has travelled up
    /// from where it was noted.
    fn is_the_last(&self, error: &VectorError) -> bool {
        self.0.lock().is_ok_and(|last| last.as_deref() == Some(error.to_string().as_str()))
    }
}

/// An error that leaves `run` is classified here, per variant, for the yield
/// evaluator, **unless it was noted where it ended** (`call_provider` and `store`
/// note theirs, and a `?` can carry one up): the class counts each fault once.
fn note_ending(ended: Result<()>, noted: &Noted) -> Result<()> {
    if let Err(e) = &ended
        && !noted.is_the_last(e)
    {
        e.note_fault();
    }
    ended
}

/// Keeps a collection's vectors in step with its documents.
pub struct EmbeddingWorker {
    engine: Arc<Engine>,
    /// How documents are gathered into provider calls.
    batching: BatchSettings,
    /// Providers are built once per configuration and reused — constructing a
    /// local one loads a model, which is far too expensive per document.
    ///
    /// Keyed with the configuration that built each one, because a
    /// reconfigured collection must not keep embedding through the *old*
    /// provider — which it silently did until the reindex work made
    /// reconfiguration a live event. `None` marks a test-injected provider
    /// that no configuration should evict.
    providers: HashMap<u64, (Option<VectorConfig>, Arc<dyn EmbeddingProvider>)>,
    /// What a provider may be handed and where it may be sent (ADR-115).
    /// Consulted when a provider is built — here, at use time, and not only
    /// when the configuration was accepted, because a configuration also
    /// arrives by replication from a member whose API this node never saw.
    policy: ProviderPolicy,
    /// Configurations the policy refused, by collection, with the refusal as
    /// it was logged. A refusal is permanent for that configuration and is
    /// said once; every document behind it is skipped quietly until the
    /// collection is reconfigured, which evicts the entry.
    refused: HashMap<u64, (VectorConfig, String)>,
    /// The collections, by their shadow's id, for which this run has said that
    /// a document's removed text is held back from the provider.
    said_removed_text: std::sync::Mutex<HashSet<u64>>,
    /// Documents written by another node, waiting to see whether that node
    /// embeds them. Ordered by deadline, which insertion order already gives.
    deferred: VecDeque<Deferred>,
    /// Whether the last drain of `deferred` put a document back after a
    /// retryable failure. While it does, an idle turn is not progress: the
    /// worker is retrying, not idle (ADR-187). Documents merely waiting out
    /// another member's grace are not this: they are ordinary on a cluster.
    deferred_retrying: bool,
    /// Collections whose provider is failing, by collection id ([`Backoff`]).
    backoff: HashMap<u64, Backoff>,
    /// The store's count of marks as it was when they were last read.
    marks_read_to: u64,
    /// The last error told to the class cell, so one that travels up is not told twice.
    noted: Noted,
    /// A test's way to make every scan mark fail to write.
    #[cfg(test)]
    refuse_marks: bool,
    /// The options of every stream the worker opened, in order, for a test to read.
    #[cfg(test)]
    opened: Arc<std::sync::Mutex<Vec<kimmy_storage::WatchOptions>>>,
    /// Whether *this* node owns embedding work for a collection, injected by
    /// the caller because [`crate`] sits below the cluster crates that know
    /// the member set. The closure receives a stable `"{db}/{collection}"`
    /// key and answers with the same rendezvous hash the webhook dispatcher
    /// and the expiry sweeper use, so all three subsystems land their work on
    /// the same nodes for the same membership.
    ///
    /// `None` — the default, and what every single-node deployment runs —
    /// owns everything, which is exactly right: with no peers there is
    /// nobody to defer to.
    am_owner: Option<OwnerCheck>,
    /// When ownership was last re-evaluated, and what it settled at for each
    /// embedded collection (`db/collection`): the state a *gain* is measured
    /// against (ADR-201).
    ownership_checked: Option<Instant>,
    ownership_settled: HashMap<String, bool>,
    /// Since when a collection this member did not own has been answered as
    /// owned, until it has held for [`OWNERSHIP_SETTLE`] and is rescanned.
    ownership_gaining: HashMap<String, Instant>,
    /// [`OWNERSHIP_TICK`] and [`OWNERSHIP_SETTLE`], held here so a test can
    /// shorten them and drive a running worker through a gain.
    ownership_tick: Duration,
    ownership_settle: Duration,
    /// Counters behind `/metrics`. Plain atomics for the same reason
    /// `kimmy_api::metrics` is plain atomics: a fixed small set of series
    /// does not want a registry dependency. Shared by handle so the
    /// renderer can read them after the worker has been spawned.
    counters: Arc<WorkerCounters>,
    /// The node's stop, for the `embedding_worker:stall` test switch's own stall
    /// point (ADR-213). `None` in a build or test that wires none.
    shutdown: Option<kimmy_task::Shutdown>,
}

/// Worker-side counts for `/metrics`, shared between the worker task and the
/// renderer by handle. See `kimmy_api::metrics`, which renders these as the
/// `kimmy_embed_*` series.
///
/// Deliberately counts *documents* and *chunks* separately: a chunk count
/// without a document count cannot distinguish "one huge document" from
/// "many small ones", and the provider bill scales with chunks while the
/// operational question ("is it keeping up?") scales with documents.
#[derive(Debug, Default)]
pub struct WorkerCounters {
    /// Documents whose vectors were written by this node, streaming or
    /// backfill.
    pub documents_embedded: AtomicU64,
    /// Chunks written — the number of provider inputs, and so the closest
    /// proxy there is for provider spend.
    pub chunks_embedded: AtomicU64,
    /// Documents held for a later re-check because another node wrote them.
    pub deferred: AtomicU64,
    /// Documents dropped un-embedded because this node does not own the
    /// collection. The signature of ownership working: without the gate this
    /// counter's work would have been duplicate provider calls.
    pub skipped_not_owned: AtomicU64,
    /// Documents or scans skipped because a collection is configured for
    /// vectors and its shadow collection is not here (ADR-178). A
    /// configuration can stand without its shadow: restored from a snapshot
    /// page that did not carry the shadow, or applied from an entry older
    /// than a drop of the shadow this member holds. Skipped and counted
    /// rather than failing, which stopped the worker for good.
    pub skipped_no_shadow: AtomicU64,
    /// Provider calls that failed, retryable and permanent together. A
    /// number climbing while `documents_embedded` does not move is the
    /// "provider is down" signature.
    pub failures: AtomicU64,
    /// Documents not sent to the provider because they still hold text that a
    /// drop of their collection removed, which no sweep has reached yet
    /// (ADR-231). Each time one was held back, not each document.
    pub removed_text_not_sent: AtomicU64,
    /// The transport failures among `failures`, by what failed — connect,
    /// timeout, reset, other — in [`TransportKind::ALL`] order. Splitting
    /// them is what lets an operator tell a DNS or firewall problem from a
    /// slow provider from a load balancer closing idle connections without
    /// reading logs.
    pub transport: [AtomicU64; 4],
    /// When the worker last finished a flush that committed, or an idle turn
    /// with nothing waiting: `kimmy_task_progress_age_seconds{task="embedding_worker"}`
    /// is the time since this, and the time since the process started before
    /// the first. **Not** reset by a turn that is retrying a provider or a
    /// store, so a worker retrying for ever reads as old, like a dead one.
    last_progress: parking_lot::Mutex<Option<std::time::Instant>>,
}

impl WorkerCounters {
    /// When the worker last made progress; `None` before it first did.
    pub fn last_progress(&self) -> Option<std::time::Instant> {
        *self.last_progress.lock()
    }

    fn progressed(&self) {
        *self.last_progress.lock() = Some(std::time::Instant::now());
    }

    /// A counter set with every field named here, for another crate's
    /// metrics test: `last_progress` is private, with no public setter, so
    /// a test that wants `kimmy_task_progress_age_seconds{task="embedding_worker"}`
    /// reading something other than the since-start fallback has no other
    /// way to seed one. Never compiled into a build that ships (`test-hooks`
    /// is off by default, and only a dev-dependency enables it).
    #[cfg(any(test, feature = "test-hooks"))]
    #[allow(clippy::too_many_arguments)]
    pub fn for_test(
        last_progress: Option<std::time::Instant>,
        documents_embedded: u64,
        chunks_embedded: u64,
        deferred: u64,
        skipped_not_owned: u64,
        skipped_no_shadow: u64,
        removed_text_not_sent: u64,
        failures: u64,
        transport: [u64; 4],
    ) -> Self {
        Self {
            documents_embedded: AtomicU64::new(documents_embedded),
            chunks_embedded: AtomicU64::new(chunks_embedded),
            deferred: AtomicU64::new(deferred),
            skipped_not_owned: AtomicU64::new(skipped_not_owned),
            skipped_no_shadow: AtomicU64::new(skipped_no_shadow),
            failures: AtomicU64::new(failures),
            removed_text_not_sent: AtomicU64::new(removed_text_not_sent),
            transport: transport.map(AtomicU64::new),
            last_progress: parking_lot::Mutex::new(last_progress),
        }
    }

    fn embedded(&self, chunks: usize) {
        self.documents_embedded.fetch_add(1, Ordering::Relaxed);
        self.chunks_embedded.fetch_add(chunks as u64, Ordering::Relaxed);
    }

    /// Count a failed provider call, and its transport kind when it has one.
    fn failed(&self, error: &VectorError) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        let kind = match error {
            VectorError::Transport { kind, .. } => Some(*kind),
            // A host not looked up because the lookups were all busy fails
            // where DNS does, before any connection.
            VectorError::ResolverBusy { .. } => Some(TransportKind::Connect),
            _ => None,
        };
        if let Some(kind) = kind {
            let i = TransportKind::ALL.iter().position(|k| *k == kind).unwrap_or(3);
            self.transport[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Transport failures of one kind.
    pub fn transport_failures(&self, kind: TransportKind) -> u64 {
        let i = TransportKind::ALL.iter().position(|k| *k == kind).unwrap_or(3);
        self.transport[i].load(Ordering::Relaxed)
    }
}

/// A document another node wrote, to be re-checked once its owner has had
/// [`FOREIGN_GRACE`] to embed it.
///
/// Holds ids rather than the entry: by the time this is examined the document
/// may have been replaced or deleted, and the re-check has to see whatever is
/// current, not what this entry described.
struct Deferred {
    collection: kimmy_core::CollectionId,
    source: kimmy_core::DocId,
    due: Instant,
    /// When the document was first deferred; the age [`DEFERRAL_MAX_AGE`] is
    /// measured from.
    since: Instant,
}

/// What one processed entry did, so tests and metrics can tell the cases apart.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Outcome {
    /// Vectors were written.
    Embedded { chunks: usize },
    /// The document's vectors were removed.
    Removed,
    /// A `ConfigureVectors` entry triggered a scan of the whole collection.
    Backfilled { embedded: usize },
    /// Nothing to do: not a vector-enabled collection, no embeddable text, or
    /// the vectors were already current.
    Skipped,
    /// This node does not own the collection, so the write is held rather
    /// than embedded. Re-checked after [`FOREIGN_GRACE`] and embedded then
    /// only if ownership has moved here in the meantime.
    Deferred,
}

/// What re-checking one deferred document found.
enum Recheck {
    /// This node owns the collection now and the vectors were missing.
    Embedded,
    /// This node owns the collection and the vectors were already current.
    Current,
    /// Someone else still owns the collection.
    NotOwner,
    /// Nothing to embed: the collection is gone or no longer server-embedded.
    Gone,
}

impl EmbeddingWorker {
    pub fn new(engine: Arc<Engine>) -> Self {
        Self {
            engine,
            batching: BatchSettings::default(),
            providers: HashMap::new(),
            policy: ProviderPolicy::default(),
            refused: HashMap::new(),
            said_removed_text: std::sync::Mutex::new(HashSet::new()),
            deferred: VecDeque::new(),
            deferred_retrying: false,
            backoff: HashMap::new(),
            marks_read_to: 0,
            noted: Noted::default(),
            #[cfg(test)]
            refuse_marks: false,
            #[cfg(test)]
            opened: Arc::default(),
            am_owner: None,
            ownership_checked: None,
            ownership_settled: HashMap::new(),
            ownership_gaining: HashMap::new(),
            ownership_tick: OWNERSHIP_TICK,
            ownership_settle: OWNERSHIP_SETTLE,
            counters: Arc::new(WorkerCounters::default()),
            shutdown: None,
        }
    }

    /// Hand the worker the node's stop, so the `embedding_worker:stall` test
    /// switch can hold the loop at its `Waiting` point until the stop begins.
    pub fn set_shutdown(&mut self, shutdown: kimmy_task::Shutdown) {
        self.shutdown = Some(shutdown);
    }

    /// Set how documents are gathered into provider calls. See
    /// [`BatchSettings`] for the bounds and their defaults.
    pub fn set_batching(&mut self, batching: BatchSettings) {
        self.batching = batching;
    }

    /// Install the operator's provider policy. Call before [`Self::run`]: a
    /// provider built under the default policy is not rebuilt when this
    /// changes, and the default admits nothing the operator's would not.
    pub fn set_policy(&mut self, policy: ProviderPolicy) {
        self.policy = policy;
    }

    /// Install the cluster-ownership check. See the `am_owner` field for why
    /// it is injected rather than computed here.
    ///
    /// The key format is `{db}/{collection}` — names, not ids, because names
    /// are what every node agrees on across a restore, and because the key is
    /// hashed, not parsed.
    pub fn set_owner_check(&mut self, f: OwnerCheck) {
        self.am_owner = Some(f);
    }

    /// The counters to hand the `/metrics` renderer. Call once, before
    /// [`Self::run`]: the renderer keeps the handle, so replacing it later
    /// would fork the counts.
    pub fn counters(&self) -> Arc<WorkerCounters> {
        Arc::clone(&self.counters)
    }

    /// Replace the built-in counters with a caller-supplied set — how
    /// `kimmyd` shares one handle between the worker task and `/metrics`.
    pub fn set_counters(&mut self, counters: Arc<WorkerCounters>) {
        self.counters = counters;
    }

    /// Whether this node owns embedding for a collection. With no check
    /// installed — single node, or a caller that has not wired clustering —
    /// everything is owned, which is the correct default.
    fn is_owner_of(&self, db: &str, collection: &str) -> bool {
        match &self.am_owner {
            None => true,
            Some(f) => f(&format!("{db}/{collection}")),
        }
    }

    /// Run until the worker is stopped or fails. It never returns `Ok`: a stream that
    /// ends with no stop underway is [`VectorError::StreamEnded`], so that the retry loop
    /// reopens it from the recorded position.
    ///
    /// Starts from the recorded position, or from the beginning of the oplog
    /// on first run — which is what backfills a collection that already had
    /// documents when embedding was enabled.
    ///
    /// **A lost position is recovered, not fatal.** The recorded position is
    /// an oplog arrival, and retention collects the oplog: a node that was
    /// down, or partitioned, for longer than `oplog_retention_secs` comes
    /// back to a position the oplog no longer holds. Before this, `watch`
    /// refused it and the worker returned the error — `kimmyd` logged
    /// "embedding worker stopped" once and ran on with **no embedding worker
    /// at all**, silently, until the next restart hit the same position and
    /// stopped again. Seen on a three-member cluster after a member spent ten
    /// hours unable to sync: it came back, owned a collection, and embedded
    /// nothing from then on. The same applies to a stream invalidated
    /// mid-run, which used to end the worker just as quietly.
    ///
    /// Recovery is two steps in a deliberate order: open a fresh stream from
    /// the oldest retained entry — `watch` subscribes before it reads, so
    /// anything written from here on is in the stream — and *then* rescan
    /// every owned, server-embedded collection for documents whose vectors
    /// are stale or missing, which covers the history retention already
    /// collected. Embedding is idempotent (`vectors_are_stale`), so the
    /// overlap between the two costs storage reads, not provider calls.
    pub async fn run(&mut self) -> Result<()> {
        let ended = self.run_loop().await;
        note_ending(ended, &self.noted)
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut resume = stored_position(&self.engine)?;
        let mut recovering = false;
        // What the last run left owed: its held and skipped batches were
        // recorded as marks before the position passed them, so a start finds
        // them here and scans those collections, rather than the oplog.
        self.load_marks().await?;
        loop {
            let options = WatchOptions {
                resume_after: resume.clone(),
                // No recorded position means everything so far is unembedded.
                start_at: resume.is_none().then_some(Hlc::ZERO),
                // The one reader that is shown no document (plan 3.5.7): it acts on each entry, and keeps
                // pair C's boundary.
                reader: Reader::WakeUp,
            };
            #[cfg(test)]
            self.opened.lock().unwrap().push(options.clone());
            let mut stream = match self.engine.watch(WatchScope::Cluster, options) {
                Ok(stream) => stream,
                Err(e) if is_lost_position(&e) && resume.is_some() => {
                    warn!(
                        error = %e,
                        "embedding worker's recorded position has been collected; restarting \
                         from the oldest retained entry and rescanning owned collections"
                    );
                    resume = None;
                    recovering = true;
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            info!(resumed = resume.is_some(), recovering, "embedding worker started");

            if std::mem::take(&mut recovering) {
                let embedded = self.rescan_owned().await?;
                info!(embedded, "rescanned owned collections after a lost position");
            }

            let reason = self.drive(&mut stream).await?;
            // An invalidated stream cannot be trusted to be gap-free,
            // and silently continuing would leave documents
            // unembedded. Neither would stopping.
            warn!(?reason, "change stream invalidated; recovering with a rescan");
            resume = None;
            recovering = true;
        }
    }

    /// Drain pending per-document vector cleanups made due by late chunks arriving over a
    /// tombstone on this member. Independent of provider (`byo` included) and ownership; each
    /// cleanup clears its due mark in its own transaction.
    async fn run_due_cleanups(&mut self) -> Result<()> {
        const CLEANUP_DUE_BATCH: usize = 64;
        loop {
            let due = self.engine.vector_cleanups_due(CLEANUP_DUE_BATCH)?;
            if due.is_empty() {
                return Ok(());
            }
            for (coll_id, source) in &due {
                let Some(collection) = self.engine.collection_by_id(*coll_id)? else {
                    self.engine.clear_vector_cleanup_due(*coll_id, source)?;
                    continue;
                };
                let Some(shadow) = self.shadow_of(&collection.db, &collection.name, false)? else {
                    self.engine.clear_vector_cleanup_due(*coll_id, source)?;
                    continue;
                };
                let removed =
                    self.engine.delete_vectors_of_a_gone_document(&collection, &shadow, source)?;
                debug!(chunks = removed, "ran due vector cleanup for gone document");
            }
            if due.len() < CLEANUP_DUE_BATCH {
                return Ok(());
            }
        }
    }

    /// Process one stream until it is invalidated, which returns the reason, or it ends,
    /// which is an error: a stop, or [`VectorError::StreamEnded`].
    ///
    /// Entries that need a provider call are gathered into batches — one per
    /// collection, bounded by [`BatchSettings`] — and sent when a batch is
    /// full, when the oldest waiting job has waited `max_wait`, or when the
    /// stream ends. Everything else an entry can mean (a delete, a skip, a
    /// deferral, a configuration change) is handled the moment it arrives.
    ///
    /// The position is never written per entry. It is held with the batches
    /// and written by the same flush: when a batch goes out, when a held
    /// position has waited [`POSITION_WAIT`] — checked after every entry as
    /// well as when the stream is idle, since a draining stream never idles —
    /// when the stream ends or is invalidated, and before a configuration
    /// change's backfill. A run of
    /// entries the worker has nothing to do with — a replicated batch
    /// published in one burst, a bulk insert into a collection with no
    /// vector configuration — is one position write, not one per entry.
    async fn drive(
        &mut self,
        stream: &mut kimmy_storage::ChangeStream,
    ) -> Result<kimmy_storage::InvalidateReason> {
        let mut pending = Pending::default();
        // The store's count of commits when what they may leave for this worker was last read.
        let mut looked_at: Option<u64> = None;
        loop {
            // Register wakeup on an owned Engine Arc before draining due cleanups so a commit
            // arriving concurrently cannot be missed before the select below.
            let cleanup_engine = Arc::clone(&self.engine);
            let cleanup_wake = cleanup_engine.wait_vector_cleanup_due();
            tokio::pin!(cleanup_wake);
            cleanup_wake.as_mut().enable();
            // Both of these read what a commit left, so where none has landed since they last did they would read the
            // same: an entry of a batch already read costs no read here. The count is taken before them, and it moves
            // before the wakeup above fires. It moves just after the commit can be read, so a turn in between looks one
            // turn late, at most a deferral tick.
            let commits = self.engine.commits();
            let look = looked_at != Some(commits);
            if look {
                self.run_due_cleanups().await?;
            }

            // The next collection whose provider failed and whose attempt has
            // come due, before anything else, so a start sees the scans its
            // marks owe at once and every other turn ends here. The store
            // writes marks of its own (ADR-231), where it removed or changed
            // something no entry will wake this worker for: where it has
            // written one since they were last read, they are read first.
            if look && self.engine.vector_rescan_sequence()? != self.marks_read_to {
                self.load_marks().await?;
            }
            looked_at = Some(commits);
            self.retry_one_collection().await?;
            // A collection whose ownership moved to this member is rescanned
            // once the move has held (ADR-201). What was gathered goes first,
            // so the rescan does not sit behind a partial batch's wait.
            if self.ownership_due(Instant::now()) {
                self.flush(&mut pending).await?;
                self.rescan_gained(Instant::now()).await?;
            }
            // Timed rather than a plain await, so a partial batch and a held
            // position go out on schedule and deferred documents are still
            // re-checked on a cluster that has gone quiet. `next` is safe to
            // cancel here. It has two awaits:
            //
            // - the wake-up channel, reached once nothing new is on disk;
            // - a budget point (`tokio::task::consume_budget`) before each
            //   replay batch read.
            //
            // At either, every entry of the last batch read has been handed
            // over, what that batch's read covered has been merged into the
            // stream's delivered vector, and where to read next is kept in
            // `next_replay_from`, from which the next call recomputes it. So a
            // dropped future costs a wake-up at most, never a position: the
            // next call reads the arrival index again from there. The budget
            // point means this timeout can now also fire between two batches
            // of a long replay, which the next call carries on from.
            // Woken at the ownership tick as well, so a quiet stream still asks
            // who owns what on schedule; in a build it is the deferral tick.
            let tick = if self.am_owner.is_some() {
                deferral_tick().min(self.ownership_tick)
            } else {
                deferral_tick()
            };
            let wait = pending
                .deadline(self.batching.max_wait)
                .map_or(tick, |due| due.saturating_duration_since(Instant::now()).min(tick));
            // No separate wake-up for a collection's next attempt: the tick is
            // never longer than the shortest delay, `RETRY_DELAY`, so an
            // attempt is made at most one turn after it falls due.
            // The loop's own wait: the class is `Waiting`, with its own bound, and
            // the `embedding_worker:stall` test switch holds it here, where a real
            // stall of this loop would be (ADR-213). Back to `Local` the moment
            // the wait ends: what follows is the worker's own work.
            class_step::phase(class_step::Phase::Waiting);
            if let Some(shutdown) = &self.shutdown {
                kimmy_task::stall_point("embedding_worker", shutdown).await;
            }
            let waited = tokio::time::timeout(wait, async {
                tokio::select! {
                    biased;
                    _ = &mut cleanup_wake => Ok::<Option<Option<Met>>, std::convert::Infallible>(None),
                    met = stream.next_concerning(&self.engine, Feature::Vectors) => Ok(Some(met)),
                }
            })
            .await;
            class_step::phase(class_step::Phase::Local);
            let met = match waited {
                Ok(Ok(None)) => {
                    // Woken for a due vector cleanup; loop immediately to run it.
                    continue;
                }
                Ok(Ok(Some(Some(met)))) => met,
                Ok(Ok(Some(None))) => {
                    // A stream the stop ended: what it gathered is embedded
                    // after the restart, and no position is written for it.
                    if let Some(reason) =
                        self.engine.walk_stop(kimmy_storage::WalkScope::Background)
                    {
                        return Err(stopped(reason));
                    }
                    if let Some(token) = stream.take_filtered_checkpoint() {
                        pending.hold(token, Instant::now());
                    }
                    self.flush(&mut pending).await?;
                    let cause = stream.ended_by().map_or_else(
                        || "the stream closed with no storage error recorded".to_owned(),
                        ToString::to_string,
                    );
                    return Err(VectorError::StreamEnded { cause });
                }
                Ok(Err(infallible)) => match infallible {},
                Err(_) => {
                    // The combined deadline: whichever of the batch wait and
                    // the position wait is due, one flush serves both. Any
                    // entries the change stream filtered out (such as hidden
                    // stage writes during a replacing `$out`) still advance
                    // the held position so a quiet cluster does not fall behind
                    // oplog retention on restart.
                    let now = Instant::now();
                    if let Some(token) = stream.take_filtered_checkpoint() {
                        pending.hold(token, now);
                    }
                    if pending.deadline(self.batching.max_wait).is_some_and(|due| due <= now) {
                        self.flush(&mut pending).await?;
                    }
                    self.drain_deferred(now).await;
                    self.idle_turn(&pending);
                    continue;
                }
            };

            let (entry, token) = match met {
                Met::Event(ChangeEvent::Change { entry, token, .. }) => (Some(entry), token),
                // Entries of collections with no vector configuration, however many: a position to hold.
                Met::Passed(token) => (None, token),
                Met::Event(ChangeEvent::Invalidate { reason }) => {
                    // What was gathered is real work from a stream that was
                    // good when it delivered it; cheaper to finish than to
                    // leave for the rescan.
                    self.flush(&mut pending).await?;
                    return Ok(reason);
                }
            };

            // A configuration change rescans the collection under the new
            // configuration. Anything gathered under the old one goes first:
            // its stamp check would still pass after the scan, and it would
            // overwrite the new model's vectors with the old model's.
            if entry.as_ref().is_some_and(|entry| entry.kind == OpKind::ConfigureVectors) {
                self.flush(&mut pending).await?;
            }

            let prepared = match &entry {
                Some(entry) => self.prepare_or_skip(entry).await?,
                None => Prepared::Done(Outcome::Skipped),
            };

            match prepared {
                // Held, not written: the position is recorded by a flush,
                // only after the work is done, so a crash re-processes rather
                // than skips. Re-processing is safe because embedding is
                // idempotent and every other outcome is re-derived. Writing
                // it here instead — which this arm did until ADR-125 — cost
                // one commit and one fsync per oplog entry on every member,
                // for entries the worker had nothing to do with.
                Prepared::Done(_) => pending.hold(token, Instant::now()),
                Prepared::Embed(item) => {
                    if !pending.accepts(&item, &self.batching) {
                        self.flush(&mut pending).await?;
                    }
                    let now = Instant::now();
                    let full = pending.push(*item, now, &self.batching);
                    pending.hold(token, now);
                    if full {
                        self.flush(&mut pending).await?;
                    }
                }
            }

            // The deadline is checked here as well as in the timeout branch,
            // because the timeout never fires during a drain: `next` returns
            // without waiting while the arrival index has entries queued, so
            // on a backlog the timed wait above is never reached. Without
            // this, a held position waited for the whole drain — a member
            // coming back to an hour of entries would checkpoint nothing
            // until it had caught up — and a partial batch whose entries
            // were slow to prepare waited past `max_wait`. A batch that is
            // full still goes the moment it fills, above.
            let now = Instant::now();
            if pending.deadline(self.batching.max_wait).is_some_and(|due| due <= now) {
                self.flush(&mut pending).await?;
            }

            // Also here, not only on the idle tick: a busy cluster may never
            // reach the timeout, and a deferral that is due should not have to
            // wait for a lull.
            self.drain_deferred(now).await;
        }
    }

    /// Send everything gathered, oldest collection first, and record the
    /// position that covers it in the last batch's own commit.
    ///
    /// Any batch here may span several collections' worth of entries in the
    /// stream, and the token recorded is the newest one seen: by the time it
    /// is written every entry before it has either been handled on arrival or
    /// embedded just now. It is written by the store of the last batch — one
    /// commit for the batch's vectors and the position together, where it
    /// was one for the batch and a second for the position — and by a commit
    /// of its own only when no store carried it: there may be no batch at
    /// all — a position that has waited [`POSITION_WAIT`] with nothing to
    /// embed flushes through here too, and that is the one position write
    /// for however many entries were held, as before — or the last batch may
    /// have stored nothing, its documents skipped or refused. The provider
    /// calls are made before any of that: a scope holds the engine's one
    /// writer, and nothing network-bound runs inside one.
    ///
    /// A store that fails is logged where it fails and leaves its documents
    /// stale for a rescan to find, as before; what changes is the position.
    /// A flush in which a store failed writes no position: the token goes
    /// back to `pending` with its deadline untouched, so the next flush —
    /// due when the position wait elapses, or sooner with the next batch —
    /// writes it. The deadline rule is unchanged; the failed flush simply
    /// commits nothing.
    async fn flush(&mut self, pending: &mut Pending) -> Result<()> {
        let batches = std::mem::take(&mut pending.batches);
        pending.opened = None;
        let count = batches.len();
        let mut checkpoint = Checkpoint::default();
        let mut written = 0;
        for (i, batch) in batches.into_iter().enumerate() {
            // Only the last batch carries the position, and only while no
            // store has failed and every held collection's mark is written:
            // the position must not land in a commit that follows a batch whose
            // vectors did not, nor ahead of the mark that says what is owed.
            if i + 1 == count && !checkpoint.failed && !self.marks_unwritten() {
                checkpoint.token = pending.token.take();
            }
            written += self.embed_batch(batch, &mut checkpoint).await;
            if checkpoint.stopped.is_some() {
                break;
            }
        }
        // A held batch or a skipped one is recorded as a mark before the
        // position moves (`Backoff`), so the position goes on as always. Only
        // a mark that could not be written holds it, since then a restart
        // would not know what it owes. Held for the next flush, not written.
        let unwritten = self.marks_unwritten();
        if checkpoint.failed || unwritten {
            pending.token = pending.token.take().or(checkpoint.token.take());
            if unwritten && pending.token.is_some() {
                // Looked at again in a position wait, not at once.
                pending.held_since = Some(Instant::now());
            }
            if let Some(reason) = checkpoint.stopped {
                return Err(stopped(reason));
            }
            // The other collections are embedding: that is progress.
            if !checkpoint.failed && written > 0 {
                self.counters.progressed();
            }
            return Ok(());
        }
        if let Some(token) = pending.token.take().or(checkpoint.token) {
            self.engine.put_consumer_position(CONSUMER, token)?;
        }
        pending.held_since = None;
        // A turn that only held a failing collection's batch is not progress:
        // the age keeps climbing for a provider that stays down.
        if !checkpoint.deferred || written > 0 {
            self.counters.progressed();
        }
        Ok(())
    }

    /// Bring every owned, server-embedded collection up to date by scanning
    /// it — the recovery for a stream position the oplog no longer holds.
    ///
    /// Returns how many documents were embedded. Collections owned elsewhere
    /// are skipped and counted, exactly as a replicated backfill is: their
    /// owner runs the same recovery when its own position is lost, and
    /// replication carries the vectors here.
    async fn rescan_owned(&mut self) -> Result<usize> {
        let mut embedded = 0;
        for db in self.engine.list_databases()? {
            for collection in self.engine.list_collections(&db.name)? {
                if kimmy_core::vector_meta::is_shadow(&collection.name) {
                    continue;
                }
                let Some(config) = collection.vector.clone() else {
                    continue;
                };
                if !config.provider.embeds_server_side() {
                    continue;
                }
                if !self.is_owner_of(&db.name, &collection.name) {
                    self.counters.skipped_not_owned.fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                if collection.vector.is_none() {
                    continue;
                }
                let Some(shadow) = self.shadow_of(&db.name, &collection.name, true)? else {
                    continue;
                };
                let scanned = self
                    .scan_collection(
                        &collection,
                        &shadow,
                        &config,
                        "a lost stream position",
                        Unscanned::Force,
                    )
                    .await?;
                embedded += scanned.embedded;
                // Just covered: owned and settled, so the first evaluation after
                // this start does not rescan it again as a first sight. Unless
                // the scan handed the collection over: see `settle_after`.
                self.settle_after(&collection, &scanned);
            }
        }
        Ok(embedded)
    }

    /// Whether it is time to ask again which collections this member owns.
    /// Never with no ownership check installed: everything is owned, always.
    fn ownership_due(&self, now: Instant) -> bool {
        self.am_owner.is_some()
            && self
                .ownership_checked
                .is_none_or(|at| now.saturating_duration_since(at) >= self.ownership_tick)
    }

    /// Ask which embedded collections this member owns now and rescan the ones
    /// whose ownership moved to it and has held for [`OWNERSHIP_SETTLE`].
    ///
    /// **Why a worker that owns a collection can be missing its documents.**
    /// Deferrals expire after ten minutes, and they live only in memory, so a
    /// collection whose ownership moved between members (a peer left, one began
    /// catching up, one's worker was switched off) would otherwise lose the
    /// documents the previous owner had deferred, silently. A rescan finds what
    /// is stale or missing and embeds only that ([`Unscanned::Check`]): a
    /// record behind its document, or made under another configuration than
    /// the collection's (ADR-203), so a reindex the previous owner left
    /// unfinished is finished here. It forces every record with no
    /// fingerprint only when this member recorded
    /// a completed scan under a configuration that has since changed and its
    /// own stream has not yet passed the change (a member that skips a
    /// change's backfill forgets what it recorded). So a collection the
    /// previous owner had kept up costs reads, not provider calls. What
    /// remains of the gap [`Unscanned::Check`] names is an unfinished reindex
    /// of records with no fingerprint.
    ///
    /// **A first sight after a start is a gain.** The position a worker resumes
    /// from has passed every document it deferred, and the deferrals went with
    /// the process that held them, so a member that starts owning a collection
    /// may be its only chance at documents the previous owner, or it itself
    /// before the restart, deferred. Every collection owned at the first
    /// evaluation is therefore rescanned once, after the same settle, on the
    /// same terms. A collection a lost position's recovery has just scanned is
    /// not rescanned again. A collection first seen later, created while this
    /// worker runs, is the stream's to cover. **A flap is not a gain**: a gain that
    /// reverses before it has held resets. **One collection per evaluation**,
    /// and a scan counts as progress a batch at a time, so a large rescan
    /// neither holds the loop for long nor makes the worker look stalled.
    ///
    /// The registry, the owner checks (which may rebuild this member's block
    /// from the schema) and the scan's reads run off the async worker
    /// (ADR-153).
    async fn rescan_gained(&mut self, now: Instant) -> Result<()> {
        if self.am_owner.is_none() {
            return Ok(());
        }
        let started = self.ownership_checked.is_none();
        self.ownership_checked = Some(now);
        let embedded =
            kimmy_storage::blocking(|| -> Result<Vec<(CollectionMeta, String, bool)>> {
                let mut embedded = Vec::new();
                for db in self.engine.list_databases()? {
                    for collection in self.engine.list_collections(&db.name)? {
                        if kimmy_core::vector_meta::is_shadow(&collection.name) {
                            continue;
                        }
                        let Some(config) = &collection.vector else { continue };
                        if !config.provider.embeds_server_side() {
                            continue;
                        }
                        let key = format!("{}/{}", db.name, collection.name);
                        let owner = self.is_owner_of(&db.name, &collection.name);
                        embedded.push((collection, key, owner));
                    }
                }
                Ok(embedded)
            })?;
        // What this member owns of the embedded collections, as of this ownership
        // tick, and a beat: the class's heartbeat while it is idle (ADR-213).
        let owned = embedded.iter().filter(|(_, _, owner)| *owner).count();
        class_step::with_cell(|cell| cell.set_owned(owned as u64));
        class_step::beat();
        let mut seen = std::collections::HashSet::new();
        let mut due: Option<(CollectionMeta, String)> = None;
        for (collection, key, owner) in embedded {
            seen.insert(key.clone());
            match (self.ownership_settled.get(&key).copied(), owner) {
                // Owned at the first evaluation after a start: a gain.
                (None, true) if started => {
                    self.ownership_settled.insert(key.clone(), false);
                    self.ownership_gaining.insert(key, now);
                }
                (None, owner) => {
                    self.ownership_settled.insert(key, owner);
                }
                (Some(true), true) => {}
                (Some(true), false) => {
                    self.ownership_settled.insert(key.clone(), false);
                    self.ownership_gaining.remove(&key);
                }
                (Some(false), false) => {
                    self.ownership_gaining.remove(&key);
                }
                (Some(false), true) => match self.ownership_gaining.get(&key) {
                    None => {
                        self.ownership_gaining.insert(key, now);
                    }
                    Some(since) => {
                        if now.saturating_duration_since(*since) >= self.ownership_settle
                            && due.is_none()
                        {
                            due = Some((collection, key));
                        }
                    }
                },
            }
        }
        self.ownership_settled.retain(|key, _| seen.contains(key));
        self.ownership_gaining.retain(|key, _| seen.contains(key));

        let Some((collection, key)) = due else { return Ok(()) };
        let Some(config) = collection.vector.clone() else { return Ok(()) };
        let shadow =
            kimmy_storage::blocking(|| self.shadow_of(&collection.db, &collection.name, true))?;
        let Some(shadow) = shadow else {
            self.ownership_settled.insert(key.clone(), true);
            self.ownership_gaining.remove(&key);
            return Ok(());
        };
        let scanned = self
            .scan_collection(&collection, &shadow, &config, "ownership gained", Unscanned::Check)
            .await?;
        info!(
            db = %collection.db,
            collection = %collection.name,
            embedded = scanned.embedded,
            "rescanned a collection whose ownership moved to this member"
        );
        self.settle_after(&collection, &scanned);
        Ok(())
    }

    /// Hold a document this node does not own for a later re-check.
    fn defer(&mut self, collection: kimmy_core::CollectionId, source: kimmy_core::DocId) {
        // Replaced rather than duplicated: a document written twice in quick
        // succession only needs one re-check, and it needs the later deadline.
        self.deferred.retain(|d| !(d.collection == collection && d.source == source));
        let now = Instant::now();
        self.deferred.push_back(Deferred {
            collection,
            source,
            due: now + FOREIGN_GRACE,
            since: now,
        });
        self.counters.deferred.fetch_add(1, Ordering::Relaxed);

        while self.deferred.len() > MAX_DEFERRED {
            // Made due immediately rather than dropped -- see MAX_DEFERRED.
            if let Some(oldest) = self.deferred.front_mut() {
                oldest.due = Instant::now();
                break;
            }
        }
    }

    /// Re-check every due deferral: embed it if this node has become the
    /// collection's owner and the vectors are still missing, hold it a while
    /// longer if someone else still owns it, let it go once it is older than
    /// [`DEFERRAL_MAX_AGE`].
    ///
    /// On a healthy cluster this embeds nothing and costs a storage read per
    /// item: the owner embedded the document from its own stream long before
    /// the grace ran out. `now` is a parameter so a test can reach the
    /// deadline without sleeping through [`FOREIGN_GRACE`].
    pub async fn drain_deferred(&mut self, now: Instant) -> usize {
        let mut embedded = 0;
        let (mut processed, mut retrying) = (false, false);
        // Collections whose provider has failed in this pass, and the
        // documents passed over for them. A failing collection costs the pass
        // one provider call, and the documents behind it are not tried, so
        // they cannot hold up another collection's: they go back after the
        // pass, due again after the delay a failed re-check waits.
        let mut failing = std::collections::HashSet::new();
        let mut passed_over = Vec::new();

        while self.deferred.front().is_some_and(|d| d.due <= now) {
            let Some(item) = self.deferred.pop_front() else { break };
            processed = true;
            if failing.contains(&item.collection) || self.is_backing_off(item.collection.0) {
                passed_over.push(Deferred { due: now + RETRY_DELAY, ..item });
                retrying = true;
                continue;
            }
            match self.embed_deferred(&item).await {
                Ok(Recheck::Embedded) => {
                    embedded += 1;
                    debug!(
                        collection = %item.collection,
                        "embedded a document whose previous owner did not"
                    );
                }
                Ok(Recheck::Current | Recheck::Gone) => {}
                Ok(Recheck::NotOwner) => {
                    if now.duration_since(item.since) < DEFERRAL_MAX_AGE {
                        // Still someone else's: look again after another
                        // grace, in case that someone leaves.
                        self.deferred.push_back(Deferred { due: now + FOREIGN_GRACE, ..item });
                    } else {
                        // The owner has had ten minutes of being alive to do
                        // this; from here the document is its stream's alone.
                        self.counters.skipped_not_owned.fetch_add(1, Ordering::Relaxed);
                    }
                }
                // The node is stopping: kept, quietly, and the pass ends.
                Err(e) if e.is_stopping() => {
                    self.deferred.push_back(item);
                    break;
                }
                // Put back to try again rather than lost: a provider that is
                // briefly down must not cost the document.
                Err(e) if e.is_retryable() => {
                    warn!(error = %e, "deferred embedding failed; will retry");
                    failing.insert(item.collection);
                    passed_over.push(Deferred { due: now + RETRY_DELAY, ..item });
                    retrying = true;
                }
                Err(e) if e.is_refused_by_policy() => {
                    debug!(
                        collection = %item.collection,
                        doc = %item.source,
                        "skipping a deferred document of a collection whose provider is refused"
                    );
                }
                Err(e) => {
                    warn!(
                        error = %e,
                        collection = %item.collection,
                        doc = %item.source,
                        "deferred embedding permanently failed; skipping"
                    );
                }
            }
        }
        self.deferred.extend(passed_over);
        // Only a drain that reached a due document can say anything new. One
        // with nothing due leaves the last answer standing, so the flag holds
        // through the delay before a retried document comes due again.
        if processed {
            self.deferred_retrying = retrying;
        }
        embedded
    }

    /// The shadow collection of `db.collection`, or `None`, counted, when a
    /// collection configured for vectors has none here (ADR-178). `warn` for
    /// a scan of the whole collection, not for each document.
    fn shadow_of(
        &self,
        db: &str,
        collection: &str,
        warn: bool,
    ) -> Result<Option<kimmy_storage::CollectionMeta>> {
        match self.engine.get_collection(db, &kimmy_core::vector_meta::shadow_name(collection)) {
            Ok(shadow) => Ok(Some(shadow)),
            Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                ..
            })) => {
                self.counters.skipped_no_shadow.fetch_add(1, Ordering::Relaxed);
                if warn {
                    warn!(
                        db,
                        collection,
                        "a collection is configured for vectors and has no shadow collection \
                         here; skipped, counted in kimmy_embed_skipped_no_shadow_total"
                    );
                }
                Ok(None)
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn embed_deferred(&mut self, item: &Deferred) -> Result<Recheck> {
        let Some(collection) = self.engine.collection_by_id(item.collection)? else {
            // The collection was dropped while this waited. Nothing to embed,
            // and the drop took the vectors with it.
            return Ok(Recheck::Gone);
        };
        // The only question a re-check asks. Ownership is computed over the
        // live member set, so "not mine" means the owner is alive and the
        // document is in its stream — embedding it here would be the
        // duplicate provider call ownership exists to prevent. "Mine" means
        // the owner left and this node inherited the collection, and the
        // staleness check below says whether it left this document undone.
        //
        // Measured cost of getting this wrong, from the 2026-08-24 load test
        // on a three-node cluster whose replication had fallen hours behind:
        // every node's grace expiry found vectors that were still stale, so
        // all three embedded the same backlog against one provider.
        if !self.is_owner_of(&collection.db, &collection.name) {
            return Ok(Recheck::NotOwner);
        };
        let Some(config) = collection.vector.clone() else {
            return Ok(Recheck::Gone);
        };
        if !config.provider.embeds_server_side() {
            return Ok(Recheck::Gone);
        }
        let Some(shadow) = self.shadow_of(&collection.db, &collection.name, false)? else {
            return Ok(Recheck::Gone);
        };
        // Trusting a record's version is the whole point: this re-reads the
        // document's current stamp and does nothing if the previous owner's
        // vectors arrived before it left.
        let embedded = self
            .embed_one(&collection, &shadow, &config, &item.source, Unstamped::ByVersion)
            .await?;
        Ok(if embedded { Recheck::Embedded } else { Recheck::Current })
    }

    /// Prepare one entry, skipping, by name, an entry that fails for good. A
    /// failure that may clear and the node's stop are returned, so the entry
    /// is processed after the restart, from a position that has not passed it.
    async fn prepare_or_skip(&mut self, entry: &kimmy_core::OplogEntry) -> Result<Prepared> {
        match self.prepare_entry(entry).await {
            Ok(prepared) => Ok(prepared),
            // Not a failure of the entry: the node is stopping, and the
            // entry is processed after the restart, from a position
            // that has not passed it. Neither is a failure that may clear:
            // losing the entry would leave a document unembedded with
            // nothing to notice it. Nothing is retried in place here (a
            // provider call's failures are held per collection, `Backoff`):
            // the worker ends, and its supervisor starts it again with a
            // backoff of its own.
            Err(e) if e.is_stopping() || e.is_retryable() => Err(e),
            Err(e) => {
                // A permanent failure would retry forever. Record it
                // and move on, so one poisoned entry cannot stall
                // every other one. A policy refusal was reported when
                // the provider failed to build, once; the documents
                // behind it are noted at debug.
                if e.is_refused_by_policy() {
                    debug!(
                        collection = ?entry.collection,
                        doc = ?entry.doc_id,
                        "skipping an entry of a collection whose provider is refused"
                    );
                } else {
                    warn!(
                        error = %e,
                        collection = ?entry.collection,
                        doc = ?entry.doc_id,
                        "embedding permanently failed; skipping this entry"
                    );
                }
                Ok(Prepared::Done(Outcome::Skipped))
            }
        }
    }

    /// Handle one oplog entry on its own, embedding at once.
    ///
    /// The streaming path in [`Self::run`] gathers entries into batches
    /// instead; this is the one-entry form, which embeds a document as a
    /// batch of one and reports the provider's answer — including its
    /// failure — to the caller.
    pub async fn process(&mut self, entry: &kimmy_core::OplogEntry) -> Result<Outcome> {
        match self.prepare_entry(entry).await? {
            Prepared::Done(outcome) => Ok(outcome),
            Prepared::Embed(item) => {
                let Item { collection, shadow, config, job } = *item;
                let chunks = job.chunks.len();
                let vectors =
                    self.call_provider(&collection, &config, std::slice::from_ref(&job)).await?;
                let stored = self.store(
                    &collection,
                    &shadow,
                    &config,
                    vec![job],
                    vectors,
                    &mut Checkpoint::default(),
                )?;
                Ok(if stored == 1 { Outcome::Embedded { chunks } } else { Outcome::Skipped })
            }
        }
    }

    /// Decide what one oplog entry means: handle everything that is not a
    /// provider call here and now, and hand back what is.
    #[tracing::instrument(
        name = "vector.process",
        skip_all,
        fields(kind = ?entry.kind, collection_id = entry.collection.0 as i64)
    )]
    async fn prepare_entry(&mut self, entry: &kimmy_core::OplogEntry) -> Result<Prepared> {
        // The collection *id* rather than its name, and no document id: the
        // span answers "which entry, and what did it take to look at", and
        // an id answers that without publishing what a deployment calls its
        // data (ADR-068). The provider call itself — the slowest thing this
        // node does off the write path — is the `vector.embed` span, one per
        // batch, which is the span that explains why a document's vectors
        // are minutes behind its write.
        //
        // Not every oplog entry describes a mutation. A unique-violation or an
        // unkeyed-document entry reports something that happened *to* the data
        // and has nothing to embed. It would be filtered by the `doc_id` check
        // below anyway, but relying on that would make the safety incidental. A loss record names its
        // document and describes no change to it, so it is not a reason to embed again.
        if !describes_a_change_to_embed(entry.kind) {
            return Ok(Prepared::Done(Outcome::Skipped));
        }

        // A configuration change is the reindex trigger. The entry arrives
        // through the same stream as every document write — the oplog is the
        // wake-up here exactly as it is everywhere else — and the position is
        // recorded only after the scan completes, so a crash mid-backfill
        // replays the entry and the staleness check skips what already
        // landed. Before this, enabling embedding on a collection that
        // already held documents embedded *nothing*: the M2 "backfill" was
        // the worker's first-ever run starting from zero, and a worker whose
        // position had ever advanced was past those entries forever.
        if entry.kind == OpKind::ConfigureVectors {
            return Ok(Prepared::Done(self.backfill_from_entry(entry).await?));
        }

        // The stream asked the same as it read the entry (`ChangeStream::next_concerning`), and the
        // configuration can have gone since: answered from memory, with no row read. Nothing is
        // missed when a configuration arrives in the middle of the stream: an entry passed over
        // was met before the change was visible, so its document is there for the scan the
        // change's own entry starts, above.
        if !self.engine.may_concern_vectors(entry.collection) {
            return Ok(Prepared::Done(Outcome::Skipped));
        }

        let Some(source) = entry.doc_id.clone() else {
            return Ok(Prepared::Done(Outcome::Skipped));
        };
        let Some(collection) = self.engine.collection_by_id(entry.collection)? else {
            return Ok(Prepared::Done(Outcome::Skipped));
        };
        // A shadow collection is the worker's own output; embedding it would
        // recurse.
        let Some(config) = collection.vector.clone() else {
            return Ok(Prepared::Done(Outcome::Skipped));
        };
        if kimmy_core::vector_meta::is_shadow(&collection.name) {
            return Ok(Prepared::Done(Outcome::Skipped));
        }

        let Some(shadow) = self.shadow_of(&collection.db, &collection.name, false)? else {
            return Ok(Prepared::Done(Outcome::Skipped));
        };

        // Before the provider check, deliberately: a `byo` collection's
        // vectors are the client's to supply, but not the client's to clean
        // up after — the client sees a document, not the chunks behind it.
        // Until 0.14.0 this branch sat below the bail and a deleted `byo`
        // document's vectors stayed searchable until someone called the
        // explicit vectors DELETE route by hand.
        //
        // **A delete does not say its document is gone (ADR-231):** under
        // merge policy `field` it takes only what it had seen, and the `_id`
        // can have been inserted again before this is read. So what it ends is
        // asked of the stored record, under the writer that removes: every
        // chunk where nothing live stands, and otherwise the chunks made from a
        // version at or below the delete. The document is then judged as for
        // any other entry.
        if entry.kind == OpKind::Delete {
            // Where the document is gone, the stored record says which delete it was: under merge policy `field` the
            // tombstone takes the stamp of the newest write merged into it, which can be above this entry's.
            let mut removed =
                self.engine.delete_vectors_of_a_gone_document(&collection, &shadow, &source)?;
            removed += self.engine.delete_vectors_a_delete_ends(
                &collection,
                &shadow,
                &source,
                entry.stamp,
            )?;
            debug!(chunks = removed, "removed the vectors a delete ended");
        }

        // `byo` means the client supplies vectors, so there is nothing to embed.
        if !config.provider.embeds_server_side() {
            return Ok(Prepared::Done(match entry.kind {
                OpKind::Delete => Outcome::Removed,
                _ => Outcome::Skipped,
            }));
        }

        // **The entry is a wake-up: neither its body nor its stamp is used.**
        // For a replicated change the body is the writer's own copy of the
        // document, and what this member stores under merge policy `field` is
        // the merge of it with its own: the copy can lack a newer edit, or
        // still carry text this member has removed. So the stored record is
        // read, once: the text, the version and what the text was made from
        // are all of that one read.
        let Some((read, document)) = self.read_live(&collection, &source, &config)? else {
            // With nothing there to remove, any other entry of a document that has since gone is passed over.
            let removed =
                self.engine.delete_vectors_of_a_gone_document(&collection, &shadow, &source)?;
            return Ok(Prepared::Done(match entry.kind {
                OpKind::Delete => Outcome::Removed,
                _ if removed > 0 => Outcome::Removed,
                _ => Outcome::Skipped,
            }));
        };

        // Vectors of the stored version, its text included, are current, unless
        // made under another configuration.
        if !self.engine.vectors_are_stale(
            &shadow,
            &source,
            source_version(read.stamp.hlc, &document, &config),
            config.fingerprint(),
            Unstamped::ByVersion,
        )? {
            return Ok(Prepared::Done(Outcome::Skipped));
        }

        // Ownership decides, not origin. Until 2026-08-28 the node that wrote
        // the document embedded it immediately and everyone else deferred; on
        // a bulk load the owner's re-checks then found everything the writer
        // had not reached yet and embedded it too — 570 provider calls for
        // 361 documents on a three-member cluster. Now the owner embeds every write
        // it sees, the moment it sees it (the write reaches it by replication
        // within a sync round), and a non-owner holds the document only against
        // the owner leaving.
        if !self.is_owner_of(&collection.db, &collection.name) {
            self.defer(entry.collection, source);
            return Ok(Prepared::Done(Outcome::Deferred));
        }

        // The stamp check after the provider call is what keeps the version
        // honest, and the store refuses what a bound has since ended.
        let Some(job) =
            self.prepare(&shadow, &config, source, &read, &document, Unstamped::ByVersion)?
        else {
            return Ok(Prepared::Done(Outcome::Skipped));
        };
        Ok(Prepared::Embed(Box::new(Item { collection, shadow, config, job })))
    }

    /// The stored record of a live document, and the document: one read. `None`
    /// where the record is absent or a tombstone.
    fn read_live(
        &self,
        collection: &CollectionMeta,
        source: &kimmy_core::DocId,
        config: &VectorConfig,
    ) -> Result<Option<(SourceRead, bson::Document)>> {
        Ok(self.engine.read_source(collection, source, &config.fields)?.and_then(|mut read| {
            let document = read.document.take()?;
            Some((read, document))
        }))
    }

    /// React to a `ConfigureVectors` entry: scan the collection and bring
    /// every document's vectors up to date.
    ///
    /// The scan walks the **collection**, not the oplog — the oplog may have
    /// collected the entries that created these documents, and the documents
    /// themselves are the durable source. Per document the staleness check
    /// decides: vectors already made under this configuration, at the
    /// document's version, are skipped, so replaying this entry after a crash
    /// re-does only what had not landed (ADR-203). The fingerprint covers the
    /// whole configuration, so any change, a metric change included, re-embeds
    /// every document once. A record with no fingerprint cannot say it was
    /// made under this one, and is re-embedded too, unless this member has
    /// already completed a scan under it.
    async fn backfill_from_entry(&mut self, entry: &kimmy_core::OplogEntry) -> Result<Outcome> {
        let Some(body) = &entry.body else {
            return Ok(Outcome::Skipped);
        };
        let set: kimmy_core::VectorSet = match bson::deserialize_from_slice(body) {
            Ok(set) => set,
            Err(e) => {
                warn!(error = %e, "undecodable ConfigureVectors entry; skipping");
                return Ok(Outcome::Skipped);
            }
        };
        // Disabling embeds nothing, and byo has nothing the server could
        // compute — the client supplies vectors, so a backfill would only be
        // able to delete theirs.
        let Some(config) = set.config else {
            return Ok(Outcome::Skipped);
        };
        if !config.provider.embeds_server_side() {
            return Ok(Outcome::Skipped);
        }
        let Ok(collection) = self.engine.get_collection(&set.db, &set.collection) else {
            // Dropped since the entry was written; nothing to scan.
            return Ok(Outcome::Skipped);
        };
        let Some(shadow) = self.shadow_of(&set.db, &set.collection, true)? else {
            return Ok(Outcome::Skipped);
        };

        // One node scans. A `ConfigureVectors` entry replicates to every
        // member, and before this gate each of them ran the same full-
        // collection scan — N× the provider calls for exactly one corpus,
        // which on a fresh backfill is the single most expensive thing the
        // worker ever does. The rendezvous owner (same function as webhooks
        // and expiry) scans; the others skip and let replication bring them
        // the vectors, which costs storage I/O instead of model inference.
        //
        // The fingerprint is deliberately *not* written here: it attests a
        // completed scan by whoever ran it, and only the owner completes
        // scans. If ownership moves later, vectors already replicate, and
        // each carries the configuration it was made under, so a new owner's
        // rescan finishes a re-embed the owner left part-way (ADR-203).
        //
        // **And one recorded earlier is forgotten.** It attests a scan under
        // the configuration this entry replaces, and the owner's re-embed under
        // the new one replicates here, so keeping it would make this member
        // look behind when it gains the collection back, and send every
        // document to the provider again (ADR-201). Without it the collection
        // reads as never scanned here, and an ownership rescan trusts each
        // document's staleness.
        if !self.is_owner_of(&set.db, &set.collection) {
            debug!(
                db = %set.db,
                collection = %set.collection,
                "backfill owned elsewhere; relying on replication"
            );
            self.counters.skipped_not_owned.fetch_add(1, Ordering::Relaxed);
            kimmy_storage::blocking(|| self.engine.clear_vector_fingerprint(collection.id))?;
            return Ok(Outcome::Skipped);
        }

        let scanned = self
            .scan_collection(
                &collection,
                &shadow,
                &config,
                "a configuration change",
                Unscanned::Force,
            )
            .await?;
        if scanned.handed_over {
            self.settle_after(&collection, &scanned);
        }
        Ok(Outcome::Backfilled { embedded: scanned.embedded })
    }

    /// Record what a scan of a collection this member owned leaves its
    /// ownership as. A completed scan leaves it settled. **One that handed the
    /// collection over leaves it unsettled**: if this member owns it again at
    /// its next evaluation, however briefly it lost it, that is a gain, and
    /// the settled rescan that follows finishes what the handed-over scan left
    /// (ADR-203). Without this, a flicker of the owner check during a
    /// configuration's backfill abandoned the rest of the reindex: the stream
    /// passed the entry, no fingerprint was recorded, the collection read as
    /// settled here, and no other member held it long enough to rescan it.
    fn settle_after(&mut self, collection: &CollectionMeta, scanned: &Scanned) {
        let key = format!("{}/{}", collection.db, collection.name);
        self.ownership_gaining.remove(&key);
        self.ownership_settled.insert(key, !scanned.handed_over);
    }

    /// Scan one collection, embedding every document whose vectors are stale
    /// or missing. Returns how many were embedded, and whether this member
    /// stopped owning the collection part-way. `reason` names the trigger in
    /// the completion line.
    async fn scan_collection(
        &mut self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        reason: &'static str,
        unscanned: Unscanned,
    ) -> Result<Scanned> {
        // Whether this scan reads a record with no configuration fingerprint
        // as stale. A record that carries one is judged by it on every scan
        // (ADR-203); one with no fingerprint cannot say which configuration
        // made it, and the HLC check cannot see a
        // configuration change — configurations do not touch documents — so
        // for such records the decision comes from a fingerprint of the
        // configuration the last *completed* scan ran under. Written only
        // after the scan, so a crash mid-backfill leaves it stale and the
        // replayed entry forces again; what the crashed scan had already
        // re-embedded carries this configuration's fingerprint and is not
        // sent twice, where the alternative — recording first — would leave
        // the rest embedded under the old model with nothing to notice. With
        // no fingerprint here, `unscanned` decides: see [`Unscanned`].
        let fingerprint = config.fingerprint();
        let recorded = kimmy_storage::blocking(|| self.engine.vector_fingerprint(collection.id))?;
        let force = match recorded {
            Some(recorded) => recorded != fingerprint,
            None => unscanned == Unscanned::Force,
        };
        let unstamped = if force { Unstamped::Stale } else { Unstamped::ByVersion };
        let mut judgement = Judgement { fingerprint, unstamped, handed_over: false };

        // Ids first, documents re-read one at a time: the scan must not hold
        // a read transaction across provider calls, and holding every
        // document in memory would make backfill cost O(collection).
        // Off the async worker (ADR-153): the walk is the whole collection.
        let mut ids = Vec::new();
        kimmy_storage::blocking(|| {
            // The backfill serves no client: it ends at the signal, and its
            // next start lists the collection again.
            self.engine.for_each_doc(collection, kimmy_storage::WalkScope::Background, |id, _| {
                // The walk of a large collection is long and local: a beat per row,
                // so it never reads as a stuck worker (ADR-213).
                class_step::beat();
                ids.push(id);
                Ok(true)
            })
        })?;

        let total = ids.len();
        let mut embedded = 0usize;
        // Documents are gathered into provider calls up to the batch bounds
        // and sent as each fills; the last, partial one goes when the scan
        // ends. No timer here — the set is known, so there is nothing to
        // wait for. Transient failures retry and a permanent one skips its
        // document, inside `embed_batch`, exactly as the streaming path.
        let mut batch = Batch::new(collection.clone(), shadow.clone(), config.clone());
        // A batch the provider's failure held ends the scan: the collection
        // is backing off, and the rest is scanned once it answers.
        let mut cut_short = false;
        for source in ids {
            // One beat a document, and the batches' own provider attempts and
            // commits beat as they end: a scan of a big collection is progress.
            class_step::beat();
            let Some(mut job) = self.scanned_job(collection, shadow, config, &source, judgement)?
            else {
                continue;
            };
            // **Ownership is asked again before each batch starts.** A scan can
            // run for as long as the collection is large, and ownership can
            // move meanwhile; the new owner's rescan then sees every document
            // this scan has not reached as stale, by its version or by the
            // configuration its records carry, and embeds it, so a scan that
            // ran on would send the rest of the collection twice. At most the
            // batch in flight and the one being gathered overlap. A scan that
            // trusts records with no fingerprint stops here. A forced one goes
            // on for exactly the documents the new owner will not re-embed —
            // records with no fingerprint, current by version, which its
            // rescan trusts — and neither records a fingerprint. Two members
            // that each believe they own the collection (a partition) both
            // scan it: the one duplicate this accepts (ADR-203).
            if batch.jobs.is_empty()
                && !judgement.handed_over
                && !kimmy_storage::blocking(|| self.is_owner_of(&collection.db, &collection.name))
            {
                judgement.handed_over = true;
                info!(
                    db = %collection.db,
                    collection = %collection.name,
                    embedded,
                    reason,
                    "this member no longer owns the collection; its new owner finishes the scan"
                );
                if !force {
                    break;
                }
                // Judged again by what is left to this member.
                let Some(left) =
                    self.scanned_job(collection, shadow, config, &source, judgement)?
                else {
                    continue;
                };
                job = left;
            }
            if !batch.accepts(&job, &self.batching) {
                let ready = std::mem::replace(
                    &mut batch,
                    Batch::new(collection.clone(), shadow.clone(), config.clone()),
                );
                let (landed, held) = self.embed_scanned(ready).await?;
                embedded += landed;
                if held {
                    cut_short = true;
                    break;
                }
            }
            batch.push(job);
            if batch.full(&self.batching) {
                let ready = std::mem::replace(
                    &mut batch,
                    Batch::new(collection.clone(), shadow.clone(), config.clone()),
                );
                let (landed, held) = self.embed_scanned(ready).await?;
                embedded += landed;
                if held {
                    cut_short = true;
                    break;
                }
            }
        }
        if !cut_short {
            let (landed, held) = self.embed_scanned(batch).await?;
            embedded += landed;
            cut_short = held;
        }

        if cut_short {
            self.note_rescan(collection.id.0, unscanned).await;
            info!(
                db = %collection.db,
                collection = %collection.name,
                embedded,
                total,
                reason,
                "a scan stopped at a provider that is failing; the rest follows once it answers"
            );
            return Ok(Scanned { embedded, handed_over: judgement.handed_over });
        }

        // The completed scan is what the fingerprint attests. Failing to
        // write it costs a redundant re-scan next time, never a gap. A scan
        // the stop ended is not complete, however it ended: the flag only
        // rises, so a document it skipped is seen here.
        if let Some(reason) = self.engine.walk_stop(kimmy_storage::WalkScope::Background) {
            return Err(stopped(reason));
        }
        // Only a forced scan, which left every record made under this
        // configuration, or one under the recorded configuration, attests it:
        // a scan that trusted the version of records with no fingerprint,
        // with nothing recorded, proved nothing about them, and recording it
        // would stop a later forced scan when this member is behind a
        // configuration its stream has not yet reached.
        // A scan that handed the collection over completed nothing.
        if !judgement.handed_over && (force || recorded == Some(fingerprint)) {
            self.engine.put_vector_fingerprint(collection.id, fingerprint)?;
        }
        info!(
            collection = %collection.name,
            embedded,
            total,
            reason,
            "scanned a collection's vectors"
        );
        Ok(Scanned { embedded, handed_over: judgement.handed_over })
    }

    /// One document of a scan, read and prepared off the async worker (three
    /// reads, like the walk). A read that fails is logged and the document
    /// skipped; the stop is not.
    fn scanned_job(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        source: &kimmy_core::DocId,
        judgement: Judgement,
    ) -> Result<Option<Job>> {
        let prepared = kimmy_storage::blocking(|| {
            self.prepare_one(collection, shadow, config, source, judgement)
        });
        match prepared {
            Ok(job) => Ok(job),
            Err(e) if e.is_stopping() => Err(e),
            Err(e) => {
                warn!(
                    error = %e,
                    db = %collection.db,
                    collection = %collection.name,
                    doc = %source,
                    "backfill could not read a document; skipping it"
                );
                Ok(None)
            }
        }
    }

    /// Bring one document's vectors up to date, alone. `Ok(true)` if work was
    /// done. The deferred re-check's path: one document, one call, and the
    /// provider's failure reported to the caller, which has its own retry.
    async fn embed_one(
        &mut self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        source: &kimmy_core::DocId,
        unstamped: Unstamped,
    ) -> Result<bool> {
        let judgement =
            Judgement { fingerprint: config.fingerprint(), unstamped, handed_over: false };
        let Some(job) = self.prepare_one(collection, shadow, config, source, judgement)? else {
            return Ok(false);
        };
        // Alone, a refusal proves nothing about the document: nothing shows
        // the provider works for this configuration, so nothing is removed.
        let vectors = self.call_provider(collection, config, std::slice::from_ref(&job)).await?;
        let stored =
            self.store(collection, shadow, config, vec![job], vectors, &mut Checkpoint::default())?;
        Ok(stored == 1)
    }

    /// Read one document afresh and prepare it, or nothing if its vectors are
    /// already current: at the document's version and made under `config`,
    /// whose fingerprint the caller computed once for its whole run.
    ///
    /// `judgement.unstamped` is how a record with no fingerprint is read.
    /// [`Unstamped::Stale`] re-embeds such current-looking vectors — the
    /// configuration changed, and a record with no fingerprint cannot say it
    /// was made under the new one. Once `judgement.handed_over`, only such a
    /// document is prepared: every other stale one is the new owner's.
    fn prepare_one(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        source: &kimmy_core::DocId,
        judgement: Judgement,
    ) -> Result<Option<Job>> {
        // The stamp is the document's *current* version, read fresh, with the
        // document and what a vector of it is made from — a document replaced
        // mid-scan is embedded at whichever version the read sees, and the newer
        // version's own oplog entry follows behind this backfill in the stream.
        let Some((read, document)) = self.read_live(collection, source, config)? else {
            return Ok(None);
        };
        let Judgement { fingerprint, unstamped, handed_over } = judgement;
        let version = source_version(read.stamp.hlc, &document, config);
        let stale = |unstamped| {
            self.engine.vectors_are_stale(shadow, source, version, fingerprint, unstamped)
        };
        let wanted = if handed_over {
            !stale(Unstamped::ByVersion)? && stale(Unstamped::Stale)?
        } else {
            stale(unstamped)?
        };
        if !wanted {
            return Ok(None);
        }
        self.prepare(shadow, config, source.clone(), &read, &document, unstamped)
    }

    /// Text to chunks to provider inputs, for one version of one document.
    ///
    /// `None` means there is nothing to embed — and any vectors a previous
    /// version had are removed here, or they would outlive their source text.
    fn prepare(
        &self,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        source: kimmy_core::DocId,
        read: &SourceRead,
        document: &bson::Document,
        unstamped: Unstamped,
    ) -> Result<Option<Job>> {
        // **Text a drop removed is not sent to the provider (ADR-231).** While a
        // bound stands over a document that no sweep has reached yet, the store
        // would refuse its vectors; the test it would refuse them by is asked
        // here first, and again where the job is sent. Nothing is written: what
        // thins the document brings it back.
        if self.holds_removed_text(shadow, read.oldest)? {
            return Ok(None);
        }
        let text = extract_text(document, config);
        let text_fp = text_fingerprint(&text);
        let chunks = config.chunk.split(&text);
        if chunks.is_empty() {
            // A document with no text has no vectors: the server's empty set says so for this version, text and
            // configuration, and is not written again over itself.
            self.engine.put_an_empty_set_of_the_owner(
                shadow,
                &source,
                read.stamp,
                read.lives.clone(),
                config.fingerprint(),
                text_fp,
            )?;
            return Ok(None);
        }
        let inputs = prefixed(config, &chunks);
        let tokens = inputs.iter().map(|input| ChunkConfig::estimate_tokens(input)).sum();
        let chunk_source = ChunkSource::from(&source);
        let (hlc, oldest) = (read.stamp.hlc, read.oldest);
        Ok(Some(Job {
            source,
            chunk_source,
            hlc,
            stamp: read.stamp,
            text_fp,
            oldest,
            lives: read.lives.clone(),
            chunks,
            inputs,
            tokens,
            unstamped,
        }))
    }

    /// Whether what a job is read from is data a drop removed, which is not sent
    /// to the provider (ADR-231). One that is, is counted, and said once a
    /// collection, so that a document with no vector has a sign of why.
    fn holds_removed_text(
        &self,
        shadow: &CollectionMeta,
        oldest: Option<Hlc>,
    ) -> kimmy_storage::Result<bool> {
        if !self.engine.vector_source_is_history(shadow, oldest)? {
            return Ok(false);
        }
        self.counters.removed_text_not_sent.fetch_add(1, Ordering::Relaxed);
        if self.said_removed_text.lock().expect("the lock").insert(shadow.id.0) {
            info!(
                db = %shadow.db,
                shadow = %shadow.name,
                "a document still holds text that a drop of its collection removed; it is not sent to the \
                 embedding provider until it has been swept"
            );
        }
        Ok(true)
    }

    /// Of `jobs`, those that may still be sent. **Asked at the send,** because a
    /// job can wait between being built and being sent: in a batch that is being
    /// gathered, behind the calls of a batch that is taken apart, or held for a
    /// provider that is failing, for as long as it fails. A drop that arrived
    /// meanwhile bounds the text the job already holds.
    fn still_to_send(
        &self,
        shadow: &CollectionMeta,
        jobs: Vec<Job>,
    ) -> kimmy_storage::Result<Vec<Job>> {
        kimmy_storage::blocking(|| {
            let mut kept = Vec::with_capacity(jobs.len());
            for job in jobs {
                if !self.holds_removed_text(shadow, job.oldest)? {
                    kept.push(job);
                }
            }
            Ok(kept)
        })
    }

    /// One provider call for every chunk of every job, in job order.
    ///
    /// The document and chunk counts are on the span because they are what
    /// make a slow embed legible: thirty chunks and one are two different
    /// costs behind the same span name.
    #[tracing::instrument(
        name = "vector.embed",
        skip_all,
        fields(
            provider = config.provider.name(),
            documents = jobs.len(),
            chunks = jobs.iter().map(|j| j.chunks.len()).sum::<usize>(),
        )
    )]
    async fn call_provider(
        &mut self,
        collection: &CollectionMeta,
        config: &VectorConfig,
        jobs: &[Job],
    ) -> Result<Vec<Vec<f32>>> {
        let provider = self.provider_for(collection.id.0, config)?;
        let gathered: Vec<String>;
        let inputs: &[String] = match jobs {
            [only] => &only.inputs,
            _ => {
                gathered = jobs.iter().flat_map(|j| j.inputs.iter().cloned()).collect();
                &gathered
            }
        };
        // Counted at the only line a provider outage can produce — including
        // the retries, so a sustained outage reads as a climbing counter
        // rather than one flat increment.
        // None started once the node is stopping: a batch in progress is
        // bounded by `vector.batch.max_chunks` and finishes, but a new one would
        // hold the engine past the stop. What it would have embedded is
        // delivered again after the restart.
        self.engine.check_walk(kimmy_storage::WalkScope::Background)?;
        match provider.embed(inputs).await {
            Ok(vectors) => {
                // The provider answered: the collection's failures are over,
                // whatever it still holds is to go out at the next turn.
                if let Some(held) = self.backoff.get_mut(&collection.id.0) {
                    held.failures = 0;
                    held.due = tokio::time::Instant::now();
                }
                Ok(vectors)
            }
            // The endpoint's host resolved to an address the policy refuses,
            // found by the check before the call (a build checks no addresses).
            // The same permanent refusal a build makes, remembered and said
            // once in the same way, and not counted as a failed call: no call
            // was made.
            Err(e) if e.is_refused_by_policy() => {
                self.remember_refusal(collection.id.0, config, &e);
                self.noted.note(&e);
                Err(e)
            }
            Err(e) => {
                self.counters.failed(&e);
                self.noted.note(&e);
                Err(e)
            }
        }
    }

    /// Write each job's vectors, and the position the flush handed down, in
    /// one commit. Each document written is counted as one document and
    /// its chunks. Returns how many were written.
    ///
    /// One scope for the batch (ADR-149): every document's replace-all
    /// write goes into one transaction, with the checkpoint's position when
    /// it holds one, and the scope commits once — about thirty documents
    /// and their position were thirty-one commits and as many fsyncs. The
    /// staleness check stays per document, inside the scope, because a
    /// document can move while the provider call runs; it is a read, and
    /// opens no write. The records are encoded before the scope opens, so
    /// nothing runs under the writer but the writes. Any failure aborts the
    /// whole batch's writes: a
    /// document's chunk set is replaced whole or not at all, and a batch is
    /// stored whole or not at all, so a retry is a retry of the batch. The
    /// counters move after the commit, and count what was written, never
    /// how many calls it took. The shadow's generation is bumped by the
    /// scope, after the commit, never inside it.
    fn store(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        jobs: Vec<Job>,
        vectors: Vec<Vec<f32>>,
        checkpoint: &mut Checkpoint,
    ) -> Result<usize> {
        let stored = self.store_unclassified(collection, shadow, config, jobs, vectors, checkpoint);
        match &stored {
            // The commit is a local success (the cell counts it); the flush that
            // committed is a good cycle.
            Ok(_) => class_step::cycle(false),
            // Classified **per variant**, here, where `store`'s own errors end:
            // a storage or registry error is this member's fault, and the
            // vector-count check's `MalformedResponse` is the provider's.
            Err(e) => self.noted.note(e),
        }
        stored
    }

    fn store_unclassified(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        jobs: Vec<Job>,
        vectors: Vec<Vec<f32>>,
        checkpoint: &mut Checkpoint,
    ) -> Result<usize> {
        let expected: usize = jobs.iter().map(|j| j.chunks.len()).sum();
        if vectors.len() != expected {
            // Storing a shifted answer would give every later document in
            // the batch its neighbour's vectors; refusing costs one retry.
            return Err(VectorError::MalformedResponse {
                provider: config.provider.name(),
                detail: format!("expected {expected} vectors, got {}", vectors.len()),
            });
        }
        // A vector no distance can be computed against would make every graph
        // search of the collection fail (ADR-241): the provider's answer is
        // unusable, as a wrong count is.
        if let Some(at) = vectors.iter().position(|v| !crate::search::searchable(v)) {
            return Err(VectorError::MalformedResponse {
                provider: config.provider.name(),
                detail: format!(
                    "vector {at} has no finite squared length (a component past about 1.8e19)"
                ),
            });
        }
        // Encoded before the scope opens: the scope holds the engine's one
        // writer, and every other writer on the node waits behind it. Each
        // record carries the fingerprint of the configuration its inputs were
        // prepared and embedded under, which is this batch's, so any member
        // can tell it from a later configuration's (ADR-203).
        let fingerprint = config.fingerprint();
        let mut vectors = vectors.into_iter();
        let mut writes = Vec::with_capacity(jobs.len());
        for job in jobs {
            let own: Vec<Vec<f32>> = vectors.by_ref().take(job.chunks.len()).collect();
            let count = job.chunks.len();
            // One id for the whole put: every chunk of the document's set carries it.
            let set = self.engine.new_vector_set();
            let records: Vec<VectorRecord> = job
                .chunks
                .into_iter()
                .zip(own)
                .enumerate()
                .map(|(i, (text, vector))| VectorRecord {
                    source: job.source.clone(),
                    chunk: i as u32,
                    source_hlc: job.hlc,
                    source_node: job.stamp.node,
                    source_epoch: job.stamp.epoch,
                    source_lives: job.lives.clone(),
                    marker: false,
                    set,
                    source_oldest: job.oldest,
                    vector,
                    text,
                    config: Some(fingerprint),
                    text_fp: Some(job.text_fp),
                })
                .collect();
            let write = VectorWrite::encode(&job.source, &job.chunk_source, &records)?;
            writes.push((job.source, job.hlc, job.text_fp, count, write));
        }

        let position = checkpoint.token.clone();
        let written: Vec<usize> = self.engine.write_batch(WriterHolder::Embedding, |scope| {
            let mut written = Vec::new();
            for (source, hlc, text_fp, count, write) in writes {
                // The provider call is the long part, and the document can
                // move while it runs. Writing vectors for a version that has
                // since been deleted would leave chunks with no source — and
                // the `Delete` entry that would have removed them has
                // already gone by. A newer version is the same case with a
                // different ending: its own entry is behind this one and
                // will do the work, so this write would only be overwritten.
                // Either way, nothing to store.
                //
                // The stored stamp and the stored text are both the job's, or
                // nothing is stored: under merge policy `field` an older edit
                // of the text changes it and leaves the stamp. What brings
                // such a document back is whatever changed it, which took a
                // new place in this member's log or left the mark.
                let stored = self
                    .engine
                    .read_source(collection, &source, &config.fields)?
                    .and_then(|read| Some((read.stamp.hlc, read.document?)));
                match stored {
                    Some((stamp, document))
                        if stamp == hlc
                            && text_fingerprint(&extract_text(&document, config)) == text_fp => {}
                    Some((stamp, _)) if stamp != hlc => {
                        debug!("document moved while it was being embedded; its own entry follows");
                        continue;
                    }
                    Some(_) => {
                        debug!("document's text changed while it was being embedded");
                        continue;
                    }
                    None => {
                        debug!("document was deleted while it was being embedded");
                        continue;
                    }
                }
                // Stored nothing: made from what a bound has ended since the
                // read. No document was embedded here.
                if scope.put_vectors(shadow, write)? == 0 && count > 0 {
                    continue;
                }
                written.push(count);
            }
            // Last, so that the position covers every write before it in
            // the one commit that carries them all.
            if let Some(token) = position {
                scope.put_consumer_position(CONSUMER, token)?;
            }
            Ok(written)
        })?;
        checkpoint.token = None;
        // Every path that writes vectors ends here, so this is the one place
        // the document and chunk counters move. They count what was written,
        // never how many calls it took: a batch of thirty documents is
        // thirty here — after the commit, so a counter never claims a
        // document a failed scope did not store.
        for count in &written {
            self.counters.embedded(*count);
            debug!(chunks = count, "embedded a document");
        }
        Ok(written.len())
    }

    /// An idle turn is progress when nothing is left waiting, no deferred
    /// re-check is retrying and no collection is backing off (ADR-187): a quiet node has no batch to complete,
    /// and its age must not climb for want of writes.
    fn idle_turn(&self, pending: &Pending) {
        if pending.batches.is_empty()
            && pending.token.is_none()
            && !self.deferred_retrying
            && self.backoff.is_empty()
        {
            self.counters.progressed();
        }
    }

    /// One batch of a scan, and the worker's progress with it when its store
    /// did not fail, as for a flush (ADR-187). A backfill of a large
    /// collection is a long run of these with no flush and no idle turn
    /// between them, and it is working: without this its age climbed for the
    /// whole scan. A store that fails is not progress, or a shadow collection
    /// that cannot be written would read fresh for the whole scan.
    ///
    /// The second answer is whether the batch was held for its provider's
    /// failure: the scan ends there, and notes the rest for a rescan.
    async fn embed_scanned(&mut self, batch: Batch) -> Result<(usize, bool)> {
        let mut checkpoint = Checkpoint::default();
        let embedded = self.embed_batch(batch, &mut checkpoint).await;
        if let Some(reason) = checkpoint.stopped {
            return Err(stopped(reason));
        }
        if !checkpoint.failed && !checkpoint.deferred {
            self.counters.progressed();
        }
        Ok((embedded, checkpoint.deferred))
    }

    /// Embed one batch and return how many documents were written.
    ///
    /// A retryable failure does not retry here: the batch is held for its
    /// collection's next attempt ([`Backoff`]) and this returns, so the worker
    /// goes on to the other collections' work and sleeps nowhere in this
    /// function. A provider that is briefly down still costs no document: the
    /// batch is held whole, and its collection is marked in the store as
    /// owing a scan before any position past it is written. A
    /// collection that is already backing off is not tried again before its
    /// attempt is due, and a batch of it that arrives first is not kept, but
    /// noted for a rescan. A permanent failure on a batch of several documents
    /// is almost never the batch's fault but one document's — a `400` for an
    /// input the model cannot take — and the provider does not say which. So
    /// the batch is taken apart and each document sent alone: the one at
    /// fault is skipped and named, the rest land. That costs one extra call
    /// per document, once, on a path that had already failed.
    ///
    /// A storage error is not a provider error: it is logged, marked on the
    /// checkpoint, and ends the batch, whose documents stay stale for a
    /// rescan to find — none of them landed, since the batch is one commit.
    ///
    /// `checkpoint` is the position the flush wants in this batch's commit.
    /// It rides with the one store that answers for the whole batch, or
    /// with the store of a lone document; a batch taken apart after a
    /// permanent failure hands it to none of its documents, and the flush
    /// writes it on its own afterwards — one extra commit on a path that
    /// had already failed.
    async fn embed_batch(&mut self, batch: Batch, checkpoint: &mut Checkpoint) -> usize {
        if batch.jobs.is_empty() {
            return 0;
        }
        if self.is_backing_off(batch.collection.id.0) {
            debug!(
                db = %batch.collection.db,
                collection = %batch.collection.name,
                documents = batch.jobs.len(),
                "not sending a batch of a collection whose provider is backing off; it is \
                 rescanned once the provider answers"
            );
            self.note_rescan(batch.collection.id.0, Unscanned::Check).await;
            checkpoint.deferred = true;
            return 0;
        }
        let Batch { collection, shadow, config, jobs, .. } = batch;
        let jobs = match self.still_to_send(&shadow, jobs) {
            Ok(jobs) => jobs,
            Err(e) => {
                warn!(
                    error = %e,
                    db = %collection.db,
                    collection = %collection.name,
                    "could not tell whether a batch's text may be sent; none of it is, and the collection is scanned \
                     later"
                );
                // The batch may be one held for a retry, whose entry would else be left owing nothing.
                self.scan_later(collection.id.0).await;
                checkpoint.deferred = true;
                return 0;
            }
        };
        if jobs.is_empty() {
            return 0;
        }
        if jobs.len() == 1 {
            let job = jobs.into_iter().next().expect("one job");
            // A batch of one proves nothing about a refusal: see below.
            return match self.embed_alone(&collection, &shadow, &config, job, checkpoint).await {
                Alone::Stored(written) => written,
                Alone::Deferred(job, e) => {
                    let held = Batch::of(collection, shadow, config, vec![job]);
                    self.hold_for_retry(held, &e).await;
                    checkpoint.deferred = true;
                    0
                }
                Alone::RefusedAsInput(_) | Alone::Failed => 0,
            };
        }
        let vectors = match self.call_provider(&collection, &config, &jobs).await {
            Ok(vectors) => vectors,
            // The node is stopping: none of the batch is embedded, and
            // nothing is recorded as done.
            Err(e) if e.is_stopping() => {
                checkpoint.failed = true;
                checkpoint.stopped = e.stop_reason();
                return 0;
            }
            Err(e) if e.is_retryable() => {
                self.hold_for_retry(Batch::of(collection, shadow, config, jobs), &e).await;
                checkpoint.deferred = true;
                return 0;
            }
            Err(e) => {
                // Splitting a refused batch would ask the policy once per
                // document and get the same answer; the batch is simply
                // skipped.
                if e.is_refused_by_policy() {
                    debug!(
                        db = %collection.db,
                        collection = %collection.name,
                        documents = jobs.len(),
                        "skipping a batch of a collection whose provider is refused"
                    );
                    return 0;
                }
                warn!(
                    error = %e,
                    db = %collection.db,
                    collection = %collection.name,
                    documents = jobs.len(),
                    "a batch permanently failed; embedding its documents one at a time"
                );
                let mut written = 0;
                let mut alone = Checkpoint::default();
                let mut stored_at = Vec::new();
                let mut refused = Vec::new();
                let mut rest = jobs.into_iter().enumerate();
                while let Some((at, job)) = rest.next() {
                    // Sent after the calls before it: asked again.
                    match kimmy_storage::blocking(|| self.holds_removed_text(&shadow, job.oldest)) {
                        Ok(false) => {}
                        Ok(true) => continue,
                        Err(e) => {
                            warn!(
                                error = %e,
                                db = %collection.db,
                                collection = %collection.name,
                                doc = %job.source,
                                "could not tell whether a document's text may be sent; it is not, and the collection \
                                 is scanned later"
                            );
                            self.scan_later(collection.id.0).await;
                            checkpoint.deferred = true;
                            continue;
                        }
                    }
                    match self.embed_alone(&collection, &shadow, &config, job, &mut alone).await {
                        Alone::Stored(stored) => {
                            written += stored;
                            stored_at.push(at);
                        }
                        Alone::RefusedAsInput(job) => refused.push((at, job)),
                        // The provider went from failing for good to failing
                        // for now part-way through: this document and the
                        // ones not yet sent are held for a retry.
                        Alone::Deferred(job, e) => {
                            let mut left = vec![job];
                            left.extend(rest.by_ref().map(|(_, job)| job));
                            let held =
                                Batch::of(collection.clone(), shadow.clone(), config.clone(), left);
                            self.hold_for_retry(held, &e).await;
                            checkpoint.deferred = true;
                            break;
                        }
                        Alone::Failed => {}
                    }
                    if alone.stopped.is_some() {
                        break;
                    }
                }
                checkpoint.failed |= alone.failed;
                checkpoint.stopped = checkpoint.stopped.or(alone.stopped);
                self.settle_refusals(&collection, &shadow, &config, &stored_at, refused);
                return written;
            }
        };
        match self.store(&collection, &shadow, &config, jobs, vectors, checkpoint) {
            Ok(written) => written,
            Err(e) => {
                warn!(
                    error = %e,
                    db = %collection.db,
                    collection = %collection.name,
                    "storing a batch's vectors failed; none of the batch landed and it stays stale"
                );
                checkpoint.failed = true;
                0
            }
        }
    }

    /// Whether the collection is backing off and its next attempt is not yet
    /// due.
    fn is_backing_off(&self, collection: u64) -> bool {
        self.backoff.get(&collection).is_some_and(|b| b.due > tokio::time::Instant::now())
    }

    /// Whether any collection holds a batch or a scan for its provider.
    fn holding_work(&self) -> bool {
        self.backoff.values().any(|b| b.held.is_some() || b.rescan.is_some())
    }

    /// Whether a collection owes a scan that the store does not know of: its
    /// mark could not be written. The position is held back meanwhile.
    fn marks_unwritten(&self) -> bool {
        self.backoff.values().any(|b| b.unwritten.is_some())
    }

    /// When the earliest collection attempt is due.
    #[cfg(test)]
    fn next_attempt(&self) -> Option<tokio::time::Instant> {
        self.backoff.values().map(|b| b.due).min()
    }

    /// Make sure the store holds a mark for the collection at least as strong
    /// as `how`, **before** anything is recorded as done past the work it
    /// stands for. A write that fails is said at `WARN` and held in
    /// `unwritten`, which holds the position back.
    async fn mark(&mut self, collection: u64, how: Unscanned) {
        let Some(entry) = self.backoff.get_mut(&collection) else { return };
        let want = stronger(entry.marked, how);
        if entry.marked == Some(want) {
            return;
        }
        let engine = Arc::clone(&self.engine);
        #[cfg(test)]
        let refused = self.refuse_marks;
        let written = kimmy_storage::blocking(move || {
            #[cfg(test)]
            if refused {
                return Err(kimmy_storage::StorageError::Corrupt("a refused mark".into()));
            }
            engine.put_vector_rescan(kimmy_core::CollectionId(collection), want == Unscanned::Force)
        });
        let Some(entry) = self.backoff.get_mut(&collection) else { return };
        match written {
            Ok(put) => {
                // The write replaced a mark this entry had not read: its scan
                // is taken on here, or clearing this one would lose it.
                if let Some((force, sequence)) = put.replaced
                    && entry.sequence != Some(sequence)
                {
                    entry.rescan = Some(stronger(entry.rescan, scan_kind(force)));
                }
                entry.marked = Some(scan_kind(put.force));
                entry.sequence = Some(put.sequence);
                entry.unwritten = None;
            }
            Err(e) => {
                warn!(
                    error = %e,
                    collection,
                    "could not record that a collection owes a scan; the oplog position is held \
                     back until it can be, so a restart processes its entries again"
                );
                entry.unwritten = Some(want);
            }
        }
    }

    /// Note that a collection needs a scan once its provider answers, and
    /// record it. `Force` stays noted over `Check`.
    async fn note_rescan(&mut self, collection: u64, how: Unscanned) {
        let entry = self
            .backoff
            .entry(collection)
            .or_insert_with(|| Backoff::new(tokio::time::Instant::now()));
        entry.rescan = Some(stronger(entry.rescan, how));
        self.mark(collection, how).await;
    }

    /// Note that a collection needs a scan, for work this member could not do just now: not before a retry's first
    /// delay has passed, so that what failed is not asked again at once.
    async fn scan_later(&mut self, collection: u64) {
        self.note_rescan(collection, Unscanned::Check).await;
        if let Some(entry) = self.backoff.get_mut(&collection) {
            entry.due = entry.due.max(tokio::time::Instant::now() + RETRY_DELAY);
        }
    }

    /// Load the marks the store holds that this worker has not read, as scans
    /// to run: the collections whose batches were held, or skipped, when a
    /// previous run ended, and those the store has marked itself.
    async fn load_marks(&mut self) -> Result<()> {
        let engine = Arc::clone(&self.engine);
        let (read_to, owed) = kimmy_storage::blocking(move || {
            // The counter first: a mark written between the reads moves it
            // past this, and is read at the next turn.
            let read_to = engine.vector_rescan_sequence()?;
            let mut owed = Vec::new();
            for (collection, _) in engine.vector_rescans()? {
                if let Some(mark) = engine.vector_rescan(collection)? {
                    owed.push((collection, mark));
                }
            }
            Ok::<_, kimmy_storage::StorageError>((read_to, owed))
        })?;
        let now = tokio::time::Instant::now();
        for (collection, (force, sequence)) in owed {
            let entry = self.backoff.entry(collection.0).or_insert_with(|| Backoff::new(now));
            // One this entry has read or written is already its debt: noted
            // again, a scan that is running would be asked for a second time.
            if entry.sequence == Some(sequence) {
                continue;
            }
            let how = scan_kind(force);
            entry.rescan = Some(stronger(entry.rescan, how));
            entry.marked = Some(stronger(entry.marked, how));
            entry.sequence = Some(sequence);
        }
        self.marks_read_to = read_to;
        Ok(())
    }

    /// A provider call for the batch failed in a way a later attempt may fix:
    /// hold the batch, record that the collection owes a scan, and fix its
    /// next attempt at the doubled delay. Said once per failed attempt, naming
    /// the collection, at `WARN`.
    ///
    /// A collection that already holds a batch keeps that one: this is
    /// another attempt's, and what it carried is noted for a rescan.
    async fn hold_for_retry(&mut self, batch: Batch, error: &VectorError) {
        let now = tokio::time::Instant::now();
        let documents = batch.jobs.len();
        let (db, name) = (batch.collection.db.clone(), batch.collection.name.clone());
        let key = batch.collection.id.0;
        let entry = self.backoff.entry(key).or_insert_with(|| Backoff::new(now));
        entry.failures = entry.failures.saturating_add(1);
        let delay = backoff_delay(entry.failures);
        entry.due = now + delay;
        let attempts = entry.failures;
        if entry.held.is_none() {
            entry.held = Some(batch);
        } else {
            entry.rescan.get_or_insert(Unscanned::Check);
        }
        self.mark(key, Unscanned::Check).await;
        warn!(
            error = %error,
            db = %db,
            collection = %name,
            documents,
            attempts,
            retry_in_secs = delay.as_secs(),
            "embedding failed for this collection; it is retried later, after a delay that \
             grows, and other collections' embedding goes on"
        );
    }

    /// Try the collection whose attempt is due soonest, if one is due, from
    /// the worker's loop. Returns whether this left the worker holding
    /// nothing.
    ///
    /// One collection per turn, so another's documents are not kept waiting
    /// behind a run of attempts. A provider call here is bounded by its own
    /// timeout, as everywhere.
    async fn retry_one_collection(&mut self) -> Result<bool> {
        let now = tokio::time::Instant::now();
        let Some(key) = self
            .backoff
            .iter()
            .filter(|(_, b)| b.due <= now)
            .min_by_key(|(_, b)| b.due)
            .map(|(key, _)| *key)
        else {
            return Ok(false);
        };
        let holding = self.holding_work();
        let (held, rescan) = match self.backoff.get_mut(&key) {
            Some(b) => (b.held.take(), b.rescan.take()),
            None => return Ok(false),
        };
        // A mark that could not be written is tried again with every attempt.
        if let Some(how) = self.backoff.get(&key).and_then(|b| b.unwritten) {
            self.mark(key, how).await;
        }
        // The entry stays while the attempt runs, so a failure keeps its count
        // and its mark.
        self.retry_collection(key, held, rescan).await?;
        if self.backoff.get(&key).is_some_and(|b| b.held.is_none() && b.rescan.is_none()) {
            // Nothing is owed any more: recovered, reconfigured, no longer
            // owned, or dropped. With no number, no mark was ever read or
            // written for the entry.
            if let Some(sequence) = self.backoff.remove(&key).and_then(|b| b.sequence) {
                let engine = Arc::clone(&self.engine);
                let cleared = kimmy_storage::blocking(move || {
                    engine.clear_vector_rescan_at(kimmy_core::CollectionId(key), sequence)
                });
                if let Err(e) = cleared {
                    // Costs one scan at the next start, which finds nothing to do.
                    warn!(error = %e, collection = key, "could not clear a collection's scan mark");
                }
            }
        }
        Ok(holding && !self.holding_work())
    }

    async fn retry_collection(
        &mut self,
        key: u64,
        held: Option<Batch>,
        rescan: Option<Unscanned>,
    ) -> Result<()> {
        // What the attempt was for may be gone or no longer this member's. A
        // collection that moved to another member is its new owner's to
        // finish, from its own rescan (ADR-201).
        let Some(collection) = self.engine.collection_by_id(kimmy_core::CollectionId(key))? else {
            return Ok(());
        };
        let Some(config) = collection.vector.clone().filter(|c| c.provider.embeds_server_side())
        else {
            return Ok(());
        };
        if !self.is_owner_of(&collection.db, &collection.name) {
            // Unsettled, as a scan that handed the collection over leaves it
            // (ADR-203): if this member owns it again at its next evaluation,
            // however briefly it lost it, that is a gain, and the rescan that
            // follows finishes what was owed here.
            let owner_key = format!("{}/{}", collection.db, collection.name);
            self.ownership_gaining.remove(&owner_key);
            self.ownership_settled.insert(owner_key, false);
            return Ok(());
        }
        let Some(shadow) = self.shadow_of(&collection.db, &collection.name, false)? else {
            return Ok(());
        };
        // A reconfigured collection's own scan covers what a batch held under
        // the old configuration would have embedded, and sending it would
        // write the old model's vectors over the new one's.
        if let Some(held) = held.filter(|h| h.config == config) {
            let mut checkpoint = Checkpoint::default();
            self.embed_batch(held, &mut checkpoint).await;
            if let Some(reason) = checkpoint.stopped {
                return Err(stopped(reason));
            }
            if checkpoint.deferred {
                if let Some(how) = rescan {
                    self.note_rescan(key, how).await;
                }
                return Ok(());
            }
        }
        if let Some(how) = rescan {
            self.scan_collection(&collection, &shadow, &config, "a provider that was failing", how)
                .await?;
        }
        Ok(())
    }

    /// Embed one document by itself. A failure a later attempt may fix comes
    /// back to the caller to be held, and a permanent one is named and
    /// skipped.
    async fn embed_alone(
        &mut self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        job: Job,
        checkpoint: &mut Checkpoint,
    ) -> Alone {
        let vectors = match self.call_provider(collection, config, std::slice::from_ref(&job)).await
        {
            Ok(vectors) => vectors,
            Err(e) if e.is_stopping() => {
                checkpoint.failed = true;
                checkpoint.stopped = e.stop_reason();
                return Alone::Failed;
            }
            Err(e) if e.is_retryable() => return Alone::Deferred(job, e),
            Err(e) => {
                // A permanent failure (bad config, wrong dimension, an
                // input the model refuses) would retry forever. Name it
                // and move on, so one poisoned document cannot stall
                // every other one. A policy refusal was named once when
                // the provider failed to build.
                if e.is_refused_by_policy() {
                    debug!(
                        db = %collection.db,
                        collection = %collection.name,
                        doc = %job.source,
                        "skipping a document of a collection whose provider is refused"
                    );
                } else {
                    warn!(
                        error = %e,
                        db = %collection.db,
                        collection = %collection.name,
                        doc = %job.source,
                        "embedding permanently failed; skipping this document"
                    );
                    if e.refuses_the_input() {
                        return Alone::RefusedAsInput(job);
                    }
                }
                return Alone::Failed;
            }
        };
        // Stored only once `store` has accepted the answer: it is what checks
        // the provider answered with a vector for every input, and an answer
        // with the wrong count shows nothing about a refused neighbour.
        match self.store(collection, shadow, config, vec![job], vectors, checkpoint) {
            Ok(written) => Alone::Stored(written),
            Err(e) => {
                warn!(
                    error = %e,
                    db = %collection.db,
                    collection = %collection.name,
                    "storing a document's vectors failed; it stays stale"
                );
                checkpoint.failed = true;
                Alone::Failed
            }
        }
    }

    /// Remove the old vectors of the documents a batch's split refused as
    /// input, but only those with a stored success on **both sides** of them
    /// in the same split (`stored_at` holds the split positions of the
    /// documents stored, in order): the provider was taking this
    /// configuration's input just before the document was refused and again
    /// just after, so the refusal is the document's, not the provider's. A
    /// success on one side is not enough, because nearly every call a failing
    /// provider receives is inside a split, so a provider that comes good (or
    /// goes bad) almost always does so part-way through one, and the
    /// documents it refused before recovering (or after failing) would lose
    /// their vectors. A refused document first or last in its split therefore
    /// keeps them, and is sent again later, which fails safe. Nothing carries
    /// from one split to another, and a batch of one proves nothing.
    fn settle_refusals(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        stored_at: &[usize],
        refused: Vec<(usize, Job)>,
    ) {
        let (Some(&first), Some(&last)) = (stored_at.first(), stored_at.last()) else {
            return;
        };
        for (at, job) in &refused {
            if first < *at && *at < last {
                self.forget_refused(collection, shadow, config, job);
            }
        }
    }

    /// Remove what a document the provider refused as input holds from
    /// another configuration, judged as the document was when it was judged
    /// stale (ADR-203). Called only for a refusal with stored successes on
    /// both sides of it in its split ([`Self::settle_refusals`]), so the
    /// refusal is the document's: those vectors can no longer be replaced,
    /// and they may be another model's, in another vector space, ranked
    /// against queries embedded by this one. Vectors already under this
    /// configuration, only behind the document, stay. Named in a `WARN` when
    /// anything went; a failure to remove them leaves them, and says so.
    fn forget_refused(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        config: &VectorConfig,
        job: &Job,
    ) {
        let removed = kimmy_storage::blocking(|| {
            self.engine.replace_vectors_made_under_another(
                shadow,
                &job.source,
                job.stamp,
                job.lives.clone(),
                config.fingerprint(),
                job.text_fp,
                job.unstamped,
            )
        });
        match removed {
            Ok(0) => {}
            Ok(chunks) => warn!(
                db = %collection.db,
                collection = %collection.name,
                doc = %job.source,
                chunks,
                "removed the vectors a refused document held from another configuration"
            ),
            Err(e) => warn!(
                error = %e,
                db = %collection.db,
                collection = %collection.name,
                doc = %job.source,
                "could not remove the vectors a refused document holds from another configuration"
            ),
        }
    }

    /// A provider for one collection, built once per configuration.
    ///
    /// Rebuilt when the configuration it was built from no longer matches —
    /// a collection reconfigured to a new model must not keep embedding
    /// through the old one. A test-injected provider (`None` config) is
    /// never evicted.
    fn provider_for(
        &mut self,
        collection: u64,
        config: &VectorConfig,
    ) -> Result<Arc<dyn EmbeddingProvider>> {
        if let Some((built_from, existing)) = self.providers.get(&collection)
            && built_from.as_ref().is_none_or(|c| c == config)
        {
            return Ok(Arc::clone(existing));
        }
        // A configuration the policy already refused is refused again without
        // being said again — the message named the variable or the host once,
        // and a line per document behind it would say nothing new.
        if let Some((refused_config, message)) = self.refused.get(&collection)
            && refused_config == config
        {
            return Err(VectorError::PolicyRefused(message.clone()));
        }
        let built: Arc<dyn EmbeddingProvider> =
            match provider::build(&config.provider, config.dim, &self.policy) {
                Ok(built) => Arc::from(built),
                Err(e) if e.is_refused_by_policy() => {
                    self.remember_refusal(collection, config, &e);
                    return Err(e);
                }
                Err(e) => return Err(e),
            };
        self.refused.remove(&collection);
        self.providers.insert(collection, (Some(config.clone()), Arc::clone(&built)));
        Ok(built)
    }

    /// Remember that the policy refuses a collection's configuration, and say
    /// so once.
    ///
    /// A provider built from that configuration is dropped from the cache, so
    /// the next call meets the remembered refusal rather than the provider. A
    /// test-injected provider (`None` configuration) is kept, as it always is.
    fn remember_refusal(&mut self, collection: u64, config: &VectorConfig, e: &VectorError) {
        // The one line an operator gets, so it carries what they need: which
        // collection, and the name or host refused. Never a value — the
        // policy refused the *name* before anything read it.
        let message = e.to_string();
        error!(
            collection = collection,
            provider = config.provider.name(),
            error = %message,
            "this node's provider policy refuses the collection's embedding configuration; its \
             documents will not be embedded here until it is reconfigured"
        );
        if self.providers.get(&collection).is_some_and(|(built_from, _)| built_from.is_some()) {
            self.providers.remove(&collection);
        }
        self.refused.insert(collection, (config.clone(), message));
    }

    /// Replace the provider for a collection. Used by tests to inject a fake.
    pub fn set_provider(&mut self, collection: u64, provider: Arc<dyn EmbeddingProvider>) {
        self.providers.insert(collection, (None, provider));
    }
}

/// The position this worker stored, if any: the token its stream gave, kept whole, with
/// what the stream had delivered. A stored value that does not read as a resume token
/// ([`kimmy_core::ResumeToken::decode`], which reads the single-stamp form too) is a named
/// [`VectorError::StoredPositionUnusable`], not a silent restart from nothing.
fn stored_position(engine: &Engine) -> Result<Option<kimmy_core::ResumeToken>> {
    named_position(engine.consumer_position(CONSUMER))
}

/// [`stored_position`]'s answer for what the store returned.
fn named_position(
    read: kimmy_storage::Result<Option<kimmy_core::ResumeToken>>,
) -> Result<Option<kimmy_core::ResumeToken>> {
    match read {
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::MalformedResumeToken)) => {
            Err(VectorError::StoredPositionUnusable { consumer: CONSUMER.to_string() })
        }
        other => Ok(other?),
    }
}

/// Whether opening a stream failed because its resume position has been
/// collected from the oplog — the one open-time failure the worker recovers
/// from rather than reports.
fn is_lost_position(e: &kimmy_storage::StorageError) -> bool {
    matches!(e, kimmy_storage::StorageError::Core(kimmy_core::Error::ResumeTokenExpired))
}

/// What the provider is sent for each chunk: the chunk, behind the
/// collection's document prefix when it has one. The stored chunk text stays
/// bare — the prefix is the model's business, not the caller's.
fn prefixed(config: &VectorConfig, chunks: &[String]) -> Vec<String> {
    match &config.document_prefix {
        Some(prefix) => chunks.iter().map(|c| format!("{prefix}{c}")).collect(),
        None => chunks.to_vec(),
    }
}

/// What an error says of **this member's health** to the yield evaluator (ADR-213),
/// by variant. Only `Local` and `Remote` are evidence, and only `Local` can make
/// the class stalled: a provider that is down, rate limited or sending rubbish says
/// nothing of whether another member could embed, and a configuration this node
/// cannot use is neither a fault of the node nor of the provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The storage engine or the registry failed: this member's own fault.
    Local,
    /// The provider, the network or the answer: not this member's fault.
    Remote,
    /// The node's configuration or policy cannot do what was asked: permanent
    /// for the configuration, neither a stall nor a good sign.
    Config,
    /// The node's stop ended the work, which is no fault at all.
    Stopping,
    /// A tenant's own doing, or the writer's gate: a collection or database dropped
    /// while a batch was in flight, a document changed under it, a write that waited
    /// for the writer and gave up. Counts for nothing, so a tenant who drops
    /// collections while a bulk embed runs cannot make this member look unwell.
    Tenant,
}

/// A core error that names something the tenant removed or changed (a database, a
/// collection or a document that is not there), as against one that says the
/// engine or the registry failed.
fn tenant_driven(error: &kimmy_core::Error) -> bool {
    matches!(
        error,
        kimmy_core::Error::DatabaseNotFound(_)
            | kimmy_core::Error::CollectionNotFound { .. }
            | kimmy_core::Error::DocumentNotFound(_)
    )
}

impl VectorError {
    /// The class's view of this error. **Per variant, never by a catch-all**: a new
    /// variant is a compile error here, so it is classified on purpose.
    pub fn fault(&self) -> Fault {
        match self {
            VectorError::Storage(kimmy_storage::StorageError::Stopping(_)) => Fault::Stopping,
            // Time spent at the writer's gate is not a stall (it is never overdue),
            // and a changed document is the tenant's.
            VectorError::Storage(
                kimmy_storage::StorageError::WriterBusy { .. }
                | kimmy_storage::StorageError::Stale { .. },
            ) => Fault::Tenant,
            VectorError::Storage(kimmy_storage::StorageError::Core(e)) | VectorError::Core(e)
                if tenant_driven(e) =>
            {
                Fault::Tenant
            }
            VectorError::Storage(_)
            | VectorError::Core(_)
            | VectorError::Snapshot(_)
            | VectorError::StoredPositionUnusable { .. }
            | VectorError::StreamEnded { .. } => Fault::Local,
            // A search's own deadline; the worker never searches under one.
            VectorError::DeadlineExceeded => Fault::Local,
            // The node's own lookups were busy: its state, not the provider's, and
            // it says nothing of whether a peer could do the work either.
            VectorError::ResolverBusy { .. } => Fault::Config,
            VectorError::Transport { .. }
            | VectorError::ProviderRejected { .. }
            // From the parse, and from the vector-count check of `store`: the
            // provider answered with something unusable.
            | VectorError::MalformedResponse { .. }
            | VectorError::DimensionMismatch { .. } => Fault::Remote,
            VectorError::MissingApiKey { .. }
            | VectorError::PolicyRefused(_)
            | VectorError::UnknownProfile { .. }
            | VectorError::LocalUnavailable
            | VectorError::ModelUnavailable { .. }
            | VectorError::NoProvider => Fault::Config,
        }
    }

    /// Say what this error is to the class cell, once. A local fault is also a
    /// bad cycle: the operation that met it did not complete.
    pub fn note_fault(&self) {
        match self.fault() {
            Fault::Local => {
                class_step::local_fault();
                class_step::cycle(true);
            }
            Fault::Remote => class_step::remote_fault(),
            Fault::Config => class_step::config_fault(),
            Fault::Stopping | Fault::Tenant => {}
        }
    }

    /// Whether retrying could plausibly succeed.
    ///
    /// Transport failures and rate limits are temporary; a wrong dimension or
    /// a missing API key will fail identically forever, and retrying those
    /// would stall every document behind them.
    pub fn is_retryable(&self) -> bool {
        match self {
            VectorError::Transport { .. } | VectorError::ResolverBusy { .. } => true,
            // 429, 408 (the provider timed the request out), 425 (too early)
            // and 5xx are worth another attempt; any other 4xx is a bad
            // request.
            VectorError::ProviderRejected { status, .. } => {
                matches!(status, 408 | 425 | 429) || (500..600).contains(status)
            }
            _ => false,
        }
    }

    /// Whether the provider refused the input itself, rather than the
    /// request, the key or the model: `400`, `413` and `422`, the statuses
    /// every HTTP dialect here maps an input it will not take to (none reports
    /// a rejection per input inside a successful answer). Even these can be the
    /// configuration's fault — a field the model does not accept fails every
    /// document alike — which is why a refusal removes a document's vectors
    /// only with stored successes on both sides of it in the same split
    /// ([`EmbeddingWorker::settle_refusals`]).
    pub fn refuses_the_input(&self) -> bool {
        matches!(self, VectorError::ProviderRejected { status: 400 | 413 | 422, .. })
    }

    /// Whether the node's stop ended the work: not a failure of what was
    /// being done, and never a reason to skip it or record it as done.
    pub fn is_stopping(&self) -> bool {
        self.stop_reason().is_some()
    }

    /// Why the node's stop ended the work, when it did.
    pub fn stop_reason(&self) -> Option<kimmy_storage::StopReason> {
        match self {
            VectorError::Storage(kimmy_storage::StorageError::Stopping(reason)) => Some(*reason),
            _ => None,
        }
    }

    /// Whether this node's provider policy refused the configuration, or
    /// the configuration names a profile this node does not define. Both are
    /// permanent for the configuration and reported once, when the provider
    /// fails to build, rather than per document.
    pub fn is_refused_by_policy(&self) -> bool {
        matches!(self, VectorError::PolicyRefused(_) | VectorError::UnknownProfile { .. })
    }
}

/// Whether an oplog entry of this kind can be a reason to embed a document again: not a member's own observation
/// of its data (a unique violation, a document filed unkeyed) and not a loss record (a Q7 one, or a swap's, ADR-272),
/// which names a document and describes no change to it.
fn describes_a_change_to_embed(kind: OpKind) -> bool {
    !kind.is_local_observation() && !kind.is_loss_record() && !kind.is_out_loss_record()
}

#[cfg(test)]
pub(crate) mod tests {
    #[test]
    fn only_a_change_to_a_document_is_a_reason_to_embed_again() {
        for kind in [
            OpKind::UniqueViolation,
            OpKind::UnkeyedDocument,
            OpKind::LossRecord,
            OpKind::OutLossRecord,
            OpKind::OutReplaced,
            OpKind::CollectionReplaced,
        ] {
            assert!(!describes_a_change_to_embed(kind), "{kind:?} is no reason to embed again");
        }
        for kind in [
            OpKind::Insert,
            OpKind::Update,
            OpKind::Replace,
            OpKind::Delete,
            OpKind::ConfigureVectors,
        ] {
            assert!(describes_a_change_to_embed(kind), "{kind:?} may be");
        }
    }

    use async_trait::async_trait;
    use bson::doc;
    use kimmy_core::{ChunkConfig, Metric, ProviderConfig};
    use kimmy_storage::CollectionMeta;

    use super::*;

    /// A provider that returns deterministic vectors without any I/O.
    struct FakeProvider {
        dim: usize,
        /// Fails this many times before succeeding, to exercise retry.
        fail_times: std::sync::atomic::AtomicUsize,
        /// Fails forever with an error retrying cannot fix, to exercise the
        /// other half of the classification.
        permanent: std::sync::atomic::AtomicBool,
        calls: std::sync::atomic::AtomicUsize,
        /// Every input text the provider was asked to embed, in order.
        inputs: std::sync::Mutex<Vec<String>>,
        /// How many inputs each call carried, in order — the batching
        /// evidence.
        sizes: std::sync::Mutex<Vec<usize>>,
        /// An input the model "cannot take": any call containing it fails
        /// permanently, as a provider refusing one oversized input does.
        poison: std::sync::Mutex<Option<String>>,
        /// The status a call containing the poison fails with; 400 when 0.
        poison_status: std::sync::atomic::AtomicU16,
        /// Run once, at the next call: something to happen while the
        /// provider has the batch, such as the document changing under it.
        on_call: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl FakeProvider {
        fn new(dim: usize) -> Arc<Self> {
            Arc::new(Self {
                dim,
                fail_times: Default::default(),
                permanent: Default::default(),
                calls: Default::default(),
                inputs: Default::default(),
                sizes: Default::default(),
                poison: Default::default(),
                poison_status: Default::default(),
                on_call: Default::default(),
            })
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }

        fn sizes(&self) -> Vec<usize> {
            self.sizes.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl EmbeddingProvider for FakeProvider {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            use std::sync::atomic::Ordering;
            self.calls.fetch_add(1, Ordering::SeqCst);
            if let Some(on_call) = self.on_call.lock().unwrap().take() {
                on_call();
            }
            self.inputs.lock().unwrap().extend(texts.iter().cloned());
            self.sizes.lock().unwrap().push(texts.len());
            let poisoned = self
                .poison
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|p| texts.iter().any(|t| t.contains(p.as_str())));
            if self.permanent.load(Ordering::SeqCst) || poisoned {
                // A 400 is the canonical "retrying will not help".
                let status = match self.poison_status.load(Ordering::SeqCst) {
                    0 => 400,
                    status => status,
                };
                return Err(VectorError::ProviderRejected {
                    provider: "fake",
                    status,
                    detail: "injected permanent failure".into(),
                });
            }
            if self.fail_times.load(Ordering::SeqCst) > 0 {
                self.fail_times.fetch_sub(1, Ordering::SeqCst);
                return Err(VectorError::Transport {
                    provider: "fake",
                    kind: TransportKind::Reset,
                    detail: "injected".into(),
                });
            }
            // Encode the text length so different text yields different vectors.
            Ok(texts
                .iter()
                .map(|t| {
                    let mut v = vec![0.0; self.dim];
                    v[0] = t.chars().count() as f32;
                    v
                })
                .collect())
        }

        fn dim(&self) -> usize {
            self.dim
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    fn config(fields: &[&str]) -> VectorConfig {
        VectorConfig {
            fields: fields.iter().map(|s| s.to_string()).collect(),
            // Ollama rather than Byo: the worker skips Byo entirely, and these
            // tests inject a fake provider anyway.
            provider: ProviderConfig::Ollama {
                model: "m".into(),
                endpoint: "http://localhost:1".into(),
            },
            dim: 4,
            metric: Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: ChunkConfig { max_chars: 20, overlap: 5, max_tokens: None },
        }
    }

    /// A policy admitting the loopback endpoint the test configuration names.
    fn loopback_policy() -> ProviderPolicy {
        ProviderPolicy::new(
            crate::policy::default_allowed_key_env(),
            vec!["localhost".into()],
            false,
            Default::default(),
        )
        .unwrap()
    }

    /// An engine with an embedding-enabled collection and a fake provider.
    async fn setup() -> (Arc<Engine>, CollectionMeta, EmbeddingWorker, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(&["title", "body"])).unwrap();
        // Re-read so the returned metadata carries the vector config.
        let coll = engine.get_collection("app", "docs").unwrap();

        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        worker.set_provider(coll.id.0, FakeProvider::new(4));
        (engine, coll, worker, dir)
    }

    /// The oplog entry a write produced.
    fn last_entry(engine: &Engine) -> kimmy_core::OplogEntry {
        engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .pop()
            .expect("an entry")
    }

    /// The oplog entry that configured the test collection's vectors.
    fn configured_entry(engine: &Engine) -> kimmy_core::OplogEntry {
        engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .rfind(|e| e.kind == OpKind::ConfigureVectors)
            .expect("the configuration's entry")
    }

    /// A flush the stop ends embeds nothing and writes no position: the
    /// entries it held are processed after the restart. It wrote the position
    /// with nothing embedded, so a routine restart skipped the documents.
    #[tokio::test]
    async fn a_flush_the_stop_ends_records_no_position() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let before = engine.consumer_position(CONSUMER).unwrap();
        let (mut pending, token) = a_batch_of(&engine, &worker, &coll, &["alpha", "beta"]);
        engine.stop_walks();
        let stopped = worker.flush(&mut pending).await;
        assert!(stopped.as_ref().is_err_and(VectorError::is_stopping), "{stopped:?}");
        assert_eq!(fake.calls(), 0, "no provider call once stopping");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), before, "no position written");
        assert_eq!(pending.token, Some(token), "the position is still held");
    }

    /// A backfill the stop ends, after its listing, writes no fingerprint: the
    /// fingerprint attests a completed scan, and the next start scans again.
    #[tokio::test]
    async fn a_backfill_the_stop_ends_records_no_fingerprint() {
        let (engine, coll, mut worker, _dir) = setup().await;
        for i in 0..5 {
            engine.insert(&coll, doc! { "_id": i, "title": format!("t{i}") }).unwrap();
        }
        let fake = FakeProvider::new(4);
        {
            let engine = Arc::clone(&engine);
            *fake.on_call.lock().unwrap() = Some(Box::new(move || engine.stop_walks()));
        }
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let before = engine.vector_fingerprint(coll.id).unwrap();
        let stopped = worker.process(&configured_entry(&engine)).await;
        assert!(stopped.as_ref().is_err_and(VectorError::is_stopping), "{stopped:?}");
        assert_eq!(engine.vector_fingerprint(coll.id).unwrap(), before, "no fingerprint written");
    }

    /// An entry whose preparation the stop ends is returned, not skipped: a
    /// skipped entry's position is written by the next flush, and its
    /// documents would never be embedded.
    #[tokio::test]
    async fn an_entry_the_stop_interrupts_is_not_skipped() {
        let (engine, _coll, mut worker, _dir) = setup().await;
        let configured = configured_entry(&engine);
        engine.stop_walks();
        let prepared = worker.prepare_or_skip(&configured).await;
        assert!(
            matches!(&prepared, Err(e) if e.is_stopping()),
            "the stop was read as the entry's own failure"
        );
    }

    /// Once the node's stop has begun, no embedding starts: a local model's
    /// batch holds the worker, and the engine with it, for as long as it
    /// runs. The document is embedded after the restart instead.
    #[tokio::test]
    async fn no_embedding_starts_once_the_node_is_stopping() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let provider = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&provider) as Arc<dyn EmbeddingProvider>);
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = last_entry(&engine);
        engine.stop_walks();
        let stopped = worker.process(&entry).await;
        assert!(
            matches!(
                stopped,
                Err(VectorError::Storage(kimmy_storage::StorageError::Stopping(
                    kimmy_storage::StopReason::Shutdown
                )))
            ),
            "{stopped:?}"
        );
        assert_eq!(provider.calls(), 0, "no provider call once stopping");
    }

    #[tokio::test]
    async fn a_configuration_without_its_shadow_is_skipped_and_counted_not_fatal() {
        // ADR-178: a configuration can stand without its shadow here (a
        // snapshot page that did not carry the shadow, or an entry older than
        // a drop of the shadow this member holds). The rescan used to
        // propagate the missing shadow as an error, and the worker's loop
        // stopped for good on it.
        let (engine, coll, mut worker, _dir) = setup().await;
        engine.drop_collection("app", &kimmy_core::vector_meta::shadow_name("docs")).unwrap();
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_some());

        worker.rescan_owned().await.expect("skipped, not an error");
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Skipped);
        let skipped = worker.counters().skipped_no_shadow.load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(skipped, 2, "the rescan and the document, each counted");
    }

    #[tokio::test]
    async fn an_owner_restored_from_a_scoped_snapshot_embeds_once_the_shadows_snapshot_lands() {
        // ADR-178: a scoped snapshot of a configured collection carries that
        // collection only, and names the shadow it left missing, which the
        // transport pulls as a snapshot of its own. Until it lands the owner
        // skips and counts; once it has, at the origin's `created`, embedding
        // proceeds. Left missing, every document was skipped for good and no
        // member wrote vectors.
        let origin_dir = tempfile::tempdir().unwrap();
        let origin = Engine::open(&origin_dir.path().join("kimmy.redb")).unwrap();
        let docs = origin.create_collection("app", "docs").unwrap();
        origin.configure_vectors("app", "docs", config(&["title", "body"])).unwrap();
        let shadow_name = kimmy_core::vector_meta::shadow_name("docs");
        let origin_shadow = origin.get_collection("app", &shadow_name).unwrap();

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let restore = |id| {
            let mut progress = kimmy_storage::SnapshotProgress::of_collection(id);
            let mut missing = Vec::new();
            let mut pages_applied = 0;
            while !progress.is_complete() {
                let page =
                    origin.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
                let applied = kimmy_storage::test_pull::counted(
                    &mut pages_applied,
                    8,
                    engine.apply_snapshot_page(origin.node_id(), &mut progress, &page),
                );
                missing.extend(applied.unwrap().shadows_missing);
            }
            missing
        };
        let missing = restore(docs.id);
        assert_eq!(missing, vec![origin_shadow.id], "the parent's snapshot names its shadow");

        let coll = engine.get_collection("app", "docs").unwrap();
        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        worker.set_provider(coll.id.0, FakeProvider::new(4));
        engine.insert(&coll, doc! { "_id": 1i64, "title": "hello", "body": "world" }).unwrap();
        let entry = last_entry(&engine);
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Skipped);

        assert!(restore(origin_shadow.id).is_empty());
        let shadow = engine.get_collection("app", &shadow_name).unwrap();
        assert_eq!(
            shadow.created, origin_shadow.created,
            "the origin's shadow, not one minted here"
        );
        let outcome = worker.process(&entry).await.unwrap();
        assert!(matches!(outcome, Outcome::Embedded { .. }), "{outcome:?}");
    }

    #[tokio::test]
    async fn a_locally_written_document_is_counted_when_embedded() {
        // The streaming path — a document this node wrote, embedded from its
        // own entry — is the common case on an owner, and it shipped in 0.5.0
        // with no counter on it: on a production cluster the owner's vectors
        // landed within ten seconds of every insert while
        // `kimmy_embed_documents_total` read 1 from a rescan and never moved.
        // The tests that asserted the counters moved all went through
        // `embed_one` (deferred re-checks and scans), never through here.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        engine.insert(&coll, doc! { "_id": 1i64, "title": "hello", "body": "world" }).unwrap();

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert!(matches!(outcome, Outcome::Embedded { chunks: 1 }), "{outcome:?}");

        let counters = worker.counters();
        assert_eq!(counters.documents_embedded.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(counters.chunks_embedded.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(counters.failures.load(std::sync::atomic::Ordering::SeqCst), 0);

        // And a provider outage on this path is counted per attempt — the
        // "provider is down" signature is failures climbing while
        // documents_embedded does not, and it needs both sides to be live.
        fake.fail_times.store(1, std::sync::atomic::Ordering::SeqCst);
        engine.insert(&coll, doc! { "_id": 2i64, "title": "again" }).unwrap();
        let entry = last_entry(&engine);
        let err = worker.process(&entry).await.unwrap_err();
        assert!(err.is_retryable(), "{err}");
        assert_eq!(counters.failures.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(counters.documents_embedded.load(std::sync::atomic::Ordering::SeqCst), 1);
        // The retry succeeds and is counted once, like any other embedding.
        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
        assert_eq!(counters.documents_embedded.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(counters.failures.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_written_document_gets_embedded() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "hello world" }).unwrap();

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert!(matches!(outcome, Outcome::Embedded { chunks: 1 }));

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let vectors = engine.get_vectors(&shadow, &id).unwrap();
        assert_eq!(vectors.len(), 1);
        assert_eq!(vectors[0].text, "hello world");
        assert_eq!(vectors[0].vector.len(), 4);
    }

    #[tokio::test]
    async fn only_the_configured_fields_are_embedded() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let id =
            engine.insert(&coll, doc! { "_id": 1i64, "title": "keep", "secret": "drop" }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let text = &engine.get_vectors(&shadow, &id).unwrap()[0].text;
        assert!(text.contains("keep"));
        assert!(!text.contains("drop"), "an unconfigured field must not be embedded");
    }

    #[tokio::test]
    async fn long_text_produces_several_chunks() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let long = "abcdefghij".repeat(8); // 80 chars, max_chars = 20
        let id = engine.insert(&coll, doc! { "_id": 1i64, "body": long }).unwrap();

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        let Outcome::Embedded { chunks } = outcome else {
            panic!("expected chunks, got {outcome:?}");
        };
        assert!(chunks > 1, "long text should split");

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let vectors = engine.get_vectors(&shadow, &id).unwrap();
        assert_eq!(vectors.len(), chunks);
        // Chunk numbers must be dense and ordered, or lookups by index break.
        for (i, v) in vectors.iter().enumerate() {
            assert_eq!(v.chunk, i as u32);
        }
    }

    #[tokio::test]
    async fn re_processing_the_same_version_does_no_work() {
        // Positions are recorded after the work, so a crash re-delivers. That
        // is only safe because this is idempotent.
        let (engine, coll, mut worker, _dir) = setup().await;
        engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        let entry = last_entry(&engine);

        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
        assert_eq!(
            worker.process(&entry).await.unwrap(),
            Outcome::Skipped,
            "already-current vectors should not be recomputed"
        );
    }

    #[tokio::test]
    async fn updating_a_document_re_embeds_it() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "before" }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        engine.replace(&coll, &id, doc! { "title": "after" }, false).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let vectors = engine.get_vectors(&shadow, &id).unwrap();
        assert_eq!(vectors.len(), 1);
        assert_eq!(vectors[0].text, "after");
    }

    #[tokio::test]
    async fn deleting_a_document_removes_its_vectors() {
        // Otherwise deleted content stays searchable.
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        engine.delete(&coll, &id).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Removed);

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn deleting_a_byo_document_removes_its_vectors_too() {
        // The client supplies a `byo` collection's vectors, but it deletes
        // documents, not chunks — so the cleanup is still the worker's. Until
        // 0.14.0 the byo bail sat above the delete branch and these chunks
        // stayed searchable for ever.
        let (engine, _coll, mut worker, _dir) = setup().await;
        let byo = VectorConfig { provider: ProviderConfig::Byo {}, ..config(&["title"]) };
        engine.configure_vectors("app", "docs", byo).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        let stamp = engine.document_stamp(&coll, &id).unwrap().unwrap();
        engine
            .put_vectors(
                &shadow,
                &id,
                &[VectorRecord {
                    source: id.clone(),
                    chunk: 0,
                    source_hlc: stamp.hlc,
                    source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                    source_epoch: kimmy_core::Epoch::ZERO,
                    source_lives: Vec::new(),
                    marker: false,
                    set: stamp.hlc,
                    source_oldest: None,
                    vector: vec![1.0, 0.0, 0.0, 0.0],
                    text: "text".into(),
                    config: None,
                    text_fp: None,
                }],
            )
            .unwrap();
        assert_eq!(engine.get_vectors(&shadow, &id).unwrap().len(), 1);

        engine.delete(&coll, &id).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Removed);
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_embed_that_finishes_after_the_delete_writes_nothing() {
        // The document is free to move while the streaming path works on it. If
        // the provider call outlasts a delete, the chunks
        // would land after the `Delete` entry that should have removed them,
        // with nothing left to remove them ever.
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        let insert_entry = last_entry(&engine);

        // The delete happens "during" the embed: before the worker gets to
        // the insert entry at all, which is the same thing from the write's
        // point of view.
        engine.delete(&coll, &id).unwrap();
        assert_eq!(worker.process(&insert_entry).await.unwrap(), Outcome::Skipped);

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_entry_of_a_superseded_version_embeds_what_is_stored() {
        // An entry wakes the worker and says which document: neither its body
        // nor its version is embedded (ADR-231). What is stored is, once, and
        // the newer version's own entry then finds it current.
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "before" }).unwrap();
        let insert_entry = last_entry(&engine);
        engine.replace(&coll, &id, doc! { "title": "after" }, false).unwrap();

        let newer = last_entry(&engine);
        assert!(matches!(worker.process(&insert_entry).await.unwrap(), Outcome::Embedded { .. }));
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert_eq!(
            engine.get_vectors(&shadow, &id).unwrap()[0].text,
            "after",
            "nothing stale landed"
        );

        assert_eq!(worker.process(&newer).await.unwrap(), Outcome::Skipped);
    }

    #[tokio::test]
    async fn a_document_with_no_embeddable_text_is_skipped() {
        let (engine, coll, mut worker, _dir) = setup().await;
        engine.insert(&coll, doc! { "_id": 1i64, "other": 42 }).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Skipped);
    }

    #[tokio::test]
    async fn losing_its_text_drops_a_documents_vectors() {
        // The vectors would otherwise outlive the text that produced them.
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        engine.replace(&coll, &id, doc! { "other": 1 }, false).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());
    }

    #[tokio::test]
    async fn collections_without_embedding_are_ignored() {
        let (engine, _coll, mut worker, _dir) = setup().await;
        let plain = engine.create_collection("app", "plain").unwrap();
        engine.insert(&plain, doc! { "_id": 1i64, "title": "text" }).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Skipped);
    }

    #[tokio::test]
    async fn the_workers_own_output_is_not_re_embedded() {
        // Writing to the shadow collection produces oplog entries too; treating
        // them as work would recurse.
        let (engine, coll, mut worker, _dir) = setup().await;
        engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        // The most recent entry is now the shadow-collection write.
        let shadow_entry = last_entry(&engine);
        assert_eq!(worker.process(&shadow_entry).await.unwrap(), Outcome::Skipped);
    }

    #[tokio::test]
    async fn array_fields_contribute_their_strings() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let id = engine.insert(&coll, doc! { "_id": 1i64, "body": ["one", "two"] }).unwrap();
        worker.process(&last_entry(&engine)).await.unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let text = &engine.get_vectors(&shadow, &id).unwrap()[0].text;
        assert!(text.contains("one") && text.contains("two"));
    }

    #[tokio::test]
    async fn a_transient_provider_failure_is_retried_not_skipped() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        fake.fail_times.store(1, std::sync::atomic::Ordering::SeqCst);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        engine.insert(&coll, doc! { "_id": 1i64, "title": "text" }).unwrap();
        let entry = last_entry(&engine);

        // The first attempt fails with a retryable error rather than silently
        // recording success.
        let err = worker.process(&entry).await.unwrap_err();
        assert!(err.is_retryable(), "{err} should be retryable");

        // A retry then succeeds.
        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
    }

    #[test]
    fn only_temporary_failures_are_retryable() {
        // Retrying a permanent failure would stall every document behind it.
        assert!(
            VectorError::Transport {
                provider: "x",
                kind: TransportKind::Connect,
                detail: String::new()
            }
            .is_retryable()
        );
        assert!(
            VectorError::ProviderRejected { provider: "x", status: 503, detail: String::new() }
                .is_retryable()
        );
        assert!(
            VectorError::ProviderRejected { provider: "x", status: 429, detail: String::new() }
                .is_retryable()
        );
        assert!(
            !VectorError::ProviderRejected { provider: "x", status: 400, detail: String::new() }
                .is_retryable()
        );
        assert!(!VectorError::DimensionMismatch { expected: 4, found: 8 }.is_retryable());
        assert!(!VectorError::MissingApiKey { var: "K".into() }.is_retryable());
        let status =
            |status| VectorError::ProviderRejected { provider: "x", status, detail: String::new() };
        // A request the provider timed out, or one sent too early, is worth another try.
        assert!(status(408).is_retryable() && status(425).is_retryable());
        assert!(!status(409).is_retryable() && !status(422).is_retryable());
    }

    /// Only a refusal of the input itself can be a document's fault; a key, a
    /// model, a route or a width is the configuration's or the member's.
    #[test]
    fn only_an_input_refusal_is_about_the_document() {
        let status =
            |status| VectorError::ProviderRejected { provider: "x", status, detail: String::new() };
        for refused in [400, 413, 422] {
            assert!(status(refused).refuses_the_input(), "{refused}");
        }
        for other in [401, 403, 404, 408, 409, 425, 429, 500] {
            assert!(!status(other).refuses_the_input(), "{other}");
        }
        assert!(!VectorError::MissingApiKey { var: "K".into() }.refuses_the_input());
        assert!(!VectorError::DimensionMismatch { expected: 4, found: 8 }.refuses_the_input());
        assert!(
            !VectorError::MalformedResponse { provider: "x", detail: String::new() }
                .refuses_the_input()
        );
    }

    #[tokio::test]
    async fn a_collected_position_is_recovered_by_a_rescan_and_a_fresh_stream() {
        // A member that was down for longer than the oplog retains comes back
        // to a recorded position the oplog no longer holds. This used to end
        // the worker with one warning, leaving the node with no embedding
        // worker at all — seen live on a cluster member that had been unable
        // to sync for ten hours.
        let (engine, coll, mut worker, _dir) = setup().await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        // The worker last recorded the oldest entry there is; then a document
        // was written while it was "down", and retention collected everything
        // but the newest entry — which the GC never removes, so the position
        // must point below it to be collected at all.
        let first = engine
            .read_oplog_from(Hlc::ZERO, 1, kimmy_storage::WalkScope::Background)
            .unwrap()
            .remove(0);
        let stale = kimmy_core::ResumeToken::new(first.stamp.hlc, first.stamp.origin());
        engine.put_consumer_position(CONSUMER, stale.clone()).unwrap();
        let before = engine.insert(&coll, doc! { "_id": "before", "title": "before" }).unwrap();
        engine
            .collect_garbage_at(
                kimmy_storage::physical_now_ms() + 1_000_000_000,
                kimmy_storage::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let refused = engine.watch(
            WatchScope::Cluster,
            WatchOptions {
                resume_after: Some(stale.clone()),
                start_at: None,
                ..Default::default()
            },
        );
        assert!(
            matches!(&refused, Err(e) if is_lost_position(e)),
            "the fixture must reproduce the refused position: {:?}",
            refused.as_ref().err()
        );
        drop(refused);

        let handle = tokio::spawn(async move { worker.run().await });

        // The rescan covers what retention collected …
        for _ in 0..1_000 {
            if !engine.get_vectors(&shadow, &before).unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            engine.get_vectors(&shadow, &before).unwrap().len(),
            1,
            "the document written before the outage must be embedded by the rescan"
        );

        // … and the fresh stream covers what comes next.
        let after = engine.insert(&coll, doc! { "_id": "after", "title": "after" }).unwrap();
        for _ in 0..1_000 {
            if !engine.get_vectors(&shadow, &after).unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            engine.get_vectors(&shadow, &after).unwrap().len(),
            1,
            "a document written after recovery must be embedded by the live stream"
        );
        assert!(!handle.is_finished(), "the worker must keep running");
        assert_ne!(
            engine.consumer_position(CONSUMER).unwrap(),
            Some(stale),
            "a fresh position must be recorded, so the next start resumes normally"
        );
    }

    /// Fault 18 (plan RA-8 (b)): a hole retention made above the oldest entry still held, before the worker starts: a
    /// late, older write of another member, removed while a newer write is kept. A worker with no stored position reads
    /// from the start over it and goes on: it records a position, which it never would if every stream it opened were
    /// ended (it would drop the position, open from the start, rescan, and be ended again).
    #[tokio::test]
    async fn a_worker_with_no_position_goes_on_over_a_hole_made_before_it_started() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let all = |e: &Engine| {
            e.entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
                .unwrap()
                .entries
        };
        let b_dir = tempfile::tempdir().unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        b.apply_batch(&all(&engine)).unwrap();
        std::thread::sleep(Duration::from_millis(20));
        b.insert(&b.get_collection("app", "docs").unwrap(), doc! { "_id": "r", "title": "late" })
            .unwrap();
        let r = all(&b).into_iter().rfind(|e| e.stamp.node == b.node_id()).expect("premise: r");
        std::thread::sleep(Duration::from_millis(20));
        engine.insert(&coll, doc! { "_id": "mine", "title": "mine" }).unwrap();
        let mine = last_entry(&engine);
        assert!(r.stamp.hlc.wall_ms < mine.stamp.hlc.wall_ms, "premise: r is the older");
        engine.apply_batch(std::slice::from_ref(&r)).unwrap();
        let arrived = engine.read_arrival_from(0, 10_000).unwrap();
        assert_eq!(arrived.last().map(|e| e.stamp), Some(r.stamp), "premise: r arrives last");
        std::thread::sleep(Duration::from_millis(20));
        engine.insert(&coll, doc! { "_id": "three", "title": "three" }).unwrap();
        let three = last_entry(&engine);
        engine
            .collect_garbage_at(
                mine.stamp.hlc.wall_ms + 1_000,
                kimmy_storage::RetentionPolicy::new(1, u64::MAX),
            )
            .unwrap();
        assert!(
            !engine.has_oplog_entry(&r.stamp).unwrap()
                && engine.has_oplog_entry(&mine.stamp).unwrap(),
            "premise: retention removed r and kept mine"
        );
        let held: Vec<_> =
            engine.read_arrival_from(0, 10_000).unwrap().into_iter().map(|e| e.stamp).collect();
        assert_eq!(held.first(), Some(&mine.stamp), "premise: mine is the oldest entry held");
        assert!(held.contains(&three.stamp), "premise: and three, which arrived after r, is held");
        assert!(
            engine.consumer_position(CONSUMER).unwrap().is_none(),
            "premise: no stored position"
        );

        let handle = tokio::spawn(async move { worker.run().await });

        let mut recorded = false;
        for _ in 0..1_000 {
            if engine.consumer_position(CONSUMER).unwrap().is_some() {
                recorded = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(recorded, "CLAIM: the worker goes on over the hole, and records a position");
        assert!(!handle.is_finished(), "CLAIM: and keeps running");
        handle.abort();
    }

    #[tokio::test]
    async fn the_position_is_recorded_and_resumed() {
        let (engine, _coll, _worker, _dir) = setup().await;
        assert!(engine.consumer_position(CONSUMER).unwrap().is_none());

        let token = kimmy_core::ResumeToken::new(Hlc::new(42, 1), engine.origin());
        engine.put_consumer_position(CONSUMER, token.clone()).unwrap();
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), Some(token));
    }

    /// Wait for the worker to have started and then gone quiet.
    ///
    /// Quiet is defined on the commit counter rather than on a number of
    /// entries, so that a change to how many oplog entries the setup produces
    /// makes this test *slower* rather than flaky. "Started" is a recorded
    /// position, which lands up to [`POSITION_WAIT`] after the setup's last
    /// entry now that the position is held rather than written per entry;
    /// the poll allows several times that.
    async fn worker_is_idle(engine: &Engine) {
        let mut last = engine.commits();
        let mut stable = 0;
        for _ in 0..1_000 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            let now = engine.commits();
            // Started, and then unchanged for 50ms.
            if now == last && engine.consumer_position(CONSUMER).unwrap().is_some() {
                stable += 1;
                if stable == 10 {
                    return;
                }
            } else {
                stable = 0;
                last = now;
            }
        }
        panic!("the worker never started, or never stopped writing");
    }

    /// Wait for the worker's recorded position to move past `from`, or give up.
    ///
    /// Polled rather than signalled because the thing under test is precisely
    /// that the worker writes without being asked to.
    async fn position_advances_past(engine: &Engine, from: Option<kimmy_core::ResumeToken>) {
        for _ in 0..1_000 {
            if let Some(now) = engine.consumer_position(CONSUMER).unwrap()
                && Some(now) != from
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("the worker never recorded a position past {from:?}");
    }

    /// [`position_advances_past`] with a time limit in place of its poll count;
    /// whether the position moved in time.
    async fn position_advances_past_for(
        engine: &Engine,
        from: Option<kimmy_core::ResumeToken>,
        limit: Duration,
    ) -> bool {
        let deadline = Instant::now() + limit;
        while Instant::now() < deadline {
            if let Some(now) = engine.consumer_position(CONSUMER).unwrap()
                && Some(now) != from
            {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        false
    }

    /// Wait for the worker's recorded position to reach exactly `stamp`, or
    /// give up. The way to know the worker has nothing left to write for a
    /// burst: its position covers the burst's last entry.
    async fn position_reaches(engine: &Engine, stamp: kimmy_core::Stamp) {
        for _ in 0..1_000 {
            if engine.consumer_position(CONSUMER).unwrap().map(|t| t.to_stamp()) == Some(stamp) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("the worker never recorded a position at {stamp:?}");
    }

    /// An engine with a collection that has no vector configuration and a
    /// worker running against it — so every entry the worker sees is an
    /// `Outcome::Skipped`, and the only commits it can add are position
    /// writes. Returned settled: the worker has recorded a position for
    /// whatever creating the collection produced, so a measurement taken
    /// after this covers the caller's writes and nothing else.
    async fn setup_skipping_worker()
    -> (Arc<Engine>, CollectionMeta, Option<kimmy_core::ResumeToken>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "plain").unwrap();

        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        tokio::spawn(async move { worker.run().await });

        worker_is_idle(&engine).await;
        let settled = engine.consumer_position(CONSUMER).unwrap();
        (engine, coll, settled, dir)
    }

    /// The daemon-versus-engine write gap, closed.
    ///
    /// A bare `Engine` spends one commit on an insert
    /// (`kimmy_storage::docs::tests::one_insert_is_one_commit`). A daemon runs
    /// this worker, which used to record its oplog position after **every**
    /// entry — including the ones it had nothing to do with — and each of
    /// those was its own write transaction and its own fsync. So an insert
    /// into a collection with no vector configuration cost two commits on a
    /// daemon and one at the engine, which was the write gap M10 task 7
    /// measured and could not explain; and on a cluster, where every member
    /// runs the worker over its own arrival index, it was one commit per
    /// replicated document on every member, on top of the one transaction
    /// ADR-119 had just reduced the sync batch to.
    ///
    /// The position is held now and written by deadline (ADR-125), so a
    /// burst of writes the worker skips costs the writes' own commits plus a
    /// small constant of position writes — one, unless the burst straddles
    /// a [`POSITION_WAIT`] boundary — and never one per write.
    ///
    /// Nothing caught the original because every other test in this file
    /// drives `process` directly and never `run`, and `process` is not where
    /// the position is recorded.
    #[tokio::test]
    async fn a_burst_of_writes_the_worker_skips_costs_one_position_write_not_one_each() {
        let (engine, coll, _settled, _dir) = setup_skipping_worker().await;

        let count = 50u64;
        let before = engine.commits();
        for n in 0..count {
            engine.insert(&coll, doc! { "n": n as i64 }).unwrap();
        }
        // Until the position covers the whole burst — not merely until it has
        // moved, and not a quiet window on the commit counter either: a
        // second held token can land after any fixed window on a loaded
        // machine, and the count below has to be the whole cost.
        position_reaches(&engine, last_entry(&engine).stamp).await;

        let added = engine.commits() - before;
        assert!(
            added <= count + 2,
            "{count} inserts the worker skips cost {added} commits; the worker may add a \
             position write or two, not one per insert"
        );
        assert!(
            added < 2 * count,
            "{count} inserts cost {added} commits — one per insert for the position, which \
             is the write gap this test exists to keep closed"
        );
        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap().map(|t| t.to_stamp()),
            Some(last_entry(&engine).stamp),
            "the one position write must cover the whole burst"
        );
    }

    /// While no collection has a vector configuration the worker decodes no entry of the log, and its
    /// recorded position still reaches the last one.
    #[tokio::test]
    async fn with_no_vector_configuration_the_worker_reads_no_entry() {
        let (engine, coll, _settled, _dir) = setup_skipping_worker().await;
        let read = kimmy_storage::watch::entry_reads::on_this_thread;
        let before = read();
        for batch in 0..20i64 {
            let docs = (0..50i64).map(|n| doc! { "_id": batch * 50 + n }).collect();
            engine.insert_many(&coll, docs).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        position_reaches(&engine, last_entry(&engine).stamp).await;
        assert_eq!(read() - before, 0, "entries decoded");
    }

    /// The other half of the trade: holding the position must not mean
    /// never writing it. A lone entry nothing follows still gets its
    /// position recorded, within about [`POSITION_WAIT`], so that a restart
    /// resumes from near the end of the log rather than replaying all of it
    /// — and so that retention, which collects what the position is behind,
    /// never finds the position stranded.
    #[tokio::test]
    async fn a_lone_skipped_entrys_position_is_recorded_within_the_position_wait() {
        let (engine, coll, settled, _dir) = setup_skipping_worker().await;

        // The deferral tick is raised far past the bound below, for this
        // thread only, so nothing but the position's own deadline can record
        // the position in time: not the tick, and there is no next write. The
        // bound is then a ceiling no loaded runner reaches, rather than a
        // measurement of how fast this one is.
        let tick = Duration::from_secs(120);
        let bound = Duration::from_secs(60);
        test_hooks::TICK.with(|t| t.set(Some(tick)));

        // Whatever the loop is already waiting on was computed before the
        // override; the insert below wakes it, and the wait it then takes is
        // computed again with the raised tick.
        let started = Instant::now();
        engine.insert(&coll, doc! { "n": 1i64 }).unwrap();
        let landed = position_advances_past_for(&engine, settled, bound).await;
        test_hooks::TICK.with(|t| t.set(None));
        let took = started.elapsed();

        assert!(
            landed,
            "a lone skipped entry's position had not landed after {took:?}; with the \
             {tick:?} deferral tick out of the way it should have been written on its own \
             schedule, within about {POSITION_WAIT:?}"
        );
        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap().map(|t| t.to_stamp()),
            Some(last_entry(&engine).stamp),
            "the recorded position must be the entry itself"
        );
    }

    /// The worker's progress, behind its row of `kimmy_task_progress_age_seconds`
    /// (ADR-187), is any of three things, and each is told apart here.
    ///
    /// A batch a backfill's scan stored: the scan runs before the loop, from
    /// the configuration entry, so nothing else can have moved it. A flush that committed: a batch of one chunk is full as it is pushed,
    /// so it goes out from the entry arm, before any timed wait has elapsed.
    /// Then an idle turn with nothing waiting, which is all a quiet node ever
    /// does: once the position has settled, the stored position standing
    /// still across the move says no flush made it.
    ///
    /// Real time rather than a paused clock: the batch deadline is read from
    /// the std clock, so a paused one never lets a batch go.
    #[tokio::test]
    async fn a_scanned_batch_a_committed_flush_and_an_idle_turn_are_each_progress() {
        // First, a scanned batch whose store fails is not progress: its
        // document is damaged while the provider has it, so the store's
        // re-read of it fails. A shadow collection that cannot be written
        // would otherwise read fresh for the whole scan.
        {
            let (engine, coll, mut worker, _dir) = setup_with_history(1).await;
            let fake = FakeProvider::new(4);
            let (e, c) = (Arc::clone(&engine), coll.clone());
            *fake.on_call.lock().unwrap() = Some(Box::new(move || {
                e.corrupt_document_for_test(&c, &kimmy_core::DocId::Int64(0));
            }));
            worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
            let counters = worker.counters();
            let _ = worker.process(&last_entry(&engine)).await;
            assert_eq!(fake.calls(), 1, "premise: the batch reached the provider");
            assert_eq!(counters.last_progress(), None, "a scanned batch whose store failed");
        }

        async fn waited(until: Duration, moved: impl Fn() -> bool) {
            let deadline = Instant::now() + until;
            while !moved() && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        let (engine, coll, mut worker, _dir) = setup_with_history(3).await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings {
            max_chunks: 1,
            max_wait: Duration::from_secs(60),
            ..Default::default()
        });
        let counters = worker.counters();

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: 3 });
        let scanned = counters.last_progress();
        assert!(scanned.is_some(), "each batch the scan stored");

        position_at_latest(&engine);
        engine.insert(&coll, doc! { "_id": 99i64, "title": "progress" }).unwrap();
        tokio::spawn(async move { worker.run().await });
        // Inside `POSITION_WAIT`, the shortest timed wait the loop takes: a
        // timed turn after it counts as idle, and a wider bound lets that turn
        // stand in for a flush that recorded nothing.
        waited(POSITION_WAIT / 2, || counters.last_progress() != scanned).await;
        assert!(counters.last_progress() > scanned, "the flush that stored the batch");

        // Let anything held go out, then only an idle turn can move it.
        tokio::time::sleep(POSITION_WAIT * 2).await;
        let settled = counters.last_progress();
        let position = engine.consumer_position(CONSUMER).unwrap();
        waited(DEFERRAL_TICK * 2, || counters.last_progress() != settled).await;
        assert!(counters.last_progress() > settled, "an idle turn with nothing waiting");
        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap(),
            position,
            "premise: no flush moved it, so the idle turn did"
        );
    }

    /// A held position must not delay embedding. The deadline the worker
    /// waits on is the *earlier* of the batch wait and the position wait; if
    /// it were the later, an embeddable document arriving behind a burst of
    /// skipped entries would wait out the position's second instead of the
    /// batch's `max_wait`.
    #[tokio::test]
    async fn a_burst_of_skipped_entries_does_not_delay_the_embeddable_document_behind_it() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let plain = engine.create_collection("app", "plain").unwrap();
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings {
            max_wait: std::time::Duration::from_millis(50),
            ..Default::default()
        });
        position_at_latest(&engine);
        // The position wait is raised far past the bound below, so only the
        // batch wait can explain the document landing in time.
        test_hooks::POSITION.with(|t| t.set(Some(Duration::from_secs(120))));
        tokio::spawn(async move { worker.run().await });

        // The burst: entries the worker holds a position for and nothing else.
        for n in 0..20 {
            engine.insert(&plain, doc! { "n": n as i64 }).unwrap();
        }
        // Then one document that needs a provider call.
        let started = Instant::now();
        engine.insert(&coll, doc! { "_id": 0i64, "title": "behind the burst" }).unwrap();
        vectors_land(&engine, 1).await;
        let took = started.elapsed();
        test_hooks::POSITION.with(|t| t.set(None));

        assert!(
            took < Duration::from_secs(60),
            "the document behind the burst waited {took:?} for its vectors; the batch wait \
             should have sent it long before the held position's 120s"
        );
        assert_eq!(fake.sizes(), vec![1]);
    }

    /// The bound holds *during* a backlog, not only once the stream goes
    /// quiet. `ChangeStream::next` returns without waiting while the arrival
    /// index has entries queued, so the timed wait in `drive` never elapses
    /// during a drain; the deadline has to be checked per entry as well, or
    /// a held position waits for the whole drain — and a member coming back
    /// to a long backlog would checkpoint nothing until it had caught up,
    /// which is exactly the restart-replay window `POSITION_WAIT` bounds.
    ///
    /// The drain is slowed deterministically rather than by volume: the
    /// owner check, which the worker asks once per embeddable entry, sleeps
    /// on the calling thread and answers "not mine", so every entry is a
    /// deferral the worker holds a position for and the backlog takes
    /// several `POSITION_WAIT`s to cross. A second runtime thread keeps the
    /// poll below running while the worker's thread sleeps.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_held_position_is_checkpointed_during_a_long_drain_not_only_after_it() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let count = 600usize;
        let docs =
            (0..count).map(|i| doc! { "_id": i as i64, "title": format!("doc {i}") }).collect();
        engine.insert_many(&coll, docs).unwrap();
        let last = last_entry(&engine).stamp;

        let handled = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counting = Arc::clone(&handled);
        worker.set_owner_check(Box::new(move |_| {
            std::thread::sleep(Duration::from_millis(5));
            counting.fetch_add(1, Ordering::SeqCst);
            false
        }));
        tokio::spawn(async move { worker.run().await });

        // Every distinct position recorded while the drain was still in
        // progress. The position is read *before* the count, so a position
        // paired with an incomplete count was recorded before the last entry
        // was handled.
        let mut during: Vec<kimmy_core::ResumeToken> = Vec::new();
        let mut drained = 0;
        for _ in 0..4_000 {
            let position = engine.consumer_position(CONSUMER).unwrap();
            drained = handled.load(Ordering::SeqCst);
            if drained >= count {
                break;
            }
            if let Some(position) = position
                && during.last() != Some(&position)
            {
                during.push(position);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(drained >= count, "the drain never completed: {drained} of {count} handled");

        assert!(
            during.len() >= 2,
            "a backlog that took about {:?} to drain saw {} position checkpoints while it was \
             draining; one is due every {POSITION_WAIT:?} whether or not the stream goes quiet",
            Duration::from_millis(5 * count as u64),
            during.len()
        );
        for position in &during {
            assert!(
                position.to_stamp() < last,
                "a position recorded mid-drain must trail the backlog, not lead it"
            );
        }

        // Leave with the worker parked on its wake-up channel, not mid-poll:
        // a runtime torn down under a task that is still polling — this one
        // sleeps inside the owner check — trips tokio's own shutdown
        // assertion on the next timer it touches, which would be noise on
        // top of whatever this test had to say.
        position_reaches(&engine, last).await;
    }

    /// The pure form of the rule above, with no clock to wait on.
    /// A stored position that is not a token of the current form is a named refusal; one that
    /// is, and none at all, pass through; any other storage error is not renamed.
    #[test]
    fn a_stored_position_of_another_form_is_refused_by_name() {
        let refused = named_position(Err(kimmy_storage::StorageError::Core(
            kimmy_core::Error::MalformedResumeToken,
        )))
        .unwrap_err();
        assert!(matches!(refused, VectorError::StoredPositionUnusable { .. }), "{refused}");
        let text = refused.to_string();
        assert!(text.contains(&kimmy_core::Stamp::KEY_LEN.to_string()), "{text}");
        assert!(text.contains(CONSUMER), "{text}");

        assert!(named_position(Ok(None)).unwrap().is_none());
        let token = kimmy_core::ResumeToken::new(
            Hlc::new(5, 0),
            kimmy_core::Origin::new(
                kimmy_core::NodeId::from_bytes([3; 16]),
                kimmy_core::Epoch::ZERO,
            ),
        );
        assert_eq!(named_position(Ok(Some(token.clone()))).unwrap(), Some(token));
        let other = named_position(Err(kimmy_storage::StorageError::Corrupt("x".into())));
        assert!(matches!(other, Err(VectorError::Storage(_))));
    }

    /// The single-stamp form of a position is 44 bytes, and `decode` refuses the
    /// 26-byte form from before epochs.
    #[test]
    fn the_single_stamp_form_of_a_position_is_44_bytes() {
        let token = kimmy_core::ResumeToken::new(
            Hlc::new(5, 0),
            kimmy_core::Origin::new(
                kimmy_core::NodeId::from_bytes([3; 16]),
                kimmy_core::Epoch::ZERO,
            ),
        );
        // 44 bytes are 59 base64url characters; 26 bytes are 35, 45 bytes are 60.
        assert_eq!(kimmy_core::Stamp::KEY_LEN, 44);
        assert_eq!(token.encode().len(), 59);
        assert_eq!(kimmy_core::ResumeToken::decode(&token.encode()).unwrap(), token);
        assert!(kimmy_core::ResumeToken::decode(&"A".repeat(35)).is_err());
        assert!(kimmy_core::ResumeToken::decode(&"A".repeat(60)).is_err());
    }

    #[test]
    fn the_deadline_is_the_earlier_of_the_batch_wait_and_the_position_wait() {
        let wait = Duration::from_millis(100);
        let now = Instant::now();
        let node = kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);
        let token = kimmy_core::ResumeToken::new(Hlc::new(1, 1), node);

        let mut pending = Pending::default();
        assert_eq!(pending.deadline(wait), None, "nothing waiting, nothing due");

        pending.hold(token, now);
        assert_eq!(pending.deadline(wait), Some(now + POSITION_WAIT), "a held position alone");

        // A batch opened later than the position was first held is still
        // due sooner: `max_wait` is shorter than `POSITION_WAIT`.
        pending.opened = Some(now + Duration::from_millis(500));
        assert_eq!(pending.deadline(wait), Some(now + Duration::from_millis(600)));

        // A position held almost a second ago is due before a batch just
        // opened; it goes out first and the flush takes the batch with it.
        pending.opened = Some(now + POSITION_WAIT - Duration::from_millis(10));
        assert_eq!(pending.deadline(wait), Some(now + POSITION_WAIT));

        // Holding a newer token does not restart the clock.
        pending.hold(kimmy_core::ResumeToken::new(Hlc::new(2, 1), node), now + POSITION_WAIT);
        assert_eq!(pending.held_since, Some(now));
    }

    /// `count` documents written and prepared into one batch, with the
    /// position that covers them held beside it — what `drive` hands to
    /// `flush` when a batch fills or its wait elapses, built by hand so the
    /// commit count is measured across exactly one flush.
    fn a_batch_of(
        engine: &Engine,
        worker: &EmbeddingWorker,
        coll: &CollectionMeta,
        titles: &[&str],
    ) -> (Pending, kimmy_core::ResumeToken) {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let config = coll.vector.clone().unwrap();
        let mut pending = Pending::default();
        let now = Instant::now();
        for (i, title) in titles.iter().enumerate() {
            let id = engine.insert(coll, doc! { "_id": i as i64, "title": *title }).unwrap();
            let job = worker
                .prepare_one(
                    coll,
                    &shadow,
                    &config,
                    &id,
                    Judgement {
                        fingerprint: config.fingerprint(),
                        unstamped: Unstamped::ByVersion,
                        handed_over: false,
                    },
                )
                .unwrap()
                .expect("a fresh document has a job");
            let item = Item {
                collection: coll.clone(),
                shadow: shadow.clone(),
                config: config.clone(),
                job,
            };
            assert!(!pending.push(item, now, &worker.batching), "the batch is not full");
        }
        let latest = last_entry(engine);
        let token = kimmy_core::ResumeToken::new(latest.stamp.hlc, latest.stamp.origin());
        pending.hold(token.clone(), now);
        (pending, token)
    }

    /// The ADR-119 test rule applied to the worker's store (ADR-149): a
    /// provider batch of K documents plus the position that covers them is
    /// one commit, where it was K commits for the documents — each its own
    /// `put_vectors` — and one more for the position. The counters still
    /// read K documents: they count what was written, not the commits.
    #[tokio::test]
    async fn a_provider_batch_is_one_commit_with_its_position() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let titles = ["alpha", "beta", "gamma", "delta", "epsilon"];
        let (mut pending, token) = a_batch_of(&engine, &worker, &coll, &titles);
        let generation = engine.vector_generation(shadow.id);

        let commits = engine.commits();
        worker.flush(&mut pending).await.unwrap();
        assert_eq!(
            engine.commits() - commits,
            1,
            "{} documents and their position must be one commit, not {} plus one",
            titles.len(),
            titles.len()
        );
        assert_eq!(fake.calls(), 1, "one provider call for the batch");
        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap(),
            Some(token),
            "the position landed in the batch's commit"
        );
        for i in 0..titles.len() {
            let source = kimmy_core::DocId::Int64(i as i64);
            assert_eq!(engine.get_vectors(&shadow, &source).unwrap().len(), 1, "{source} landed");
        }
        assert_eq!(worker.counters.documents_embedded.load(Ordering::Relaxed), titles.len() as u64);
        assert_eq!(worker.counters.chunks_embedded.load(Ordering::Relaxed), titles.len() as u64);
        assert_eq!(engine.vector_generation(shadow.id), generation + 1, "bumped once, after");
        assert!(pending.token.is_none() && pending.held_since.is_none(), "nothing left held");
    }

    /// A batch is stored whole or not at all. A failure on the second
    /// document — a unique index on the shadow that its chunk collides
    /// with — leaves the first document's chunks unstored too, the position
    /// where it was, and the commit counter where it was: the position
    /// must not advance past work that did not land, and a failed flush
    /// commits nothing. The token is still held, with its deadline, for the
    /// next flush.
    #[tokio::test]
    async fn a_storage_failure_mid_batch_advances_neither_the_vectors_nor_the_position() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let text = kimmy_storage::IndexField { path: "text".into(), descending: false };
        engine.create_index("app", &shadow.name, vec![text], true, None).unwrap();
        // A committed chunk whose text the second document's chunk repeats.
        engine.insert(&coll, doc! { "_id": "taken", "title": "same" }).unwrap();
        assert!(matches!(
            worker.process(&last_entry(&engine)).await.unwrap(),
            Outcome::Embedded { .. }
        ));
        position_at_latest(&engine);
        let before = engine.consumer_position(CONSUMER).unwrap();

        let (mut pending, token) = a_batch_of(&engine, &worker, &coll, &["alpha", "same", "beta"]);
        assert_ne!(Some(token.clone()), before);
        let held_since = pending.held_since;
        let documents = worker.counters.documents_embedded.load(Ordering::Relaxed);
        let calls = fake.calls();

        let commits = engine.commits();
        worker.flush(&mut pending).await.unwrap();
        assert_eq!(fake.calls() - calls, 1, "the provider answered; storage is what failed");
        assert_eq!(engine.commits(), commits, "a failed flush commits nothing");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), before, "the position stayed");
        for i in 0..3i64 {
            let source = kimmy_core::DocId::Int64(i);
            assert!(
                engine.get_vectors(&shadow, &source).unwrap().is_empty(),
                "no chunk of the batch may land when one document of it cannot: {source}"
            );
        }
        assert_eq!(worker.counters.documents_embedded.load(Ordering::Relaxed), documents);
        assert_eq!(pending.token, Some(token), "the position is held for the next flush");
        assert_eq!(pending.held_since, held_since, "with its deadline untouched");
        assert!(pending.batches.is_empty(), "the batch itself is spent");
    }

    /// ADR-125's other shape, unchanged: a held position with nothing to
    /// embed is one commit of its own.
    #[tokio::test]
    async fn a_held_position_with_no_batch_is_still_one_commit() {
        let (engine, _coll, mut worker, _dir) = setup().await;
        let token = kimmy_core::ResumeToken::new(Hlc::new(42, 1), engine.origin());
        let mut pending = Pending::default();
        pending.hold(token.clone(), Instant::now());

        let commits = engine.commits();
        worker.flush(&mut pending).await.unwrap();
        assert_eq!(engine.commits() - commits, 1, "one position write, and nothing else");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), Some(token));
        assert!(pending.token.is_none() && pending.held_since.is_none());
    }

    // -----------------------------------------------------------------------
    // Backfill: a ConfigureVectors entry is the reindex trigger
    // -----------------------------------------------------------------------

    /// A collection with documents written *before* embedding was configured —
    /// the situation the streaming path structurally cannot backfill, because
    /// a worker whose position has ever advanced is past those entries.
    async fn setup_with_history(
        count: usize,
    ) -> (Arc<Engine>, CollectionMeta, EmbeddingWorker, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "docs").unwrap();
        for i in 0..count {
            engine.insert(&coll, doc! { "_id": i as i64, "title": format!("doc {i}") }).unwrap();
        }
        engine.configure_vectors("app", "docs", config(&["title", "body"])).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        worker.set_provider(coll.id.0, FakeProvider::new(4));
        (engine, coll, worker, dir)
    }

    #[tokio::test]
    async fn enabling_embedding_backfills_documents_that_predate_it() {
        // The gap this closes: before the ConfigureVectors entry became a
        // trigger, these three documents were never embedded at all — the
        // "backfill" M2 recorded was the worker's first-ever run from zero,
        // which a long-lived worker never repeats.
        let (engine, coll, mut worker, _dir) = setup_with_history(3).await;

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: 3 });

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for i in 0..3i64 {
            let vectors = engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(i)).unwrap();
            assert_eq!(vectors.len(), 1, "document {i} must be embedded");
        }
        let _ = coll;
    }

    /// The worker is running, and has been shown entries of the collection, when embedding is turned
    /// on: the documents it passed over are embedded by the change's own scan, and the ones written
    /// after it as they arrive. Then the collection is dropped and made again with no
    /// configuration, whose entries concern it no more, and configured again.
    #[tokio::test]
    async fn embedding_turned_on_in_the_middle_of_a_stream_misses_no_document() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "docs").unwrap();
        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let running = tokio::spawn(async move { worker.run().await });

        let insert = |coll: &CollectionMeta, ids: std::ops::Range<i64>| {
            for i in ids {
                engine.insert(coll, doc! { "_id": i, "title": format!("doc {i}") }).unwrap();
            }
        };
        let embedded = |ids: std::ops::Range<i64>| {
            let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
            ids.filter(|i| {
                !engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(*i)).unwrap().is_empty()
            })
            .count()
        };
        let all_embedded = async |ids: std::ops::Range<i64>| {
            let expected = usize::try_from(ids.end - ids.start).unwrap();
            for _ in 0..1_000 {
                if embedded(ids.clone()) == expected {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("{} of {expected} documents embedded", embedded(ids));
        };

        insert(&coll, 0..5);
        worker_is_idle(&engine).await;
        assert_eq!(fake.calls(), 0, "premise: passed over, with nothing configured");

        // Written on both sides of the change with the worker reading all the while.
        insert(&coll, 5..10);
        engine.configure_vectors("app", "docs", config(&["title"])).unwrap();
        insert(&coll, 10..15);
        all_embedded(0..15).await;
        // And once the scan is over, which could have covered those: each by its own entry.
        worker_is_idle(&engine).await;
        insert(&coll, 15..20);
        all_embedded(15..20).await;

        engine.drop_collection("app", "docs").unwrap();
        // The rows of the life before are the purger's to remove before the name is free (ADR-189).
        engine.finish_purges_now().unwrap();
        let again = engine.create_collection("app", "docs").unwrap();
        assert_eq!(again.id, coll.id, "premise: the same id");
        worker_is_idle(&engine).await;
        let calls = fake.calls();
        insert(&again, 100..105);
        worker_is_idle(&engine).await;
        assert_eq!(fake.calls(), calls, "the new life has no configuration");
        engine.configure_vectors("app", "docs", config(&["title"])).unwrap();
        insert(&again, 105..110);
        all_embedded(100..110).await;
        worker_is_idle(&engine).await;
        insert(&again, 110..115);
        all_embedded(110..115).await;
        running.abort();
    }

    /// Wait until every document of `ids` has a vector on `engine`.
    async fn every_one_is_embedded(engine: &Engine, ids: std::ops::Range<i64>) {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let has = |i: &i64| {
            !engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(*i)).unwrap().is_empty()
        };
        for _ in 0..1_000 {
            if ids.clone().all(|i| has(&i)) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let missing: Vec<i64> = ids.filter(|i| !has(i)).collect();
        panic!("no vector for {missing:?}");
    }

    /// The configuration is made on another member, and comes here in the middle of its writes: the worker of this one
    /// has passed over the documents that came before it, and embeds them all the same.
    #[tokio::test]
    async fn embedding_turned_on_by_a_peer_misses_no_document() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let [peer, here] =
            [0, 1].map(|i| Arc::new(Engine::open(&dirs[i].path().join("kimmy.redb")).unwrap()));
        let coll = peer.create_collection("app", "docs").unwrap();
        let insert = |ids: std::ops::Range<i64>| {
            for i in ids {
                peer.insert(&coll, doc! { "_id": i, "title": format!("doc {i}") }).unwrap();
            }
        };
        let take_everything = || {
            let all = kimmy_storage::WalkScope::Background;
            let entries = peer.entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, all).unwrap();
            let outcome = here.apply_batch(&entries.entries).unwrap();
            assert!(!outcome.stopped(), "premise: all of it is taken: {outcome:?}");
        };
        let mut worker = EmbeddingWorker::new(Arc::clone(&here));
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let running = tokio::spawn(async move { worker.run().await });

        insert(0..5);
        take_everything();
        worker_is_idle(&here).await;
        assert_eq!(fake.calls(), 0, "premise: passed over, with nothing configured");

        insert(5..10);
        peer.configure_vectors("app", "docs", config(&["title"])).unwrap();
        insert(10..15);
        take_everything();
        every_one_is_embedded(&here, 0..15).await;
        // And once the scan is over, by their own entries.
        worker_is_idle(&here).await;
        insert(15..20);
        take_everything();
        every_one_is_embedded(&here, 15..20).await;
        running.abort();
    }

    /// The worker was stopped with the store when embedding was turned on, between writes: started again, it reads from
    /// where it was, which is behind all of them, with a configuration that stands from the first entry it meets.
    #[tokio::test]
    async fn embedding_turned_on_while_the_worker_is_behind_misses_no_document() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let insert = |engine: &Engine, ids: std::ops::Range<i64>| {
            let coll = engine.get_collection("app", "docs").unwrap();
            for i in ids {
                engine.insert(&coll, doc! { "_id": i, "title": format!("doc {i}") }).unwrap();
            }
        };
        let start = |engine: &Arc<Engine>| {
            let mut worker = EmbeddingWorker::new(Arc::clone(engine));
            let fake = FakeProvider::new(4);
            let coll = engine.get_collection("app", "docs").unwrap();
            worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
            (tokio::spawn(async move { worker.run().await }), fake)
        };
        {
            let engine = Arc::new(Engine::open(&path).unwrap());
            engine.create_collection("app", "docs").unwrap();
            let (running, fake) = start(&engine);
            insert(&engine, 0..5);
            worker_is_idle(&engine).await;
            assert_eq!(fake.calls(), 0, "premise: passed over, with nothing configured");
            running.abort();
            assert!(running.await.unwrap_err().is_cancelled(), "premise: the worker is stopped");
            insert(&engine, 5..10);
            engine.configure_vectors("app", "docs", config(&["title"])).unwrap();
            insert(&engine, 10..15);
        }
        let engine = Arc::new(Engine::open(&path).unwrap());
        let (running, _fake) = start(&engine);
        every_one_is_embedded(&engine, 0..15).await;
        running.abort();
    }

    /// An entry of a collection with no vector configuration, or of one dropped since, is passed over with no
    /// row of the catalogue read, whatever the number of collections; one that concerns the worker
    /// costs one row to place.
    #[tokio::test]
    async fn an_entry_that_is_not_the_workers_reads_no_collection() {
        let (engine, coll, mut worker, _dir) = setup().await;
        for i in 0..50 {
            engine.create_collection("app", &format!("c{i:03}")).unwrap();
        }
        let plain = engine.create_collection("app", "plain").unwrap();
        let gone = engine.create_collection("app", "gone").unwrap();
        let entry_of = |coll: &CollectionMeta| {
            engine.insert(coll, doc! { "_id": 1i64, "title": "t" }).unwrap();
            last_entry(&engine)
        };
        let (of_plain, of_gone, of_configured) =
            (entry_of(&plain), entry_of(&gone), entry_of(&coll));
        engine.drop_collection("app", "gone").unwrap();
        let read = kimmy_storage::collection_names::row_reads::on_this_thread;
        for (entry, rows) in [(&of_plain, 0), (&of_gone, 0), (&of_configured, 1)] {
            let before = read();
            let outcome = worker.process(entry).await.unwrap();
            assert_eq!(read() - before, rows, "{outcome:?}");
            assert_eq!(outcome == Outcome::Skipped, rows == 0, "{outcome:?}");
        }
    }

    #[test]
    fn a_changed_configuration_changes_its_fingerprint() {
        // The whole backfill decision is "does the stored fingerprint match
        // the live configuration". A hash that collapsed — mixing bytes with
        // `|` rather than `^` saturates towards all-ones — would answer "yes"
        // for configurations that differ, and a reconfigured collection would
        // never be re-embedded.
        let base = VectorConfig {
            fields: vec!["title".into()],
            provider: ProviderConfig::Byo {},
            dim: 4,
            metric: Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: ChunkConfig::default(),
        };

        let mut wider = base.clone();
        wider.dim = 8;
        let mut other_field = base.clone();
        other_field.fields = vec!["body".into()];
        let mut both_fields = base.clone();
        both_fields.fields = vec!["title".into(), "body".into()];
        let mut other_metric = base.clone();
        other_metric.metric = Metric::Dot;

        let all = [&base, &wider, &other_field, &both_fields, &other_metric];
        let prints: std::collections::BTreeSet<u64> = all.iter().map(|c| c.fingerprint()).collect();
        assert_eq!(prints.len(), all.len(), "each configuration must fingerprint differently");

        // ...and the same configuration must fingerprint the same, or every
        // replay would look like a change and re-embed the collection.
        assert_eq!(base.fingerprint(), base.clone().fingerprint());
    }

    #[tokio::test]
    async fn a_permanent_failure_skips_a_document_instead_of_retrying_it_forever() {
        // The backfill retries per document, exactly as the streaming path
        // does — which means it inherits the classification, and gets it wrong
        // in the worst way if the classification says everything is worth
        // another go: the loop never exits and the whole scan stalls on one
        // document. Nothing exercised this path, because the fake provider
        // could only fail *retryably*.
        let (engine, _coll, mut worker, _dir) = setup_with_history(3).await;
        let fake = FakeProvider::new(4);
        fake.permanent.store(true, std::sync::atomic::Ordering::SeqCst);
        let coll = engine.get_collection("app", "docs").unwrap();
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        // A deadline rather than a bare await: the failure this guards against
        // is a hang, and a hung test that never finishes reports nothing.
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            worker.process(&last_entry(&engine)),
        )
        .await
        .expect("a permanent failure must not retry forever")
        .unwrap();

        assert_eq!(outcome, Outcome::Backfilled { embedded: 0 }, "nothing could be embedded");
        // The three documents go out as one batch; when that fails
        // permanently each is tried alone, once, to find the one at fault —
        // here all of them — and then skipped.
        assert_eq!(fake.sizes(), vec![3, 1, 1, 1], "one batch, then each document once");
    }

    // -----------------------------------------------------------------------
    // Batching: one provider call carries many documents (ADR-095)
    // -----------------------------------------------------------------------

    /// A collection whose documents are one short chunk each — the case
    /// batching exists for — with a fake provider that records call sizes.
    async fn setup_with_short_documents(
        count: usize,
    ) -> (Arc<Engine>, CollectionMeta, EmbeddingWorker, Arc<FakeProvider>, tempfile::TempDir) {
        let (engine, coll, mut worker, dir) = setup_with_history(count).await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        (engine, coll, worker, fake, dir)
    }

    fn total_chunks(engine: &Engine, count: usize) -> usize {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        (0..count)
            .map(|i| {
                engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(i as i64)).unwrap().len()
            })
            .sum()
    }

    #[tokio::test]
    async fn a_backfill_of_short_documents_makes_far_fewer_calls_than_documents() {
        // Before this, 100 one-chunk documents were 100 provider calls, each
        // paying a whole round trip for one input. Measured against a CPU
        // llama.cpp server: 32 calls of one input took 394 ms, one call of
        // 32 took 18 ms.
        let count = 100;
        let (engine, _coll, mut worker, fake, _dir) = setup_with_short_documents(count).await;

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: count });

        let max = BatchSettings::default().max_chunks;
        assert!(
            fake.calls() <= count.div_ceil(max) + 1,
            "{} documents took {} provider calls",
            count,
            fake.calls()
        );
        assert!(fake.sizes().iter().all(|&n| n <= max), "{:?}", fake.sizes());
        assert_eq!(fake.sizes().iter().sum::<usize>(), count, "every document went exactly once");
        assert_eq!(total_chunks(&engine, count), count);

        // The counters count documents and chunks, never calls.
        let counters = worker.counters();
        assert_eq!(counters.documents_embedded.load(Ordering::SeqCst), count as u64);
        assert_eq!(counters.chunks_embedded.load(Ordering::SeqCst), count as u64);
    }

    #[tokio::test]
    async fn multi_chunk_documents_keep_their_chunks_in_one_call_and_count_as_chunks() {
        // Each document is several chunks; the counters must say so, and no
        // document may be split across two calls, because the storage write
        // behind it replaces the document's chunks as one.
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "docs").unwrap();
        let count = 10;
        // 50 characters at max_chars 20 / overlap 5 is four chunks.
        let chunks_each = config(&["body"]).chunk.split(&"x".repeat(50)).len();
        assert!(chunks_each > 1);
        for i in 0..count {
            engine.insert(&coll, doc! { "_id": i as i64, "body": "x".repeat(50) }).unwrap();
        }
        engine.configure_vectors("app", "docs", config(&["body"])).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings { max_chunks: 10, ..Default::default() });

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: count });

        // Ten chunks per call and several per document: as many whole
        // documents as fit, never a partial one, so every call is a multiple
        // of the per-document chunk count.
        assert!(fake.sizes().iter().all(|&n| n % chunks_each == 0), "{:?}", fake.sizes());
        assert!(fake.sizes().iter().all(|&n| n <= 10), "{:?}", fake.sizes());
        assert_eq!(fake.calls(), count.div_ceil(10 / chunks_each));

        let counters = worker.counters();
        assert_eq!(counters.documents_embedded.load(Ordering::SeqCst), count as u64);
        assert_eq!(counters.chunks_embedded.load(Ordering::SeqCst), (count * chunks_each) as u64);
    }

    #[tokio::test]
    async fn the_token_bound_splits_a_batch_of_large_chunks_at_a_small_count() {
        // Every document here is one 20-character chunk, ten estimated tokens
        // at two bytes per token. With room for 25 tokens a call takes two;
        // with room for 5 a single document already exceeds the bound and
        // goes alone — never split, because its storage write cannot be.
        let count = 6;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "docs").unwrap();
        for i in 0..count {
            engine
                .insert(&coll, doc! { "_id": i as i64, "title": "abcdefghijklmnopqrst" })
                .unwrap();
        }
        engine.configure_vectors("app", "docs", config(&["title"])).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let entry = last_entry(&engine);
        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        worker.set_batching(BatchSettings { max_chunks: 32, max_tokens: 25, ..Default::default() });
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: count });
        assert_eq!(fake.sizes(), vec![2, 2, 2], "25 tokens is room for two ten-token chunks");

        // Reconfigure so the scan is forced, then bound below one document.
        let mut tighter = config(&["title"]);
        tighter.chunk.overlap = 4;
        engine.configure_vectors("app", "docs", tighter).unwrap();
        let entry = last_entry(&engine);
        fake.sizes.lock().unwrap().clear();
        worker.set_batching(BatchSettings { max_chunks: 32, max_tokens: 5, ..Default::default() });
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: count });
        assert_eq!(fake.sizes(), vec![1; count], "a document over the bound goes alone");
    }

    #[tokio::test]
    async fn a_permanently_failing_document_does_not_poison_its_batch() {
        // A provider refuses one input in a batch of five — an oversized
        // chunk, say — with a 400 that names nothing. The batch fails once;
        // each document is then sent alone, the four good ones land, and the
        // bad one is skipped after exactly one attempt of its own.
        let count = 5;
        let (engine, _coll, mut worker, fake, _dir) = setup_with_short_documents(count).await;
        *fake.poison.lock().unwrap() = Some("doc 2".into());

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            worker.process(&last_entry(&engine)),
        )
        .await
        .expect("a permanent failure must not retry forever")
        .unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: count - 1 });

        assert_eq!(fake.sizes(), vec![5, 1, 1, 1, 1, 1], "the batch once, then each alone once");
        let attempts = fake.inputs.lock().unwrap().iter().filter(|t| t.contains("doc 2")).count();
        assert_eq!(attempts, 2, "the bad document: once in the batch, once alone, never again");

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for i in 0..count as i64 {
            let vectors = engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(i)).unwrap();
            assert_eq!(vectors.len(), usize::from(i != 2), "document {i}");
        }
        let counters = worker.counters();
        assert_eq!(counters.documents_embedded.load(Ordering::SeqCst), count as u64 - 1);
        assert_eq!(counters.failures.load(Ordering::SeqCst), 2, "the batch and the lone retry");
    }

    /// Park the worker's recorded position on the newest entry, so a worker
    /// started afterwards streams only what is written from here on — and
    /// finds it all already on disk, back to back, as a backlog is.
    fn position_at_latest(engine: &Engine) {
        let latest = last_entry(engine);
        let token = kimmy_core::ResumeToken::new(latest.stamp.hlc, latest.stamp.origin());
        engine.put_consumer_position(CONSUMER, token.clone()).unwrap();
    }

    /// Wait until `count` documents have vectors, or give up.
    async fn vectors_land(engine: &Engine, count: usize) {
        for _ in 0..2_000 {
            if total_chunks(engine, count) >= count {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        panic!("only {} of {count} documents were embedded", total_chunks(engine, count));
    }

    #[tokio::test]
    async fn a_streaming_backlog_is_embedded_in_batches_and_the_position_trails_it() {
        // The live-ingest shape: writes already on disk when the worker
        // reaches them. Consecutive entries fill a batch without waiting,
        // the remainder goes when the timer runs out, and the position is
        // recorded only once everything before it has landed.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        position_at_latest(&engine);

        let count = 50;
        for i in 0..count {
            engine.insert(&coll, doc! { "_id": i as i64, "title": format!("doc {i}") }).unwrap();
        }
        let entries: Vec<kimmy_core::OplogEntry> = engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.collection == coll.id && e.doc_id.is_some())
            .collect();
        assert_eq!(entries.len(), count);
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        tokio::spawn(async move { worker.run().await });

        // At every observation, an entry the recorded position has passed is
        // an entry whose vectors are on disk: the position is written after
        // the batch, never before it, so a crash replays rather than skips.
        let mut landed = 0;
        for _ in 0..2_000 {
            let position = engine.consumer_position(CONSUMER).unwrap().map(|t| t.to_stamp());
            for entry in &entries {
                if position.is_some_and(|p| entry.stamp <= p) {
                    let source = entry.doc_id.clone().unwrap();
                    assert!(
                        !engine.get_vectors(&shadow, &source).unwrap().is_empty(),
                        "the position passed {source} before its vectors were written"
                    );
                }
            }
            landed = total_chunks(&engine, count);
            if landed == count {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(landed, count, "every streamed document must be embedded");

        let max = BatchSettings::default().max_chunks;
        assert!(
            fake.calls() <= count.div_ceil(max) + 1,
            "{count} streamed documents took {} provider calls: {:?}",
            fake.calls(),
            fake.sizes()
        );
        assert_eq!(fake.sizes().iter().sum::<usize>(), count);
    }

    #[tokio::test]
    async fn a_lone_document_on_a_quiet_stream_is_embedded_within_the_batch_wait() {
        // The timer, not the size bound: one document arrives and nothing
        // follows it. It must go out after `max_wait`, not sit until the
        // five-second deferral tick or the next write.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings {
            max_wait: std::time::Duration::from_millis(50),
            ..Default::default()
        });
        position_at_latest(&engine);
        // The tick is raised far past the bound below, so only the batch
        // timer can explain the document landing in time.
        test_hooks::TICK.with(|t| t.set(Some(Duration::from_secs(120))));
        tokio::spawn(async move { worker.run().await });

        let started = Instant::now();
        engine.insert(&coll, doc! { "_id": 0i64, "title": "alone" }).unwrap();
        vectors_land(&engine, 1).await;
        let took = started.elapsed();
        test_hooks::TICK.with(|t| t.set(None));
        assert!(
            took < Duration::from_secs(60),
            "a lone document waited {took:?}; the batch timer should have sent it long before \
             the 120s tick"
        );
        assert_eq!(fake.sizes(), vec![1]);
    }

    #[tokio::test]
    async fn a_batch_holds_one_collection_only() {
        // Two vector-enabled collections written turn about. Each has its
        // own provider — model, prefix, endpoint — so a call can only carry
        // one collection's chunks; but the *other* collection's run must not
        // break the first one's batch either.
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.create_collection("app", "a").unwrap();
        engine.create_collection("app", "b").unwrap();
        engine.configure_vectors("app", "a", config(&["title"])).unwrap();
        engine.configure_vectors("app", "b", config(&["title"])).unwrap();
        let a = engine.get_collection("app", "a").unwrap();
        let b = engine.get_collection("app", "b").unwrap();
        let mut worker = EmbeddingWorker::new(Arc::clone(&engine));
        let fake_a = FakeProvider::new(4);
        let fake_b = FakeProvider::new(4);
        worker.set_provider(a.id.0, Arc::clone(&fake_a) as Arc<dyn EmbeddingProvider>);
        worker.set_provider(b.id.0, Arc::clone(&fake_b) as Arc<dyn EmbeddingProvider>);
        position_at_latest(&engine);

        let count = 20;
        for i in 0..count {
            engine.insert(&a, doc! { "_id": i as i64, "title": format!("a {i}") }).unwrap();
            engine.insert(&b, doc! { "_id": i as i64, "title": format!("b {i}") }).unwrap();
        }
        tokio::spawn(async move { worker.run().await });

        for coll in ["a", "b"] {
            let shadow = engine.vector_collection("app", coll).unwrap().unwrap();
            for _ in 0..2_000 {
                let n: usize = (0..count)
                    .map(|i| engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(i as i64)))
                    .map(|v| v.unwrap().len())
                    .sum();
                if n == count {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }

        for (fake, tag) in [(&fake_a, "a "), (&fake_b, "b ")] {
            assert!(fake.calls() <= 2, "{tag}took {} calls: {:?}", fake.calls(), fake.sizes());
            assert_eq!(fake.sizes().iter().sum::<usize>(), count);
            assert!(fake.inputs.lock().unwrap().iter().all(|t| t.starts_with(tag)));
        }
    }

    #[tokio::test]
    async fn a_batch_carries_only_the_latest_version_of_a_document() {
        // Two writes to one document before the batch goes out: embedding
        // the first would be a wasted input whose vectors the stamp check
        // discards. Only the second version is sent.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        position_at_latest(&engine);

        let id = engine.insert(&coll, doc! { "_id": 0i64, "title": "first" }).unwrap();
        engine.replace(&coll, &id, doc! { "title": "second" }, false).unwrap();
        tokio::spawn(async move { worker.run().await });
        vectors_land(&engine, 1).await;

        assert_eq!(fake.sizes(), vec![1]);
        assert_eq!(*fake.inputs.lock().unwrap(), vec!["second".to_string()]);
    }

    // Paused clock: the retry delay is five seconds of real time, and a test
    // that waits it out is a test nobody runs.
    #[tokio::test(start_paused = true)]
    async fn a_transient_failure_during_a_backfill_is_retried_rather_than_skipped() {
        // The other direction: a classification that called everything
        // permanent would drop a document on one blip, and the scan would
        // report success having silently embedded less than it walked.
        let (engine, _coll, mut worker, _dir) = setup_with_history(3).await;
        let fake = FakeProvider::new(4);
        fake.fail_times.store(2, std::sync::atomic::Ordering::SeqCst);
        let coll = engine.get_collection("app", "docs").unwrap();
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        // The scan stops at the failing batch and holds it; the worker's loop
        // makes the next attempts, which `retry_one_collection` is.
        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: 0 }, "cut short at the failure");
        let mut turns = 0;
        while worker.holding_work() {
            turns += 1;
            assert!(turns < 10, "the retries are bounded by the failures");
            tokio::time::sleep_until(worker.next_attempt().expect("an attempt is due")).await;
            worker.retry_one_collection().await.unwrap();
        }
        assert_eq!(
            worker.counters().documents_embedded.load(Ordering::SeqCst),
            3,
            "every document must land despite the transient failures"
        );
        assert_eq!(turns, 2, "one retry failed again and one went through");
    }

    #[tokio::test]
    async fn replaying_a_backfill_entry_redoes_nothing() {
        // The position is recorded after the scan, so a crash replays the
        // entry. Idempotency is the staleness check, per document.
        let (engine, _coll, mut worker, _dir) = setup_with_history(3).await;
        let entry = last_entry(&engine);

        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 3 });
        assert_eq!(
            worker.process(&entry).await.unwrap(),
            Outcome::Backfilled { embedded: 0 },
            "already-current vectors must not be re-embedded on replay"
        );
    }

    #[tokio::test]
    async fn reconfiguring_re_embeds_every_document() {
        // The reindex operation itself: same collection, new configuration —
        // here a changed field set, standing in for a changed model. Every
        // document's vectors must be rebuilt from the documents, not from
        // whatever the oplog still retains.
        let (engine, coll, mut worker, _dir) = setup_with_history(2).await;
        worker.process(&last_entry(&engine)).await.unwrap();

        // Reconfigure to embed a different field; doc texts change meaning.
        for i in 0..2i64 {
            engine
                .replace(
                    &coll,
                    &kimmy_core::DocId::Int64(i),
                    doc! { "title": format!("doc {i}"), "body": format!("body {i}") },
                    false,
                )
                .unwrap();
        }
        // Process the replaces so vectors are current for the old config.
        let entries = engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap();
        for entry in &entries {
            worker.process(entry).await.unwrap();
        }

        engine.configure_vectors("app", "docs", config(&["body"])).unwrap();
        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: 2 });

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let text = &engine.get_vectors(&shadow, &kimmy_core::DocId::Int64(0)).unwrap()[0].text;
        assert!(text.contains("body 0"), "must be embedded under the new fields: {text}");
        assert!(!text.contains("doc 0"), "the old field must be gone: {text}");
    }

    #[tokio::test]
    async fn disabling_and_byo_trigger_no_backfill() {
        let (engine, _coll, mut worker, _dir) = setup_with_history(1).await;

        engine.disable_vectors("app", "docs", false).unwrap();
        assert_eq!(
            worker.process(&last_entry(&engine)).await.unwrap(),
            Outcome::Skipped,
            "disabling has nothing to embed"
        );

        let byo = VectorConfig { provider: ProviderConfig::Byo {}, ..config(&["title"]) };
        engine.configure_vectors("app", "docs", byo).unwrap();
        assert_eq!(
            worker.process(&last_entry(&engine)).await.unwrap(),
            Outcome::Skipped,
            "byo vectors are the client's to supply; a backfill could only delete them"
        );
    }

    #[tokio::test]
    async fn a_reconfigured_collection_does_not_keep_its_old_provider() {
        // Found while building the backfill: the provider cache had no
        // eviction, so a collection reconfigured to a new model kept
        // embedding through the old provider forever. The cache now stores
        // the configuration each provider was built from and rebuilds on
        // mismatch — asserted here through the dimension, which is the one
        // externally visible property a provider owns.
        let (_engine, coll, mut worker, _dir) = setup_with_history(0).await;

        let first = worker.provider_for(coll.id.0, &config(&["title"])).unwrap();
        assert_eq!(first.dim(), 4, "the injected fake is trusted while config is unqueried");

        // A genuinely different configuration must evict even a cached entry
        // built from a real config. Build one from config A, then ask with
        // config B: the provider must be rebuilt, not reused.
        let mut real = EmbeddingWorker::new(Arc::clone(&_engine));
        // The test configuration points at localhost, which the default
        // policy refuses; this worker is an operator who listed it.
        real.set_policy(loopback_policy());
        let a = config(&["title"]);
        let built_a = real.provider_for(coll.id.0, &a).unwrap();
        let mut b = config(&["title"]);
        b.dim = 8;
        let built_b = real.provider_for(coll.id.0, &b).unwrap();
        assert_eq!(built_a.dim(), 4);
        assert_eq!(built_b.dim(), 8, "a changed configuration must rebuild the provider");
    }

    #[tokio::test]
    async fn a_stored_configuration_naming_a_node_secret_is_refused_by_the_worker() {
        // The layer replication reaches. A configuration written straight
        // into the engine — as a replicated `ConfigureVectors` entry is —
        // never passed this node's API, so the worker has to refuse it on
        // its own: no provider is built, the variable is never read, the
        // document is skipped rather than retried, and the refusal is a
        // permanent one for that configuration.
        let (engine, coll, mut worker, _dir) = setup().await;
        let mut stolen = config(&["title"]);
        stolen.provider = ProviderConfig::OpenAi {
            model: "m".into(),
            endpoint: Some("https://93.184.216.34".into()),
            api_key_env: "KIMMY_JWT_SECRET".into(),
            dimensions: None,
        };
        engine.configure_vectors("app", "docs", stolen.clone()).unwrap();
        // The injected fake is evicted by the changed configuration, so the
        // real builder — and the policy — decide.
        worker.providers.clear();

        let err = worker.provider_for(coll.id.0, &stolen).err().expect("refused");
        assert!(err.is_refused_by_policy(), "{err:?}");
        assert!(!err.is_retryable(), "a policy refusal must not stall the stream");
        assert!(err.to_string().contains("KIMMY_JWT_SECRET"), "{err}");
        assert!(worker.refused.contains_key(&coll.id.0), "remembered, so it is said once");

        // The same answer again, from memory rather than a second report.
        let again = worker.provider_for(coll.id.0, &stolen).err().expect("still refused");
        assert!(matches!(again, VectorError::PolicyRefused(_)), "{again:?}");

        // Through the stream: the entry fails with the refusal — which `run`
        // classifies as permanent and skips — and nothing was written to the
        // shadow collection.
        let coll = engine.get_collection("app", "docs").unwrap();
        let id = engine.insert(&coll, doc! { "_id": 1i64, "title": "hello" }).unwrap();
        let err = worker.process(&last_entry(&engine)).await.unwrap_err();
        assert!(err.is_refused_by_policy() && !err.is_retryable(), "{err:?}");
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &id).unwrap().is_empty());

        // Reconfiguring to something the policy admits forgets the refusal.
        let mut fixed = stolen.clone();
        fixed.provider =
            ProviderConfig::Ollama { model: "m".into(), endpoint: "http://localhost:1".into() };
        worker.set_policy(loopback_policy());
        worker.provider_for(coll.id.0, &fixed).expect("an admitted configuration builds");
        assert!(!worker.refused.contains_key(&coll.id.0));
    }

    /// A lookup that does not answer until it is released: it holds every
    /// thread that calls it, as a resolver that does not answer holds
    /// `getaddrinfo`'s caller. Each caller is released at the latest after
    /// [`HUNG_FOR`], all at once, so that a test of broken code fails rather
    /// than hangs.
    pub(crate) struct HungLookup {
        entered: std::sync::atomic::AtomicBool,
        held: std::sync::atomic::AtomicBool,
        released: std::sync::Mutex<bool>,
        wake: std::sync::Condvar,
    }

    const HUNG_FOR: Duration = Duration::from_secs(20);

    impl HungLookup {
        pub(crate) fn new() -> Arc<Self> {
            Arc::new(Self {
                entered: Default::default(),
                held: Default::default(),
                released: std::sync::Mutex::new(false),
                wake: std::sync::Condvar::new(),
            })
        }

        pub(crate) fn lookup(self: &Arc<Self>) -> kimmy_egress::Lookup {
            let hung = Arc::clone(self);
            Arc::new(move |_host: &str| {
                use std::sync::atomic::Ordering::SeqCst;
                hung.held.store(true, SeqCst);
                hung.entered.store(true, SeqCst);
                let released = hung.released.lock().unwrap();
                let _ = hung.wake.wait_timeout_while(released, HUNG_FOR, |r| !*r).unwrap();
                hung.held.store(false, SeqCst);
                Err(std::io::Error::other("the hung lookup was released"))
            })
        }

        pub(crate) fn entered(&self) -> bool {
            self.entered.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub(crate) fn held(&self) -> bool {
            self.held.load(std::sync::atomic::Ordering::SeqCst)
        }

        pub(crate) fn release(&self) {
            *self.released.lock().unwrap() = true;
            self.wake.notify_all();
        }

        /// Yield until the lookup has been called. The ceiling, in real time,
        /// is for a lookup that is never called at all, so that such a test
        /// fails rather than spins: it times nothing that passes.
        pub(crate) async fn until_entered(&self) {
            let started = std::time::Instant::now();
            while !self.entered() {
                assert!(started.elapsed() < HUNG_FOR, "the lookup was never called");
                tokio::task::yield_now().await;
            }
        }
    }

    /// A lookup answering `addr`, or failing when it is `None`, counting calls.
    fn answering(
        addr: Option<&str>,
    ) -> (kimmy_egress::Lookup, Arc<std::sync::atomic::AtomicUsize>) {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let addr: Option<std::net::IpAddr> = addr.map(|a| a.parse().unwrap());
        let lookup: kimmy_egress::Lookup = Arc::new(move |_host: &str| {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            addr.map(|a| vec![a]).ok_or_else(|| std::io::Error::other("no such host"))
        });
        (lookup, calls)
    }

    /// A collection's configuration naming an endpoint by host name.
    fn named_endpoint(host: &str) -> VectorConfig {
        let mut config = config(&["title"]);
        config.provider = ProviderConfig::CustomHttp {
            endpoint: format!("http://{host}/embed"),
            api_key_env: None,
        };
        config
    }

    /// One job of one chunk.
    fn a_job() -> Job {
        Job {
            source: kimmy_core::DocId::Int64(1),
            chunk_source: ChunkSource::Int64(1),
            hlc: Hlc::ZERO,
            stamp: kimmy_core::Stamp::new(
                Hlc::ZERO,
                kimmy_core::NodeId::from_bytes([0; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            text_fp: [0; 16],
            oldest: None,
            lives: Vec::new(),
            chunks: vec!["hello".into()],
            inputs: vec!["hello".into()],
            tokens: 2,
            unstamped: Unstamped::ByVersion,
        }
    }

    /// **Building a provider asks no resolver, so one whose host does not
    /// resolve is built once and kept.** The build used to resolve the
    /// endpoint's host with a blocking lookup on the worker, and a host that
    /// did not resolve failed the build as a retryable connect failure: never
    /// cached, so every retry built it again and waited on DNS again. The
    /// lookup is now made before each call, and its failure is that call's,
    /// counted as a connect failure, with the provider still cached.
    #[tokio::test]
    async fn a_provider_whose_host_does_not_resolve_is_built_once_and_its_calls_fail_to_connect() {
        let (_engine, coll, mut worker, _dir) = setup().await;
        let (lookup, calls) = answering(None);
        worker.set_policy(ProviderPolicy::default().with_egress_lookup(lookup));
        worker.providers.clear();
        let config = named_endpoint("nowhere.example");

        let first = worker.provider_for(coll.id.0, &config).expect("a build resolves nothing");
        let again = worker.provider_for(coll.id.0, &config).unwrap();
        assert!(Arc::ptr_eq(&first, &again), "the provider is cached");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 0, "a build asks no resolver");

        let err = worker.call_provider(&coll, &config, &[a_job()]).await.unwrap_err();
        assert!(
            matches!(err, VectorError::Transport { kind: TransportKind::Connect, .. }),
            "{err:?}"
        );
        assert!(err.is_retryable(), "{err:?}");
        assert!(err.to_string().contains("cannot resolve \"nowhere.example\""), "{err}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "the call asked");
        assert_eq!(worker.counters.transport_failures(TransportKind::Connect), 1);
        let after = worker.provider_for(coll.id.0, &config).unwrap();
        assert!(Arc::ptr_eq(&first, &after), "a failed call does not cost the cached provider");
    }

    /// A provider error is told to the class cell once: `call_provider` notes it where
    /// it ends, and when it travels up through `?` and leaves `run`, `note_ending`
    /// does not say it again. The control is an error nobody noted, which `note_ending`
    /// does tell the cell about.
    #[tokio::test]
    async fn a_provider_error_that_leaves_run_is_counted_once() {
        let (_engine, coll, mut worker, _dir) = setup().await;
        let (lookup, _calls) = answering(None);
        worker.set_policy(ProviderPolicy::default().with_egress_lookup(lookup));
        worker.providers.clear();
        let config = named_endpoint("nowhere.example");
        let cell = embedding_cell();
        class_step::scope(cell, async {
            let err = worker.call_provider(&coll, &config, &[a_job()]).await.unwrap_err();
            assert_eq!(err.fault(), Fault::Remote, "{err:?}");
            assert_eq!(cell.reading().remote_fault, 1, "noted where it ended");
            let ended = note_ending(Err(err), &worker.noted);
            assert!(ended.is_err(), "it still reaches the caller");
            assert_eq!(cell.reading().remote_fault, 1, "and is not counted again on the way out");
            // Control: an error nothing noted is counted on the way out.
            let _ = note_ending(
                Err(VectorError::Storage(kimmy_storage::StorageError::Corrupt("y".into()))),
                &worker.noted,
            );
            assert_eq!(cell.reading().local_fault, 1);
        })
        .await;
    }

    /// **A lookup that does not answer fails the call at the connect timeout,
    /// and holds no runtime worker meanwhile.** On a runtime of one thread, a
    /// probe task counts the turns it gets while the lookup is held: none, if
    /// the lookup holds the thread. Time is paused and moved by hand.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_never_answers_fails_the_call_at_the_connect_timeout_off_the_worker() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let (_engine, coll, mut worker, _dir) = setup().await;
        let hung = HungLookup::new();
        worker.set_policy(ProviderPolicy::default().with_egress_lookup(hung.lookup()));
        worker.providers.clear();
        let config = named_endpoint("hangs.example");

        let turns_while_held = Arc::new(AtomicUsize::new(0));
        let probe = tokio::spawn({
            let (hung, turns) = (Arc::clone(&hung), Arc::clone(&turns_while_held));
            async move {
                loop {
                    if hung.held() {
                        turns.fetch_add(1, SeqCst);
                    }
                    tokio::task::yield_now().await;
                }
            }
        });
        let jobs = [a_job()];
        let (result, finished_at_deadline) =
            tokio::join!(worker.call_provider(&coll, &config, &jobs), async {
                hung.until_entered().await;
                for _ in 0..100 {
                    tokio::task::yield_now().await;
                }
                assert!(turns_while_held.load(SeqCst) > 0, "the runtime ran nothing meanwhile");
                assert!(hung.held(), "the lookup returned before the runtime ran anything else");
                probe.abort();
                tokio::time::advance(crate::provider::CONNECT_TIMEOUT).await;
                hung.held()
            });
        assert!(finished_at_deadline, "premise: the lookup was still unanswered at the deadline");
        let err = result.unwrap_err();
        assert!(
            matches!(err, VectorError::Transport { kind: TransportKind::Connect, .. }),
            "{err:?}"
        );
        assert!(
            err.to_string().contains("did not resolve within the 10 s connect timeout"),
            "{err}"
        );
        assert!(worker.providers.contains_key(&coll.id.0), "the provider stays cached");
        hung.release();
    }

    /// **A call whose host was not looked up, because the node's lookups were
    /// all busy, is a retried connect failure.** Not the provider's answer and
    /// not the policy's: the provider stays cached and nothing is remembered as
    /// refused.
    #[tokio::test]
    async fn a_call_refused_for_busy_lookups_is_a_retried_connect_failure() {
        let (_engine, coll, mut worker, _dir) = setup().await;
        let hung = HungLookup::new();
        worker.set_policy(ProviderPolicy::default().with_egress_lookup(hung.lookup()));
        worker.providers.clear();
        let holders: Vec<_> = (0..kimmy_egress::MAX_LOOKUPS_IN_FLIGHT)
            .map(|i| {
                let egress = worker.policy.egress().clone();
                tokio::spawn(async move {
                    egress.check_async(&format!("http://held{i}.example/")).await
                })
            })
            .collect();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        let config = named_endpoint("new.example");
        let err = worker.call_provider(&coll, &config, &[a_job()]).await.unwrap_err();
        assert!(matches!(err, VectorError::ResolverBusy { .. }), "{err:?}");
        assert!(err.is_retryable() && !err.is_refused_by_policy(), "{err:?}");
        assert_eq!(worker.counters.transport_failures(TransportKind::Connect), 1);
        assert!(worker.providers.contains_key(&coll.id.0), "the provider stays cached");
        assert!(!worker.refused.contains_key(&coll.id.0));
        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
    }

    /// **A host that resolves to a refused address is the permanent refusal a
    /// build made.** Found by the check before the call, now that a build
    /// checks no addresses: remembered and said once, the provider dropped, and
    /// not counted as a failed provider call, since none was made.
    #[tokio::test]
    async fn a_host_that_resolves_inward_is_refused_once_and_remembered() {
        let (_engine, coll, mut worker, _dir) = setup().await;
        let (lookup, calls) = answering(Some("10.0.0.5"));
        worker.set_policy(ProviderPolicy::default().with_egress_lookup(lookup));
        worker.providers.clear();
        let config = named_endpoint("inward.example");

        worker.provider_for(coll.id.0, &config).expect("the build checks no address");
        let err = worker.call_provider(&coll, &config, &[a_job()]).await.unwrap_err();
        assert!(err.is_refused_by_policy() && !err.is_retryable(), "{err:?}");
        let text = err.to_string();
        assert!(
            text.contains("10.0.0.5") && text.contains("vector.provider.allowed_hosts"),
            "{text}"
        );
        assert!(worker.refused.contains_key(&coll.id.0), "remembered, so it is said once");
        assert!(!worker.providers.contains_key(&coll.id.0), "the provider is dropped");
        assert_eq!(worker.counters.failures.load(Ordering::Relaxed), 0, "no call was made");

        let again = worker.provider_for(coll.id.0, &config).err().expect("still refused");
        assert!(matches!(again, VectorError::PolicyRefused(_)), "{again:?}");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1, "from memory");
    }

    #[tokio::test]
    async fn a_profile_resolves_in_the_worker_and_a_missing_one_fails_permanently() {
        // A collection naming a profile embeds through the operator's
        // provider, with the dialect and endpoint the profile defines. One
        // naming a profile this node lacks is a permanent, remembered
        // failure — a retry would ask the same configuration the same
        // question.
        let (_engine, coll, mut worker, _dir) = setup().await;
        let mut profiles = std::collections::BTreeMap::new();
        profiles.insert(
            "lan".to_string(),
            ProviderConfig::Ollama { model: "m".into(), endpoint: "http://localhost:1".into() },
        );
        worker.set_policy(
            ProviderPolicy::new(
                crate::policy::default_allowed_key_env(),
                vec!["localhost".into()],
                false,
                profiles,
            )
            .unwrap(),
        );
        worker.providers.clear();

        let mut named = config(&["title"]);
        named.provider = ProviderConfig::Profile { name: "lan".into() };
        let built = worker.provider_for(coll.id.0, &named).expect("the profile resolves");
        assert_eq!(built.name(), "ollama", "the profile's dialect");

        let mut missing = config(&["title"]);
        missing.provider = ProviderConfig::Profile { name: "nope".into() };
        let err = worker.provider_for(coll.id.0, &missing).err().expect("no such profile");
        assert!(
            matches!(err, VectorError::UnknownProfile { ref name } if name == "nope"),
            "{err:?}"
        );
        assert!(!err.is_retryable());
        assert!(worker.refused.contains_key(&coll.id.0));
    }

    /// The same entry as if a different node had written it. Since ownership
    /// replaced the origin rule this changes nothing about what the worker
    /// does with it — which is exactly what the tests below check.
    fn as_if_written_elsewhere(mut entry: kimmy_core::OplogEntry) -> kimmy_core::OplogEntry {
        entry.stamp.node = kimmy_core::NodeId::from_bytes([0xAB; 16]);
        entry
    }

    /// An ownership check a test can flip mid-flight, standing in for the
    /// member set changing under a running worker.
    fn switchable_owner(
        worker: &mut EmbeddingWorker,
        initially: bool,
    ) -> Arc<std::sync::atomic::AtomicBool> {
        let flag = Arc::new(std::sync::atomic::AtomicBool::new(initially));
        let seen = Arc::clone(&flag);
        worker.set_owner_check(Box::new(move |_| seen.load(std::sync::atomic::Ordering::SeqCst)));
        flag
    }

    #[tokio::test]
    async fn a_non_owner_does_not_embed_a_document_written_elsewhere() {
        // Every node runs a worker and every node sees every write, so all of
        // them used to embed the same document at once. The stored result was
        // right -- the staleness check makes a losing write a no-op -- but the
        // provider calls were not deduplicated. Measured on a live three-node
        // cluster: 23 embedding requests for 10 documents.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, false);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));

        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);
        assert_eq!(
            fake.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the owner pays; nobody else"
        );
    }

    #[tokio::test]
    async fn a_non_owner_does_not_embed_a_document_it_wrote_itself() {
        // The half of the origin rule that cost 570 provider calls for 361
        // documents on 2026-08-28: the node the client happened to write to
        // embedded everything itself while the owner, thirty seconds behind,
        // embedded it all again. The writer is just another non-owner now.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, false);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = last_entry(&engine);

        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn the_owner_embeds_a_document_written_elsewhere_without_waiting() {
        // The other half of the fix. The owner used to hold a foreign write
        // for the full grace before looking at it; now a replicated write is
        // embedded the moment the owner's stream delivers it, exactly as a
        // local write always was.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, true);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));

        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(worker.deferred.is_empty(), "the owner has nothing to re-check");
    }

    #[tokio::test]
    async fn the_document_prefix_reaches_the_provider_but_not_the_stored_chunk() {
        // Models trained on `passage: …` rank badly without it (measured:
        // e5-large's separation 0.04, Nemotron-1B's recall 0.40 on the
        // 2026-08-29 evaluation). The prefix is for the model; a hit's text
        // stays what the document said.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let mut prefixed_config = config(&["title"]);
        prefixed_config.document_prefix = Some("passage: ".into());
        engine.configure_vectors("app", "docs", prefixed_config).unwrap();

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello world" }).unwrap();
        let entry = last_entry(&engine);
        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));

        assert_eq!(fake.inputs.lock().unwrap().as_slice(), ["passage: hello world"]);
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let stored = engine.get_vectors(&shadow, &kimmy_core::DocId::String("a".into())).unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].text, "hello world", "the prefix is never stored");
    }

    #[tokio::test]
    async fn a_document_this_node_wrote_is_embedded_without_waiting() {
        // Deferring everything would trade duplicated work for embedding
        // nothing until a timer fired, so the owner's path has to stay
        // immediate. With no check installed this node owns everything.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = last_entry(&engine);

        assert!(matches!(worker.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    /// A streamed batch whose provider keeps failing retries in place, and
    /// its age does not reset meanwhile (ADR-187): this is the main way a
    /// provider outage shows. On a paused clock, so the retry delays cost
    /// nothing; a batch of one chunk goes out from the entry arm, with no
    /// deadline read from the std clock.
    #[tokio::test(start_paused = true)]
    async fn a_batch_retrying_its_provider_is_not_progress() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        fake.fail_times.store(1_000, std::sync::atomic::Ordering::SeqCst);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings { max_chunks: 1, ..Default::default() });
        position_at_latest(&engine);
        let counters = worker.counters();

        engine.insert(&coll, doc! { "_id": 0i64, "title": "never lands" }).unwrap();
        tokio::spawn(async move { worker.run().await });
        tokio::time::sleep(RETRY_DELAY * 3 + Duration::from_secs(1)).await;

        assert_eq!(counters.last_progress(), None, "a batch retrying its provider");
        assert!(fake.calls() >= 3, "premise: it is retrying ({} calls)", fake.calls());
    }

    // -----------------------------------------------------------------------
    // A collection whose provider keeps failing waits alone
    // -----------------------------------------------------------------------

    /// Two embedded collections, `docs` (A) and `other` (B), each with its own
    /// fake provider, and the position recorded at the tail.
    async fn two_collections()
    -> (Arc<Engine>, EmbeddingWorker, [(CollectionMeta, Arc<FakeProvider>); 2], tempfile::TempDir)
    {
        let (engine, a, mut worker, dir) = setup().await;
        engine.create_collection("app", "other").unwrap();
        engine.configure_vectors("app", "other", config(&["title"])).unwrap();
        let b = engine.get_collection("app", "other").unwrap();
        let (fa, fb) = (FakeProvider::new(4), FakeProvider::new(4));
        worker.set_provider(a.id.0, Arc::clone(&fa) as Arc<dyn EmbeddingProvider>);
        worker.set_provider(b.id.0, Arc::clone(&fb) as Arc<dyn EmbeddingProvider>);
        position_at_latest(&engine);
        (engine, worker, [(a, fa), (b, fb)], dir)
    }

    /// Write documents to a collection and gather their jobs, as the stream
    /// would, and hold the position that covers everything written so far.
    fn gathered(
        engine: &Engine,
        worker: &EmbeddingWorker,
        pending: &mut Pending,
        coll: &CollectionMeta,
        ids: std::ops::Range<i64>,
    ) -> Vec<kimmy_core::DocId> {
        let shadow = engine.vector_collection(&coll.db, &coll.name).unwrap().unwrap();
        let config = coll.vector.clone().unwrap();
        let now = Instant::now();
        let mut written = Vec::new();
        for i in ids {
            let id = engine.insert(coll, doc! { "_id": i, "title": format!("doc {i}") }).unwrap();
            let judgement = Judgement {
                fingerprint: config.fingerprint(),
                unstamped: Unstamped::ByVersion,
                handed_over: false,
            };
            let job = worker
                .prepare_one(coll, &shadow, &config, &id, judgement)
                .unwrap()
                .expect("a fresh document has a job");
            let item = Item {
                collection: coll.clone(),
                shadow: shadow.clone(),
                config: config.clone(),
                job,
            };
            pending.push(item, now, &worker.batching);
            written.push(id);
        }
        let latest = last_entry(engine);
        pending.hold(kimmy_core::ResumeToken::new(latest.stamp.hlc, latest.stamp.origin()), now);
        written
    }

    fn embedded_ids(engine: &Engine, coll: &CollectionMeta, ids: &[kimmy_core::DocId]) -> usize {
        let shadow = engine.vector_collection(&coll.db, &coll.name).unwrap().unwrap();
        ids.iter().filter(|id| !engine.get_vectors(&shadow, id).unwrap().is_empty()).count()
    }

    /// A flush that must come back: a worker that retries a batch in place
    /// never does, and on the paused clock its sleeps would run for ever.
    async fn flushed(worker: &mut EmbeddingWorker, pending: &mut Pending) {
        tokio::time::timeout(Duration::from_secs(60), worker.flush(pending))
            .await
            .expect("a flush returns while a provider is failing")
            .unwrap();
    }

    /// The finding. One collection's provider failing retryably must not stop
    /// another collection's embedding, whichever of the two the flush reaches
    /// first. The failing collection is marked in the store, and the position
    /// goes on as always, past what it holds.
    #[tokio::test(start_paused = true)]
    async fn a_collection_whose_provider_keeps_failing_does_not_stop_another_from_embedding() {
        for failing_first in [true, false] {
            let (engine, mut worker, [(a, fa), (b, fb)], _dir) = two_collections().await;
            fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
            let before = engine.consumer_position(CONSUMER).unwrap();
            assert!(before.is_some(), "premise: a position is recorded");

            let mut pending = Pending::default();
            let (ids_a, ids_b);
            if failing_first {
                ids_a = gathered(&engine, &worker, &mut pending, &a, 0..3);
                ids_b = gathered(&engine, &worker, &mut pending, &b, 0..3);
            } else {
                ids_b = gathered(&engine, &worker, &mut pending, &b, 0..3);
                ids_a = gathered(&engine, &worker, &mut pending, &a, 0..3);
            }
            let newest = pending.token.clone();
            flushed(&mut worker, &mut pending).await;

            assert_eq!(embedded_ids(&engine, &b, &ids_b), 3, "B embeds while A fails");
            assert_eq!(embedded_ids(&engine, &a, &ids_a), 0, "A has not been embedded");
            assert_eq!(fa.calls(), 1, "A was tried once, not in a loop");
            assert_eq!(
                engine.consumer_position(CONSUMER).unwrap(),
                newest,
                "the position moves past what A holds (A first: {failing_first})"
            );
            assert_ne!(newest, before);
            assert_eq!(
                engine.vector_rescans().unwrap(),
                vec![(a.id, false)],
                "and A, only A, is marked as owing a scan"
            );
            assert_eq!(worker.backoff.len(), 1, "only A is backing off");
            assert_eq!(worker.backoff[&a.id.0].failures, 1);

            // B's later writes go on being embedded, and the position on.
            let mut more = Pending::default();
            let ids_b2 = gathered(&engine, &worker, &mut more, &b, 3..5);
            let latest = more.token.clone();
            flushed(&mut worker, &mut more).await;
            assert_eq!(embedded_ids(&engine, &b, &ids_b2), 2);
            assert_eq!(fb.calls(), 2);
            assert_eq!(engine.consumer_position(CONSUMER).unwrap(), latest);
        }
    }

    /// A collection's own batches that arrive while it backs off are not sent
    /// and not piled up: a rescan is noted and picks them up with the held
    /// batch once the provider answers, and then the mark is gone.
    #[tokio::test(start_paused = true)]
    async fn a_collection_that_recovers_embeds_what_it_held_and_what_it_skipped() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut pending = Pending::default();
        let held_ids = gathered(&engine, &worker, &mut pending, &a, 0..3);
        flushed(&mut worker, &mut pending).await;
        assert_eq!(fa.calls(), 1);

        // More of A's writes while it backs off: not sent, and not kept.
        let skipped_ids = gathered(&engine, &worker, &mut pending, &a, 3..6);
        let token = pending.token.clone().expect("a position is held");
        flushed(&mut worker, &mut pending).await;
        assert_eq!(fa.calls(), 1, "no attempt before the collection's attempt is due");
        assert_eq!(worker.backoff[&a.id.0].failures, 1, "a skipped batch is not a failure");
        assert!(worker.backoff[&a.id.0].rescan.is_some(), "the skipped batch is noted");
        assert_eq!(
            engine.consumer_position(CONSUMER).unwrap(),
            Some(token.clone()),
            "the position has passed both, their debt being in the store"
        );
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, false)]);

        // Not yet due: nothing is tried.
        tokio::time::sleep(RETRY_DELAY - Duration::from_secs(1)).await;
        assert!(!worker.retry_one_collection().await.unwrap());
        assert_eq!(fa.calls(), 1, "not tried before its delay has passed");
        assert!(worker.backoff[&a.id.0].held.is_some(), "and the batch is still held");

        // The provider recovers; the next attempt, when due, embeds all six.
        fa.fail_times.store(0, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let unblocked = worker.retry_one_collection().await.unwrap();
        assert!(unblocked, "nothing is held any more");
        assert_eq!(embedded_ids(&engine, &a, &held_ids), 3, "the held batch");
        assert_eq!(embedded_ids(&engine, &a, &skipped_ids), 3, "and what was skipped meanwhile");
        assert!(worker.backoff.is_empty(), "the backoff is over, and so is its count");

        assert!(engine.vector_rescans().unwrap().is_empty(), "the debt is paid and forgotten");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), Some(token));
    }

    /// A single document is held like a batch, and a recovered provider's next
    /// failure starts the delay over rather than continuing the old one.
    #[tokio::test(start_paused = true)]
    async fn a_collections_delay_starts_over_after_its_provider_answers() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 0..1);
        flushed(&mut worker, &mut pending).await;
        for _ in 0..3 {
            tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
            worker.retry_one_collection().await.unwrap();
        }
        assert_eq!(worker.backoff[&a.id.0].failures, 4, "premise: four failures in a row");

        // One call is answered, and the next failure is the first again.
        fa.fail_times.store(0, std::sync::atomic::Ordering::SeqCst);
        tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
        assert!(worker.retry_one_collection().await.unwrap());
        assert!(worker.backoff.is_empty());
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut again = Pending::default();
        gathered(&engine, &worker, &mut again, &a, 1..2);
        flushed(&mut worker, &mut again).await;
        assert_eq!(worker.backoff[&a.id.0].failures, 1, "the count started over");
        let wait = worker.next_attempt().unwrap() - tokio::time::Instant::now();
        assert_eq!(wait.as_secs(), RETRY_DELAY.as_secs(), "and so did the delay");
    }

    /// A provider that answers only one call, the `answers`th, counting from
    /// one, and fails retryably on every other.
    struct AnswersOneCall {
        inner: Arc<FakeProvider>,
        answers: usize,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl EmbeddingProvider for AnswersOneCall {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            if self.calls.fetch_add(1, Ordering::SeqCst) + 1 == self.answers {
                return self.inner.embed(texts).await;
            }
            Err(VectorError::Transport {
                provider: "fake",
                kind: TransportKind::Reset,
                detail: "gone".into(),
            })
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// A provider that answers every call, with one vector too large to
    /// score: finite, and its square is not (ADR-241).
    struct AnswersTooLarge {
        inner: Arc<FakeProvider>,
    }

    #[async_trait]
    impl EmbeddingProvider for AnswersTooLarge {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            let mut vectors = self.inner.embed(texts).await?;
            if let Some(last) = vectors.last_mut() {
                last[0] = 3e38;
            }
            Ok(vectors)
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// A provider's vector whose squared length is not a finite 32-bit float
    /// is an unusable answer, refused as a wrong count is: nothing of the
    /// batch is stored, and the batch stays stale for a later scan to send
    /// again, so no graph is built over a vector every search would fail on.
    #[tokio::test(start_paused = true)]
    async fn a_provider_vector_too_large_to_score_stores_nothing_of_its_batch() {
        let (engine, mut worker, [(a, _), _], _dir) = two_collections().await;
        let inner = FakeProvider::new(4);
        worker.set_provider(a.id.0, Arc::new(AnswersTooLarge { inner: Arc::clone(&inner) }));
        let mut pending = Pending::default();
        let ids = gathered(&engine, &worker, &mut pending, &a, 0..3);
        flushed(&mut worker, &mut pending).await;
        assert_eq!(inner.calls(), 1, "the provider answered the batch");
        assert_eq!(embedded_ids(&engine, &a, &ids), 0, "and nothing of the batch was stored");
    }

    /// An answered call ends the failures even when the collection still has
    /// work held: the held batch lands, the scan behind it meets the provider
    /// failing again, and that is a first failure, with the first delay.
    #[tokio::test(start_paused = true)]
    async fn an_answered_call_resets_the_count_of_a_collection_that_still_holds_work() {
        let (engine, mut worker, [(a, _), _], _dir) = two_collections().await;
        let provider =
            AnswersOneCall { inner: FakeProvider::new(4), answers: 3, calls: Default::default() };
        worker.set_provider(a.id.0, Arc::new(provider));
        let mut pending = Pending::default();
        let held = gathered(&engine, &worker, &mut pending, &a, 0..2);
        flushed(&mut worker, &mut pending).await;
        // Written while the collection backs off, so a scan is owed.
        let skipped = gathered(&engine, &worker, &mut pending, &a, 2..4);
        flushed(&mut worker, &mut pending).await;

        // Call 2 fails, call 3 lands the held batch, call 4 is the scan's.
        for _ in 0..2 {
            tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
            worker.retry_one_collection().await.unwrap();
        }
        assert_eq!(embedded_ids(&engine, &a, &held), 2, "the held batch landed");
        assert_eq!(embedded_ids(&engine, &a, &skipped), 0, "the scan's batch did not");
        assert_eq!(worker.backoff[&a.id.0].failures, 1, "a first failure, not a fourth");
        let wait = worker.next_attempt().unwrap() - tokio::time::Instant::now();
        assert_eq!(wait.as_secs(), RETRY_DELAY.as_secs());
    }

    /// The attempts follow the schedule: five seconds, doubling, to the cap.
    /// Counted in provider calls over virtual time.
    #[tokio::test(start_paused = true)]
    async fn a_failing_collections_attempts_follow_the_backoff_schedule() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 0..2);
        let start = tokio::time::Instant::now();
        flushed(&mut worker, &mut pending).await;

        let mut at = vec![0];
        for _ in 0..9 {
            tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
            let calls = fa.calls();
            worker.retry_one_collection().await.unwrap();
            assert_eq!(fa.calls(), calls + 1, "one provider call per attempt");
            at.push((tokio::time::Instant::now() - start).as_secs());
        }
        assert_eq!(
            at,
            vec![0, 5, 15, 35, 75, 155, 315, 615, 915, 1215],
            "5 s doubling to 300 s: attempts at these seconds"
        );
        assert_eq!(fa.calls(), 10);
        assert_eq!(worker.backoff[&a.id.0].failures, 10);

        // A node whose collection is backing off is not an idle one.
        worker.idle_turn(&Pending::default());
        assert_eq!(worker.counters().last_progress(), None, "an idle turn is not progress");
    }

    /// A provider that refuses a batch for good, takes the next call, and then
    /// fails for now: a provider that goes from one failure to the other while
    /// a batch is being taken apart.
    struct RefusesThenGoesAway {
        inner: Arc<FakeProvider>,
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl EmbeddingProvider for RefusesThenGoesAway {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            match self.calls.fetch_add(1, Ordering::SeqCst) {
                0 => Err(VectorError::ProviderRejected {
                    provider: "fake",
                    status: 400,
                    detail: "refused".into(),
                }),
                1 => self.inner.embed(texts).await,
                _ => Err(VectorError::Transport {
                    provider: "fake",
                    kind: TransportKind::Reset,
                    detail: "gone".into(),
                }),
            }
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// A batch taken apart after a permanent failure, whose provider then
    /// fails for now part-way through, keeps the document that landed and
    /// holds the one that failed and the ones not yet sent.
    #[tokio::test(start_paused = true)]
    async fn a_batch_taken_apart_holds_the_documents_a_failing_provider_did_not_reach() {
        let (engine, mut worker, [(a, _), _], _dir) = two_collections().await;
        let provider =
            RefusesThenGoesAway { inner: FakeProvider::new(4), calls: Default::default() };
        worker.set_provider(a.id.0, Arc::new(provider));
        let mut pending = Pending::default();
        let ids = gathered(&engine, &worker, &mut pending, &a, 0..4);
        flushed(&mut worker, &mut pending).await;

        assert_eq!(embedded_ids(&engine, &a, &ids), 1, "the one the provider took landed");
        let held = worker.backoff[&a.id.0].held.as_ref().expect("the rest is held");
        assert_eq!(held.jobs.len(), 3, "the failed document and the two not sent");
    }

    /// A batch held under a configuration the collection no longer has is
    /// not sent: the reconfiguration's own scan embeds under the new one, and
    /// sending the old batch would write the old model's vectors over it.
    #[tokio::test(start_paused = true)]
    async fn a_held_batch_is_dropped_when_its_collection_is_reconfigured() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 0..2);
        flushed(&mut worker, &mut pending).await;
        assert_eq!(fa.calls(), 1);

        let changed =
            VectorConfig { document_prefix: Some("passage: ".into()), ..config(&["title"]) };
        engine.configure_vectors("app", "docs", changed).unwrap();
        tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
        worker.retry_one_collection().await.unwrap();
        assert_eq!(fa.calls(), 1, "the old configuration's batch is not sent");
        assert!(worker.backoff.is_empty(), "and nothing is left to retry");
    }

    /// The worker's own loop makes the attempts, on a quiet stream, when they
    /// fall due, and records the position the moment nothing is held. Paused
    /// clock; each poll waits a real millisecond so the worker's storage work
    /// gets its turn, then a virtual second, so the attempts fall due.
    #[tokio::test(start_paused = true)]
    async fn a_running_worker_retries_a_held_batch_when_due_and_then_records_the_position() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(2, std::sync::atomic::Ordering::SeqCst);
        // The batch fills at three chunks and goes out from the entry arm: no
        // deadline read from the std clock, which a paused clock does not move.
        worker.set_batching(BatchSettings { max_chunks: 3, ..Default::default() });
        let ids: Vec<_> = (0..3)
            .map(|i| engine.insert(&a, doc! { "_id": i as i64, "title": "late" }).unwrap())
            .collect();
        let latest = last_entry(&engine);
        let newest = kimmy_core::ResumeToken::new(latest.stamp.hlc, latest.stamp.origin());
        let running = tokio::spawn(async move { worker.run().await });

        let landed = |engine: &Engine| {
            embedded_ids(engine, &a, &ids) == 3
                && engine.consumer_position(CONSUMER).unwrap().is_some_and(|p| p.hlc == newest.hlc)
        };
        for _ in 0..5_000 {
            if landed(&engine) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        assert_eq!(embedded_ids(&engine, &a, &ids), 3, "the held batch is retried when due");
        assert_eq!(fa.calls(), 3, "two failed attempts, then the one that landed");
        assert!(landed(&engine), "and the position moves once nothing is held");
        running.abort();
    }

    /// The invariant the position depends on: the mark is in the store by the
    /// time the call that held the work returns, which is before any flush can
    /// record a position past the entries it came from.
    #[tokio::test(start_paused = true)]
    async fn a_held_batch_is_marked_before_the_call_that_held_it_returns() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let before = engine.consumer_position(CONSUMER).unwrap();
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 0..3);
        assert!(engine.vector_rescans().unwrap().is_empty());

        let mut checkpoint = Checkpoint::default();
        worker.embed_batch(pending.batches.remove(0), &mut checkpoint).await;
        assert!(checkpoint.deferred);
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, false)], "marked on return");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), before, "and no position yet");

        // A batch skipped while it backs off is marked as well, and a scan
        // that needs forcing raises the mark before it returns.
        let mut more = Pending::default();
        gathered(&engine, &worker, &mut more, &a, 3..5);
        worker.note_rescan(a.id.0, Unscanned::Force).await;
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, true)]);
        // And a weaker one after it never lowers it: a crash between the two
        // would otherwise lose the force.
        worker.mark(a.id.0, Unscanned::Check).await;
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, true)], "not lowered");
    }

    /// If a mark cannot be written nothing durable says what a restart owes,
    /// so the position is held back instead, and goes out once the mark is
    /// written.
    #[tokio::test(start_paused = true)]
    async fn a_mark_that_cannot_be_written_holds_the_position_until_it_can() {
        let (engine, mut worker, [(a, fa), (b, _)], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        worker.refuse_marks = true;
        let before = engine.consumer_position(CONSUMER).unwrap();
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 0..3);
        let token = pending.token.clone();
        flushed(&mut worker, &mut pending).await;
        assert!(engine.vector_rescans().unwrap().is_empty(), "premise: no mark was written");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), before, "the position is held");
        assert_eq!(pending.token, token);

        // Another collection's flush must not carry it out in its own commit.
        let mut more = Pending::default();
        let ids_b = gathered(&engine, &worker, &mut more, &b, 0..2);
        let latest = more.token.clone();
        flushed(&mut worker, &mut more).await;
        assert_eq!(embedded_ids(&engine, &b, &ids_b), 2, "B goes on embedding");
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), before, "still held");

        worker.refuse_marks = false;
        tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
        worker.retry_one_collection().await.unwrap();
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, false)], "written at the retry");
        flushed(&mut worker, &mut more).await;
        assert_eq!(engine.consumer_position(CONSUMER).unwrap(), latest, "and the position goes");
    }

    /// A scan of several batches that fails at the first stops there, holds
    /// the batch and marks the collection (forced, as a configuration
    /// change's backfill is), and the rest is scanned when the provider
    /// answers: every document lands.
    #[tokio::test(start_paused = true)]
    async fn a_scan_of_several_batches_that_fails_is_finished_when_the_provider_answers() {
        let (engine, coll, mut worker, _dir) = setup_with_history(4).await;
        let fake = FakeProvider::new(4);
        fake.fail_times.store(2, std::sync::atomic::Ordering::SeqCst);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_batching(BatchSettings { max_chunks: 1, ..Default::default() });

        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert_eq!(outcome, Outcome::Backfilled { embedded: 0 }, "cut short at the first batch");
        assert_eq!(worker.backoff[&coll.id.0].held.as_ref().unwrap().jobs.len(), 1);
        assert_eq!(
            engine.vector_rescans().unwrap(),
            vec![(coll.id, true)],
            "marked, and forced: it was a backfill"
        );

        // A retry that fails again keeps the mark, forced, where it was.
        tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
        worker.retry_one_collection().await.unwrap();
        assert!(worker.holding_work(), "premise: the second call failed too");
        assert_eq!(engine.vector_rescans().unwrap(), vec![(coll.id, true)], "still forced");

        let mut turns = 0;
        while worker.holding_work() {
            turns += 1;
            assert!(turns < 10);
            tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
            worker.retry_one_collection().await.unwrap();
        }
        assert_eq!(worker.counters().documents_embedded.load(Ordering::SeqCst), 4, "all four");
        assert!(engine.vector_rescans().unwrap().is_empty(), "and the mark is gone");
    }

    /// The restart the held position used to stand for. A worker is stopped
    /// without ceremony (a crash) while a collection's provider is failing and
    /// more of its writes have arrived: the position went past all of them,
    /// each held or skipped batch having been marked first, and the next worker
    /// on the same store finds the mark, scans the collection and embeds every
    /// document, with the provider answering, whatever the oplog says.
    #[tokio::test]
    async fn a_restart_finishes_what_a_failing_provider_left_from_its_marks_not_the_oplog() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        worker.set_batching(BatchSettings { max_chunks: 3, ..Default::default() });
        let before = engine.consumer_position(CONSUMER).unwrap();
        let mut ids = Vec::new();
        for i in 0..3 {
            ids.push(engine.insert(&a, doc! { "_id": i as i64, "title": "first" }).unwrap());
        }
        let running = tokio::spawn(async move { worker.run().await });
        let reached = |engine: &Engine, stamp: Hlc| {
            engine.consumer_position(CONSUMER).unwrap().is_some_and(|p| p.hlc == stamp)
        };
        let first = last_entry(&engine).stamp.hlc;
        for _ in 0..2_000 {
            if reached(&engine, first) && !engine.vector_rescans().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // More writes while A backs off, skipped, not sent.
        for i in 3..5 {
            ids.push(engine.insert(&a, doc! { "_id": i as i64, "title": "second" }).unwrap());
        }
        let newest = last_entry(&engine).stamp.hlc;
        for _ in 0..2_000 {
            if reached(&engine, newest) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(reached(&engine, newest), "the position passed all five entries");
        assert_ne!(before, engine.consumer_position(CONSUMER).unwrap());
        assert_eq!(embedded_ids(&engine, &a, &ids), 0, "premise: none of A is embedded");
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, false)]);

        // The crash.
        running.abort();
        assert!(running.await.unwrap_err().is_cancelled());

        // A new worker on the same store, its provider healthy.
        let mut restarted = EmbeddingWorker::new(Arc::clone(&engine));
        let healthy = FakeProvider::new(4);
        restarted.set_provider(a.id.0, Arc::clone(&healthy) as Arc<dyn EmbeddingProvider>);
        let running = tokio::spawn(async move { restarted.run().await });
        for _ in 0..2_000 {
            if embedded_ids(&engine, &a, &ids) == 5 && engine.vector_rescans().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(embedded_ids(&engine, &a, &ids), 5, "every document of A, from the mark");
        assert!(engine.vector_rescans().unwrap().is_empty(), "and the mark is cleared");
        assert!(reached(&engine, newest), "the position had not gone back");
        running.abort();
    }

    /// A collection this member stops owning while it owes a scan is its new
    /// owner's to finish, but it is left unsettled, so if the member owns it
    /// again at a later evaluation, however briefly it lost it, that is a gain
    /// and the rescan follows (ADR-203). Left settled, the flicker would lose
    /// the debt.
    #[tokio::test(start_paused = true)]
    async fn a_collection_dropped_for_ownership_while_it_owes_a_scan_is_rescanned_if_it_returns() {
        let (engine, mut worker, [(a, fa), _], _dir) = two_collections().await;
        let owner = switchable_owner(&mut worker, true);
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        worker.ownership_settled.insert("app/docs".into(), true);
        let mut pending = Pending::default();
        let ids = gathered(&engine, &worker, &mut pending, &a, 0..3);
        flushed(&mut worker, &mut pending).await;

        // Ownership moves away, and the attempt that finds out drops the debt.
        owner.store(false, Ordering::SeqCst);
        tokio::time::sleep_until(worker.next_attempt().unwrap()).await;
        worker.retry_one_collection().await.unwrap();
        assert!(worker.backoff.is_empty() && engine.vector_rescans().unwrap().is_empty());
        assert_eq!(worker.ownership_settled.get("app/docs"), Some(&false), "unsettled");

        // It comes back before anything else looked: a gain, rescanned once held.
        owner.store(true, Ordering::SeqCst);
        fa.fail_times.store(0, std::sync::atomic::Ordering::SeqCst);
        let t0 = Instant::now();
        worker.rescan_gained(t0).await.unwrap();
        assert_eq!(embedded_ids(&engine, &a, &ids), 0, "not before the move has held");
        worker.rescan_gained(t0 + OWNERSHIP_SETTLE + Duration::from_secs(1)).await.unwrap();
        assert_eq!(embedded_ids(&engine, &a, &ids), 3, "the gain is rescanned");
    }

    /// A failing collection's deferred documents do not hold up another's. The
    /// pass makes one call for the failing collection, passes over the rest of
    /// its documents and goes on, where it broke at the first failure.
    #[tokio::test]
    async fn a_failing_collections_deferred_documents_do_not_hold_up_anothers() {
        let (engine, mut worker, [(a, fa), (b, fb)], _dir) = two_collections().await;
        let owner = switchable_owner(&mut worker, false);
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut ids_b = Vec::new();
        for (coll, i) in [(&a, 0), (&a, 1), (&b, 0)] {
            let id = engine.insert(coll, doc! { "_id": i as i64, "title": "held" }).unwrap();
            let entry = as_if_written_elsewhere(last_entry(&engine));
            assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);
            if coll.id == b.id {
                ids_b.push(id);
            }
        }
        owner.store(true, Ordering::SeqCst);

        let embedded = worker.drain_deferred(Instant::now() + FOREIGN_GRACE).await;
        assert_eq!(embedded, 1, "B's document was embedded in the same pass");
        assert_eq!(embedded_ids(&engine, &b, &ids_b), 1);
        assert_eq!(fa.calls(), 1, "A cost one call, not one per document");
        assert_eq!(fb.calls(), 1);
        assert_eq!(worker.deferred.len(), 2, "A's two documents are kept for another pass");
    }

    /// A collection backing off from a failed batch is not called by the
    /// deferred re-check either.
    #[tokio::test(start_paused = true)]
    async fn a_deferred_document_of_a_backing_off_collection_is_passed_over() {
        let (engine, mut worker, [(a, fa), (b, fb)], _dir) = two_collections().await;
        let owner = switchable_owner(&mut worker, false);
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let mut ids_b = Vec::new();
        for (coll, i) in [(&a, 0), (&b, 0)] {
            let id = engine.insert(coll, doc! { "_id": i as i64, "title": "held" }).unwrap();
            let entry = as_if_written_elsewhere(last_entry(&engine));
            assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);
            if coll.id == b.id {
                ids_b.push(id);
            }
        }
        owner.store(true, Ordering::SeqCst);
        // A's provider fails a batch of its own: A backs off.
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 10..12);
        flushed(&mut worker, &mut pending).await;
        assert_eq!(fa.calls(), 1);

        let embedded = worker.drain_deferred(Instant::now() + FOREIGN_GRACE).await;
        assert_eq!(embedded, 1, "B's");
        assert_eq!(fa.calls(), 1, "A was not called while it backs off");
        assert_eq!(fb.calls(), 1);
        assert_eq!(embedded_ids(&engine, &b, &ids_b), 1);
    }

    /// A batch held for its provider holds no task and no attempt: the worker
    /// that is running makes B's progress while A waits, its position goes on,
    /// and a stop during A's backoff starts no attempt and ends the worker.
    /// Counted, not timed: the ceiling on the stop is only there so a worker
    /// that never ends fails the test instead of hanging it.
    #[tokio::test]
    async fn a_running_worker_embeds_another_collection_and_stops_while_one_backs_off() {
        let (engine, mut worker, [(a, fa), (b, fb)], _dir) = two_collections().await;
        fa.fail_times.store(1_000_000, std::sync::atomic::Ordering::SeqCst);
        let before = engine.consumer_position(CONSUMER).unwrap();
        let counters = worker.counters();
        let mut ids_b = Vec::new();
        for i in 0..3 {
            engine.insert(&a, doc! { "_id": i as i64, "title": "never lands" }).unwrap();
            ids_b.push(engine.insert(&b, doc! { "_id": i as i64, "title": "lands" }).unwrap());
        }
        let latest = last_entry(&engine);
        let newest = kimmy_core::ResumeToken::new(latest.stamp.hlc, latest.stamp.origin());
        let running = tokio::spawn(async move { worker.run().await });

        let moved = |engine: &Engine| {
            engine.consumer_position(CONSUMER).unwrap().is_some_and(|p| p.hlc == newest.hlc)
        };
        for _ in 0..2_000 {
            if embedded_ids(&engine, &b, &ids_b) == 3 && moved(&engine) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(embedded_ids(&engine, &b, &ids_b), 3, "B is embedded while A fails");
        assert!(fb.calls() >= 1, "B was tried");
        assert!(fa.calls() >= 1, "A was tried");
        assert_ne!(before, engine.consumer_position(CONSUMER).unwrap());
        assert!(moved(&engine), "the position went past A's entries, A being marked");
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a.id, false)]);
        assert!(counters.last_progress().is_some(), "B's embedding is progress");

        engine.stop_walks();
        let calls = fa.calls();
        let ended = tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .expect("a stop ends the worker")
            .unwrap();
        assert!(ended.as_ref().is_err_and(VectorError::is_stopping), "{ended:?}");
        assert_eq!(fa.calls(), calls, "a stop starts no attempt");
    }

    /// A drain that puts a document back after a retryable provider error is
    /// not idle (ADR-187): the next idle turn records no progress, and the
    /// drain that gets it through lets the one after it count again.
    #[tokio::test]
    async fn an_idle_turn_is_not_progress_while_a_deferred_re_check_is_retrying() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let owner = switchable_owner(&mut worker, false);
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);
        owner.store(true, std::sync::atomic::Ordering::SeqCst);
        let counters = worker.counters();

        fake.fail_times.store(1, std::sync::atomic::Ordering::SeqCst);
        let due = Instant::now() + FOREIGN_GRACE;
        assert_eq!(worker.drain_deferred(due).await, 0, "premise: the re-check failed");
        worker.idle_turn(&Pending::default());
        assert_eq!(counters.last_progress(), None, "a turn spent retrying is not idle");

        assert_eq!(worker.drain_deferred(due + RETRY_DELAY).await, 1, "and then succeeded");
        worker.idle_turn(&Pending::default());
        assert!(counters.last_progress().is_some(), "a clean drain lets an idle turn count");
    }

    #[tokio::test]
    async fn a_deferred_document_is_embedded_if_its_own_node_never_does() {
        // What stops this being a way to lose embeddings. The originator may
        // have crashed between the write and the embed, so the grace period
        // ends in doing the work rather than in forgetting it.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let owner = switchable_owner(&mut worker, false);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);

        // Nothing replicated in the meantime: the owner never embedded it.
        // The owner leaves before embedding it; the rendezvous hash over the
        // survivors now lands the collection here.
        owner.store(true, std::sync::atomic::Ordering::SeqCst);
        let embedded = worker.drain_deferred(Instant::now() + FOREIGN_GRACE).await;

        assert_eq!(embedded, 1, "a document nobody embedded must not stay unembedded");
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_deferred_document_is_held_while_another_node_owns_the_collection() {
        // The gate that closes the residual amplification. Every node defers
        // the same foreign writes, so when this node is not the rendezvous
        // owner its re-check would be a duplicate of the owner's — and under
        // replication lag measured on 2026-08-24 it *was*, three times over.
        // Dropping here is safe because the owner holds the same deferral.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        worker.set_owner_check(Box::new(|_| false));

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));
        worker.process(&entry).await.unwrap();

        let deferred_at = Instant::now();
        // Grace after grace, the owner is still alive: nothing is embedded and
        // the document stays in the queue against the owner leaving later.
        for i in 1..=3 {
            let embedded = worker.drain_deferred(deferred_at + FOREIGN_GRACE * i).await;
            assert_eq!(embedded, 0, "a non-owner must not embed");
            assert_eq!(worker.deferred.len(), 1, "held, not dropped, while the owner is alive");
        }
        assert_eq!(
            fake.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "no provider call may happen off-owner"
        );
        let counters = worker.counters();
        assert_eq!(counters.skipped_not_owned.load(std::sync::atomic::Ordering::SeqCst), 0);

        // Past the age cap the document is the owner's alone, and the queue
        // does not keep a healthy cluster's whole history.
        let embedded = worker.drain_deferred(deferred_at + DEFERRAL_MAX_AGE + FOREIGN_GRACE).await;
        assert_eq!(embedded, 0);
        assert!(worker.deferred.is_empty(), "let go once older than DEFERRAL_MAX_AGE");
        assert_eq!(counters.skipped_not_owned.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_backfill_is_skipped_when_another_node_owns_the_collection() {
        // A ConfigureVectors entry replicates to every member. Without the
        // ownership gate each of them ran the same full-collection scan —
        // three complete corpora through the provider for one collection.
        let (engine, _coll, mut worker, _dir) = setup_with_history(3).await;
        worker.set_owner_check(Box::new(|_| false));
        let entry = last_entry(&engine);

        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Skipped);

        let counters = worker.counters();
        assert!(counters.skipped_not_owned.load(std::sync::atomic::Ordering::SeqCst) >= 1);
        assert_eq!(
            counters.documents_embedded.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "an owned-elsewhere backfill must not embed anything"
        );
        // And the fingerprint stays unwritten, so if ownership moves here
        // before any other node's vectors arrive, a later entry can still
        // trigger this node's own scan.
    }

    #[tokio::test]
    async fn without_an_owner_check_everything_is_owned() {
        // Single-node deployments never install a check; they must keep the
        // pre-ownership behaviour exactly — including picking up documents
        // whose writer vanished, which is what makes deferral lossless.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let outcome = worker.process(&as_if_written_elsewhere(last_entry(&engine))).await.unwrap();
        assert!(matches!(outcome, Outcome::Embedded { .. }), "owned, so embedded at once");
        assert!(worker.deferred.is_empty());
        assert_eq!(worker.drain_deferred(Instant::now() + FOREIGN_GRACE).await, 0);
        let counters = worker.counters();
        assert_eq!(
            counters.documents_embedded.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the default must be full ownership"
        );
        assert_eq!(
            counters.chunks_embedded.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "\"hello world\" is eleven characters; one chunk under max_chars = 20"
        );
        assert_eq!(counters.skipped_not_owned.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_deferred_document_costs_nothing_once_its_vectors_arrive() {
        // The case the deferral exists for: by the time the grace period is up
        // the originator's vectors have replicated, so the re-check finds them
        // current and no provider is called at all.
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let owner = switchable_owner(&mut worker, false);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);

        // Stand in for replication: the owner's vectors land before the deadline.
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let stamp =
            engine.document_stamp(&coll, &kimmy_core::DocId::String("a".into())).unwrap().unwrap();
        engine
            .put_vectors(
                &shadow,
                &kimmy_core::DocId::String("a".into()),
                &[VectorRecord {
                    source: kimmy_core::DocId::String("a".into()),
                    chunk: 0,
                    source_hlc: stamp.hlc,
                    source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                    source_epoch: kimmy_core::Epoch::ZERO,
                    source_lives: Vec::new(),
                    marker: false,
                    set: stamp.hlc,
                    source_oldest: None,
                    vector: vec![0.1; 4],
                    text: "hello".into(),
                    config: None,
                    text_fp: None,
                }],
            )
            .unwrap();

        // Ownership moves here after the old owner's vectors landed: the
        // re-check finds them current and calls nobody.
        owner.store(true, std::sync::atomic::Ordering::SeqCst);
        let embedded = worker.drain_deferred(Instant::now() + FOREIGN_GRACE).await;

        assert_eq!(embedded, 0);
        assert!(worker.deferred.is_empty());
        assert_eq!(
            fake.calls.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "the whole point: the duplicate provider call never happens"
        );
    }

    #[tokio::test]
    async fn a_deferral_is_not_due_before_its_grace_has_passed() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, false);

        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let entry = as_if_written_elsewhere(last_entry(&engine));
        assert_eq!(worker.process(&entry).await.unwrap(), Outcome::Deferred);

        assert_eq!(worker.drain_deferred(Instant::now()).await, 0, "the owner still has time");
        assert_eq!(fake.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    /// A collection whose ownership moves to this member is rescanned once the
    /// move has held, and not before; a move that reverses first resets, and a
    /// collection owned at first sight is never rescanned for it (ADR-201).
    #[tokio::test]
    async fn a_gained_collection_is_rescanned_once_the_move_has_held_and_not_before() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let owner = switchable_owner(&mut worker, false);
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        engine.insert(&coll, bson::doc! { "_id": "b", "title": "hello", "body": "again" }).unwrap();
        let t0 = Instant::now();
        let on = |secs: u64| t0 + Duration::from_secs(secs);
        let flip = |to: bool| owner.store(to, std::sync::atomic::Ordering::SeqCst);

        // First sight, not owned: the baseline.
        worker.rescan_gained(t0).await.unwrap();
        assert_eq!(fake.calls(), 0);
        // The move begins, and has not held.
        flip(true);
        worker.rescan_gained(on(6)).await.unwrap();
        worker.rescan_gained(on(12)).await.unwrap();
        assert_eq!(fake.calls(), 0, "not held for the settle period");
        // It reverses, and comes back: the count starts again.
        flip(false);
        worker.rescan_gained(on(18)).await.unwrap();
        flip(true);
        worker.rescan_gained(on(24)).await.unwrap();
        worker.rescan_gained(on(50)).await.unwrap();
        assert_eq!(fake.calls(), 0, "26 seconds since the gain that held: still short");
        // Held long enough: the collection is rescanned, once.
        worker.rescan_gained(on(56)).await.unwrap();
        let after = fake.calls();
        assert!(after >= 1, "the gained collection was rescanned");
        // Written after the rescan and left to a stream this test does not run,
        // so a second rescan would embed it: the calls count rescans.
        engine
            .insert(&coll, bson::doc! { "_id": "c", "title": "written", "body": "after" })
            .unwrap();
        for secs in [62u64, 90, 200] {
            worker.rescan_gained(on(secs)).await.unwrap();
        }
        assert_eq!(fake.calls(), after, "and once, not again after another settle period");
    }

    /// A collection owned at the first evaluation after a start is a gain, since
    /// what was deferred before the start is gone with the process: rescanned
    /// once the settle has passed, and once only. One first seen later, created
    /// while the worker runs, is the stream's to cover. A worker with no
    /// ownership check owns everything and never re-evaluates.
    #[tokio::test]
    async fn a_collection_owned_at_the_first_sight_after_a_start_is_rescanned_once() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let t0 = Instant::now();
        let on = |secs: u64| t0 + Duration::from_secs(secs);
        // No check installed: nothing to evaluate.
        assert!(!worker.ownership_due(t0));
        worker.rescan_gained(t0).await.unwrap();
        let _owner = switchable_owner(&mut worker, true);
        assert!(worker.ownership_due(t0));
        for secs in [0u64, 6, 29] {
            worker.rescan_gained(on(secs)).await.unwrap();
        }
        assert_eq!(fake.calls(), 0, "not before the settle");
        // A collection first seen after the start, owned: not a gain.
        engine.create_collection("app", "later").unwrap();
        engine.configure_vectors("app", "later", config(&["title"])).unwrap();
        let later = engine.get_collection("app", "later").unwrap();
        worker.set_provider(later.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        engine.insert(&later, bson::doc! { "_id": "l", "title": "later" }).unwrap();
        worker.rescan_gained(on(30)).await.unwrap();
        assert_eq!(fake.calls(), 1, "the collection owned since the start, rescanned");
        // Written after the rescan, and left to a stream this test does not run:
        // a second rescan of either collection would embed it.
        engine
            .insert(&coll, bson::doc! { "_id": "b", "title": "written", "body": "after" })
            .unwrap();
        for secs in [36u64, 62, 100, 200] {
            worker.rescan_gained(on(secs)).await.unwrap();
        }
        assert_eq!(fake.calls(), 1, "once, and the later collection never");
        assert!(!worker.ownership_due(on(200)), "just asked");
        assert!(worker.ownership_due(on(206)));
    }

    /// Shorten the ownership re-evaluation, so a running worker can be driven
    /// through a gain in a test.
    fn quick_ownership(worker: &mut EmbeddingWorker) {
        worker.ownership_tick = Duration::from_millis(20);
        worker.ownership_settle = Duration::from_millis(200);
    }

    /// Wait up to five seconds for `doc` to have vectors, and answer how many.
    async fn vectors_within(engine: &Engine, doc: &kimmy_core::DocId) -> usize {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for _ in 0..1_000 {
            let found = engine.get_vectors(&shadow, doc).unwrap().len();
            if found > 0 {
                return found;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        0
    }

    /// The gap a restart opened (ADR-201): a worker that did not own the
    /// collection deferred a document, and its recorded position passed it. The
    /// process ends, and the deferral with it. A restarted worker that owns the
    /// collection from its first sight resumes after the document, so the stream
    /// never hands it over; the rescan of a collection owned at first sight is
    /// what embeds it, well inside the deferral's own grace.
    #[tokio::test]
    async fn a_restarted_owner_embeds_what_was_deferred_before_the_restart() {
        let (engine, coll, mut first, _dir) = setup().await;
        first.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut first, false);
        let running = tokio::spawn(async move { first.run().await });
        let d = engine
            .insert(&coll, bson::doc! { "_id": "d", "title": "hello", "body": "world" })
            .unwrap();
        position_reaches(&engine, last_entry(&engine).stamp).await;
        running.abort();
        let _ = running.await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &d).unwrap().is_empty(), "deferred, not embedded");

        let mut second = EmbeddingWorker::new(Arc::clone(&engine));
        second.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut second, true);
        quick_ownership(&mut second);
        let running = tokio::spawn(async move { second.run().await });
        let embedded = vectors_within(&engine, &d).await;
        running.abort();
        assert_eq!(embedded, 1, "the document deferred before the restart is embedded after it");
    }

    /// And without a restart: a running worker that gains a collection rescans
    /// it once the gain has held, from its own loop, so a document it deferred
    /// while another member owned the collection is embedded well before the
    /// deferral's grace would have.
    #[tokio::test]
    async fn a_running_worker_rescans_a_collection_whose_ownership_it_gains() {
        let (engine, coll, mut worker, _dir) = setup().await;
        worker.set_provider(coll.id.0, FakeProvider::new(4));
        let owner = switchable_owner(&mut worker, false);
        quick_ownership(&mut worker);
        let running = tokio::spawn(async move { worker.run().await });
        let d = engine
            .insert(&coll, bson::doc! { "_id": "d", "title": "hello", "body": "world" })
            .unwrap();
        position_reaches(&engine, last_entry(&engine).stamp).await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &d).unwrap().is_empty(), "deferred, not embedded");
        owner.store(true, std::sync::atomic::Ordering::SeqCst);
        let embedded = vectors_within(&engine, &d).await;
        running.abort();
        assert_eq!(embedded, 1, "the gained collection is rescanned by the running worker");
    }

    /// A member that has never scanned the collection: it did not own it when
    /// its vectors were configured, so it skipped that backfill and holds no
    /// fingerprint. Ten documents then get current vectors (as the owner's would
    /// replicate), by a worker that owns the collection for each one. Answers the
    /// documents' ids.
    async fn current_without_a_fingerprint(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
    ) -> Vec<kimmy_core::DocId> {
        let mut bystander = EmbeddingWorker::new(Arc::clone(engine));
        bystander.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut bystander, false);
        assert_eq!(bystander.process(&configured_entry(engine)).await.unwrap(), Outcome::Skipped);
        let mut owner = EmbeddingWorker::new(Arc::clone(engine));
        owner.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut owner, true);
        let mut ids = Vec::new();
        for i in 0..10 {
            let id = engine
                .insert(
                    coll,
                    bson::doc! { "_id": format!("d{i}"), "title": "hello", "body": "world" },
                )
                .unwrap();
            let entry = as_if_written_elsewhere(last_entry(engine));
            assert!(matches!(owner.process(&entry).await.unwrap(), Outcome::Embedded { .. }));
            ids.push(id);
        }
        ids
    }

    /// A worker, restarted, that owns the collection from its first sight: its
    /// rescan runs after the settle, and `fake` counts what it sends.
    async fn rescan_at_first_sight(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
    ) -> Arc<FakeProvider> {
        let mut restarted = EmbeddingWorker::new(Arc::clone(engine));
        let fake = FakeProvider::new(4);
        restarted.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut restarted, true);
        let t0 = Instant::now();
        restarted.rescan_gained(t0).await.unwrap();
        restarted.rescan_gained(t0 + Duration::from_secs(31)).await.unwrap();
        fake
    }

    /// The cost the ownership rescan must not have: on a member with no
    /// fingerprint, current documents are read and not sent to the provider.
    /// Forcing them would re-embed the whole collection on every member that
    /// gains it, and again after any stop mid-scan. Nor does the rescan record a
    /// fingerprint it did not earn.
    #[tokio::test]
    async fn an_ownership_rescan_sends_no_current_document_on_a_member_that_never_scanned() {
        let (engine, coll, _worker, _dir) = setup().await;
        current_without_a_fingerprint(&engine, &coll).await;
        assert_eq!(engine.vector_fingerprint(coll.id).unwrap(), None, "the fixture's premise");
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls(), 0, "every document was current");
        assert_eq!(
            engine.vector_fingerprint(coll.id).unwrap(),
            None,
            "a rescan that trusted staleness attests no configuration"
        );
    }

    /// And the rescan still does its work there: a document whose vectors are
    /// stale is re-embedded, and only it.
    #[tokio::test]
    async fn an_ownership_rescan_re_embeds_a_stale_document_on_a_member_that_never_scanned() {
        let (engine, coll, _worker, _dir) = setup().await;
        let ids = current_without_a_fingerprint(&engine, &coll).await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let config = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        // Changed and never embedded since: its vectors are behind it.
        engine
            .replace(
                &coll,
                &ids[3],
                bson::doc! { "_id": "d3", "title": "changed", "body": "since" },
                false,
            )
            .unwrap();
        let stamp = engine.document_stamp(&coll, &ids[3]).unwrap().unwrap();
        let stale = || {
            let fingerprint = config.fingerprint();
            let held = engine.get(&coll, &ids[3]).unwrap().unwrap();
            let version = source_version(stamp.hlc, &held, &config);
            engine.vectors_are_stale(&shadow, &ids[3], version, fingerprint, Unstamped::ByVersion)
        };
        assert!(stale().unwrap());
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls(), 1, "one provider call, for the stale document");
        assert!(!stale().unwrap(), "re-embedded");
        assert_eq!(fake.inputs.lock().unwrap().iter().filter(|t| t.contains("hello")).count(), 0);
    }

    /// A member that recorded a completed scan under a configuration that has
    /// since changed, and whose stream has not passed the change (so it has not
    /// forgotten what it recorded), is behind: its ownership rescan re-embeds
    /// every document whose records cannot say which configuration made them
    /// (they carry no fingerprint), and then records the configuration it scanned
    /// under.
    #[tokio::test]
    async fn an_ownership_rescan_forces_on_a_member_whose_recorded_configuration_changed() {
        let (engine, coll, _worker, _dir) = setup().await;
        let ids = current_without_a_fingerprint(&engine, &coll).await;
        without_a_fingerprint(&engine, &ids);
        engine.put_vector_fingerprint(coll.id, 0x0bad_c0de).unwrap();
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert!(fake.calls() >= 1, "every document is sent again");
        assert_eq!(fake.inputs.lock().unwrap().iter().filter(|t| t.contains("hello")).count(), 10);
        let config = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        assert_eq!(engine.vector_fingerprint(coll.id).unwrap(), Some(config.fingerprint()));
    }

    /// A lost position's recovery scans every owned collection; the first
    /// evaluation after it does not rescan them again as first sights.
    #[tokio::test]
    async fn a_collection_the_recovery_just_scanned_is_not_rescanned_as_a_first_sight() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, true);
        engine.insert(&coll, bson::doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        worker.rescan_owned().await.unwrap();
        let after = fake.calls();
        assert!(after >= 1, "the recovery embedded the collection");
        // Left to a stream this test does not run, so a rescan would embed it.
        engine
            .insert(&coll, bson::doc! { "_id": "b", "title": "written", "body": "after" })
            .unwrap();
        let t0 = Instant::now();
        for secs in [0u64, 31, 62] {
            worker.rescan_gained(t0 + Duration::from_secs(secs)).await.unwrap();
        }
        assert_eq!(fake.calls(), after, "not scanned twice");
    }

    /// A member that owned the collection when its vectors were configured
    /// recorded that configuration; the configuration then changed while another
    /// member owned it, and that member's re-embed replicated here. When this
    /// member gains the collection back its vectors are current, so its rescan
    /// sends nothing: skipping the new configuration's backfill forgot the old
    /// fingerprint, which would otherwise read as this member being behind.
    #[tokio::test]
    async fn a_fingerprint_from_before_a_configuration_backfilled_elsewhere_forces_nothing() {
        let (engine, coll, _worker, _dir) = setup().await;
        // Recorded under an earlier configuration.
        engine.put_vector_fingerprint(coll.id, 0x0bad_c0de).unwrap();
        // The new configuration's entry reaches this member as a non-owner, and
        // the owner's vectors under it replicate here.
        current_without_a_fingerprint(&engine, &coll).await;
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls(), 0, "every document was current");
    }

    // -----------------------------------------------------------------------
    // The configuration a record carries (ADR-203)
    // -----------------------------------------------------------------------

    /// Rewrite each document's records without a configuration fingerprint, as
    /// a client's are stored.
    fn without_a_fingerprint(engine: &Engine, ids: &[kimmy_core::DocId]) {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for id in ids {
            let records: Vec<VectorRecord> = engine
                .get_vectors(&shadow, id)
                .unwrap()
                .into_iter()
                .map(|r| VectorRecord { config: None, ..r })
                .collect();
            assert!(!records.is_empty(), "{id} has vectors to rewrite");
            engine.put_vectors(&shadow, id, &records).unwrap();
        }
    }

    /// The configuration fingerprint a document's records carry: one, since a
    /// chunk set is written whole.
    fn made_under(engine: &Engine, id: &kimmy_core::DocId) -> Option<u64> {
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let records = engine.get_vectors(&shadow, id).unwrap();
        assert!(!records.is_empty(), "{id} has vectors");
        let configs: std::collections::BTreeSet<Option<u64>> =
            records.iter().map(|r| r.config).collect();
        assert_eq!(configs.len(), 1, "{id}'s chunks disagree: {configs:?}");
        records[0].config
    }

    /// A provider whose first `good` calls succeed and whose every later call
    /// fails the way a provider that went away does, retryably, so a scan of
    /// it is cut short at the failing batch: an owner that leaves a scan
    /// part-way, as one that was stopped there does.
    struct GoesAway {
        inner: Arc<FakeProvider>,
        good: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl EmbeddingProvider for GoesAway {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            use std::sync::atomic::Ordering;
            if self
                .good
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .is_err()
            {
                return Err(VectorError::Transport {
                    provider: "fake",
                    kind: TransportKind::Reset,
                    detail: "gone".into(),
                });
            }
            self.inner.embed(texts).await
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// What an owner that stopped part-way through a reindex leaves: ten
    /// documents embedded under configuration A by its owner, which recorded a
    /// completed scan under A; the configuration changes to B (a document
    /// prefix, so what is sent under B is told apart by its input); the owner's
    /// backfill of B re-embeds one batch of four and is stopped, the provider
    /// gone. Answers the documents' ids, the two fingerprints and B's entry.
    async fn an_interrupted_reindex(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
    ) -> (Vec<kimmy_core::DocId>, u64, u64, kimmy_core::OplogEntry) {
        let a = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        let mut owner = EmbeddingWorker::new(Arc::clone(engine));
        owner.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut owner, true);
        let mut ids = Vec::new();
        for i in 0..10 {
            let id = engine
                .insert(
                    coll,
                    bson::doc! { "_id": format!("d{i}"), "title": "hello", "body": format!("doc{i}") },
                )
                .unwrap();
            assert!(matches!(
                owner.process(&last_entry(engine)).await.unwrap(),
                Outcome::Embedded { .. }
            ));
            ids.push(id);
        }
        engine.put_vector_fingerprint(coll.id, a.fingerprint()).unwrap();

        let b = VectorConfig { document_prefix: Some("passage: ".into()), ..a.clone() };
        engine.configure_vectors("app", "docs", b.clone()).unwrap();
        let entry = configured_entry(engine);
        let mut stopping = EmbeddingWorker::new(Arc::clone(engine));
        stopping.set_batching(BatchSettings { max_chunks: 4, ..Default::default() });
        let goes_away = GoesAway { inner: FakeProvider::new(4), good: 1.into() };
        stopping.set_provider(coll.id.0, Arc::new(goes_away));
        switchable_owner(&mut stopping, true);
        let replayed = entry.clone();
        let running = tokio::spawn(async move { stopping.process(&replayed).await });
        let deadline = Instant::now() + Duration::from_secs(10);
        while ids.iter().filter(|id| made_under(engine, id) == Some(b.fingerprint())).count() < 4 {
            assert!(Instant::now() < deadline, "the owner's first batch never landed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            running.await.unwrap().unwrap(),
            Outcome::Backfilled { embedded: 4 },
            "cut short at the batch the provider failed, not finished"
        );
        let under_b = ids.iter().filter(|id| made_under(engine, id) == Some(b.fingerprint()));
        assert_eq!(under_b.count(), 4, "one batch re-embedded under B");
        let under_a = ids.iter().filter(|id| made_under(engine, id) == Some(a.fingerprint()));
        assert_eq!(under_a.count(), 6, "and six left under A");
        assert_eq!(
            engine.vector_fingerprint(coll.id).unwrap(),
            Some(a.fingerprint()),
            "an unfinished scan attests nothing"
        );
        (ids, a.fingerprint(), b.fingerprint(), entry)
    }

    /// The finding ADR-203 closes. The owner of a collection stops part-way
    /// through re-embedding it under a new configuration, after the other
    /// members' streams passed the configuration's entry, which made each of
    /// them forget any scan it had recorded. The member that takes over has no
    /// fingerprint, so its rescan trusts per-document staleness: before
    /// records said which configuration made them, the six documents still
    /// under the old one looked current and kept the old model's vectors, with
    /// nothing said. Now it re-embeds exactly those six under the new
    /// configuration, and sends nothing for the four the owner had reached.
    #[tokio::test]
    async fn a_reindex_its_owner_left_part_way_is_finished_by_the_member_that_takes_over() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, a, b, _) = an_interrupted_reindex(&engine, &coll).await;
        let reached: Vec<String> = ids
            .iter()
            .filter(|id| made_under(&engine, id) == Some(b))
            .map(|id| id.to_string())
            .collect();
        // What the member taking over holds: no fingerprint, forgotten when its
        // stream skipped the owner's backfill.
        engine.clear_vector_fingerprint(coll.id).unwrap();

        let fake = rescan_at_first_sight(&engine, &coll).await;
        let inputs = fake.inputs.lock().unwrap().clone();
        assert_eq!(inputs.len(), 6, "the six documents still under A, one chunk each: {inputs:?}");
        assert!(inputs.iter().all(|t| t.starts_with("passage: hello")), "under B: {inputs:?}");
        for id in &reached {
            let body = id.trim_start_matches('d');
            assert!(
                !inputs.iter().any(|t| t.ends_with(&format!("doc{body}"))),
                "{id} was already under B, and was sent again: {inputs:?}"
            );
        }
        for id in &ids {
            assert_eq!(made_under(&engine, id), Some(b), "{id} is under B now");
            assert_ne!(made_under(&engine, id), Some(a));
        }
        assert_eq!(
            engine.vector_fingerprint(coll.id).unwrap(),
            None,
            "a trusting rescan attests nothing"
        );
    }

    /// The owner restarts and its stream replays the configuration's entry,
    /// since the scan never completed: the forced scan sends only the documents
    /// it had not reached, since what it re-embedded before it stopped says it
    /// was made under the new configuration. It sent them all again before.
    #[tokio::test]
    async fn an_owner_replaying_its_interrupted_reindex_sends_only_what_it_had_not_reached() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, _, b, entry) = an_interrupted_reindex(&engine, &coll).await;
        let mut restarted = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        restarted.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut restarted, true);
        assert_eq!(restarted.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 6 });
        assert_eq!(fake.inputs.lock().unwrap().len(), 6, "only what the stop left under A");
        assert!(ids.iter().all(|id| made_under(&engine, id) == Some(b)));
        assert_eq!(
            engine.vector_fingerprint(coll.id).unwrap(),
            Some(b),
            "the completed scan attests B"
        );
    }

    /// Every record the worker writes carries the fingerprint of the
    /// configuration it was embedded under, on the stream and in a scan, and
    /// not whatever this member last recorded.
    #[tokio::test]
    async fn every_embed_stamps_its_records_with_the_configuration_it_ran_under() {
        let (engine, coll, _worker, _dir) = setup().await;
        let config = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        engine.put_vector_fingerprint(coll.id, 0x0bad_c0de).unwrap();
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        owner.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut owner, true);
        let streamed = engine
            .insert(
                &coll,
                bson::doc! { "_id": "s", "title": "a title long enough", "body": "to cut in two" },
            )
            .unwrap();
        assert!(matches!(
            owner.process(&last_entry(&engine)).await.unwrap(),
            Outcome::Embedded { .. }
        ));
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &streamed).unwrap().len() > 1, "several chunks");
        assert_eq!(made_under(&engine, &streamed), Some(config.fingerprint()));

        let scanned = engine
            .insert(&coll, bson::doc! { "_id": "b", "title": "hello", "body": "world" })
            .unwrap();
        owner.rescan_owned().await.unwrap();
        assert_eq!(made_under(&engine, &scanned), Some(config.fingerprint()));
        assert_eq!(made_under(&engine, &streamed), Some(config.fingerprint()));
    }

    /// Records with no fingerprint are judged by their version where nothing
    /// says the configuration changed: an ownership rescan and a replayed entry
    /// send nothing for current ones, and a changed document is still
    /// re-embedded. Reading them as stale would re-embed every such record, on
    /// every member that gains the collection.
    #[tokio::test]
    async fn records_without_a_fingerprint_are_judged_by_their_version() {
        let (engine, coll, _worker, _dir) = setup().await;
        let ids = current_without_a_fingerprint(&engine, &coll).await;
        without_a_fingerprint(&engine, &ids);
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls(), 0, "every document was current by its version");
        assert!(ids.iter().all(|id| made_under(&engine, id).is_none()), "and nothing rewritten");

        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        let replay = FakeProvider::new(4);
        owner.set_provider(coll.id.0, Arc::clone(&replay) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        let entry = engine
            .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .into_iter()
            .find(|e| e.doc_id.as_ref() == Some(&ids[0]))
            .expect("d0's insert");
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Skipped, "a replay is a no-op");
        assert_eq!(replay.calls(), 0);

        engine
            .replace(
                &coll,
                &ids[3],
                bson::doc! { "_id": "d3", "title": "changed", "body": "since" },
                false,
            )
            .unwrap();
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.inputs.lock().unwrap().clone(), vec!["changed\n\nsince".to_string()]);
        let config = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        assert_eq!(made_under(&engine, &ids[3]), Some(config.fingerprint()));
    }

    /// A member behind a configuration change (it recorded a scan under an
    /// earlier one) forces only records that cannot say which configuration
    /// made them: the ones the owner already re-embedded under the current
    /// configuration are not sent again.
    #[tokio::test]
    async fn a_forced_rescan_sends_no_record_made_under_the_current_configuration() {
        let (engine, coll, _worker, _dir) = setup().await;
        current_without_a_fingerprint(&engine, &coll).await;
        engine.put_vector_fingerprint(coll.id, 0x0bad_c0de).unwrap();
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls(), 0, "every record was made under the current configuration");
        let config = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        assert_eq!(engine.vector_fingerprint(coll.id).unwrap(), Some(config.fingerprint()));
    }

    /// A `byo` collection is the client's: no scan touches its records, stamped
    /// or not. What its stamp is for is a later switch to a server-side
    /// provider, after which any member's rescan reads the client's records as
    /// made under another configuration and re-embeds them.
    #[tokio::test]
    async fn a_byo_collection_is_left_alone_until_the_server_embeds_it() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let served = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        let byo = VectorConfig { provider: ProviderConfig::Byo {}, ..served.clone() };
        engine.configure_vectors("app", "docs", byo.clone()).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut ids = Vec::new();
        for (i, config) in [Some(byo.fingerprint()), None].into_iter().enumerate() {
            let id = engine
                .insert(
                    &coll,
                    bson::doc! { "_id": format!("c{i}"), "title": "client", "body": "text" },
                )
                .unwrap();
            let stamp = engine.document_stamp(&coll, &id).unwrap().unwrap();
            let record = VectorRecord {
                source: id.clone(),
                chunk: 0,
                source_hlc: stamp.hlc,
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: stamp.hlc,
                source_oldest: None,
                vector: vec![1.0, 0.0, 0.0, 0.0],
                text: "client".into(),
                config,
                text_fp: None,
            };
            engine.put_vectors(&shadow, &id, &[record]).unwrap();
            ids.push(id);
        }
        let before: Vec<_> =
            ids.iter().map(|id| engine.get_vectors(&shadow, id).unwrap()).collect();
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut worker, true);
        worker.rescan_owned().await.unwrap();
        assert_eq!(worker.process(&configured_entry(&engine)).await.unwrap(), Outcome::Skipped);
        let fake_rescan = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.calls() + fake_rescan.calls(), 0, "nothing sent for a byo collection");
        let after: Vec<_> = ids.iter().map(|id| engine.get_vectors(&shadow, id).unwrap()).collect();
        assert_eq!(after, before, "and nothing rewritten");

        engine.configure_vectors("app", "docs", served.clone()).unwrap();
        engine.clear_vector_fingerprint(coll.id).unwrap();
        let fake = rescan_at_first_sight(&engine, &coll).await;
        assert_eq!(fake.inputs.lock().unwrap().len(), 1, "the stamped client record, alone");
        assert_eq!(made_under(&engine, &ids[0]), Some(served.fingerprint()));
        assert_eq!(made_under(&engine, &ids[1]), None, "an unstamped one is trusted by version");
    }

    /// A provider that takes its time over every call, so that two members'
    /// scans overlap in time as they do on a real cluster.
    struct Slow {
        inner: Arc<FakeProvider>,
        delay: Duration,
    }

    #[async_trait]
    impl EmbeddingProvider for Slow {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            tokio::time::sleep(self.delay).await;
            self.inner.embed(texts).await
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// A worker for the collection, batching four documents to a call through
    /// a provider that takes 100 ms, and `fake` counting what it sends.
    fn a_slow_worker(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
        owner: bool,
    ) -> (EmbeddingWorker, Arc<FakeProvider>, Arc<std::sync::atomic::AtomicBool>) {
        let mut worker = EmbeddingWorker::new(Arc::clone(engine));
        worker.set_batching(BatchSettings { max_chunks: 4, ..Default::default() });
        let fake = FakeProvider::new(4);
        let slow = Slow { inner: Arc::clone(&fake), delay: Duration::from_millis(100) };
        worker.set_provider(coll.id.0, Arc::new(slow));
        let flag = switchable_owner(&mut worker, owner);
        (worker, fake, flag)
    }

    /// A provider that makes the owner check read false from the `after`th call
    /// on, so the change of ownership lands at a batch of the caller's choosing
    /// and not at a time: the scan asks again before each batch, and the one
    /// after this call's is the first to read it.
    struct LosesOwnershipAt {
        inner: Arc<FakeProvider>,
        calls: std::sync::atomic::AtomicUsize,
        after: usize,
        owns: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl EmbeddingProvider for LosesOwnershipAt {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if call == self.after {
                self.owns.store(false, std::sync::atomic::Ordering::SeqCst);
            }
            self.inner.embed(texts).await
        }

        fn dim(&self) -> usize {
            self.inner.dim()
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// A worker for the collection, batching four documents to a call, whose
    /// owner check turns false during the `after`th provider call. Answers the
    /// worker and the flag, which reads true until then.
    fn a_worker_that_loses_the_collection_at(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
        after: usize,
    ) -> (EmbeddingWorker, Arc<std::sync::atomic::AtomicBool>) {
        let mut worker = EmbeddingWorker::new(Arc::clone(engine));
        worker.set_batching(BatchSettings { max_chunks: 4, ..Default::default() });
        let owns = switchable_owner(&mut worker, true);
        let provider = LosesOwnershipAt {
            inner: FakeProvider::new(4),
            calls: std::sync::atomic::AtomicUsize::new(0),
            after,
            owns: Arc::clone(&owns),
        };
        worker.set_provider(coll.id.0, Arc::new(provider));
        (worker, owns)
    }

    /// Forty documents embedded under configuration A, then reconfigured to B
    /// (a document prefix). The owner O starts B's backfill; 250 ms in, the
    /// collection's ownership moves to N, whose rescan of it (after the
    /// settle) runs while O's scan does. Answers what each sent, once both are
    /// done.
    async fn ownership_moves_during_a_reindex(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
        before_043: bool,
    ) -> (Vec<kimmy_core::DocId>, u64, Arc<FakeProvider>, Arc<FakeProvider>) {
        let a = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        let mut first = EmbeddingWorker::new(Arc::clone(engine));
        first.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut first, true);
        let mut ids = Vec::new();
        for i in 0..40 {
            let id = engine
                .insert(
                    coll,
                    bson::doc! { "_id": format!("d{i:02}"), "title": "hello", "body": format!("doc{i}") },
                )
                .unwrap();
            assert!(matches!(
                first.process(&last_entry(engine)).await.unwrap(),
                Outcome::Embedded { .. }
            ));
            ids.push(id);
        }
        if before_043 {
            without_a_fingerprint(engine, &ids);
        }
        let b = VectorConfig { document_prefix: Some("passage: ".into()), ..a };
        engine.configure_vectors("app", "docs", b.clone()).unwrap();
        let entry = configured_entry(engine);

        let (mut old_owner, sent_by_old, owns) = a_slow_worker(engine, coll, true);
        let backfill = tokio::spawn(async move { old_owner.process(&entry).await });
        tokio::time::sleep(Duration::from_millis(250)).await;
        owns.store(false, std::sync::atomic::Ordering::SeqCst);
        let (mut new_owner, sent_by_new, _) = a_slow_worker(engine, coll, true);
        let t0 = Instant::now();
        new_owner.rescan_gained(t0).await.unwrap();
        new_owner.rescan_gained(t0 + Duration::from_secs(31)).await.unwrap();
        backfill.await.unwrap().unwrap();
        (ids, b.fingerprint(), sent_by_old, sent_by_new)
    }

    /// The owner of a reindex that loses the collection part-way stops at the
    /// next batch and records nothing; the new owner finishes the rest. When the
    /// old owner scanned on, both walked the same documents in the same order,
    /// each sending what the other had not yet stored: about 72 provider inputs
    /// for 40 documents, where one batch of overlap is the bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_scan_stops_when_its_collection_moves_to_another_member() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, old, new) = ownership_moves_during_a_reindex(&engine, &coll, false).await;
        let (by_old, by_new) = (old.inputs.lock().unwrap().len(), new.inputs.lock().unwrap().len());
        assert!(by_old > 0 && by_new > 0, "each sent some: {by_old} and {by_new}");
        assert!(by_old + by_new <= 40 + 4, "{by_old} + {by_new} inputs for 40 documents");
        for id in &ids {
            assert_eq!(made_under(&engine, id), Some(b), "{id} is under B");
        }
        assert_eq!(
            engine.vector_fingerprint(coll.id).unwrap(),
            None,
            "a scan that handed the collection over attests nothing"
        );
    }

    /// Records with no fingerprint are the exception: the new owner's rescan
    /// trusts them by version, so the old owner's forced scan goes on for them
    /// after it loses the collection, and they still end up under B, each
    /// sent once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forced_scan_that_loses_its_collection_still_embeds_what_the_new_owner_trusts() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, old, new) = ownership_moves_during_a_reindex(&engine, &coll, true).await;
        let (by_old, by_new) = (old.inputs.lock().unwrap().len(), new.inputs.lock().unwrap().len());
        assert_eq!((by_old, by_new), (40, 0), "the old owner, alone, once each");
        for id in &ids {
            assert_eq!(made_under(&engine, id), Some(b), "{id} is under B");
        }
        assert_eq!(engine.vector_fingerprint(coll.id).unwrap(), None);
    }

    /// A provider that fails every call the same way: a whole collection's
    /// failure, not any document's.
    struct Fails(fn() -> VectorError);

    #[async_trait]
    impl EmbeddingProvider for Fails {
        async fn embed(&self, _texts: &[String]) -> Result<Vec<Vec<f32>>> {
            Err((self.0)())
        }

        fn dim(&self) -> usize {
            4
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// `n` documents embedded under the setup's configuration A by an owner
    /// with `fake`, and the collection reconfigured to `b` (from A). Answers
    /// the ids and B's entry.
    async fn embedded_then_reconfigured(
        engine: &Arc<Engine>,
        coll: &CollectionMeta,
        bodies: &[&str],
        b: impl FnOnce(VectorConfig) -> VectorConfig,
    ) -> (Vec<kimmy_core::DocId>, VectorConfig, kimmy_core::OplogEntry) {
        let a = engine.get_collection("app", "docs").unwrap().vector.unwrap();
        let mut first = EmbeddingWorker::new(Arc::clone(engine));
        first.set_provider(coll.id.0, FakeProvider::new(4));
        switchable_owner(&mut first, true);
        let mut ids = Vec::new();
        for (i, body) in bodies.iter().enumerate() {
            let id = engine
                .insert(
                    coll,
                    bson::doc! { "_id": format!("d{i:02}"), "title": "hi", "body": *body },
                )
                .unwrap();
            assert!(matches!(
                first.process(&last_entry(engine)).await.unwrap(),
                Outcome::Embedded { .. }
            ));
            ids.push(id);
        }
        let b = b(a);
        engine.configure_vectors("app", "docs", b.clone()).unwrap();
        (ids, b, configured_entry(engine))
    }

    /// The reviewer's probe: B moves only the provider's endpoint, and the new
    /// provider fails every call (its key is not set on this member, or it
    /// answers 400 to every input, a field the model does not take, say). No
    /// document is at fault, so none loses the vectors it has, which are A's
    /// and may be perfectly good. Removing them on a refusal wiped every
    /// document's vectors, and the delete replicated to every member. A lone
    /// document refused as input proves nothing either: nothing showed the
    /// provider works.
    #[tokio::test]
    async fn a_failure_no_document_is_shown_to_cause_removes_nothing() {
        let (engine, coll, _worker, _dir) = setup().await;
        let bodies: Vec<String> = (0..40).map(|i| format!("doc{i}")).collect();
        let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let (ids, _, entry) =
            embedded_then_reconfigured(&engine, &coll, &bodies, |a| VectorConfig {
                provider: ProviderConfig::Ollama {
                    model: "m".into(),
                    endpoint: "http://localhost:2".into(),
                },
                ..a
            })
            .await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let every: [fn() -> VectorError; 2] = [
            || VectorError::MissingApiKey { var: "K".into() },
            || VectorError::ProviderRejected { provider: "fake", status: 400, detail: "no".into() },
        ];
        for fails in every {
            let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
            owner.set_provider(coll.id.0, Arc::new(Fails(fails)));
            switchable_owner(&mut owner, true);
            assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 0 });
            let kept = ids.iter().filter(|id| !engine.get_vectors(&shadow, id).unwrap().is_empty());
            assert_eq!(kept.count(), 40, "{}: every document keeps its vectors", fails());
        }
    }

    /// And a collection of one document, refused as input: nothing else was
    /// sent, so nothing shows the refusal is the document's.
    #[tokio::test]
    async fn a_lone_document_refused_as_input_keeps_its_vectors() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, _, entry) = embedded_then_reconfigured(&engine, &coll, &["poison"], |a| {
            VectorConfig { document_prefix: Some("passage: ".into()), ..a }
        })
        .await;
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        *fake.poison.lock().unwrap() = Some("poison".into());
        fake.poison_status.store(422, std::sync::atomic::Ordering::SeqCst);
        owner.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 0 });
        assert!(made_under(&engine, &ids[0]).is_some(), "kept");
    }

    /// A document the new provider refuses as input (`422`) between two
    /// documents of its batch that land loses the vectors it held from the old
    /// configuration, which can no longer be replaced; the others are embedded
    /// under the new one.
    #[tokio::test]
    async fn a_document_refused_as_input_between_two_that_land_loses_its_old_vectors() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, entry) =
            embedded_then_reconfigured(&engine, &coll, &["world", "poison", "earth"], |a| {
                VectorConfig { document_prefix: Some("passage: ".into()), ..a }
            })
            .await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        *fake.poison.lock().unwrap() = Some("poison".into());
        fake.poison_status.store(422, std::sync::atomic::Ordering::SeqCst);
        owner.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 2 });
        assert!(engine.get_vectors(&shadow, &ids[1]).unwrap().is_empty(), "A's vectors are gone");
        assert_eq!(made_under(&engine, &ids[0]), Some(b.fingerprint()));
        assert_eq!(made_under(&engine, &ids[2]), Some(b.fingerprint()));
    }

    /// A provider that answers `400` to every call it is not told to serve,
    /// counting calls from zero: one that goes bad, or comes good, part-way.
    struct Phases {
        inner: Arc<FakeProvider>,
        calls: std::sync::atomic::AtomicUsize,
        good: Box<dyn Fn(usize) -> bool + Send + Sync>,
    }

    #[async_trait]
    impl EmbeddingProvider for Phases {
        async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
            let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if !(self.good)(call) {
                return Err(VectorError::ProviderRejected {
                    provider: "fake",
                    status: 400,
                    detail: "INVALID_ARGUMENT".into(),
                });
            }
            self.inner.embed(texts).await
        }

        fn dim(&self) -> usize {
            4
        }

        fn name(&self) -> &'static str {
            "fake"
        }
    }

    /// Forty documents under A, B moving only the endpoint, and a backfill of
    /// B in batches of four through a provider that serves the calls `good`
    /// says. Answers how many documents have no vectors afterwards.
    async fn documents_without_vectors_after(
        good: impl Fn(usize) -> bool + Send + Sync + 'static,
    ) -> usize {
        let (engine, coll, _worker, _dir) = setup().await;
        let bodies: Vec<String> = (0..40).map(|i| format!("doc{i}")).collect();
        let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let (ids, _, entry) =
            embedded_then_reconfigured(&engine, &coll, &bodies, |a| VectorConfig {
                provider: ProviderConfig::Ollama {
                    model: "m".into(),
                    endpoint: "http://localhost:2".into(),
                },
                ..a
            })
            .await;
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        owner.set_batching(BatchSettings { max_chunks: 4, ..Default::default() });
        let phases = Phases { inner: FakeProvider::new(4), calls: 0.into(), good: Box::new(good) };
        owner.set_provider(coll.id.0, Arc::new(phases));
        switchable_owner(&mut owner, true);
        assert!(matches!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { .. }));
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        ids.iter().filter(|id| engine.get_vectors(&shadow, id).unwrap().is_empty()).count()
    }

    /// The reviewer's scenario A: the provider serves two batches and then
    /// answers `400` to everything (a key that expired mid-scan, which Gemini
    /// reports as `400 INVALID_ARGUMENT`). Every later document is refused
    /// alone in a split where nothing landed, so none loses its vectors. A
    /// success earlier in the scan used to count, and 32 of 40 lost theirs.
    #[tokio::test]
    async fn a_provider_that_goes_bad_part_way_through_a_scan_removes_nothing() {
        assert_eq!(documents_without_vectors_after(|call| call < 2).await, 0);
    }

    /// Scenario B: the provider fails a number of calls, then serves. Six
    /// lands on a split's boundary; seven, eight and nine land inside the
    /// second batch's split, after one, two or three of its documents were
    /// refused, and ten after the whole of it. None of the refused documents
    /// has a stored success before it in its split, so none loses its
    /// vectors. A success anywhere in the scan used to count; then one
    /// anywhere in the split did, and d04, d04–d05 and d04–d06 lost theirs.
    #[tokio::test]
    async fn a_provider_that_comes_good_part_way_through_a_scan_removes_nothing() {
        for bad in 6..=10 {
            let lost = documents_without_vectors_after(move |call| call >= bad).await;
            assert_eq!(lost, 0, "after {bad} bad calls");
        }
    }

    /// Going bad inside a split: the first document lands, the second is
    /// refused for itself (`422`), and then the key expires and every later
    /// call is refused (`400`). No refused document has a success after it in
    /// the split, so none loses its vectors, the one refused for itself
    /// included: that fails safe, and it is sent again.
    #[tokio::test]
    async fn a_provider_that_goes_bad_inside_a_split_removes_nothing() {
        struct Expires {
            inner: Arc<FakeProvider>,
            calls: std::sync::atomic::AtomicUsize,
        }

        #[async_trait]
        impl EmbeddingProvider for Expires {
            async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
                let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let status = if texts.iter().any(|t| t.contains("poison")) {
                    422
                } else if call >= 2 {
                    400
                } else {
                    return self.inner.embed(texts).await;
                };
                Err(VectorError::ProviderRejected { provider: "fake", status, detail: "no".into() })
            }

            fn dim(&self) -> usize {
                4
            }

            fn name(&self) -> &'static str {
                "fake"
            }
        }

        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, _, entry) = embedded_then_reconfigured(
            &engine,
            &coll,
            &["world", "poison", "earth", "moon"],
            |a| VectorConfig { document_prefix: Some("passage: ".into()), ..a },
        )
        .await;
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        owner.set_provider(
            coll.id.0,
            Arc::new(Expires { inner: FakeProvider::new(4), calls: 0.into() }),
        );
        switchable_owner(&mut owner, true);
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 1 });
        for id in &ids {
            assert!(made_under(&engine, id).is_some(), "{id} keeps its vectors");
        }
    }

    /// A provider whose answer for the other document of the split has the
    /// wrong number of vectors: `store` refuses it, so it shows nothing about
    /// the refused document, which keeps its vectors.
    #[tokio::test]
    async fn an_answer_store_refuses_is_no_proof() {
        struct Miscounts;

        #[async_trait]
        impl EmbeddingProvider for Miscounts {
            async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
                if texts.iter().any(|t| t.contains("poison")) {
                    return Err(VectorError::ProviderRejected {
                        provider: "fake",
                        status: 422,
                        detail: "no".into(),
                    });
                }
                Ok(vec![vec![1.0, 0.0, 0.0, 0.0]; texts.len() + 1])
            }

            fn dim(&self) -> usize {
                4
            }

            fn name(&self) -> &'static str {
                "fake"
            }
        }

        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, _, entry) =
            embedded_then_reconfigured(&engine, &coll, &["poison", "world"], |a| VectorConfig {
                document_prefix: Some("passage: ".into()),
                ..a
            })
            .await;
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        owner.set_provider(coll.id.0, Arc::new(Miscounts));
        switchable_owner(&mut owner, true);
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 0 });
        assert!(made_under(&engine, &ids[0]).is_some(), "kept");
        assert!(made_under(&engine, &ids[1]).is_some(), "kept");
    }

    /// Within one batch's split too: a batch the provider refuses is taken
    /// apart, the others land, and the refused document loses its old vectors.
    /// A refusal that is not about the input (`401`, `404`) removes nothing
    /// even beside successes, and neither does a refused document whose
    /// vectors are already under the current configuration, only behind it.
    #[tokio::test]
    async fn a_refusal_in_a_batch_removes_only_another_configurations_vectors_of_the_input() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, entry) =
            embedded_then_reconfigured(&engine, &coll, &["world", "poison", "earth"], |a| {
                VectorConfig { document_prefix: Some("passage: ".into()), ..a }
            })
            .await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        *fake.poison.lock().unwrap() = Some("poison".into());
        fake.poison_status.store(401, std::sync::atomic::Ordering::SeqCst);
        owner.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 2 });
        assert!(made_under(&engine, &ids[1]).is_some(), "a 401 is not the document's: kept");

        fake.poison_status.store(0, std::sync::atomic::Ordering::SeqCst);
        engine.clear_vector_fingerprint(coll.id).unwrap();
        assert_eq!(owner.process(&entry).await.unwrap(), Outcome::Backfilled { embedded: 0 });
        assert!(made_under(&engine, &ids[1]).is_some(), "nothing else was sent: kept");
        let change = |changes: &[(usize, &str)]| {
            for (i, body) in changes {
                let replacement =
                    bson::doc! { "_id": ids[*i].to_string(), "title": "hi", "body": *body };
                engine.replace(&coll, &ids[*i], replacement, false).unwrap();
            }
        };
        // Its neighbours on both sides land in the same split.
        change(&[(0, "changed"), (2, "moved")]);
        owner.rescan_owned().await.unwrap();
        assert!(engine.get_vectors(&shadow, &ids[1]).unwrap().is_empty(), "A's vectors are gone");
        assert_eq!(made_under(&engine, &ids[0]), Some(b.fingerprint()));
        assert_eq!(made_under(&engine, &ids[2]), Some(b.fingerprint()));

        // Under B, then changed to text B's provider refuses, between two
        // documents that land: its vectors are behind it, not another
        // configuration's, and stay.
        change(&[(1, "fine")]);
        owner.rescan_owned().await.unwrap();
        assert_eq!(made_under(&engine, &ids[1]), Some(b.fingerprint()));
        change(&[(0, "again"), (1, "poison"), (2, "again")]);
        let sent = fake.calls();
        owner.rescan_owned().await.unwrap();
        assert!(fake.calls() > sent, "all three were sent, and one refused");
        assert_eq!(made_under(&engine, &ids[1]), Some(b.fingerprint()), "kept");
    }

    /// The stream's flush judges a refusal within its own batch's split: a
    /// batch every document of which is refused as input removes nothing, and
    /// one where the documents either side of the refused one land removes
    /// its old vectors.
    #[tokio::test]
    async fn a_flush_removes_only_what_its_own_split_shows_is_the_documents() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, _) = embedded_then_reconfigured(
            &engine,
            &coll,
            &["poison one", "world", "poison two", "earth"],
            |a| VectorConfig { document_prefix: Some("passage: ".into()), ..a },
        )
        .await;
        let (mut owner, fake, pending_of) = a_flushing_owner(&engine, &b);
        *fake.poison.lock().unwrap() = Some("poison".into());

        let mut both_refused = pending_of(&owner, &[&ids[0..1], &ids[2..3]].concat());
        owner.flush(&mut both_refused).await.unwrap();
        assert!(made_under(&engine, &ids[0]).is_some() && made_under(&engine, &ids[2]).is_some());

        let mut between = pending_of(&owner, &ids[1..]);
        owner.flush(&mut between).await.unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &ids[2]).unwrap().is_empty(), "A's vectors are gone");
        assert!(made_under(&engine, &ids[0]).is_some(), "not in this batch: kept");
        assert_eq!(made_under(&engine, &ids[1]), Some(b.fingerprint()));
        assert_eq!(made_under(&engine, &ids[3]), Some(b.fingerprint()));
    }

    /// An owner that embeds under `b` with `fake`, and a way to hold a
    /// pending batch of documents for its flush.
    #[allow(clippy::type_complexity)]
    fn a_flushing_owner(
        engine: &Arc<Engine>,
        b: &VectorConfig,
    ) -> (
        EmbeddingWorker,
        Arc<FakeProvider>,
        impl Fn(&EmbeddingWorker, &[kimmy_core::DocId]) -> Pending,
    ) {
        let coll = engine.get_collection("app", "docs").unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut owner = EmbeddingWorker::new(Arc::clone(engine));
        let fake = FakeProvider::new(4);
        owner.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        let b = b.clone();
        let pending_of = move |owner: &EmbeddingWorker, ids: &[kimmy_core::DocId]| {
            let mut pending = Pending::default();
            let judgement = Judgement {
                fingerprint: b.fingerprint(),
                unstamped: Unstamped::ByVersion,
                handed_over: false,
            };
            for id in ids {
                let job = owner.prepare_one(&coll, &shadow, &b, id, judgement).unwrap().unwrap();
                let item = Item {
                    collection: coll.clone(),
                    shadow: shadow.clone(),
                    config: b.clone(),
                    job,
                };
                pending.push(item, Instant::now(), &owner.batching);
            }
            pending
        };
        (owner, fake, pending_of)
    }

    /// Batches of one flush are judged apart: the first batch's split proves
    /// its own refused document's case, and lends nothing to the next batch,
    /// whose split refuses both its documents. (A flush holds one batch per
    /// collection; two batches of one collection here stand for two.)
    #[tokio::test]
    async fn a_flush_lends_no_batchs_proof_to_the_next() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, _) = embedded_then_reconfigured(
            &engine,
            &coll,
            &["world", "poison one", "earth", "poison two", "poison three"],
            |a| VectorConfig { document_prefix: Some("passage: ".into()), ..a },
        )
        .await;
        let (mut owner, fake, pending_of) = a_flushing_owner(&engine, &b);
        *fake.poison.lock().unwrap() = Some("poison".into());
        let mut first = pending_of(&owner, &ids[..3]);
        let second = pending_of(&owner, &ids[3..]);
        first.batches.extend(second.batches);
        owner.flush(&mut first).await.unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert!(engine.get_vectors(&shadow, &ids[1]).unwrap().is_empty(), "proved in its split");
        for id in &ids[3..] {
            assert!(made_under(&engine, id).is_some(), "{id}: nothing landed in its split: kept");
        }
    }

    /// A document a deferred re-check sends alone and the provider refuses
    /// keeps its vectors: nothing shows the provider works.
    #[tokio::test]
    async fn a_document_refused_alone_keeps_its_vectors() {
        let (engine, coll, _worker, _dir) = setup().await;
        let (ids, b, _) = embedded_then_reconfigured(&engine, &coll, &["poison"], |a| {
            VectorConfig { document_prefix: Some("passage: ".into()), ..a }
        })
        .await;
        let mut owner = EmbeddingWorker::new(Arc::clone(&engine));
        let fake = FakeProvider::new(4);
        *fake.poison.lock().unwrap() = Some("poison".into());
        owner.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        switchable_owner(&mut owner, true);
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let refused = owner.embed_one(&coll, &shadow, &b, &ids[0], Unstamped::ByVersion).await;
        assert!(refused.is_err_and(|e| e.refuses_the_input()), "refused as input");
        assert!(made_under(&engine, &ids[0]).is_some(), "kept");
    }

    /// The reviewer's flicker: the owner check reads false during the owner's
    /// backfill and then true again. The check turns false during the second
    /// provider call, so the scan hands the collection over before the third
    /// batch however long the host takes, and leaves the rest; the check reads
    /// true again once the backfill has returned, and no other member holds
    /// the collection long enough to rescan it. The owner's next evaluations
    /// read the collection as gained, and the settled rescan finishes it.
    /// Before, the collection stayed settled here and 32 of 40 documents kept
    /// A's vectors for good. The settle hold runs from the regain, not from an
    /// earlier gain the handed-over scan left behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owner_whose_check_flickers_during_a_reindex_finishes_it() {
        let (engine, coll, _worker, _dir) = setup().await;
        let bodies: Vec<String> = (0..40).map(|i| format!("doc{i}")).collect();
        let bodies: Vec<&str> = bodies.iter().map(String::as_str).collect();
        let (mut owner, owns) = a_worker_that_loses_the_collection_at(&engine, &coll, 2);
        let t0 = Instant::now();
        owner.rescan_gained(t0).await.unwrap();
        owner.rescan_gained(t0 + Duration::from_secs(31)).await.unwrap();
        let (ids, b, entry) = embedded_then_reconfigured(&engine, &coll, &bodies, |a| {
            VectorConfig { document_prefix: Some("passage: ".into()), ..a }
        })
        .await;

        assert_eq!(
            owner.ownership_settled.get("app/docs"),
            Some(&true),
            "settled before the backfill"
        );
        let outcome = owner.process(&entry).await;
        owns.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(outcome.unwrap(), Outcome::Backfilled { .. }));
        let left = ids.iter().filter(|id| made_under(&engine, id) != Some(b.fingerprint())).count();
        assert!(left > 0, "the premise: the handed-over scan left some under A");
        assert_eq!(
            owner.ownership_settled.get("app/docs"),
            Some(&false),
            "the handed-over scan leaves the collection unsettled"
        );

        // The first evaluation after the regain starts the settle hold, even
        // though the gain at `t0` is long past: the hold runs from now, so this
        // one rescans nothing, and the one 31 s after it finishes the job.
        let regained = t0 + Duration::from_secs(40);
        owner.rescan_gained(regained).await.unwrap();
        let held = ids.iter().filter(|id| made_under(&engine, id) != Some(b.fingerprint())).count();
        assert_eq!(held, left, "the settle hold runs from the regain, not from the earlier gain");
        owner.rescan_gained(regained + Duration::from_secs(31)).await.unwrap();
        for id in &ids {
            assert_eq!(made_under(&engine, id), Some(b.fingerprint()), "{id} is under B");
        }
    }

    // -----------------------------------------------------------------------
    // The class cell (ADR-213): what the worker says of its health.
    // -----------------------------------------------------------------------

    /// A cell on the real clock, for tests that read counters and phases and not ages.
    fn embedding_cell() -> &'static class_step::ClassCell {
        class_step::ClassCell::leak(Arc::new(class_step::MonotonicClock::new()))
    }

    /// Every error variant, classified: the storage and registry are this member's
    /// fault; the provider, the network and what the provider answered are not, and
    /// say so as such; what the node's configuration cannot do is neither; the stop
    /// is nothing.
    #[test]
    fn every_error_is_classified_by_variant() {
        use kimmy_storage::StorageError;
        let storage = || VectorError::Storage(StorageError::Corrupt("x".into()));
        let cases: Vec<(VectorError, Fault)> = vec![
            (storage(), Fault::Local),
            (VectorError::Core(kimmy_core::Error::InvalidQuery("x".into())), Fault::Local),
            // What a tenant does, or the writer's gate, is nobody's fault.
            (VectorError::Core(kimmy_core::Error::DatabaseNotFound("x".into())), Fault::Tenant),
            (
                VectorError::Core(kimmy_core::Error::CollectionNotFound {
                    db: "d".into(),
                    collection: "c".into(),
                }),
                Fault::Tenant,
            ),
            (VectorError::Core(kimmy_core::Error::DocumentNotFound("x".into())), Fault::Tenant),
            (
                VectorError::Storage(StorageError::Core(kimmy_core::Error::CollectionNotFound {
                    db: "d".into(),
                    collection: "c".into(),
                })),
                Fault::Tenant,
            ),
            (
                VectorError::Storage(StorageError::WriterBusy {
                    waited: std::time::Duration::from_millis(5),
                }),
                Fault::Tenant,
            ),
            (VectorError::Storage(StorageError::Stale { current: None }), Fault::Tenant),
            (VectorError::Storage(StorageError::Database("x".into())), Fault::Local),
            // A disk failing is this member's own fault, whatever its kind.
            (VectorError::Storage(StorageError::Io(std::io::Error::other("x"))), Fault::Local),
            (
                VectorError::Storage(StorageError::Io(std::io::Error::from(
                    std::io::ErrorKind::StorageFull,
                ))),
                Fault::Local,
            ),
            (
                VectorError::Storage(StorageError::Io(std::io::Error::from(
                    std::io::ErrorKind::NotFound,
                ))),
                Fault::Local,
            ),
            (VectorError::Snapshot("x".into()), Fault::Local),
            (VectorError::StreamEnded { cause: "x".into() }, Fault::Local),
            (
                VectorError::Storage(StorageError::Stopping(kimmy_storage::StopReason::Shutdown)),
                Fault::Stopping,
            ),
            (
                VectorError::Transport {
                    provider: "x",
                    kind: TransportKind::Reset,
                    detail: String::new(),
                },
                Fault::Remote,
            ),
            (
                VectorError::ProviderRejected { provider: "x", status: 503, detail: String::new() },
                Fault::Remote,
            ),
            (
                VectorError::MalformedResponse { provider: "x", detail: String::new() },
                Fault::Remote,
            ),
            (VectorError::DimensionMismatch { expected: 4, found: 8 }, Fault::Remote),
            (VectorError::ResolverBusy { provider: "x", detail: String::new() }, Fault::Config),
            (VectorError::MissingApiKey { var: "K".into() }, Fault::Config),
            (VectorError::PolicyRefused("x".into()), Fault::Config),
            (VectorError::UnknownProfile { name: "p".into() }, Fault::Config),
            (VectorError::LocalUnavailable, Fault::Config),
            (
                VectorError::ModelUnavailable { model: "m".into(), detail: String::new() },
                Fault::Config,
            ),
            (VectorError::NoProvider, Fault::Config),
        ];
        for (error, want) in cases {
            assert_eq!(error.fault(), want, "{error}");
        }
    }

    /// What reaches the cell: a local fault is a local fault **and a bad cycle**, a
    /// remote one only a remote fault, a configuration one only a configuration fault,
    /// and the stop nothing at all.
    #[tokio::test(flavor = "current_thread")]
    async fn a_noted_fault_reaches_the_cell_under_its_own_kind() {
        let cell = embedding_cell();
        class_step::scope(cell, async {
            VectorError::Storage(kimmy_storage::StorageError::Corrupt("x".into())).note_fault();
            let r = cell.reading();
            assert_eq!((r.local_fault, r.remote_fault, r.config_fault), (1, 0, 0), "{r:?}");
            assert_eq!((r.cycles, r.cycles_bad), (1, 1), "a local fault is a bad cycle");
            VectorError::ProviderRejected { provider: "x", status: 503, detail: String::new() }
                .note_fault();
            let r = cell.reading();
            assert_eq!((r.local_fault, r.remote_fault, r.config_fault), (1, 1, 0), "{r:?}");
            VectorError::MissingApiKey { var: "K".into() }.note_fault();
            let r = cell.reading();
            assert_eq!((r.local_fault, r.remote_fault, r.config_fault), (1, 1, 1), "{r:?}");
            VectorError::Storage(kimmy_storage::StorageError::Stopping(
                kimmy_storage::StopReason::Shutdown,
            ))
            .note_fault();
            assert_eq!(cell.reading().local_fault, 1, "the stop is no fault");
            // What a tenant did counts for nothing: no fault, no bad cycle.
            let before = cell.reading();
            VectorError::Core(kimmy_core::Error::CollectionNotFound {
                db: "d".into(),
                collection: "c".into(),
            })
            .note_fault();
            VectorError::Storage(kimmy_storage::StorageError::WriterBusy {
                waited: std::time::Duration::from_millis(5),
            })
            .note_fault();
            let after = cell.reading();
            assert_eq!(
                (after.local_fault, after.remote_fault, after.config_fault, after.cycles_bad),
                (before.local_fault, before.remote_fault, before.config_fault, before.cycles_bad),
                "{after:?}"
            );
            assert_eq!(after.cycles, before.cycles, "and no cycle");
        })
        .await;
    }

    /// A provider answering with the wrong number of vectors: `store` refuses the
    /// answer, and **that is the provider's fault, not this member's**: classified
    /// per variant at the store arm, remote and never local.
    #[tokio::test(start_paused = true)]
    async fn an_answer_store_refuses_counts_as_the_providers_fault() {
        struct Miscounts;

        #[async_trait]
        impl EmbeddingProvider for Miscounts {
            async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
                Ok(vec![vec![1.0, 0.0, 0.0, 0.0]; texts.len() + 1])
            }

            fn dim(&self) -> usize {
                4
            }

            fn name(&self) -> &'static str {
                "fake"
            }
        }

        let (engine, mut worker, [(a, _), _], _dir) = two_collections().await;
        worker.set_provider(a.id.0, Arc::new(Miscounts));
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 1..4);
        let cell = embedding_cell();
        class_step::scope(cell, flushed(&mut worker, &mut pending)).await;
        let r = cell.reading();
        assert_eq!((r.local_fault, r.config_fault), (0, 0), "{r:?}");
        assert!(r.remote_fault >= 1, "the unusable answer is a remote fault: {r:?}");
        assert_eq!(r.cycles_bad, 0, "and no bad cycle, which only a local fault makes: {r:?}");
    }

    /// The provider's failures are remote, a key it was never given is configuration,
    /// and neither is a local fault: the whole point of classifying by
    /// where the failure is.
    #[tokio::test(start_paused = true)]
    async fn a_failing_provider_is_remote_and_a_missing_key_is_configuration() {
        struct NoKey;

        #[async_trait]
        impl EmbeddingProvider for NoKey {
            async fn embed(&self, _: &[String]) -> Result<Vec<Vec<f32>>> {
                Err(VectorError::MissingApiKey { var: "KEY".into() })
            }

            fn dim(&self) -> usize {
                4
            }

            fn name(&self) -> &'static str {
                "fake"
            }
        }

        let (engine, mut worker, [(a, fa), (b, _)], _dir) = two_collections().await;
        fa.fail_times.store(1, std::sync::atomic::Ordering::SeqCst);
        let cell = embedding_cell();
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &a, 1..3);
        class_step::scope(cell, flushed(&mut worker, &mut pending)).await;
        let r = cell.reading();
        assert_eq!((r.local_fault, r.config_fault), (0, 0), "{r:?}");
        assert_eq!(r.remote_fault, 1, "the transport failure is remote: {r:?}");

        worker.set_provider(b.id.0, Arc::new(NoKey));
        let mut pending = Pending::default();
        gathered(&engine, &worker, &mut pending, &b, 1..3);
        class_step::scope(cell, flushed(&mut worker, &mut pending)).await;
        let r = cell.reading();
        assert_eq!((r.local_fault, r.remote_fault), (0, 1), "{r:?}");
        // Once for the batch and once for each document it is then split into.
        assert!(r.config_fault >= 1, "a missing key is configuration: {r:?}");
    }

    /// The drive loop's own wait is the class's `Waiting`, and the ownership tick
    /// reports what this member owns and beats (the idle heartbeat): a loop with
    /// nothing to do reads as `Waiting` and owning what it owns, which is what keeps
    /// an idle worker from looking stuck.
    #[tokio::test]
    async fn an_idle_drive_loop_waits_and_reports_what_it_owns() {
        let (engine, coll, mut worker, _dir) = setup().await;
        position_at_latest(&engine);
        let owns = switchable_owner(&mut worker, true);
        // Real time, with the tick shortened: the worker's own clock is the real one.
        worker.ownership_tick = Duration::from_millis(50);
        let cell = embedding_cell();
        // Not the cell's initial phase, so seeing `Waiting` proves the loop set it.
        cell.set_phase(class_step::Phase::Local);
        let running = tokio::spawn(class_step::scope(cell, async move {
            let _ = worker.run().await;
        }));
        let until = |what: &'static str, mut done: Box<dyn FnMut() -> bool>| async move {
            let deadline = std::time::Instant::now() + Duration::from_secs(30);
            while !done() {
                assert!(std::time::Instant::now() < deadline, "hung waiting for {what}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        until(
            "the loop to wait and count what it owns",
            Box::new(move || {
                let r = cell.reading();
                r.phase == class_step::Phase::Waiting && r.owned == 1
            }),
        )
        .await;
        owns.store(false, std::sync::atomic::Ordering::SeqCst);
        until("it to own nothing", Box::new(move || cell.reading().owned == 0)).await;
        running.abort();
        let _ = coll;
    }

    /// The loop is `Local` while it works, not `Waiting`: a flush that calls the
    /// provider reads its phase in the call, and it is not the loop's wait.
    #[tokio::test]
    async fn the_loop_is_local_while_it_works() {
        let (engine, coll, mut worker, _dir) = setup().await;
        position_at_latest(&engine);
        let cell = embedding_cell();
        let fake = FakeProvider::new(4);
        let seen = Arc::new(std::sync::Mutex::new(None));
        let record = Arc::clone(&seen);
        *fake.on_call.lock().unwrap() = Some(Box::new(move || {
            *record.lock().unwrap() = Some(cell.reading().phase);
        }));
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let running = tokio::spawn(class_step::scope(cell, async move {
            let _ = worker.run().await;
        }));
        engine.insert(&coll, doc! { "_id": "a", "title": "hello", "body": "world" }).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while seen.lock().unwrap().is_none() {
            assert!(std::time::Instant::now() < deadline, "the provider was never called");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        running.abort();
        assert_eq!(*seen.lock().unwrap(), Some(class_step::Phase::Local));
    }

    /// A scan beats once per row of its walk and once per document it considers, so a
    /// scan of a big collection is never a worker that went quiet: each further
    /// document costs the clock at least two more readings (the rows' and the
    /// documents' beats), whatever a batch's own commit costs.
    #[tokio::test]
    async fn a_scan_beats_per_row_and_per_document() {
        struct Counting(std::sync::atomic::AtomicU64);
        impl class_step::StepClock for Counting {
            fn now_ms(&self) -> u64 {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            }
        }
        let (engine, mut worker, [(a, fa), (b, fb)], _dir) = two_collections().await;
        worker.set_provider(a.id.0, fa);
        worker.set_provider(b.id.0, fb);
        for (coll, documents) in [(&a, 5i64), (&b, 25)] {
            for i in 0..documents {
                engine.insert(coll, doc! { "_id": i, "title": format!("doc {i}") }).unwrap();
            }
        }
        let mut reads = Vec::new();
        for coll in [&a, &b] {
            let shadow = engine.vector_collection(&coll.db, &coll.name).unwrap().unwrap();
            let config = coll.vector.clone().unwrap();
            let clock = Arc::new(Counting(Default::default()));
            let cell =
                class_step::ClassCell::leak(Arc::clone(&clock) as Arc<dyn class_step::StepClock>);
            class_step::scope(cell, async {
                worker
                    .scan_collection(coll, &shadow, &config, "a test", Unscanned::Force)
                    .await
                    .unwrap();
            })
            .await;
            reads.push(clock.0.load(std::sync::atomic::Ordering::SeqCst));
        }
        assert!(
            reads[1] >= reads[0] + 2 * 20,
            "twenty more documents cost {} more readings, not forty",
            reads[1] - reads[0].min(reads[1])
        );
    }

    /// A batch that stores is a **good cycle** for the class: the cycle is counted,
    /// and it is not a bad one.
    #[tokio::test]
    async fn a_batch_that_stores_is_a_good_cycle() {
        let (engine, coll, mut worker, _dir) = setup().await;
        engine.insert(&coll, doc! { "_id": 1, "title": "a note" }).unwrap();
        let shadow = engine.vector_collection(&coll.db, &coll.name).unwrap().unwrap();
        let config = coll.vector.clone().unwrap();
        let cell = embedding_cell();
        class_step::scope(cell, async {
            worker
                .scan_collection(&coll, &shadow, &config, "a test", Unscanned::Force)
                .await
                .unwrap();
        })
        .await;
        let r = cell.reading();
        assert!(r.cycles >= 1, "the stored batch is a cycle: {r:?}");
        assert_eq!(r.cycles_bad, 0, "and a good one: {r:?}");
    }

    /// What leaves `run` is classified for the class on the way out: storage failing
    /// is this member's own fault, and a clean end or the stop is no fault.
    #[tokio::test]
    async fn what_ends_the_run_is_noted_by_what_it_is() {
        let cell = embedding_cell();
        class_step::scope(cell, async {
            let noted = Noted::default();
            let ended = note_ending(
                Err(VectorError::Storage(kimmy_storage::StorageError::Corrupt("x".into()))),
                &noted,
            );
            assert!(ended.is_err(), "the error still reaches the caller");
            assert_eq!(cell.reading().local_fault, 1);
            assert!(note_ending(Ok(()), &noted).is_ok());
            let _ = note_ending(Err(stopped(kimmy_storage::StopReason::Shutdown)), &noted);
            assert_eq!(cell.reading().local_fault, 1, "the stop is no fault");
        })
        .await;
    }

    // -----------------------------------------------------------------------
    // Chunk ids (ADR-239)
    // -----------------------------------------------------------------------

    /// A UUID `_id` as a client writes it: sixteen bytes from `seed`, binary
    /// subtype 4.
    fn uuid_id(seed: u8) -> bson::Bson {
        bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Uuid,
            bytes: (seed..seed + 16).collect(),
        })
    }

    /// The defect page's fixture: four documents with UUID `_id`s, two per
    /// tenant.
    const FOUR: [(u8, &str, &str); 4] = [
        (0, "a", "alpha report"),
        (16, "a", "beta report"),
        (32, "b", "gamma secret"),
        (48, "b", "delta secret"),
    ];

    /// Every id the shadow holds, in key order.
    fn shadow_ids(engine: &Engine, shadow: &CollectionMeta) -> Vec<String> {
        let mut ids = Vec::new();
        engine
            .for_each_doc(shadow, kimmy_storage::WalkScope::Request, |id, _| {
                ids.push(match id {
                    kimmy_core::DocId::String(s) => s,
                    other => format!("{other:?}"),
                });
                Ok(true)
            })
            .unwrap();
        ids
    }

    fn texts(engine: &Engine, shadow: &CollectionMeta, id: &kimmy_core::DocId) -> Vec<String> {
        engine.get_vectors(shadow, id).unwrap().into_iter().map(|r| r.text).collect()
    }

    fn uuid_chunk_id(seed: u8) -> String {
        let hex: String = (seed..seed + 16).map(|b| format!("{b:02x}")).collect();
        format!("~b:{hex}.04#0")
    }

    /// The four documents written and each embedded through the worker's entry
    /// path, as the probe did; their ids.
    async fn four_uuid_documents(
        engine: &Engine,
        coll: &CollectionMeta,
        worker: &mut EmbeddingWorker,
    ) -> Vec<kimmy_core::DocId> {
        let mut ids = Vec::new();
        for (seed, tenant, body) in FOUR {
            let id = engine
                .insert(coll, doc! { "_id": uuid_id(seed), "tenant": tenant, "body": body })
                .unwrap();
            let outcome = worker.process(&last_entry(engine)).await.unwrap();
            assert!(matches!(outcome, Outcome::Embedded { chunks: 1 }), "{outcome:?}");
            ids.push(id);
        }
        ids
    }

    /// V1 inverted (test 13): four documents with UUID `_id`s leave four
    /// chunk sets, each id carrying its bytes and subtype 4; each reads its
    /// own text and reads as current; deleting one leaves three; and a
    /// rescan finds them current. At 0.50.0 they left one chunk, the last
    /// writer's, and every document read it.
    #[tokio::test]
    async fn v1_four_uuid_documents_keep_four_chunk_sets() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let ids = four_uuid_documents(&engine, &coll, &mut worker).await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let config = coll.vector.clone().unwrap();

        let expected: Vec<String> = FOUR.iter().map(|(seed, ..)| uuid_chunk_id(*seed)).collect();
        assert_eq!(shadow_ids(&engine, &shadow), expected);
        for (id, (_, _, body)) in ids.iter().zip(FOUR) {
            assert_eq!(texts(&engine, &shadow, id), [body]);
            let stamp = engine.document_stamp(&coll, id).unwrap().unwrap();
            let held = engine.get(&coll, id).unwrap().unwrap();
            let stale = engine
                .vectors_are_stale(
                    &shadow,
                    id,
                    source_version(stamp.hlc, &held, &config),
                    config.fingerprint(),
                    Unstamped::ByVersion,
                )
                .unwrap();
            assert!(!stale, "{body} is current");
        }

        engine.delete(&coll, &ids[1]).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Removed);
        // The deleted document's one row is now the empty set that says it was deleted; no reader shows it.
        assert_eq!(shadow_ids(&engine, &shadow).len(), 4, "three chunk sets and the empty set");
        assert!(texts(&engine, &shadow, &ids[1]).is_empty(), "deleting one leaves three");
        for i in [0, 2, 3] {
            assert_eq!(texts(&engine, &shadow, &ids[i]), [FOUR[i].2]);
        }

        let calls = fake.calls();
        let scanned = worker
            .scan_collection(&coll, &shadow, &config, "a test", Unscanned::Check)
            .await
            .unwrap();
        assert_eq!(scanned.embedded, 0, "a rescan finds them current");
        assert_eq!(fake.calls(), calls);
    }

    /// V4 inverted: an update of one UUID document re-embeds it alone, and a
    /// delete of another removes its chunks alone. At 0.50.0 the update took
    /// the shared slot, and the delete emptied it for every document.
    #[tokio::test]
    async fn v4_an_update_and_a_delete_touch_only_their_own_documents() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let ids = four_uuid_documents(&engine, &coll, &mut worker).await;
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        engine
            .replace(&coll, &ids[0], doc! { "tenant": "a", "body": "alpha report v2" }, false)
            .unwrap();
        let outcome = worker.process(&last_entry(&engine)).await.unwrap();
        assert!(matches!(outcome, Outcome::Embedded { chunks: 1 }), "{outcome:?}");
        assert_eq!(texts(&engine, &shadow, &ids[0]), ["alpha report v2"]);
        assert_eq!(texts(&engine, &shadow, &ids[3]), ["delta secret"], "document 4 kept its own");

        engine.delete(&coll, &ids[1]).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Removed);
        assert_eq!(
            texts(&engine, &shadow, &ids[0]),
            ["alpha report v2"],
            "document 1 kept its own"
        );
        assert!(texts(&engine, &shadow, &ids[1]).is_empty());
        // Three chunk sets, and the deleted document's empty set.
        assert_eq!(shadow_ids(&engine, &shadow).len(), 4);
    }

    /// V5 inverted, through the worker: the Int64 7 and the String `"7"`, an
    /// ObjectId and the String of its hex, each keep their own chunks, and
    /// deleting the String leaves the Int64's.
    #[tokio::test]
    async fn v5_cross_type_twins_keep_their_own_chunks_through_the_worker() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let oid = bson::oid::ObjectId::parse_str("65f1a2b3c4d5e6f708192a3b").unwrap();
        let mut ids = Vec::new();
        for (id, body) in [
            (bson::Bson::Int64(7), "int seven"),
            (bson::Bson::String("7".into()), "string seven"),
            (bson::Bson::ObjectId(oid), "object id doc"),
            (bson::Bson::String(oid.to_hex()), "hex string doc"),
        ] {
            ids.push((engine.insert(&coll, doc! { "_id": id, "body": body }).unwrap(), body));
            worker.process(&last_entry(&engine)).await.unwrap();
        }
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        assert_eq!(
            shadow_ids(&engine, &shadow),
            ["65f1a2b3c4d5e6f708192a3b#0", "7#0", "~s:65f1a2b3c4d5e6f708192a3b#0", "~s:7#0"],
            "the Int64's and the ObjectId's ids are the 0.50 ones"
        );
        for (id, body) in &ids {
            assert_eq!(texts(&engine, &shadow, id), [*body], "{id:?}");
        }

        engine.delete(&coll, &ids[1].0).unwrap();
        assert_eq!(worker.process(&last_entry(&engine)).await.unwrap(), Outcome::Removed);
        assert_eq!(texts(&engine, &shadow, &ids[0].0), ["int seven"], "the Int64 keeps its own");
    }

    /// A reload of the store's marks takes the ones this worker has not read, and no others (ADR-231): an entry that
    /// wrote its own mark owes no scan when another collection's mark moves the counter the worker watches.
    #[tokio::test]
    async fn a_reload_takes_no_scan_for_a_mark_the_worker_wrote() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let other = engine.create_collection("app", "other").unwrap();
        engine.clear_vector_rescan(coll.id).unwrap();
        worker.backoff.insert(coll.id.0, Backoff::new(tokio::time::Instant::now()));
        worker.mark(coll.id.0, Unscanned::Check).await;
        assert!(engine.vector_rescan(coll.id).unwrap().is_some(), "premise: its mark is stored");
        engine.put_vector_rescan(other.id, false).unwrap();
        worker.load_marks().await.unwrap();
        let owed = |id: u64| worker.backoff.get(&id).and_then(|entry| entry.rescan);
        assert_eq!(owed(other.id.0), Some(Unscanned::Check), "premise: the other's is taken");
        assert_eq!(owed(coll.id.0), None, "CLAIM: the entry that holds its own mark owes no scan");
    }

    /// A cluster stream that ends on a storage read error with no node stop underway must return
    /// an error (and record a local fault), never `Ok(())` — returning `Ok(())` makes
    /// `Retry::forever` exit and the supervisor terminate the node.
    #[tokio::test]
    async fn a_stream_read_error_returns_an_error_instead_of_ending_cleanly() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let id1 = engine.insert(&coll, doc! { "_id": "first", "title": "before fault" }).unwrap();

        let cell = embedding_cell();
        let running = tokio::spawn(class_step::scope(cell, async move { worker.run().await }));

        for _ in 0..2_000 {
            if embedded_ids(&engine, &coll, std::slice::from_ref(&id1)) == 1
                && engine.consumer_position(CONSUMER).unwrap().is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            embedded_ids(&engine, &coll, std::slice::from_ref(&id1)),
            1,
            "premise: first document embedded before the read fault"
        );
        assert!(
            engine.consumer_position(CONSUMER).unwrap().is_some(),
            "premise: consumer position recorded before the read fault"
        );

        // Inject a one-shot replay batch read failure and wake the stream with a new write.
        engine.fail_next_replay_read();
        engine.insert(&coll, doc! { "_id": "second", "title": "triggers read fault" }).unwrap();

        let ended = tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .expect("the stream read error ends the run")
            .unwrap();
        let Err(VectorError::StreamEnded { cause }) = &ended else {
            panic!(
                "a stream ending without a stop must return Err(StreamEnded) so Retry::forever retries; got {ended:?}"
            );
        };
        assert!(
            cause.contains("injected replay read failure"),
            "the error must carry the storage error that ended the stream: {cause:?}"
        );
        let reading = cell.reading();
        assert!(reading.local_fault >= 1, "a stream read failure is a local fault: {reading:?}");
    }

    /// Under `Retry::forever`, a transient stream read error causes the worker to back off,
    /// increment its retry counter, reopen from the last stored position, and embed subsequent
    /// writes without returning (which would be fatal under `supervise`).
    #[tokio::test]
    async fn retry_forever_recovers_from_a_stream_read_error_and_embeds_later_writes() {
        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let id1 = engine.insert(&coll, doc! { "_id": "first", "title": "before fault" }).unwrap();

        let opened = Arc::clone(&worker.opened);
        let shutdown = kimmy_task::Shutdown::new();
        let retry_shutdown = shutdown.clone();
        let retries_of = || {
            kimmy_task::retries()
                .into_iter()
                .find(|(name, _)| *name == "embedding_worker")
                .map_or(0, |(_, n)| n)
        };
        let running = tokio::spawn(async move {
            let mut retry = kimmy_task::Retry::new(
                "embedding_worker",
                Duration::from_millis(5),
                Duration::from_millis(50),
            );
            retry.forever(&retry_shutdown, &mut worker, |w| Box::pin(w.run())).await;
        });

        for _ in 0..2_000 {
            if embedded_ids(&engine, &coll, std::slice::from_ref(&id1)) == 1
                && engine.consumer_position(CONSUMER).unwrap().is_some()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(embedded_ids(&engine, &coll, std::slice::from_ref(&id1)), 1);
        let retries_before = retries_of();
        let stored = engine.consumer_position(CONSUMER).unwrap();

        // Fail one replay read and write a second document.
        engine.fail_next_replay_read();
        let id2 =
            engine.insert(&coll, doc! { "_id": "second", "title": "after read fault" }).unwrap();

        for _ in 0..2_000 {
            if embedded_ids(&engine, &coll, std::slice::from_ref(&id2)) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            !running.is_finished(),
            "Retry::forever must keep running after a transient stream read error"
        );
        assert_eq!(
            embedded_ids(&engine, &coll, std::slice::from_ref(&id2)),
            1,
            "the reopened stream must embed writes arriving at or after the failed read"
        );
        assert!(
            retries_of() > retries_before,
            "the retry counter must increment: before={retries_before}, after={}",
            retries_of()
        );
        assert_eq!(
            fake.inputs.lock().unwrap().iter().filter(|s| s.contains("before fault")).count(),
            1,
            "reopening from the stored position must not re-embed the earlier document"
        );
        // The count above holds even for a stream reopened from the start, which finds the
        // earlier document's vectors current and does not embed it again. The reopen itself
        // is what must resume after the stored position.
        let opens = opened.lock().unwrap().clone();
        assert!(opens.len() >= 2, "the failed stream must have been reopened: {opens:?}");
        assert!(
            opens[0].resume_after.is_none() && opens[0].start_at == Some(Hlc::ZERO),
            "premise: the first open starts from the beginning: {:?}",
            opens[0]
        );
        for reopen in &opens[1..] {
            assert!(
                reopen.resume_after.is_some() && reopen.start_at.is_none(),
                "a reopen must resume after the stored position, not start over: {reopen:?}"
            );
        }
        let stored = stored.expect("premise: a position was stored before the fault");
        for reopen in &opens[1..] {
            let at = reopen.resume_after.as_ref().map(|token| token.hlc);
            assert!(
                at >= Some(stored.hlc),
                "a reopen must resume at or after the position stored before the fault ({:?}): {at:?}",
                stored.hlc
            );
        }

        shutdown.begin();
        engine.stop_walks();
        tokio::time::timeout(Duration::from_secs(30), running)
            .await
            .expect("shutdown ends Retry::forever")
            .unwrap();
    }

    /// Filtered-out entries on the cluster stream (such as hidden stage writes during a replacing
    /// `$out`) must still advance the persisted consumer position so that oplog retention on an
    /// otherwise quiet cluster does not expire the old position and force a full rescan on
    /// restart, while staying quiet (no repeated commits) once the checkpoint has landed.
    #[tokio::test]
    async fn filtered_entries_advance_the_checkpoint_and_restart_resumes_without_rescan() {
        struct ResetHooks;
        impl Drop for ResetHooks {
            fn drop(&mut self) {
                test_hooks::TICK.with(|t| t.set(None));
                test_hooks::POSITION.with(|t| t.set(None));
            }
        }
        let _reset = ResetHooks;
        test_hooks::TICK.with(|t| t.set(Some(Duration::from_millis(25))));
        test_hooks::POSITION.with(|t| t.set(Some(Duration::from_millis(25))));

        let (engine, coll, mut worker, _dir) = setup().await;
        let fake = FakeProvider::new(4);
        worker.set_provider(coll.id.0, Arc::clone(&fake) as Arc<dyn EmbeddingProvider>);
        let id1 =
            engine.insert(&coll, doc! { "_id": "first", "title": "before quiet fill" }).unwrap();

        let running = tokio::spawn(async move { worker.run().await });
        // Wait until the worker has recorded the checkpoint for `first` (and its vector write).
        let deadline_wait = Instant::now() + Duration::from_secs(3);
        let pos_before = loop {
            let latest = last_entry(&engine).stamp.hlc;
            if embedded_ids(&engine, &coll, std::slice::from_ref(&id1)) == 1
                && let Some(pos) = engine.consumer_position(CONSUMER).unwrap()
                && pos.hlc >= latest
            {
                break pos;
            }
            assert!(
                Instant::now() < deadline_wait,
                "premise: consumer position settled on first document and its vectors"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        };

        // Write filtered-out entries: an unbound stage collection's creation and inserts are
        // filtered by ChangeStream::in_scope and never yielded to the worker.
        let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 600_000, 0);
        let stage = engine
            .create_stage(
                "app",
                "orders.__stg.quiet_fill",
                kimmy_core::MergePolicy::Document,
                deadline,
            )
            .unwrap();
        for i in 0..10i64 {
            engine.insert(&stage, doc! { "_id": i, "body": "staged" }).unwrap();
        }
        let stage_last = last_entry(&engine).stamp;
        assert!(
            stage_last.hlc > pos_before.hlc,
            "premise: stage writes are stamped after the previous checkpoint"
        );

        let advanced =
            position_advances_past_for(&engine, Some(pos_before.clone()), Duration::from_secs(3))
                .await;
        assert!(
            advanced,
            "filtered-out stage entries must advance the stored consumer position past {:?}",
            pos_before.hlc
        );
        let pos_after = engine
            .consumer_position(CONSUMER)
            .unwrap()
            .expect("checkpoint stored after filtered entries");
        assert!(
            pos_after.hlc >= stage_last.hlc,
            "stored checkpoint ({:?}) must reach the last filtered entry ({:?})",
            pos_after.hlc,
            stage_last.hlc
        );

        // Once the checkpoint has landed, an idle worker must not keep writing commits.
        let commits_after_checkpoint = engine.commits();
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            engine.commits(),
            commits_after_checkpoint,
            "idle turns after a filtered-entry checkpoint must not write extra commits"
        );
        running.abort();
        let _ = running.await;

        // Collect all oplog entries below the newest retained entry (`stage_last`): the old
        // `pos_before` is now expired, while `pos_after` remains valid.
        engine
            .collect_garbage_at(
                stage_last.hlc.wall_ms + 1_000_000,
                kimmy_storage::RetentionPolicy::new(0, u64::MAX),
            )
            .unwrap();
        let old_refused =
            engine.watch(WatchScope::Cluster, WatchOptions::wake_up(Some(pos_before.clone())));
        assert!(
            matches!(&old_refused, Err(e) if is_lost_position(e)),
            "premise: retention collected the pre-fill position: {:?}",
            old_refused.as_ref().err()
        );
        drop(old_refused);

        // Restarting a fresh worker must resume from `pos_after` without falling back to a
        // full rescan (only one stream open, with resume_after set and start_at None).
        let mut worker2 = EmbeddingWorker::new(Arc::clone(&engine));
        let fake2 = FakeProvider::new(4);
        worker2.set_provider(coll.id.0, Arc::clone(&fake2) as Arc<dyn EmbeddingProvider>);
        let opened2 = Arc::clone(&worker2.opened);
        let running2 = tokio::spawn(async move { worker2.run().await });

        let id2 = engine.insert(&coll, doc! { "_id": "second", "title": "after restart" }).unwrap();
        for _ in 0..2_000 {
            if embedded_ids(&engine, &coll, std::slice::from_ref(&id2)) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(embedded_ids(&engine, &coll, std::slice::from_ref(&id2)), 1);
        running2.abort();
        let _ = running2.await;

        let opens = opened2.lock().unwrap().clone();
        assert_eq!(
            opens.len(),
            1,
            "restarted worker must resume cleanly without reopening for a lost-position rescan: {opens:?}"
        );
        assert!(
            opens[0].resume_after.as_ref().is_some_and(|t| t.hlc >= stage_last.hlc)
                && opens[0].start_at.is_none(),
            "restarted worker must resume at or after the filtered-entry checkpoint: {:?}",
            opens[0]
        );
        let inputs2 = fake2.inputs.lock().unwrap().clone();
        assert!(
            inputs2.iter().any(|s| s.contains("after restart"))
                && !inputs2.iter().any(|s| s.contains("before quiet fill")),
            "restarted worker must embed only post-restart documents: {inputs2:?}"
        );
    }
}
