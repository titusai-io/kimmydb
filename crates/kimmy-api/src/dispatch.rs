//! The webhook dispatcher: an ordinary oplog consumer that dials out.
//!
//! # Progress is replicated, which is what makes failover work
//!
//! Each node records, per subscription, a [`VersionVector`] of what it has
//! delivered — "for events originating at node X, delivered through HLC H".
//! Records live in `__kimmy.__webhook_progress` keyed `{subscription}:{node}`,
//! so **a node only ever writes its own** and there is nothing for
//! last-writer-wins to discard. Any node reads the union to learn what the
//! cluster as a whole has already sent.
//!
//! That is the piece that makes a death survivable. When the owner dies, the
//! next owner reads the union and resumes from it rather than from the
//! beginning — see [`crate::ownership`] for who that is and why deriving it is
//! not leader election.
//!
//! # At-least-once, and why that is the honest guarantee
//!
//! Progress advances **after** a delivery succeeds, so a crash mid-flight
//! redelivers rather than skipping. Exactly-once is not achievable over a
//! network by any design, so every delivery carries the originating `Stamp`
//! (hlc, node and epoch) as a globally unique `X-Kimmy-Event-Id`, and
//! deduplicating is a set-membership test on the receiver.
//!
//! # The egress policy is re-checked before every delivery
//!
//! Not only at registration. A hostname is not a destination: a name that
//! resolves publicly when a webhook is registered can resolve to
//! `169.254.169.254` an hour later. Checking once would validate a promise DNS
//! can withdraw.
//!
//! The check's lookup is under the delivery's own deadline and off the
//! runtime's workers: a resolver that stops answering fails the delivery at
//! the timeout, as an endpoint that stops answering does.
//!
//! # A pass plans serially, delivers concurrently, and applies serially
//!
//! Only the network call runs concurrently, under a semaphore of
//! [`Limits::max_concurrent_deliveries`]. Everything that touches the engine —
//! reading progress, choosing a batch, recording what landed — stays on one
//! thread, so there is no interleaving to reason about and no way for two
//! subscriptions' progress writes to race.
//!
//! Concurrency is not an optimisation here. A serial pass lets one endpoint
//! that has stopped answering hold the whole node for the delivery timeout,
//! delaying every subscription behind it — which is the cross-subscription
//! interference the per-subscription [`Backoff`] exists to prevent, one layer
//! up. The bound is what keeps a webhook on a hot collection from consuming
//! every outbound connection the node has.
//!
//! # An event is never dropped for being large
//!
//! A batch is trimmed to fit [`Limits::max_payload_bytes`]; the remainder goes
//! next pass. A single event whose document alone exceeds the cap is delivered
//! with `fullDocument` omitted and `fullDocumentOmitted` set, so the receiver
//! still learns the change happened and can fetch the document itself. Skipping
//! it would leave a gap the receiver could never detect — the thing
//! [`invalidate`] exists to avoid.

use kimmy_core::Epoch;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use kimmy_core::{Hlc, NodeId, OpKind, OplogEntry, ResumeToken, Stamp, VersionVector};
use kimmy_storage::sync::{WindowEnd, coverage_up_to};
use kimmy_storage::{ConflictReport, ResumeRefusal, ShownForDelivery};
use serde_json::{Value, json};
use tracing::{debug, info, warn};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::egress::EgressPolicy;
use crate::state::SharedState;
use crate::webhooks::{WEBHOOKS_COLLECTION, WEBHOOKS_DB};

/// Where per-node delivery progress lives.
pub const PROGRESS_COLLECTION: &str = "__webhook_progress";

/// Events delivered in one request.
///
/// A bulk load writes far faster than any endpoint can answer, so events are
/// batched rather than sent one per request. Small enough that a failed batch
/// is a cheap retry.
const BATCH: usize = 64;

/// How long a delivery may take before it counts as failed.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a node looks for work.
const TICK: Duration = Duration::from_secs(2);

// The yield evaluator's bounds for this class derive from these two (ADR-213): a
// `Waiting` bound of 15 ticks and a `Remote` bound of one delivery's deadline plus
// grace. They are mirrored in `kimmy_cluster::yielding::tied`, and a change here
// that would loosen a bound there fails to compile.
const _: () = {
    assert!(TICK.as_millis() == kimmy_cluster::yielding::tied::DISPATCH_TICK.as_millis());
    assert!(
        DELIVERY_TIMEOUT.as_millis() == kimmy_cluster::yielding::tied::DELIVERY_TIMEOUT.as_millis()
    );
};

/// Backoff bounds for an endpoint that is failing.
const BACKOFF_MIN: Duration = Duration::from_secs(2);
const BACKOFF_MAX: Duration = Duration::from_secs(300);

/// What one node will spend on delivery.
///
/// Held together rather than passed as loose numbers so the dispatcher's
/// signature does not grow a parameter every time a bound is added.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// Deliveries in flight at once, across every subscription this node owns.
    pub max_concurrent_deliveries: usize,
    /// The largest request body a delivery may carry.
    pub max_payload_bytes: usize,
    /// How old a subscription's resume point may get before it is written
    /// forward even though nothing was delivered.
    ///
    /// Not a knob an operator sets — a cadence. See
    /// [`Limits::DEFAULT_PROGRESS_HEARTBEAT`] for why it exists at all.
    pub progress_heartbeat: Duration,
}

impl Limits {
    /// Why the resume point has to move even when nothing is delivered.
    ///
    /// Retention collects by age. A subscription's resume point only advanced
    /// when something was delivered, so a webhook on a quiet collection — or on
    /// a busy one that goes quiet for a night — sat still while the horizon
    /// walked toward it, and was invalidated for "falling behind" events it had
    /// never been going to be sent. Every healthy webhook died one retention
    /// window after its last delivery.
    ///
    /// A minute, against a retention window measured in hours: frequent enough
    /// that the horizon never catches up, rare enough that an idle node writes
    /// once a minute per subscription rather than once per two-second tick.
    pub const DEFAULT_PROGRESS_HEARTBEAT: Duration = Duration::from_secs(60);
}

impl Default for Limits {
    /// The same numbers as `webhooks` in the config file, so a test and a
    /// default-configured node behave alike.
    fn default() -> Self {
        Self {
            max_concurrent_deliveries: 8,
            max_payload_bytes: 1024 * 1024,
            progress_heartbeat: Self::DEFAULT_PROGRESS_HEARTBEAT,
        }
    }
}

/// What one dispatch pass did, for tests and for metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DispatchOutcome {
    pub delivered: usize,
    pub failed: usize,
    pub skipped_not_owner: usize,
    /// Subscriptions passed over because they are still backing off.
    pub skipped_backoff: usize,
    /// Subscriptions stopped because the history they needed was collected.
    pub invalidated: usize,
    /// Deliveries a keeping receiver refused with `412`, naming the token it holds (unit WH, N2): not a failure of the
    /// endpoint, and no backoff. The member plans from what was named at its next pass.
    pub refused: usize,
}

/// Per-subscription failure state, held across passes.
///
/// **Per subscription, not per pass.** One endpoint that has stopped answering
/// must not slow deliveries to every other endpoint on the node — which is
/// exactly what a single shared backoff does, and what this replaces.
#[derive(Default)]
pub struct Backoff {
    failures: std::collections::HashMap<String, (u32, std::time::Instant)>,
    /// When this process last wrote a subscription's progress on the heartbeat.
    wrote: std::collections::HashMap<String, std::time::Instant>,
    /// Test seam: called right after a subscription's window has been scanned, so a
    /// test can land an entry at the one point where reading this node's position
    /// too late would cover an entry the scan never saw.
    #[cfg(test)]
    after_scan: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam: called before a subscription's window is read (fault 18, plan 4.2), where a retention pass that
    /// committed after a horizon read first would go unseen.
    #[cfg(test)]
    before_scan: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (unit WH, 1b; WH-28): called as a keeping subscription's pass begins, before its one read
    /// (`resume_verdict`), so a test can bring writes that arrive below the boundary that read takes and inside the
    /// vector it witnesses.
    #[cfg(test)]
    before_read: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Test seam (unit WH, 1b; WH-27): called after an endpoint accepted a delivery and before the pass records it.
    /// `true` stops the member there, as a crash would: nothing of the delivery is recorded and the pass ends.
    #[cfg(test)]
    stop_after_accept: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
}

impl Backoff {
    /// Call `hook` after each window scan (tests only).
    #[cfg(test)]
    pub(crate) fn with_after_scan_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.after_scan = Some(Arc::new(hook));
        self
    }

    /// Call `hook` before each window scan (tests only).
    #[cfg(test)]
    pub(crate) fn with_before_scan_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.before_scan = Some(Arc::new(hook));
        self
    }

    /// Call `hook` before each keeping subscription's one read (tests only).
    #[cfg(test)]
    pub(crate) fn with_before_read_hook(mut self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        self.before_read = Some(Arc::new(hook));
        self
    }

    /// Ask `stop` after each accepted delivery, before it is recorded; `true` stops the member there (tests only).
    #[cfg(test)]
    pub(crate) fn with_stop_after_accept(
        mut self,
        stop: impl Fn() -> bool + Send + Sync + 'static,
    ) -> Self {
        self.stop_after_accept = Some(Arc::new(stop));
        self
    }

    /// Whether this subscription may be attempted now.
    fn ready(&self, subscription: &str) -> bool {
        match self.failures.get(subscription) {
            Some((_, next)) => std::time::Instant::now() >= *next,
            None => true,
        }
    }

    fn failed(&mut self, subscription: &str) {
        let entry =
            self.failures.entry(subscription.to_string()).or_insert((0, std::time::Instant::now()));
        entry.0 = entry.0.saturating_add(1);
        // Doubling, capped. Capped because an endpoint that comes back after an
        // hour should be noticed in minutes, not left waiting for a delay that
        // grew while it was down.
        let delay = BACKOFF_MIN.saturating_mul(1u32 << entry.0.min(8));
        entry.1 = std::time::Instant::now() + delay.min(BACKOFF_MAX);
    }

    fn succeeded(&mut self, subscription: &str) {
        self.failures.remove(subscription);
    }

    /// Forget subscriptions that no longer exist.
    ///
    /// Failure state is otherwise only cleared by a successful delivery, which
    /// a removed subscription can never have — so a subscription deleted while
    /// its endpoint was failing would leave its entry behind forever.
    fn prune(&mut self, live: &std::collections::HashSet<&str>) {
        self.failures.retain(|id, _| live.contains(id.as_str()));
        self.wrote.retain(|id, _| live.contains(id.as_str()));
    }

    /// Whether the heartbeat wrote this subscription's progress less than `window` ago.
    fn wrote_within(&self, subscription: &str, window: Duration) -> bool {
        self.wrote.get(subscription).is_some_and(|at| at.elapsed() < window)
    }

    /// The heartbeat has just written this subscription's progress.
    fn note_wrote(&mut self, subscription: &str) {
        self.wrote.insert(subscription.to_string(), std::time::Instant::now());
    }

    /// Consecutive failures recorded for a subscription.
    pub fn failure_count(&self, subscription: &str) -> u32 {
        self.failures.get(subscription).map(|(n, _)| *n).unwrap_or(0)
    }
}

/// Read the union of every node's progress for a subscription.
///
/// The union rather than this node's own record: after a failover the new owner
/// must not resend what the previous owner already delivered.
///
/// An error when the records could not all be read, the node's stop
/// included: a union of the ones that were would be lower than the truth, and
/// a subscription planned from it could be invalidated as fallen behind.
///
/// An entry of a record that cannot be read (a key that is not an origin, such
/// as the node-only form written before epochs, or a value that is not an HLC)
/// counts as nothing delivered, so the events it covered are sent again
/// (at-least-once, as before). It is reported with a `warn!` naming the
/// subscription, the record and the key, once per process for each
/// (subscription, key); later hits log at `debug`. No metric counts it.
///
/// A walk of every node's progress records: the dispatcher calls it inside the
/// plan's `blocking` (ADR-199).
pub fn union_progress(
    state: &SharedState,
    subscription: &str,
) -> kimmy_storage::Result<VersionVector> {
    let mut union = VersionVector::new();
    let meta = match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => meta,
        // Created on first use: no progress recorded anywhere yet.
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => {
            return Ok(union);
        }
        Err(e) => return Err(e),
    };
    let prefix = format!("{subscription}:");
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
        if let Ok(record) = document.get_str("_id")
            && record.starts_with(&prefix)
            && let Ok(vector) = document.get_document("delivered")
        {
            read_delivered(subscription, record, vector, &mut union);
        }
        Ok(true)
    })?;
    Ok(union)
}

/// What is wrong with one entry of a progress record's `delivered` document.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProgressFault {
    /// The key is a bare node id, the form written before epochs.
    NodeOnlyKey,
    /// The key is not an origin and not a node id.
    MalformedKey,
    /// The value is not a binary.
    ValueNotBinary,
    /// The value is binary but not an encoded HLC.
    ValueWrongLength,
}

impl ProgressFault {
    fn describe(self) -> &'static str {
        match self {
            Self::NodeOnlyKey => "key is a node id with no epoch (the form written before epochs)",
            Self::MalformedKey => "key is not an origin (`<node uuid>/<36 hex epoch>`)",
            Self::ValueNotBinary => "value is not binary",
            Self::ValueWrongLength => "value is not a 10-byte HLC",
        }
    }
}

/// How many (subscription, key) pairs are remembered as already reported. A
/// bound, so a record full of invented keys cannot grow the set without end:
/// past it a fault is logged at `debug` only.
const REPORTED_FAULTS_MAX: usize = 1024;

/// Whether this fault has been reported at `warn` in this process.
///
/// `true` the first time a (subscription, key) pair is seen. The reader runs
/// every pass, so a bad entry would otherwise log on every pass.
fn first_report(subscription: &str, key: &str) -> bool {
    use std::collections::HashSet;
    use std::sync::OnceLock;
    static SEEN: OnceLock<parking_lot::Mutex<HashSet<(String, String)>>> = OnceLock::new();
    let mut seen = SEEN.get_or_init(Default::default).lock();
    seen.len() < REPORTED_FAULTS_MAX && seen.insert((subscription.to_string(), key.to_string()))
}

/// Report an entry of a progress record the reader cannot use.
///
/// The entry counts as nothing delivered, as it always has: the events it
/// would have covered are sent again (at-least-once). The report is the log
/// line, once per process for each (subscription, key); later hits are `debug`.
fn report_progress_fault(subscription: &str, record: &str, key: &str, fault: ProgressFault) {
    if first_report(subscription, key) {
        warn!(
            subscription,
            record,
            key,
            fault = fault.describe(),
            "a webhook progress entry cannot be read; it counts as nothing delivered, so the \
             events it covered are sent again"
        );
    } else {
        debug!(
            subscription,
            record,
            key,
            fault = fault.describe(),
            "webhook progress entry unreadable"
        );
    }
}

/// Merge one progress record's `delivered` document into `union`.
fn read_delivered(
    subscription: &str,
    record: &str,
    delivered: &Document,
    union: &mut VersionVector,
) {
    for (key, hlc) in delivered {
        let Ok(origin) = key.parse::<kimmy_core::Origin>() else {
            let fault = if key.parse::<NodeId>().is_ok() {
                ProgressFault::NodeOnlyKey
            } else {
                ProgressFault::MalformedKey
            };
            report_progress_fault(subscription, record, key, fault);
            continue;
        };
        // The HLC is stored as its own byte encoding rather than a
        // string: it has no `FromStr`, and its wall clock is a `u64`
        // that BSON cannot hold as an integer above `i64::MAX` — the
        // bug that once stopped half of all collections replicating.
        let bson::Bson::Binary(binary) = hlc else {
            report_progress_fault(subscription, record, key, ProgressFault::ValueNotBinary);
            continue;
        };
        let Ok(bytes) = <[u8; kimmy_core::HLC_ENCODED_LEN]>::try_from(binary.bytes.as_slice())
        else {
            report_progress_fault(subscription, record, key, ProgressFault::ValueWrongLength);
            continue;
        };
        let mut one = VersionVector::new();
        one.insert(origin, Hlc::from_bytes(bytes));
        union.merge(&one);
    }
}

/// Drop every node's progress record for a subscription that is gone.
///
/// Called when a subscription is removed. Without it `__webhook_progress`
/// accumulates one orphaned record per node that ever delivered the
/// subscription, and nothing ever reads or collects them again.
///
/// Best-effort: the subscription is already deleted by the time this runs, and
/// failing the removal over leftover bookkeeping would be the worse outcome.
pub fn forget_progress(state: &SharedState, subscription: &str) {
    let Ok(meta) = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) else {
        return;
    };
    let prefix = format!("{subscription}:");
    let mut stale = Vec::new();
    // The walk is subscriptions times members, and subscriptions are a
    // client's to add: off the async worker (ADR-199).
    let listed = kimmy_storage::blocking(|| {
        state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Request, |_id, document| {
            if let Ok(id) = document.get_str("_id")
                && id.starts_with(&prefix)
            {
                stale.push(id.to_string());
            }
            Ok(true)
        })
    });
    // What was listed is removed either way; the rest stays for no reader,
    // as a failed removal below does.
    if let Err(e) = listed {
        warn!(subscription, error = %e, "could not list all of a removed webhook's progress");
    }
    for id in stale {
        if let Err(e) = state.engine.delete(&meta, &kimmy_core::DocId::String(id.clone())) {
            warn!(subscription, record = %id, error = %e, "could not remove webhook progress");
        }
    }
}

/// The progress collection, created on first use.
///
/// `__` is reserved for internal objects, so this takes the sanctioned way
/// in, as the registry itself does. Creating it is the node's bookkeeping,
/// not a client request's effect, so a registration that creates it has not
/// yet committed anything of its own (ADR-192).
pub(crate) fn progress_collection(
    state: &SharedState,
) -> Result<kimmy_storage::CollectionMeta, kimmy_storage::StorageError> {
    match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => Ok(meta),
        Err(_) => state.engine.create_system_collection(WEBHOOKS_DB, PROGRESS_COLLECTION),
    }
}

/// The progress record of `subscription` on this node, delivered up to
/// `progress`: its id, and the document.
pub(crate) fn progress_record(
    state: &SharedState,
    subscription: &str,
    progress: &VersionVector,
) -> (kimmy_core::DocId, Document) {
    progress_record_of(state.engine.node_id(), subscription, progress)
}

/// [`progress_record`] for a named node: the record `node` writes.
fn progress_record_of(
    node_id: NodeId,
    subscription: &str,
    progress: &VersionVector,
) -> (kimmy_core::DocId, Document) {
    let mut delivered = Document::new();
    for (node, hlc) in progress.iter() {
        delivered.insert(
            node.to_string(),
            bson::Binary {
                subtype: bson::spec::BinarySubtype::Generic,
                bytes: hlc.to_bytes().to_vec(),
            },
        );
    }
    let id = format!("{subscription}:{node_id}");
    let document = doc! { "_id": id.clone(), "delivered": delivered };
    (kimmy_core::DocId::String(id), document)
}

/// Record what this node has delivered.
fn record_progress(
    state: &SharedState,
    subscription: &str,
    progress: &VersionVector,
) -> Result<(), String> {
    let meta = progress_collection(state).map_err(|e| e.to_string())?;
    let (id, document) = progress_record(state, subscription, progress);
    state.engine.replace(&meta, &id, document, true).map(|_| ()).map_err(|e| e.to_string())
}

// --- N2: a receiver that keeps a token (unit WH, pair 1a; plan draft 7n, 6.1 to 6.4) ---------------------------------
//
// A webhook is a change stream whose client is the receiver. A subscription registered with `receiverToken: true` sends
// every delivery FROM the token it believes the receiver holds and TO the token the delivery leads to, both in the
// signed body. The receiver applies a delivery only where `from` is the token it holds, stores `to`, and answers 2xx
// with `X-Kimmy-Token: <to>`; otherwise it applies nothing and answers `412` naming the token it holds, or `none`.
//
// For a keeping receiver the TOKEN decides what it is sent ([MINE W11]): the member plans from the token's delivered
// vector, and the progress records keep only what each member heard the receiver hold ([MINE W15]). A subscription with
// no token is delivered as before.

/// The header a keeping receiver answers with: the token it now holds, or [`HOLDS_NONE`].
const TOKEN_HEADER: &str = "x-kimmy-token";

/// What a receiver that holds no token names ([MINE W25]): no issued token is that short.
const HOLDS_NONE: &str = "none";

/// The first byte of a keeping receiver's token, ahead of the subscription's digest.
const TOKEN_TAG: u8 = b'W';

/// The bytes of the subscription's digest a token carries ([MINE W11]: the token holds the subscription).
const TOKEN_DIGEST_LEN: usize = 8;

/// The reason a receiver is told to read again because this member cannot continue from its token (E3; the name a
/// proposal, as the plan has it).
const EVENTS_NOT_RETAINED: &str = "eventsNotRetained";

fn subscription_digest(subscription: &str) -> [u8; TOKEN_DIGEST_LEN] {
    use sha2::{Digest, Sha256};
    let full = Sha256::digest(subscription.as_bytes());
    let mut out = [0u8; TOKEN_DIGEST_LEN];
    out.copy_from_slice(&full[..TOKEN_DIGEST_LEN]);
    out
}

/// A keeping receiver's token on the wire ([MINE W11]): base64url over a tag, the subscription's digest and an issued
/// resume token, which carries the issuing member, the delivered vector, H and the chain's `lowest`.
fn encode_token(subscription: &str, token: &ResumeToken) -> String {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let inner = b64.decode(token.encode()).expect("a resume token's own encoding decodes");
    let mut raw = Vec::with_capacity(1 + TOKEN_DIGEST_LEN + inner.len());
    raw.push(TOKEN_TAG);
    raw.extend_from_slice(&subscription_digest(subscription));
    raw.extend_from_slice(&inner);
    b64.encode(raw)
}

/// [`encode_token`]'s inverse. `None` for a token that does not decode, is not an issued token, or is another
/// subscription's ([MINE W23]: a failed delivery, never a silent reset). Its sizes are bounded at decode as a stream
/// token's are.
fn decode_token(subscription: &str, text: &str) -> Option<ResumeToken> {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::URL_SAFE_NO_PAD;
    let raw = b64.decode(text).ok()?;
    let (head, inner) = raw.split_at_checked(1 + TOKEN_DIGEST_LEN)?;
    if head[0] != TOKEN_TAG || head[1..] != subscription_digest(subscription) {
        return None;
    }
    ResumeToken::decode_client(&b64.encode(inner)).ok()
}

/// What a member believes a keeping receiver holds ([MINE W15]), as a progress record keeps it.
#[derive(Clone, Debug, Default)]
struct Belief {
    /// The token the receiver is believed to hold, sent as `from`. Empty: it holds none.
    holds: String,
    /// The token the member plans from: the latest the receiver accepted or named. Empty: none yet.
    place: String,
    /// When the member that wrote the record heard it, on that member's clock.
    heard_ms: i64,
}

/// Record what this member heard a keeping receiver hold, with the delivered vector of the token it plans from, and
/// the arrival boundary in force (N2-D, unit WH 1b; plan draft 7n, 6.4). **Every write of the record carries the
/// boundary:** the record is replaced whole, so a write that left it out would lose it.
fn record_keeping(
    state: &SharedState,
    subscription: &str,
    belief: &Belief,
    delivered: &VersionVector,
    boundary: Option<u64>,
) -> Result<(), String> {
    let meta = progress_collection(state).map_err(|e| e.to_string())?;
    let (id, mut document) = progress_record(state, subscription, delivered);
    document.insert("holds", belief.holds.clone());
    document.insert("place", belief.place.clone());
    document.insert("heardMs", belief.heard_ms);
    if let Some(boundary) = boundary {
        document.insert(BOUNDARY_FIELD, i64::try_from(boundary).unwrap_or(i64::MAX));
    }
    state.engine.replace(&meta, &id, document, true).map(|_| ()).map_err(|e| e.to_string())
}

/// The field of a keeping subscription's progress record that holds the arrival boundary (N2-D).
const BOUNDARY_FIELD: &str = "boundary";

/// The arrival boundary THIS member's own progress record holds for `subscription` (N2-D), `None` where it holds none.
/// Only the member's own record: the boundary is a position in this member's arrival order, and another member's
/// record names one in its own.
fn read_boundary(state: &SharedState, subscription: &str) -> kimmy_storage::Result<Option<u64>> {
    let meta = match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => meta,
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => return Ok(None),
        Err(e) => return Err(e),
    };
    let (id, _) = progress_record(state, subscription, &VersionVector::new());
    Ok(state
        .engine
        .get(&meta, &id)?
        .and_then(|document| document.get_i64(BOUNDARY_FIELD).ok())
        .and_then(|boundary| u64::try_from(boundary).ok()))
}

/// The belief to plan from: of every member's record of `subscription`, the one heard latest ([MINE W15]). `None`
/// where no record holds one: the first delivery, from nothing. A wrong choice costs one refused request, never a
/// wrong send: N2 is the guard.
fn read_belief(state: &SharedState, subscription: &str) -> kimmy_storage::Result<Option<Belief>> {
    let meta = match state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION) {
        Ok(meta) => meta,
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => return Ok(None),
        Err(e) => return Err(e),
    };
    let prefix = format!("{subscription}:");
    let mut latest: Option<Belief> = None;
    state.engine.for_each_doc(&meta, kimmy_storage::WalkScope::Background, |_id, document| {
        if document.get_str("_id").is_ok_and(|id| id.starts_with(&prefix))
            && let (Ok(holds), Ok(place), Ok(heard_ms)) =
                (document.get_str("holds"), document.get_str("place"), document.get_i64("heardMs"))
            && latest.as_ref().is_none_or(|known| heard_ms > known.heard_ms)
        {
            latest = Some(Belief { holds: holds.to_string(), place: place.to_string(), heard_ms });
        }
        Ok(true)
    })?;
    Ok(latest)
}

/// What one keeping subscription waits for (N1's wait, [MINE W16]): the nodes whose writes this member lacks, and
/// since when.
#[derive(Clone, Debug)]
pub struct Wait {
    nodes: Vec<NodeId>,
    since_ms: u64,
}

fn named(nodes: &[NodeId]) -> String {
    nodes.iter().map(ToString::to_string).collect::<Vec<_>>().join(",")
}

/// N1's wait begins, or goes on: one `INFO` line as it begins, naming the subscription and the nodes.
fn begin_wait(state: &SharedState, subscription: &str, nodes: Vec<NodeId>) {
    let mut waits = state.webhook_waits.lock();
    match waits.get_mut(subscription) {
        Some(wait) => wait.nodes = nodes,
        None => {
            info!(
                subscription,
                waiting_on = %named(&nodes),
                "a webhook waits: this member lacks writes its receiver was shown, and sends nothing until it holds them"
            );
            waits.insert(
                subscription.to_string(),
                Wait { nodes, since_ms: kimmy_storage::physical_now_ms() },
            );
        }
    }
}

/// N1's wait ends, where it stood: one `INFO` line, naming the subscription and the nodes it waited for.
fn end_wait(state: &SharedState, subscription: &str) {
    let ended = state.webhook_waits.lock().remove(subscription);
    if let Some(wait) = ended {
        info!(
            subscription,
            waited_on = %named(&wait.nodes),
            waited_ms = kimmy_storage::physical_now_ms().saturating_sub(wait.since_ms),
            "a webhook's wait has ended: this member holds what its receiver was shown"
        );
    }
}

/// The subscription `id`'s `waitingOn` status ([MINE W16]): each node this member waits for, since when (its clock,
/// ms), and whether the member list holds it. Empty where it waits for nothing.
pub(crate) fn waiting_on(state: &SharedState, id: &Value) -> Value {
    let Some(id) = id.as_str() else { return json!([]) };
    let members = state.members().map(kimmy_cluster::Members::node_ids);
    let waits = state.webhook_waits.lock();
    let Some(wait) = waits.get(id) else { return json!([]) };
    Value::Array(
        wait.nodes
            .iter()
            .map(|node| {
                json!({
                    "node": node.to_string(),
                    "since": wait.since_ms,
                    "listed": members.as_ref().is_some_and(|m| m.contains(node)),
                })
            })
            .collect(),
    )
}

/// Where a keeping subscription's pass starts (6.4): the token it believes the receiver holds.
struct FromToken {
    /// What the records say the receiver holds; default (holds none, no place) where none says.
    belief: Belief,
    /// The token planned from, decoded; `None` for the first delivery.
    place: Option<ResumeToken>,
    /// The vector planned from: the token's delivered vector; for the first delivery, the registration's seed (the
    /// records' `delivered`, as before).
    delivered: VersionVector,
    /// The token's H, which every event sent joins.
    h: VersionVector,
    /// The token's chain's `lowest`.
    lowest: Option<Hlc>,
    /// The arrival boundary in force for this pass (N2-D): entries that arrived below it are judged. `None`: none.
    boundary: Option<u64>,
}

impl FromToken {
    /// The receiver holds none, and this member knows a place: it is owed one read-again with `from` empty, ahead of
    /// what is sent from the place ([MINE W20]).
    fn lost(&self) -> bool {
        self.belief.holds.is_empty() && self.place.is_some()
    }
}

/// How a keeping subscription's pass begins.
enum KeepingStart {
    /// N1's wait: this member does not hold the token's H, and sends nothing (E4).
    Waits,
    /// The token is refused here: the receiver is told to read again.
    Refused(ResumeRefusal, FromToken),
    /// Plan from the token.
    Plan(FromToken),
}

/// The start of a keeping subscription's pass: the belief and the boundary this member's record holds, then
/// [`kimmy_storage::Engine::resume_verdict`] on the token the belief names (the one read, the refusals, N1), with N1's
/// wait answered first (E4).
///
/// **N2-D** (unit WH, pair 1b; plan draft 7n, 6.4): a pass that plans from a token another member issued takes the
/// arrival boundary from the verdict's one read (`position`, [MINE 17]: no second read) and records it in this member's
/// OWN progress record BEFORE it sends; the record write failing, nothing is sent. Every other pass judges by the
/// boundary its record holds, read here: the boundary stays until the member next plans from another member's token. It
/// is held in the record and not in memory, because a batch cut short leaves older entries for a later pass, which plans
/// from this member's own token, perhaps after a restart. A member restarted while its belief still names another
/// member's token (it stopped after the receiver accepted, before its record was written) takes a fresh boundary again,
/// b2 at or above the b1 it took before: what arrived between the two is judged too, which is resume-safe, since every
/// entry below b2 is one this member held before it sent from that token. A token "another member issued" is one of
/// another ORIGIN (node and epoch), as `resume_verdict`'s refusals judge it: this node's own token from an earlier
/// epoch (before a restore or a rewind minted the present one) is another member's, and the pass takes a fresh boundary
/// rather than trust a record the restore or rewind may have taken back.
fn start_from_token(state: &SharedState, job: &Job) -> kimmy_storage::Result<KeepingStart> {
    let belief = read_belief(state, &job.id)?.unwrap_or_default();
    let recorded = read_boundary(state, &job.id)?;
    let place = match belief.place.as_str() {
        "" => None,
        text => match decode_token(&job.id, text) {
            Some(token) => Some(token),
            None => {
                if first_report(&job.id, "place") {
                    warn!(
                        subscription = %job.id,
                        "a webhook progress record names a token this member cannot read; it plans as from nothing, and \
                         the receiver's answer corrects it"
                    );
                }
                None
            }
        },
    };
    let Some(token) = place else {
        end_wait(state, &job.id);
        let delivered = union_progress(state, &job.id)?;
        return Ok(KeepingStart::Plan(FromToken {
            belief,
            place: None,
            delivered,
            h: VersionVector::new(),
            lowest: None,
            boundary: recorded,
        }));
    };
    let verdict =
        state.engine.resume_verdict(kimmy_core::CollectionId(job.collection_id), &token)?;
    if !verdict.behind.is_empty() {
        begin_wait(state, &job.id, verdict.behind);
        return Ok(KeepingStart::Waits);
    }
    end_wait(state, &job.id);
    let issued = token.issued.clone().expect("a decoded keeping token is an issued token");
    let another_members = issued.by != state.engine.origin();
    let mut from = FromToken {
        belief,
        place: Some(token),
        delivered: issued.delivered,
        h: issued.h.unwrap_or_default(),
        lowest: issued.lowest,
        boundary: recorded,
    };
    Ok(match verdict.refused {
        Some(refused) => KeepingStart::Refused(refused, from),
        None => {
            if another_members {
                from.boundary = Some(verdict.position);
                record_keeping(state, &job.id, &from.belief, &from.delivered, from.boundary)
                    .map_err(kimmy_storage::StorageError::Transaction)?;
            }
            KeepingStart::Plan(from)
        }
    })
}

/// A keeping token issued by this member, at `stamp`, for `delivered`, with H and the chain's `lowest`.
fn keeping_token(
    state: &SharedState,
    job: &Job,
    stamp: Stamp,
    delivered: VersionVector,
    h: VersionVector,
    lowest: Option<Hlc>,
) -> String {
    let token = ResumeToken::issued(stamp, state.engine.origin(), delivered)
        .in_chain(None, lowest)
        .in_h(Some(h));
    encode_token(&job.id, &token)
}

/// The highest stamp `vector` names: a read-again's token's own stamp, at the place it leads to.
fn top_of(vector: &VersionVector) -> Option<Stamp> {
    vector
        .iter()
        .max_by_key(|(_, hlc)| *hlc)
        .map(|(origin, hlc)| Stamp::new(hlc, origin.node, origin.epoch))
}

/// The stamp a keeping token names where no event gives one: the top of what it covers, else the place's own.
fn stamp_for(state: &SharedState, from: &FromToken, delivered: &VersionVector) -> Stamp {
    top_of(delivered).or_else(|| from.place.as_ref().map(ResumeToken::to_stamp)).unwrap_or_else(
        || {
            let origin = state.engine.origin();
            Stamp::new(Hlc::ZERO, origin.node, origin.epoch)
        },
    )
}

/// An `invalidate` event: the receiver reads again (`reason`). Its id and its time are pair 3's; the time here is
/// this member's clock at the plan.
fn invalidate_event(job: &Job, reason: &str) -> Value {
    json!({
        "operationType": "invalidate",
        "reason": reason,
        "clusterTime": Hlc::new(kimmy_storage::physical_now_ms(), 0).to_string(),
        "database": job.database,
        "collection": job.collection,
    })
}

/// A keeping delivery's body: the envelope with `from` and `to`, all of it signed.
fn keeping_envelope(subscription: &str, from: &str, to: &str, events: &[Value]) -> String {
    json!({ "subscription": subscription, "from": from, "to": to, "events": events }).to_string()
}

/// A delivery that carries one `invalidate` alone, `from` what the receiver is believed to hold, `to` a token for
/// `delivered`: the receiver reads again and goes on from there. H is kept (an `invalidate` adds nothing) and the
/// chain's `lowest` starts again with the read.
fn read_again(
    state: &SharedState,
    job: Job,
    from: &FromToken,
    delivered: VersionVector,
    reason: &str,
) -> Planned {
    let stamp = stamp_for(state, from, &delivered);
    let to = keeping_token(state, &job, stamp, delivered.clone(), from.h.clone(), None);
    let events = vec![invalidate_event(&job, reason)];
    let body = keeping_envelope(&job.id, &from.belief.holds, &to, &events);
    let first_event_id = first_event_id(&events);
    Planned {
        progress: delivered.clone(),
        current: delivered.clone(),
        through: WindowEnd::Exhausted,
        delivery: Delivery {
            body,
            stamps: Vec::new(),
            first_event_id,
            keeping: Some(KeepingSend {
                to,
                delivered,
                belief: from.belief.clone(),
                place_delivered: from.delivered.clone(),
                boundary: from.boundary,
            }),
        },
        events: 0,
        job,
    }
}

/// What a keeping delivery carries beside its body, for the answer.
struct KeepingSend {
    /// The `to` token in the body: what a receiver that applies the delivery answers with.
    to: String,
    /// Its delivered vector, which this member's record keeps.
    delivered: VersionVector,
    /// The belief the delivery was planned from.
    belief: Belief,
    /// The delivered vector of the token planned from, which the record keeps when the receiver names `none`.
    place_delivered: VersionVector,
    /// The arrival boundary in force for the pass (N2-D), which every record write after the answer carries.
    boundary: Option<u64>,
}

/// How a delivery landed.
#[derive(Debug)]
enum Landed {
    /// The endpoint accepted it; a keeping receiver answered with the `to` token.
    Accepted,
    /// A keeping receiver refused it, `412`, naming the token it holds (or [`HOLDS_NONE`]).
    Named(String),
}

/// Stop a subscription whose history has been collected.
///
/// Mirrors what a lagging change-stream consumer gets: the oplog no longer
/// describes the range it needs, so there is no honest way to continue. The
/// alternative — resuming from whatever is left — would silently skip every
/// event that was collected, which is a gap the receiver could never detect.
///
/// Recorded on the subscription so it is visible in a listing rather than only
/// in a log nobody is reading.
fn invalidate(state: &SharedState, subscription: &str, reason: &str) {
    let Ok(meta) = state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION) else {
        return;
    };
    let key = kimmy_core::DocId::String(subscription.to_string());
    let Ok(Some(mut document)) = state.engine.get(&meta, &key) else {
        return;
    };
    document.insert("state", "invalidated");
    document.insert("invalidReason", reason.to_string());
    let _ = state.engine.replace(&meta, &key, document, false);

    warn!(
        target: "kimmy::audit",
        subscription,
        reason,
        decision = "invalidated",
        "webhook stopped: the oplog no longer holds the events it needed"
    );
}

/// Whether an entry belongs to a subscription.
fn wanted(entry: &OplogEntry, collection_id: u64, operations: &[String]) -> bool {
    if entry.collection.0 != collection_id {
        return false;
    }
    // Schema changes and violation records are not document changes; a webhook
    // asked for changes to documents.
    let name = match entry.kind {
        OpKind::Insert => "insert",
        OpKind::Update => "update",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        // A loss record is told only to a subscription that NAMES `conflictResolved`: an empty list is the
        // document operations, never the new one. An entry that cannot be rendered (no document key, a
        // body that does not decode) is not wanted, so progress steps over it like any other entry that is
        // not the subscription's.
        OpKind::LossRecord => {
            return crate::conflict_event::is_renderable(entry)
                && operations.iter().any(|o| o == CONFLICT_RESOLVED);
        }
        _ => return false,
    };
    operations.is_empty() || operations.iter().any(|o| o == name)
}

/// The operation name a subscription lists to be told of lost writes.
const CONFLICT_RESOLVED: &str = "conflictResolved";

/// The event body a receiver gets, in the change-stream shape.
///
/// The same field names a WebSocket subscriber sees, so a consumer can move
/// between the two without relearning anything — plus the database and
/// collection names, which a WebSocket subscriber does not need (it named them
/// to connect) but a webhook receiver fed by several subscriptions does.
pub fn render(entry: &OplogEntry, database: &str, collection: &str) -> Value {
    let mut payload = render_without_document(entry, database, collection);
    if let Ok(Some(document)) = entry.document() {
        payload["fullDocument"] = crate::json::document_to_json(&document);
    }
    payload
}

/// The same event with the document left out.
///
/// What a receiver gets when one document alone exceeds the payload cap. It
/// still carries the event id, the operation and the document key, so the
/// change is not lost — only the copy of the document is, and the receiver can
/// read that itself.
fn render_without_document(entry: &OplogEntry, database: &str, collection: &str) -> Value {
    let operation = match entry.kind {
        OpKind::Insert => "insert",
        OpKind::Update => "update",
        OpKind::Replace => "replace",
        OpKind::Delete => "delete",
        _ => "unknown",
    };
    let mut payload = json!({
        "eventId": event_id(entry),
        "operationType": operation,
        "clusterTime": entry.stamp.hlc.to_string(),
        "database": database,
        "collection": collection,
    });
    if let Some(id) = &entry.doc_id {
        payload["documentKey"] = json!({ "_id": crate::json::bson_to_json(&id.to_bson()) });
    }
    payload
}

/// The body envelope, so the cap covers what actually goes on the wire rather
/// than the events alone.
fn envelope(subscription: &str, events: &[Value]) -> String {
    json!({ "subscription": subscription, "events": events }).to_string()
}

/// How many bytes the envelope costs before any event is in it.
///
/// Measured rather than assumed: the subscription id is inside it, and a
/// hand-counted constant would drift the moment the envelope gains a field.
fn envelope_overhead(subscription: &str) -> usize {
    envelope(subscription, &[]).len()
}

/// Choose the events that fit within `max_payload_bytes`, and render them.
///
/// Returns the body and the stamps it covers — the stamps rather than the
/// entries because that is all advancing progress needs.
///
/// Three rules, in order:
///
/// 1. Events are taken in oplog order and stop at the first one that would not
///    fit. The rest go next pass; ordering per subscription is preserved.
/// 2. If the *first* event does not fit on its own, it is re-rendered without
///    `fullDocument` and sent alone. An event is never dropped for being large.
/// 3. That lone event goes out even if it still does not fit, which can only
///    happen with an enormous `_id`. A subscription that refused to send it
///    would never advance past it.
///
/// Each event is read with S2's one read (unit WH, 1a: [`kimmy_storage::Engine::shown_for_delivery`]): a loss entry's
/// `conflictResolved` reports what that read found, and for a keeping subscription (`keeping`) every event's term joins
/// H and its oldest cell the chain's `lowest`. A read that fails is an error for a keeping subscription, whose token
/// must not claim an event whose H it did not read; for a subscription with no token a loss entry is then told with no
/// winner, as it was before.
fn assemble(
    engine: &kimmy_storage::Engine,
    job: &Job,
    entries: &[OplogEntry],
    max_payload_bytes: usize,
    keeping: Option<&KeepingFrame>,
) -> kimmy_storage::Result<Assembled> {
    let subscription = job.id.as_str();
    let mut out = Assembled {
        events: keeping.map(|frame| frame.first.clone()).unwrap_or_default(),
        stamps: Vec::new(),
        h: VersionVector::new(),
        lowest: None,
        passed_over: 0,
    };
    // Accumulated rather than re-serialising the whole batch per candidate,
    // which would be quadratic in the batch size. Compact JSON adds exactly the
    // event's own text plus a comma once there is something to separate it
    // from.
    let mut used = envelope_overhead(subscription)
        + keeping.map_or(0, |frame| frame.reserve)
        + out.events.iter().map(|e| e.to_string().len() + 1).sum::<usize>();
    let ahead = out.events.len();

    for entry in entries.iter().take(BATCH) {
        let shown = if let Some(frame) = keeping {
            engine.shown_for_delivery(entry, frame.boundary)?
        } else if entry.kind.is_loss_record() {
            engine.shown_for_delivery(entry, None).unwrap_or_default()
        } else {
            ShownForDelivery::default()
        };
        // N2-D: passed over below the boundary. No event, and covered as an entry that is not wanted is: its stamp
        // joins what the delivery covers, and nothing joins H or the chain's `lowest`.
        if shown.passed_over {
            out.stamps.push(entry.stamp);
            out.passed_over += 1;
            continue;
        }
        // A loss entry is told by the owner whatever its origin (V6M2), as the event of its record: the same
        // `eventId` for every entry that carries it. What it reports is read here, at the delivery being planned.
        let Some(candidate) =
            render_entry(entry, &job.database, &job.collection, shown.report.as_ref(), false)
        else {
            continue;
        };
        let cost = candidate.to_string().len() + usize::from(!out.events.is_empty());
        if used + cost <= max_payload_bytes {
            used += cost;
            out.events.push(candidate);
            out.take(entry, &shown);
            continue;
        }

        if out.events.len() == ahead {
            if entry.kind.is_loss_record() {
                // Rule 2 for a lost write: the winner can be a whole subdocument or array (the loser's value is
                // cut at the collection's cut), so the winner's value comes off, and says so, rather than the
                // event being skipped. Its `eventId`, kind, path, loser and the winner's stamp stay.
                let trimmed = render_entry(
                    entry,
                    &job.database,
                    &job.collection,
                    shown.report.as_ref(),
                    true,
                )
                .unwrap_or(candidate);
                out.events.push(trimmed);
                out.take(entry, &shown);
                warn!(
                    subscription,
                    "webhook event exceeds the payload cap; delivering it without the winner's value"
                );
                break;
            }
            // Rule 2: too large on its own, so the document comes off rather
            // than the event being skipped.
            let mut stripped = render_without_document(entry, &job.database, &job.collection);
            stripped["fullDocumentOmitted"] = json!(true);
            stripped["omittedReason"] =
                json!("document exceeds webhooks.max_payload_bytes; fetch it from the collection");
            out.events.push(stripped);
            out.take(entry, &shown);
            warn!(
                subscription,
                event = %event_id(entry),
                "webhook event exceeds the payload cap; delivering it without fullDocument"
            );
        }
        // Rule 1: whether this event was stripped or left for later, the batch
        // ends here.
        break;
    }
    Ok(out)
}

/// What a keeping delivery's assembly adds (unit WH, N2).
struct KeepingFrame {
    /// The bytes reserved in the envelope for `from` and `to`. `to` is made once the batch is chosen, so its size is
    /// estimated from the vectors it can carry; an estimate short of it lets the body pass the cap by the difference.
    reserve: usize,
    /// Events that go first: the read-again owed to a receiver that holds none ([MINE W20]).
    first: Vec<Value>,
    /// The arrival boundary in force (N2-D): an entry that arrived below it is judged by the record stored for it.
    boundary: Option<u64>,
}

/// The events [`assemble`] chose, and what a keeping delivery's token takes from them.
struct Assembled {
    events: Vec<Value>,
    stamps: Vec<Stamp>,
    /// The terms the events add to H.
    h: VersionVector,
    /// The lowest stamp the events delivered, or oldest cell they showed; a creation apart.
    lowest: Option<Hlc>,
    /// How many of `stamps` were passed over below the boundary (N2-D), with no event.
    passed_over: usize,
}

impl Assembled {
    /// `entry`'s event is in the batch.
    fn take(&mut self, entry: &OplogEntry, shown: &ShownForDelivery) {
        self.stamps.push(entry.stamp);
        if let Some(term) = &shown.h_term {
            self.h.merge(term);
        }
        if entry.kind != OpKind::CreateCollection {
            let at = shown.oldest.map_or(entry.stamp.hlc, |cell| cell.min(entry.stamp.hlc));
            self.lowest = Some(self.lowest.map_or(at, |low| low.min(at)));
        }
    }

    /// The body for a subscription with no token, as before.
    fn into_delivery(self, subscription: &str) -> Delivery {
        let first_event_id = first_event_id(&self.events);
        Delivery {
            body: envelope(subscription, &self.events),
            stamps: self.stamps,
            first_event_id,
            keeping: None,
        }
    }
}

/// One entry as the event a receiver gets: a document change in the change-stream shape, or a loss entry as
/// `conflictResolved`, reporting what S2's one read found (`report`: none where it found nothing to tell).
/// `None` for a loss entry that cannot be told (`wanted` keeps those out of a batch).
fn render_entry(
    entry: &OplogEntry,
    database: &str,
    collection: &str,
    report: Option<&ConflictReport>,
    omit_winner_value: bool,
) -> Option<Value> {
    if !entry.kind.is_loss_record() {
        return Some(render(entry, database, collection));
    }
    let mut event = match report {
        Some(ConflictReport::EndedLife) => {
            crate::conflict_event::body_reported(entry, &ConflictReport::EndedLife)?
        }
        Some(ConflictReport::Winner(winner)) => {
            crate::conflict_event::body(entry, winner.clone(), omit_winner_value)?
        }
        None => crate::conflict_event::body(entry, None, omit_winner_value)?,
    };
    event["database"] = json!(database);
    event["collection"] = json!(collection);
    Some(event)
}

/// One batch, rendered and ready to send.
struct Delivery {
    body: String,
    stamps: Vec<Stamp>,
    /// The `eventId` of the first event in the batch: what `X-Kimmy-Event-Id` carries.
    first_event_id: String,
    /// For a keeping receiver: the `to` token and what the answer is judged against.
    keeping: Option<KeepingSend>,
}

/// A globally unique id for one change.
///
/// The originating stamp: `{hlc}-{node}-{epoch}`, the epoch as its 36 lowercase hex
/// digits. Unique without coordination (two epochs of one node can share an HLC, so the
/// epoch is part of it), identical on every node that holds the entry, and stable across
/// redeliveries — which is exactly what a receiver needs to deduplicate.
pub fn event_id(entry: &OplogEntry) -> String {
    stamp_event_id(&entry.stamp)
}

/// [`event_id`] of the change stamped `stamp`.
fn stamp_event_id(stamp: &Stamp) -> String {
    format!("{}-{}-{}", stamp.hlc, stamp.node, stamp.epoch.to_hex())
}

/// The `X-Kimmy-Event-Id` of a batch: the `eventId` of its first event, empty for none. A document event's is its stamp's; a
/// `conflictResolved` event's is the id of its record, the same whichever member's entry carried it.
fn first_event_id(events: &[Value]) -> String {
    events.first().and_then(|e| e["eventId"].as_str()).unwrap_or_default().to_string()
}

/// `HMAC-SHA256(secret, timestamp || "." || body)`, hex.
///
/// The timestamp is inside the signature so a captured delivery cannot be
/// replayed later with a fresh one — signing the body alone would leave the
/// timestamp free to change.
pub fn sign(secret: &str, timestamp_ms: u64, body: &str) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(timestamp_ms.to_string().as_bytes());
    mac.update(b".");
    mac.update(body.as_bytes());
    mac.finalize().into_bytes().iter().map(|b| format!("{b:02x}")).collect()
}

/// One subscription, as the dispatcher needs it.
struct Job {
    id: String,
    url: String,
    secret: String,
    /// The names, kept alongside the derived id: every delivered event carries
    /// them, so a receiver fed by several subscriptions can route without
    /// parsing anything out of the URL it registered.
    database: String,
    collection: String,
    collection_id: u64,
    operations: Vec<String>,
    invalidated: bool,
    /// `receiverToken: true`: the receiver keeps a token, and N2 holds (unit WH, 6.1).
    keeps_token: bool,
}

/// The registry, or `None` when no subscription has ever been registered here
/// and so there is no collection yet. Any other failure is an error: it is not
/// an empty registry.
fn registry(
    engine: &kimmy_storage::Engine,
) -> kimmy_storage::Result<Option<kimmy_storage::CollectionMeta>> {
    match engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION) {
        Ok(meta) => Ok(Some(meta)),
        Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
            ..
        })) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Registered subscriptions by state, counted from the registry at the moment
/// of asking: what `kimmy_webhook_subscriptions` reads at every scrape
/// (ADR-187).
///
/// Counted by the `state` field alone, so a record the dispatcher cannot load
/// is still counted, as active: it is registered, and not being delivered is
/// a fault, not a reason to vanish from the count. A record that cannot be
/// decoded at all is counted as `unreadable` rather than failing the count,
/// so one bad record cannot take the whole page down with it. A registry
/// that cannot be read is an error, and fails the scrape.
///
/// Off the async worker: any principal with a webhook grant can add
/// subscriptions, so the walk is as long as a client makes it (ADR-153).
pub fn subscription_counts(
    engine: &kimmy_storage::Engine,
) -> kimmy_storage::Result<SubscriptionCounts> {
    kimmy_storage::blocking(|| {
        let mut counts = SubscriptionCounts::default();
        let Some(meta) = registry(engine)? else {
            return Ok(counts);
        };
        // For a scrape of `/metrics`, which is a request.
        engine.for_each_doc_or_undecodable(
            &meta,
            kimmy_storage::WalkScope::Request,
            |_key, document| {
                match document {
                    None => counts.unreadable += 1,
                    Some(d) if d.get_str("state").is_ok_and(|s| s == "invalidated") => {
                        counts.invalidated += 1
                    }
                    Some(_) => counts.active += 1,
                }
                Ok(true)
            },
        )?;
        Ok(counts)
    })
}

/// [`subscription_counts`]' answer.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SubscriptionCounts {
    pub active: u64,
    pub invalidated: u64,
    /// Records that do not decode as a document.
    pub unreadable: u64,
}

/// Every subscription the dispatcher can deliver.
///
/// **A read that fails is an error, not an empty list** (ADR-187): an empty
/// list here wrote a backlog of 0 and reset the dispatcher's age, a healthy
/// value after a read that saw nothing. **One record that does not decode is
/// not a failed read**: it is skipped with a warning naming its key, and every
/// other subscription still loads. The scrape counts it as `unreadable`. A
/// record missing a field is still skipped, silently; that is a delivery
/// defect of its own and is not changed here.
///
/// A walk of the registry: the dispatcher calls it inside the plan's
/// `blocking` (ADR-199).
fn load_jobs(state: &SharedState) -> kimmy_storage::Result<Vec<Job>> {
    let Some(meta) = registry(&state.engine)? else {
        return Ok(Vec::new());
    };
    let mut jobs = Vec::new();
    state.engine.for_each_doc_or_undecodable(
        &meta,
        kimmy_storage::WalkScope::Background,
        |key, document| {
            let Some(document) = document else {
                let key: String = key.iter().map(|b| format!("{b:02x}")).collect();
                warn!(record = %key, "a webhook registry record does not decode; it is skipped");
                return Ok(true);
            };
            let (Ok(id), Ok(url), Ok(secret), Ok(db), Ok(coll)) = (
                document.get_str("_id"),
                document.get_str("url"),
                document.get_str("secret"),
                document.get_str("database"),
                document.get_str("collection"),
            ) else {
                return Ok(true);
            };
            // Derived rather than stored, so a collection dropped and recreated
            // under the same name keeps working — ids come from the name (ADR-031).
            let collection_id = kimmy_core::ids::CollectionId::derive(db, coll).0;
            let operations = document
                .get_array("operations")
                .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                .unwrap_or_default();
            jobs.push(Job {
                id: id.to_string(),
                url: url.to_string(),
                secret: secret.to_string(),
                database: db.to_string(),
                collection: coll.to_string(),
                collection_id,
                operations,
                invalidated: document.get_str("state").is_ok_and(|s| s == "invalidated"),
                keeps_token: document.get_bool("receiverToken").unwrap_or(false),
            });
            Ok(true)
        },
    )?;
    Ok(jobs)
}

/// Where a scanned window ended: the oplog's end, or the last entry it examined.
/// Every entry from where it began through there was looked at, wanted or not.
fn window_end(window: &kimmy_storage::OplogWindow) -> WindowEnd {
    if window.exhausted {
        return WindowEnd::Exhausted;
    }
    match window.entries.last() {
        Some(last) if last.stamp.hlc <= window.scanned_to => WindowEnd::Through(last.stamp),
        Some(last) => {
            WindowEnd::Through(Stamp::new(window.scanned_to, last.stamp.node, last.stamp.epoch))
        }
        // An empty window that is not the tail cannot be: nothing was examined, so
        // nothing is claimed.
        None => WindowEnd::Before(Stamp::new(Hlc::ZERO, NodeId::from_bytes([0; 16]), Epoch::ZERO)),
    }
}

/// Raise `progress`, for every origin in `current`, to the lower of this node's
/// position for it (as it stood before the window was scanned) and where the
/// window ended, and never lower anything: the same rule as ADR-082's for a sync
/// window, through the same function.
fn carry_forward(progress: &mut VersionVector, current: &VersionVector, end: WindowEnd) {
    progress.merge(&coverage_up_to(current, end));
}

/// A subscription with a batch ready to go out.
struct Planned {
    job: Job,
    /// The union progress as it stood, to be advanced once the batch lands.
    progress: VersionVector,
    /// This node's position as it stood **before the window was scanned**, and how
    /// far the pass got through that window: once the batch lands, every origin is
    /// raised to the lower of the two (see `covered_by`).
    current: VersionVector,
    through: WindowEnd,
    delivery: Delivery,
    /// Events in the batch — the count `DispatchOutcome` and the metrics report.
    events: usize,
}

/// The `to` token's size, estimated before the batch is chosen: a token over every origin it can carry, for the
/// payload cap's reserve, with the JSON of `from` and `to` around it.
fn estimated_to(
    state: &SharedState,
    job: &Job,
    from: &FromToken,
    progress: &VersionVector,
    current: &VersionVector,
) -> usize {
    let mut delivered = progress.clone();
    delivered.merge(current);
    let mut h = from.h.clone();
    h.merge(&delivered);
    let stamp = stamp_for(state, from, &delivered);
    keeping_token(state, job, stamp, delivered, h, Some(Hlc::MAX)).len()
        + r#","from":"","to":"""#.len()
}

/// A keeping delivery: the events `assembled` chose, `from` what the receiver is believed to hold, `to` a token for
/// where they lead. Its delivered vector is the place planned from with each event's stamp, carried forward as far as
/// the window was gone through; its H joins each event's term; its chain's `lowest` takes theirs (starting again after
/// a read-again).
fn keeping_delivery(
    state: &SharedState,
    job: &Job,
    from: &FromToken,
    assembled: Assembled,
    progress: &VersionVector,
    current: &VersionVector,
    through: WindowEnd,
) -> Delivery {
    let mut delivered = progress.clone();
    for stamp in &assembled.stamps {
        delivered.observe(*stamp);
    }
    carry_forward(&mut delivered, current, through);
    let mut h = from.h.clone();
    h.merge(&assembled.h);
    let kept = if from.lost() { None } else { from.lowest };
    let lowest = match (kept, assembled.lowest) {
        (Some(kept), Some(new)) => Some(kept.min(new)),
        (kept, new) => kept.or(new),
    };
    let stamp = match assembled.stamps.last() {
        Some(last) => *last,
        None => stamp_for(state, from, &delivered),
    };
    let to = keeping_token(state, job, stamp, delivered.clone(), h, lowest);
    let first_event_id = first_event_id(&assembled.events);
    let body = keeping_envelope(&job.id, &from.belief.holds, &to, &assembled.events);
    Delivery {
        body,
        stamps: assembled.stamps,
        first_event_id,
        keeping: Some(KeepingSend {
            to,
            delivered,
            belief: from.belief.clone(),
            place_delivered: from.delivered.clone(),
            boundary: from.boundary,
        }),
    }
}

/// A keeping receiver refused a delivery with `412`, naming `named` (6.2). Not a failure of the endpoint and no
/// backoff: this member records what was named, heard now ([MINE W15]), and plans from it at its next pass. `none`
/// keeps the place, and the next delivery opens with one read-again from an empty `from` ([MINE W20]). A token this
/// member cannot read, or another subscription's, is a failed delivery, under backoff, logged once ([MINE W23]).
fn heard_named(
    state: &SharedState,
    plan: &Planned,
    named: String,
    backoff: &mut Backoff,
    outcome: &mut DispatchOutcome,
    local_oks: &mut u64,
    local_faults: &mut u64,
) {
    use kimmy_storage::class_step;
    let keeping =
        plan.delivery.keeping.as_ref().expect("only a keeping delivery is answered with a token");
    let heard_ms = kimmy_storage::physical_now_ms() as i64;
    let (belief, delivered) = if named == HOLDS_NONE {
        let belief = Belief { holds: String::new(), place: keeping.belief.place.clone(), heard_ms };
        (belief, keeping.place_delivered.clone())
    } else {
        match decode_token(&plan.job.id, &named) {
            Some(token) => {
                let delivered = token.issued.map(|issued| issued.delivered).unwrap_or_default();
                (Belief { holds: named.clone(), place: named, heard_ms }, delivered)
            }
            None => {
                class_step::remote_fault();
                backoff.failed(&plan.job.id);
                state.metrics.record_webhook_delivery(false, plan.events);
                outcome.failed += 1;
                if first_report(&plan.job.id, "named") {
                    warn!(
                        subscription = %plan.job.id,
                        url = %plan.job.url,
                        "a webhook receiver refused a delivery naming a token this member cannot read, or another \
                         subscription's; a failed delivery"
                    );
                }
                return;
            }
        }
    };
    match record_keeping(state, &plan.job.id, &belief, &delivered, keeping.boundary) {
        Ok(()) => {
            *local_oks += 1;
            class_step::ok();
        }
        Err(e) => {
            warn!(subscription = %plan.job.id, error = %e, "could not record webhook progress");
            *local_faults += 1;
            class_step::local_fault();
        }
    }
    backoff.succeeded(&plan.job.id);
    outcome.refused += 1;
    debug!(subscription = %plan.job.id, holds_none = belief.holds.is_empty(), "a webhook receiver named the token it holds");
}

/// Run one dispatch pass over every subscription this node owns.
///
/// Exposed rather than buried in the loop so a test can drive a single pass
/// deterministically instead of sleeping and hoping.
///
/// Three phases, and the split is deliberate: **plan** serially, **deliver**
/// concurrently under a bound, **apply** serially. Every engine read and write
/// is in a serial phase, so two subscriptions can never race each other's
/// progress records, and only the network call — the slow part, and the part a
/// dead endpoint stalls — overlaps.
pub async fn dispatch_once(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    me: NodeId,
    members: &BTreeSet<NodeId>,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    let owners = crate::ownership::Owners::over_set(me, members.clone());
    dispatch_once_owned(state, client, policy, &owners, backoff, limits).await
}

/// [`dispatch_once`], asking `owners` which subscriptions this member delivers:
/// the live members that may own webhooks by what they say about themselves,
/// which leaves out one that is catching up (ADR-201).
pub async fn dispatch_once_owned(
    state: &SharedState,
    client: &reqwest::Client,
    policy: &EgressPolicy,
    owners: &crate::ownership::Owners,
    backoff: &mut Backoff,
    limits: Limits,
) -> DispatchOutcome {
    use kimmy_storage::class_step::{self, Phase};
    let mut outcome = DispatchOutcome::default();
    let mut planned: Vec<Planned> = Vec::new();
    // The class's heartbeat for this pass (ADR-213): what it did locally, so a
    // pass that failed locally and succeeded at nothing is a bad cycle, and how
    // many subscriptions it owns.
    class_step::phase(Phase::Local);
    let mut local_faults = 0u64;
    let mut local_oks = 0u64;

    // The backlog, gathered as the pass already walks the registry rather
    // than recomputed on every `/metrics` scrape. The subscription counts are
    // read at the scrape instead (ADR-187).
    let mut backlog_ms = 0u64;
    let now_ms = kimmy_storage::physical_now_ms();

    // --- Phase 1: plan, serially -------------------------------------------
    // Any read in the plan that failed. The pass still delivers what it could
    // plan, but it reports neither a backlog nor progress: a subscription whose
    // read failed was not measured, and a backlog without it would be a
    // healthy value after a failed read (ADR-187).
    let mut read_failed = false;
    // Off the async worker, whole (ADR-199): the registry, each
    // subscription's progress and its oplog window are walks, subscriptions
    // are a client's to add, and the plan awaits nothing, so one hand-off
    // covers it. `true` when the pass ends here.
    let ended = kimmy_storage::blocking(|| {
        // The test switch fails this step **without calling the backend**.
        let loaded = if class_step::test_fail_step(class_step::Class::Webhooks) {
            Err(kimmy_storage::StorageError::Transaction("test fail step".into()))
        } else {
            load_jobs(state)
        };
        let jobs = match loaded {
            Ok(jobs) => jobs,
            Err(kimmy_storage::StorageError::Stopping(reason)) => {
                debug!(%reason, "webhook dispatch ended: this node is shutting down");
                return true;
            }
            Err(e) => {
                // Nothing is written: no backlog and no progress, so the
                // dispatcher's age goes on rising until a pass can read the
                // registry again. A bad cycle: no owner check ran, so `owned`
                // keeps its last value and the pass counts as a local failure
                // with no success.
                warn!(error = %e, "could not read the webhook registry; nothing was dispatched");
                class_step::local_fault();
                class_step::cycle(true);
                return true;
            }
        };
        let live: std::collections::HashSet<&str> = jobs.iter().map(|j| j.id.as_str()).collect();
        backoff.prune(&live);
        state.webhook_waits.lock().retain(|id, _| live.contains(id.as_str()));
        let mut owned_jobs = 0u64;
        for job in jobs {
            // A beat per subscription planned: a plan over a great many is long
            // and must not read as stuck.
            class_step::beat();
            if !owners.owns_subscription(&job.id) {
                // A member that does not deliver the subscription waits for nothing on its behalf.
                state.webhook_waits.lock().remove(&job.id);
                outcome.skipped_not_owner += 1;
                continue;
            }
            if job.invalidated {
                continue;
            }
            owned_jobs += 1;

            // **A receiver that keeps a token (unit WH, N2, 6.4):** the pass starts from the token it is believed to
            // hold, not from the records: ONE verdict on it (the one read, the refusals, N1), N1's wait answered first
            // (E4), then a refusal, which tells the receiver to read again (E3) from this member's present place.
            let keeping = if job.keeps_token {
                #[cfg(test)]
                if let Some(hook) = &backoff.before_read {
                    hook();
                }
                match start_from_token(state, &job) {
                    Ok(KeepingStart::Waits) => continue,
                    Ok(KeepingStart::Refused(refused, from)) => {
                        let present = match state.engine.version_vector() {
                            Ok(present) => present,
                            Err(e) => {
                                warn!(subscription = %job.id, error = %e, "could not read this node's version vector");
                                read_failed = true;
                                local_faults += 1;
                                class_step::local_fault();
                                continue;
                            }
                        };
                        let reason = match refused {
                            // A span this member holds only as state: the state was applied with no event.
                            ResumeRefusal::HeldSpan => {
                                kimmy_storage::InvalidateReason::StateApplied.as_str()
                            }
                            ResumeRefusal::Rewound
                            | ResumeRefusal::Collected
                            | ResumeRefusal::BelowTheFloor => EVENTS_NOT_RETAINED,
                        };
                        debug!(subscription = %job.id, ?refused, reason, "a webhook's token is refused here; its receiver is told to read again");
                        planned.push(read_again(state, job, &from, present, reason));
                        continue;
                    }
                    Ok(KeepingStart::Plan(from)) => Some(from),
                    Err(kimmy_storage::StorageError::Stopping(reason)) => {
                        debug!(%reason, "webhook dispatch ended: this node is shutting down");
                        return true;
                    }
                    Err(e) => {
                        warn!(
                            subscription = %job.id,
                            error = %e,
                            "could not read where a webhook's receiver stands, or record its arrival boundary"
                        );
                        read_failed = true;
                        local_faults += 1;
                        class_step::local_fault();
                        continue;
                    }
                }
            } else {
                None
            };

            let progress = match keeping.as_ref().map(|from| from.delivered.clone()) {
                Some(delivered) => Ok(delivered),
                None => union_progress(state, &job.id),
            };
            let mut progress = match progress {
                Ok(progress) => progress,
                // The node is stopping: the pass ends quietly, planning nothing
                // from a union it did not finish reading.
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "webhook dispatch ended: this node is shutting down");
                    return true;
                }
                // Not measured, and not planned: a lower union than the truth
                // could invalidate a subscription that is not behind.
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read a subscription's progress");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };
            // `behind` answers "from where must I read", which is the same question
            // anti-entropy asks of a peer. `None` means the subscription's progress
            // already covers everything this node holds — it is caught up, and
            // there is nothing to read, invalidate or deliver.
            // Read **before** the window is scanned, and the position it names is a
            // coverage claim (`OPLOG_VERSIONS`, invariant I): every entry of an origin
            // at or below it is held or marked held, so raising progress to it, capped
            // by how far the window went, can never step over an entry that arrives
            // later. An entry appended between this read and the scan is above it, so
            // it stays uncovered and is delivered by the next pass. Reading it after
            // the scan would cover that entry without ever having looked at it.
            let current = match state.engine.version_vector() {
                Ok(current) => current,
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read this node's version vector");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };
            let Some(from) = progress.behind(&current) else {
                // Nothing new: a receiver that holds none still gets its read-again ([MINE W20]).
                if let Some(keeping) = keeping.as_ref().filter(|k| k.lost()) {
                    let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                    planned.push(read_again(state, job, keeping, progress, reason));
                }
                continue;
            };

            // Backoff is checked after the progress read but before the oplog scan
            // and the delivery. Reading a small system collection is not what one
            // dead endpoint must not cost the others; dialling it is.
            if !backoff.ready(&job.id) {
                // Counted as backlog even though the scan is skipped: a
                // subscription is only in backoff because a delivery carrying
                // events just failed, so it is precisely the one falling behind.
                // The resume point's age is the honest approximation available
                // without reading the oplog.
                backlog_ms = backlog_ms.max(now_ms.saturating_sub(from.wall_ms));
                outcome.skipped_backoff += 1;
                continue;
            }

            #[cfg(test)]
            if let Some(hook) = &backoff.before_scan {
                hook();
            }
            // What this node applied, and nothing its log keeps only for a peer.
            let window = match state.engine.entries_for_delivery(
                from,
                BATCH * 4,
                kimmy_storage::WalkScope::Background,
            ) {
                Ok(window) => window,
                // The node is stopping: the pass ends quietly, and the next
                // start's delivers what this one did not.
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "webhook dispatch ended: this node is shutting down");
                    return true;
                }
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read the oplog for a subscription");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };
            // The events this subscription still needs may have been collected.
            // `from` is where it must resume; if that is behind the retention
            // horizon, the range no longer exists anywhere.
            //
            // **Read after the window, never before it** (fault 18, plan 4.2). A pass
            // that committed between a horizon read first and the window took what the
            // window then never saw, and the position passed it in silence. Read after,
            // a pass made before the window is in the horizon, and one made after it
            // took nothing the window did not already hold.
            if let Ok(horizon) = state.engine.oplog_collected_through()
                && horizon > Hlc::ZERO
                && from < horizon
            {
                invalidate(
                    state,
                    &job.id,
                    "delivery fell behind storage.oplog_retention_secs; the events it had not \
                     delivered have been collected",
                );
                outcome.invalidated += 1;
                continue;
            }
            #[cfg(test)]
            if let Some(hook) = &backoff.after_scan {
                hook();
            }
            // Where the window ended: the oplog's end, or the last entry it examined.
            // Every entry from `from` through there was looked at, wanted or not.
            let end = window_end(&window);
            let scanned = window.entries;
            let undelivered_wanted = scanned
                .iter()
                .filter(|e| wanted(e, job.collection_id, &job.operations))
                .filter(|e| progress.get(e.stamp.origin()) < e.stamp.hlc)
                .count();
            let batch: Vec<OplogEntry> = scanned
                .iter()
                .filter(|e| wanted(e, job.collection_id, &job.operations))
                .filter(|e| progress.get(e.stamp.origin()) < e.stamp.hlc)
                .take(BATCH)
                .cloned()
                .collect();

            if batch.is_empty()
                && let Some(keeping) = &keeping
            {
                // A keeping receiver's place moves only with a delivery: no heartbeat writes it, so a quiet
                // subscription reads this window again at its next pass (coverage and E2's empty delivery are 1c's).
                // A receiver that holds none still gets its read-again ([MINE W20]).
                if keeping.lost() {
                    let reason = kimmy_storage::InvalidateReason::StateApplied.as_str();
                    planned.push(read_again(state, job, keeping, progress, reason));
                }
                continue;
            }
            if batch.is_empty() {
                // Nothing here was this subscription's — every entry belonged to
                // another collection or another operation. Progress still advances
                // over them, because deciding an entry is not yours *is* the work,
                // and a position that never moves is one the retention horizon
                // eventually overtakes. A webhook on a quiet collection in a busy
                // database would otherwise be invalidated for falling behind events
                // it was never going to be sent.
                //
                // Safe by construction: `scanned` is contiguous from `from`, and
                // nothing in it matched `wanted`, so nothing deliverable is being
                // stepped over.
                //
                // Written forward on a heartbeat rather than every pass. Recording
                // progress is itself a write, so it appends the very entry the next
                // pass reads; doing it every tick would have an idle node writing
                // to the oplog — and replicating it — every two seconds forever.
                // Once a minute is far more often than retention needs and rare
                // enough to cost nothing. See `Limits::DEFAULT_PROGRESS_HEARTBEAT`.
                //
                // **Once per heartbeat, not twice.** The write is itself an entry of this
                // node's that the progress it records cannot hold, so the next pass finds
                // this node's own origin one entry behind with a resume point still old
                // enough to be stale, and would write again to catch up, leaving one more
                // entry behind. A subscription this node wrote for within the interval
                // waits for the next one, **when this window reached the end of the
                // oplog**: that is where nothing is left to walk and the write only
                // chases itself. A window that stopped short leaves the next to the next
                // pass, and what carries it there is the position this pass records, so
                // a long run of entries that are not the subscription's is walked one
                // window per pass and not one per interval.
                let stale = now_ms.saturating_sub(from.wall_ms)
                    >= limits.progress_heartbeat.as_millis() as u64
                    && !(matches!(end, WindowEnd::Exhausted)
                        && backoff.wrote_within(&job.id, limits.progress_heartbeat));
                if stale {
                    for entry in &scanned {
                        progress.observe(entry.stamp);
                    }
                    // And every origin the window did not mention: the whole window
                    // was looked at, so each is as far on as the window reached,
                    // and not past what this node held when it was read.
                    carry_forward(&mut progress, &current, end);
                    match record_progress(state, &job.id, &progress) {
                        Ok(()) => {
                            backoff.note_wrote(&job.id);
                            local_oks += 1;
                            class_step::ok();
                        }
                        Err(e) => {
                            warn!(subscription = %job.id, error = %e, "could not record webhook progress");
                            local_faults += 1;
                            class_step::local_fault();
                        }
                    }
                }
                continue;
            }

            // Backlog is the age of the oldest event this subscription has **not
            // delivered**, and it is only measured here — where there demonstrably
            // is one. Deriving it from the resume point instead would have an idle,
            // fully caught-up subscription report a backlog that grows with the
            // clock, which is an alert firing for a webhook that is working.
            if let Some(oldest) = batch.first() {
                backlog_ms = backlog_ms.max(now_ms.saturating_sub(oldest.stamp.hlc.wall_ms));
            }

            let frame = keeping.as_ref().map(|from| KeepingFrame {
                reserve: from.belief.holds.len()
                    + estimated_to(state, &job, from, &progress, &current),
                first: if from.lost() {
                    vec![invalidate_event(
                        &job,
                        kimmy_storage::InvalidateReason::StateApplied.as_str(),
                    )]
                } else {
                    Vec::new()
                },
                boundary: from.boundary,
            });
            let assembled = match assemble(
                &state.engine,
                &job,
                &batch,
                limits.max_payload_bytes,
                frame.as_ref(),
            ) {
                Ok(assembled) => assembled,
                Err(kimmy_storage::StorageError::Stopping(reason)) => {
                    debug!(%reason, "webhook dispatch ended: this node is shutting down");
                    return true;
                }
                Err(e) => {
                    warn!(subscription = %job.id, error = %e, "could not read what a webhook's events show");
                    read_failed = true;
                    local_faults += 1;
                    class_step::local_fault();
                    continue;
                }
            };
            let taken = assembled.stamps.len();
            // Sent: what was taken, less what was passed over below the boundary (N2-D).
            let events = taken - assembled.passed_over;
            // A batch passed over whole still sends its request, with no events: its `to` covers what was passed over,
            // so the next pass does not take the same entries again.
            // Through the whole window when this batch takes every wanted entry in it;
            // otherwise (the batch cap, the payload cap) only through the last entry
            // it takes, since the wanted ones after that are still to come.
            let through = match assembled.stamps.last() {
                Some(last) if taken < undelivered_wanted => WindowEnd::Through(*last),
                _ => end,
            };
            let delivery = match &keeping {
                None => assembled.into_delivery(&job.id),
                Some(from) => {
                    keeping_delivery(state, &job, from, assembled, &progress, &current, through)
                }
            };
            planned.push(Planned { job, progress, current, through, delivery, events });
        }
        // The owner checks ran: what this member owns, and a plan that read what it
        // needed is a local success.
        class_step::with_cell(|cell| cell.set_owned(owned_jobs));
        false
    });
    if ended {
        return outcome;
    }

    if !read_failed {
        state.metrics.set_webhook_backlog(backlog_ms / 1_000);
    }

    // --- Phase 2: deliver, concurrently under a bound ----------------------
    //
    // `max(1)` because a semaphore of zero permits never wakes. The config
    // refuses zero at startup; this makes a hand-built `Limits` in a test
    // deliver slowly rather than hang forever.
    let permits = Arc::new(tokio::sync::Semaphore::new(limits.max_concurrent_deliveries.max(1)));
    // `Remote`: every wait in these deliveries is bounded by a timer of ours (one
    // deadline covers the egress check and the send), and each completion beats.
    if !planned.is_empty() {
        class_step::phase(Phase::Remote);
    }
    let results = futures::future::join_all(planned.iter().map(|plan| {
        let permits = Arc::clone(&permits);
        async move {
            // Held for the request only. A subscription waiting for a permit is
            // not holding one.
            let _permit = permits.acquire().await;
            let result = deliver(client, policy, &plan.job, &plan.delivery).await;
            class_step::beat();
            result
        }
    }))
    .await;
    class_step::phase(Phase::Local);

    // --- Phase 3: apply, serially ------------------------------------------
    for (mut plan, result) in planned.into_iter().zip(results) {
        let result = match result {
            // A keeping receiver named the token it holds (6.2): recorded, and planned from at the next pass.
            Ok(Landed::Named(named)) => {
                heard_named(
                    state,
                    &plan,
                    named,
                    backoff,
                    &mut outcome,
                    &mut local_oks,
                    &mut local_faults,
                );
                continue;
            }
            Ok(Landed::Accepted) => Ok(()),
            Err(failure) => Err(failure),
        };
        match result {
            Ok(()) => {
                for stamp in &plan.delivery.stamps {
                    plan.progress.observe(*stamp);
                }
                // Every origin as far on as the window was gone through, so an origin
                // with nothing wanted in it (this node's own, say) does not pin the
                // next scan at its floor.
                carry_forward(&mut plan.progress, &plan.current, plan.through);
                #[cfg(test)]
                if backoff.stop_after_accept.as_ref().is_some_and(|stop| stop()) {
                    return outcome;
                }
                // Recorded only after the endpoint accepted it. Recording first
                // would turn a failed delivery into a silently skipped event. A keeping receiver's record keeps the
                // token it now holds, heard now (W15).
                let recorded = match &plan.delivery.keeping {
                    Some(keeping) => {
                        let belief = Belief {
                            holds: keeping.to.clone(),
                            place: keeping.to.clone(),
                            heard_ms: kimmy_storage::physical_now_ms() as i64,
                        };
                        record_keeping(
                            state,
                            &plan.job.id,
                            &belief,
                            &keeping.delivered,
                            keeping.boundary,
                        )
                    }
                    None => record_progress(state, &plan.job.id, &plan.progress),
                };
                match recorded {
                    Ok(()) => {
                        // The position was just written: the heartbeat waits out its interval
                        // from here, not writing again on the first idle pass.
                        backoff.note_wrote(&plan.job.id);
                        local_oks += 1;
                        class_step::ok();
                    }
                    // A `record_progress` error after a delivery that landed: this
                    // member's store, so a local fault.
                    Err(e) => {
                        warn!(subscription = %plan.job.id, error = %e, "could not record webhook progress");
                        local_faults += 1;
                        class_step::local_fault();
                    }
                }
                backoff.succeeded(&plan.job.id);
                state.metrics.record_webhook_delivery(true, plan.events);
                outcome.delivered += plan.events;
                debug!(subscription = %plan.job.id, events = plan.events, "delivered");
            }
            Err(failure) => {
                // Neutral for yielding either way: a delivery that fails is an
                // endpoint, a resolver or a network, which says nothing of this
                // member's health; a policy refusal of an address is this node's
                // configuration, and not health either.
                if failure.config {
                    class_step::config_fault();
                } else {
                    class_step::remote_fault();
                }
                // A host not looked up because the node's lookups were all
                // busy says nothing about this subscription's endpoint, and
                // they can be filled by somebody else's names: it is retried
                // at the next pass without counting against the backoff.
                if !failure.lookups_busy {
                    backoff.failed(&plan.job.id);
                }
                state.metrics.record_webhook_delivery(false, plan.events);
                outcome.failed += 1;
                if failure.lookups_busy {
                    // Takes no backoff, so every pass retries it: a WARN per
                    // pass per subscription would be a log line a second for
                    // as long as somebody else holds the lookups. Counted as a
                    // failed delivery above all the same.
                    debug!(
                        subscription = %plan.job.id,
                        error = %failure.message,
                        "webhook delivery deferred; the node's lookups are busy"
                    );
                } else {
                    warn!(
                        subscription = %plan.job.id,
                        url = %plan.job.url,
                        error = %failure.message,
                        attempts = backoff.failure_count(&plan.job.id),
                        "webhook delivery failed"
                    );
                }
            }
        }
    }
    // A pass in which local steps failed and none succeeded is a bad cycle.
    class_step::cycle(local_faults > 0 && local_oks == 0);
    outcome
}

/// Why a delivery failed.
#[derive(Debug)]
struct Failure {
    /// The egress policy refused an address (blocked, not http, no host): this
    /// node's configuration, which counts as a config fault and not as a remote
    /// one. Everything else (transport, a status, a timeout, an unresolvable host)
    /// is remote.
    config: bool,
    message: String,
    /// The host was not looked up because the node's lookups were all busy
    /// (`kimmy_egress::MAX_LOOKUPS_IN_FLIGHT`): not counted against the
    /// subscription's backoff.
    lookups_busy: bool,
    /// The delivery's own deadline ran out, in the lookup of the host or in the
    /// send: a typed remote failure, whatever the message says.
    timed_out: bool,
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self { message, lookups_busy: false, config: false, timed_out: false }
    }
}

async fn deliver(
    client: &reqwest::Client,
    policy: &EgressPolicy,
    job: &Job,
    delivery: &Delivery,
) -> Result<Landed, Failure> {
    deliver_within(client, policy, job, delivery, DELIVERY_TIMEOUT).await
}

/// [`deliver`] under a deadline the caller names: [`DELIVERY_TIMEOUT`] in the
/// dispatcher, and a short one in the test that proves a hung resolver fails the
/// delivery as a timeout and holds no runtime worker meanwhile.
async fn deliver_within(
    client: &reqwest::Client,
    policy: &EgressPolicy,
    job: &Job,
    delivery: &Delivery,
    timeout: Duration,
) -> Result<Landed, Failure> {
    // No URL and no subscription id on the span. A webhook URL is an operator's
    // endpoint and its path routinely carries a token; the subscription id is
    // already in the log line beside every outcome, where it is not being
    // shipped to a third party (ADR-068).
    let span = tracing::info_span!(
        "webhook.deliver",
        otel.kind = "client",
        events = delivery.stamps.len() as i64,
    );
    let _entered = span.enter();

    // One deadline for the check and the send. The check resolves the host,
    // and a resolver that does not answer is this delivery failing, retried
    // under the subscription's backoff like an endpoint that does not answer:
    // neither may hold the pass past the delivery timeout, and the lookup runs
    // on the blocking pool, so it holds no runtime worker while it waits.
    let deadline = tokio::time::Instant::now() + timeout;

    // Re-checked here, not just at registration: a name that resolved publicly
    // then can resolve inward now. And kept beside the client's own resolver,
    // because behind a proxy that resolver sees only the proxy's name: this is
    // then the only check of the target's addresses.
    match tokio::time::timeout_at(deadline, policy.check_async(&job.url)).await {
        Ok(checked) => checked.map_err(|e| Failure {
            message: e.to_string(),
            lookups_busy: e.is_lookups_busy(),
            config: !e.is_transient(),
            timed_out: false,
        })?,
        Err(_) => {
            return Err(Failure {
                message: format!(
                    "the host did not resolve within the {} s delivery timeout",
                    timeout.as_secs()
                ),
                lookups_busy: false,
                config: false,
                timed_out: true,
            });
        }
    }

    // Signed at the moment of sending rather than when the batch was planned,
    // so the timestamp a receiver checks against replay is the send time.
    let timestamp = kimmy_storage::physical_now_ms();
    let signature = sign(&job.secret, timestamp, &delivery.body);
    let first = delivery.first_event_id.clone();

    let mut request = client
        .post(&job.url)
        .header("content-type", "application/json")
        .header("x-kimmy-event-id", first)
        .header("x-kimmy-timestamp", timestamp.to_string())
        .header("x-kimmy-signature", signature)
        .body(delivery.body.clone());

    // Carry the trace across the boundary, so a receiver that also speaks W3C
    // trace context can show the delivery it handled as a continuation of the
    // write that caused it. **Not signed**, deliberately: `sign` covers the
    // body and the timestamp, which is what replay protection needs, and adding
    // a header a proxy is allowed to rewrite to the signed set would turn any
    // tracing-aware hop into a delivery failure.
    //
    // With no propagator installed the closure writes nothing, so a node with
    // telemetry off sends exactly the headers it always did — which the
    // `no_traceparent_when_nothing_is_installed` test pins.
    let mut headers = std::collections::HashMap::new();
    opentelemetry::global::get_text_map_propagator(|propagator| {
        propagator.inject_context(&span.context(), &mut MapInjector(&mut headers));
    });
    for (name, value) in headers {
        request = request.header(name, value);
    }

    let response = match tokio::time::timeout_at(deadline, request.send()).await {
        Ok(sent) => sent.map_err(|e| Failure::from(e.to_string()))?,
        Err(_) => {
            return Err(Failure {
                message: format!(
                    "the endpoint did not answer within the {} s delivery timeout",
                    timeout.as_secs()
                ),
                lookups_busy: false,
                config: false,
                timed_out: true,
            });
        }
    };

    let status = response.status();
    let Some(keeping) = &delivery.keeping else {
        return if status.is_success() {
            Ok(Landed::Accepted)
        } else {
            Err(format!("endpoint returned {status}").into())
        };
    };
    // A keeping receiver (6.2): it accepts with a 2xx that echoes `to`, and refuses with a `412` naming what it holds.
    let named =
        response.headers().get(TOKEN_HEADER).and_then(|v| v.to_str().ok()).map(str::to_string);
    if status.is_success() {
        // A 2xx without the echo is a failed delivery, retried: a receiver that ignores the rule must not move the
        // place (WH-25).
        return match named {
            Some(echo) if echo == keeping.to => Ok(Landed::Accepted),
            _ => {
                Err(format!("endpoint returned {status} without echoing the delivery's token")
                    .into())
            }
        };
    }
    match (status, named) {
        (reqwest::StatusCode::PRECONDITION_FAILED, Some(named)) => Ok(Landed::Named(named)),
        // A `412` that names no token (a proxy's own) is a failed delivery, under backoff, and never "holds none"
        // ([MINE W25]).
        (reqwest::StatusCode::PRECONDITION_FAILED, None) => {
            Err("endpoint returned 412 naming no token".to_string().into())
        }
        (status, _) => Err(format!("endpoint returned {status}").into()),
    }
}

/// Collect the propagated headers before they are attached to a request.
///
/// A map rather than injecting straight into `reqwest::RequestBuilder`, because
/// `Injector::set` takes `&mut self` and a builder is consumed by `header`.
/// Going through a map also makes the injected set testable without a socket.
struct MapInjector<'a>(&'a mut std::collections::HashMap<String, String>);

impl opentelemetry::propagation::Injector for MapInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        self.0.insert(key.to_string(), value);
    }
}

/// Run the dispatcher until the process ends.
/// The delivery client, built before the dispatcher is spawned.
///
/// Separate from [`run`] so that a client which will not build is a **startup
/// failure** rather than a task that returns (ADR-184). It used to be built
/// inside `run`, which logged and returned — and since nothing watched the
/// task, the node went on serving with webhooks permanently undelivered. The
/// comment below already called that "loudly"; an error line at startup
/// followed by silence for ever is not.
///
/// There is no configuration that turns webhook delivery off. A subscription is
/// created at runtime through the API, and the configuration's own validation
/// refuses a zero payload cap on the grounds that a node "may deliver
/// webhooks" — so the duty is mandatory on every node, and a node that cannot
/// construct its egress protections does not start.
pub fn client(policy: &EgressPolicy) -> reqwest::Result<reqwest::Client> {
    // Redirects are refused: a permitted host answering `302` to
    // `169.254.169.254` would otherwise walk the request through the policy.
    // And the client resolves through the policy itself, so the addresses the
    // egress check approves are the addresses the connection uses — two
    // separate resolutions would give a zero-TTL name a window between them.
    //
    // Not `unwrap_or_default()` anywhere up the call: a default client follows
    // redirects and resolves unchecked, so falling back to it would silently
    // shed both egress protections.
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(crate::egress::CheckedResolver::new(policy.clone())))
        .build()
}

pub async fn run(
    state: SharedState,
    policy: EgressPolicy,
    me: NodeId,
    members: Option<kimmy_cluster::Members>,
    limits: Limits,
    client: reqwest::Client,
    shutdown: kimmy_task::Shutdown,
) {
    use kimmy_storage::class_step::{self, Phase};
    info!("webhook dispatcher started");
    let owners = crate::ownership::Owners::over(me, members).gated_by(state.catch_up().cloned());
    let mut backoff = Backoff::default();
    loop {
        // Asked every tick rather than once: the whole point is that ownership
        // follows the live set, and what its members say, as they change.
        // Node ids, not addresses: ownership must follow the node, not where
        // it happens to be listening (ADR-051).
        // The pass itself always runs on the tick. Backoff is held per
        // subscription inside it, so a failing endpoint delays only its own
        // deliveries and every other subscription keeps its cadence.
        dispatch_once_owned(&state, &client, &policy, &owners, &mut backoff, limits).await;
        // At the task's own `Waiting` point: where the test switch's stall blocks,
        // and where the heartbeat's phase says it is between passes.
        class_step::phase(Phase::Waiting);
        kimmy_task::stall_point("webhook_dispatcher", &shutdown).await;
        tokio::time::sleep(TICK).await;
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use kimmy_core::Epoch;
    use kimmy_core::{DocId, NodeId, Stamp};

    use super::*;
    use crate::second_dispatcher::a_second_dispatcher;

    fn node(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 16])
    }

    /// **The position is read before the window is scanned.** An entry that lands
    /// after the scan, older than the window's end but above this node's position for
    /// its origin as the pass read it, was never looked at, so it must not be covered:
    /// the next pass delivers it. Read after the scan, the position would include it
    /// and progress would be raised over an event nobody sent.
    ///
    /// The entry is landed by the seam (`Backoff::with_after_scan_hook`) right after
    /// the scan.
    #[tokio::test]
    async fn an_entry_that_lands_after_the_scan_is_not_covered_by_the_pass() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();

        // A receiver that accepts every delivery.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );

        let (q, x) = (node(0x11), node(0x22));
        let base = kimmy_storage::physical_now_ms() - 600_000;
        let entry = |origin: NodeId, ms: u64, n: i64| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(base + ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: watched.id,
            doc_id: Some(DocId::Int64(n)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": n }).unwrap()),
            meta: None,
        };
        // More than a window of `Q`'s entries, and one early entry of `X`, all of it
        // covered by a record another node wrote.
        for n in 0..300i64 {
            state.engine.apply_remote(&watched, &entry(q, n as u64, n)).unwrap();
        }
        state.engine.apply_remote(&watched, &entry(x, 10, 1_000)).unwrap();
        let progress =
            state.engine.create_system_collection("__kimmy", "__webhook_progress").unwrap_or_else(
                |_| state.engine.get_collection("__kimmy", "__webhook_progress").unwrap(),
            );
        let bytes = |ms: u64| bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: Hlc::new(base + ms, 0).to_bytes().to_vec(),
        };
        state
            .engine
            .insert(
                &progress,
                bson::doc! { "_id": format!("wh_a:{q}"),
                "delivered": {
                    kimmy_core::Origin::new(q, Epoch::ZERO).to_string(): bytes(299),
                    kimmy_core::Origin::new(x, Epoch::ZERO).to_string(): bytes(10),
                } },
            )
            .unwrap();

        // The seam lands `X`'s second entry once, after the first window is scanned:
        // older than that window's end (the 256th entry), above `X`'s position.
        let landed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, meta, flag) =
            (Arc::clone(&state.engine), watched.clone(), Arc::clone(&landed));
        let late = entry(x, 100, 1_001);
        let mut backoff = Backoff::default().with_after_scan_hook(move || {
            if !flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_remote(&meta, &late).unwrap();
            }
        });

        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        let mut delivered = 0;
        for _ in 0..8 {
            delivered +=
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await
                    .delivered;
        }
        assert!(landed.load(std::sync::atomic::Ordering::SeqCst), "the seam ran");
        assert_eq!(delivered, 1, "the entry that landed after the scan is delivered, once");
    }

    /// A receiver that answers every delivery 200, for the life of the test.
    async fn a_receiver_that_accepts_everything() -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        addr
    }

    /// Fault 18 (plan 4.2, row RA-5): **the retention horizon is read with the window, not before it.** A retention
    /// pass commits after this pass has read the horizon and before it reads the window (the seam
    /// `Backoff::with_before_scan_hook`), and removes an insert the subscription wants and was never sent, keeping a
    /// newer one. The subscription is stopped, or the removed insert is delivered: its position never passes it with
    /// neither. ("Stopped" is today's stop, which WH re-pins; this row holds neither arm over the other.)
    #[tokio::test]
    async fn a_removal_between_the_horizon_and_the_window_is_not_passed_over() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();
        let addr = a_receiver_that_accepts_everything().await;
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );
        let newest = |engine: &kimmy_storage::Engine| {
            engine
                .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
                .unwrap()
                .into_iter()
                .rfind(|e| e.kind == OpKind::Insert && e.collection == watched.id)
                .expect("premise: the insert's entry")
        };
        std::thread::sleep(Duration::from_millis(20));
        state.engine.insert(&watched, bson::doc! { "_id": 1i64 }).unwrap();
        let first = newest(state.engine.as_ref());
        std::thread::sleep(Duration::from_millis(20));
        state.engine.insert(&watched, bson::doc! { "_id": 2i64 }).unwrap();
        let second = newest(state.engine.as_ref());
        assert!(first.stamp.hlc.wall_ms < second.stamp.hlc.wall_ms, "premise: the first is older");
        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, kept, flag) = (Arc::clone(&state.engine), second.clone(), Arc::clone(&seamed));
        let mut backoff = Backoff::default().with_before_scan_hook(move || {
            if !flag.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine
                    .collect_garbage_at(
                        kept.stamp.hlc.wall_ms + 1_000,
                        kimmy_storage::RetentionPolicy::new(1, u64::MAX),
                    )
                    .unwrap();
            }
        });
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());

        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;

        assert!(seamed.load(std::sync::atomic::Ordering::SeqCst), "premise: the seam ran");
        assert!(
            !state.engine.has_oplog_entry(&first.stamp).unwrap()
                && state.engine.has_oplog_entry(&second.stamp).unwrap(),
            "premise: the pass removed the first insert and kept the second"
        );
        assert!(
            outcome.invalidated == 1 || outcome.delivered == 2,
            "CLAIM: the subscription is stopped, or the removed insert is delivered: {outcome:?}"
        );
    }

    /// **A write the log keeps and this member never applied is delivered to
    /// nobody, and does not hold the position back.** It comes last in the
    /// window here, so a pass that left it out of what it sends and still
    /// counted it among what it has to send would stop short of it.
    ///
    /// Hand-built, for the lost write to come last: the row of the newer write
    /// it lost to is taken out of the log, as retention takes an entry.
    #[tokio::test]
    async fn a_write_never_applied_is_not_delivered_and_the_position_passes_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let watched = state.engine.create_collection("shop", "orders").unwrap();

        // A receiver that accepts every delivery.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 4096];
                    loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break;
                            }
                        }
                    }
                    let _ = stream
                        .write_all(
                            b"HTTP/1.1 200 X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );

        let (q, x) = (node(0x11), node(0x22));
        let base = kimmy_storage::physical_now_ms() - 600_000;
        let entry = |origin: NodeId, ms: u64, n: i64| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(base + ms, 0), origin, Epoch::ZERO),
            kind: OpKind::Insert,
            collection: watched.id,
            doc_id: Some(DocId::Int64(n)),
            body: Some(bson::serialize_to_vec(&bson::doc! { "_id": n }).unwrap()),
            meta: None,
        };
        let (wanted_one, newer, lost) = (entry(q, 100, 2), entry(q, 300, 1), entry(x, 200, 1));
        assert!(state.engine.apply_remote(&watched, &wanted_one).unwrap(), "premise: applied");
        assert!(state.engine.apply_remote(&watched, &newer).unwrap(), "premise: applied");
        assert!(!state.engine.apply_remote(&watched, &lost).unwrap(), "premise: it lost");
        state.engine.collect_oplog_entry_for_test(&newer.stamp);

        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        let mut backoff = Backoff::default();

        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;

        assert_eq!(outcome.delivered, 1, "CLAIM: the applied write alone is delivered");
        let progress = state.engine.get_collection(WEBHOOKS_DB, PROGRESS_COLLECTION).unwrap();
        let record = state
            .engine
            .get(&progress, &DocId::String(format!("wh_a:{}", state.engine.node_id())))
            .unwrap()
            .expect("premise: the pass recorded its position");
        let x_origin = kimmy_core::Origin::new(x, Epoch::ZERO).to_string();
        let reached = match record.get_document("delivered").unwrap().get(&x_origin) {
            Some(bson::Bson::Binary(binary)) => {
                Some(Hlc::from_bytes(binary.bytes.as_slice().try_into().unwrap()))
            }
            _ => None,
        };
        assert!(
            reached.is_some_and(|reached| reached >= lost.stamp.hlc),
            "CLAIM: the position reaches past the write that was not delivered: {record}"
        );
    }

    /// An origin is raised to the lower of its position and the window's end, and an
    /// origin already further on is left where it is: progress only moves forward.
    #[test]
    fn carrying_forward_raises_to_the_lower_of_position_and_window_end_and_never_lowers() {
        let (a, b, c) = (node(1), node(2), node(3));
        let mut progress = VersionVector::new();
        progress.insert(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO), Hlc::new(900, 0)); // already past the window
        progress.insert(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO), Hlc::new(10, 0));
        let mut current = VersionVector::new();
        current.insert(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO), Hlc::new(1_000, 0));
        current.insert(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO), Hlc::new(1_000, 0));
        current.insert(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO), Hlc::new(50, 0)); // below the window's end: only its own position
        carry_forward(
            &mut progress,
            &current,
            WindowEnd::Through(Stamp::new(Hlc::new(500, 0), c, Epoch::ZERO)),
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(a, kimmy_core::Epoch::ZERO)),
            Hlc::new(900, 0),
            "never lowered"
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO)),
            Hlc::new(500, 0),
            "raised to the window's end"
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO)),
            Hlc::new(50, 0),
            "and no further than this node held"
        );
        // The tail of the oplog: everything this node held.
        carry_forward(&mut progress, &current, WindowEnd::Exhausted);
        assert_eq!(
            progress.get(kimmy_core::Origin::new(b, kimmy_core::Epoch::ZERO)),
            Hlc::new(1_000, 0)
        );
        assert_eq!(
            progress.get(kimmy_core::Origin::new(c, kimmy_core::Epoch::ZERO)),
            Hlc::new(50, 0)
        );
    }

    /// A window that reached the end of the oplog is the whole tail, and one that did
    /// not ends at the last entry it examined.
    #[test]
    fn a_window_ends_at_the_tail_or_at_its_last_entry() {
        let entry = |ms: u64, byte: u8| kimmy_core::OplogEntry {
            stamp: Stamp::new(Hlc::new(ms, 0), node(byte), Epoch::ZERO),
            kind: OpKind::Insert,
            collection: kimmy_core::CollectionId(1),
            doc_id: Some(DocId::Int64(1)),
            body: None,
            meta: None,
        };
        let window = |exhausted: bool, scanned_to: u64| kimmy_storage::OplogWindow {
            entries: vec![entry(10, 1), entry(20, 2)],
            scanned_to: Hlc::new(scanned_to, 0),
            exhausted,
            passed_through: None,
        };
        assert_eq!(window_end(&window(true, 20)), WindowEnd::Exhausted);
        assert_eq!(
            window_end(&window(false, 20)),
            WindowEnd::Through(Stamp::new(Hlc::new(20, 0), node(2), Epoch::ZERO))
        );
        // The scan examined rows past the last one kept: the last entry is as far as
        // anything was delivered. And one that stopped short of it (a row withheld at
        // the end) claims only what it examined, under the last entry's origin.
        assert_eq!(
            window_end(&window(false, 25)),
            WindowEnd::Through(Stamp::new(Hlc::new(20, 0), node(2), Epoch::ZERO))
        );
        assert_eq!(
            window_end(&window(false, 15)),
            WindowEnd::Through(Stamp::new(Hlc::new(15, 0), node(2), Epoch::ZERO))
        );
    }

    fn subscribe(state: &SharedState, id: &str, record: bson::Document) {
        let meta =
            state.engine.create_system_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap_or_else(
                |_| state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap(),
            );
        let mut document = bson::doc! { "_id": id };
        document.extend(record);
        state.engine.insert(&meta, document).unwrap();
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

        pub(crate) fn lookup(self: &Arc<Self>) -> crate::egress::Lookup {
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

    fn a_delivery(url: &str) -> (Job, Delivery) {
        let job = Job {
            id: "wh_test".into(),
            url: url.into(),
            secret: "s".into(),
            database: "shop".into(),
            collection: "orders".into(),
            collection_id: 1,
            operations: Vec::new(),
            invalidated: false,
            keeps_token: false,
        };
        (
            job,
            Delivery {
                body: "{}".into(),
                stamps: Vec::new(),
                first_event_id: String::new(),
                keeping: None,
            },
        )
    }

    /// **A resolver that does not answer fails the delivery at its deadline,
    /// and holds no runtime worker meanwhile.** The egress check before a
    /// delivery used to resolve the host with a blocking `getaddrinfo` on the
    /// dispatcher's worker, outside the delivery timeout: a DNS outage held the
    /// worker for the resolver's own timeout, once per delivery in turn.
    ///
    /// On a runtime of one thread, a probe task counts the turns it gets while
    /// the lookup is held: none, if the lookup holds the thread. Time is
    /// paused and moved by hand, so the deadline is the delivery's own and
    /// nothing that passes is timed. The failure is the delivery's, in its own
    /// words, and not a policy refusal.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_that_never_answers_fails_the_delivery_at_its_deadline_off_the_worker() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hangs.example/hook");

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
        let delivering =
            tokio::spawn(async move { deliver(&client, &policy, &job, &delivery).await });
        hung.until_entered().await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert!(
            turns_while_held.load(SeqCst) > 0,
            "the runtime ran nothing while the lookup was held"
        );
        assert!(hung.held(), "the lookup returned before the runtime ran anything else");
        probe.abort();

        tokio::time::advance(DELIVERY_TIMEOUT).await;
        for _ in 0..100 {
            if delivering.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(delivering.is_finished(), "the delivery outlived its deadline");
        assert!(hung.held(), "premise: the lookup is still unanswered");
        let err = delivering.await.unwrap().unwrap_err();
        assert_eq!(err.message, "the host did not resolve within the 10 s delivery timeout");
        assert!(!err.lookups_busy, "a lookup that ran out the deadline counts as a failure");
        hung.release();
    }

    /// **The canary** (A9, on real time). A runtime of **one worker**, a resolver
    /// that blocks on a channel the test holds, and a delivery with a short
    /// injected deadline. While the resolver is blocked a canary task on the same
    /// single worker must complete (it can only if the lookup holds no runtime
    /// worker), and the delivery then fails as a typed remote timeout, and not as a
    /// configuration fault. **No assertion depends on elapsed time**: the 30 s is a
    /// ceiling that fails only on a hang, which is what the synchronous check
    /// restored would be.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn a_hung_resolver_holds_no_worker_and_the_delivery_times_out_as_remote() {
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hung.example/hook");
        let ceiling = Duration::from_secs(30);
        let delivering = tokio::spawn(async move {
            deliver_within(&client, &policy, &job, &delivery, Duration::from_millis(200)).await
        });
        hung.until_entered().await;
        assert!(hung.held(), "premise: the resolver is blocked on the test's channel");
        let (told, canary) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _ = told.send(());
        });
        tokio::time::timeout(ceiling, canary)
            .await
            .expect("the canary ran while the resolver was held (the ceiling is for a hang)")
            .unwrap();
        assert!(hung.held(), "the canary finished while the resolver was still blocked");
        let failed = tokio::time::timeout(ceiling, delivering)
            .await
            .expect("the delivery ended (the ceiling is for a hang)")
            .unwrap()
            .unwrap_err();
        assert!(failed.timed_out, "typed as a timeout: {failed:?}");
        assert!(!failed.config && !failed.lookups_busy, "and remote: {failed:?}");
        hung.release();
    }

    /// **A stop during a hung lookup does not wait for it.** The supervisor
    /// stops the dispatcher by aborting it, which lands at its next yield; the
    /// lookup holds a blocking-pool thread, not the task, so the delivery ends
    /// at once and the lookup is left to finish with nobody waiting.
    #[tokio::test(start_paused = true)]
    async fn a_stop_during_a_hung_lookup_ends_the_delivery_without_waiting_for_the_lookup() {
        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let client = client(&policy).unwrap();
        let (job, delivery) = a_delivery("http://hangs.example/hook");
        let delivering =
            tokio::spawn(async move { deliver(&client, &policy, &job, &delivery).await });
        hung.until_entered().await;

        delivering.abort();
        let ended = delivering.await;
        assert!(ended.as_ref().is_err_and(|e| e.is_cancelled()), "{ended:?}");
        assert!(hung.held(), "the delivery ended while the lookup was still unanswered");
        hung.release();
    }

    /// The heartbeat a pass leaves (ADR-213), read back from the class's own cell: a
    /// delivery that fails is **remote** (an endpoint's doing, never this member's),
    /// an address the egress policy refuses is **config**, a registry that cannot be
    /// read is **local** and a bad cycle, and what the member owned is counted. A
    /// cell on the pass's task, so only it sees them.
    #[tokio::test(flavor = "current_thread")]
    async fn a_pass_classifies_what_it_saw_as_remote_config_or_local_and_counts_what_it_owns() {
        use kimmy_storage::class_step::{self, ClassCell, MonotonicClock};
        let cell = |_: &str| ClassCell::leak(std::sync::Arc::new(MonotonicClock::new()));
        let pass = |state: SharedState, policy: EgressPolicy, cell: &'static ClassCell| async move {
            let client = client(&policy).unwrap();
            let mut backoff = Backoff::default();
            let (me, live) = (NodeId::generate(), BTreeSet::new());
            class_step::scope(cell, async {
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await
            })
            .await
        };
        let event_for = |dir: &tempfile::TempDir, url: &str| {
            let state = crate::state::tests::a_state(dir);
            let coll = state.engine.create_collection("shop", "orders").unwrap();
            subscribe(
                &state,
                "wh_a",
                bson::doc! {
                    "url": url, "secret": "s", "database": "shop",
                    "collection": "orders", "operations": ["insert"],
                },
            );
            state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
            state
        };

        // An endpoint nothing listens on: remote.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let remote = cell("remote");
        let outcome = pass(
            state,
            EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
            remote,
        )
        .await;
        assert_eq!(outcome.failed, 1, "the delivery failed");
        let r = remote.reading();
        assert_eq!((r.remote_fault, r.config_fault, r.local_fault), (1, 0, 0), "{r:?}");
        assert_eq!(
            (r.owned, r.cycles, r.cycles_bad),
            (1, 1, 0),
            "it owned the subscription: {r:?}"
        );

        // An address the policy refuses: config, and not remote.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let config = cell("config");
        let outcome =
            pass(state, EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()), config).await;
        assert_eq!(outcome.failed, 1);
        let r = config.reading();
        assert_eq!((r.config_fault, r.remote_fault, r.local_fault), (1, 0, 0), "{r:?}");

        // A registry the pass cannot read: a local fault and a bad cycle, owning
        // nothing it could count.
        let dir = tempfile::tempdir().unwrap();
        let state = event_for(&dir, "http://127.0.0.1:1/hook");
        let local = cell("local");
        class_step::test_fail_step_on_this_thread(class_step::Class::Webhooks, true);
        pass(state, EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()), local).await;
        class_step::test_fail_step_on_this_thread(class_step::Class::Webhooks, false);
        let r = local.reading();
        assert_eq!((r.local_fault, r.remote_fault, r.config_fault), (1, 0, 0), "{r:?}");
        assert_eq!((r.cycles, r.cycles_bad, r.owned), (1, 1, 0), "{r:?}");
    }

    /// **A delivery whose host was not looked up, because the node's lookups
    /// were all busy, does not count against its subscription's backoff.** The
    /// lookups can be filled by somebody else's names; counting them would back
    /// every subscription off for up to five minutes on another's doing. It is
    /// failed, counted and logged, and tried again at the next pass. A host
    /// that was looked up and did not resolve still counts.
    #[tokio::test]
    async fn a_delivery_refused_for_busy_lookups_is_retried_at_the_next_pass_without_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let coll = state.engine.create_collection("shop", "orders").unwrap();
        subscribe(
            &state,
            "wh_a",
            bson::doc! {
                "url": "http://busy.example/hook", "secret": "s", "database": "shop",
                "collection": "orders", "operations": ["insert"],
            },
        );
        state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();

        let hung = HungLookup::new();
        let policy =
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(hung.lookup());
        let holders: Vec<_> = (0..crate::egress::MAX_LOOKUPS_IN_FLIGHT)
            .map(|i| {
                let policy = policy.clone();
                tokio::spawn(
                    async move { policy.check_async(&format!("http://h{i}.example/")).await },
                )
            })
            .collect();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }

        let client = client(&policy).unwrap();
        let mut backoff = Backoff::default();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        for pass in 0..2 {
            let outcome =
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await;
            assert_eq!(
                (outcome.failed, outcome.skipped_backoff),
                (1, 0),
                "pass {pass}: {outcome:?}"
            );
            assert_eq!(backoff.failure_count("wh_a"), 0, "pass {pass}");
        }

        hung.release();
        for holder in holders {
            let _ = holder.await;
        }
        let outcome =
            dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                .await;
        assert_eq!(outcome.failed, 1, "{outcome:?}");
        assert_eq!(backoff.failure_count("wh_a"), 1, "a host that did not resolve counts");
    }

    /// **Behind a proxy, the check before the send is the only check of the
    /// target.** A client that sends through a proxy, as one honouring
    /// `HTTP_PROXY` does, dials the proxy, so its own checked resolver is asked
    /// about the proxy and never about the target. A host that resolves inward
    /// has to be refused by the check `deliver` makes first, and the request
    /// must never reach the proxy.
    #[tokio::test]
    async fn behind_a_proxy_the_check_before_the_send_refuses_an_inward_host() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // A proxy that answers every request `200` and counts them.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&requests);
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                counted.fetch_add(1, SeqCst);
                let mut buf = vec![0u8; 4096];
                let _ = socket.read(&mut buf).await;
                let _ = socket
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                    .await;
            }
        });

        let inward: crate::egress::Lookup =
            Arc::new(|_host: &str| Ok(vec!["10.0.0.5".parse().unwrap()]));
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()).with_lookup(inward);
        // The delivery client as `client` builds it, sending through the proxy.
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .dns_resolver(Arc::new(crate::egress::CheckedResolver::new(policy.clone())))
            .proxy(reqwest::Proxy::http(format!("http://{proxy}")).unwrap())
            .build()
            .unwrap();

        // Premise: the client's own resolver never sees the target. Sent
        // straight, the request goes through the proxy and is answered.
        let straight = client.post("http://inward.example/hook").send().await.unwrap();
        assert!(straight.status().is_success(), "{}", straight.status());
        assert_eq!(requests.load(SeqCst), 1);

        let (job, delivery) = a_delivery("http://inward.example/hook");
        let err = deliver(&client, &policy, &job, &delivery).await.unwrap_err().message;
        assert!(err.contains("10.0.0.5") && err.contains("not a public address"), "{err}");
        assert_eq!(requests.load(SeqCst), 1, "the refused delivery reached the proxy");
    }

    /// The subscription counts are read from the registry at the scrape
    /// (ADR-187), with no dispatcher pass behind them, and a record the
    /// dispatcher cannot load is counted: it is registered, and not being
    /// delivered is not a reason to vanish from the count.
    #[test]
    fn the_subscription_counts_are_read_at_the_scrape_and_count_what_the_dispatcher_skips() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        assert_eq!(
            subscription_counts(&state.engine).unwrap(),
            SubscriptionCounts::default(),
            "no registry yet"
        );
        let whole = bson::doc! {
            "url": "https://example.com/hook", "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
        };
        subscribe(&state, "wh_a", whole.clone());
        let mut invalidated = whole;
        invalidated.insert("state", "invalidated");
        subscribe(&state, "wh_b", invalidated);
        subscribe(&state, "wh_c", bson::doc! { "url": "https://example.com/no-secret" });

        assert_eq!(load_jobs(&state).unwrap().len(), 2, "the dispatcher skips the malformed one");
        let readings = state.storage_readings().unwrap();
        assert_eq!((readings.webhook_active, readings.webhook_invalidated), (2, 1));
        let out = state.metrics.render_with(&readings);
        assert!(out.contains("kimmy_webhook_subscriptions{state=\"active\"} 2\n"), "{out}");
        assert!(out.contains("kimmy_webhook_subscriptions{state=\"invalidated\"} 1\n"), "{out}");
    }

    /// A registry that cannot be read is an error from the dispatcher's load,
    /// not an empty registry (ADR-187), through the real read: the dispatcher
    /// reports no backlog and no progress. The scrape fails too, though here
    /// it fails at the collection listing, which reads the same metadata
    /// first, so this does not pin the subscription count's own propagation:
    /// nothing can fail the documents table while the listing still reads.
    #[tokio::test]
    async fn an_unreadable_registry_is_an_error_to_the_dispatcher_and_the_scrape() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        subscribe(&state, "wh_a", bson::doc! { "url": "https://example.com/hook" });
        state.engine.corrupt_collection_meta_for_test(WEBHOOKS_DB, WEBHOOKS_COLLECTION);

        assert!(load_jobs(&state).is_err(), "an unreadable registry is not an empty one");
        state.metrics.set_webhook_backlog(42);
        let later = std::time::Instant::now() + Duration::from_secs(1_000);
        let read = |state: &SharedState| {
            let s = state.metrics.snapshot_with_at(&Default::default(), later);
            (
                s.webhook_backlog_secs,
                s.task_progress_age_secs[crate::metrics::progress_slot("webhook_dispatcher")],
            )
        };
        let before = read(&state);
        let client = reqwest::Client::new();
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new());
        let mut backoff = Backoff::default();
        let (me, live) = (NodeId::generate(), BTreeSet::new());
        dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default()).await;
        assert_eq!(read(&state), before, "the backlog and the dispatcher's age are untouched");

        assert!(state.storage_readings().is_err(), "the scrape fails rather than reading 0");
    }

    /// A pass in which a read after the registry fails writes neither the
    /// backlog nor progress (ADR-187): the subscription it could not read was
    /// not measured. It used to read a failed version vector as caught up, and
    /// skip a subscription whose oplog window it could not read, and then
    /// report a healthy backlog either way.
    #[tokio::test]
    async fn a_pass_whose_later_reads_fail_writes_no_backlog_and_no_progress() {
        for (arm, break_it) in [
            (
                "the version vector",
                kimmy_storage::Engine::corrupt_version_vector_for_test as fn(&_),
            ),
            ("the oplog window", kimmy_storage::Engine::corrupt_oplog_for_test),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let state = crate::state::tests::a_state(&dir);
            subscribe(
                &state,
                "wh_a",
                bson::doc! {
                    "url": "https://example.com/hook", "secret": "s", "database": "shop",
                    "collection": "orders", "operations": ["insert"],
                },
            );
            let coll = state.engine.create_collection("shop", "orders").unwrap();
            state.engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
            break_it(&state.engine);

            state.metrics.set_webhook_backlog(42);
            let later = std::time::Instant::now() + Duration::from_secs(1_000);
            let read = |state: &SharedState| {
                let s = state.metrics.snapshot_with_at(&Default::default(), later);
                (
                    s.webhook_backlog_secs,
                    s.task_progress_age_secs[crate::metrics::progress_slot("webhook_dispatcher")],
                )
            };
            let before = read(&state);
            let client = reqwest::Client::new();
            let policy = EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new());
            let (me, live) = (NodeId::generate(), BTreeSet::new());
            let mut backoff = Backoff::default();
            let outcome =
                dispatch_once(&state, &client, &policy, me, &live, &mut backoff, Limits::default())
                    .await;
            assert_eq!(outcome.delivered, 0, "{arm}: premise: nothing went out");
            assert_eq!(read(&state), before, "{arm}: the backlog and the age are untouched");
        }
    }

    /// One record that does not decode is counted, not a failed scrape: the
    /// rest of the page, and every other subscription, still reads.
    #[test]
    fn an_undecodable_record_is_counted_as_unreadable_and_the_rest_still_read_and_load() {
        let dir = tempfile::tempdir().unwrap();
        let state = crate::state::tests::a_state(&dir);
        let whole = bson::doc! {
            "url": "https://example.com/hook", "secret": "s", "database": "shop",
            "collection": "orders", "operations": ["insert"],
        };
        subscribe(&state, "wh_a", whole);
        let meta = state.engine.get_collection(WEBHOOKS_DB, WEBHOOKS_COLLECTION).unwrap();
        // Stored ahead of every real record, so a walk that stopped at it
        // would load nothing: the shape the dispatcher's load used to have.
        state.engine.store_undecodable_doc_for_test(&meta, b"\x00broken");

        let readings = state.storage_readings().expect("one bad record does not fail the scrape");
        assert_eq!(
            (readings.webhook_active, readings.webhook_invalidated, readings.webhook_unreadable),
            (1, 0, 1)
        );
        let out = state.metrics.render_with(&readings);
        assert!(out.contains("kimmy_webhook_subscriptions{state=\"unreadable\"} 1\n"), "{out}");
        // And delivery goes on for every other subscription: the bad record is
        // skipped, not a reason to load nothing.
        let jobs = load_jobs(&state).expect("one bad record is not a failed read");
        assert_eq!(jobs.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["wh_a"]);
    }

    /// The signature a receiver validates. Recorded from the implementation
    /// that first produced it, because a change here is not a failing build
    /// but a fleet of webhook receivers rejecting deliveries they should
    /// accept — and the signature is over `timestamp || "." || body`, so the
    /// framing matters as much as the HMAC. RFC 4231 covers the primitive in
    /// `kimmy-cluster`'s `protocol.rs`.
    #[test]
    fn a_webhook_signature_is_what_it_has_always_been() {
        assert_eq!(
            sign("webhook-secret", 1_725_000_000_000, "{\"a\":1}"),
            "681e8c00c9729c98988c22dfd6baeba0507b96d7f87ae2d4a0e3466439a84fc7"
        );
    }

    /// A writer a test can read back.
    #[derive(Clone, Default)]
    struct Captured(Arc<parking_lot::Mutex<Vec<u8>>>);

    impl std::io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
        type Writer = Captured;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Run `body` and return the log lines it wrote at `warn` or above.
    fn warnings_of(body: impl FnOnce()) -> Vec<String> {
        let sink = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(sink.clone())
            .with_max_level(tracing::Level::WARN)
            .without_time()
            .with_ansi(false)
            .finish();
        let _not_alone = a_second_dispatcher();
        tracing::subscriber::with_default(subscriber, body);
        let out = String::from_utf8(sink.0.lock().clone()).expect("utf-8");
        out.lines().map(str::to_string).collect()
    }

    /// Progress written by `progress_record_of` is read back whole, and a union of two
    /// records keeps the higher position of each origin.
    #[test]
    fn progress_written_with_origin_keys_reads_back() {
        let (a, b) = (node(1), node(2));
        let epoch = Epoch::new(Hlc::new(7, 0), [9; 8]);
        let mut written = VersionVector::new();
        written.insert(kimmy_core::Origin::new(a, Epoch::ZERO), Hlc::new(100, 3));
        written.insert(kimmy_core::Origin::new(a, epoch), Hlc::new(200, 0));
        written.insert(kimmy_core::Origin::new(b, epoch), Hlc::new(50, 1));
        let (_, document) = progress_record_of(a, "wh_round", &written);
        assert_eq!(document.get_str("_id").unwrap(), format!("wh_round:{a}"));

        let mut read = VersionVector::new();
        let warnings = warnings_of(|| {
            read_delivered(
                "wh_round",
                "wh_round:x",
                document.get_document("delivered").unwrap(),
                &mut read,
            )
        });
        assert_eq!(read, written, "every origin comes back with its own position");
        assert!(warnings.is_empty(), "{warnings:?}");
    }

    /// Each unusable shape is reported at `warn` once across two reads of the record, counts
    /// as nothing delivered, and does not stop a good entry beside it.
    #[test]
    fn each_unusable_progress_shape_warns_once() {
        let good = kimmy_core::Origin::new(node(5), Epoch::ZERO);
        let hlc = |ms: u64| bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: Hlc::new(ms, 0).to_bytes().to_vec(),
        };
        // One record per shape, with a good entry under another key.
        let other = kimmy_core::Origin::new(node(7), Epoch::ZERO);
        let cases: [(&str, String, bson::Bson, &str); 4] = [
            ("wh_old", node(6).to_string(), hlc(10).into(), "no epoch"),
            ("wh_bad", "not-an-origin".to_string(), hlc(10).into(), "not an origin"),
            ("wh_text", good.to_string(), bson::Bson::String("x".into()), "not binary"),
            (
                "wh_short",
                good.to_string(),
                bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1, 2, 3] }
                    .into(),
                "not a 10-byte",
            ),
        ];
        for (subscription, key, value, needle) in cases {
            let mut delivered = Document::new();
            delivered.insert(key.clone(), value);
            delivered.insert(other.to_string(), hlc(99));
            let record = format!("{subscription}:n");
            let mut union = VersionVector::new();
            let warnings = warnings_of(|| {
                read_delivered(subscription, &record, &delivered, &mut union);
                read_delivered(subscription, &record, &delivered, &mut union);
            });
            assert_eq!(warnings.len(), 1, "{subscription}: {warnings:?}");
            let line = &warnings[0];
            for named in [subscription, record.as_str(), key.as_str(), needle] {
                assert!(line.contains(named), "{subscription}: {named:?} not in {line}");
            }
            assert_eq!(union.len(), 1, "{subscription}: only the good entry counts");
            assert_eq!(union.get(other), Hlc::new(99, 0));
        }
    }

    fn entry(kind: OpKind, collection: u64, ms: u64) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(ms, 0), NodeId::generate(), Epoch::ZERO),
            kind,
            collection: kimmy_core::ids::CollectionId(collection),
            doc_id: Some(DocId::Int64(1)),
            body: None,
            meta: None,
        }
    }

    #[test]
    fn a_signature_covers_the_timestamp_as_well_as_the_body() {
        // Signing the body alone would leave the timestamp free to change, so a
        // captured delivery could be replayed later with a fresh one and still
        // verify.
        let a = sign("secret", 1_000, "{}");
        let b = sign("secret", 2_000, "{}");
        assert_ne!(a, b, "the timestamp must be inside the signature");

        assert_ne!(sign("secret", 1_000, "{}"), sign("other", 1_000, "{}"));
        assert_eq!(sign("secret", 1_000, "{}"), sign("secret", 1_000, "{}"));
        assert_eq!(a.len(), 64, "hex-encoded SHA-256");
    }

    #[test]
    fn the_secret_never_appears_in_a_signature() {
        let secret = "a-very-recognizable-webhook-secret";
        let signature = sign(secret, 1, "{}");
        assert!(!signature.contains(secret));
    }

    #[test]
    fn an_event_id_is_stable_and_unique() {
        // Stable across redeliveries, so a receiver deduplicating on it works;
        // unique per change, so two changes never collapse into one.
        let e = entry(OpKind::Insert, 1, 100);
        assert_eq!(event_id(&e), event_id(&e), "must be stable");
        assert_ne!(event_id(&e), event_id(&entry(OpKind::Insert, 1, 101)));
    }

    #[test]
    fn two_epochs_of_one_node_at_one_hlc_give_two_event_ids() {
        // A restored member's new epoch can stamp a write at an HLC its old epoch already used
        // (a clock behind the lost writes): two changes, which a receiver deduplicating on the
        // id must not collapse into one.
        let old = entry(OpKind::Insert, 1, 100);
        let mut new = old.clone();
        new.stamp.epoch = Epoch::new(old.stamp.hlc, [1; 8]);
        assert_ne!(event_id(&old), event_id(&new));
        let header = |e: &OplogEntry| super::first_event_id(&[super::render(e, "d", "c")]);
        assert_ne!(header(&old), header(&new), "nor the X-Kimmy-Event-Id header");
        assert_eq!(header(&new), event_id(&new), "the header is the first event's id");
    }

    /// A loss entry of collection `collection` whose body decodes.
    fn a_loss_entry(collection: u64) -> OplogEntry {
        use kimmy_core::merge_state::{
            LossKey, LossKind, LossValue, MStamp, MergeState, Path, Value, WriterId,
        };
        let writer = WriterId { node: NodeId::from_bytes([3; 16]), epoch: Epoch::ZERO };
        let key = LossKey::field(
            LossKind::Clash,
            Path::flat("x").unwrap(),
            MStamp { hlc: Hlc::new(5, 0), writer },
        );
        OplogEntry {
            body: Some(MergeState::encode_loss_record(&key, &LossValue::Value(Value::Int64(1)))),
            ..entry(OpKind::LossRecord, collection, 9)
        }
    }

    /// `conflictResolved` is opt-in: only a subscription that lists it is told a loss entry, on its own collection, and one that
    /// cannot be rendered is told to no one.
    #[test]
    fn a_loss_entry_is_wanted_only_by_a_subscription_that_lists_conflict_resolved() {
        let loss = a_loss_entry(7);
        let listed = vec!["conflictResolved".to_string()];
        assert!(wanted(&loss, 7, &listed), "a subscription that lists it is told");
        assert!(wanted(&loss, 7, &["insert".to_string(), "conflictResolved".to_string()]));
        assert!(!wanted(&loss, 7, &[]), "an empty list is the document operations, not this one");
        assert!(!wanted(&loss, 7, &["insert".to_string()]), "nor is a list that does not name it");
        assert!(!wanted(&loss, 8, &listed), "another collection's record is not its");
        let mut no_key = a_loss_entry(7);
        no_key.doc_id = None;
        assert!(!wanted(&no_key, 7, &listed), "a loss entry without a document key cannot be told");
        let mut garbled = a_loss_entry(7);
        garbled.body = Some(vec![0xff, 0xff]);
        assert!(!wanted(&garbled, 7, &listed), "nor one whose body does not decode");
        // A document event is wanted by a list that does not name `conflictResolved`, as it always was.
        assert!(wanted(&entry(OpKind::Insert, 7, 1), 7, &["insert".to_string()]));
        assert!(
            !wanted(&entry(OpKind::Insert, 7, 1), 7, &listed),
            "and a list of only it asks for no document change"
        );
    }

    #[test]
    fn only_document_changes_are_delivered() {
        // A webhook asked for changes to documents. Schema changes carry no
        // document, and a violation record is not a change at all.
        for kind in [
            OpKind::CreateCollection,
            OpKind::DropIndex,
            OpKind::UniqueViolation,
            OpKind::UnkeyedDocument,
            OpKind::LossRecord,
            // A swap's entries (ADR-272): a register event is a schema change and its loss record is a record of
            // its own, whose bytes a `conflictResolved` consumer would read as merge state.
            OpKind::BindCollection,
            OpKind::AbandonStage,
            OpKind::OutLossRecord,
        ] {
            assert!(!wanted(&entry(kind, 1, 1), 1, &[]), "{kind:?} must not be delivered");
            assert!(
                !wanted(&entry(kind, 1, 1), 1, &["conflictResolved".to_string()])
                    || kind == OpKind::LossRecord,
                "{kind:?} is not a conflictResolved either"
            );
        }
        for kind in [OpKind::Insert, OpKind::Update, OpKind::Replace, OpKind::Delete] {
            assert!(wanted(&entry(kind, 1, 1), 1, &[]), "{kind:?} should be delivered");
        }
    }

    #[test]
    fn a_subscription_only_sees_its_own_collection() {
        assert!(wanted(&entry(OpKind::Insert, 7, 1), 7, &[]));
        assert!(!wanted(&entry(OpKind::Insert, 8, 1), 7, &[]));
    }

    #[test]
    fn an_operation_filter_is_honoured_and_empty_means_all() {
        let filter = vec!["insert".to_string(), "delete".to_string()];
        assert!(wanted(&entry(OpKind::Insert, 1, 1), 1, &filter));
        assert!(wanted(&entry(OpKind::Delete, 1, 1), 1, &filter));
        assert!(!wanted(&entry(OpKind::Update, 1, 1), 1, &filter));
        // Empty is "everything", which is what someone who did not think about
        // it wants.
        assert!(wanted(&entry(OpKind::Update, 1, 1), 1, &[]));
    }

    #[test]
    fn a_rendered_event_carries_what_a_receiver_needs() {
        let rendered = render(&entry(OpKind::Insert, 1, 100), "shop", "orders").to_string();
        assert!(rendered.contains("eventId"), "{rendered}");
        assert!(rendered.contains("\"operationType\":\"insert\""), "{rendered}");
        assert!(rendered.contains("documentKey"), "{rendered}");
    }

    #[test]
    fn a_rendered_document_key_carries_a_binary_subtype() {
        let mut generic = entry(OpKind::Insert, 1, 100);
        generic.doc_id = Some(DocId::Binary { subtype: 0x00, bytes: vec![9; 16] });
        let mut uuid = generic.clone();
        uuid.doc_id = Some(DocId::Binary { subtype: 0x04, bytes: vec![9; 16] });
        for (entry, subtype) in [(&generic, "00"), (&uuid, "04")] {
            let full = render(entry, "shop", "orders");
            assert_eq!(full["documentKey"]["_id"]["$binary"]["subType"], subtype, "{full}");
            let bare = render_without_document(entry, "shop", "orders");
            assert_eq!(bare["documentKey"]["_id"]["$binary"]["subType"], subtype, "{bare}");
        }
    }

    #[test]
    fn a_rendered_event_names_its_database_and_collection() {
        // A receiver fed by several subscriptions routes on these. They
        // shipped as empty strings for all of M6 — this is the test that was
        // missing.
        let rendered = render(&entry(OpKind::Insert, 1, 100), "shop", "orders");
        assert_eq!(rendered["database"], "shop");
        assert_eq!(rendered["collection"], "orders");
    }

    #[test]
    fn backoff_state_does_not_outlive_its_subscription() {
        // Failure state is otherwise only cleared by a successful delivery,
        // which a removed subscription can never have.
        let mut backoff = Backoff::default();
        backoff.failed("wh_kept");
        backoff.failed("wh_removed");
        backoff.note_wrote("wh_kept");
        backoff.note_wrote("wh_removed");

        backoff.prune(&std::collections::HashSet::from(["wh_kept"]));

        assert_eq!(backoff.failure_count("wh_kept"), 1, "a live subscription keeps its state");
        assert_eq!(backoff.failure_count("wh_removed"), 0, "a removed one is forgotten");
        let hour = Duration::from_secs(3_600);
        assert!(backoff.wrote_within("wh_kept", hour), "and keeps when it was last written");
        assert!(
            !backoff.wrote_within("wh_removed", hour),
            "a removed one's write is forgotten too"
        );
    }

    // --- Unit WH, pair 1b (WH plan, draft 7n, 6.4: N2-D; 7.4: WH-27 and WH-28) ---------------------------------------
    //
    // A member that first plans from a token it did not issue records the arrival boundary in its own progress record
    // before it sends; below that boundary N1-D's pass-over applies to a `document` collection's entries. Every row's
    // writes of document 7 arrive at B before the pass that takes the boundary: below it BY CONSTRUCTION, never read off
    // the record. PREMISE of every row (7n, 6.4; fault 18): arrival positions are never reused. No window here collects
    // by retention.

    /// Document 7: the one whose older write is the row's.
    const X: i64 = 7;

    /// One request a keeping receiver was sent, and how it answered.
    #[derive(Clone, Debug)]
    struct Heard {
        body: serde_json::Value,
        status: u16,
        /// The token it answered with: the one it now holds, or the one it named.
        token: String,
        /// Whether the answer reached the sender: `false` where it was lost on the way back.
        answered: bool,
    }

    impl Heard {
        fn sent_from(&self) -> Option<&str> {
            self.body["from"].as_str()
        }
        fn sent_to(&self) -> Option<&str> {
            self.body["to"].as_str()
        }
        fn events(&self) -> Vec<serde_json::Value> {
            self.body["events"].as_array().cloned().unwrap_or_default()
        }
    }

    /// The requests of `heard`, as the documents each carried and how each was answered (a premise's message).
    fn summary(heard: &[Heard]) -> Vec<(u16, bool, Vec<serde_json::Value>)> {
        heard
            .iter()
            .map(|h| {
                let ids = h.events().iter().map(|e| e["documentKey"]["_id"].clone()).collect();
                (h.status, h.answered, ids)
            })
            .collect()
    }

    /// A receiver that keeps one token, as N2 says a keeping receiver does (WH plan, draft 7n, 6.1 and 6.2): it applies a
    /// delivery only if its `from` is the token it holds, stores `to` and echoes it (`X-Kimmy-Token`); otherwise it
    /// applies nothing and answers `412` naming the token it holds, or `none`. It keeps the events it applied, in order,
    /// and every request as it judged it. `lose_next` loses the next answer on the way back, the request judged (WH-20's
    /// lost answer).
    #[derive(Default)]
    struct KeepingReceiver {
        held: parking_lot::Mutex<Option<String>>,
        applied: parking_lot::Mutex<Vec<serde_json::Value>>,
        heard: parking_lot::Mutex<Vec<Heard>>,
        lose_next: std::sync::atomic::AtomicBool,
    }

    impl KeepingReceiver {
        fn held(&self) -> Option<String> {
            self.held.lock().clone()
        }
        fn heard(&self) -> Vec<Heard> {
            self.heard.lock().clone()
        }
        fn applied(&self) -> Vec<serde_json::Value> {
            self.applied.lock().clone()
        }

        fn judge(&self, body: &serde_json::Value) -> (u16, String) {
            let mut held = self.held.lock();
            let holding = held.clone().unwrap_or_default();
            match (body["from"].as_str(), body["to"].as_str()) {
                (Some(from), Some(to)) if from == holding => {
                    if let Some(events) = body["events"].as_array() {
                        self.applied.lock().extend(events.iter().cloned());
                    }
                    *held = Some(to.to_string());
                    (200, to.to_string())
                }
                _ => (412, held.clone().unwrap_or_else(|| "none".to_string())),
            }
        }
    }

    /// Serve a [`KeepingReceiver`] on a real socket, for the life of the test.
    async fn a_keeping_receiver() -> (std::net::SocketAddr, Arc<KeepingReceiver>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let receiver = Arc::new(KeepingReceiver::default());
        let serving = Arc::clone(&receiver);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let receiver = Arc::clone(&serving);
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut buf = [0u8; 8192];
                    let body = loop {
                        let Ok(n) = stream.read(&mut buf).await else { return };
                        if n == 0 {
                            return;
                        }
                        raw.extend_from_slice(&buf[..n]);
                        let text = String::from_utf8_lossy(&raw).into_owned();
                        if let Some((head, body)) = text.split_once("\r\n\r\n") {
                            let len: usize = head
                                .lines()
                                .find_map(|l| {
                                    l.to_lowercase()
                                        .strip_prefix("content-length:")
                                        .and_then(|v| v.trim().parse().ok())
                                })
                                .unwrap_or(0);
                            if body.len() >= len {
                                break body.to_string();
                            }
                        }
                    };
                    let parsed: serde_json::Value =
                        serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
                    let (status, token) = receiver.judge(&parsed);
                    let answered =
                        !receiver.lose_next.swap(false, std::sync::atomic::Ordering::SeqCst);
                    receiver.heard.lock().push(Heard {
                        body: parsed,
                        status,
                        token: token.clone(),
                        answered,
                    });
                    if !answered {
                        return; // the connection closes with no answer
                    }
                    let response = format!(
                        "HTTP/1.1 {status} X\r\nX-Kimmy-Token: {token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                });
            }
        });
        (addr, receiver)
    }

    /// One dispatcher pass on `state`, as `me`, the only member it knows of (so it owns the subscription).
    async fn a_keeping_pass(
        state: &SharedState,
        me: NodeId,
        backoff: &mut Backoff,
    ) -> DispatchOutcome {
        let policy = EgressPolicy::new(crate::egress::WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = client(&policy).unwrap();
        dispatch_once(state, &client, &policy, me, &BTreeSet::new(), backoff, Limits::default())
            .await
    }

    /// `state` RESTARTED: a new `SharedState` over the same storage. Nothing the dispatcher held in memory survives (the
    /// state, and the `Backoff`, which each pass after it starts afresh); what is stored stays. The engine handle is
    /// shared rather than the file reopened, as api.rs's restart is.
    fn restarted(state: SharedState) -> SharedState {
        let engine = Arc::clone(&state.engine);
        drop(state);
        let tokens =
            kimmy_auth::TokenIssuer::new("a-state-test-secret-a-state-test-secret", 3600).unwrap();
        crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()),
        )
        .unwrap()
    }

    /// Every entry `state` has logged, as a peer is served it.
    fn logged(state: &SharedState) -> Vec<OplogEntry> {
        state
            .engine
            .entries_for_peer(Hlc::ZERO, 100_000, kimmy_storage::WalkScope::Background)
            .unwrap()
            .entries
    }

    /// The token B's next pass plans from: the place its records believe the receiver holds.
    fn place_of(state: &SharedState, subscription: &str) -> Option<String> {
        read_belief(state, subscription).unwrap().map(|belief| belief.place)
    }

    /// The takeover the rows share.
    struct Takeover {
        _dirs: [tempfile::TempDir; 3],
        /// The writer: it made `shop.orders` and makes every write of it.
        w: SharedState,
        /// The member that takes over.
        b: SharedState,
        receiver: Arc<KeepingReceiver>,
        /// The token the receiver held from A when B took over.
        a_token: String,
        subscription: &'static str,
    }

    /// The takeover WH-27 and WH-28 share. W makes `shop.orders` and writes document 1. A, where the subscription is
    /// registered for a keeping receiver, takes them and delivers document 1, so the receiver holds A's token. Then
    /// `then` writes on W what A never holds. B takes every entry W logged and A's own entries (the registration and
    /// A's progress record), so its next pass plans from A's token: a token B did not issue. Premises: B's belief names
    /// A's token, and B holds A's H, so N1 lets it serve.
    async fn a_takeover(subscription: &'static str, then: impl FnOnce(&SharedState)) -> Takeover {
        let dirs = [
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
            tempfile::tempdir().unwrap(),
        ];
        let (w, a, b) = (
            crate::state::tests::a_state(&dirs[0]),
            crate::state::tests::a_state(&dirs[1]),
            crate::state::tests::a_state(&dirs[2]),
        );
        let on_w = w.engine.create_collection("shop", "orders").unwrap();
        w.engine.insert(&on_w, bson::doc! { "_id": 1i64 }).unwrap();
        let (addr, receiver) = a_keeping_receiver().await;
        let hook = bson::doc! {
            "url": format!("http://{addr}/hook"), "secret": "s", "database": "shop",
            "collection": "orders", "operations": Vec::<String>::new(), "receiverToken": true,
        };
        subscribe(&a, subscription, hook);
        a.engine.apply_batch(&logged(&w)).unwrap();
        a_keeping_pass(&a, node(0xAA), &mut Backoff::default()).await;
        let a_token = receiver.held().unwrap_or_else(|| {
            panic!(
                "premise: A delivered and the receiver holds A's token: {:?}",
                summary(&receiver.heard())
            )
        });
        assert_eq!(
            receiver.applied().iter().map(|e| e["documentKey"]["_id"].clone()).collect::<Vec<_>>(),
            vec![serde_json::json!(1)],
            "premise: the receiver applied document 1, from A"
        );

        then(&w);
        let a_origin = a.engine.origin();
        let a_own: Vec<_> =
            logged(&a).into_iter().filter(|e| e.stamp.origin() == a_origin).collect();
        b.engine.apply_batch(&logged(&w)).unwrap();
        b.engine.apply_batch(&a_own).unwrap();
        assert_eq!(
            place_of(&b, subscription).as_deref(),
            Some(a_token.as_str()),
            "premise: B's belief names A's token, so its next pass plans from a token it did not issue"
        );
        let issued = decode_token(subscription, &a_token)
            .and_then(|token| token.issued)
            .expect("premise: A's token reads");
        let witnessed = b.engine.witnessed_vector().unwrap();
        assert!(
            issued
                .h
                .as_ref()
                .unwrap_or(&issued.delivered)
                .iter()
                .all(|(origin, hlc)| witnessed.get(origin) >= hlc),
            "premise: B holds A's H, so N1 lets it serve"
        );
        Takeover { _dirs: dirs, w, b, receiver, a_token, subscription }
    }

    /// WH-27's world. On W, after document 1: `ahead` wanted inserts (documents 100 on), then an OLDER and a NEWER write
    /// of document 7 (an insert, `v` "older", then a replace, `v` "newer"): neither a delete, and none of them held by A.
    /// The window is read in stamp order and a batch takes 64 (`BATCH`), so the inserts fill B's takeover pass and the
    /// writes of document 7 are left by the cut for a later pass, which plans from B's own token. They arrived at B before
    /// its takeover: below its boundary.
    async fn a_takeover_cut_short(subscription: &'static str, ahead: i64) -> Takeover {
        a_takeover(subscription, |w| {
            let on_w = w.engine.get_collection("shop", "orders").unwrap();
            for id in 100..100 + ahead {
                w.engine.insert(&on_w, bson::doc! { "_id": id }).unwrap();
            }
            w.engine.insert(&on_w, bson::doc! { "_id": X, "v": "older" }).unwrap();
            w.engine
                .replace(&on_w, &DocId::Int64(X), bson::doc! { "_id": X, "v": "newer" }, false)
                .unwrap();
        })
        .await
    }

    /// The premise of a pass cut short, on the wire: it sent one request, which the receiver accepted, carrying wanted
    /// events and NONE of document 7 (the cut left it). Its `to`.
    fn cut_and_accepted(pass: &[Heard]) -> String {
        assert!(
            pass.len() == 1 && pass[0].status == 200 && !pass[0].events().is_empty(),
            "premise: the pass sent one request, with events, and the receiver accepted it: {:?}",
            summary(pass)
        );
        assert!(
            !pass[0].events().iter().any(|e| e["documentKey"]["_id"] == X),
            "premise: no request of the pass carries document 7: the cut left it: {:?}",
            summary(pass)
        );
        pass[0].sent_to().expect("premise: a keeping request carries `to`").to_string()
    }

    /// The `v` of each write of document 7 the receiver applied, in order.
    fn applied_of_x(receiver: &KeepingReceiver) -> Vec<String> {
        receiver
            .applied()
            .iter()
            .filter(|e| e["documentKey"]["_id"] == X)
            .map(|e| e["fullDocument"]["v"].as_str().unwrap_or_default().to_string())
            .collect()
    }

    /// The CLAIMS of WH-27's legs and of WH-28, with the witness: after the passes that follow, B writes document 2 and
    /// runs two more. The older write of document 7 was NEVER applied, and document 2 IS THE NEXT BODY APPLIED after B
    /// wrote it ("not applied" alone is true of a member that sends nothing or waits).
    async fn the_older_write_was_never_applied_and_the_next_is(
        b: &SharedState,
        receiver: &KeepingReceiver,
    ) {
        let on_b = b.engine.get_collection("shop", "orders").unwrap();
        b.engine.insert(&on_b, bson::doc! { "_id": 2i64 }).unwrap();
        let before = receiver.applied().len();
        for _ in 0..2 {
            a_keeping_pass(b, node(0xBB), &mut Backoff::default()).await;
        }
        assert!(
            !applied_of_x(receiver).iter().any(|v| v == "older"),
            "CLAIM: the older write of document 7, which arrived below the boundary, is never applied: {:?}",
            applied_of_x(receiver)
        );
        assert_eq!(
            receiver.applied().get(before).map(|e| e["documentKey"]["_id"].clone()),
            Some(serde_json::json!(2)),
            "CLAIM: the next body applied after B writes document 2 is document 2's (the witness): {:?}",
            summary(&receiver.heard())
        );
    }

    /// WH-27, leg (a) (WH plan, draft 7n, 7.4, the parenthetical: "after a whole pass, a record made after the send is
    /// there and the restart reads it"). B takes over from A's token, its batch cut short (64 inserts ahead of document 7);
    /// the receiver accepts and the pass records. B is RESTARTED. Its next pass plans from B's OWN token, so it takes no
    /// boundary, and judges by the one its record holds: the older write of document 7, below it and older than the
    /// newer write B stores, is passed over. PREMISES: the cut, on the wire; the pass was recorded (B's belief names its
    /// own token). CLAIMS, WITH THE WITNESS: [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_takeover_cut_short_then_restarted_still_passes_the_older_write_over() {
        let world = a_takeover_cut_short("wh_n2_27a", 64).await;
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: the whole pass was recorded: B's belief names its own token"
        );

        let b = restarted(world.b);
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-27, leg (b) (WH plan, draft 7n, 7.4, draft 4 M4): the member is STOPPED after the receiver accepts and before
    /// the pass records (the seam `Backoff::with_stop_after_accept`), then RESTARTED. B takes over from A's token, its
    /// batch cut short; the receiver accepts (it holds B's `to`, to1) and B stops with nothing recorded. Restarted, B's
    /// belief still names A's token: it plans from another member's token again, takes a fresh boundary and records it
    /// before it sends; the receiver refuses the send `412`, naming to1, and B's belief write records to1. Its next pass
    /// plans from to1, B's OWN token, and judges by the boundary its record holds: the older write of document 7 is
    /// passed over. A refused send is not a delivery. PREMISES: the stop after the accept, and the cut, on the wire;
    /// the delivery not recorded (B's belief still names A's token); the `412` naming to1, on the wire, and the belief written.
    /// CLAIMS, WITH THE WITNESS: [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_takeover_stopped_before_its_record_then_restarted_still_passes_the_older_write_over()
    {
        let world = a_takeover_cut_short("wh_n2_27b", 64).await;
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let once = Arc::clone(&stopped);
        let mut stopping = Backoff::default()
            .with_stop_after_accept(move || !once.swap(true, std::sync::atomic::Ordering::SeqCst));
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut stopping).await;
        assert!(
            stopped.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the member stopped after the receiver accepted"
        );
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            world.receiver.held().as_deref(),
            Some(to_1.as_str()),
            "premise: the receiver holds to1"
        );
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(world.a_token.as_str()),
            "premise: the delivery was not recorded: B's belief still names A's token"
        );

        let b = restarted(world.b);
        let at = world.receiver.heard().len();
        a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        let refused = world.receiver.heard()[at..].to_vec();
        assert!(
            refused.len() == 1
                && refused[0].sent_from() == Some(world.a_token.as_str())
                && refused[0].status == 412
                && refused[0].token == to_1,
            "premise: restarted, B plans from A's token again, and the receiver refuses it `412`, naming to1: {:?}",
            summary(&refused)
        );
        assert_eq!(
            place_of(&b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: the `412`'s belief write: B's belief names to1, its own token"
        );
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-27, the S4 leg (WH plan, draft 7n, 7.4, draft 4 S4: "a heartbeat, belief or coverage write between the cut
    /// batch and the next pass"). The write is the BELIEF write (W15): in 1b a keeping subscription's record is written
    /// only after an accepted delivery and on a `412`; the heartbeat and coverage write none until 1c. B takes over from
    /// A's token with 128 inserts ahead of document 7, so two batches pass before it: pass 1, whole and recorded (to1);
    /// pass 2, from to1, which the receiver applies (it holds to2) and whose answer is lost on the way back (WH-20); its
    /// retry, the backoff made ready as WH-20's is, still from to1, refused `412` naming to2, B's own, and B's belief write
    /// records to2. B is RESTARTED. Its next pass plans from to2, B's OWN token, and judges by the boundary its record
    /// holds, which the belief write carried. PREMISES: each cut, on the wire (no request of pass 1 or pass 2 carries
    /// document 7); pass 1 recorded; pass 2 applied and its answer lost; the retry's `412` naming to2, and the belief
    /// written. CLAIMS, WITH THE WITNESS: [`the_older_write_was_never_applied_and_the_next_is`].
    #[tokio::test]
    async fn a_belief_written_between_the_cut_batch_and_a_restart_keeps_the_boundary() {
        let world = a_takeover_cut_short("wh_n2_27c", 128).await;
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let to_1 = cut_and_accepted(&world.receiver.heard()[at..]);
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_1.as_str()),
            "premise: pass 1 was recorded: B's belief names to1"
        );

        world.receiver.lose_next.store(true, std::sync::atomic::Ordering::SeqCst);
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let lost = world.receiver.heard()[at..].to_vec();
        assert!(
            lost.len() == 1 && lost[0].sent_from() == Some(to_1.as_str()) && !lost[0].answered,
            "premise: pass 2 planned from to1 and its answer was lost: {:?}",
            summary(&lost)
        );
        let to_2 = cut_and_accepted(&lost);
        assert_eq!(
            world.receiver.held().as_deref(),
            Some(to_2.as_str()),
            "premise: the receiver holds to2"
        );

        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let refused = world.receiver.heard()[at..].to_vec();
        assert!(
            refused.len() == 1
                && refused[0].sent_from() == Some(to_1.as_str())
                && refused[0].status == 412
                && refused[0].token == to_2,
            "premise: the retry, from to1, is refused `412`, naming to2: {:?}",
            summary(&refused)
        );
        assert_eq!(
            place_of(&world.b, world.subscription).as_deref(),
            Some(to_2.as_str()),
            "premise: the belief write: B's belief names to2, its own token"
        );

        let b = restarted(world.b);
        for _ in 0..2 {
            a_keeping_pass(&b, node(0xBB), &mut Backoff::default()).await;
        }

        the_older_write_was_never_applied_and_the_next_is(&b, &world.receiver).await;
    }

    /// WH-28 (WH plan, draft 7n, 7.4; [MINE 17]: the one read). A member that takes over from another member's token reads
    /// the boundary (the next arrival position) and its witnessed vector in ONE read. Here an OLDER and then a NEWER
    /// write of document 7 (an insert, `v` "older", then a replace, `v` "newer": neither a delete, and neither in A's H)
    /// are brought to B at the seam BEFORE that read (`Backoff::with_before_read_hook`), on B's takeover pass alone: both
    /// arrive below the boundary and inside the witnessed vector, and the newer stands live. The older is passed over;
    /// the newer is sent. Read in two transactions, with the seam between them, both would stand above the boundary and
    /// inside the vector, and nothing would be passed over. PREMISES: the seam ran; B served (its wait ended): a request
    /// of B's was accepted with events, on the wire. CLAIMS, WITH THE WITNESS:
    /// [`the_older_write_was_never_applied_and_the_next_is`]. The planted bug, the boundary read in an earlier
    /// transaction, moves the seam to between the two reads.
    #[tokio::test]
    async fn the_writes_brought_before_the_one_read_of_a_takeover_send_nothing_older() {
        let world = a_takeover("wh_n2_28", |_| {}).await;
        let on_w = world.w.engine.get_collection("shop", "orders").unwrap();
        world.w.engine.insert(&on_w, bson::doc! { "_id": X, "v": "older" }).unwrap();
        world
            .w
            .engine
            .replace(&on_w, &DocId::Int64(X), bson::doc! { "_id": X, "v": "newer" }, false)
            .unwrap();
        let pair: Vec<_> =
            logged(&world.w).into_iter().filter(|e| e.doc_id == Some(DocId::Int64(X))).collect();
        assert!(
            pair.len() == 2 && pair.iter().all(|e| e.kind != OpKind::Delete),
            "premise: an older and a newer write of document 7, neither a delete"
        );

        let seamed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (engine, brought, once) = (Arc::clone(&world.b.engine), pair, Arc::clone(&seamed));
        let mut takeover = Backoff::default().with_before_read_hook(move || {
            if !once.swap(true, std::sync::atomic::Ordering::SeqCst) {
                engine.apply_batch(&brought).unwrap();
            }
        });
        let at = world.receiver.heard().len();
        a_keeping_pass(&world.b, node(0xBB), &mut takeover).await;
        assert!(
            seamed.load(std::sync::atomic::Ordering::SeqCst),
            "premise: the seam ran, on B's takeover pass"
        );
        a_keeping_pass(&world.b, node(0xBB), &mut Backoff::default()).await;
        let after = world.receiver.heard()[at..].to_vec();
        assert!(
            after.iter().any(|h| h.status == 200 && !h.events().is_empty()),
            "premise: B served (its wait ended): a request of B's was accepted with events: {:?}",
            summary(&after)
        );

        the_older_write_was_never_applied_and_the_next_is(&world.b, &world.receiver).await;
    }
}
