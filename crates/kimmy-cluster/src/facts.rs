//! What each member says about itself on the sync contact, and who may own what
//! because of it (ADR-201).
//!
//! Ownership is a pure function of a key and a candidate set (`kimmy-api`'s
//! `ownership`). SWIM says which members are up and nothing else, so a member
//! that is up and cannot do a class of work, or does not hold the index the
//! work is on, kept its share: a collection's expiry could be owned by a member
//! with no TTL index, and then no member expired it. [`Facts`] is a small block
//! each member sends on the replication contact it already makes, and
//! [`Members`](crate::membership::Members) keeps what it hears, so the
//! candidate set can be filtered by it.
//!
//! **The block is advice, so it is read leniently.** Every field carries
//! `serde(default)`, so a partial block decodes, and a block that does not decode
//! is no block (see [`lenient`]). An absent block is *unknown*, never a fault.
//!
//! **Digests and ids go on the wire as `Binary` or as a collection id**, never
//! as a `u64`: BSON refuses an integer above `i64::MAX`, and a hash is uniformly
//! distributed, so half of them would fail the whole reply to serialise.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::{CollectionId, NodeId};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::catchup::Standing;

/// The most collections one block names. A member holding TTL indexes on more
/// says so in [`Facts::ttl_truncated`], and a collection missing from a
/// truncated list is *not known* to be held, so it does not make its member a
/// candidate to anyone else.
pub const MAX_TTL_COLLECTIONS: usize = 256;

/// Why a member's catching-up marker is set (ADR-202).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatchUpReason {
    /// This start created the store, with clustering enabled and seeds configured.
    SeededEmpty,
    /// A restore from a backup put the store there, or the own-origin check found
    /// this member has lost writes it made.
    Restored,
    /// A peer's retained oplog no longer covers this member's position: it is
    /// stale, and is catching up by a whole-database snapshot.
    Snapshot,
}

impl CatchUpReason {
    pub const ALL: [Self; 3] = [Self::SeededEmpty, Self::Restored, Self::Snapshot];

    pub const fn label(self) -> &'static str {
        match self {
            Self::SeededEmpty => "seeded_empty",
            Self::Restored => "restored",
            Self::Snapshot => "snapshot",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.label() == text)
    }

    /// 1-based, so 0 can mean none in an atomic.
    pub(crate) const fn code(self) -> u8 {
        self as u8 + 1
    }

    pub(crate) fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|reason| reason.code() == code)
    }

    /// How few clear rules apply: `restored` clears only by dominance or the
    /// operator, `snapshot` by dominance, `seeded_empty` also by the mutual clear.
    pub(crate) const fn strength(self) -> u8 {
        match self {
            Self::SeededEmpty => 0,
            Self::Snapshot => 1,
            Self::Restored => 2,
        }
    }
}

/// A class of work whose owner is chosen by the rendezvous function.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OwnerClass {
    /// Expiring a collection's documents by its TTL index.
    Ttl,
    /// Delivering a webhook subscription's events.
    Webhooks,
    /// Embedding a collection's documents.
    Embeddings,
    /// Maintaining LLM summary shadows for collections.
    Summaries,
}

impl OwnerClass {
    pub const ALL: [Self; 4] = [Self::Ttl, Self::Webhooks, Self::Embeddings, Self::Summaries];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Ttl => "ttl",
            Self::Webhooks => "webhooks",
            Self::Embeddings => "embeddings",
            Self::Summaries => "summaries",
        }
    }
}

/// Which classes this member has stopped owning because it cannot do them.
/// Set by the evaluator (ADR-213); the **effective** bits, which a member acts on itself, are these
/// masked by what every live peer has echoed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Yielding {
    #[serde(default)]
    pub ttl: bool,
    #[serde(default)]
    pub webhooks: bool,
    #[serde(default)]
    pub embeddings: bool,
    #[serde(default)]
    pub summaries: bool,
}

impl Yielding {
    pub const fn of(&self, class: OwnerClass) -> bool {
        match class {
            OwnerClass::Ttl => self.ttl,
            OwnerClass::Webhooks => self.webhooks,
            OwnerClass::Embeddings => self.embeddings,
            OwnerClass::Summaries => self.summaries,
        }
    }

    pub const fn any(&self) -> bool {
        self.ttl || self.webhooks || self.embeddings || self.summaries
    }

    pub fn set(&mut self, class: OwnerClass, value: bool) {
        match class {
            OwnerClass::Ttl => self.ttl = value,
            OwnerClass::Webhooks => self.webhooks = value,
            OwnerClass::Embeddings => self.embeddings = value,
            OwnerClass::Summaries => self.summaries = value,
        }
    }
}

/// One collection this member holds at least one TTL index on, and a
/// fixed-size digest of those indexes' definitions.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TtlHeld {
    pub collection: CollectionId,
    #[serde(with = "serde_bytes")]
    pub digest: Vec<u8>,
}

/// What a member says about itself. See the module documentation.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Facts {
    /// A random id, new at every process start: the same through every identity a
    /// process takes, where [`Self::incarnation`] changes at a renewal as well as
    /// at a start (ADR-242). A receiver that sees a new boot id discards what
    /// that member's earlier process echoed.
    #[serde(default, with = "serde_bytes")]
    pub boot: Vec<u8>,
    /// The catching-up marker is set (a fresh, restored or snapshot-catching-up
    /// store), or, with no reason, the member left a snapshot for a later contact
    /// (ADR-311). Never overridden for any class.
    #[serde(default)]
    pub catching_up: bool,
    /// Why, when the marker is set: the mutual clear needs every reached peer to be
    /// `seeded_empty`.
    #[serde(default)]
    pub catching_up_reason: Option<CatchUpReason>,
    /// Whether what a member that says `catching_up` lacks is only what entries that no
    /// frame holds kept from it (ADR-311): it is not behind. `None` from a release that
    /// does not tell the two apart, or for anything but a bool.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_bool")]
    pub in_place: Option<bool>,
    #[serde(default)]
    pub yielding: Yielding,
    /// Operator choices, which are not faults and so are not yielding: expiry is
    /// off here (`ttl_interval_secs = 0`), or the embedding worker is
    /// (`vector.worker_enabled = false`).
    #[serde(default)]
    pub ttl_disabled: bool,
    #[serde(default)]
    pub embeddings_disabled: bool,
    #[serde(default)]
    pub summaries_disabled: bool,
    /// Every collection this member holds a TTL index on, up to
    /// [`MAX_TTL_COLLECTIONS`], in collection-id order.
    #[serde(default)]
    pub ttl: Vec<TtlHeld>,
    #[serde(default)]
    pub ttl_truncated: bool,
    /// How each class of owned work stands on this member (ADR-213). `None` reads
    /// as *not a target*; a key that is missing, or a
    /// value that is not one of the four names, reads `Unknown` for that class,
    /// never `Idle`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_per_class"
    )]
    pub class_state: Option<PerClass<ClassState>>,
    /// Why each `stalled` class is stalled, for the shared-fault latch, which
    /// counts only `local` (ADR-213).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "lenient_per_class"
    )]
    pub class_cause: Option<PerClass<StallCause>>,
    /// The member's runtime has not stalled for the last
    /// `yielding::RESPONSIVE_TICKS` judged ticks. Anything but a bool
    /// reads as `None`.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_bool")]
    pub responsive: Option<bool>,
    /// The member's writer has been held past `yielding::WRITER_WEDGE` by a hold
    /// that is bounded by nature (ADR-220): it can do no write, and no peer may
    /// hand it work, whatever its classes own. Anything but a bool
    /// reads as `None`, which is *not known*, never `false`
    /// for a decision that needs a positive.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_bool")]
    pub writer_wedged: Option<bool>,
    /// The sender's wall-clock milliseconds at its process start, read once: the
    /// same in every block of a process, so a receiver can order two processes of
    /// one member by the sender's own clock (ADR-213).
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_millis")]
    pub started_ms: Option<u64>,
    /// The SWIM incarnation the sender had on disk when it published this block
    /// (ADR-247): which of the sender's identities the block was built under. Put
    /// on by the sender's member set, never by the block's source. `None` before
    /// anything is recorded, from a build that sends none, and for anything but a
    /// non-negative integer.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "lenient_millis")]
    pub incarnation: Option<u64>,
}

/// One value per class of owned work.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct PerClass<T> {
    pub ttl: T,
    pub webhooks: T,
    pub embeddings: T,
    pub summaries: T,
}

impl<T: Copy> PerClass<T> {
    pub const fn all(value: T) -> Self {
        Self { ttl: value, webhooks: value, embeddings: value, summaries: value }
    }

    pub const fn of(&self, class: OwnerClass) -> T {
        match class {
            OwnerClass::Ttl => self.ttl,
            OwnerClass::Webhooks => self.webhooks,
            OwnerClass::Embeddings => self.embeddings,
            OwnerClass::Summaries => self.summaries,
        }
    }

    pub fn set(&mut self, class: OwnerClass, value: T) {
        match class {
            OwnerClass::Ttl => self.ttl = value,
            OwnerClass::Webhooks => self.webhooks = value,
            OwnerClass::Embeddings => self.embeddings = value,
            OwnerClass::Summaries => self.summaries = value,
        }
    }
}

/// A value that reads from one string of a block, and is `UNKNOWN` for anything
/// else.
pub trait WireName: Copy {
    const UNKNOWN: Self;
    fn parse(text: &str) -> Self;
}

/// How a class of owned work stands on a member (ADR-213).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ClassState {
    /// Owns work in the class and is doing it.
    Ok,
    /// Owns nothing in the class, and nothing is wrong.
    Idle,
    /// Bad evidence now, not yet enough to yield: out of target eligibility.
    Suspect,
    /// Enough bad evidence to yield the class.
    Stalled,
    /// Said nothing usable: a 0.43 sender, a key that is missing, a value that is
    /// not a name, or an evaluator that stopped ticking.
    Unknown,
}

impl ClassState {
    pub const ALL: [Self; 4] = [Self::Ok, Self::Idle, Self::Suspect, Self::Stalled];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Idle => "idle",
            Self::Suspect => "suspect",
            Self::Stalled => "stalled",
            Self::Unknown => "unknown",
        }
    }
}

impl WireName for ClassState {
    const UNKNOWN: Self = Self::Unknown;

    fn parse(text: &str) -> Self {
        Self::ALL.into_iter().find(|state| state.label() == text).unwrap_or(Self::Unknown)
    }
}

impl Serialize for ClassState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.label())
    }
}

/// Why a class is `stalled` (ADR-213): only `local` evidence latches.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum StallCause {
    /// Overdue, or cycles that failed locally.
    Local,
    /// The runtime was judged stalled: a member-level fault.
    Runtime,
    /// The start followed an unclean end.
    Probation,
    Unknown,
}

impl StallCause {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Runtime => "runtime",
            Self::Probation => "probation",
            Self::Unknown => "unknown",
        }
    }
}

impl WireName for StallCause {
    const UNKNOWN: Self = Self::Unknown;

    fn parse(text: &str) -> Self {
        [Self::Local, Self::Runtime, Self::Probation]
            .into_iter()
            .find(|cause| cause.label() == text)
            .unwrap_or(Self::Unknown)
    }
}

impl Serialize for StallCause {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.label())
    }
}

/// Read a per-class document leniently, a key at a time: a value that is not a
/// document gives `Unknown` for all three classes, a missing key, a non-string or
/// an unknown name gives `Unknown` for that class. **Never a default that reads
/// as healthy**, and never a failure of the whole block (ADR-213). Absent or
/// `null` is `None`.
fn lenient_per_class<'de, D, T>(deserializer: D) -> Result<Option<PerClass<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: WireName,
{
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(match raw {
        None | Some(bson::Bson::Null) => None,
        Some(bson::Bson::Document(doc)) => {
            let read = |key: &str| match doc.get(key) {
                Some(bson::Bson::String(text)) => T::parse(text),
                _ => T::UNKNOWN,
            };
            Some(PerClass {
                ttl: read("ttl"),
                webhooks: read("webhooks"),
                embeddings: read("embeddings"),
                summaries: read("summaries"),
            })
        }
        Some(_) => Some(PerClass::all(T::UNKNOWN)),
    })
}

fn lenient_bool<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    Ok(match Option::<bson::Bson>::deserialize(deserializer)? {
        Some(bson::Bson::Boolean(value)) => Some(value),
        _ => None,
    })
}

/// An integer of either BSON width that is not negative; anything else is `None`.
pub(crate) fn lenient_millis<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    Ok(match Option::<bson::Bson>::deserialize(deserializer)? {
        Some(bson::Bson::Int64(value)) => u64::try_from(value).ok(),
        Some(bson::Bson::Int32(value)) => u64::try_from(value).ok(),
        _ => None,
    })
}

impl Facts {
    /// Whether the member has a catching-up marker, and not only left a snapshot for a later contact.
    pub(crate) fn is_marked(&self) -> bool {
        self.catching_up && self.catching_up_reason.is_some()
    }

    /// Whether the member's release tells what stands in place of entries from history (ADR-311).
    pub(crate) fn tells_apart(&self) -> bool {
        self.in_place.is_some()
    }

    fn says(&self, standing: Standing) -> bool {
        let Standing { catching_up, reason, in_place } = standing;
        self.catching_up == catching_up
            && self.catching_up_reason == reason
            && self.in_place == Some(in_place)
    }

    /// Whether this block lists `collection` among the TTL indexes it holds.
    pub fn holds_ttl(&self, collection: CollectionId) -> bool {
        self.ttl.iter().any(|held| held.collection == collection)
    }

    /// Order and truncate the TTL list as it goes on the wire.
    pub fn with_ttl(mut self, mut held: Vec<TtlHeld>) -> Self {
        held.sort_by_key(|h| h.collection);
        held.dedup_by_key(|h| h.collection);
        self.ttl_truncated = held.len() > MAX_TTL_COLLECTIONS;
        held.truncate(MAX_TTL_COLLECTIONS);
        self.ttl = held;
        self
    }
}

/// How a member's own block is produced: a closure the daemon supplies, which
/// reads the store's schema and the configuration.
pub type FactsSource = Arc<dyn Fn() -> Facts + Send + Sync>;

/// This member's block, cached: rebuilt when the source says something else,
/// and at most once a second, so a serve reply costs one `Arc` clone and the
/// schema is not read per contact. Also which peers have echoed the current
/// block, for [`crate::membership::Members::unconfirmed_peers`] and the
/// effective-yield mask.
pub(crate) struct LocalFacts {
    source: Option<FactsSource>,
    state: Mutex<LocalState>,
}

struct LocalState {
    built: Option<Instant>,
    /// The next build's ticket, and the ticket of the build whose block is
    /// current: a build that started earlier never overwrites one that started
    /// later.
    next_ticket: u64,
    published_ticket: u64,
    current: Arc<Facts>,
    /// Bumped whenever the block changes.
    generation: u64,
    /// The generation that first set `yielding.C`, per class, and `None` while
    /// the bit is clear (ADR-213): a peer has confirmed the yield by
    /// echoing at least this generation, so an unrelated later rebuild never
    /// re-opens the confirmation.
    yield_gen: PerClass<Option<u64>>,
    /// What each peer's frames echoed of this member's block: **the confirmation
    /// is the reader's**. A peer is present once a frame of its current boot
    /// carried an echo at all, and holds the highest generation it echoed *of
    /// this member's current boot*; zero when it echoed another boot or nothing.
    echoed: BTreeMap<NodeId, u64>,
    /// The incarnation every block published from now carries
    /// ([`Facts::incarnation`]).
    incarnation: Option<u64>,
}

/// The longest a cached block is reused.
const REBUILD_AFTER: Duration = Duration::from_secs(1);

impl Default for LocalFacts {
    fn default() -> Self {
        Self {
            source: None,
            state: Mutex::new(LocalState {
                built: None,
                next_ticket: 1,
                published_ticket: 0,
                current: Arc::default(),
                generation: 0,
                yield_gen: PerClass::all(None),
                echoed: BTreeMap::new(),
                incarnation: None,
            }),
        }
    }
}

impl LocalFacts {
    pub(crate) fn with_source(source: FactsSource) -> Self {
        Self { source: Some(source), ..Self::default() }
    }

    pub(crate) fn has_source(&self) -> bool {
        self.source.is_some()
    }

    /// The block to send now with its generation, or `None` when this member
    /// has no source (a test, or a build that does not send one).
    ///
    /// **The source runs outside the lock**: it reads the store's schema, and a
    /// serve task must not wait behind another's read. Two callers that find the
    /// cache stale may both build; each takes a ticket first, and a build never
    /// publishes over one that started after it, so an older read of the schema
    /// cannot replace a newer one.
    ///
    /// **And off the async worker** (ADR-153, ADR-199): the callers are the serve
    /// and sync arms and every owner check (the webhook dispatcher's and the
    /// embedding worker's), all on the runtime, and a rebuild is a read of the
    /// whole collection registry. A reuse of the cached block reads nothing.
    pub(crate) fn current(&self, now: Instant) -> Option<(Arc<Facts>, u64)> {
        self.current_with(now, None)
    }

    /// [`Self::current`], and never one that says of the member's catching up anything but `standing`: a peer sends a
    /// member to a snapshot, or not, by it ([`crate::turn`]), and judges itself by it.
    pub(crate) fn current_with(
        &self,
        now: Instant,
        standing: Option<Standing>,
    ) -> Option<(Arc<Facts>, u64)> {
        let source = self.source.as_ref()?;
        let ticket = {
            let mut state = self.state.lock();
            let stale =
                state.built.is_none_or(|at| now.saturating_duration_since(at) >= REBUILD_AFTER)
                    || standing.is_some_and(|standing| !state.current.says(standing));
            stale.then(|| {
                let ticket = state.next_ticket;
                state.next_ticket += 1;
                ticket
            })
        };
        let fresh = ticket.map(|ticket| (ticket, kimmy_storage::blocking(|| source())));
        let mut state = self.state.lock();
        if let Some((ticket, fresh)) = fresh
            && ticket > state.published_ticket
        {
            state.published_ticket = ticket;
            state.built = Some(now);
            let fresh = Facts { incarnation: state.incarnation, ..fresh };
            if *state.current != fresh || state.generation == 0 {
                let generation = state.generation + 1;
                for class in OwnerClass::ALL {
                    // The generation that first set a bit; cleared with it.
                    match (state.current.yielding.of(class), fresh.yielding.of(class)) {
                        (false, true) => state.yield_gen.set(class, Some(generation)),
                        (_, false) => state.yield_gen.set(class, None),
                        (true, true) => {}
                    }
                }
                state.current = Arc::new(fresh);
                state.generation = generation;
            }
        }
        Some((Arc::clone(&state.current), state.generation))
    }

    /// Put `incarnation` on this member's block from now (ADR-247): on the block
    /// as it stands, not at the next rebuild, and on every later one.
    ///
    /// **A change is a new generation.** A peer takes a block of one boot at a
    /// generation at least the one it holds (ADR-213), so only the higher
    /// generation keeps a frame carrying the block as it was, decoded after one
    /// carrying it as it is, from replacing it. A value BSON's signed integer
    /// cannot carry is put on as none.
    pub(crate) fn set_incarnation(&self, incarnation: Option<u64>) {
        let incarnation = incarnation.filter(|value| i64::try_from(*value).is_ok());
        let mut state = self.state.lock();
        if state.incarnation == incarnation {
            return;
        }
        state.incarnation = incarnation;
        if state.generation > 0 {
            let block = Facts { incarnation, ..(*state.current).clone() };
            state.current = Arc::new(block);
            state.generation += 1;
        }
    }

    /// Forget what `peer` echoed: it is a new process, or SWIM declared it
    /// down, and what the old one held says nothing of this one.
    pub(crate) fn forget(&self, peer: NodeId) {
        self.state.lock().echoed.remove(&peer);
    }

    /// Keep only the records of peers still in `live`.
    pub(crate) fn retain(&self, live: &BTreeSet<NodeId>) {
        self.state.lock().echoed.retain(|peer, _| live.contains(peer));
    }

    /// Forget every record: this member was declared down itself, and what its
    /// peers hold of its block may have moved without it hearing (ADR-213).
    pub(crate) fn clear_echoes(&self) {
        self.state.lock().echoed.clear();
    }

    /// A frame from `peer` carried `echo`, or none. **An echo confirms only for
    /// this member's own current boot**, and only the highest generation counts;
    /// a frame without one makes the peer a non-echoing one, which never
    /// confirms (a 0.43 peer, or a peer whose echo did not decode).
    pub(crate) fn note_echo(&self, peer: NodeId, echo: Option<&crate::protocol::Echo>) {
        let mut state = self.state.lock();
        let Some(echo) = echo else {
            state.echoed.remove(&peer);
            return;
        };
        let mine = !echo.boot.is_empty() && echo.boot == state.current.boot;
        let record = state.echoed.entry(peer).or_insert(0);
        if mine {
            *record = (*record).max(echo.generation);
        } else {
            // The peer holds nothing of this boot's block now (it restarted, or
            // dropped it): what it echoed before is gone, whether or not its own
            // block has been heard yet to say it is a new process.
            *record = 0;
        }
    }

    /// The generation that set `class`'s yield bit, `None` while it is not set.
    pub(crate) fn yield_generation(&self, class: OwnerClass) -> Option<u64> {
        self.state.lock().yield_gen.of(class)
    }

    /// The peers among `live` that have not confirmed `class`'s yield: those that
    /// do not echo, and those whose echo is below the generation that first set
    /// the bit. Empty when the bit is not set.
    pub(crate) fn unconfirmed(&self, class: OwnerClass, live: &BTreeSet<NodeId>) -> Vec<NodeId> {
        let state = self.state.lock();
        Self::unconfirmed_in(&state, class, live)
    }

    fn unconfirmed_in(
        state: &LocalState,
        class: OwnerClass,
        live: &BTreeSet<NodeId>,
    ) -> Vec<NodeId> {
        let Some(needed) = state.yield_gen.of(class) else { return Vec::new() };
        live.iter()
            .filter(|peer| state.echoed.get(*peer).is_none_or(|echoed| *echoed < needed))
            .copied()
            .collect()
    }

    /// The block with `yielding` masked to the **effective** bits (ADR-213):
    /// a class counts as yielded only once every peer in `live` has echoed the
    /// generation that set it, and only when `stable` says this member's live set
    /// has not moved for a lease. Until then this member keeps owning the class.
    pub(crate) fn effective(
        &self,
        now: Instant,
        inputs: impl FnOnce() -> (BTreeSet<NodeId>, bool),
    ) -> Option<Arc<Facts>> {
        let (block, _) = self.current(now)?;
        if !block.yielding.any() {
            // Nothing yields, which is every member until the evaluator says
            // otherwise: no live set is read and nothing is cloned.
            return Some(block);
        }
        let (live, stable) = inputs();
        let live = &live;
        let state = self.state.lock();
        let mut masked = block.yielding;
        for class in OwnerClass::ALL {
            if masked.of(class) {
                let confirmed = stable && Self::unconfirmed_in(&state, class, live).is_empty();
                masked.set(class, confirmed);
            }
        }
        drop(state);
        if masked == block.yielding {
            return Some(block);
        }
        let mut facts = (*block).clone();
        facts.yielding = masked;
        Some(Arc::new(facts))
    }
}

/// A block a peer sent, when it was recorded, and where it stands in the order
/// blocks are held in (ADR-213).
#[derive(Clone, Debug)]
pub(crate) struct PeerFacts {
    pub facts: Arc<Facts>,
    pub received: Instant,
    /// The sender's generation of the block; `None` from a 0.43 sender.
    pub generation: Option<u64>,
    /// The process-wide sequence taken when the frame that carried it decoded.
    pub decoded_seq: u64,
}

static DECODE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The next decode sequence number: taken as a frame decodes, so a block read
/// earlier never replaces one read later, however late it is applied.
pub(crate) fn next_decoded_seq() -> u64 {
    DECODE_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
}

/// The last sequence number taken.
pub(crate) fn last_decoded_seq() -> u64 {
    DECODE_SEQ.load(std::sync::atomic::Ordering::SeqCst)
}

/// How this member sees one live peer, for the gauge and the topology.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PeerState {
    /// A block, within its lease, that leaves the peer able to own.
    Eligible,
    /// A block whose `catching_up` is set.
    IneligibleCatchingUp,
    /// A block that yields at least one class.
    IneligibleYielding,
    /// The peer has never sent a block, or one has not been heard yet.
    Unknown,
    /// A block past its lease with no fresh one. It keeps saying what it last
    /// said: not hearing from a member is not evidence that it recovered.
    Stale,
}

impl PeerState {
    pub const ALL: [Self; 5] = [
        Self::Eligible,
        Self::IneligibleCatchingUp,
        Self::IneligibleYielding,
        Self::Unknown,
        Self::Stale,
    ];

    pub const fn label(self) -> &'static str {
        match self {
            Self::Eligible => "eligible",
            Self::IneligibleCatchingUp => "ineligible_catching_up",
            Self::IneligibleYielding => "ineligible_yielding",
            Self::Unknown => "unknown",
            Self::Stale => "stale",
        }
    }

    pub const fn slot(self) -> usize {
        self as usize
    }
}

/// Whether one member, described by `facts` (`None` when it has never sent a
/// block), may own `class` (for TTL, `collection`), with `holds_ttl` the
/// caller's own knowledge when the member is this one.
///
/// **`catching_up` is never overridden.** `ignore_yielding` is the fallback for
/// an empty candidate set: an owner that is slow is better than none.
///
/// **A TTL listing is positive knowledge only while its block is fresh**
/// (`fresh`): a holder that dropped the index while its contacts fail must not
/// stay the owner for as long as it is stale. `catching_up` and `yielding` are
/// the other way round and stay set while stale, since silence is not evidence
/// of recovery.
pub(crate) fn may_own(
    facts: Option<&Facts>,
    class: OwnerClass,
    collection: Option<CollectionId>,
    holds_ttl: Option<bool>,
    ignore_yielding: bool,
    fresh: bool,
) -> bool {
    let Some(facts) = facts else {
        // No block held from this member's current process: never heard, or
        // forgotten on SWIM down, a rename, a new boot or this member's own
        // `Defunct`. **Not a candidate for any class** (ADR-213): an unheard peer
        // may be yielding and this member cannot know, so it is left out, which
        // only ever adds owners (duplicates, never a gap). A TTL holder was
        // always positive knowledge.
        return false;
    };
    if facts.catching_up || (!ignore_yielding && facts.yielding.of(class)) {
        return false;
    }
    match class {
        OwnerClass::Ttl => {
            !facts.ttl_disabled
                && holds_ttl
                    .unwrap_or_else(|| fresh && collection.is_some_and(|c| facts.holds_ttl(c)))
        }
        OwnerClass::Webhooks => true,
        OwnerClass::Embeddings => !facts.embeddings_disabled,
        OwnerClass::Summaries => !facts.summaries_disabled,
    }
}

/// Read a `facts` key leniently: a block that does not decode is *no block* (and
/// a debug line), never a failed `Vectors` or `AskVersions`, which would fail the
/// round for a field that is only advice.
///
/// **It is counted and said**, or a peer whose blocks never decode would look
/// exactly like a peer that sends none: the count is
/// [`facts_undecodable_total`], and the read that decoded the frame reports it
/// (`protocol::read_frame_noting_facts`), which is the only place that knows
/// which peer sent it.
pub(crate) fn lenient<'de, D>(deserializer: D) -> Result<Option<Arc<Facts>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| match bson::deserialize_from_bson::<Facts>(raw) {
        Ok(facts) => Some(Arc::new(facts)),
        Err(error) => {
            tracing::debug!(%error, "ignoring a facts block that does not decode");
            UNDECODABLE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            LAST_UNDECODABLE.with(|flag| flag.set(true));
            None
        }
    }))
}

/// Blocks that arrived and did not decode, since start.
static UNDECODABLE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

thread_local! {
    /// Set by [`lenient`] when the frame being decoded on this thread carried a
    /// block that did not decode; taken by the read's caller. The decode and the
    /// caller's next line run in one poll, so nothing else decodes between.
    static LAST_UNDECODABLE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How many blocks have arrived that did not decode, since start
/// (`kimmy_ownership_facts_undecodable_total`).
pub fn facts_undecodable_total() -> u64 {
    UNDECODABLE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Whether the frame just read on this thread carried a block that did not
/// decode; clears the flag. Called before a read (to discard a stale one) and
/// after it.
pub(crate) fn take_undecodable() -> bool {
    LAST_UNDECODABLE.with(|flag| flag.replace(false))
}

/// Says that a yielding member is waiting on a peer that has not read its block:
/// not before `grace` has passed since it first saw the peer waiting, and then
/// once per interval, per class and peer.
///
/// The grace is why a normal yield is silent. The echo of a block comes on the
/// peer's next request or in this member's reply, so a live peer that runs the
/// current version confirms within a sync round or two; saying so on the first
/// sight would name a healthy peer on every yield. Only a peer still waiting
/// after that is worth an operator's attention.
#[derive(Default)]
pub struct UnconfirmedWarn {
    seen: std::collections::HashMap<(OwnerClass, NodeId), Waiting>,
}

/// What is known of one (class, peer) that is waited on.
struct Waiting {
    /// The generation that set the class's yield bit: a re-yield is a new wait
    /// and gets a new grace, even when the peer never left the waiting set.
    generation: u64,
    first_seen: Instant,
    last_said: Option<Instant>,
}

impl UnconfirmedWarn {
    /// Whether to say it now for `class` and `peer`, waiting on `generation`: false
    /// until `grace` has passed since the wait was first seen, then true, then
    /// again each `every`.
    pub fn due(
        &mut self,
        class: OwnerClass,
        peer: NodeId,
        generation: u64,
        now: Instant,
        grace: Duration,
        every: Duration,
    ) -> bool {
        let waiting = self.seen.entry((class, peer)).or_insert(Waiting {
            generation,
            first_seen: now,
            last_said: None,
        });
        if waiting.generation != generation {
            *waiting = Waiting { generation, first_seen: now, last_said: None };
        }
        if now.saturating_duration_since(waiting.first_seen) < grace {
            return false;
        }
        match waiting.last_said {
            Some(at) if now.saturating_duration_since(at) < every => false,
            _ => {
                waiting.last_said = Some(now);
                true
            }
        }
    }

    /// One sweep of `members`: the (class, peer) pairs to say now, and the map
    /// brought up to date. The grace is a lease. The echo comes on the peer's
    /// next request or in our reply, so a live peer on this version confirms
    /// within the sync rounds that reach it, and a lease is at least
    /// `ceil((N - 1) / fanout) + 2` intervals of exactly that; a peer that has not
    /// echoed after a lease has not read the block in the time its own facts must
    /// be refreshed in. Derived from the sync interval, so a faster test cluster
    /// waits less. The first sweep after an advertise lists every live peer, as no
    /// contact has yet carried the block; naming them would blame a healthy one on
    /// every yield.
    pub fn sweep(
        &mut self,
        members: &crate::membership::Members,
        now: Instant,
    ) -> Vec<(OwnerClass, NodeId)> {
        let grace = members.lease();
        let mut waiting = Vec::new();
        let mut say = Vec::new();
        for class in OwnerClass::ALL {
            let peers = members.unconfirmed_peers(class);
            // Read after the peers: a yield that cleared in between has no
            // generation, and nobody is waited on.
            let Some(generation) = members.yield_generation(class) else { continue };
            for peer in peers {
                waiting.push((class, peer));
                if self.due(class, peer, generation, now, grace, crate::health::WARN_INTERVAL) {
                    say.push((class, peer));
                }
            }
        }
        self.retain(&waiting);
        say
    }

    /// Forget what is no longer waited on, so the map follows the cluster and a
    /// later wait starts a fresh grace.
    pub fn retain(&mut self, waiting: &[(OwnerClass, NodeId)]) {
        self.seen.retain(|key, _| waiting.contains(key));
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use super::*;
    use crate::membership::Members;

    fn node(n: u8) -> NodeId {
        NodeId::from_bytes([n; 16])
    }

    fn addr(n: u8) -> SocketAddr {
        format!("127.0.0.1:{}", 7000 + u16::from(n)).parse().unwrap()
    }

    fn cluster(peers: &[u8]) -> Members {
        let members = Members::default();
        members.configure_lease(Duration::from_secs(5), 3);
        for n in peers {
            members.insert_for_test(addr(*n), node(*n));
        }
        members
    }

    fn held(collection: u64) -> TtlHeld {
        TtlHeld { collection: CollectionId(collection), digest: vec![7; 8] }
    }

    fn block() -> Facts {
        Facts { boot: vec![1; 16], ..Facts::default() }
    }

    fn hear(members: &Members, n: u8, facts: Facts) {
        members.record_peer_facts_for_test(node(n), facts, Duration::ZERO);
    }

    /// `peer` echoed generation `generation` of this member's block, whose boot is
    /// `block()`'s.
    fn echo(members: &Members, peer: u8, generation: u64) {
        let echo = crate::protocol::Echo { boot: vec![1; 16], generation };
        members.note_echo(node(peer), Some(&echo));
    }

    fn set(
        members: &Members,
        class: OwnerClass,
        collection: Option<CollectionId>,
        me: u8,
        mine: &Facts,
        me_holds: bool,
    ) -> Vec<u8> {
        members
            .candidates(class, collection, node(me), mine, me_holds)
            .into_iter()
            .map(|n| n.to_bytes()[0])
            .collect()
    }

    /// The wire block survives BSON with a digest and a collection id above
    /// `i64::MAX`, which is what serialising them as `u64` would have refused.
    #[test]
    fn a_block_with_large_ids_and_digests_round_trips() {
        let facts = block().with_ttl(vec![
            TtlHeld { collection: CollectionId(u64::MAX - 3), digest: vec![0xFF; 8] },
            held(5),
        ]);
        let bytes = bson::serialize_to_vec(&facts).unwrap();
        let back: Facts = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(back, facts);
        assert_eq!(back.ttl[0].collection, CollectionId(5), "in collection-id order");
    }

    /// Whether a member is not behind is known only from one that says so (ADR-311): not from an older release, nor from
    /// anything but a bool.
    #[test]
    fn whether_a_member_tells_the_two_apart_is_known_only_if_it_says_so() {
        for in_place in [None, Some(false), Some(true)] {
            let block = Facts { in_place, ..Facts::default() };
            let mut text = bson::serialize_to_document(&block).unwrap();
            assert_eq!(text.contains_key("in_place"), in_place.is_some());
            let read: Facts = bson::deserialize_from_document(text.clone()).unwrap();
            assert_eq!((read.in_place, read.tells_apart()), (in_place, in_place.is_some()));
            text.insert("in_place", "yes");
            let read: Facts = bson::deserialize_from_document(text).unwrap();
            assert!(!read.tells_apart());
        }
        for (catching_up, reason, is_marked) in
            [(false, None, false), (true, None, false), (true, Some(CatchUpReason::Snapshot), true)]
        {
            let block = Facts { catching_up, catching_up_reason: reason, ..Facts::default() };
            assert_eq!(block.is_marked(), is_marked);
        }
    }

    /// The incarnation survives the wire. A block without one sends no field, and
    /// anything but a non-negative integer there reads none, with the rest of the
    /// block read as it was.
    #[test]
    fn the_incarnation_is_optional_and_decodes_leniently() {
        let facts = Facts { incarnation: Some(7), ..block() };
        let bytes = bson::serialize_to_vec(&facts).unwrap();
        assert_eq!(bson::deserialize_from_slice::<Facts>(&bytes).unwrap(), facts);
        let without: bson::Document =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&block()).unwrap()).unwrap();
        assert!(!without.contains_key("incarnation"), "none is not sent");
        for wrong in [bson::Bson::String("7".into()), bson::Bson::Int64(-1), bson::Bson::Null] {
            let sent = bson::doc! { "catching_up": true, "incarnation": wrong.clone() };
            let back: Facts =
                bson::deserialize_from_slice(&bson::serialize_to_vec(&sent).unwrap()).unwrap();
            assert_eq!((back.incarnation, back.catching_up), (None, true), "{wrong:?}");
        }
    }

    /// The member's incarnation is on its block at once, inside the cache's
    /// second, at a higher generation, and stays on later builds (ADR-247). The
    /// generation is what keeps a receiver from replacing the block that carries
    /// it with the block as it was, decoded later.
    #[test]
    fn the_incarnation_is_on_the_block_at_once_and_makes_a_new_generation() {
        let members = Members::default();
        members.set_facts_source(Arc::new(block));
        let t0 = Instant::now();
        let (without, first) = members.local_facts_at(t0).unwrap();
        assert_eq!(without.incarnation, None, "nothing was put on yet");
        members.set_own_incarnation(Some(4));
        let (with, second) = members.local_facts_at(t0).unwrap();
        assert_eq!(with.incarnation, Some(4), "on the cached block at once");
        assert!(second > first, "a change makes a new generation: {first} then {second}");
        members.set_own_incarnation(Some(4));
        assert_eq!(members.local_facts_at(t0).unwrap().1, second, "the same value is no change");
        let (rebuilt, third) = members.local_facts_at(t0 + Duration::from_secs(2)).unwrap();
        assert_eq!((rebuilt.incarnation, third), (Some(4), second), "a later build keeps it");

        let receiver = cluster(&[1]);
        assert!(receiver.record_peer_facts(
            node(1),
            with,
            Some(second),
            next_decoded_seq(),
            Instant::now()
        ));
        assert!(
            !receiver.record_peer_facts(
                node(1),
                without,
                Some(first),
                next_decoded_seq(),
                Instant::now()
            ),
            "the block as it was, decoded later, does not replace it"
        );

        members.set_own_incarnation(Some(1 << 63));
        let (block, _) = members.local_facts_at(t0 + Duration::from_secs(4)).unwrap();
        assert_eq!(block.incarnation, None, "a value BSON cannot carry is not put on");
        let early = Members::default();
        early.set_facts_source(Arc::new(self::block));
        early.set_own_incarnation(Some(7));
        assert_eq!(
            early.local_facts_at(t0).unwrap().0.incarnation,
            Some(7),
            "put on before the first build"
        );
    }

    /// A partial block decodes, each absent field at its default, and an empty
    /// document is the default block.
    #[test]
    fn a_partial_block_decodes() {
        let older = bson::doc! { "catching_up": true };
        let back: Facts =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&older).unwrap()).unwrap();
        assert!(back.catching_up && back.ttl.is_empty() && !back.yielding.any());
        let empty: Facts =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&bson::doc! {}).unwrap()).unwrap();
        assert_eq!(empty, Facts::default());
    }

    /// The list is capped, and a cap is said.
    #[test]
    fn a_long_ttl_list_is_truncated_and_says_so() {
        let many: Vec<TtlHeld> = (0..(MAX_TTL_COLLECTIONS as u64 + 10)).map(held).collect();
        let facts = Facts::default().with_ttl(many);
        assert_eq!(facts.ttl.len(), MAX_TTL_COLLECTIONS);
        assert!(facts.ttl_truncated);
        assert!(!Facts::default().with_ttl(vec![held(1)]).ttl_truncated);
    }

    /// The lease is at least `ceil(peers / fanout) + 2` sync intervals, derived
    /// from the live member count, not a constant.
    #[test]
    fn the_lease_follows_the_member_count_and_the_fanout() {
        let unconfigured = Members::default();
        assert!(unconfigured.lease() >= Duration::from_secs(10), "a lease is never zero");
        let members = cluster(&[]);
        assert_eq!(members.lease(), Duration::from_secs(10), "no peers: two intervals");
        let members = cluster(&[1, 2, 3]);
        assert_eq!(members.lease(), Duration::from_secs(15), "three peers at fanout 3");
        let members = cluster(&[1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(members.lease(), Duration::from_secs(25), "seven peers: three rounds and two");
    }

    /// A peer that has never sent a block is unknown; one that has is eligible;
    /// past the lease it is stale, and stays as it last said.
    #[test]
    fn a_stale_block_keeps_saying_what_it_last_said() {
        let members = cluster(&[1, 2]);
        assert_eq!(members.peer_states()[&node(1)], PeerState::Unknown);
        // Heard long ago: well past any lease.
        let then = Duration::from_secs(600);
        members.record_peer_facts_for_test(node(1), Facts { catching_up: true, ..block() }, then);
        members.record_peer_facts_for_test(node(2), block(), then);
        let states = members.peer_states();
        assert_eq!(states[&node(1)], PeerState::Stale);
        assert_eq!(states[&node(2)], PeerState::Stale);
        // Stale is not eligible again: the catching-up bit is still honoured.
        let mine = block();
        assert_eq!(set(&members, OwnerClass::Webhooks, None, 9, &mine, false), vec![2, 9]);
    }

    /// A fresh block replaces the earlier one whatever process sent it, and a
    /// peer SWIM brings up again has its block dropped: it has not spoken yet.
    #[test]
    fn a_new_block_and_a_new_incarnation_replace_the_old_state() {
        let members = cluster(&[1]);
        hear(&members, 1, Facts { catching_up: true, ..block() });
        assert_eq!(members.peer_states()[&node(1)], PeerState::IneligibleCatchingUp);
        hear(&members, 1, Facts { boot: vec![2; 16], ..Facts::default() });
        assert_eq!(members.peer_states()[&node(1)], PeerState::Eligible, "a new boot, a new state");
        hear(
            &members,
            1,
            Facts { yielding: Yielding { ttl: true, ..Yielding::default() }, ..block() },
        );
        assert_eq!(members.peer_states()[&node(1)], PeerState::IneligibleYielding);
        members.remove_for_test(&addr(1));
        members.insert_for_test(addr(1), node(1));
        assert_eq!(
            members.peer_states()[&node(1)],
            PeerState::Unknown,
            "down and up again: unheard"
        );
    }

    /// `catching_up` is never overridden, in the fallback either: if every
    /// candidate is catching up the class is delayed, not given to one.
    #[test]
    fn catching_up_is_never_overridden() {
        let members = cluster(&[1, 2]);
        hear(&members, 1, Facts { catching_up: true, ..block() });
        hear(&members, 2, Facts { catching_up: true, ..block() });
        let gated = Facts { catching_up: true, ..block() };
        for class in [OwnerClass::Webhooks, OwnerClass::Embeddings] {
            assert!(set(&members, class, None, 9, &gated, false).is_empty(), "{class:?}");
        }
        let ok = block();
        assert_eq!(set(&members, OwnerClass::Webhooks, None, 9, &ok, false), vec![9]);
    }

    /// A class every candidate yields is tried again ignoring the yielding:
    /// an owner that is slow beats none.
    #[test]
    fn a_class_everyone_yields_falls_back_to_the_yielding_members() {
        let members = cluster(&[1]);
        let yields =
            Facts { yielding: Yielding { webhooks: true, ..Yielding::default() }, ..block() };
        hear(&members, 1, yields.clone());
        assert_eq!(set(&members, OwnerClass::Webhooks, None, 9, &yields, false), vec![1, 9]);
        let ok = block();
        assert_eq!(set(&members, OwnerClass::Webhooks, None, 9, &ok, false), vec![9]);
        assert_eq!(
            set(&members, OwnerClass::Embeddings, None, 9, &yields, false),
            vec![1, 9],
            "only the yielded class is affected"
        );
    }

    /// TTL: only positive knowledge makes a candidate. A member that lacks the
    /// index, one whose list was truncated, one with expiry off and one that has
    /// never sent a block are not holders.
    #[test]
    fn a_ttl_candidate_is_a_member_known_to_hold_the_index() {
        let c = CollectionId(42);
        let members = cluster(&[1, 2, 3, 4, 5]);
        hear(&members, 1, block().with_ttl(vec![held(42)]));
        hear(&members, 2, block().with_ttl(vec![held(7)]));
        hear(&members, 3, Facts { ttl_truncated: true, ..block() });
        hear(&members, 4, Facts { ttl_disabled: true, ..block().with_ttl(vec![held(42)]) });
        // 5 has sent nothing.
        let mine = block();
        assert_eq!(set(&members, OwnerClass::Ttl, Some(c), 9, &mine, true), vec![1, 9]);
        assert_eq!(set(&members, OwnerClass::Ttl, Some(c), 9, &mine, false), vec![1]);
        assert!(
            set(&members, OwnerClass::Ttl, Some(CollectionId(99)), 9, &mine, false).is_empty(),
            "no holder anywhere: nobody owns it, and that is the truth"
        );
        let off = Facts { ttl_disabled: true, ..block() };
        assert_eq!(
            set(&members, OwnerClass::Ttl, Some(c), 9, &off, true),
            vec![1],
            "expiry off here"
        );
    }

    /// Embeddings skip a member whose worker is off, and a peer that has sent
    /// nothing is no candidate for either class (ADR-213): it may be yielding, and
    /// this member cannot know.
    #[test]
    fn the_embedding_worker_off_and_an_unheard_peer_are_handled_as_stated() {
        let members = cluster(&[1, 2]);
        hear(&members, 1, Facts { embeddings_disabled: true, ..block() });
        let mine = block();
        assert_eq!(set(&members, OwnerClass::Embeddings, None, 9, &mine, false), vec![9]);
        assert_eq!(set(&members, OwnerClass::Webhooks, None, 9, &mine, false), vec![1, 9]);
    }

    /// With no peers the member owns everything it may, as a single node does.
    #[test]
    fn a_member_with_no_peers_owns_as_it_did() {
        let members = cluster(&[]);
        let mine = block();
        for class in [OwnerClass::Webhooks, OwnerClass::Embeddings] {
            assert_eq!(set(&members, class, None, 9, &mine, false), vec![9]);
        }
        assert_eq!(set(&members, OwnerClass::Ttl, Some(CollectionId(1)), 9, &mine, true), vec![9]);
    }

    /// The gauge's counts, per state.
    #[test]
    fn the_peer_counts_are_by_state() {
        let members = cluster(&[1, 2, 3, 4]);
        hear(&members, 1, block());
        hear(&members, 2, Facts { catching_up: true, ..block() });
        hear(
            &members,
            3,
            Facts { yielding: Yielding { ttl: true, ..Yielding::default() }, ..block() },
        );
        let counts = members.peer_state_counts();
        assert_eq!(counts[PeerState::Eligible.slot()], 1);
        assert_eq!(counts[PeerState::IneligibleCatchingUp.slot()], 1);
        assert_eq!(counts[PeerState::IneligibleYielding.slot()], 1);
        assert_eq!(counts[PeerState::Unknown.slot()], 1);
        assert_eq!(counts[PeerState::Stale.slot()], 0);
    }

    /// A yielding member is waiting on the peers that have not read the block
    /// that says so, and on nobody when it does not yield.
    #[test]
    fn a_yielding_member_waits_on_the_peers_that_have_not_read_its_block() {
        let yielding = Arc::new(parking_lot::Mutex::new(false));
        let members = cluster(&[1, 2]);
        members.set_facts_source({
            let yielding = Arc::clone(&yielding);
            Arc::new(move || Facts {
                yielding: Yielding { ttl: *yielding.lock(), ..Yielding::default() },
                ..block()
            })
        });
        assert!(members.unconfirmed_peers(OwnerClass::Ttl).is_empty(), "nothing yields");
        *yielding.lock() = true;
        // The cached block is at most a second old.
        std::thread::sleep(Duration::from_millis(1_100));
        assert_eq!(members.unconfirmed_peers(OwnerClass::Ttl).len(), 2);
        let (_, generation) = members.local_facts().unwrap();
        echo(&members, 1, generation);
        assert_eq!(members.unconfirmed_peers(OwnerClass::Ttl), vec![node(2)]);
        assert!(
            members.unconfirmed_peers(OwnerClass::Webhooks).is_empty(),
            "only the yielded class"
        );
    }

    /// A TTL listing is positive knowledge only while its block is fresh: a
    /// holder that dropped the index while its contacts fail does not stay the
    /// owner for as long as it is stale. `catching_up` is the other way round.
    #[test]
    fn a_stale_ttl_listing_is_not_a_holder_but_a_stale_catching_up_bit_still_excludes() {
        let c = CollectionId(42);
        let members = cluster(&[1, 2, 3]);
        let long_ago = Duration::from_secs(600);
        members.record_peer_facts_for_test(node(1), block().with_ttl(vec![held(42)]), long_ago);
        hear(&members, 2, block().with_ttl(vec![held(42)]));
        members.record_peer_facts_for_test(
            node(3),
            Facts { catching_up: true, ..block() },
            long_ago,
        );
        let mine = block();
        assert_eq!(
            set(&members, OwnerClass::Ttl, Some(c), 9, &mine, false),
            vec![2],
            "the stale holder is not a candidate, the fresh one is"
        );
        assert_eq!(
            set(&members, OwnerClass::Webhooks, None, 9, &mine, false),
            vec![1, 2, 9],
            "a stale peer that said nothing against it still counts; the stale catching-up one does not"
        );
    }

    /// A block that arrives before SWIM's insert survives the insert, and a peer
    /// SWIM declares down has its block and its read record dropped.
    #[test]
    fn a_block_before_swims_insert_is_kept_and_a_declared_down_peer_is_forgotten() {
        let members = cluster(&[]);
        hear(&members, 1, Facts { catching_up: true, ..block() });
        members.insert_for_test(addr(1), node(1));
        assert_eq!(
            members.peer_states()[&node(1)],
            PeerState::IneligibleCatchingUp,
            "the block that beat the insert is kept"
        );
        members.remove_for_test(&addr(1));
        members.insert_for_test(addr(1), node(1));
        assert_eq!(members.peer_states()[&node(1)], PeerState::Unknown, "declared down: dropped");
    }

    /// What a peer read of this member's block is forgotten when the peer
    /// restarts or is declared down, and pruned for peers that left.
    #[test]
    fn the_read_records_follow_the_peers() {
        let members = cluster(&[1, 2]);
        members.set_facts_source(Arc::new(|| Facts {
            yielding: Yielding { ttl: true, ..Yielding::default() },
            ..block()
        }));
        let (_, generation) = members.local_facts().unwrap();
        hear(&members, 1, block());
        hear(&members, 2, block());
        echo(&members, 1, generation);
        echo(&members, 2, generation);
        assert!(members.unconfirmed_peers(OwnerClass::Ttl).is_empty());
        // Peer 1 restarts: a new boot id, so what the old process read counts for
        // nothing.
        hear(&members, 1, Facts { boot: vec![2; 16], ..Facts::default() });
        assert_eq!(members.unconfirmed_peers(OwnerClass::Ttl), vec![node(1)]);
        // Peer 2 is declared down and comes back: unread again.
        members.remove_for_test(&addr(2));
        members.insert_for_test(addr(2), node(2));
        assert_eq!(members.unconfirmed_peers(OwnerClass::Ttl), vec![node(1), node(2)]);
    }

    /// The unconfirmed-peer warning waits out a grace, then is said once per
    /// interval per class and peer.
    #[test]
    fn the_unconfirmed_warning_is_rate_limited_per_class_and_peer() {
        let mut warned = UnconfirmedWarn::default();
        let every = Duration::from_secs(300);
        let grace = Duration::from_secs(20);
        let t0 = Instant::now();
        let t1 = t0 + grace;
        assert!(!warned.due(OwnerClass::Ttl, node(1), 1, t0, grace, every));
        assert!(!warned.due(OwnerClass::Webhooks, node(1), 1, t0, grace, every));
        assert!(!warned.due(OwnerClass::Ttl, node(2), 1, t0, grace, every));
        assert!(warned.due(OwnerClass::Ttl, node(1), 1, t1, grace, every));
        assert!(!warned.due(
            OwnerClass::Ttl,
            node(1),
            1,
            t1 + Duration::from_secs(10),
            grace,
            every
        ));
        assert!(warned.due(OwnerClass::Ttl, node(2), 1, t1, grace, every), "another peer");
        assert!(warned.due(OwnerClass::Webhooks, node(1), 1, t1, grace, every), "another class");
        assert!(
            warned.due(OwnerClass::Ttl, node(1), 1, t1 + every, grace, every),
            "the interval passed"
        );
    }

    /// Never due within the grace, however often it is asked; due once at it.
    #[test]
    fn the_unconfirmed_warning_is_never_due_within_the_grace() {
        let mut warned = UnconfirmedWarn::default();
        let every = Duration::from_secs(300);
        let grace = Duration::from_secs(20);
        let t0 = Instant::now();
        for s in 0..20 {
            assert!(
                !warned.due(OwnerClass::Ttl, node(1), 1, t0 + Duration::from_secs(s), grace, every),
                "{s} s into a {grace:?} grace"
            );
        }
        assert!(warned.due(OwnerClass::Ttl, node(1), 1, t0 + grace, grace, every));
        assert!(!warned.due(OwnerClass::Ttl, node(1), 1, t0 + grace, grace, every), "once");
    }

    /// A peer that stops being waited on and is waited on again (a new yield)
    /// starts a new grace; and so does a re-yield at a higher generation.
    #[test]
    fn a_fresh_wait_gets_a_fresh_grace() {
        let mut warned = UnconfirmedWarn::default();
        let every = Duration::from_secs(300);
        let grace = Duration::from_secs(20);
        let t0 = Instant::now();
        assert!(!warned.due(OwnerClass::Ttl, node(1), 1, t0, grace, every));
        assert!(warned.due(OwnerClass::Ttl, node(1), 1, t0 + grace, grace, every));
        // Confirmed, and dropped.
        warned.retain(&[]);
        let t2 = t0 + Duration::from_secs(100);
        assert!(!warned.due(OwnerClass::Ttl, node(1), 1, t2, grace, every), "fresh grace");
        assert!(!warned.due(OwnerClass::Ttl, node(1), 1, t2 + grace / 2, grace, every));
        assert!(warned.due(OwnerClass::Ttl, node(1), 1, t2 + grace, grace, every));
        // Never dropped, but the yield was set again at a higher generation.
        let t3 = t2 + Duration::from_secs(40);
        assert!(!warned.due(OwnerClass::Ttl, node(1), 2, t3, grace, every), "re-yield");
        assert!(warned.due(OwnerClass::Ttl, node(1), 2, t3 + grace, grace, every));
    }

    /// The race the grace closes, over a real `Members`: the first sweep after an
    /// advertise finds every live peer unconfirmed, because no contact has yet
    /// carried the block. It names nobody; a peer that then echoes is never named;
    /// one that never does is named once the lease has passed, and only it.
    #[test]
    fn a_sweep_before_any_echo_names_nobody_and_later_only_the_peer_that_never_echoes() {
        let members = cluster(&[1, 2]);
        members.set_facts_source(Arc::new(|| Facts {
            yielding: Yielding { ttl: true, ..Yielding::default() },
            ..block()
        }));
        let mut warned = UnconfirmedWarn::default();
        let t0 = Instant::now();
        let lease = members.lease();
        // The first sweep builds the block, so both peers are unconfirmed in it.
        assert_eq!(members.unconfirmed_peers(OwnerClass::Ttl), vec![node(1), node(2)]);
        assert!(warned.sweep(&members, t0).is_empty(), "before any echo");
        hear(&members, 1, block());
        hear(&members, 2, block());
        let (_, generation) = members.local_facts().unwrap();
        echo(&members, 1, generation);
        assert!(warned.sweep(&members, t0 + lease / 2).is_empty(), "inside the grace");
        assert_eq!(
            warned.sweep(&members, t0 + lease),
            vec![(OwnerClass::Ttl, node(2))],
            "only the peer that never echoed"
        );
        assert!(warned.sweep(&members, t0 + lease + Duration::from_secs(1)).is_empty(), "once");
    }

    /// Two builds that overlap: the one that started first and finished last must
    /// not overwrite the block the later one published.
    #[test]
    fn an_earlier_build_never_overwrites_a_later_one() {
        let calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let local = Arc::new(LocalFacts::with_source(Arc::new({
            let calls = Arc::clone(&calls);
            move || {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 {
                    // The first build is the slow one, and reads the older schema.
                    std::thread::sleep(Duration::from_millis(300));
                    Facts { boot: vec![1; 16], ..Facts::default() }
                } else {
                    Facts { boot: vec![2; 16], ..Facts::default() }
                }
            }
        })));
        let slow = {
            let local = Arc::clone(&local);
            std::thread::spawn(move || local.current(Instant::now()))
        };
        std::thread::sleep(Duration::from_millis(80));
        let (later, _) = local.current(Instant::now()).unwrap();
        assert_eq!(later.boot, vec![2; 16], "the second build finished first");
        slow.join().unwrap();
        let (now, _) = local.current(Instant::now()).unwrap();
        assert_eq!(now.boot, vec![2; 16], "the older build did not replace it");
    }

    /// An undecodable block is counted, flagged for the connection that read it,
    /// and said once per interval per peer.
    #[test]
    fn an_undecodable_block_is_counted_flagged_and_said_once_per_interval() {
        let before = facts_undecodable_total();
        take_undecodable();
        let doc = bson::doc! { "facts": { "ttl": "not a list" } };
        #[derive(serde::Deserialize)]
        struct Holder {
            #[serde(default, deserialize_with = "lenient")]
            facts: Option<Arc<Facts>>,
        }
        let held: Holder =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&doc).unwrap()).unwrap();
        assert!(held.facts.is_none());
        assert_eq!(facts_undecodable_total(), before + 1);
        assert!(take_undecodable(), "flagged for the read's caller");
        assert!(!take_undecodable(), "and only once");

        let members = cluster(&[1]);
        let t0 = Instant::now();
        assert!(members.note_undecodable(node(1), t0));
        assert!(!members.note_undecodable(node(1), t0 + Duration::from_secs(10)));
        assert!(members.note_undecodable(node(2), t0), "another peer");
        assert!(members.note_undecodable(node(1), t0 + crate::health::WARN_INTERVAL));
    }

    #[test]
    fn summaries_owner_class_eligibility_and_backward_compat_decode() {
        let mut f = Facts::default();
        assert!(may_own(Some(&f), OwnerClass::Summaries, None, None, false, true));

        f.summaries_disabled = true;
        assert!(!may_own(Some(&f), OwnerClass::Summaries, None, None, false, true));
        assert!(
            may_own(Some(&f), OwnerClass::Embeddings, None, None, false, true),
            "disabling summaries does not gate embeddings"
        );
        f.summaries_disabled = false;

        f.yielding.summaries = true;
        assert!(!may_own(Some(&f), OwnerClass::Summaries, None, None, false, true));
        assert!(f.yielding.any());
        f.yielding.summaries = false;

        // A 0.68 peer's block omits `summaries` from `class_state`, `yielding`, and `summaries_disabled`.
        let older_doc = bson::doc! {
            "boot": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1; 16] },
            "yielding": { "ttl": false, "webhooks": false, "embeddings": false },
            "class_state": { "ttl": "ok", "webhooks": "idle", "embeddings": "ok" },
        };
        let older: Facts =
            bson::deserialize_from_slice(&bson::serialize_to_vec(&older_doc).unwrap()).unwrap();
        assert!(!older.summaries_disabled);
        assert!(!older.yielding.summaries);
        assert_eq!(
            older.class_state.unwrap().of(OwnerClass::Summaries),
            ClassState::Unknown,
            "missing summaries class_state from an older peer must read Unknown, never Idle"
        );
    }
}
