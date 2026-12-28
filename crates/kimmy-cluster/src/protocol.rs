//! The node-to-node wire protocol.
//!
//! Length-prefixed BSON frames over TCP. BSON because the payload is oplog
//! entries, which are already BSON-shaped, and because it round-trips the exact
//! types storage uses — a JSON hop would have to re-derive `Hlc`, `DocId` and
//! binary bodies from a representation that cannot hold them.
//!
//! # Authentication
//!
//! Both sides prove they hold `cluster_secret` before anything else is
//! exchanged, and neither sends it:
//!
//! ```text
//!   Hello   { node, nonce_a, protocol }    ───▶
//!           ◀───  Welcome { node, nonce_b, protocol, HMAC(secret, nonce_a) }
//!   Confirm { HMAC(secret, nonce_b) }      ───▶
//! ```
//!
//! Three messages, not two, because a challenge has to be *received* before it
//! can be answered — an initiator cannot prove a nonce the responder has not
//! chosen yet. Each side signs a value the other picked, so a proof captured
//! from one handshake is useless in the next.
//!
//! **Mutual**, because a one-sided check would let anything that can open a
//! socket read the entire oplog by simply never asking for proof in return.
//!
//! This is authentication, not confidentiality: frames are plaintext, so anyone
//! on the path can read replicated documents. TLS is M5. The secret's job today
//! is to stop an unrelated process — a misconfigured node pointed at the wrong
//! cluster, most likely — from joining and merging its data in.

use std::collections::BTreeMap;
use std::io;

use kimmy_core::{CollectionId, Hlc, NodeId, OplogEntry, VersionVector};
use kimmy_storage::register_detector::{
    DbFactHashes, ListedRegisterFact, RegisterFact, RegisterFactAnswer, RegisterStateDbHash,
    RegisterStateReply,
};
use kimmy_storage::{SnapshotCursor, SnapshotPage};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Frames larger than this are refused rather than allocated.
///
/// A length prefix read from the network is attacker-controlled, so trusting it
/// enough to allocate is how a single malformed frame becomes an out-of-memory
/// kill. 64 MiB is far below anything that threatens a node.
///
/// It is **not** above every full oplog batch, which this comment used to claim.
/// [`MAX_BATCH`] bounds a response by entry count and this bounds it by bytes, so
/// entries averaging over 64 KiB make a full batch exceed the frame. See
/// [`Message::BatchTooLarge`] for what happens then.
///
/// Documents now travel as binary rather than as arrays of int32s, so an entry
/// costs about the document's own size and 64 KiB each is a genuinely large
/// document rather than an 5 KiB one. Reachable, but no longer routine.
/// The cluster protocol this build speaks. Every member must run one
/// release: a `Hello` or `Welcome` that does not name this protocol is refused
/// ([`release_fault`]).
///
/// Protocol 6 added the storage schema to the handshake ([`SCHEMA`]): a peer that names
/// another schema, or none, is refused by name ([`schema_fault`]). It guards a release that
/// raises the schema without raising the protocol (ADR-286). It does not guard a copy of a
/// member's old store put back on that member alone and started on this build: the copy is
/// upgraded again and keeps its epoch, so set-aside copies go back on every member together,
/// on the old release. Protocol 7 carried a stage's abandon in the stage's row of a snapshot
/// page's register. Protocol 8 adds the best-effort `Notify` wake-up hint frame on commit.
pub const PROTOCOL: u32 = 8;

/// The storage schema this build keeps, named in its `Hello` and `Welcome`. A peer that names
/// another one is refused ([`schema_fault`]).
pub const SCHEMA: u8 = kimmy_storage::migrate::SCHEMA_VERSION;

/// What a member says to a peer whose handshake named `theirs` instead of
/// [`PROTOCOL`], naming both.
pub fn release_fault(theirs: Option<u32>) -> String {
    let peer = match theirs {
        None => "none (0.52.x or older)".to_string(),
        Some(n) => format!("cluster protocol {n}"),
    };
    format!(
        "this member speaks cluster protocol {PROTOCOL} (KimmyDB {}); the peer speaks {peer}; every member must run one release",
        kimmy_core::build::PUSH_NOTIFY_PROTOCOL_RELEASE
    )
}

/// What a member says to a peer whose handshake names `theirs` as its storage schema instead
/// of [`SCHEMA`], naming both; `None` when the two agree. The cluster runs one schema,
/// upgraded all at once.
pub fn schema_fault(theirs: Option<u8>) -> Option<String> {
    if theirs == Some(SCHEMA) {
        return None;
    }
    let peer = match theirs {
        None => "names none".to_string(),
        Some(n) => format!("keeps storage schema {n}"),
    };
    Some(format!(
        "this member keeps storage schema {SCHEMA} (KimmyDB {}); the peer {peer}; every member \
         must run one release on one schema, upgraded together",
        kimmy_core::build::SCHEMA_19_RELEASE
    ))
}

/// What a member says to a peer whose `Hello` or `Welcome` names this protocol and carries no epoch
/// (and is not a probe). Every build of this protocol sends its epoch: the epoch has been in the
/// handshake since containment (ADR-274, 0.62.0), and only a build from before it left it out. A
/// peer that names this protocol without one is not a build of it, and cannot be contained.
pub fn pre_containment_fault() -> String {
    format!(
        "this member speaks cluster protocol {PROTOCOL} (KimmyDB {}) and needs the peer's epoch in \
         the handshake; the peer names protocol {PROTOCOL} and sends no epoch, as only a build from \
         before containment did; every member must run one release",
        kimmy_core::build::PUSH_NOTIFY_PROTOCOL_RELEASE
    )
}

pub const MAX_FRAME: usize = 64 * 1024 * 1024;

// A snapshot page's counted bytes leave a frame 1 MiB for what is not counted
// (`kimmy_storage::SNAPSHOT_PAGE_BYTES`).
const _: () = assert!(kimmy_storage::SNAPSHOT_PAGE_BYTES + 1024 * 1024 <= MAX_FRAME);

/// Entries a peer will send in one response.
///
/// Bounded so a node that is far behind catches up over several rounds rather
/// than in one frame it may not have the memory to hold. A *count*, so it does
/// not on its own keep a batch inside [`MAX_FRAME`] — see [`Message::BatchTooLarge`].
pub const MAX_BATCH: usize = 1024;

/// Maximum register facts named in one [`RegisterAsk`] or returned on one
/// [`RegisterFactPage`] reply page.
pub const MAX_REGISTER_ASK_FACTS: usize = 256;

/// Paging cursor identifying the last `(db, fact)` returned on the previous page
/// of a differing-database register fact list.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct RegisterFactCursor {
    pub db: String,
    pub fact: RegisterFact,
}

/// One page of differing-database register facts in [`RegisterReply`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterFactPage {
    /// Differing databases and their listed facts on this page (bounded by
    /// [`MAX_REGISTER_ASK_FACTS`]).
    #[serde(default)]
    pub differing: BTreeMap<String, Vec<ListedRegisterFact>>,
    /// Present when more differing facts follow on a subsequent page.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<RegisterFactCursor>,
}

/// Drop-part outcome on [`RegisterReply`], answered independently from the
/// uncollected part so a moved horizon never blocks uncollected comparison.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RegisterDropsReply {
    /// Responder's horizon was at or below `drop_bound`; drops were compared.
    Compared(RegisterFactPage),
    /// Responder's horizon was strictly above `drop_bound`; drops were not compared.
    NotCompared { peer_horizon: Hlc },
}

/// Register divergence probe request carried on [`Message::AskDivergence`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterAsk {
    /// Per-origin minimum of asker's and peer's witnessed vectors.
    pub cut: VersionVector,
    /// Drop comparison bound: the later of the asker's own horizon and the last
    /// horizon this peer told it (`None` when neither has collected drops yet).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drop_bound: Option<Hlc>,
    /// True when the asker's own witnessed vector read in the same transaction
    /// equals `cut`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub witnessed_equals_cut: bool,
    /// Per-database uncollected and drops fact hashes at `cut` and `drop_bound`.
    #[serde(default)]
    pub hashes: BTreeMap<String, DbFactHashes>,
    /// Optional per-database observe-only applied state hashes (populated only when
    /// `witnessed_equals_cut` is true; absent when unused).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_by_db: Option<BTreeMap<String, RegisterStateDbHash>>,
    /// Specific facts named by pending repair records (empty in health; bounded
    /// by [`MAX_REGISTER_ASK_FACTS`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asked_facts: Vec<RegisterFact>,
    /// Optional paging cursor to continue a multi-page uncollected differing list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uncollected_after: Option<RegisterFactCursor>,
    /// Optional paging cursor to continue a multi-page drops differing list.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub drops_after: Option<RegisterFactCursor>,
}

/// Register divergence probe reply carried on [`Message::Divergence`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterReply {
    /// Uncollected part (always compared): differing databases and their facts at `cut`.
    pub uncollected: RegisterFactPage,
    /// Drop part (answered separately from `uncollected`).
    pub drops: RegisterDropsReply,
    /// Per-fact status answers corresponding to `asked_facts` in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fact_answers: Vec<(RegisterFact, RegisterFactAnswer)>,
    /// Optional observe-only applied state comparison (populated on the first page when
    /// both sides are checked; absent on continuation pages).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_reply: Option<RegisterStateReply>,
}

/// What a member holds of the sender's block (ADR-213): the sender's boot id and
/// the generation of the block recorded from that boot. **Confirmation is the
/// reader's**: a member's yield counts as read by a peer only when a frame from
/// the peer carries an echo naming the member's current boot and a generation at
/// least the one that set the bit. A member that holds nothing sends an empty
/// boot and generation zero, which is *echoing, and confirming nothing*.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Echo {
    #[serde(with = "serde_bytes")]
    pub boot: Vec<u8>,
    /// A per-process counter: it encodes as BSON `Int64` and never nears
    /// `i64::MAX`.
    pub generation: u64,
}

/// A generation on a frame, read leniently: anything but a non-negative integer
/// is `None`, so a field of another shape costs the field and never the frame.
fn lenient_generation<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<u64>, D::Error> {
    crate::facts::lenient_millis(deserializer)
}

/// A replay position on a frame, read leniently: anything that is not a whole stamp (an
/// HLC, a node id and an 18-byte epoch) reads as absent, so a field of another shape costs the
/// field and never the frame. Lenient because the dialler reads it in `Vectors`, the first answer
/// of every round: failing the frame would fail every round with that peer, and the pull with it
/// (ADR-139: an error inside replication must never wedge it). **Not silent**: a value present
/// and not a position is flagged for the read's caller ([`take_malformed_replay_from`]), which
/// says so once per peer. A stamp that decodes and names another member than the sender is
/// refused where it is used.
fn lenient_stamp<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kimmy_core::Stamp>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| match bson::deserialize_from_bson::<kimmy_core::Stamp>(raw) {
        Ok(stamp) => Some(stamp),
        Err(_) => {
            MALFORMED_REPLAY_FROM.with(|flag| flag.set(true));
            None
        }
    }))
}

thread_local! {
    /// Set by [`lenient_stamp`] when the frame being decoded on this thread carried a
    /// `replay_from` that is not a replay position. The decode and the caller's next line run
    /// in one poll, as [`take_malformed_digest_cut`]'s do.
    static MALFORMED_REPLAY_FROM: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the frame just decoded on this thread carried a malformed `replay_from`; clears
/// the flag.
pub(crate) fn take_malformed_replay_from() -> bool {
    MALFORMED_REPLAY_FROM.with(|flag| flag.replace(false))
}

/// A digest request, read leniently (B3): one that does not decode is none, so a
/// field of another shape costs the field and never the frame.
///
/// **One case is not silent.** A request whose `cut` is present and is not a version
/// vector (a key that is not an origin, such as a node alone) is also none, because
/// failing the frame would end the connection and the count half of the divergence
/// check with it, on every round the requester repeats it (ADR-139: an error inside
/// replication must never wedge it). It is flagged for the read's caller
/// ([`take_malformed_digest_cut`]), which says so once per peer and counts it.
fn lenient_digest_ask<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kimmy_storage::DigestAsk>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| {
        let cut_malformed = matches!(&raw, bson::Bson::Document(ask)
        if ask.get("cut").is_some_and(|cut| {
            bson::deserialize_from_bson::<VersionVector>(cut.clone()).is_err()
        }));
        match bson::deserialize_from_bson(raw) {
            Ok(ask) => Some(ask),
            Err(_) => {
                if cut_malformed {
                    MALFORMED_DIGEST_CUT.with(|flag| flag.set(true));
                }
                None
            }
        }
    }))
}

thread_local! {
    /// Set by [`lenient_digest_ask`] when the frame being decoded on this thread
    /// carried a digest request whose `cut` did not decode. The decode and the
    /// caller's next line run in one poll, as `facts::take_undecodable`'s do.
    static MALFORMED_DIGEST_CUT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether the frame just decoded on this thread carried a digest request with a
/// malformed `cut`; clears the flag.
pub(crate) fn take_malformed_digest_cut() -> bool {
    MALFORMED_DIGEST_CUT.with(|flag| flag.replace(false))
}

/// A digest answer, read leniently, as the request is.
fn lenient_digest_reply<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kimmy_storage::DigestReply>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson(raw).ok()))
}

/// A definition request, read leniently (B3 half 2), as the digest's is.
fn lenient_definition_ask<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kimmy_storage::DefinitionAsk>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson(raw).ok()))
}

/// A definition answer, read leniently, as the request is.
fn lenient_definition_reply<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<kimmy_storage::DefinitionReply>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson(raw).ok()))
}

/// A register divergence request, read leniently so a damaged field costs only
/// the register half and never the frame.
fn lenient_register_ask<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RegisterAsk>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson(raw).ok()))
}

/// A register divergence reply, read leniently, as the request is.
fn lenient_register_reply<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RegisterReply>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson(raw).ok()))
}

/// An echo, read leniently: one that does not decode is none, which reads as a
/// peer that does not echo.
fn lenient_echo<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Echo>, D::Error> {
    let raw = Option::<bson::Bson>::deserialize(deserializer)?;
    Ok(raw.and_then(|raw| bson::deserialize_from_bson::<Echo>(raw).ok()))
}

/// Why a replay page could not be applied yet, and is not a failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReplayStall {
    /// A page named a collection this member does not hold yet.
    UnknownCollection,
    /// A page named a collection whose drop this member is still purging.
    PurgePending,
    /// A page carried an entry of a `field` collection whose clock is past this member's
    /// `max_clock_skew_secs` (U1): the page applies once the entry is due.
    ClockRefused,
    /// A page carried an entry that stands behind an event this member holds parked (ADR-148, amended): the ordinary pull brings
    /// the event and what follows it in position.
    ParkedEvent,
}

/// Where a member stands with its mistaken-restore guard (D13 containment, ADR-274).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Standing {
    /// Its guard has passed, or it has none to pass.
    Open,
    /// Its guard has not passed: it has not joined, and nothing is to be recorded of it.
    Undecided,
}

/// What a member says of itself where a restore asks before it joins (ADR-274): in the `Welcome`
/// to a probe, in the `Welcome` of a member that is undecided, whoever dialled it, and in the
/// report a dialler hands an undecided member back.
///
/// Addresses are `ip:port` text: BSON's serializer and deserializer need not agree on the form a
/// socket address takes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuardAnswer {
    /// A random value of sixteen bytes, made once by each process: how a member knows its own
    /// answers.
    pub token: Vec<u8>,
    pub standing: Standing,
    /// How long it has been a member, from when it began to gossip: 0 before that.
    pub membership_age_ms: u64,
    /// It founded its store and has completed no handshake.
    pub founded_unmet: bool,
    /// Where its member list has the node id of the member it is answering.
    pub listings: Vec<String>,
    /// Its member list.
    pub members: Vec<(String, NodeId)>,
    /// Where it tells others it listens, once it gossips: how a report, which comes over a
    /// connection its sender dialled, says where to find the sender.
    #[serde(default)]
    pub address: Option<String>,
}

/// What one side says to the other.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Message {
    /// Opens a connection: who I am, the cluster protocol I speak, and a
    /// challenge for you to answer. `protocol` is absent from a 0.52 build's
    /// frame, which reads as `None` and is refused ([`PROTOCOL`]).
    Hello {
        node: NodeId,
        nonce: Vec<u8>,
        #[serde(default)]
        protocol: Option<u32>,
        /// The dialler's own epoch (D13 containment, ADR-274). Believed only after the dialler's
        /// proof verifies. Absent from a build before containment, which is refused by name unless
        /// the `Hello` is a probe.
        #[serde(default)]
        epoch: Option<kimmy_core::Epoch>,
        /// The mistaken-restore guard's probe: answered with a `Welcome` and nothing else follows
        /// it. Carries no epoch, and the probed side records nothing and acts on nothing.
        #[serde(default)]
        probe: bool,
        /// The dialler's storage schema ([`SCHEMA`]), refused when it is not this member's.
        #[serde(default)]
        schema: Option<u8>,
    },
    /// Answers the challenge, and issues one of my own.
    Welcome {
        node: NodeId,
        nonce: Vec<u8>,
        proof: Vec<u8>,
        #[serde(default)]
        protocol: Option<u32>,
        /// The responder's own epoch, believed by the dialler only after this `Welcome`'s proof
        /// verifies.
        #[serde(default)]
        epoch: Option<kimmy_core::Epoch>,
        /// The responder's answer for a restore's guard (ADR-274): to a probe, and to any
        /// dialler while the responder is undecided.
        #[serde(default)]
        guard: Option<Box<GuardAnswer>>,
        /// The responder's storage schema ([`SCHEMA`]), refused when it is not the dialler's.
        #[serde(default)]
        schema: Option<u8>,
    },
    /// Answers the responder's challenge. The handshake is complete after this.
    Confirm { proof: Vec<u8> },
    /// The dialler's own answer, sent after its `Confirm` to a responder whose `Welcome` said it
    /// is undecided (ADR-274): a member whose seeds name nobody gets an answer this way. Read only
    /// once the dialler's proof has verified, and nothing follows it.
    GuardReport { answer: Box<GuardAnswer> },
    /// The tell (D13 containment, ADR-274): `epoch` is a newer epoch of `node` than the epoch the
    /// receiver holds, and the receiver halts. Sent once the handshake is complete: by the
    /// responder after the dialler's `Confirm` verifies, and by the dialler after it has sent its
    /// own `Confirm`. Acted on only from a peer whose proof verified.
    Superseded { node: NodeId, epoch: kimmy_core::Epoch },
    /// "What do you hold, and what have you processed?"
    ///
    /// A struct variant rather than a unit variant: BSON has no
    /// representation for a bare value at the top level, and a unit variant
    /// serializes to a string. Every message on this wire must be a document.
    ///
    /// Answered as [`Message::Vectors`]: the receiver's witnessed vector beside
    /// its servable one (ADR-146). The count half of the divergence check gates
    /// on what the peer has *processed*, which its servable vector understates
    /// for ever after an entry it processed without appending.
    AskVersions {
        /// The requester's own block (ADR-201), so a member that is only ever
        /// contacted and never contacts still hands it over. Absent when this
        /// member has nothing to say, and read leniently: a block that does not
        /// decode reads as unknown.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::facts::lenient"
        )]
        facts: Option<std::sync::Arc<crate::facts::Facts>>,
        /// The generation of the requester's own block (ADR-213), so the server
        /// can order blocks from one process. Optional and lenient.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_generation"
        )]
        facts_gen: Option<u64>,
        /// The server's block as the requester **holds it now** (ADR-213): the
        /// confirmation of the server's yield, on the serve path.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_echo"
        )]
        echo: Option<Echo>,
    },
    /// The answer to an `AskVersions`: what the receiver can serve, and what it
    /// has processed (ADR-146). `servable` is what a version vector of the
    /// oplog carries; `witnessed` is what [`Message::Witnessed`] carries. One
    /// frame rather than two requests, because every sync round asks the first
    /// question and a checked contact needs the second.
    Vectors {
        servable: VersionVector,
        witnessed: VersionVector,
        /// The answerer's own block (ADR-201), read as `AskVersions::facts` is.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::facts::lenient"
        )]
        facts: Option<std::sync::Arc<crate::facts::Facts>>,
        /// The generation of the answerer's block in this reply (ADR-213).
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_generation"
        )]
        facts_gen: Option<u64>,
        /// The requester's block as the server **holds it after recording** the
        /// request's (ADR-213): the confirmation of the requester's yield, on the
        /// sync path. A reply's `facts_gen` confirms nothing.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_echo"
        )]
        echo: Option<Echo>,
        /// This member's replay of its own origin is armed and the requester has
        /// not answered it: the position the replay asks after, a stamp of this
        /// member's (its floor `H` as `(H, node, the largest epoch)`, or the last
        /// entry it read), so the requester serves it on this connection
        /// (ADR-212's addendum). Absent when there is nothing to ask.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_stamp"
        )]
        replay_from: Option<kimmy_core::Stamp>,
        /// The newest epoch of each node the answerer has recorded (D13 containment, ADR-274): the
        /// relayed rows. At most 1,024, and each is bounded on receipt before it is recorded or
        /// acted on. A relay never replaces the answerer's own table: a host learns it is
        /// superseded from the peer's table at the handshake, and this only teaches a member that
        /// never met the host.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        newest_epochs: Vec<(NodeId, kimmy_core::Epoch)>,
    },
    /// "Send me everything at or after this point."
    ///
    /// `held` is the requester's witnessed vector — the one `from` was derived
    /// from — so the sender can judge the horizon per origin rather than by
    /// the single threshold: a requester below the coarse horizon is served
    /// when nothing it lacks has been collected, and told `BeyondHorizon`
    /// only when something has (ADR-097). `None` when the requester asks for
    /// the replay of its own origin, which is judged by `from` alone.
    AskEntries {
        from: Hlc,
        limit: usize,
        held: Option<VersionVector>,
        /// Spans of history the requester holds as state at or below `held`,
        /// which the skip would otherwise never serve it again (ADR-172):
        /// the sender serves the entries inside them as well. Written on
        /// every request, empty when there are none.
        marked: Vec<kimmy_storage::MarkedRange>,
        /// The requester can take a partial window (ADR-194): the sender may
        /// end its walk at a budget, however few entries it has kept, and say
        /// where in `Entries::passed_through`.
        partial: bool,
    },
    /// The answer, in stamp order, and where the window it came from ended.
    ///
    /// `scanned_to` is the last stamp the sender's scan examined — an entry it
    /// withheld as readily as one it shipped — and `exhausted` says it stopped
    /// there because the oplog ended rather than because the batch filled.
    /// Together they are the receiver's coverage rule
    /// (`kimmy_storage::sync::coverage_up_to`).
    ///
    /// **The sender reports the window's end; the receiver never infers it.**
    /// It used to be deduced from the batch's length, on the reasoning that a
    /// batch shorter than the limit had to be the sender's whole tail. That
    /// held only while nothing shortened a batch for another reason, and a
    /// withheld `UniqueViolation` (ADR-029) inside a window truncated at the
    /// limit does exactly that — the receiver then witnesses every entry past
    /// the window without ever being sent it, and nothing re-serves them
    /// (ADR-126, ADR-127). Stating the fact costs one stamp and one bool per
    /// batch and cannot be reopened by whatever the next filter is.
    ///
    /// `passed_through` is the full stamp of the last row the sender
    /// examined, when its budget ended the window rather than the batch or
    /// the oplog (ADR-194): only in answer to an `AskEntries` that set
    /// `partial`, with `scanned_to` its timestamp and `exhausted` false, and
    /// the window then covers everything through it, however few entries it
    /// carries. `None` when the batch or the oplog ended the window.
    Entries {
        entries: Vec<OplogEntry>,
        scanned_to: Hlc,
        exhausted: bool,
        passed_through: Option<kimmy_core::Stamp>,
    },
    /// "That many entries will not fit in a frame; ask for this many."
    ///
    /// [`MAX_BATCH`] bounds a response by entry count and [`MAX_FRAME`] bounds it
    /// by bytes, so entries averaging over 64 KiB make a full batch too large to
    /// send. Answering with the count that *does* fit lets the requester retry once
    /// rather than probing.
    ///
    /// **The sender must not simply serve fewer entries.** The entries it drops
    /// would sit inside a window it reported having scanned past, so the
    /// receiver would witness them without ever seeing them — the silent gap
    /// ADR-082, ADR-127 and `BeyondHorizon` all exist to prevent. Asking again
    /// for `fits` re-reads the window at the smaller limit, so the end it
    /// reports matches the entries it sends. `Engine::apply_peer_batch` clamps
    /// a non-exhausted window to its last delivered stamp, so a sender that
    /// ignores this loses the claim rather than the receiver's data — but the
    /// batch it trimmed is still short of what it said, so ask again instead.
    ///
    /// `fits` is zero when one entry alone exceeds the frame, which no limit can
    /// carry; the requester reports that rather than probing forever.
    ///
    /// With `snapshot_since`, a snapshot of the whole database stands in for the entries
    /// that the requester lacks (ADR-311): it is not behind history, and the oldest write
    /// that it can lack is at that stamp. A release that does not know the field reads
    /// what it reads without it, that there is nothing for it yet.
    BatchTooLarge {
        fits: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        snapshot_since: Option<Hlc>,
    },
    /// "I have collected the history you asked for; ask for a snapshot."
    ///
    /// Sent instead of `Entries` when the requester is below the sender's
    /// retention horizon. Serving it entries anyway would hand it a silent gap:
    /// it would apply what still exists, advance its version vector, and never
    /// learn what it missed.
    ///
    /// "Below the horizon" is judged per origin when the requester sent its
    /// vector (`AskEntries::held`), and by the threshold alone when it did
    /// not. The difference is a requester that trails one origin by a long
    /// silence and one entry: by the threshold it is beyond the horizon and
    /// pulls a snapshot; per origin, nothing it lacks was collected and it is
    /// served the entry (ADR-097).
    BeyondHorizon {},
    /// A page of the entries the requester holds of the **answerer's own origin**
    /// after `from`, sent on a connection whose `Vectors` asked for them
    /// (`replay_from`). `from` and `scanned_to` are stamps of the answerer's, compared
    /// in stamp order, since two epochs of one node can hold one HLC. `exhausted`
    /// says the sender holds nothing more after this page; `horizon` says it has
    /// collected the oplog below `from` and cannot say. Only ever sent to a peer
    /// that asked.
    ReplayEntries {
        from: kimmy_core::Stamp,
        entries: Vec<OplogEntry>,
        exhausted: bool,
        horizon: bool,
        /// How far the sender's walk got, as a stamp of the answerer's node (its walk's
        /// HLC with the largest epoch, or the last entry). It is at least the last
        /// entry's stamp (a page that says less, or names another node, is refused); a
        /// value below `from` is read as `from`. On an empty page that is not the end,
        /// the requester moves its cursor here, as `Entries::scanned_to` moves a pull's.
        /// A walk the sender's budget cut short before it reached the requester's
        /// entries therefore still makes progress at every contact.
        scanned_to: kimmy_core::Stamp,
    },
    /// The answer to [`Message::ReplayEntries`]: where the replay stands now.
    /// `next_from` is the position it asks from next; `done` that the sender has
    /// answered it completely; `stalled` that a page named something this member
    /// must first receive by the ordinary pull, so the replay stops for this
    /// contact and goes on at the next, with nothing answered.
    ReplayAck {
        /// A stamp of the acking member's own node; another node's ends the contact.
        next_from: kimmy_core::Stamp,
        done: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stalled: Option<ReplayStall>,
    },
    /// "Send me current state instead of history."
    ///
    /// `collection` scopes the snapshot to one collection (ADR-152): a
    /// repair is planned for one (ADR-148), and the whole database was what
    /// it pulled. `None` is the whole-database snapshot a member below the
    /// sender's retention horizon needs. `after` is where to resume — the
    /// requester carries it between rounds, so a snapshot that does not fit
    /// one round goes on from its last page rather than page one.
    ///
    AskSnapshot { after: Option<SnapshotCursor>, collection: Option<CollectionId> },
    /// One page of it.
    Snapshot(Box<SnapshotPage>),
    /// "Which collections do you hold, and — for one of them — how many
    /// documents?"
    ///
    /// Sent only when the requester's own round found nothing left to pull
    /// (ADR-133): that belief rests on the version vector `AskVersions`
    /// already answered, and a truncated sync window is exactly what can
    /// make the belief false without anything on the anti-entropy path able
    /// to see it. `probe` names the one collection this round wants a live
    /// document count for — rotated by the caller so no round pays for more
    /// than one collection's scan — and is `None` when the requester holds
    /// none at all.
    ///
    /// `digest` (B3) asks the cut digest as well: the cut, and the keys the
    /// requester excludes. Read leniently: a field of another shape costs the
    /// field and never the frame. Absent when the requester has nothing to ask.
    AskDivergence {
        probe: Option<CollectionId>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_digest_ask"
        )]
        digest: Option<kimmy_storage::DigestAsk>,
        /// The definition digest (B3 half 2) asked as well: the same cut the
        /// digest carries, and the collections whose per-index detail the
        /// requester wants. Absent when there is nothing to ask, and read
        /// leniently as `digest` is.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_definition_ask"
        )]
        definitions: Option<kimmy_storage::DefinitionAsk>,
        /// The register divergence probe: cut, drop bound, per-database fact
        /// hashes, and bounded pending-record facts. Absent when there is
        /// nothing to ask, and read leniently as `digest` and `definitions` are.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_register_ask"
        )]
        register: Option<RegisterAsk>,
    },
    /// The answer: every collection id this node currently holds, across
    /// every database, and the live document count of `probe` if this node
    /// holds it too.
    ///
    /// `collections` costs a metadata scan, not a document read — the same
    /// bound `Engine::all_collection_ids` states. `probe_count` is the one
    /// piece of this exchange that reads documents, and it reads exactly one
    /// collection's worth.
    ///
    /// `incarnations` is the `created` stamp of each of those collections,
    /// which is what lets the requester tell a collection it dropped and this
    /// node has not heard about yet from one recreated since: a name dropped
    /// and created again derives the same id, so `collections` alone cannot.
    /// A `Vec` on the wire like `collections`, made a map at the boundary.
    Divergence {
        collections: Vec<CollectionId>,
        probe_count: Option<u64>,
        incarnations: Vec<(CollectionId, Hlc)>,
        /// The cut digest of every collection quiet at the requester's cut,
        /// and of the one busy collection it named (B3). `None` when the
        /// answerer gave none, which a requester counts as unanswered and never
        /// compares.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_digest_reply"
        )]
        digests: Option<kimmy_storage::DigestReply>,
        /// The peer was already answering a digest probe and answered this one
        /// without digests: distinct from `None`, which is an answer that gave
        /// none.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        digest_busy: bool,
        /// The definition digests (B3 half 2): **present iff the request carried
        /// `definitions`** (possibly with no entries), absent otherwise, so an
        /// empty answer is never read as no answer.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_definition_reply"
        )]
        definitions: Option<kimmy_storage::DefinitionReply>,
        /// The register divergence reply: present when the request carried
        /// `register`, absent otherwise, and read leniently.
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "lenient_register_reply"
        )]
        register: Option<RegisterReply>,
    },
    /// "What have you processed?"
    ///
    /// The receiver's *witnessed* vector — what it has processed per origin,
    /// appended or not — where `AskVersions` answers with what a node can
    /// *serve*. The one caller is a push (ADR-143): the pusher derives the
    /// window the member lacks from this exactly as the member would derive
    /// it for itself, so a push never carries an entry out of order. A sync
    /// round asks the same question through `AskVersions`
    /// (ADR-146), on the frame it already spends.
    AskWitnessed {},
    /// The answer.
    Witnessed(VersionVector),
    /// "Here is the window you would have pulled from me; apply it now and
    /// tell me what became of it."
    ///
    /// The one message in this protocol that moves entries *toward* a peer
    /// rather than pulling them, and it exists for exactly one caller: a
    /// schema change confirming itself on every live member before its
    /// request answers (ADR-140). **A push is a pull the sender starts**
    /// (ADR-143): `entries`, `scanned_to` and `exhausted` are what
    /// `AskEntries` would have answered had the receiver asked from its own
    /// witnessed position, and `versions` is what `AskVersions` would have
    /// answered first — so the receiver accounts for the window through the
    /// same coverage rule a pulled one goes through, and its witnessed
    /// vector is raised only over entries it was sent. Pushing a lone entry
    /// through `apply_batch`, as this message first did, raised the vector
    /// past every earlier entry from the same origin the receiver had not
    /// yet pulled, and nothing re-served them: a member could be handed an
    /// index for a collection it was never sent.
    Push { entries: Vec<OplogEntry>, scanned_to: Hlc, exhausted: bool, versions: VersionVector },
    /// What the pushed window became on the receiver: the fields of its
    /// `SyncOutcome` a pusher can act on. `ddl_declined` is a drop the
    /// receiver turned away as older than the index it holds (ADR-141).
    Pushed {
        applied: usize,
        /// Schema changes the receiver applied, not counting those whose
        /// entry it already held as sent: those are `ddl_held`.
        ddl: usize,
        /// Schema changes the window carried that the receiver already held,
        /// entry and all, and so did not apply again or append.
        ddl_held: usize,
        ddl_refused: usize,
        unknown_collection: usize,
        ddl_declined: usize,
        /// Entries the receiver left for its next pull rather than
        /// witnessing (ADR-148).
        deferred: usize,
        /// Batches the receiver stopped at a creation that waits for its drop
        /// purger (ADR-189).
        purge_pending: usize,
        /// Batches the receiver stopped at an entry or state of a `field` collection whose clock
        /// is past its `max_clock_skew_secs` (U1): refused until due, not taken, with everything
        /// stamped after it left. `stopped_at` names the entry. Not a refusal of the change: the
        /// pusher's confirmation waits for it, and never counts it confirmed or refused.
        clock_refused: usize,
        /// With `clock_refused`: how many milliseconds past the allowed skew, on the receiver's clock,
        /// the entry the batch stopped at is, which is how long until it is due. 0 when the batch did
        /// not stop at a clock refusal. A pusher cannot compute it, because the receiver's clock is
        /// the one that is behind: it is what lets a member say how long its own stamps will be
        /// refused (U1).
        clock_due_in_ms: u64,
        /// The entries in the window the receiver refused or declined, by
        /// stamp (ADR-191): what lets a pusher whose window carried several
        /// changes say which of them a member could not take.
        refused: Vec<kimmy_core::Stamp>,
        /// The entry the batch stopped at, for an unknown collection
        /// (ADR-148) or a creation waiting for the drop purger (ADR-189): it
        /// and everything after it in the window were not taken. `None` when
        /// the batch did not stop.
        stopped_at: Option<kimmy_core::Stamp>,
    },
    /// Best-effort wake-up hint: `origin` committed new oplog entries up to `hlc`.
    ///
    /// Carries no payload — only a hint for the receiver to wake its pull loop early if `hlc`
    /// is ahead of what it has already witnessed for `origin`. Periodic pull anti-entropy
    /// remains the sole correctness mechanism: a dropped, delayed, reordered, or coalesced
    /// `Notify` never loses writes or stalls convergence.
    Notify { origin: NodeId, hlc: Hlc },
    /// Something went wrong; the sender is closing.
    Fault(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("malformed frame: {0}")]
    Malformed(String),
    /// A bounded wait ran out: the handshake, a push, or a whole sync round.
    ///
    /// Separate from [`Self::Malformed`] because the two send an operator to
    /// opposite places. A malformed frame is a WIRE problem — a version skew,
    /// a capability neither side negotiated, a corrupted or truncated frame —
    /// and the things to look at are peer builds and the negotiation. A
    /// timeout says the peer did not answer in time, which is load, a stalled
    /// disk, a saturated link or a peer that is wedged, and none of that is
    /// visible in a frame. Reporting one as the other sends whoever is
    /// holding the pager to read protocol code for a problem that is not
    /// there.
    #[error("{0} timed out")]
    TimedOut(String),
    /// The serving side waited for a connection's next request and none came: not a
    /// wait that ran out in the middle of an exchange, so it has its own variant
    /// and its own label (a dialler behind a long local apply is expected to land
    /// here, and an alert on timeouts must not fire for it).
    #[error("an idle connection timed out")]
    Idle,
    #[error("frame of {size} bytes exceeds the {MAX_FRAME} byte limit")]
    TooLarge { size: usize },
    #[error("peer failed authentication")]
    Unauthenticated,
    #[error("peer reported: {0}")]
    Fault(String),
    /// The peer is up and holds what this member lacks, but has nothing it can give it now. It is asked again before long
    /// ([`crate::health::NOT_YET`]).
    #[error("nothing for this member yet: {0}")]
    NotYet(String),
    #[error("peer closed the connection")]
    Closed,
    /// This node's own storage failed while answering the peer: a read to
    /// serve it, or a write applying a window it pushed. Separate from
    /// [`Self::Malformed`] because a full disk is not a wire problem, and
    /// sending whoever reads the log to the peer's frames for it wastes
    /// their time.
    #[error("local storage: {0}")]
    Local(String),
    /// This node has closed its storage to writes at the end of a shutdown
    /// (ADR-192), so a pushed window was not applied. Not a failure: the
    /// window stays the pusher's, and anti-entropy carries it to this node
    /// once it runs again.
    #[error("this node is shutting down: {0}")]
    Stopping(String),
    /// An apply stopped at an entry or state of a `field` collection whose clock is not yet within
    /// this member's `max_clock_skew_secs` (U1). Neither the peer's failure (it sent what it holds)
    /// nor this node's (its storage is fine): the entry applies once it is due, and the window or
    /// page is asked for again on the next tick. The designed paths turn the refusal into an
    /// outcome (`SyncOutcome::clock_refused`, `SnapshotApplied::clock_refused`) before it can get
    /// here; this is the answer if one surfaces as an error anyway, so that it is never counted as
    /// a malformed frame and never backs the peer off.
    #[error("stopped at an entry that is not due yet: {0}")]
    ClockStop(String),
    /// The peer at the far end of the connection is this node itself (the
    /// handshake named this node's own id): a seed that names it by an address
    /// it does not bind, a wildcard bind reached by a loopback address. No round
    /// is run with it (ADR-202): what it reads is this node's own state, which
    /// says nothing about the cluster.
    #[error("the peer is this node itself")]
    SelfContact,
    /// The peer was the mistaken-restore guard's probe (D13 containment, ADR-274): it was answered
    /// with a `Welcome` and nothing follows it. Not a failure of anyone.
    #[error("the peer was a probe")]
    Probed,
    /// One of the two ends of a connection is undecided: its mistaken-restore guard has not passed
    /// (D13 containment, ADR-274). The handshake ends after the proofs, with nothing recorded of
    /// either end and no round run. Not a failure of anyone: no backoff, nothing counted.
    #[error("a member whose mistaken-restore guard has not passed: no round runs with it")]
    Undecided,
    /// A contact ended because one of the two hosts is superseded (D13 containment, ADR-274): this
    /// host was told, or found, that a newer epoch of its node exists and halted, or the peer is on
    /// an epoch older than the newest this member knows of its node and was told so. No round runs
    /// with it (the model row's finding 3). Not a failure of anyone: no backoff, nothing counted.
    #[error("a host of an older epoch of its node: the contact ends")]
    Superseded,
    /// The peer's handshake named a cluster protocol other than this build's
    /// (or none). The text names both; it is also what the refuser sent the
    /// peer as a [`Message::Fault`].
    #[error("release mismatch: {0}")]
    Release(String),
}

/// Write one length-prefixed frame.
pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    message: &Message,
) -> Result<(), ProtocolError> {
    let body = bson::serialize_to_vec(message)
        .map_err(|e| ProtocolError::Malformed(format!("encoding: {e}")))?;
    if body.len() > MAX_FRAME {
        return Err(ProtocolError::TooLarge { size: body.len() });
    }

    const COALESCE_FRAME_LIMIT: usize = 16 * 1024;
    if body.len() <= COALESCE_FRAME_LIMIT {
        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(&body);
        writer.write_all(&frame).await?;
    } else {
        writer.write_all(&(body.len() as u32).to_be_bytes()).await?;
        writer.write_all(&body).await?;
    }
    writer.flush().await?;
    Ok(())
}

/// Read one length-prefixed frame.
pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Message, ProtocolError> {
    decode(&read_body(reader).await?)
}

/// [`read_frame`], bounded: the first byte has `waits.idle`, and a frame that
/// has begun must go on arriving, a read at a time, within `waits.stall`. A wait
/// that runs out at the first byte is [`ProtocolError::Idle`]; one inside a frame
/// is [`ProtocolError::TimedOut`].
pub(crate) async fn read_frame_within<R: AsyncRead + Unpin>(
    reader: &mut R,
    waits: FrameWaits,
) -> Result<Message, ProtocolError> {
    decode(&read_body_within(reader, Some(waits)).await?)
}

/// [`read_frame`], whether this frame carried a `facts` block that did not
/// decode (ADR-201), and the **decode sequence** taken as it decoded (ADR-213).
/// The flag is cleared and taken with **no await between**, right around the
/// decode, so another task decoding on the same thread while this one waited for
/// its bytes cannot set it: it names this frame's peer or none. The sequence
/// travels with the block to wherever it is recorded, however late.
pub(crate) async fn read_frame_noting_facts<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<(Message, bool, u64), ProtocolError> {
    let body = read_body(reader).await?;
    crate::facts::take_undecodable();
    take_malformed_replay_from();
    let message = decode(&body)?;
    let seq = crate::facts::next_decoded_seq();
    Ok((message, crate::facts::take_undecodable(), seq))
}

fn decode(body: &[u8]) -> Result<Message, ProtocolError> {
    bson::deserialize_from_slice(body)
        .map_err(|e| ProtocolError::Malformed(format!("decoding: {e}")))
}

/// How long to wait on a frame: for its first byte, which is the connection being
/// idle between two requests, and then for each read that follows within it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FrameWaits {
    pub(crate) idle: std::time::Duration,
    pub(crate) stall: std::time::Duration,
}

/// `read`, bounded by `wait` if there is one.
async fn read_within<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut [u8],
    wait: Option<(std::time::Duration, bool)>,
) -> Result<usize, ProtocolError> {
    match wait {
        None => Ok(reader.read(buf).await?),
        Some((limit, idle)) => match tokio::time::timeout(limit, reader.read(buf)).await {
            Ok(read) => Ok(read?),
            Err(_) if idle => Err(ProtocolError::Idle),
            Err(_) => Err(ProtocolError::TimedOut("a frame in progress".into())),
        },
    }
}

/// [`read_frame_noting_facts`], bounded: the serving side's wait for the next
/// request. The first byte has `waits.idle`, and a frame that has begun must go on
/// arriving, a read at a time, within `waits.stall`.
pub(crate) async fn read_frame_noting_facts_within<R: AsyncRead + Unpin>(
    reader: &mut R,
    waits: FrameWaits,
) -> Result<(Message, bool, u64), ProtocolError> {
    let body = read_body_within(reader, Some(waits)).await?;
    crate::facts::take_undecodable();
    take_malformed_digest_cut();
    let message = decode(&body)?;
    let seq = crate::facts::next_decoded_seq();
    Ok((message, crate::facts::take_undecodable(), seq))
}

/// The bytes of one length-prefixed frame.
async fn read_body<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Vec<u8>, ProtocolError> {
    read_body_within(reader, None).await
}

#[cfg(test)]
pub(crate) async fn read_body_for_test<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<Vec<u8>, ProtocolError> {
    read_body(reader).await
}

/// How much of a frame's body is made room for at a time. The length is the
/// sender's claim, up to [`MAX_FRAME`], and a connection that says 64 MiB and sends
/// nothing must not hold 64 MiB: room is made for what has arrived, and this much
/// more.
const BODY_CHUNK: usize = 1024 * 1024;

async fn read_body_within<R: AsyncRead + Unpin>(
    reader: &mut R,
    waits: Option<FrameWaits>,
) -> Result<Vec<u8>, ProtocolError> {
    // Closed only at a frame boundary, before the first byte of a prefix. A
    // connection that ends inside the prefix ended mid-frame, which is an
    // I/O failure like one that ends inside the body.
    //
    // At the boundary, TLS's end without `close_notify` is a close too:
    // rustls reports it as `UnexpectedEof` rather than as the end, but every
    // exchange before it was whole, since frames carry their own length, so
    // nothing was cut short. It is how a peer before 0.41 ended every round,
    // and how any peer's connection ends when its process goes.
    let mut len = [0u8; 4];
    let mut got = 0;
    while got < len.len() {
        let wait = waits.map(|w| if got == 0 { (w.idle, true) } else { (w.stall, false) });
        let read = match read_within(reader, &mut len[got..], wait).await {
            Err(ProtocolError::Io(e)) if got == 0 && e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(ProtocolError::Closed);
            }
            read => read?,
        };
        match read {
            0 if got == 0 => return Err(ProtocolError::Closed),
            0 => {
                return Err(ProtocolError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("the connection closed after {got} of a frame's 4 length bytes"),
                )));
            }
            n => got += n,
        }
    }

    // Checked *before* allocating: the length comes from the network.
    let size = u32::from_be_bytes(len) as usize;
    if size > MAX_FRAME {
        return Err(ProtocolError::TooLarge { size });
    }

    let mut body = Vec::new();
    while body.len() < size {
        let start = body.len();
        body.resize(start + BODY_CHUNK.min(size - start), 0);
        let mut filled = start;
        while filled < body.len() {
            let wait = waits.map(|w| (w.stall, false));
            let read = read_within(reader, &mut body[filled..], wait).await?;
            if read == 0 {
                return Err(ProtocolError::Io(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                )));
            }
            filled += read;
        }
    }
    Ok(body)
}

/// `HMAC-SHA256(secret, nonce || binding)`.
///
/// `binding` is the TLS session's exported keying material ([`crate::tls`]).
/// Including it is what makes a relayed proof useless: a man-in-the-middle runs
/// two TLS sessions, their exporters differ, so a proof captured from one does
/// not validate on the other — and recomputing it needs the secret.
///
/// The two inputs are length-prefixed rather than concatenated. Without that,
/// a nonce of `A` with binding `BC` and a nonce of `AB` with binding `C` hash
/// the same bytes, and an attacker who can influence one could shift the
/// boundary. The same reasoning as the separator in `CollectionId::derive`.
pub fn prove(secret: &str, nonce: &[u8], binding: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(&(nonce.len() as u64).to_be_bytes());
    mac.update(nonce);
    mac.update(&(binding.len() as u64).to_be_bytes());
    mac.update(binding);
    mac.finalize().into_bytes().to_vec()
}

/// Check a proof in constant time.
///
/// A byte-by-byte comparison leaks how much of a forged proof was correct,
/// which is enough to recover the rest one byte at a time.
pub fn proof_is_valid(secret: &str, nonce: &[u8], binding: &[u8], proof: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    let expected = prove(secret, nonce, binding);
    expected.ct_eq(proof).into()
}

/// A fresh nonce.
///
/// Derived from the node id and the clock rather than a CSPRNG: its only job is
/// to be unlikely to repeat, so that a proof captured from one handshake cannot
/// be replayed into the next. It is not a secret and guessing it gains nothing
/// without the key.
pub fn nonce(node: NodeId) -> Vec<u8> {
    let mut out = Vec::with_capacity(24);
    out.extend_from_slice(&node.to_bytes());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    out.extend_from_slice(&now.to_be_bytes());
    out
}

/// Bytes an authentication tag adds to every membership datagram.
pub const TAG_LEN: usize = 32;

/// Tag a membership datagram: `HMAC-SHA256(secret, payload) || payload`.
///
/// SWIM is connectionless by design — which is what makes failure detection
/// cheap — so there is no session to authenticate once, and every datagram
/// carries its own proof. See [ADR-053](../../../docs/decisions.md).
pub fn tag_datagram(secret: &str, payload: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;

    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(payload);

    let mut out = Vec::with_capacity(TAG_LEN + payload.len());
    out.extend_from_slice(&mac.finalize().into_bytes());
    out.extend_from_slice(payload);
    out
}

/// The payload of a datagram whose tag verifies, or `None`.
///
/// Constant-time, for the reason [`proof_is_valid`] gives: a byte-by-byte
/// comparison leaks how much of a forged tag was correct, which is enough to
/// recover the rest one byte at a time.
///
/// This proves the sender holds the cluster secret. It does **not** prevent a
/// captured datagram being replayed — see ADR-053 for why that is out of
/// scope here rather than overlooked.
pub fn untag_datagram<'a>(secret: &str, datagram: &'a [u8]) -> Option<&'a [u8]> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    use subtle::ConstantTimeEq;

    if datagram.len() < TAG_LEN {
        return None;
    }
    let (tag, payload) = datagram.split_at(TAG_LEN);

    let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(secret.as_bytes())
        .expect("HMAC accepts a key of any length");
    mac.update(payload);
    let expected = mac.finalize().into_bytes();

    // As slices: where `subtle` is implemented for the digest's array type, the array's own
    // `ct_eq` is found first and wants another array.
    bool::from(expected.as_slice().ct_eq(tag)).then_some(payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kimmy_core::Epoch;

    fn a_guard_answer(standing: Standing) -> GuardAnswer {
        GuardAnswer {
            token: vec![3; 16],
            standing,
            membership_age_ms: 12_000,
            founded_unmet: true,
            listings: vec!["10.0.0.1:7000".to_string()],
            members: vec![("10.0.0.2:7000".to_string(), NodeId::from_bytes([2; 16]))],
            address: Some("10.0.0.3:7000".to_string()),
        }
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// The handshake names the schema this build keeps, and a peer is refused only when it names
    /// another one or none (a handshake of protocol 5 carried none).
    #[test]
    fn the_schema_fault_names_both_schemas_and_is_none_when_they_agree() {
        assert_eq!(SCHEMA, kimmy_storage::migrate::SCHEMA_VERSION);
        assert_eq!(schema_fault(Some(SCHEMA)), None);
        let older = schema_fault(Some(SCHEMA - 1)).expect("refused");
        assert!(
            older.contains(&format!(
                "keeps storage schema {SCHEMA} (KimmyDB {})",
                kimmy_core::build::SCHEMA_19_RELEASE
            )),
            "{older}"
        );
        assert!(
            older.contains(&format!("the peer keeps storage schema {}", SCHEMA - 1)),
            "{older}"
        );
        assert!(schema_fault(None).expect("refused").contains("the peer names none"));
        let hello = Message::Hello {
            node: NodeId::generate(),
            nonce: vec![1],
            protocol: Some(PROTOCOL),
            epoch: Some(Epoch::from_u64(1)),
            probe: false,
            schema: Some(SCHEMA),
        };
        let mut document = bson::serialize_to_document(&hello).unwrap();
        let fields = document.get_document_mut("Hello").unwrap();
        assert_eq!(fields.get("schema").and_then(bson::Bson::as_i32), Some(i32::from(SCHEMA)));
        fields.remove("schema");
        let read: Message = bson::deserialize_from_document(document).unwrap();
        assert!(
            matches!(read, Message::Hello { schema: None, .. }),
            "a frame without one reads as none: {read:?}"
        );
    }

    /// RFC 4231 test case 2, against the primitive these functions are built
    /// on. A dependency bump that changed what `Hmac<Sha256>` computes would
    /// re-tag every datagram on the wire and invalidate every webhook
    /// signature a receiver has stored — silently, because both sides of a
    /// single-version cluster would agree with each other and with nothing
    /// else. This is the check that does not move when the crates do.
    #[test]
    fn hmac_sha256_matches_rfc_4231() {
        use hmac::{Hmac, KeyInit, Mac};
        use sha2::Sha256;

        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(b"Jefe").expect("any key length");
        mac.update(b"what do ya want for nothing?");
        assert_eq!(
            hex(&mac.finalize().into_bytes()),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    /// The framing, not just the primitive: length prefixes in [`prove`] and
    /// the tag layout in [`tag_datagram`]. Recorded from the implementation
    /// these values were first produced by, so a refactor that reorders an
    /// `update` or drops a prefix is caught even though the HMAC itself is
    /// still correct.
    #[test]
    fn the_wire_tags_are_what_they_have_always_been() {
        assert_eq!(
            hex(&prove("cluster-secret", b"nonce-bytes", b"binding-bytes")),
            "20f4bb5890196f25e48f02fb57c95b75b3c1b20be30e9b67140d30a8443e193c"
        );
        assert_eq!(
            hex(&tag_datagram("cluster-secret", b"payload-bytes")[..TAG_LEN]),
            "8bd9e1ea949555c5dd98a9831e2f79e90717175ac246fb8ce42de1927f6a9796"
        );
    }

    #[test]
    fn a_tagged_datagram_round_trips_under_the_right_secret() {
        let payload = b"a swim probe".as_slice();
        let wire = tag_datagram("shared-secret", payload);

        assert_eq!(wire.len(), TAG_LEN + payload.len());
        assert_eq!(&wire[TAG_LEN..], payload, "the payload rides in clear; only origin is proven");
        assert_eq!(untag_datagram("shared-secret", &wire), Some(payload));
    }

    #[test]
    fn a_datagram_from_the_wrong_secret_is_refused() {
        // The whole point. A node configured with a different secret joined a
        // real cluster's member set, became a webhook ownership candidate, and
        // delivered nothing — found by driving a five-node cluster (ADR-053).
        let wire = tag_datagram("their-secret", b"a swim probe");
        assert_eq!(untag_datagram("our-secret", &wire), None);
    }

    #[test]
    fn a_tampered_payload_is_refused() {
        let mut wire = tag_datagram("shared-secret", b"a swim probe");
        let last = wire.len() - 1;
        wire[last] ^= 0xFF;
        assert_eq!(untag_datagram("shared-secret", &wire), None, "the tag covers the payload");
    }

    #[test]
    fn a_truncated_or_untagged_datagram_is_refused() {
        // An old node sends the bare payload with no tag at all. It must be
        // refused rather than misread as a tag followed by a short body —
        // which is why this is a wire break and a stop-the-cluster upgrade.
        assert_eq!(untag_datagram("shared-secret", b"a swim probe"), None);
        assert_eq!(untag_datagram("shared-secret", b""), None);
        assert_eq!(untag_datagram("shared-secret", &[0u8; TAG_LEN - 1]), None);

        // Exactly a tag and nothing else is a legitimate empty payload.
        let empty = tag_datagram("shared-secret", b"");
        assert_eq!(empty.len(), TAG_LEN);
        assert_eq!(untag_datagram("shared-secret", &empty), Some(b"".as_slice()));
    }

    #[test]
    fn the_tag_is_not_the_handshake_proof() {
        // Two constructions over one secret. If they ever coincided, a
        // datagram captured off the wire would be a usable handshake proof.
        let payload = b"a swim probe".as_slice();
        let tagged = tag_datagram("shared-secret", payload);
        assert_ne!(&tagged[..TAG_LEN], prove("shared-secret", payload, b"").as_slice());
    }

    /// A vector with entries in it.
    ///
    /// An *empty* one round trips under any encoding, so testing with one
    /// proves nothing about whether node ids survive the wire — which they
    /// did not.
    fn populated_vector() -> VersionVector {
        let mut v = VersionVector::new();
        v.observe(kimmy_core::Stamp::new(Hlc::new(42, 3), NodeId::generate(), Epoch::ZERO));
        v
    }

    #[tokio::test]
    async fn frames_round_trip() {
        let messages = [
            Message::AskVersions { facts: None, facts_gen: None, echo: None },
            Message::AskEntries {
                from: Hlc::new(7, 1),
                limit: 10,
                held: None,
                marked: Vec::new(),
                partial: false,
            },
            Message::AskEntries {
                from: Hlc::new(7, 1),
                limit: 10,
                held: Some(populated_vector()),
                marked: Vec::new(),
                partial: false,
            },
            Message::AskEntries {
                from: Hlc::new(7, 1),
                limit: 10,
                held: Some(populated_vector()),
                marked: vec![kimmy_storage::MarkedRange {
                    origin: kimmy_core::Origin::new(NodeId::generate(), kimmy_core::Epoch::ZERO),
                    from: Hlc::new(3, 0),
                    through: Hlc::new(5, 2),
                }],
                partial: false,
            },
            Message::Vectors {
                servable: populated_vector(),
                witnessed: populated_vector(),
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            },
            Message::Entries {
                entries: Vec::new(),
                scanned_to: Hlc::new(11, 2),
                exhausted: false,
                passed_through: None,
            },
            Message::Entries {
                entries: Vec::new(),
                scanned_to: Hlc::ZERO,
                exhausted: true,
                passed_through: None,
            },
            Message::Hello {
                node: NodeId::generate(),
                nonce: vec![1, 2, 3],
                protocol: Some(PROTOCOL),
                schema: Some(crate::protocol::SCHEMA),
                epoch: Some(kimmy_core::Epoch::from_u64(7)),
                probe: false,
            },
            Message::Hello {
                node: NodeId::generate(),
                nonce: vec![1, 2, 3],
                protocol: Some(PROTOCOL),
                schema: Some(crate::protocol::SCHEMA),
                epoch: None,
                probe: true,
            },
            Message::Welcome {
                node: NodeId::generate(),
                nonce: vec![4, 5],
                proof: vec![6],
                protocol: Some(PROTOCOL),
                schema: Some(crate::protocol::SCHEMA),
                epoch: Some(kimmy_core::Epoch::from_u64(8)),
                guard: None,
            },
            Message::Welcome {
                node: NodeId::generate(),
                nonce: vec![4, 5],
                proof: vec![6],
                protocol: Some(PROTOCOL),
                schema: Some(crate::protocol::SCHEMA),
                epoch: None,
                guard: Some(Box::new(a_guard_answer(Standing::Undecided))),
            },
            Message::GuardReport { answer: Box::new(a_guard_answer(Standing::Open)) },
            Message::Superseded { node: NodeId::generate(), epoch: kimmy_core::Epoch::from_u64(9) },
            Message::Confirm { proof: vec![9, 9] },
            Message::AskDivergence {
                probe: Some(CollectionId(42)),
                digest: None,
                definitions: None,
                register: None,
            },
            Message::AskDivergence { probe: None, digest: None, definitions: None, register: None },
            Message::AskSnapshot { after: None, collection: None },
            // The unencodable half of the id space, and a cursor: the shape
            // every scoped repair of such a collection sends.
            Message::AskSnapshot { after: None, collection: Some(CollectionId(u64::MAX)) },
            Message::AskSnapshot {
                after: Some(SnapshotCursor {
                    collection: CollectionId(u64::MAX),
                    after_key: vec![1, 2],
                    until_key: Some(vec![9, 9]),
                    carry: kimmy_storage::Carry::Done,
                }),
                collection: Some(CollectionId(u64::MAX)),
            },
            Message::Divergence {
                collections: vec![CollectionId(1), CollectionId(2)],
                probe_count: Some(7),
                // An incarnation rides beside its id, so the pair has to
                // survive BSON — the unencodable half of the id space
                // included, as the ids themselves already are.
                incarnations: vec![
                    (CollectionId(1), Hlc::new(3, 1)),
                    (CollectionId(u64::MAX), Hlc::new(4, 0)),
                ],
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            },
            Message::Divergence {
                collections: Vec::new(),
                probe_count: None,
                incarnations: Vec::new(),
                digests: None,
                digest_busy: false,
                definitions: None,
                register: None,
            },
            Message::AskWitnessed {},
            Message::Witnessed(populated_vector()),
            Message::Push {
                entries: Vec::new(),
                scanned_to: Hlc::new(11, 2),
                exhausted: false,
                versions: populated_vector(),
            },
            Message::Pushed {
                applied: 1,
                ddl: 2,
                ddl_held: 6,
                ddl_refused: 0,
                unknown_collection: 0,
                ddl_declined: 3,
                deferred: 4,
                purge_pending: 5,
                clock_refused: 1,
                clock_due_in_ms: 12_345,
                refused: vec![kimmy_core::Stamp::new(
                    Hlc::new(3, 1),
                    NodeId::from_bytes([7; 16]),
                    Epoch::ZERO,
                )],
                stopped_at: Some(kimmy_core::Stamp::new(
                    Hlc::new(4, 0),
                    NodeId::from_bytes([8; 16]),
                    Epoch::ZERO,
                )),
            },
            Message::Fault("nope".into()),
        ];

        for message in messages {
            let mut buffer = Vec::new();
            write_frame(&mut buffer, &message).await.unwrap();
            let back = read_frame(&mut buffer.as_slice()).await.unwrap();
            assert_eq!(back, message);
        }
    }

    #[tokio::test]
    async fn several_frames_share_one_stream() {
        // The length prefix is what separates them; without it the second read
        // would consume the tail of the first message.
        let mut buffer = Vec::new();
        write_frame(
            &mut buffer,
            &Message::AskVersions { facts: None, facts_gen: None, echo: None },
        )
        .await
        .unwrap();
        write_frame(
            &mut buffer,
            &Message::AskEntries {
                from: Hlc::ZERO,
                limit: 5,
                held: None,
                marked: Vec::new(),
                partial: false,
            },
        )
        .await
        .unwrap();

        let mut stream = buffer.as_slice();
        assert_eq!(
            read_frame(&mut stream).await.unwrap(),
            Message::AskVersions { facts: None, facts_gen: None, echo: None }
        );
        assert_eq!(
            read_frame(&mut stream).await.unwrap(),
            Message::AskEntries {
                from: Hlc::ZERO,
                limit: 5,
                held: None,
                marked: Vec::new(),
                partial: false
            }
        );
    }

    /// The frame `message` writes, as a document, so a test can take a field out.
    async fn written_document(message: &Message) -> bson::Document {
        let mut written = Vec::new();
        write_frame(&mut written, message).await.unwrap();
        bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap()
    }

    /// `document` as the one frame it makes, for [`read_frame`].
    fn framed(document: &bson::Document) -> Vec<u8> {
        let bytes = bson::serialize_to_vec(document).unwrap();
        let mut buffer = (bytes.len() as u32).to_be_bytes().to_vec();
        buffer.extend_from_slice(&bytes);
        buffer
    }

    /// A field every member writes is required: a frame without it is malformed,
    /// not read as a default. There is no member that does not write them, because
    /// a peer of another release is refused at the handshake.
    #[tokio::test]
    async fn a_frame_without_a_field_every_member_writes_is_malformed() {
        let messages = [
            (
                Message::AskEntries {
                    from: Hlc::new(7, 1),
                    limit: 10,
                    held: Some(populated_vector()),
                    marked: Vec::new(),
                    partial: true,
                },
                "AskEntries",
                vec!["marked", "partial"],
            ),
            (
                Message::Pushed {
                    applied: 1,
                    ddl: 1,
                    ddl_held: 1,
                    ddl_refused: 0,
                    unknown_collection: 0,
                    ddl_declined: 0,
                    deferred: 1,
                    purge_pending: 1,
                    clock_refused: 0,
                    clock_due_in_ms: 0,
                    refused: Vec::new(),
                    stopped_at: None,
                },
                "Pushed",
                vec!["ddl_held", "deferred", "purge_pending", "clock_due_in_ms", "refused"],
            ),
            (
                Message::Divergence {
                    collections: vec![CollectionId(1)],
                    probe_count: Some(7),
                    incarnations: vec![(CollectionId(1), Hlc::new(9, 2))],
                    digests: None,
                    digest_busy: false,
                    definitions: None,
                    register: None,
                },
                "Divergence",
                vec!["incarnations"],
            ),
        ];
        for (message, variant, fields) in messages {
            let whole = written_document(&message).await;
            assert_eq!(read_frame(&mut framed(&whole).as_slice()).await.unwrap(), message);
            for field in fields {
                let mut without = whole.clone();
                let removed = without.get_document_mut(variant).unwrap().remove(field);
                assert!(removed.is_some(), "{variant} writes {field}: {whole}");
                let read = read_frame(&mut framed(&without).as_slice()).await;
                assert!(
                    matches!(read, Err(ProtocolError::Malformed(_))),
                    "{variant} without {field} must be malformed: {read:?}"
                );
            }
        }
    }

    /// The shapes this build writes for the fields above.
    #[tokio::test]
    async fn the_required_fields_are_written_in_their_wire_shape() {
        let asked = Message::AskVersions { facts: None, facts_gen: None, echo: None };
        assert_eq!(written_document(&asked).await, bson::doc! { "AskVersions": {} });
        let answered = Message::Divergence {
            collections: vec![CollectionId(1)],
            probe_count: Some(7),
            incarnations: vec![(CollectionId(1), Hlc::new(9, 2))],
            digests: None,
            digest_busy: false,
            definitions: None,
            register: None,
        };
        assert_eq!(
            written_document(&answered).await,
            bson::doc! { "Divergence": {
                "collections": [1i64],
                "probe_count": 7i64,
                "incarnations": [[1i64, { "wall_ms": 9i64, "counter": 2i32 }]],
            } }
        );
    }

    /// The wire shape of the `Pushed` reply's clock fields (cluster protocol 4): the number of batches stopped at a clock
    /// refusal and how long, on the receiver's clock, until the entry it stopped at is due, in milliseconds.
    #[tokio::test]
    async fn the_pushed_reply_writes_how_long_until_a_clock_refused_entry_is_due() {
        let stopped_at =
            kimmy_core::Stamp::new(Hlc::new(4, 0), NodeId::from_bytes([8; 16]), Epoch::ZERO);
        let pushed = Message::Pushed {
            applied: 0,
            ddl: 0,
            ddl_held: 0,
            ddl_refused: 0,
            unknown_collection: 0,
            ddl_declined: 0,
            deferred: 0,
            purge_pending: 0,
            clock_refused: 1,
            clock_due_in_ms: 86_400_000,
            refused: Vec::new(),
            stopped_at: Some(stopped_at),
        };
        let written = written_document(&pushed).await;
        let body = written.get_document("Pushed").expect("a Pushed frame");
        assert_eq!(body.get_i64("clock_refused").unwrap(), 1);
        assert_eq!(body.get_i64("clock_due_in_ms").unwrap(), 86_400_000, "{body:?}");
        let stream = framed(&written);
        assert_eq!(read_frame(&mut stream.as_slice()).await.unwrap(), pushed, "it round-trips");
    }

    /// Another task decoding an undecodable block on the same thread while this
    /// one waits for its bytes must not make this frame look undecodable: the
    /// flag belongs to the frame that was decoded, with no await between clearing
    /// and taking it.
    #[tokio::test]
    async fn a_frame_is_not_blamed_for_a_block_another_task_could_not_decode() {
        use tokio::io::AsyncWriteExt;
        let frame = |body: bson::Document| {
            let mut buffer = Vec::new();
            let bytes = bson::serialize_to_vec(&body).unwrap();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        let good = frame(bson::doc! {
            "Vectors": { "servable": {}, "witnessed": {}, "facts": { "catching_up": true } }
        });
        let bad = frame(bson::doc! {
            "Vectors": { "servable": {}, "witnessed": {}, "facts": { "ttl": "not a list" } }
        });

        let (mut waiting_end, mut waiting_writer) = tokio::io::duplex(4096);
        // The first task reads and has nothing yet: it is parked on its bytes.
        let waiting = tokio::spawn(async move {
            read_frame_noting_facts(&mut waiting_end).await.map(|(_, flagged, _)| flagged)
        });
        tokio::task::yield_now().await;

        // Meanwhile a second connection, on this thread, decodes a bad block.
        let (mut other_end, mut other_writer) = tokio::io::duplex(4096);
        other_writer.write_all(&bad).await.unwrap();
        // A read site that does not look at the flag, as most do.
        let other = read_frame(&mut other_end).await.unwrap();
        assert!(matches!(other, Message::Vectors { facts: None, .. }), "the block was dropped");

        // Now the first one's bytes arrive, and they are good.
        waiting_writer.write_all(&good).await.unwrap();
        assert!(!waiting.await.unwrap().unwrap(), "and not on the frame that was waiting");
    }

    /// The `facts` block (ADR-201) on both messages: a message with no block reads
    /// as unknown; a partial block decodes; a block that does not decode is no
    /// block, never a failed exchange; and a member with no block writes no key.
    #[tokio::test]
    async fn the_facts_block_is_advice_on_both_messages() {
        let frame = |body: bson::Document| {
            let mut buffer = Vec::new();
            let bytes = bson::serialize_to_vec(&body).unwrap();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        let facts =
            crate::facts::Facts { boot: vec![9; 16], catching_up: true, ..Default::default() }
                .with_ttl(vec![crate::facts::TtlHeld {
                    collection: kimmy_core::CollectionId(u64::MAX - 1),
                    digest: vec![0xFF; 8],
                }]);

        // No key means no block.
        let no_block = frame(bson::doc! { "Vectors": { "servable": {}, "witnessed": {} } });
        match read_frame(&mut no_block.as_slice()).await.unwrap() {
            Message::Vectors { facts, .. } => assert_eq!(facts, None),
            other => panic!("{other:?}"),
        }
        let no_ask_block = frame(bson::doc! { "AskVersions": {} });
        assert_eq!(
            read_frame(&mut no_ask_block.as_slice()).await.unwrap(),
            Message::AskVersions { facts: None, facts_gen: None, echo: None }
        );

        // A partial block, on the wire in a reply.
        let fewer = frame(bson::doc! {
            "Vectors": { "servable": {}, "witnessed": {}, "facts": { "catching_up": true } }
        });
        match read_frame(&mut fewer.as_slice()).await.unwrap() {
            Message::Vectors { facts: Some(facts), .. } => {
                assert!(facts.catching_up && facts.ttl.is_empty());
            }
            other => panic!("{other:?}"),
        }

        // A block that does not decode is no block, never a failed exchange: a
        // wrong type for a field, and a partial `yielding` (the missing flags
        // read as false).
        let wrong = frame(bson::doc! {
            "Vectors": { "servable": {}, "witnessed": {}, "facts": { "ttl": "not a list" } }
        });
        match read_frame(&mut wrong.as_slice()).await.unwrap() {
            Message::Vectors { facts, servable, .. } => {
                assert_eq!(facts, None);
                assert_eq!(servable, VersionVector::new(), "the rest of the message stands");
            }
            other => panic!("{other:?}"),
        }
        let partial = frame(bson::doc! {
            "AskVersions": { "facts": { "yielding": { "ttl": true } } }
        });
        match read_frame(&mut partial.as_slice()).await.unwrap() {
            Message::AskVersions { facts: Some(facts), .. } => {
                assert!(
                    facts.yielding.ttl && !facts.yielding.webhooks && !facts.yielding.embeddings
                );
            }
            other => panic!("{other:?}"),
        }

        // This build's own frames round trip, block included, and a member with
        // no block writes none.
        let mut wire = Vec::new();
        let full = Message::Vectors {
            servable: populated_vector(),
            witnessed: populated_vector(),
            facts: Some(std::sync::Arc::new(facts)),
            facts_gen: None,
            echo: None,
            replay_from: None,
            newest_epochs: Vec::new(),
        };
        write_frame(&mut wire, &full).await.unwrap();
        assert_eq!(read_frame(&mut wire.as_slice()).await.unwrap(), full);
        let mut bare = Vec::new();
        write_frame(
            &mut bare,
            &Message::Vectors {
                servable: populated_vector(),
                witnessed: populated_vector(),
                facts: None,
                facts_gen: None,
                echo: None,
                replay_from: None,
                newest_epochs: Vec::new(),
            },
        )
        .await
        .unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&bare[4..]).unwrap();
        assert!(!body.get_document("Vectors").unwrap().contains_key("facts"));
        let mut ask = Vec::new();
        write_frame(&mut ask, &Message::AskVersions { facts: None, facts_gen: None, echo: None })
            .await
            .unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&ask[4..]).unwrap();
        assert!(!body.get_document("AskVersions").unwrap().contains_key("facts"));
    }

    /// The same boundary for `BatchTooLarge::snapshot_since` (ADR-311): a release that does not know it reads that there is
    /// nothing for it, one that does reads nothing into the answer of one that does not, and an answer without it is byte for
    /// byte what it was.
    #[tokio::test]
    async fn a_snapshot_in_place_of_entries_crosses_a_version_boundary_in_both_directions() {
        let body = async |message: &Message| {
            let mut written = Vec::new();
            write_frame(&mut written, message).await.unwrap();
            bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap()
        };
        let since = Hlc::new(7, 3);
        let told = Message::BatchTooLarge { fits: 0, snapshot_since: Some(since) };
        let mut buffer = Vec::new();
        write_frame(&mut buffer, &told).await.unwrap();
        assert_eq!(read_frame(&mut buffer.as_slice()).await.unwrap(), told);
        #[derive(Deserialize)]
        enum Older {
            BatchTooLarge { fits: usize },
        }
        let Older::BatchTooLarge { fits } =
            bson::deserialize_from_slice(&buffer[4..]).expect("a field it does not know");
        assert_eq!(fits, 0);
        let nothing = body(&Message::BatchTooLarge { fits: 0, snapshot_since: None }).await;
        assert_eq!(
            nothing.get_document("BatchTooLarge").unwrap().keys().collect::<Vec<_>>(),
            ["fits"]
        );
        let read: Message = bson::deserialize_from_document(nothing).unwrap();
        assert_eq!(read, Message::BatchTooLarge { fits: 0, snapshot_since: None });
    }

    /// The same boundary for `AskSnapshot::collection` (ADR-152). A
    /// requester before the field sends `after` alone, which reads as a
    /// whole-database snapshot; a sender before the field sees a field it
    /// does not know and must ignore it, serving the whole database — the
    /// fallback the ADR names for the minutes a rolling upgrade has mixed
    /// versions — rather than fail the frame.
    #[tokio::test]
    async fn ask_snapshot_crosses_a_version_boundary_in_both_directions() {
        let frame = |body: bson::Document| {
            let mut buffer = Vec::new();
            let bytes = bson::serialize_to_vec(&body).unwrap();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };

        let old_request = frame(bson::doc! { "AskSnapshot": { "after": bson::Bson::Null } });
        assert_eq!(
            read_frame(&mut old_request.as_slice()).await.unwrap(),
            Message::AskSnapshot { after: None, collection: None },
            "a request without the field is a whole-database snapshot"
        );

        let future = frame(
            bson::doc! { "AskSnapshot": { "after": bson::Bson::Null, "somethingNewer": true } },
        );
        assert_eq!(
            read_frame(&mut future.as_slice()).await.unwrap(),
            Message::AskSnapshot { after: None, collection: None },
            "a field this build does not know must not fail the frame"
        );

        // What this build writes for a scoped request is exactly that shape
        // to an old sender: `after` it knows, and one field it does not.
        let mut asked = Vec::new();
        let scoped = Message::AskSnapshot { after: None, collection: Some(CollectionId(7)) };
        write_frame(&mut asked, &scoped).await.unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&asked[4..]).unwrap();
        assert_eq!(
            body,
            bson::doc! { "AskSnapshot": { "after": bson::Bson::Null, "collection": 7i64 } }
        );
    }

    /// The older-receiver half for `SnapshotPage`'s later fields, beside the
    /// two boundaries above and below. A page carrying `dropped_collections`
    /// (ADR-162) and `deleted_documents` (ADR-167) must decode through the page
    /// as a receiver predating both declares it, ignoring what it cannot read;
    /// and a page carrying a field newer than this build must still decode
    /// here. The older-sender half is `kimmy-storage`'s
    /// `a_page_that_predates_the_field_denies_nothing_and_breaks_nothing`.
    ///
    /// A collection state carries its incarnation floor when set, omits it when unset, and reads
    /// as none when absent from a serialized document.
    #[tokio::test]
    async fn a_definition_carries_its_incarnation_floor_when_set() {
        #[derive(Debug, Deserialize)]
        struct MinimalState {
            db: String,
            name: String,
            created: Option<Hlc>,
        }

        fn carried_has_the_floor(state: &kimmy_storage::CollectionState) -> bool {
            bson::serialize_to_document(state).unwrap().contains_key("incarnation_floor")
        }

        let state = kimmy_storage::CollectionState {
            db: "shop".into(),
            name: "orders".into(),
            indexes: Vec::new(),
            vector: None,
            created: Hlc::new(900, 0),
            vector_changed: None,
            incarnation_floor: Some(Hlc::new(200, 0)),
            definition_floor: None,
            stage: None,
            validator: None,
            validator_changed: None,
            summary: None,
            summary_changed: None,
            merge_policy: kimmy_core::MergePolicy::Document,
            merge_policy_at: None,
            join_retention_ms: None,
            loss_limits: None,
            append_only: false,
        };
        let mut written = Vec::new();
        write_frame(
            &mut written,
            &Message::Snapshot(Box::new(SnapshotPage {
                collections: vec![state.clone()],
                documents: Vec::new(),
                next: None,
                versions: VersionVector::new(),
                dropped: None,
                dropped_collections: Vec::new(),
                deleted_documents: Vec::new(),
                dropped_indexes: Vec::new(),
                tombstone_horizon: None,
                register: None,
                carried: Vec::new(),
                dropped_database: None,
                register_answer: None,
            })),
        )
        .await
        .unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap();
        let sent = body.get_document("Snapshot").unwrap().clone();
        let carried = sent.get_array("collections").unwrap()[0].as_document().unwrap().clone();
        let older: MinimalState = bson::deserialize_from_document(carried.clone())
            .expect("a minimal view reads the definition");
        assert_eq!((older.db.as_str(), older.name.as_str()), ("shop", "orders"));
        assert_eq!(older.created, Some(Hlc::new(900, 0)));

        let plain = kimmy_storage::CollectionState {
            incarnation_floor: None,
            definition_floor: None,
            ..state.clone()
        };
        let doc = bson::serialize_to_document(&plain).unwrap();
        assert!(!doc.contains_key("incarnation_floor"), "absent when unset: {doc}");

        // The sender's incarnation floor (ADR-235): carried when set, omitted when unset.
        assert!(carried_has_the_floor(&state), "the frame must carry the floor");
        let mut without = bson::serialize_to_document(&state).unwrap();
        without.remove("incarnation_floor");
        let read: kimmy_storage::CollectionState =
            bson::deserialize_from_document(without).unwrap();
        assert_eq!(read.incarnation_floor, None);
    }

    /// The definition floor (ADR-272, decision 6): carried when set, absent when unset, and none from a sender that
    /// predates it, so a page of a physical that replaced nothing is byte-for-byte what it was.
    #[test]
    fn a_definition_floor_is_carried_when_set_and_reads_as_none_from_a_sender_that_predates_it() {
        let state = kimmy_storage::CollectionState {
            db: "shop".into(),
            name: "orders.__stg.s1".into(),
            indexes: Vec::new(),
            vector: None,
            created: Hlc::new(900, 0),
            vector_changed: None,
            incarnation_floor: None,
            definition_floor: Some(Hlc::new(400, 0)),
            stage: None,
            validator: None,
            validator_changed: None,
            summary: None,
            summary_changed: None,
            merge_policy: kimmy_core::MergePolicy::Document,
            merge_policy_at: None,
            join_retention_ms: None,
            loss_limits: None,
            append_only: false,
        };
        let carried = bson::serialize_to_document(&state).unwrap();
        assert!(carried.contains_key("definition_floor"), "carried when set: {carried}");
        let read: kimmy_storage::CollectionState =
            bson::deserialize_from_document(carried.clone()).unwrap();
        assert_eq!(read.definition_floor, Some(Hlc::new(400, 0)));
        let mut before = carried;
        before.remove("definition_floor");
        let read: kimmy_storage::CollectionState = bson::deserialize_from_document(before).unwrap();
        assert_eq!(read.definition_floor, None, "a sender that predates the field carries none");
        let plain = kimmy_storage::CollectionState { definition_floor: None, ..state };
        let doc = bson::serialize_to_document(&plain).unwrap();
        assert!(!doc.contains_key("definition_floor"), "absent when unset: {doc}");
    }

    /// A snapshot page's lists are required, and the collected-through horizon is an
    /// `Option`: a page without a list is malformed, and one with no horizon reads
    /// with none and never as a zero horizon.
    #[tokio::test]
    async fn a_snapshot_page_needs_its_lists_and_reads_an_absent_horizon_as_none() {
        let node = kimmy_core::Origin::new(NodeId::from_bytes([3; 16]), kimmy_core::Epoch::ZERO);
        let stamp = |ms| kimmy_core::Stamp::new(Hlc::new(ms, 0), node.node, node.epoch);
        let mut versions = VersionVector::new();
        versions.insert(node, Hlc::new(900, 0));
        let page = SnapshotPage {
            collections: Vec::new(),
            documents: Vec::new(),
            next: Some(SnapshotCursor {
                collection: CollectionId(7),
                after_key: vec![1, 2, 3],
                until_key: None,
                carry: kimmy_storage::Carry::Done,
            }),
            versions,
            dropped: None,
            dropped_collections: vec![(CollectionId(9), stamp(500))],
            deleted_documents: vec![kimmy_storage::SnapshotTombstone {
                collection: CollectionId(7),
                key: vec![4, 5],
                stamp: stamp(600),
                meta: None,
                id: None,
            }],
            dropped_indexes: vec![(CollectionId(7), 2_032_551_883, stamp(550))],
            tombstone_horizon: Some(Hlc::new(777, 3)),
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        };
        let message = Message::Snapshot(Box::new(page.clone()));
        let whole = written_document(&message).await;
        assert_eq!(read_frame(&mut framed(&whole).as_slice()).await.unwrap(), message);
        for field in [
            "dropped_collections",
            "deleted_documents",
            "dropped_indexes",
            "dropped_database",
            "register_answer",
        ] {
            let mut without = whole.clone();
            let removed = without.get_document_mut("Snapshot").unwrap().remove(field);
            assert!(removed.is_some(), "the page writes {field}: {whole}");
            let read = read_frame(&mut framed(&without).as_slice()).await;
            assert!(
                matches!(read, Err(ProtocolError::Malformed(_))),
                "a page without {field} must be malformed: {read:?}"
            );
        }

        let mut without = whole.clone();
        let removed = without.get_document_mut("Snapshot").unwrap().remove("tombstone_horizon");
        assert!(removed.is_some(), "the page writes the horizon: {whole}");
        let mut no_horizon = page;
        no_horizon.tombstone_horizon = None;
        assert_eq!(
            read_frame(&mut framed(&without).as_slice()).await.unwrap(),
            Message::Snapshot(Box::new(no_horizon)),
            "a page with no horizon reads with none"
        );
    }

    /// B3: the cut digest crosses the version line in both directions, for the
    /// request and for the answer.
    #[tokio::test]
    async fn the_digest_fields_cross_a_version_boundary_in_both_directions() {
        let frame = |body: bson::Document| {
            let bytes = bson::serialize_to_vec(&body).unwrap();
            let mut buffer = Vec::new();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        let ask = kimmy_storage::DigestAsk {
            plain: kimmy_core::VersionVector::default(),
            cut: [(
                kimmy_core::Origin::new(NodeId::generate(), kimmy_core::Epoch::ZERO),
                Hlc::new(5, 1),
            )]
            .into_iter()
            .collect(),
            uncovered: vec![kimmy_storage::Uncovered {
                collection: CollectionId(u64::MAX),
                keys: vec![serde_bytes::ByteBuf::from(vec![1, 2])],
            }],
            busy: Some(CollectionId(3)),
        };

        // A request from a build before the digest: no field, and the answering
        // build reads it as no digest asked.
        let old_request = frame(bson::doc! { "AskDivergence": { "probe": 7i64 } });
        assert_eq!(
            read_frame(&mut old_request.as_slice()).await.unwrap(),
            Message::AskDivergence {
                probe: Some(CollectionId(7)),
                digest: None,
                definitions: None,
                register: None
            }
        );

        // And the request this build sends with nothing to ask is exactly that
        // frame to an older responder: the digest field is not on the wire.
        let mut written = Vec::new();
        write_frame(
            &mut written,
            &Message::AskDivergence {
                probe: Some(CollectionId(7)),
                digest: None,
                definitions: None,
                register: None,
            },
        )
        .await
        .unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap();
        assert_eq!(body, bson::doc! { "AskDivergence": { "probe": 7i64 } });

        // A request that carries one round-trips, and an older responder, which
        // reads only `probe`, ignores the rest of it (derived struct variants
        // without `deny_unknown_fields`).
        let asked = Message::AskDivergence {
            probe: None,
            digest: Some(ask.clone()),
            definitions: None,
            register: None,
        };
        let mut written = Vec::new();
        write_frame(&mut written, &asked).await.unwrap();
        assert_eq!(read_frame(&mut written.as_slice()).await.unwrap(), asked);
        #[derive(serde::Deserialize, Debug)]
        enum Old {
            AskDivergence { probe: Option<CollectionId> },
        }
        let old: Old = bson::deserialize_from_slice(&written[4..]).expect("an older reader");
        assert!(matches!(old, Old::AskDivergence { probe: None }), "{old:?}");

        // An answer from a build before the digest: no field, read as none.
        let old_answer = frame(
            bson::doc! { "Divergence": { "collections": [1i64], "probe_count": 7i64, "incarnations": [] } },
        );
        let Message::Divergence { digests, digest_busy, .. } =
            read_frame(&mut old_answer.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!((digests, digest_busy), (None, false), "unanswered, not busy");

        // The busy marker is its own thing, not a missing field.
        let busy = frame(bson::doc! { "Divergence": {
        "collections": [1i64], "probe_count": 7i64, "incarnations": [], "digest_busy": true } });
        let Message::Divergence { digests, digest_busy, .. } =
            read_frame(&mut busy.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!((digests, digest_busy), (None, true));

        // An answer with digests round-trips.
        let reply = kimmy_storage::DigestReply {
            above: kimmy_core::VersionVector::default(),
            version_above: kimmy_core::VersionVector::default(),
            malformed: 0,
            entries: vec![kimmy_storage::DigestEntry {
                collection: CollectionId(u64::MAX),
                digest: serde_bytes::ByteBuf::from(vec![7; 16]),
                applied: 2,
                uncovered: vec![serde_bytes::ByteBuf::from(vec![9])],
                deferred: None,
            }],
        };
        let answered = Message::Divergence {
            collections: vec![CollectionId(1)],
            probe_count: Some(7),
            incarnations: Vec::new(),
            digests: Some(reply.clone()),
            digest_busy: false,
            definitions: None,
            register: None,
        };
        let mut written = Vec::new();
        write_frame(&mut written, &answered).await.unwrap();
        assert_eq!(read_frame(&mut written.as_slice()).await.unwrap(), answered);
        // Read by an older requester, the extra field is ignored.
        #[derive(serde::Deserialize, Debug)]
        enum OldAnswer {
            Divergence { collections: Vec<CollectionId>, probe_count: Option<u64> },
        }
        let old: OldAnswer = bson::deserialize_from_slice(&written[4..]).expect("an older reader");
        assert!(matches!(old, OldAnswer::Divergence { probe_count: Some(7), .. }), "{old:?}");
    }

    /// A digest request is read leniently, with one case that is loud: a `cut` that is
    /// not a version vector (a key naming a node and no epoch) reads as no digest and
    /// is flagged for the read's caller, where any other shape that does not decode
    /// is no digest and no flag; and a good cut, after either, is read whole.
    #[test]
    fn a_digest_request_with_a_malformed_cut_reads_as_none_and_is_flagged() {
        let ask = kimmy_storage::DigestAsk {
            plain: kimmy_core::VersionVector::default(),
            cut: [(
                kimmy_core::Origin::new(NodeId::generate(), kimmy_core::Epoch::ZERO),
                Hlc::new(5, 1),
            )]
            .into_iter()
            .collect(),
            uncovered: Vec::new(),
            busy: None,
        };
        let good = bson::serialize_to_document(&Message::AskDivergence {
            probe: None,
            digest: Some(ask.clone()),
            definitions: None,
            register: None,
        })
        .unwrap();
        let decode_flagged = |body: &bson::Document| {
            take_malformed_digest_cut();
            let message = decode(&bson::serialize_to_vec(body).unwrap()).unwrap();
            (message, take_malformed_digest_cut())
        };

        // A cut keyed by a node alone.
        let mut node_only = good.clone();
        let cut = node_only
            .get_document_mut("AskDivergence")
            .unwrap()
            .get_document_mut("digest")
            .unwrap()
            .get_document_mut("cut")
            .unwrap();
        let (key, value) = cut.iter().next().map(|(k, v)| (k.clone(), v.clone())).unwrap();
        cut.remove(&key);
        cut.insert(key.split('/').next().unwrap().to_string(), value);
        let (message, flagged) = decode_flagged(&node_only);
        assert_eq!(
            message,
            Message::AskDivergence { probe: None, digest: None, definitions: None, register: None },
            "read as no digest, the frame still decodes"
        );
        assert!(flagged, "and the malformed cut is flagged");

        // A digest of some other shape: no digest, no flag (the lenient reading).
        let other_shape = bson::doc! { "AskDivergence": { "digest": "not a request" } };
        let (message, flagged) = decode_flagged(&other_shape);
        assert_eq!(
            message,
            Message::AskDivergence { probe: None, digest: None, definitions: None, register: None }
        );
        assert!(!flagged, "another shape is the old lenient reading");

        // A good cut is read whole, and not flagged.
        let (message, flagged) = decode_flagged(&good);
        assert_eq!(
            message,
            Message::AskDivergence {
                probe: None,
                digest: Some(ask),
                definitions: None,
                register: None
            }
        );
        assert!(!flagged);
    }

    /// B3 half 2: the definition digest crosses the version line in both
    /// directions, for the request and for the answer. The answer's field is
    /// present iff the request carried one, so an answer to an older requester is
    /// byte for byte what it was, and an empty answer is never read as a build
    /// that predates the field.
    #[tokio::test]
    async fn the_definition_fields_cross_a_version_boundary_in_both_directions() {
        let frame = |body: bson::Document| {
            let bytes = bson::serialize_to_vec(&body).unwrap();
            let mut buffer = Vec::new();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        // A request from a build before the field reads as none asked.
        let old_request = frame(bson::doc! { "AskDivergence": { "probe": 7i64 } });
        assert_eq!(
            read_frame(&mut old_request.as_slice()).await.unwrap(),
            Message::AskDivergence {
                probe: Some(CollectionId(7)),
                digest: None,
                definitions: None,
                register: None
            }
        );
        // A request that carries one round-trips, and an older responder, which
        // reads only `probe`, ignores it.
        let ask = kimmy_storage::DefinitionAsk::new(
            VersionVector::new(),
            [CollectionId(3), CollectionId(1)],
        );
        let asked = Message::AskDivergence {
            probe: Some(CollectionId(7)),
            digest: None,
            definitions: Some(ask.clone()),
            register: None,
        };
        let mut written = Vec::new();
        write_frame(&mut written, &asked).await.unwrap();
        assert_eq!(read_frame(&mut written.as_slice()).await.unwrap(), asked);
        #[derive(serde::Deserialize, Debug)]
        enum Old {
            AskDivergence { probe: Option<CollectionId> },
        }
        let old: Old = bson::deserialize_from_slice(&written[4..]).expect("an older reader");
        assert!(matches!(old, Old::AskDivergence { probe: Some(CollectionId(7)) }), "{old:?}");
        // And when it is not asked, the key is not on the wire at all.
        let mut written = Vec::new();
        write_frame(
            &mut written,
            &Message::AskDivergence {
                probe: None,
                digest: None,
                definitions: None,
                register: None,
            },
        )
        .await
        .unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap();
        assert!(!body.get_document("AskDivergence").unwrap().contains_key("definitions"));

        // An answer with none, to a requester that asked for none: no key.
        let mut written = Vec::new();
        let plain = Message::Divergence {
            collections: vec![CollectionId(1)],
            probe_count: Some(7),
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: None,
            register: None,
        };
        write_frame(&mut written, &plain).await.unwrap();
        let body = bson::deserialize_from_slice::<bson::Document>(&written[4..]).unwrap();
        assert!(!body.get_document("Divergence").unwrap().contains_key("definitions"));
        // An answer from a build before the field: no key, read as none.
        let Message::Divergence { definitions, .. } =
            read_frame(&mut written.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!(definitions, None, "a peer that predates it");
        // An answer that is present and empty is present, not absent.
        let empty = Message::Divergence {
            collections: Vec::new(),
            probe_count: None,
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: Some(kimmy_storage::DefinitionReply::default()),
            register: None,
        };
        let mut written = Vec::new();
        write_frame(&mut written, &empty).await.unwrap();
        let Message::Divergence { definitions, .. } =
            read_frame(&mut written.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!(definitions, Some(kimmy_storage::DefinitionReply::default()));
        // An answer with entries round-trips, and an older requester ignores it.
        let reply = kimmy_storage::DefinitionReply {
            format: kimmy_storage::definition_digest::FORMAT,
            malformed: 0,
            entries: vec![kimmy_storage::DefinitionEntry {
                collection: CollectionId(u64::MAX),
                digest: serde_bytes::ByteBuf::from(vec![7; 16]),
                deferred: None,
                above: None,
                definitions: vec![kimmy_storage::WireDefinition {
                    kind: kimmy_storage::DefinitionKind::Index,
                    name: "x".into(),
                    hash: serde_bytes::ByteBuf::from(vec![1; 16]),
                }],
                refused: vec![kimmy_storage::WireRefusal {
                    hint: kimmy_storage::HintKind::DropIndex,
                    name: "y".into(),
                    hash: serde_bytes::ByteBuf::from(vec![2; 16]),
                }],
                definition_floor: Some(kimmy_core::Hlc::new(1234, 5)),
            }],
        };
        let answered = Message::Divergence {
            collections: vec![CollectionId(1)],
            probe_count: Some(7),
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: Some(reply),
            register: None,
        };
        let mut written = Vec::new();
        write_frame(&mut written, &answered).await.unwrap();
        assert_eq!(read_frame(&mut written.as_slice()).await.unwrap(), answered);
        #[derive(serde::Deserialize, Debug)]
        enum OldAnswer {
            Divergence { collections: Vec<CollectionId>, probe_count: Option<u64> },
        }
        let old: OldAnswer = bson::deserialize_from_slice(&written[4..]).expect("an older reader");
        assert!(matches!(old, OldAnswer::Divergence { probe_count: Some(7), .. }), "{old:?}");
    }

    /// The answer's format number crosses the wire, and an answer without one is
    /// malformed, so a format is always named and a digest of another format is
    /// deferred and never compared.
    #[test]
    fn the_definition_answers_format_crosses_the_wire() {
        let sent = kimmy_storage::DefinitionReply {
            format: kimmy_storage::definition_digest::FORMAT,
            entries: Vec::new(),
            malformed: 0,
        };
        let doc = bson::serialize_to_bson(&sent).unwrap();
        assert!(doc.as_document().unwrap().contains_key("format"), "{doc}");
        let read: kimmy_storage::DefinitionReply = bson::deserialize_from_bson(doc).unwrap();
        assert_eq!(read.format, kimmy_storage::definition_digest::FORMAT);
        let without = bson::bson!({ "entries": [] });
        assert!(bson::deserialize_from_bson::<kimmy_storage::DefinitionReply>(without).is_err());
    }

    /// B3 half 2: a definition field of another shape costs the field and never
    /// the frame, and one bad entry costs the entry, counted.
    #[tokio::test]
    async fn a_definition_field_of_another_shape_costs_the_field_and_not_the_frame() {
        let frame = |body: bson::Document| {
            let bytes = bson::serialize_to_vec(&body).unwrap();
            let mut buffer = Vec::new();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        let garbled_request = frame(
            bson::doc! { "AskDivergence": { "probe": 7i64, "definitions": "not a request" } },
        );
        assert_eq!(
            read_frame(&mut garbled_request.as_slice()).await.unwrap(),
            Message::AskDivergence {
                probe: Some(CollectionId(7)),
                digest: None,
                definitions: None,
                register: None
            },
        );
        let garbled_answer = frame(bson::doc! { "Divergence": {
        "collections": [1i64], "probe_count": 7i64, "incarnations": [], "definitions": [1, 2, 3] } });
        let Message::Divergence { collections, probe_count, definitions, .. } =
            read_frame(&mut garbled_answer.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!((collections, probe_count, definitions), (vec![CollectionId(1)], Some(7), None));

        // One entry with a reason this build does not know, one that is not an
        // entry at all, beside a good one.
        let good = bson::serialize_to_bson(&kimmy_storage::DefinitionEntry {
            collection: CollectionId(5),
            digest: serde_bytes::ByteBuf::from(vec![1; 16]),
            deferred: None,
            above: None,
            definitions: Vec::new(),
            refused: Vec::new(),
            definition_floor: None,
        })
        .unwrap();
        let unknown_reason = bson::bson!({
            "collection": 6i64,
            "digest": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![0; 16] },
            "deferred": "a_reason_from_a_later_build",
        });
        let mixed = frame(bson::doc! { "Divergence": {
        "collections": [1i64], "incarnations": [],
        "definitions": { "format": 1, "entries": [unknown_reason, good, "garbage"] } } });
        let Message::Divergence { definitions, .. } =
            read_frame(&mut mixed.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        let reply = definitions.expect("the answer still stands");
        assert_eq!(reply.entries.len(), 1);
        assert_eq!(reply.entries[0].collection, CollectionId(5));
        assert_eq!(reply.malformed, 2, "the two that did not decode are counted");
    }

    /// B3 (N11): a new field of another shape costs the field and never the
    /// frame, and one bad entry costs the entry.
    #[tokio::test]
    async fn a_digest_field_of_another_shape_costs_the_field_and_not_the_frame() {
        let frame = |body: bson::Document| {
            let bytes = bson::serialize_to_vec(&body).unwrap();
            let mut buffer = Vec::new();
            buffer.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            buffer.extend_from_slice(&bytes);
            buffer
        };
        let garbled_request =
            frame(bson::doc! { "AskDivergence": { "probe": 7i64, "digest": "not a request" } });
        assert_eq!(
            read_frame(&mut garbled_request.as_slice()).await.unwrap(),
            Message::AskDivergence {
                probe: Some(CollectionId(7)),
                digest: None,
                definitions: None,
                register: None
            },
            "a request of another shape is no request, and the probe is still read"
        );
        let garbled_answer = frame(bson::doc! { "Divergence": {
        "collections": [1i64], "probe_count": 7i64, "incarnations": [], "digests": [1, 2, 3] } });
        let Message::Divergence { collections, probe_count, digests, .. } =
            read_frame(&mut garbled_answer.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        assert_eq!((collections, probe_count, digests), (vec![CollectionId(1)], Some(7), None));

        // One entry with a reason this build does not know, beside a good one.
        let good = bson::serialize_to_bson(&kimmy_storage::DigestEntry {
            collection: CollectionId(5),
            digest: serde_bytes::ByteBuf::from(vec![1; 16]),
            applied: 0,
            uncovered: Vec::new(),
            deferred: None,
        })
        .unwrap();
        let unknown_reason = bson::bson!({
            "collection": 6i64,
            "digest": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![0; 16] },
            "applied": 0,
            "deferred": "a_reason_from_a_later_build",
        });
        let mixed = frame(bson::doc! { "Divergence": {
        "collections": [5i64, 6i64], "probe_count": null, "incarnations": [],
        "digests": { "entries": [unknown_reason, good] } } });
        let Message::Divergence { digests, .. } = read_frame(&mut mixed.as_slice()).await.unwrap()
        else {
            panic!("a Divergence")
        };
        let reply = digests.expect("the answer still stands");
        assert_eq!(
            reply.entries.len(),
            1,
            "the entry with a reason this build does not know is dropped"
        );
        assert_eq!(reply.entries[0].collection, CollectionId(5));
        assert_eq!(reply.malformed, 1, "and counted, so that it is not silent");

        // The request's uncovered lists are read the same way (N6d).
        let good = bson::serialize_to_bson(&kimmy_storage::Uncovered {
            collection: CollectionId(5),
            keys: vec![serde_bytes::ByteBuf::from(vec![1])],
        })
        .unwrap();
        let ask = frame(bson::doc! { "AskDivergence": { "probe": null, "digest": {
        "cut": {}, "uncovered": [ "not an entry", good ] } } });
        let Message::AskDivergence { digest, .. } = read_frame(&mut ask.as_slice()).await.unwrap()
        else {
            panic!("an AskDivergence")
        };
        let uncovered = digest.expect("the request stands").uncovered;
        assert_eq!(uncovered.len(), 1, "the bad list is dropped and the good one kept");
    }

    #[tokio::test]
    async fn a_closed_stream_is_reported_as_closed_not_as_corruption() {
        // A peer going away is ordinary; it must not look like an attack.
        let empty: &[u8] = &[];
        let err = read_frame(&mut { empty }).await.unwrap_err();
        assert!(matches!(err, ProtocolError::Closed), "got {err:?}");
    }

    #[tokio::test]
    async fn a_stream_that_ends_inside_a_length_prefix_is_an_io_failure_not_a_close() {
        // Two of the four prefix bytes, then nothing: the peer went away
        // mid-frame, which is not the clean close at a frame boundary.
        let partial: &[u8] = &[0, 0];
        let err = read_frame(&mut { partial }).await.unwrap_err();
        assert!(
            matches!(&err, ProtocolError::Io(e) if e.kind() == io::ErrorKind::UnexpectedEof),
            "got {err:?}"
        );
    }

    #[tokio::test]
    async fn an_oversized_length_prefix_is_refused_before_allocating() {
        // The prefix comes from the network. Trusting it enough to allocate is
        // how one malformed frame becomes an out-of-memory kill.
        let mut framed = (u32::MAX).to_be_bytes().to_vec();
        framed.extend_from_slice(b"not actually this long");

        let err = read_frame(&mut framed.as_slice()).await.unwrap_err();
        assert!(matches!(err, ProtocolError::TooLarge { .. }), "got {err:?}");
    }

    const BINDING: &[u8] = b"a-tls-exporter-value-32-bytes-ok";

    #[test]
    fn a_proof_verifies_only_against_its_own_secret_and_nonce() {
        let n = nonce(NodeId::generate());
        let proof = prove("shared-secret", &n, BINDING);

        assert!(proof_is_valid("shared-secret", &n, BINDING, &proof));
        assert!(
            !proof_is_valid("different-secret", &n, BINDING, &proof),
            "a wrong key must not verify"
        );
        assert!(
            !proof_is_valid("shared-secret", b"another nonce", BINDING, &proof),
            "replay must not work"
        );
        assert!(
            !proof_is_valid("shared-secret", &n, BINDING, b"forged"),
            "a forged proof must not verify"
        );
    }

    #[test]
    fn a_proof_does_not_verify_against_a_different_channel() {
        // This is the whole of the man-in-the-middle defence. A relay holds two
        // TLS sessions with different exporters, so a proof captured on one
        // must not validate on the other. If this ever passes, the TLS between
        // nodes is confidentiality against a passive listener and nothing more
        // — and it would still *look* like it was working.
        let n = nonce(NodeId::generate());
        let proof = prove("shared-secret", &n, BINDING);

        assert!(
            !proof_is_valid("shared-secret", &n, b"a-different-tls-session-exporter!", &proof),
            "a proof relayed onto another TLS session must be rejected"
        );
    }

    #[test]
    fn the_nonce_and_binding_boundary_cannot_be_shifted() {
        // Without length prefixes, nonce=`AB` binding=`C` and nonce=`A`
        // binding=`BC` hash identical bytes, so an attacker able to influence
        // one field could move the boundary and reuse a proof.
        let a = prove("s", b"AB", b"C");
        let b = prove("s", b"A", b"BC");
        assert_ne!(a, b, "the two fields must not be able to trade bytes");
    }

    #[test]
    fn the_secret_never_appears_in_a_proof() {
        let secret = "a-very-recognizable-cluster-secret";
        let proof = prove(secret, &nonce(NodeId::generate()), BINDING);
        assert!(
            !proof.windows(secret.len()).any(|w| w == secret.as_bytes()),
            "the proof must not carry the key it was made with"
        );
    }

    #[test]
    fn nonces_do_not_repeat() {
        let node = NodeId::generate();
        let a = nonce(node);
        std::thread::sleep(std::time::Duration::from_millis(1));
        assert_ne!(a, nonce(node), "a repeated nonce makes a captured proof replayable");
    }

    #[test]
    fn a_timeout_does_not_render_as_a_malformed_frame() {
        // Round 0270 logged `malformed frame: sync round timed out`. The two
        // send an operator to opposite places -- a wire problem is peer builds
        // and capability negotiation, a timeout is load, a stalled disk or a
        // wedged peer -- so a round that ran out of time must not name the
        // wire at all.
        let timed_out = ProtocolError::TimedOut("sync round".into()).to_string();
        assert_eq!(timed_out, "sync round timed out");
        assert!(
            !timed_out.contains("malformed"),
            "a timeout that says `malformed` sends the pager to read protocol code: {timed_out}"
        );
        assert!(!timed_out.contains("frame"), "nothing about a frame is known to be wrong");

        // And a genuine wire problem still says so.
        let malformed = ProtocolError::Malformed("expected Pushed, got Fault".into()).to_string();
        assert_eq!(malformed, "malformed frame: expected Pushed, got Fault");
    }

    #[tokio::test]
    async fn register_divergence_ask_and_reply_round_trip_every_variant_and_u64_max_id() {
        use kimmy_core::{Epoch, Origin, Stamp};
        use kimmy_storage::register_detector::{
            DbFactHashes, ListedRegisterFact, RegisterDropKind, RegisterFact, RegisterFactAnswer,
            RegisterFactKind,
        };

        let n1 = NodeId::from_bytes([1; 16]);
        let n2 = NodeId::from_bytes([2; 16]);
        let mut cut = VersionVector::new();
        cut.insert(Origin::new(n1, Epoch::ZERO), Hlc::new(500, 1));
        cut.insert(Origin::new(n2, Epoch::new(Hlc::new(200, 0), [2; 8])), Hlc::new(600, 0));

        let high_id = CollectionId(u64::MAX);
        let low_id = CollectionId::derive("shop", "orders");
        let stamp = |wall, node| Stamp::new(Hlc::new(wall, 0), node, Epoch::ZERO);

        let f_bind = RegisterFact {
            name_id: high_id,
            stamp: stamp(100, n1),
            kind: RegisterFactKind::Binding,
        };
        let f_rec = RegisterFact {
            name_id: low_id,
            stamp: stamp(200, n1),
            kind: RegisterFactKind::Recreation,
        };
        let f_stage = RegisterFact {
            name_id: high_id,
            stamp: stamp(90, n1),
            kind: RegisterFactKind::StageCreation,
        };
        let f_rdrop = RegisterFact {
            name_id: low_id,
            stamp: stamp(300, n2),
            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::Drop),
        };
        let f_rdbdrop = RegisterFact {
            name_id: high_id,
            stamp: stamp(310, n2),
            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::DatabaseDrop),
        };
        let f_cdrop = RegisterFact {
            name_id: high_id,
            stamp: stamp(400, n2),
            kind: RegisterFactKind::CollectionDrop,
        };

        let mut hashes = BTreeMap::new();
        hashes.insert(
            "shop".to_string(),
            DbFactHashes { uncollected: [0x11; 16], drops: [0x22; 16] },
        );
        let mut state_by_db = BTreeMap::new();
        state_by_db.insert("shop".to_string(), RegisterStateDbHash::Hash([0x33; 16]));
        state_by_db.insert("sweeping".to_string(), RegisterStateDbHash::OwedSweep);

        let ask = RegisterAsk {
            cut: cut.clone(),
            drop_bound: Some(Hlc::new(150, 0)),
            witnessed_equals_cut: true,
            hashes,
            state_by_db: Some(state_by_db.clone()),
            asked_facts: vec![f_bind, f_rec, f_stage, f_rdrop, f_rdbdrop, f_cdrop],
            uncollected_after: Some(RegisterFactCursor { db: "shop".to_string(), fact: f_bind }),
            drops_after: Some(RegisterFactCursor { db: "shop".to_string(), fact: f_cdrop }),
        };
        let msg = Message::AskDivergence {
            probe: Some(high_id),
            digest: None,
            definitions: None,
            register: Some(ask.clone()),
        };
        let mut wire = Vec::new();
        write_frame(&mut wire, &msg).await.unwrap();
        let decoded = read_frame(&mut wire.as_slice()).await.unwrap();
        assert_eq!(decoded, msg, "AskDivergence with RegisterAsk must round-trip losslessly");

        // Absent when None on the wire.
        let bare =
            Message::AskDivergence { probe: None, digest: None, definitions: None, register: None };
        let doc = bson::serialize_to_document(&bare).unwrap();
        assert!(
            !doc.get_document("AskDivergence").unwrap().contains_key("register"),
            "register field must be absent on the wire when None"
        );

        // Reply with Compared drops + paging cursors + all answer variants + state_reply.
        let mut unc_diff = BTreeMap::new();
        unc_diff.insert(
            "shop".to_string(),
            vec![
                ListedRegisterFact {
                    fact: f_bind,
                    parked: true,
                    stage_created: Some(stamp(90, n1)),
                },
                ListedRegisterFact { fact: f_rdrop, parked: false, stage_created: None },
                ListedRegisterFact { fact: f_rdbdrop, parked: false, stage_created: None },
            ],
        );
        let mut drop_diff = BTreeMap::new();
        drop_diff.insert(
            "shop".to_string(),
            vec![ListedRegisterFact { fact: f_cdrop, parked: false, stage_created: None }],
        );
        let reply_compared = Message::Divergence {
            collections: vec![high_id],
            probe_count: Some(42),
            incarnations: vec![(high_id, Hlc::new(90, 0))],
            digests: None,
            digest_busy: false,
            definitions: None,
            register: Some(RegisterReply {
                uncollected: RegisterFactPage {
                    differing: unc_diff,
                    next: Some(RegisterFactCursor { db: "shop".to_string(), fact: f_rdbdrop }),
                },
                drops: RegisterDropsReply::Compared(RegisterFactPage {
                    differing: drop_diff,
                    next: None,
                }),
                fact_answers: vec![
                    (f_bind, RegisterFactAnswer::RecordedUnparked),
                    (f_rec, RegisterFactAnswer::RecordedParked),
                    (f_cdrop, RegisterFactAnswer::NotRecorded),
                ],
                state_reply: Some(RegisterStateReply::Compared(
                    kimmy_storage::register_detector::RegisterStateComparison {
                        compared: 1,
                        skipped_owed_sweep: 1,
                        differs: vec!["shop".to_string()],
                    },
                )),
            }),
        };
        let mut wire = Vec::new();
        write_frame(&mut wire, &reply_compared).await.unwrap();
        let decoded = read_frame(&mut wire.as_slice()).await.unwrap();
        assert_eq!(decoded, reply_compared, "Divergence with Compared RegisterReply round-trips");

        // Reply with NotCompared drops (moved peer horizon).
        let reply_not_compared = Message::Divergence {
            collections: Vec::new(),
            probe_count: None,
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: None,
            register: Some(RegisterReply {
                uncollected: RegisterFactPage::default(),
                drops: RegisterDropsReply::NotCompared { peer_horizon: Hlc::new(999, 3) },
                fact_answers: Vec::new(),
                state_reply: None,
            }),
        };
        let mut wire = Vec::new();
        write_frame(&mut wire, &reply_not_compared).await.unwrap();
        let decoded = read_frame(&mut wire.as_slice()).await.unwrap();
        assert_eq!(
            decoded, reply_not_compared,
            "Divergence with NotCompared RegisterReply round-trips"
        );

        // Absent when None on Divergence.
        let bare_reply = Message::Divergence {
            collections: Vec::new(),
            probe_count: None,
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: None,
            register: None,
        };
        let doc = bson::serialize_to_document(&bare_reply).unwrap();
        assert!(
            !doc.get_document("Divergence").unwrap().contains_key("register"),
            "register reply field must be absent on the wire when None"
        );
    }

    #[tokio::test]
    async fn malformed_register_field_decodes_leniently_leaving_other_fields_intact() {
        let mut bad_ask = bson::serialize_to_document(&Message::AskDivergence {
            probe: Some(CollectionId(77)),
            digest: Some(kimmy_storage::DigestAsk {
                plain: VersionVector::new(),
                cut: VersionVector::new(),
                uncovered: Vec::new(),
                busy: None,
            }),
            definitions: Some(kimmy_storage::DefinitionAsk {
                cut: VersionVector::new(),
                detail: Vec::new(),
            }),
            register: None,
        })
        .unwrap();
        bad_ask.get_document_mut("AskDivergence").unwrap().insert("register", "not a register ask");
        let bytes = bson::serialize_to_vec(&bad_ask).unwrap();
        let mut framed = Vec::new();
        framed.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        framed.extend_from_slice(&bytes);
        let decoded = read_frame(&mut framed.as_slice()).await.unwrap();
        assert!(
            matches!(
                decoded,
                Message::AskDivergence {
                    probe: Some(CollectionId(77)),
                    digest: Some(_),
                    definitions: Some(_),
                    register: None,
                }
            ),
            "malformed register ask must drop only register: {decoded:?}"
        );

        let mut bad_reply = bson::serialize_to_document(&Message::Divergence {
            collections: vec![CollectionId(5)],
            probe_count: Some(9),
            incarnations: Vec::new(),
            digests: None,
            digest_busy: false,
            definitions: Some(kimmy_storage::DefinitionReply {
                format: 0,
                entries: Vec::new(),
                malformed: 0,
            }),
            register: None,
        })
        .unwrap();
        bad_reply.get_document_mut("Divergence").unwrap().insert("register", 12345i32);
        let bytes = bson::serialize_to_vec(&bad_reply).unwrap();
        let mut framed = Vec::new();
        framed.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
        framed.extend_from_slice(&bytes);
        let decoded = read_frame(&mut framed.as_slice()).await.unwrap();
        assert!(
            matches!(
                decoded,
                Message::Divergence {
                    probe_count: Some(9),
                    definitions: Some(_),
                    register: None,
                    ..
                }
            ),
            "malformed register reply must drop only register: {decoded:?}"
        );
    }

    #[tokio::test]
    async fn notify_round_trips_and_protocol_8_refuses_protocol_7() {
        assert_eq!(PROTOCOL, 8);
        assert_eq!(SCHEMA, 19, "0.75.0 pairs protocol 8 with storage schema 19");

        let fault = release_fault(Some(7));
        assert!(
            fault.contains("cluster protocol 8 (KimmyDB 0.67.0)")
                && fault.contains("cluster protocol 7"),
            "{fault}"
        );

        let origin = NodeId::from_bytes([0x42; 16]);
        let hlc = Hlc::new(1_700_000_000_000, 7);
        let msg = Message::Notify { origin, hlc };
        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();
        let decoded = read_frame(&mut buf.as_slice()).await.unwrap();
        assert_eq!(decoded, msg);

        // Large frames (> 16 KiB) bypass the small-frame coalescing copy and still round-trip.
        let large = Message::Fault("x".repeat(20 * 1024));
        let mut large_buf = Vec::new();
        write_frame(&mut large_buf, &large).await.unwrap();
        let large_decoded = read_frame(&mut large_buf.as_slice()).await.unwrap();
        assert_eq!(large_decoded, large);
    }
}
