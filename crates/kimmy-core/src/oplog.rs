//! Oplog entries and change-stream resume tokens.
//!
//! The oplog is the spine of KimmyDB. Every mutation appends exactly one entry,
//! and three independent subsystems consume the same log:
//!
//! 1. change streams (WebSocket subscribers, resumable by token),
//! 2. the auto-embedding pipeline (an internal subscriber), and
//! 3. cluster anti-entropy (peers pull ranges they are missing).
//!
//! Building the log once and reusing it three times is why single-instance
//! change streams work here at all — the log exists whether or not the node is
//! part of a cluster, rather than being a byproduct of replication.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::hlc::{HLC_ENCODED_LEN, Hlc, Stamp};
use crate::ids::{CollectionId, DocId};
use crate::origin::Origin;
use crate::version::VersionVector;

/// What kind of mutation an oplog entry describes.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OpKind {
    Insert,
    /// A partial modification via update operators.
    Update,
    /// A whole-document overwrite.
    Replace,
    Delete,
    /// **Legacy.** A collection was created, dropped, or reconfigured, with no
    /// payload saying which or naming it.
    ///
    /// Still decoded so that oplogs written before schema changes replicated
    /// keep loading, but never written again — and it cannot be applied by a
    /// peer, because it identifies nothing. Superseded by the operations below.
    Collection,
    /// Merging a replicated write broke a unique constraint.
    ///
    /// Not a mutation — it describes something that *happened to* the data
    /// rather than a change to it. It lives in the oplog anyway because that is
    /// the only path to a change stream, and because being durable and
    /// resumable is the whole point: a violation nobody was connected to
    /// witness is barely better than a silent one.
    ///
    /// Carries no `doc_id`; the colliding ids are in the body. **Must not be
    /// replicated** — every node detects its own violations at its own merge
    /// time, so shipping these to peers would double-report. See
    /// [`crate::UniqueViolationDetail`].
    UniqueViolation,
    /// A collection was created. Body: [`crate::CollectionRef`].
    CreateCollection,
    /// A collection was dropped. Body: [`crate::CollectionRef`].
    DropCollection,
    /// An index was created. Body: [`crate::IndexCreate`].
    CreateIndex,
    /// An index was dropped. Body: [`crate::IndexDrop`].
    DropIndex,
    /// Auto-embedding was configured or turned off. Body: [`crate::VectorSet`].
    ConfigureVectors,
    /// LLM-maintained summaries were configured or turned off. Body: [`crate::SummarySet`].
    ConfigureSummaries,
    /// A collection's validator was set, replaced or removed. Body:
    /// [`crate::ValidatorSet`].
    ConfigureValidator,
    /// This member filed a document unkeyed under an index. Body:
    /// [`crate::UnkeyedDocumentDetail`].
    ///
    /// Not a mutation, and local like [`OpKind::UniqueViolation`]: every
    /// member that files the document unkeyed reports it under its own stamp,
    /// so it **must not be replicated**. Carries no `doc_id`; the document is
    /// named in the body.
    UnkeyedDocument,
    /// A member holds a loss record the join detected (a `conflictResolved`): the key `(kind, path, loser
    /// stamp)` and the loser's value, cut. Body: a records-only merge state, see
    /// [`crate::merge_state::MergeState::encode_loss_record`]. It carries the document it is about (`doc_id`).
    ///
    /// Not a mutation of the document, and **replicated**, unlike [`OpKind::UniqueViolation`] and
    /// [`OpKind::UnkeyedDocument`]: its stamp is a fresh stamp of the appending member, so it is served from the
    /// oplog in windows and snapshots like a write, and a member that receives one relays it. It is the carrier
    /// of a record to a member that takes the record by no other route.
    LossRecord,
    /// A logical collection name was bound to a physical collection (ADR-272). Body:
    /// [`crate::CollectionBind`]. A schema change: replicated, decided by the schema-change
    /// dispatch.
    BindCollection,
    /// A writer gave up a stage it never bound (ADR-272). Body: [`crate::StageAbandon`]. A schema
    /// change, replicated like [`OpKind::BindCollection`].
    AbandonStage,
    /// A write a swap made late was lost, and a member reports it (ADR-272). Body:
    /// [`crate::OutLoss`]. Not a document write and not a schema change, and not one of
    /// [`OpKind::LossRecord`]'s merge-state records: a record kind of its own, replicated, relayed
    /// and applied to no document.
    OutLossRecord,
    /// A swap's loss record entered this member's state (ADR-272, decision 8): by its own mint, by a
    /// record taken in position, or at the burial of the physical a record waited for. Body: the
    /// record's [`crate::OutLoss`]; `collection` is the logical name's id and `doc_id` the
    /// document's `_id`, as in the record.
    ///
    /// Local like [`OpKind::UnkeyedDocument`]: each member tells of the records that enter its own
    /// state under its own stamp, once per record, so it **must not be replicated**. A replicated
    /// record's arrival is never what tells of it.
    OutReplaced,
    /// A replacing `$out` binding took effect and became visible on this member (ADR-272, decision
    /// 10): carries [`crate::CollectionReplacedDetail`] naming the logical collection and the
    /// binding's stamp; `collection` is the logical name's id and `doc_id` is `None`.
    ///
    /// Local like [`OpKind::UnkeyedDocument`] and [`OpKind::OutReplaced`]: each member records the
    /// flips that become visible on it under its own stamp so database- and cluster-scoped change
    /// streams deliver a non-terminal `collectionReplaced` event, and it **must not be
    /// replicated** or delivered to webhooks.
    CollectionReplaced,
}

impl OpKind {
    /// Whether this entry describes a schema change rather than a document.
    pub fn is_ddl(self) -> bool {
        matches!(
            self,
            Self::CreateCollection
                | Self::DropCollection
                | Self::CreateIndex
                | Self::DropIndex
                | Self::ConfigureVectors
                | Self::ConfigureSummaries
                | Self::ConfigureValidator
                | Self::BindCollection
                | Self::AbandonStage
        )
    }

    /// Whether this entry is a swap's loss record ([`OpKind::OutLossRecord`]): replicated like a
    /// write, applied to no document, and not a [`OpKind::LossRecord`].
    pub fn is_out_loss_record(self) -> bool {
        matches!(self, Self::OutLossRecord)
    }

    /// Whether this entry carries a loss record ([`OpKind::LossRecord`]): replicated like a write, applied to no
    /// document.
    pub fn is_loss_record(self) -> bool {
        matches!(self, Self::LossRecord)
    }

    /// Whether this entry is a member's own observation of its data, written
    /// to the oplog so change streams carry it, and never shipped to a peer.
    pub fn is_local_observation(self) -> bool {
        matches!(
            self,
            Self::UniqueViolation
                | Self::UnkeyedDocument
                | Self::OutReplaced
                | Self::CollectionReplaced
        )
    }

    /// Whether this entry carries a document change to merge.
    pub fn is_document(self) -> bool {
        matches!(self, Self::Insert | Self::Update | Self::Replace | Self::Delete)
    }
}

/// One durable, totally-ordered record of a mutation.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub struct OplogEntry {
    pub stamp: Stamp,
    pub kind: OpKind,
    pub collection: CollectionId,
    /// Absent only for [`OpKind::Collection`] entries.
    pub doc_id: Option<DocId>,
    /// Full post-image, BSON-encoded. Absent for deletes.
    ///
    /// We store the whole document rather than a diff: it makes replication
    /// application idempotent and order-independent (just compare stamps and
    /// overwrite), and it lets change-stream subscribers get `fullDocument`
    /// without a second read.
    ///
    /// **`serde_bytes` is load-bearing, not tidiness.** Serde encodes a bare
    /// `Vec<u8>` as an array of int32s — one BSON element, with its own index
    /// key, per byte — which made a replicated document about twelve times its
    /// own size. A 1 MiB document became a 12.5 MiB entry, so a batch reached
    /// the 64 MiB frame limit at roughly 5 MiB of real data. As binary it is
    /// the document's own length plus a few bytes.
    #[serde(with = "serde_bytes")]
    pub body: Option<Vec<u8>>,
    /// The writer's merge state of the document after this write, in the compact form, for an
    /// entry of a `field` collection: what a rewind joins and what a member that applies the
    /// entry joins into its own state. `None` for a `document` collection's entry, which then
    /// encodes to the bytes it always did, on the wire and in the table, but for an expiry's delete: that names the version
    /// it was decided on ([`crate::Place::meta`]). Binary, for the same reason as `body`.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "serde_bytes")]
    pub meta: Option<Vec<u8>>,
}

impl OplogEntry {
    /// Where the version that the entry left stands in a `document` collection. The entry of a delete must have been read with
    /// its `meta`, or with what of it names a version.
    pub fn place(&self) -> crate::Place {
        match self.kind {
            OpKind::Delete => crate::Place::of_delete(self.stamp, self.meta.as_deref()),
            _ => crate::Place::at(self.stamp),
        }
    }

    pub fn resume_token(&self) -> ResumeToken {
        ResumeToken::from_stamp(self.stamp)
    }

    pub fn document(&self) -> Result<Option<bson::Document>> {
        match &self.body {
            Some(bytes) => Ok(Some(crate::document_of_body(bytes)?)),
            None => Ok(None),
        }
    }
}

/// An opaque cursor into a change stream.
///
/// Clients treat this as a blob. It names the last delivered entry by stamp,
/// and, on a token a 0.30.0 or later member issued, also carries
/// [`Issued`]: which member delivered it, and how far that member's stream had
/// delivered each origin (ADR-173).
///
/// Both are needed because a stream follows a member's *arrival* order, and
/// every member orders the same writes differently. On the member that issued
/// it, the stamp names a position in that order, which is exact. Anywhere else
/// that position means nothing, so a member resumes from the vector instead.
///
/// A token without `issued` is a position inside a process, which a background
/// consumer (the vector worker) records and resumes from. No member issues one to
/// a client, and a client's is refused ([`ResumeToken::decode_client`]).
///
/// The entry is named by its full stamp (`hlc`, and the [`Origin`] that wrote it: node and
/// epoch), and every origin in the token, the issuer's included, is a node **and an epoch**.
#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct ResumeToken {
    pub hlc: Hlc,
    pub origin: Origin,
    pub issued: Option<Issued>,
}

/// Who issued a resume token, and what their stream had delivered.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Issued {
    /// The member whose stream delivered the token's entry, as the origin it wrote under at the
    /// time. After a restore the same node has a different arrival order under a new epoch, so
    /// a token issued before it names an origin that is no longer this member's, and is not
    /// trusted as an exact position.
    pub by: Origin,
    /// Per origin, a stamp at or below which the issuing member's stream had
    /// taken every entry that member holds — delivered it, or passed over it
    /// as out of scope — when the token was issued (ADR-173).
    pub delivered: VersionVector,
    /// The issuing member's retention pass, read in the transaction of the batch the token's entry came from (fault 18,
    /// ADR-275). A resume from the member's own token is judged on the passes after it alone: a removal made before it
    /// is one the stream that issued it was allowed to read over. Never a number read later: a pass between the batch's
    /// read and the token's making was judged by nobody. 0 judges a resume on every removal.
    pub pass: u64,
    /// For a collection stream's token (R2): the issuing member's clock when the FIRST stream of this chain
    /// was opened. A resume is refused where it is at or before the member's mark. `None` on any other stream's token,
    /// which is judged by its own stamp.
    pub opened: Option<Hlc>,
    /// For a collection stream's token (R3): the lowest stamp its chain delivered for the collection,
    /// creations apart. Carried, and not yet read.
    pub lowest: Option<Hlc>,
    /// **H** (N1): on a SHOWN stream's token, a vector at or above every write that shaped a document its client
    /// was shown. A member serves a resume from another member's token only once its witnessed vector holds it, and
    /// answers "not yet" until then. `None` on the WAKE-UP reader's token; empty on a SHOWN chain that showed nothing,
    /// which asks for nothing. A token with none is judged by its delivered vector.
    pub h: Option<VersionVector>,
    /// **`endedThrough`**: on a keeping webhook's token, the latest removal time T its receiver was told of, by a
    /// collection's `invalidate` it accepted. Its member sends no entry of the collection stamped at or below it.
    /// `None`: nothing told, and on every stream's token.
    pub ended_through: Option<Hlc>,
    /// **`heldTold`**: on a keeping webhook's token, per origin, the highest write held as state (and not as an entry)
    /// that an `invalidate` its receiver accepted told of. A member plans a notice only for state above this and above
    /// the place it plans from (this token's delivered vector, joined with what quiet passes covered of it and lowered to
    /// the pass's cap). Empty: none told, and on every stream's token.
    pub held_told: VersionVector,
    /// **The mark times told**: on a keeping webhook's token, per member (the origin it writes under), the time of that
    /// member's own mark of the collection that an `invalidate` its receiver accepted told of. A member's times are its
    /// own clock's, so each is compared only with the same member's. A point-in-time rewind its receiver was told of is
    /// named here too, by the origin the rewound store got, at the start of that origin's epoch. Empty: none told, and on
    /// every stream's token.
    pub mark_told: VersionVector,
    /// **Tell the drop again**: on a keeping webhook's token, a read-again was built by a member whose own removal of the
    /// collection was not yet through the removal time the receiver had been told of. The member that completes that
    /// removal owes the drop's `invalidate` once more, which clears it. `false` on every stream's token.
    pub drop_again: bool,
}

/// A single-stamp token: the stamp's key form, `hlc ‖ node ‖ epoch`.
const SINGLE_STAMP_LEN: usize = Stamp::KEY_LEN;

/// The first byte of an issued token. A single-stamp token has no version
/// byte, and is told apart by its length, which no issued token can have.
/// Version 4 carried the retention pass (fault 18); version 5 adds, after the delivered vector, a flag byte and the
/// v5 fields it names. Two versions are read: this one and [`PREVIOUS_RELEASE_VERSION`].
const ISSUED_VERSION: u8 = 5;

/// The issued version the previous release wrote, which this build reads as well as its own (ADR-286): a stream client or
/// webhook receiver upgraded with its cluster resumes where it stood. A build that raises [`ISSUED_VERSION`] sets this to
/// the version it replaces and keeps a decode of it, for one release.
const PREVIOUS_RELEASE_VERSION: u8 = 5;

/// The first bytes of an issued token [`ResumeToken::decode`] reads.
const READS: [u8; 2] = [PREVIOUS_RELEASE_VERSION, ISSUED_VERSION];

// [`ResumeToken::decode`] has one decoder, for the layout of [`ISSUED_VERSION`]. A build that raises the version adds a
// decoder for the one it replaces, branching on the version byte, and drops this.
const _: () = assert!(
    PREVIOUS_RELEASE_VERSION == ISSUED_VERSION,
    "a token of the previous release's version needs its own decoder"
);

/// The flag byte's bits: which of the v5 fields follow, in this order, then `endedThrough`, then the vector of what
/// was told of state held (`heldTold`) and the vector of mark times told, each a count and its origins as `h` is.
/// [`HAS_AGAIN`] has no field after it: the bit is the whole of "tell the drop again".
const HAS_OPENED: u8 = 1;
const HAS_LOWEST: u8 = 2;
const HAS_H: u8 = 4;
const HAS_ENDED: u8 = 8;
const HAS_HELD_TOLD: u8 = 16;
const HAS_MARK_TOLD: u8 = 32;
const HAS_AGAIN: u8 = 64;
const FLAGS: u8 =
    HAS_OPENED | HAS_LOWEST | HAS_H | HAS_ENDED | HAS_HELD_TOLD | HAS_MARK_TOLD | HAS_AGAIN;

/// `version ‖ hlc ‖ node ‖ epoch ‖ issued-by (node ‖ epoch) ‖ pass (u64, big-endian) ‖ origin count (u16, big-endian)`.
const ISSUED_HEADER_LEN: usize = 1 + Stamp::KEY_LEN + Origin::LEN + 8 + 2;

/// One origin of the delivered vector: `node ‖ epoch ‖ hlc`.
const ORIGIN_LEN: usize = Origin::LEN + HLC_ENCODED_LEN;

/// The most origins a token may name. A cluster's vector has one per member
/// epoch that ever wrote; the bound keeps a token a string a query parameter can
/// carry and refuses a forged one that asks for an unbounded decode.
pub const MAX_TOKEN_ORIGINS: usize = 1024;

impl ResumeToken {
    /// A single-stamp token, with no issuing member.
    pub fn new(hlc: Hlc, origin: Origin) -> Self {
        Self { hlc, origin, issued: None }
    }

    /// A single-stamp token naming `stamp`, with no issuing member.
    pub fn from_stamp(stamp: Stamp) -> Self {
        Self::new(stamp.hlc, stamp.origin())
    }

    /// The token a member's stream issues for the entry stamped `stamp`, with no retention pass (0): a resume from it on
    /// its issuer is judged on every removal. A stream sets the pass of its batch with [`Self::in_pass`].
    pub fn issued(stamp: Stamp, by: Origin, delivered: VersionVector) -> Self {
        Self {
            hlc: stamp.hlc,
            origin: stamp.origin(),
            issued: Some(Issued {
                by,
                delivered,
                pass: 0,
                opened: None,
                lowest: None,
                h: None,
                ended_through: None,
                held_told: VersionVector::new(),
                mark_told: VersionVector::new(),
                drop_again: false,
            }),
        }
    }

    /// This token with its chain's `opened` and `lowest`. A token with no issuer is returned as it is.
    pub fn in_chain(mut self, opened: Option<Hlc>, lowest: Option<Hlc>) -> Self {
        if let Some(issued) = &mut self.issued {
            issued.opened = opened;
            issued.lowest = lowest;
        }
        self
    }

    /// This token with its stream's H (N1). A token with no issuer is returned as it is.
    pub fn in_h(mut self, h: Option<VersionVector>) -> Self {
        if let Some(issued) = &mut self.issued {
            issued.h = h;
        }
        self
    }

    /// This token with the removal time its receiver was told of. A token with no issuer is returned as it is.
    pub fn in_ended_through(mut self, ended_through: Option<Hlc>) -> Self {
        if let Some(issued) = &mut self.issued {
            issued.ended_through = ended_through;
        }
        self
    }

    /// This token with what its receiver was told of state held (`held_told`), of each member's mark (`mark_told`), and
    /// whether the drop is to be told again (`drop_again`). A token with no issuer is returned as it is.
    pub fn in_span_told(
        mut self,
        held_told: VersionVector,
        mark_told: VersionVector,
        drop_again: bool,
    ) -> Self {
        if let Some(issued) = &mut self.issued {
            issued.held_told = held_told;
            issued.mark_told = mark_told;
            issued.drop_again = drop_again;
        }
        self
    }

    /// This token with its issuer's retention pass `pass`. A token with no issuer is returned as it is.
    pub fn in_pass(mut self, pass: u64) -> Self {
        if let Some(issued) = &mut self.issued {
            issued.pass = pass;
        }
        self
    }

    pub fn to_stamp(&self) -> Stamp {
        Stamp::new(self.hlc, self.origin.node, self.origin.epoch)
    }

    /// The exclusive lower bound for a `resume_after` scan.
    ///
    /// Returning the *successor* rather than the token itself is what makes
    /// resumption deliver each event exactly once — resuming at the token would
    /// redeliver the last event the client already saw.
    pub fn exclusive_start(&self) -> Hlc {
        self.hlc.successor()
    }

    pub fn encode(&self) -> String {
        let Some(issued) = &self.issued else {
            return URL_SAFE_NO_PAD.encode(self.to_stamp().to_key_bytes());
        };
        let origins = issued.delivered.len().min(MAX_TOKEN_ORIGINS);
        let mut buf = Vec::with_capacity(ISSUED_HEADER_LEN + origins * ORIGIN_LEN);
        buf.push(ISSUED_VERSION);
        buf.extend_from_slice(&self.to_stamp().to_key_bytes());
        buf.extend_from_slice(&issued.by.to_bytes());
        buf.extend_from_slice(&issued.pass.to_be_bytes());
        // `origins` fits: MAX_TOKEN_ORIGINS is below u16::MAX.
        buf.extend_from_slice(&(origins as u16).to_be_bytes());
        // A vector iterates in origin order, which is what `decode` requires.
        for (origin, hlc) in issued.delivered.iter().take(origins) {
            buf.extend_from_slice(&origin.to_bytes());
            buf.extend_from_slice(&hlc.to_bytes());
        }
        // Version 5's tail: which fields follow, then each that does.
        let flags = u8::from(issued.opened.is_some()) * HAS_OPENED
            + u8::from(issued.lowest.is_some()) * HAS_LOWEST
            + u8::from(issued.h.is_some()) * HAS_H
            + u8::from(issued.ended_through.is_some()) * HAS_ENDED
            + u8::from(!issued.held_told.is_empty()) * HAS_HELD_TOLD
            + u8::from(!issued.mark_told.is_empty()) * HAS_MARK_TOLD
            + u8::from(issued.drop_again) * HAS_AGAIN;
        buf.push(flags);
        for hlc in [issued.opened, issued.lowest].into_iter().flatten() {
            buf.extend_from_slice(&hlc.to_bytes());
        }
        if let Some(h) = &issued.h {
            let named = h.len().min(MAX_TOKEN_ORIGINS);
            buf.extend_from_slice(&(named as u16).to_be_bytes());
            for (origin, hlc) in h.iter().take(named) {
                buf.extend_from_slice(&origin.to_bytes());
                buf.extend_from_slice(&hlc.to_bytes());
            }
        }
        if let Some(ended) = issued.ended_through {
            buf.extend_from_slice(&ended.to_bytes());
        }
        // A vector is cut at `MAX_TOKEN_ORIGINS`, as `h` is. A cut `heldTold` names fewer origins than were told, so the
        // notice for an origin left out is owed again at every pass: a cluster that large is outside what a token holds.
        for told in [&issued.held_told, &issued.mark_told] {
            if !told.is_empty() {
                let named = told.len().min(MAX_TOKEN_ORIGINS);
                buf.extend_from_slice(&(named as u16).to_be_bytes());
                for (origin, hlc) in told.iter().take(named) {
                    buf.extend_from_slice(&origin.to_bytes());
                    buf.extend_from_slice(&hlc.to_bytes());
                }
            }
        }
        URL_SAFE_NO_PAD.encode(buf)
    }

    /// A token a client handed back: one a member issued, with its `issued`.
    ///
    /// The single-stamp form (`hlc ‖ node ‖ epoch`, 44 bytes) names a position with no
    /// issuer and is never issued to a client. It is refused here as any other malformed
    /// token is, with the same error. [`Self::decode`] still reads it, as a position a
    /// member keeps for itself can be of that form. A token of an earlier layout (26 bytes
    /// single, or an issued token of version 2) is refused by both.
    pub fn decode_client(s: &str) -> Result<Self> {
        let token = Self::decode(s)?;
        if token.issued.is_none() {
            return Err(Error::MalformedResumeToken);
        }
        Ok(token)
    }

    pub fn decode(s: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| Error::MalformedResumeToken)?;
        if raw.len() == SINGLE_STAMP_LEN {
            return Ok(Self::new(hlc_at(&raw, 0), origin_at(&raw, HLC_ENCODED_LEN)));
        }
        if raw.len() < ISSUED_HEADER_LEN || !READS.contains(&raw[0]) {
            return Err(Error::MalformedResumeToken);
        }
        let hlc = hlc_at(&raw, 1);
        let origin = origin_at(&raw, 1 + HLC_ENCODED_LEN);
        let by = origin_at(&raw, 1 + Stamp::KEY_LEN);
        let pass_at = 1 + Stamp::KEY_LEN + Origin::LEN;
        let mut pass = [0u8; 8];
        pass.copy_from_slice(&raw[pass_at..pass_at + 8]);
        let pass = u64::from_be_bytes(pass);
        let count_at = ISSUED_HEADER_LEN - 2;
        let origins = u16::from_be_bytes([raw[count_at], raw[count_at + 1]]) as usize;
        let tail = ISSUED_HEADER_LEN + origins * ORIGIN_LEN;
        if origins > MAX_TOKEN_ORIGINS || raw.len() <= tail {
            return Err(Error::MalformedResumeToken);
        }
        let delivered = vector_at(&raw, ISSUED_HEADER_LEN, origins)?;
        // Version 5's tail: a flag byte, then the fields it names, and nothing after.
        let flags = raw[tail];
        if flags & !FLAGS != 0 {
            return Err(Error::MalformedResumeToken);
        }
        let mut at = tail + 1;
        let mut take_hlc = |present: bool| -> Result<Option<Hlc>> {
            if !present {
                return Ok(None);
            }
            if raw.len() < at + HLC_ENCODED_LEN {
                return Err(Error::MalformedResumeToken);
            }
            let hlc = hlc_at(&raw, at);
            at += HLC_ENCODED_LEN;
            Ok(Some(hlc))
        };
        let opened = take_hlc(flags & HAS_OPENED != 0)?;
        let lowest = take_hlc(flags & HAS_LOWEST != 0)?;
        let h = if flags & HAS_H != 0 {
            if raw.len() < at + 2 {
                return Err(Error::MalformedResumeToken);
            }
            let named = u16::from_be_bytes([raw[at], raw[at + 1]]) as usize;
            at += 2;
            if named > MAX_TOKEN_ORIGINS || raw.len() < at + named * ORIGIN_LEN {
                return Err(Error::MalformedResumeToken);
            }
            let h = vector_at(&raw, at, named)?;
            at += named * ORIGIN_LEN;
            Some(h)
        } else {
            None
        };
        let ended_through = if flags & HAS_ENDED != 0 {
            if raw.len() < at + HLC_ENCODED_LEN {
                return Err(Error::MalformedResumeToken);
            }
            let hlc = hlc_at(&raw, at);
            at += HLC_ENCODED_LEN;
            Some(hlc)
        } else {
            None
        };
        let mut take_told = |present: bool| -> Result<VersionVector> {
            if !present {
                return Ok(VersionVector::new());
            }
            if raw.len() < at + 2 {
                return Err(Error::MalformedResumeToken);
            }
            let named = u16::from_be_bytes([raw[at], raw[at + 1]]) as usize;
            at += 2;
            if named == 0 || named > MAX_TOKEN_ORIGINS || raw.len() < at + named * ORIGIN_LEN {
                return Err(Error::MalformedResumeToken);
            }
            let told = vector_at(&raw, at, named)?;
            at += named * ORIGIN_LEN;
            Ok(told)
        };
        let held_told = take_told(flags & HAS_HELD_TOLD != 0)?;
        let mark_told = take_told(flags & HAS_MARK_TOLD != 0)?;
        let drop_again = flags & HAS_AGAIN != 0;
        if raw.len() != at {
            return Err(Error::MalformedResumeToken);
        }
        let issued = Issued {
            by,
            delivered,
            pass,
            opened,
            lowest,
            h,
            ended_through,
            held_told,
            mark_told,
            drop_again,
        };
        Ok(Self { hlc, origin, issued: Some(issued) })
    }
}

/// `count` origins of a vector from `at`, each `node ‖ epoch ‖ hlc`, strictly ascending as `encode` writes them: a
/// repeated origin would be a token that says two things about one member. The caller checked the bytes are there.
fn vector_at(raw: &[u8], at: usize, count: usize) -> Result<VersionVector> {
    let mut vector = VersionVector::new();
    let mut previous: Option<Origin> = None;
    for i in 0..count {
        let start = at + i * ORIGIN_LEN;
        let origin = origin_at(raw, start);
        if previous.is_some_and(|p| p >= origin) {
            return Err(Error::MalformedResumeToken);
        }
        previous = Some(origin);
        vector.insert(origin, hlc_at(raw, start + Origin::LEN));
    }
    Ok(vector)
}

fn hlc_at(raw: &[u8], at: usize) -> Hlc {
    let mut bytes = [0u8; HLC_ENCODED_LEN];
    bytes.copy_from_slice(&raw[at..at + HLC_ENCODED_LEN]);
    Hlc::from_bytes(bytes)
}

fn origin_at(raw: &[u8], at: usize) -> Origin {
    let mut bytes = [0u8; Origin::LEN];
    bytes.copy_from_slice(&raw[at..at + Origin::LEN]);
    Origin::from_bytes(bytes)
}

impl std::fmt::Display for ResumeToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.encode())
    }
}

impl From<ResumeToken> for String {
    fn from(t: ResumeToken) -> Self {
        t.encode()
    }
}

impl TryFrom<String> for ResumeToken {
    type Error = Error;

    fn try_from(s: String) -> Result<Self> {
        ResumeToken::decode(&s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Epoch;
    use crate::ids::NodeId;

    fn origin(node: u8, epoch: u64) -> Origin {
        Origin::new(NodeId::from_bytes([node; 16]), Epoch::from_u64(epoch))
    }

    fn token() -> ResumeToken {
        ResumeToken::new(Hlc::new(1_700_000_000_000, 42), origin(9, 4))
    }

    /// A token the previous release issued, to a change stream of one collection: what a client upgraded with its cluster
    /// hands back.
    const PREVIOUS_RELEASE_TOKEN: &str = concat!(
        "BQAAAaJ1nT3eAADfoQdFy8VC0b6fZM0gc8r2AAABonWdPDIAANv1Bx0izaWO36EHRcvFQtG-n2TNIHPK9gAAAaJ1nTwyAADb",
        "9QcdIs2ljgAAAAAAAAAAAAHfoQdFy8VC0b6fZM0gc8r2AAABonWdPDIAANv1Bx0izaWOAAABonWdPdsAAAcAAAGidZ093QAA",
        "AAABonWdPd4AAAAB36EHRcvFQtG-n2TNIHPK9gAAAaJ1nTwyAADb9QcdIs2ljgAAAaJ1nT3eAAA",
    );

    /// What a change stream and a webhook show is what was stored, also where it spells a value in extended JSON.
    #[test]
    fn an_entrys_document_is_the_one_that_was_stored() {
        let stored = bson::doc! {
            "_id": 1,
            "a": { "$code": "f()" },
            "b": [{ "$oid": "674500000000000000000001", "x": 1 }],
        };
        let body = bson::serialize_to_vec(&stored).unwrap();
        let entry = OplogEntry {
            stamp: Stamp::new(Hlc::new(5, 0), NodeId::from_bytes([1; 16]), Epoch::ZERO),
            kind: OpKind::Insert,
            collection: crate::CollectionId(1),
            doc_id: Some(DocId::Int64(1)),
            body: Some(body.clone()),
            meta: None,
        };
        assert_eq!(entry.document().unwrap(), Some(stored));
        assert_eq!(
            crate::swap::document_image(&body),
            Some((body, false)),
            "nor does a loss record's image change it"
        );
    }

    /// A token the previous release issued is read, and reads as what this build would issue for it (ADR-286).
    #[test]
    fn a_token_the_previous_release_issued_is_read() {
        let token = ResumeToken::decode_client(PREVIOUS_RELEASE_TOKEN)
            .expect("the previous release's token");
        assert!(READS.contains(&PREVIOUS_RELEASE_VERSION) && READS.contains(&ISSUED_VERSION));
        let issued = token.issued.as_ref().expect("an issued token");
        assert_eq!(issued.by, token.origin, "issued by the member that wrote its entry");
        assert_eq!(token.encode(), PREVIOUS_RELEASE_TOKEN, "read whole");
    }

    #[test]
    fn a_loss_record_is_replicated_and_is_no_document_and_no_schema_change() {
        let loss = OpKind::LossRecord;
        assert!(loss.is_loss_record(), "it is what it is");
        assert!(!loss.is_document(), "it merges into no document");
        assert!(!loss.is_ddl(), "it changes no schema");
        assert!(
            !loss.is_local_observation(),
            "it is replicated: a local observation is never served to a peer, and this one must be"
        );
        for other in [
            OpKind::Insert,
            OpKind::Update,
            OpKind::Replace,
            OpKind::Delete,
            OpKind::Collection,
            OpKind::UniqueViolation,
            OpKind::CreateCollection,
            OpKind::DropCollection,
            OpKind::CreateIndex,
            OpKind::DropIndex,
            OpKind::ConfigureVectors,
            OpKind::ConfigureSummaries,
            OpKind::ConfigureValidator,
            OpKind::UnkeyedDocument,
            OpKind::BindCollection,
            OpKind::AbandonStage,
            OpKind::OutLossRecord,
        ] {
            assert!(!other.is_loss_record(), "{other:?} is not a loss record");
        }
    }

    #[test]
    fn the_swap_kinds_are_what_they_are() {
        // A bind and an abandon are schema changes: they take the schema-change dispatch, whose first
        // step is the clock bound.
        for kind in [OpKind::BindCollection, OpKind::AbandonStage] {
            assert!(kind.is_ddl(), "{kind:?} is decided by the schema-change dispatch");
            assert!(!kind.is_document() && !kind.is_loss_record() && !kind.is_out_loss_record());
            assert!(!kind.is_local_observation(), "{kind:?} is replicated");
        }
        // A swap's loss record is its own kind: not a document write, not a schema change and not a
        // Q7 loss record, which a Q7 consumer would read as merge-state bytes.
        let loss = OpKind::OutLossRecord;
        assert!(loss.is_out_loss_record());
        assert!(!loss.is_ddl() && !loss.is_document() && !loss.is_loss_record());
        assert!(!loss.is_local_observation(), "it is replicated");
        for other in
            [OpKind::Insert, OpKind::LossRecord, OpKind::CreateCollection, OpKind::DropCollection]
        {
            assert!(!other.is_out_loss_record(), "{other:?} is not a swap's loss record");
        }
    }

    /// A swap's loss record that enters this member's state is told by an observation of this member's own: never served to a
    /// peer, not a document write, not a schema change and not a loss record of either kind.
    #[test]
    fn an_out_replaced_is_this_members_own_observation() {
        let told = OpKind::OutReplaced;
        assert!(told.is_local_observation(), "it is never served to a peer");
        assert!(!told.is_document() && !told.is_ddl(), "it changes no document and no schema");
        assert!(
            !told.is_loss_record() && !told.is_out_loss_record(),
            "it carries no record onward"
        );
    }

    #[test]
    fn a_collection_replaced_is_this_members_own_observation() {
        let told = OpKind::CollectionReplaced;
        assert!(told.is_local_observation(), "it is never served to a peer");
        assert!(!told.is_document() && !told.is_ddl(), "it changes no document and no schema");
        assert!(
            !told.is_loss_record() && !told.is_out_loss_record(),
            "it carries no record onward"
        );
    }

    /// The names a kind has on the wire (serde, camel case). A rename is a protocol change.
    #[test]
    fn the_swap_kinds_have_these_wire_names() {
        #[derive(Serialize, Deserialize, PartialEq, Debug)]
        struct K {
            kind: OpKind,
        }
        for (kind, name) in [
            (OpKind::BindCollection, "bindCollection"),
            (OpKind::AbandonStage, "abandonStage"),
            (OpKind::OutLossRecord, "outLossRecord"),
            (OpKind::OutReplaced, "outReplaced"),
            (OpKind::CollectionReplaced, "collectionReplaced"),
        ] {
            let bytes = bson::serialize_to_vec(&K { kind }).unwrap();
            let doc: bson::Document = bson::deserialize_from_slice(&bytes).unwrap();
            assert_eq!(doc.get_str("kind").unwrap(), name);
            assert_eq!(bson::deserialize_from_slice::<K>(&bytes).unwrap(), K { kind });
        }
    }

    #[test]
    fn token_round_trips() {
        let t = token();
        assert_eq!(ResumeToken::decode(&t.encode()).unwrap(), t);
    }

    #[test]
    fn token_is_url_safe() {
        let encoded = token().encode();
        assert!(
            encoded.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
            "token {encoded} must survive a query string unescaped"
        );
    }

    #[test]
    fn malformed_tokens_are_rejected() {
        assert!(ResumeToken::decode("not base64!!").is_err());
        // Right alphabet, wrong length.
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode([0u8; 8])).is_err());
    }

    #[test]
    fn resume_is_exclusive_of_the_token_itself() {
        let t = token();
        assert!(t.exclusive_start() > t.hlc, "resuming must not redeliver the last event");
    }

    fn issued_token() -> ResumeToken {
        let mut delivered = VersionVector::new();
        delivered.insert(origin(3, 1), Hlc::new(1_700_000_000_500, 1));
        delivered.insert(origin(9, 4), Hlc::new(1_700_000_000_000, 42));
        ResumeToken::issued(
            Stamp::new(
                Hlc::new(1_700_000_000_000, 42),
                NodeId::from_bytes([9; 16]),
                Epoch::from_u64(4),
            ),
            origin(5, 2),
            delivered,
        )
        .in_pass(7)
    }

    #[test]
    fn an_issued_token_round_trips_with_its_issuer_and_vector() {
        let t = issued_token();
        let back = ResumeToken::decode(&t.encode()).unwrap();
        assert_eq!(back, t);
        let issued = back.issued.unwrap();
        assert_eq!(issued.delivered.len(), 2);
        assert_eq!(issued.pass, 7, "the retention pass survives the round trip");
    }

    /// The single-stamp form: `hlc ‖ node ‖ epoch`, 44 bytes, no
    /// version byte. Built here from the layout rather than through `encode`,
    /// so a change to how a single-stamp token is written cannot also change
    /// what this test expects of one.
    #[test]
    fn a_single_stamp_token_is_refused_from_a_client_as_any_malformed_one_is() {
        let hlc = Hlc::new(1_700_000_000_000, 42);
        let node = NodeId::from_bytes([9; 16]);
        let epoch = Epoch::from_u64(7);
        let mut raw = Vec::new();
        raw.extend_from_slice(&hlc.to_bytes());
        raw.extend_from_slice(&node.to_bytes());
        raw.extend_from_slice(&epoch.0);
        let old = URL_SAFE_NO_PAD.encode(&raw);

        let refused = ResumeToken::decode_client(&old).unwrap_err();
        let garbage = ResumeToken::decode_client("not base64!!").unwrap_err();
        assert_eq!(refused.to_string(), garbage.to_string(), "the same error as a garbage token");
        assert!(matches!(refused, Error::MalformedResumeToken));

        // A token a member issues still resumes.
        let issued = issued_token();
        assert_eq!(ResumeToken::decode_client(&issued.encode()).unwrap(), issued);

        // And a process's own position is still read back from where it is
        // stored: the form is the vector worker's, not a client's.
        let position = ResumeToken::decode(&old).unwrap();
        assert_eq!(position.to_stamp(), Stamp::new(hlc, node, epoch));
        assert_eq!(position.issued, None);
        assert_eq!(position.encode(), old);
    }

    #[test]
    fn malformed_issued_tokens_are_rejected() {
        let raw = URL_SAFE_NO_PAD.decode(issued_token().encode()).unwrap();

        // the version before the epoch existed, the ones before the pass and v5's fields, and one nobody issues
        for version in [2, 3, 4, 6] {
            let mut wrong_version = raw.clone();
            wrong_version[0] = version;
            assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(wrong_version)).is_err());
        }

        let mut truncated = raw.clone();
        truncated.pop();
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(truncated)).is_err());

        // The two origins swapped: a vector names each member once, in order.
        let mut unsorted = raw.clone();
        let first = ISSUED_HEADER_LEN..ISSUED_HEADER_LEN + ORIGIN_LEN;
        let second = ISSUED_HEADER_LEN + ORIGIN_LEN..ISSUED_HEADER_LEN + 2 * ORIGIN_LEN;
        let (a, b) = (raw[first.clone()].to_vec(), raw[second.clone()].to_vec());
        unsorted[first].copy_from_slice(&b);
        unsorted[second].copy_from_slice(&a);
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(unsorted)).is_err());

        // A count past the bound, with the bytes to match it.
        let mut oversized = raw[..ISSUED_HEADER_LEN].to_vec();
        let count = (MAX_TOKEN_ORIGINS + 1) as u16;
        oversized[ISSUED_HEADER_LEN - 2..].copy_from_slice(&count.to_be_bytes());
        oversized.resize(ISSUED_HEADER_LEN + (MAX_TOKEN_ORIGINS + 1) * ORIGIN_LEN, 0);
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(oversized)).is_err());
    }

    #[test]
    fn tokens_serde_as_plain_strings() {
        // Clients see an opaque string, not a nested object.
        let json = serde_json::to_string(&token()).unwrap();
        assert!(json.starts_with('"'), "expected a JSON string, got {json}");
        let back: ResumeToken = serde_json::from_str(&json).unwrap();
        assert_eq!(back, token());
    }

    /// A token of the layout before epochs: 26 bytes single, or an issued token of version 2,
    /// is refused whole (the store and the cluster are wiped across the change).
    #[test]
    fn a_token_of_the_layout_before_epochs_is_refused() {
        let hlc = Hlc::new(1_700_000_000_000, 42);
        let mut single = Vec::new();
        single.extend_from_slice(&hlc.to_bytes());
        single.extend_from_slice(&[9; 16]);
        assert_eq!(single.len(), 26);
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&single)).is_err());
        assert!(ResumeToken::decode_client(&URL_SAFE_NO_PAD.encode(&single)).is_err());

        // version 2: version, hlc, node, by (node), count, then (node, hlc) per origin
        let mut v2 = vec![2u8];
        v2.extend_from_slice(&hlc.to_bytes());
        v2.extend_from_slice(&[9; 16]);
        v2.extend_from_slice(&[5; 16]);
        v2.extend_from_slice(&1u16.to_be_bytes());
        v2.extend_from_slice(&[3; 16]);
        v2.extend_from_slice(&hlc.to_bytes());
        assert!(ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&v2)).is_err());
        assert!(ResumeToken::decode_client(&URL_SAFE_NO_PAD.encode(&v2)).is_err());
    }

    /// Version 3, the version before a token carried its batch's retention pass (fault 18): refused whole, as
    /// malformed, by both reads, one version at a time as before. The token is a token of the present layout with its
    /// version byte set to 3, so it is refused for its version alone, not for its length.
    #[test]
    fn a_token_of_the_version_before_the_pass_number_is_refused() {
        let mut raw = URL_SAFE_NO_PAD.decode(issued_token().encode()).unwrap();
        raw[0] = 3;
        let v3 = URL_SAFE_NO_PAD.encode(&raw);

        assert!(ResumeToken::decode(&v3).is_err(), "CLAIM: a member's own read refuses it");
        assert!(
            matches!(ResumeToken::decode_client(&v3), Err(Error::MalformedResumeToken)),
            "CLAIM: and a client's, as malformed"
        );
    }

    /// ST-17's version leg: a token of version 4, the version before ST's fields, is refused whole, as malformed, by both
    /// reads. A token of the present layout with its version byte set to 4.
    #[test]
    fn a_token_of_the_version_before_sts_fields_is_refused() {
        let mut raw = URL_SAFE_NO_PAD.decode(issued_token().encode()).unwrap();
        raw[0] = 4;
        let v4 = URL_SAFE_NO_PAD.encode(&raw);

        assert!(ResumeToken::decode(&v4).is_err(), "CLAIM: a member's own read refuses it");
        assert!(
            matches!(ResumeToken::decode_client(&v4), Err(Error::MalformedResumeToken)),
            "CLAIM: and a client's, as malformed"
        );
    }

    /// ST-17 (R2; white-box, with the fix): version 5 round-trips `opened` and `lowest`, each alone, both and
    /// neither, with K1's pass number beside them; a byte of the tail out of place is malformed.
    #[test]
    fn a_tokens_chain_fields_round_trip_beside_its_pass() {
        let (opened, lowest) = (Hlc::new(1_700_000_000_100, 3), Hlc::new(1_700_000_000_050, 1));
        for (o, l) in
            [(None, None), (Some(opened), None), (None, Some(lowest)), (Some(opened), Some(lowest))]
        {
            let t = issued_token().in_chain(o, l);
            let back = ResumeToken::decode_client(&t.encode()).unwrap();
            assert_eq!(back, t, "CLAIM: the token round-trips ({o:?}, {l:?})");
            let issued = back.issued.unwrap();
            assert_eq!(
                (issued.opened, issued.lowest, issued.pass),
                (o, l, 7),
                "CLAIM: each field comes back where it was, beside the pass"
            );
        }
        let mut raw =
            URL_SAFE_NO_PAD.decode(issued_token().in_chain(Some(opened), None).encode()).unwrap();
        raw.push(0);
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&raw)).is_err(),
            "CLAIM: a byte after the fields the flag names is malformed"
        );
    }

    /// White-box: the span's two vectors, `heldTold` and the mark times told, round-trip each alone, both and neither, with
    /// the chain's `opened` and `lowest`, `endedThrough` and H beside them; so does the mark "tell the drop again", alone and
    /// beside the two vectors, the one flag with no field after it; a count of zero, a vector cut short, a byte after the
    /// mark and a bit nobody sets are malformed.
    #[test]
    fn a_tokens_span_fields_round_trip_beside_the_chain_the_removal_time_and_h() {
        let at = |named: &[(Origin, Hlc)]| {
            let mut vector = VersionVector::new();
            for (origin, hlc) in named {
                vector.insert(*origin, *hlc);
            }
            vector
        };
        let held = at(&[
            (origin(3, 1), Hlc::new(1_700_000_000_300, 2)),
            (origin(9, 4), Hlc::new(1_700_000_000_200, 5)),
        ]);
        let marks = at(&[(origin(9, 4), Hlc::new(1_700_000_000_400, 1))]);
        let h = at(&[(origin(3, 1), Hlc::new(1_700_000_000_100, 0))]);
        let ended = Hlc::new(1_700_000_000_050, 1);
        let beside = || {
            let (opened, lowest) = (Hlc::new(1_700_000_000_100, 3), Hlc::new(1_700_000_000_050, 1));
            issued_token()
                .in_chain(Some(opened), Some(lowest))
                .in_h(Some(h.clone()))
                .in_ended_through(Some(ended))
        };
        let with = |held_told: &VersionVector, mark_told: &VersionVector, again: bool| {
            let mut token = beside();
            if let Some(issued) = token.issued.as_mut() {
                issued.held_told = held_told.clone();
                issued.mark_told = mark_told.clone();
                issued.drop_again = again;
            }
            token
        };
        let none = VersionVector::new();
        for again in [false, true] {
            for (told, marked) in [(&none, &none), (&held, &none), (&none, &marks), (&held, &marks)]
            {
                let token = with(told, marked, again);
                let back = ResumeToken::decode_client(&token.encode())
                    .expect("CLAIM: a token with the mark is read");
                assert_eq!(
                    back, token,
                    "CLAIM: the token round-trips (held {told:?}, marks {marked:?}, again {again})"
                );
                let issued = back.issued.unwrap();
                let (held_told, mark_told) = (&issued.held_told, &issued.mark_told);
                assert_eq!(
                    (held_told, mark_told, issued.drop_again, issued.ended_through, issued.pass),
                    (told, marked, again, Some(ended), 7),
                    "CLAIM: each field comes back where it was, beside the chain and the removal"
                );
                assert_eq!(
                    issued.h.as_ref(),
                    Some(&h),
                    "CLAIM: H comes back beside the span and the mark"
                );
            }
        }

        // Neither: no flag bit of the span is set, and the token is as one without the fields (the bytes before them).
        assert_eq!(
            with(&none, &none, false).encode(),
            beside().encode(),
            "CLAIM: a token that was told nothing of the span writes nothing for it"
        );

        // The span alone, so that the bytes after the flag byte are its count and origins.
        let tail = ISSUED_HEADER_LEN + 2 * ORIGIN_LEN;
        let mut only = issued_token();
        if let Some(issued) = only.issued.as_mut() {
            issued.held_told = held.clone();
        }
        let raw = URL_SAFE_NO_PAD.decode(only.encode()).unwrap();
        assert_eq!(raw[tail], HAS_HELD_TOLD, "premise: the flag byte names `heldTold` alone");
        assert_eq!(
            raw.len(),
            tail + 1 + 2 + 2 * ORIGIN_LEN,
            "premise: its count and two origins follow the flag byte"
        );
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&raw)).is_ok(),
            "premise: the token reads"
        );

        // The mark alone, then beside `heldTold`: its bit is the whole of it, no byte follows.
        let mut again = issued_token();
        if let Some(issued) = again.issued.as_mut() {
            issued.drop_again = true;
        }
        let alone = URL_SAFE_NO_PAD.decode(again.encode()).unwrap();
        assert_eq!(alone[tail], HAS_AGAIN, "premise: the flag byte names the mark alone");
        assert_eq!(alone.len(), tail + 1, "premise: nothing follows the flag byte");
        let back = ResumeToken::decode_client(&again.encode())
            .expect("CLAIM: a token with the mark is read");
        assert_eq!(back, again, "CLAIM: the mark alone round-trips");
        let mut past_the_mark = alone;
        past_the_mark.push(0);
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&past_the_mark)).is_err(),
            "CLAIM: a byte after the mark, which has no field, is malformed"
        );
        if let Some(issued) = again.issued.as_mut() {
            issued.held_told = held.clone();
        }
        let beside_held = URL_SAFE_NO_PAD.decode(again.encode()).unwrap();
        assert_eq!(
            beside_held[tail],
            HAS_HELD_TOLD | HAS_AGAIN,
            "premise: the flag byte names `heldTold` and the mark"
        );
        assert_eq!(
            beside_held.len(),
            raw.len(),
            "premise: the mark adds no byte to the vector's count and origins"
        );

        let mut zero = raw.clone();
        zero[tail + 1..tail + 3].copy_from_slice(&0u16.to_be_bytes());
        // Cut after the count, so that the length check cannot refuse it: only a zero count can.
        zero.truncate(tail + 3);
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&zero)).is_err(),
            "CLAIM: a count of zero, with its flag set, is malformed"
        );
        let mut cut = raw.clone();
        cut.pop();
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&cut)).is_err(),
            "CLAIM: a vector cut short is malformed"
        );
        let mut past = raw.clone();
        past[tail + 1..tail + 3].copy_from_slice(&3u16.to_be_bytes());
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&past)).is_err(),
            "CLAIM: a count past the bytes that follow is malformed"
        );
        let mut unknown = raw.clone();
        unknown[tail] |= 128;
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&unknown)).is_err(),
            "CLAIM: a bit nobody sets is malformed"
        );
        let mut after = raw;
        after.push(0);
        assert!(
            ResumeToken::decode(&URL_SAFE_NO_PAD.encode(&after)).is_err(),
            "CLAIM: a byte after the vectors the flags name is malformed"
        );
    }

    /// The token names the issuer and each delivered origin by node and epoch: two epochs of one
    /// node are two entries, and the epoch of the entry's own origin survives the round trip.
    #[test]
    fn a_token_keeps_every_epoch_it_names() {
        let node = NodeId::from_bytes([6; 16]);
        let (old, new) =
            (Origin::new(node, Epoch::from_u64(1)), Origin::new(node, Epoch::from_u64(2)));
        let mut delivered = VersionVector::new();
        delivered.insert(old, Hlc::new(10, 0));
        delivered.insert(new, Hlc::new(20, 0));
        let stamp = Stamp::new(Hlc::new(20, 0), node, Epoch::from_u64(2));
        let t = ResumeToken::issued(stamp, new, delivered);
        let back = ResumeToken::decode_client(&t.encode()).unwrap();
        assert_eq!(back, t);
        assert_eq!(back.to_stamp(), stamp);
        let issued = back.issued.unwrap();
        assert_eq!(issued.by, new);
        assert_eq!(issued.delivered.len(), 2);
        assert_eq!(issued.delivered.get(old), Hlc::new(10, 0));
        assert_eq!(issued.delivered.get(new), Hlc::new(20, 0));
    }

    #[test]
    fn token_sizes_are_the_layout_sizes() {
        use base64::Engine as _;
        let raw = |t: &ResumeToken| URL_SAFE_NO_PAD.decode(t.encode()).unwrap().len();
        assert_eq!(raw(&token()), 44);
        assert_eq!(token().encode().len(), 59);
        // 3 origins: 1 + 44 + 34 + 8 + 2 + 3 * 44, and version 5's flag byte with no field after it
        let mut delivered = VersionVector::new();
        for n in 1..=3u8 {
            delivered.insert(origin(n, 1), Hlc::new(1, 0));
        }
        let t = ResumeToken::issued(
            Stamp::new(Hlc::new(1, 0), NodeId::from_bytes([1; 16]), Epoch::from_u64(1)),
            origin(5, 2),
            delivered,
        );
        assert_eq!(raw(&t), 1 + 44 + 34 + 8 + 2 + 3 * 44 + 1);
        assert_eq!(raw(&t), 222);
    }
}
