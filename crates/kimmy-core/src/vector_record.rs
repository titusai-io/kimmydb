//! Stored vectors.
//!
//! One record per *chunk* of a source document, not per document — a long
//! document becomes several vectors, each searchable on its own, all pointing
//! back at the same `_id`.
//!
//! Each record carries the HLC of the document version it was derived from.
//! That single field does most of the work in the pipeline:
//!
//! - **Staleness is detectable.** If a document's current stamp is newer than
//!   its vectors', or its embedded text is not the text they were made from,
//!   they need re-embedding — no separate dirty flag to keep in sync with the
//!   data. The text has to be asked about too: under merge policy `field` a
//!   record's stamp is the newest write merged into it, so an older edit that
//!   arrives late changes the text and leaves the stamp.
//! - **Re-embedding is idempotent.** Embedding the same version twice writes
//!   the same records.
//! - **Out-of-order work is safe.** A worker that processes an older version
//!   after a newer one can tell, and decline to overwrite.
//!
//! A record also carries the fingerprint of the configuration that made it
//! (ADR-203), because the document's version cannot see a configuration
//! change: configurations do not touch documents. With it, vectors made under
//! an earlier model, width, field list, chunking or prefix read as stale on
//! every member, not only on the one that ran the reindex.
//!
//! A chunk is stored under an id built from its source and its number
//! ([`VectorRecord::id`]). The source part is an injective encoding of the
//! `_id` ([`ChunkSource`], ADR-239), not its display text: until 0.51.0 it was
//! `DocId`'s `Display`, under which every binary `_id` of one length, and a
//! String and the number or ObjectId it prints as, shared one chunk set.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::hlc::{Hlc, Stamp};
use crate::ids::{DocId, NodeId};
use crate::origin::Epoch;

/// What a chunk id names as its source: the `_id` value as the document key
/// identifies it, and a binary's subtype (ADR-239). Two sources that differ
/// only by subtype are two documents, and each document's run
/// ([`VectorRecord::run_prefix`]) holds one source's chunks.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ChunkSource {
    ObjectId([u8; 12]),
    String(String),
    /// Int32 and Int64, which `DocId` normalises to one.
    Int64(i64),
    /// The canonical 19 bytes of a `Decimal128` `_id` ([`Decimal128Id::to_bytes`],
    /// ADR-238): equal values have equal bytes, so one decimal is one source.
    Decimal128([u8; 19]),
    /// Any length, with its subtype.
    Binary {
        subtype: u8,
        bytes: Vec<u8>,
    },
}

impl From<&DocId> for ChunkSource {
    /// Total over `DocId`, and exact: a binary keeps its subtype.
    fn from(id: &DocId) -> Self {
        // No wildcard, here or in the other matches over `DocId` below: a new
        // kind of `_id` must name its chunk source, and the compiler asks.
        match id {
            DocId::ObjectId(oid) => Self::ObjectId(oid.bytes()),
            DocId::String(s) => Self::String(s.clone()),
            DocId::Int64(i) => Self::Int64(*i),
            DocId::Binary { subtype, bytes } => {
                Self::Binary { subtype: *subtype, bytes: bytes.clone() }
            }
            DocId::Decimal128(d) => Self::Decimal128(d.to_bytes()),
        }
    }
}

impl ChunkSource {
    /// The document this source is a chunk source of. `None` for a `Decimal128` whose
    /// bytes are not a canonical id (a chunk id is parsed from stored text).
    pub fn document(&self) -> Option<DocId> {
        match self {
            Self::ObjectId(bytes) => Some(DocId::ObjectId(bson::oid::ObjectId::from_bytes(*bytes))),
            Self::String(s) => Some(DocId::String(s.clone())),
            Self::Int64(i) => Some(DocId::Int64(*i)),
            Self::Binary { subtype, bytes } => {
                Some(DocId::Binary { subtype: *subtype, bytes: bytes.clone() })
            }
            Self::Decimal128(bytes) => {
                crate::ids::Decimal128Id::from_bytes(bytes).map(DocId::Decimal128)
            }
        }
    }

    /// Whether this is the source of the document keyed `id`: the same value,
    /// and for a binary the same subtype.
    pub fn is_of(&self, id: &DocId) -> bool {
        match id {
            DocId::ObjectId(oid) => *self == Self::ObjectId(oid.bytes()),
            DocId::String(s) => matches!(self, Self::String(own) if own == s),
            DocId::Int64(i) => *self == Self::Int64(*i),
            DocId::Binary { subtype, bytes } => matches!(
                self,
                Self::Binary { subtype: own_subtype, bytes: own_bytes }
                    if own_subtype == subtype && own_bytes == bytes
            ),
            DocId::Decimal128(d) => *self == Self::Decimal128(d.to_bytes()),
        }
    }

    /// The source part of a chunk id; see [`VectorRecord::id`] for the
    /// grammar.
    pub fn encode(&self) -> String {
        let mut out = String::new();
        match self {
            Self::ObjectId(bytes) => push_hex(&mut out, bytes),
            Self::Int64(i) => {
                let _ = write!(out, "{i}");
            }
            Self::String(s) if is_reserved(s) => {
                out.push_str("~s:");
                out.push_str(s);
            }
            Self::String(s) => out.push_str(s),
            Self::Decimal128(bytes) => {
                out.push_str("~d:");
                push_hex(&mut out, bytes);
            }
            Self::Binary { subtype, bytes } => {
                out.push_str("~b:");
                push_hex(&mut out, bytes);
                out.push('.');
                push_hex(&mut out, &[*subtype]);
            }
        }
        out
    }

    /// The source part of a chunk id back, strictly: `None` for anything
    /// [`Self::encode`] does not write, so every source this accepts encodes
    /// to the text it was read from.
    fn decode(text: &str) -> Option<Self> {
        if let Some(tagged) = text.strip_prefix('~') {
            if let Some(s) = tagged.strip_prefix("s:") {
                // Only a String that needs the escape is written with it.
                return is_reserved(s).then(|| Self::String(s.to_string()));
            }
            if let Some(binary) = tagged.strip_prefix("b:") {
                let (bytes, subtype) = binary.rsplit_once('.')?;
                let [subtype] = decode_hex(subtype)?[..] else { return None };
                return Some(Self::Binary { subtype, bytes: decode_hex(bytes)? });
            }
            if let Some(decimal) = tagged.strip_prefix("d:") {
                return Some(Self::Decimal128(decode_hex(decimal)?.try_into().ok()?));
            }
            return None;
        }
        if text.len() == 24
            && let Some(bytes) = decode_hex(text)
        {
            return Some(Self::ObjectId(bytes.try_into().ok()?));
        }
        if is_canonical_i64(text) {
            return text.parse().ok().map(Self::Int64);
        }
        Some(Self::String(text.to_string()))
    }
}

/// Whether a String source is written escaped, `~s:` and itself: it begins
/// with `~`, which every tagged form does, or the parse would read it as an
/// ObjectId (24 lowercase hex digits) or an Int64 (an `i64`'s canonical
/// decimal). Every other String keeps its 0.50 chunk id, which is itself.
fn is_reserved(s: &str) -> bool {
    s.starts_with('~') || (s.len() == 24 && decode_hex(s).is_some()) || is_canonical_i64(s)
}

/// An `i64` written as `i64` writes it: an optional `-`, no `+`, no leading
/// zero, never `-0`, in range.
fn is_canonical_i64(s: &str) -> bool {
    let digits = s.strip_prefix('-').unwrap_or(s);
    is_canonical_digits(digits) && s != "-0" && s.parse::<i64>().is_ok()
}

/// A chunk number written as `u32` writes it: no sign, no leading zero.
fn parse_chunk(s: &str) -> Option<u32> {
    if !is_canonical_digits(s) {
        return None;
    }
    s.parse().ok()
}

/// Decimal digits with no sign and no leading zero, as an integer writes them:
/// checked without writing the number back, since the graph's key pre-filter
/// parses every candidate it is offered.
fn is_canonical_digits(s: &str) -> bool {
    match s.as_bytes() {
        [] => false,
        [b'0'] => true,
        [first, rest @ ..] => (b'1'..=b'9').contains(first) && rest.iter().all(u8::is_ascii_digit),
    }
}

fn push_hex(out: &mut String, bytes: &[u8]) {
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
}

/// Lowercase hex of an even length, and nothing else.
fn decode_hex(text: &str) -> Option<Vec<u8>> {
    let digit = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let text = text.as_bytes();
    if !text.len().is_multiple_of(2) {
        return None;
    }
    text.chunks(2).map(|pair| Some(digit(pair[0])? << 4 | digit(pair[1])?)).collect()
}

/// One embedded chunk.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VectorRecord {
    /// The document this chunk came from.
    pub source: DocId,
    /// Which chunk of that document, in split order.
    pub chunk: u32,
    /// The version of the source document this was derived from.
    ///
    /// Compared against the document's current stamp to detect staleness.
    pub source_hlc: Hlc,
    /// The node of the stamp of that version: with `source_hlc` and `source_epoch` the **whole stamp** of the version
    /// of the document this was made from. A record that lacks it does not decode. Two members can mint one `Hlc`, and
    /// then only the node says which of two versions won, and so whether the document a record was made from is the
    /// one that was deleted.
    pub source_node: NodeId,
    /// The epoch of the stamp of that version ([`Self::source_node`]).
    pub source_epoch: Epoch,
    /// The lives of the document that were alive in the state this record was made from: the whole stamp of each (a
    /// life is a creation of the document, and a delete ends every life that had not seen it, whatever the stamps), in
    /// stamp order, **the same on every record of a set**. Under merge policy `field` there is at least one where the
    /// document stood, usually exactly one; under `document` there are none and the list is empty. A record's own
    /// stamp is the newest write merged into it, which can be a write to a life a delete had ended, so the stamp does
    /// not say which life the record is of; this does.
    ///
    /// **The server fills it, from the same read as the version, the text and the oldest cell, and a client never
    /// supplies it.** An empty list is a stored value of its own: a record that lacks the key does not decode, and is
    /// never read as one with no lives.
    pub source_lives: Vec<Stamp>,
    /// True only for a cleanup's own empty-set marker (absent on the wire when `false`). A client's
    /// empty set and the owner's empty set always have `marker: false`. Under merge policy `field`,
    /// a cleanup marker is ordered against a non-marker record by the lives each names rather than
    /// by stamp.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub marker: bool,
    /// The id of the write this record belongs to: one stamp minted for the write, the same on every record of it
    /// (a set of chunks), and never reused. A document's sets are ordered by the whole stamp of the version of the
    /// document a set was made from, then by this id ([`SetHead::cmp_set`]), and a member stores the records of one set of a document at a time.
    /// Under merge policy `field` a set of a life the member has not heard of, or one below the stored set that names a
    /// life the stored set does not, waits aside and is not stored (ADR-287).
    /// A record that lacks it does not decode.
    pub set: Hlc,
    /// The embedding itself.
    pub vector: Vec<f32>,
    /// The text that produced it, kept for hybrid search and for showing a
    /// user *why* a chunk matched.
    pub text: String,
    /// The fingerprint ([`crate::VectorConfig::fingerprint`]) of the
    /// configuration this was made under, compared against the collection's
    /// current one to detect a configuration change (ADR-203).
    ///
    /// `None` on a record a client stores into a collection the server embeds;
    /// such a record is judged by its version alone ([`Unstamped`]). A
    /// record a client stores into a `byo` collection carries the `byo`
    /// configuration's, so a later switch to a server-side provider reads it
    /// as made under another configuration.
    ///
    /// Absent when `None`. Stored as
    /// the fingerprint's bits in a signed 64-bit integer, since BSON refuses a
    /// `u64` above `i64::MAX` and half of all fingerprints are.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "fingerprint_bits")]
    pub config: Option<u64>,
    /// The oldest stamp among the cells of the document state this was made from that the vector read (ADR-231): the
    /// registers and counter slots under an embedded field's path for a vector the server makes, every one of them for
    /// a client's, `_id` apart and no delete; under merge policy `document`, the version's stamp. A vector is history
    /// where this is at or below its parent collection's bound: it was made from text a drop removed, whatever its own
    /// stamp says.
    ///
    /// `None` is "no cell counted", which is never at or below a bound. Only a vector the server makes carries it: a
    /// client's vector of a `field` document with no counted cell carries the stamp of the document's life, the oldest
    /// of `_id`'s registers, which is what a floor judges such a document by. **`None` is a stored value of its own:**
    /// a record that lacks the field does not decode, and is never read as `None` (hence the deserializer, which makes
    /// serde ask for the key).
    #[serde(deserialize_with = "Option::deserialize")]
    pub source_oldest: Option<Hlc>,
    /// A fingerprint of the exact string the chunker was given, the same on every chunk of a set, compared against the
    /// stored document's where the stamps are equal ([`SourceVersion`]). **No door asks it:** a member that lags would
    /// refuse a right chunk and never be sent it again.
    ///
    /// `None` on a record of a `byo` collection, which nothing judges: such a record is judged by its version alone. As
    /// for `source_oldest`, **`None` is a stored value of its own:** a record that lacks the field does not decode.
    #[serde(with = "text_fp_bytes")]
    pub text_fp: Option<[u8; 16]>,
}

/// What a document's sets are ordered by, taken from one record of the set.
///
/// Two non-marker sets, two markers, and any pair under merge policy `document` (where non-marker
/// records name no lives) are ordered by the whole stamp of the version they were made from (hlc,
/// then node, then epoch) and then by the set id.
///
/// Under merge policy `field` (a non-marker record always names at least one life), a cleanup
/// marker and a non-marker record are ordered by the lives each names, without reading the
/// document: the record is below the marker iff the marker names **every** life the record names,
/// and above the marker otherwise.
///
/// Note on non-transitivity: in the abstract relation, a set `S` of an old life with a higher
/// stamp than a set `N` of a new life, together with a marker `M` naming only the old life, forms
/// a cycle `S > N > M > S`. That cycle cannot be reached outside the documented delete/re-insert
/// race (a lagging member that lacks the delete and sees both lives' sets), so no guard is added
/// here. A member that has not heard of the new life holds `N` aside (ADR-287), and orders it against
/// nothing until it has.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetHead {
    /// The whole stamp of the version of the document the set was made from.
    pub source_stamp: Stamp,
    /// The id of the write that made the set.
    pub set: Hlc,
    /// The lives the set (or cleanup marker) names.
    pub lives: Vec<Stamp>,
    /// Whether this set is a cleanup's own marker.
    pub marker: bool,
}

impl SetHead {
    /// `Equal` only for the same set. `Less` means `self` is below `other`: a door refuses it where `other` is held.
    pub fn cmp_set(&self, other: &Self) -> std::cmp::Ordering {
        match (self.marker, other.marker) {
            // Under `field`, a non-marker record names at least one life; compare by lives.
            // Under `document`, non-marker records have empty `lives` and fall through to stamp order.
            (true, false) if !other.lives.is_empty() => {
                if other.lives.iter().all(|life| self.lives.contains(life)) {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            (false, true) if !self.lives.is_empty() => {
                if self.lives.iter().all(|life| other.lives.contains(life)) {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            _ => self.source_stamp.cmp(&other.source_stamp).then_with(|| self.set.cmp(&other.set)),
        }
    }
}

/// The version of a stored document that its vectors are judged against: the record's stamp, and the fingerprint of the
/// text a vector of it is made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceVersion {
    pub stamp: Hlc,
    pub text: [u8; 16],
}

/// How a record that carries no configuration fingerprint is judged; see
/// [`VectorRecord::is_stale`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unstamped {
    /// By its source version alone. What a record with no fingerprint gets
    /// wherever nothing says the configuration changed since: re-embedding
    /// every such record on each ownership move would cost a provider call per
    /// document, for vectors that are almost always current.
    ByVersion,
    /// As stale: the caller knows the configuration changed since this member
    /// last completed a scan, and a record that cannot say which configuration
    /// made it may be from before the change.
    Stale,
}

impl VectorRecord {
    /// The `_id` under which this chunk is stored (ADR-239).
    ///
    /// Derived from the source and chunk number so that re-embedding a
    /// document overwrites its chunks in place rather than accumulating
    /// duplicates. A `DocId::String` of this grammar, which is exact:
    ///
    /// ```text
    /// chunk-id        = source "#" chunk
    /// chunk           = "0" / ( %x31-39 *DIGIT )       ; a u32
    /// source          = object-id / int64 / plain-string / tagged
    /// object-id       = 24LHEX                         ; its 0.50 form
    /// int64           = [ "-" ] ( "0" / %x31-39 *DIGIT ) ; i64 range, never "-0": its 0.50 form
    /// plain-string    = a String that is not reserved  ; itself: its 0.50 form
    /// tagged          = "~s:" reserved-string
    ///                 / "~b:" *( 2LHEX ) "." 2LHEX     ; the bytes, then the subtype
    ///                 / "~d:" 38LHEX                   ; a Decimal128's canonical 19 bytes
    /// LHEX            = 0-9 a-f, lowercase only
    /// reserved-string = begins with "~", or is 24 LHEX, or is an i64's canonical decimal
    /// ```
    ///
    /// Injective over chunk sources, and the 0.50 id for ObjectId, Int64 and
    /// every String that is not reserved, so their chunks did not move.
    pub fn id(source: &ChunkSource, chunk: u32) -> DocId {
        DocId::String(format!("{}#{chunk}", source.encode()))
    }

    /// Split a stored chunk id back into its source and chunk number, by the
    /// grammar of [`Self::id`] and nothing looser: every id this accepts is
    /// the one [`Self::id`] writes for what it returns, so "this chunk is well
    /// keyed" is a comparison of the two.
    pub fn parse_id(id: &DocId) -> Option<(ChunkSource, u32)> {
        let DocId::String(s) = id else {
            return None;
        };
        Self::parse_key(s)
    }

    /// [`Self::parse_id`] of a String key, which the graph holds as text.
    pub fn parse_key(key: &str) -> Option<(ChunkSource, u32)> {
        // Split from the right: a string `_id` may itself contain '#'.
        let (source, chunk) = key.rsplit_once('#')?;
        Some((ChunkSource::decode(source)?, parse_chunk(chunk)?))
    }

    /// The prefix every chunk id of the document keyed `id` begins with, and
    /// which a scan of its run starts from. For a binary it includes the
    /// subtype, so the run of `BinData(4, X)` holds none of `BinData(0, X)`'s
    /// chunks. The prefix is not proof of ownership (a String may contain `#`), so a reader parses
    /// each key and asks [`ChunkSource::is_of`].
    pub fn run_prefix(id: &DocId) -> String {
        format!("{}#", ChunkSource::from(id).encode())
    }

    /// The document `id` as search tells documents apart: the encoding of
    /// its source, which is injective, where `Display` is not. For ObjectId,
    /// Int64 and every String that is not reserved it is their `Display`, so
    /// the order ties are broken in did not move for them.
    pub fn source_key(id: &DocId) -> String {
        ChunkSource::from(id).encode()
    }

    /// Whether this record needs making again: it was derived from an older
    /// version than `current`, or from that version's stamp and another text,
    /// or made under a configuration other than the one fingerprinted
    /// `config`. A record with no configuration fingerprint is judged as
    /// `unstamped` says. One made from a stamp **above** `current` is left,
    /// whatever its text: this member lags the one that made it.
    pub fn is_stale(&self, current: SourceVersion, config: u64, unstamped: Unstamped) -> bool {
        // An empty set says "this version has no vectors" and is believed only when the server made it: with the
        // fingerprints of the stored document's text and of this configuration. A client's, which carries neither,
        // is the client's wish to have none, and the server makes the vectors again. One from above the stored
        // version is left: this member lags the one that wrote it.
        if self.is_empty_set() {
            return match self.source_hlc.cmp(&current.stamp) {
                std::cmp::Ordering::Greater => false,
                std::cmp::Ordering::Less => true,
                std::cmp::Ordering::Equal => !self.is_the_owners_empty_set(current.text, config),
            };
        }
        self.source_hlc < current.stamp
            || (self.source_hlc == current.stamp && !self.may_be_of(current.text))
            || self.made_under_another(config, unstamped)
    }

    /// What the order of sets reads of this record: the whole stamp of the version it was made from, its set id,
    /// the lives it names, and whether it is a cleanup marker.
    pub fn set_head(&self) -> SetHead {
        SetHead {
            source_stamp: self.source_stamp(),
            set: self.set,
            lives: self.source_lives.clone(),
            marker: self.marker,
        }
    }

    /// The order of this record's set against another's: see [`SetHead::cmp_set`].
    pub fn cmp_set(&self, other: &Self) -> std::cmp::Ordering {
        self.set_head().cmp_set(&other.set_head())
    }

    /// The whole stamp of the version this record was made from.
    pub fn source_stamp(&self) -> Stamp {
        Stamp::new(self.source_hlc, self.source_node, self.source_epoch)
    }

    /// Whether this record is an empty set: the one live record, with an empty vector, that stands for a document with
    /// no vectors. It names the document and carries its version and the id of its set like any chunk, and no reader
    /// of vectors shows it.
    pub fn is_empty_set(&self) -> bool {
        self.vector.is_empty()
    }

    /// An empty set of the version `source_hlc` and the id `set`, at chunk 0. The server's own carries the
    /// fingerprints of the configuration and of the text it was made against ([`Self::is_the_owners_empty_set`]); a
    /// client's carries neither. Never a cleanup marker (`marker: false`); see [`Self::cleanup_marker`].
    pub fn empty_set(
        source: DocId,
        source_stamp: Stamp,
        set: Hlc,
        source_oldest: Option<Hlc>,
        source_lives: Vec<Stamp>,
        config: Option<u64>,
        text_fp: Option<[u8; 16]>,
    ) -> Self {
        Self {
            source,
            chunk: 0,
            source_hlc: source_stamp.hlc,
            source_node: source_stamp.node,
            source_epoch: source_stamp.epoch,
            source_lives,
            marker: false,
            set,
            vector: Vec::new(),
            text: String::new(),
            config,
            source_oldest,
            text_fp,
        }
    }

    /// A cleanup's empty-set marker (`marker: true`), naming the lives the cleanup found ended
    /// (empty under `document`).
    pub fn cleanup_marker(
        source: DocId,
        source_stamp: Stamp,
        set: Hlc,
        source_lives: Vec<Stamp>,
    ) -> Self {
        Self {
            marker: true,
            ..Self::empty_set(source, source_stamp, set, None, source_lives, None, None)
        }
    }

    /// Whether this is an empty set that carries both fingerprints and they are those given: made by the server for
    /// this text under this configuration.
    pub fn is_the_owners_empty_set(&self, text: [u8; 16], config: u64) -> bool {
        self.is_empty_set() && self.config == Some(config) && self.text_fp == Some(text)
    }

    /// Whether this record can be of the text fingerprinted `text`: it says it is, or says nothing.
    pub fn may_be_of(&self, text: [u8; 16]) -> bool {
        self.text_fp.is_none_or(|own| own == text)
    }

    /// Whether this record was made under a configuration other than the one
    /// fingerprinted `config`, whatever its version. A record with no
    /// fingerprint is judged as `unstamped` says.
    pub fn made_under_another(&self, config: u64, unstamped: Unstamped) -> bool {
        match self.config {
            Some(made_under) => made_under != config,
            None => unstamped == Unstamped::Stale,
        }
    }

    /// Encode this record directly to raw BSON bytes with `"_id": id.to_bson()` placed first,
    /// bypassing `bson::Document` / `Vec<Bson::Double>` intermediate allocations (ADR-299).
    ///
    /// Produces bytes bit-for-bit identical to:
    /// `bson::serialize_to_vec(&with_id_first(bson::serialize_to_document(self)?, id.to_bson()))`.
    pub fn encode_bson_with_id_first(&self, id: &DocId) -> Result<Vec<u8>, String> {
        // Reserve exact-ish capacity: header + metadata (~450 B) + ~13 B per f32 + text.
        let cap = 512 + self.vector.len().saturating_mul(13) + self.text.len();
        let mut out = Vec::with_capacity(cap);
        let doc_start = bson_begin_doc(&mut out);

        // Field 0: "_id"
        bson_write_doc_id_value(&mut out, b"_id", id);

        // Field 1: "source" (serde externally tagged DocId enum)
        bson_write_doc_id_enum(&mut out, b"source", &self.source);

        // Field 2: "chunk" (u32 -> BSON Int64)
        bson_write_i64(&mut out, b"chunk", i64::from(self.chunk));

        // Field 3: "source_hlc"
        bson_write_hlc(&mut out, b"source_hlc", self.source_hlc)?;

        // Field 4: "source_node" (36-byte hyphenated UUID string)
        bson_write_node_id(&mut out, b"source_node", self.source_node);

        // Field 5: "source_epoch" (36-byte lowercase hex string; serialize_to_document is human-readable)
        bson_write_epoch(&mut out, b"source_epoch", self.source_epoch);

        // Field 6: "source_lives" (BSON Array of Stamp subdocuments)
        {
            out.push(0x04); // Array
            out.extend_from_slice(b"source_lives\0");
            let arr_start = bson_begin_doc(&mut out);
            let mut idx_buf = [0u8; 20];
            for (i, stamp) in self.source_lives.iter().enumerate() {
                let idx_bytes = format_usize_ascii(i, &mut idx_buf);
                out.push(0x03); // Embedded document
                out.extend_from_slice(idx_bytes);
                out.push(0);
                let s_start = bson_begin_doc(&mut out);
                bson_write_hlc(&mut out, b"hlc", stamp.hlc)?;
                bson_write_node_id(&mut out, b"node", stamp.node);
                bson_write_epoch(&mut out, b"epoch", stamp.epoch);
                bson_end_doc(&mut out, s_start)?;
            }
            bson_end_doc(&mut out, arr_start)?;
        }

        // Field 7: "marker" (omitted when false)
        if self.marker {
            out.push(0x08); // Boolean
            out.extend_from_slice(b"marker\0");
            out.push(1);
        }

        // Field 8: "set"
        bson_write_hlc(&mut out, b"set", self.set)?;

        // Field 9: "vector" (BSON Array of f64 Doubles)
        {
            out.push(0x04); // Array
            out.extend_from_slice(b"vector\0");
            let arr_start = bson_begin_doc(&mut out);
            let mut idx_buf = [0u8; 20];
            let mut elem = [0u8; 32];
            elem[0] = 0x01; // Double
            for (i, &v) in self.vector.iter().enumerate() {
                let key_len = if i < 10 {
                    elem[1] = b'0' + i as u8;
                    elem[2] = 0;
                    2
                } else if i < 100 {
                    elem[1] = b'0' + (i / 10) as u8;
                    elem[2] = b'0' + (i % 10) as u8;
                    elem[3] = 0;
                    3
                } else if i < 1000 {
                    elem[1] = b'0' + (i / 100) as u8;
                    elem[2] = b'0' + ((i / 10) % 10) as u8;
                    elem[3] = b'0' + (i % 10) as u8;
                    elem[4] = 0;
                    4
                } else {
                    let idx_bytes = format_usize_ascii(i, &mut idx_buf);
                    let n = idx_bytes.len();
                    elem[1..1 + n].copy_from_slice(idx_bytes);
                    elem[1 + n] = 0;
                    n + 1
                };
                let val_start = 1 + key_len;
                elem[val_start..val_start + 8].copy_from_slice(&f64::from(v).to_le_bytes());
                out.extend_from_slice(&elem[..val_start + 8]);
            }
            bson_end_doc(&mut out, arr_start)?;
        }

        // Field 10: "text"
        bson_write_str(&mut out, b"text", &self.text)?;

        // Field 11: "config" (omitted when None; stored as i64 bits)
        if let Some(bits) = self.config {
            bson_write_i64(&mut out, b"config", bits as i64);
        }

        // Field 12: "source_oldest" (always written; Null when None)
        match self.source_oldest {
            Some(hlc) => bson_write_hlc(&mut out, b"source_oldest", hlc)?,
            None => {
                out.push(0x0A); // Null
                out.extend_from_slice(b"source_oldest\0");
            }
        }

        // Field 13: "text_fp" (always written; Binary(Generic, 16) or Null)
        match &self.text_fp {
            Some(fp) => bson_write_binary(&mut out, b"text_fp", 0x00, fp)?,
            None => {
                out.push(0x0A); // Null
                out.extend_from_slice(b"text_fp\0");
            }
        }

        bson_end_doc(&mut out, doc_start)?;
        Ok(out)
    }
}

#[inline]
fn bson_begin_doc(out: &mut Vec<u8>) -> usize {
    let start = out.len();
    out.extend_from_slice(&[0u8; 4]);
    start
}

#[inline]
fn bson_end_doc(out: &mut Vec<u8>, start: usize) -> Result<(), String> {
    out.push(0x00);
    let len = i32::try_from(out.len() - start)
        .map_err(|_| "BSON document exceeds i32::MAX bytes".to_string())?;
    out[start..start + 4].copy_from_slice(&len.to_le_bytes());
    Ok(())
}

#[inline]
fn bson_write_i32(out: &mut Vec<u8>, key: &[u8], val: i32) {
    out.push(0x10);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&val.to_le_bytes());
}

#[inline]
fn bson_write_i64(out: &mut Vec<u8>, key: &[u8], val: i64) {
    out.push(0x12);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&val.to_le_bytes());
}

#[inline]
fn bson_write_str(out: &mut Vec<u8>, key: &[u8], s: &str) -> Result<(), String> {
    let len = i32::try_from(s.len().checked_add(1).ok_or("BSON string length overflow")?)
        .map_err(|_| "BSON string exceeds i32::MAX bytes".to_string())?;
    out.push(0x02);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    out.push(0);
    Ok(())
}

#[inline]
fn bson_write_binary(
    out: &mut Vec<u8>,
    key: &[u8],
    subtype: u8,
    bytes: &[u8],
) -> Result<(), String> {
    let len =
        i32::try_from(bytes.len()).map_err(|_| "BSON binary exceeds i32::MAX bytes".to_string())?;
    out.push(0x05);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&len.to_le_bytes());
    out.push(subtype);
    out.extend_from_slice(bytes);
    Ok(())
}

#[inline]
fn bson_write_hlc(out: &mut Vec<u8>, key: &[u8], hlc: Hlc) -> Result<(), String> {
    let wall = i64::try_from(hlc.wall_ms)
        .map_err(|_| format!("Hlc wall_ms {} exceeds i64::MAX for BSON", hlc.wall_ms))?;
    out.push(0x03);
    out.extend_from_slice(key);
    out.push(0);
    let start = bson_begin_doc(out);
    bson_write_i64(out, b"wall_ms", wall);
    bson_write_i32(out, b"counter", i32::from(hlc.counter));
    bson_end_doc(out, start)
}

#[inline]
fn bson_write_node_id(out: &mut Vec<u8>, key: &[u8], node: NodeId) {
    let mut buf = [0u8; 36];
    let text = node.as_uuid().hyphenated().encode_lower(&mut buf);
    out.push(0x02);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&37i32.to_le_bytes());
    out.extend_from_slice(text.as_bytes());
    out.push(0);
}

#[inline]
fn bson_write_epoch(out: &mut Vec<u8>, key: &[u8], epoch: Epoch) {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut buf = [0u8; 36];
    for (i, &b) in epoch.0.iter().enumerate() {
        buf[i * 2] = DIGITS[usize::from(b >> 4)];
        buf[i * 2 + 1] = DIGITS[usize::from(b & 0x0F)];
    }
    out.push(0x02);
    out.extend_from_slice(key);
    out.push(0);
    out.extend_from_slice(&37i32.to_le_bytes());
    out.extend_from_slice(&buf);
    out.push(0);
}

/// Write `id.to_bson()` as a BSON element value (for `_id`).
fn bson_write_doc_id_value(out: &mut Vec<u8>, key: &[u8], id: &DocId) {
    match id {
        DocId::ObjectId(oid) => {
            out.push(0x07);
            out.extend_from_slice(key);
            out.push(0);
            out.extend_from_slice(&oid.bytes());
        }
        DocId::String(s) => {
            let len = (s.len() + 1) as i32;
            out.push(0x02);
            out.extend_from_slice(key);
            out.push(0);
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }
        DocId::Int64(v) => bson_write_i64(out, key, *v),
        DocId::Binary { subtype, bytes } => {
            let len = bytes.len() as i32;
            out.push(0x05);
            out.extend_from_slice(key);
            out.push(0);
            out.extend_from_slice(&len.to_le_bytes());
            out.push(*subtype);
            out.extend_from_slice(bytes);
        }
        DocId::Decimal128(d) => {
            out.push(0x13);
            out.extend_from_slice(key);
            out.push(0);
            out.extend_from_slice(&d.to_decimal128().bytes());
        }
    }
}

/// Write `DocId` in serde's externally-tagged enum representation as emitted by
/// `bson::serialize_to_document`.
fn bson_write_doc_id_enum(out: &mut Vec<u8>, key: &[u8], id: &DocId) {
    out.push(0x03);
    out.extend_from_slice(key);
    out.push(0);
    let start = bson_begin_doc(out);
    match id {
        DocId::ObjectId(oid) => {
            out.push(0x07);
            out.extend_from_slice(b"ObjectId\0");
            out.extend_from_slice(&oid.bytes());
        }
        DocId::String(s) => {
            let len = (s.len() + 1) as i32;
            out.push(0x02);
            out.extend_from_slice(b"String\0");
            out.extend_from_slice(&len.to_le_bytes());
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }
        DocId::Int64(v) => bson_write_i64(out, b"Int64", *v),
        DocId::Binary { subtype, bytes } => {
            out.push(0x03);
            out.extend_from_slice(b"Binary\0");
            let inner_start = bson_begin_doc(out);
            bson_write_i32(out, b"subtype", i32::from(*subtype));
            let len = bytes.len() as i32;
            out.push(0x05);
            out.extend_from_slice(b"bytes\0");
            out.extend_from_slice(&len.to_le_bytes());
            out.push(0x00); // Generic binary subtype from serde_bytes
            out.extend_from_slice(bytes);
            let _ = bson_end_doc(out, inner_start);
        }
        DocId::Decimal128(d) => {
            let raw = d.to_bytes();
            out.push(0x05);
            out.extend_from_slice(b"Decimal128\0");
            out.extend_from_slice(&(raw.len() as i32).to_le_bytes());
            out.push(0x00);
            out.extend_from_slice(&raw);
        }
    }
    let _ = bson_end_doc(out, start);
}

#[inline]
fn format_usize_ascii(mut n: usize, buf: &mut [u8; 20]) -> &[u8] {
    if n == 0 {
        buf[19] = b'0';
        return &buf[19..];
    }
    let mut pos = 20;
    while n > 0 {
        pos -= 1;
        buf[pos] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    &buf[pos..]
}

/// The record's fingerprint as the bits of an `i64`, the widest integer BSON
/// stores, and back.
mod fingerprint_bits {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(value: &Option<u64>, serializer: S) -> Result<S::Ok, S::Error> {
        value.map(|bits| bits as i64).serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<u64>, D::Error> {
        Ok(Option::<i64>::deserialize(deserializer)?.map(|bits| bits as u64))
    }
}

/// The text's fingerprint as sixteen bytes of BSON binary, and back. The key is always written, with a null for none,
/// and has to be there to be read.
mod text_fp_bytes {
    use serde::de::{Error, SeqAccess, Visitor};
    use serde::{Deserializer, Serializer};

    pub fn serialize<S: Serializer>(
        value: &Option<[u8; 16]>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        struct Bytes<'a>(&'a [u8]);
        impl serde::Serialize for Bytes<'_> {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_bytes(self.0)
            }
        }
        match value {
            Some(bytes) => serializer.serialize_some(&Bytes(bytes)),
            None => serializer.serialize_none(),
        }
    }

    struct Fingerprint;

    impl<'de> Visitor<'de> for Fingerprint {
        type Value = Option<[u8; 16]>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("sixteen bytes, or a null")
        }

        fn visit_none<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_unit<E: Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }

        fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Self::Value, D::Error> {
            d.deserialize_bytes(Fingerprint)
        }

        fn visit_bytes<E: Error>(self, bytes: &[u8]) -> Result<Self::Value, E> {
            <[u8; 16]>::try_from(bytes).map(Some).map_err(|_| E::invalid_length(bytes.len(), &self))
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let mut bytes = Vec::with_capacity(16);
            while let Some(byte) = seq.next_element::<u8>()? {
                bytes.push(byte);
            }
            self.visit_bytes(&bytes)
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<[u8; 16]>, D::Error> {
        deserializer.deserialize_option(Fingerprint)
    }
}

/// Similarity between two vectors under a metric.
///
/// Returns a **score where higher is better**, so callers can rank uniformly
/// without knowing whether the underlying metric is a distance or a similarity.
/// Euclidean distance is negated for that reason.
pub fn similarity(a: &[f32], b: &[f32], metric: crate::vector_meta::Metric) -> f32 {
    use crate::vector_meta::Metric;
    match metric {
        Metric::Cosine => cosine(a, b),
        Metric::Dot => dot(a, b),
        Metric::Euclidean => -euclidean(a, b),
    }
}

/// L2 norm (`||v||_2`) of `v`, computed with the same 8-lane reduction tree
/// as [`similarity`] so [`cosine_with_norms`] agrees bit-for-bit with
/// `similarity(a, b, Metric::Cosine)` for equal-length vectors.
pub fn vector_norm(v: &[f32]) -> f32 {
    let (chunks, rem) = v.as_chunks::<8>();
    let mut s = [0.0f32; 8];
    for c in chunks {
        s[0] += c[0] * c[0];
        s[1] += c[1] * c[1];
        s[2] += c[2] * c[2];
        s[3] += c[3] * c[3];
        s[4] += c[4] * c[4];
        s[5] += c[5] * c[5];
        s[6] += c[6] * c[6];
        s[7] += c[7] * c[7];
    }
    let mut sum = ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]));
    for &x in rem {
        sum += x * x;
    }
    sum.sqrt()
}

/// Cosine similarity between `a` and `b` using precomputed L2 norms
/// (`a_norm = vector_norm(a)`, `b_norm = vector_norm(b)`).
///
/// Uses the exact same 8-lane dot reduction and denominator calculation as
/// [`similarity`] so cached-norm scans agree bit-for-bit with exact scans.
pub fn cosine_with_norms(a: &[f32], a_norm: f32, b: &[f32], b_norm: f32) -> f32 {
    let denominator = a_norm * b_norm;
    if denominator == 0.0 {
        return 0.0;
    }
    dot(a, b) / denominator
}

fn dot(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (a_chunks, a_rem) = a[..n].as_chunks::<8>();
    let (b_chunks, b_rem) = b[..n].as_chunks::<8>();
    let mut s = [0.0f32; 8];
    for (ac, bc) in a_chunks.iter().zip(b_chunks) {
        s[0] += ac[0] * bc[0];
        s[1] += ac[1] * bc[1];
        s[2] += ac[2] * bc[2];
        s[3] += ac[3] * bc[3];
        s[4] += ac[4] * bc[4];
        s[5] += ac[5] * bc[5];
        s[6] += ac[6] * bc[6];
        s[7] += ac[7] * bc[7];
    }
    let mut sum = ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]));
    for (&x, &y) in a_rem.iter().zip(b_rem) {
        sum += x * y;
    }
    sum
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (a_chunks, a_rem) = a[..n].as_chunks::<8>();
    let (b_chunks, b_rem) = b[..n].as_chunks::<8>();
    let mut d = [0.0f32; 8];
    let mut na = [0.0f32; 8];
    let mut nb = [0.0f32; 8];
    for (ac, bc) in a_chunks.iter().zip(b_chunks) {
        for i in 0..8 {
            let x = ac[i];
            let y = bc[i];
            d[i] += x * y;
            na[i] += x * x;
            nb[i] += y * y;
        }
    }
    let mut dot_sum = ((d[0] + d[1]) + (d[2] + d[3])) + ((d[4] + d[5]) + (d[6] + d[7]));
    let mut na_sum = ((na[0] + na[1]) + (na[2] + na[3])) + ((na[4] + na[5]) + (na[6] + na[7]));
    let mut nb_sum = ((nb[0] + nb[1]) + (nb[2] + nb[3])) + ((nb[4] + nb[5]) + (nb[6] + nb[7]));
    for (&x, &y) in a_rem.iter().zip(b_rem) {
        dot_sum += x * y;
        na_sum += x * x;
        nb_sum += y * y;
    }
    for &x in &a[n..] {
        na_sum += x * x;
    }
    for &y in &b[n..] {
        nb_sum += y * y;
    }
    // Keep the two square roots separate so `na_sum * nb_sum` does not overflow
    // f32 prematurely for large-magnitude vectors.
    let denominator = na_sum.sqrt() * nb_sum.sqrt();
    // A zero vector has no direction, so no angle is defined. Zero is the
    // neutral answer — neither similar nor opposite — and avoids a NaN
    // propagating into the ranking.
    if denominator == 0.0 {
        return 0.0;
    }
    dot_sum / denominator
}

fn euclidean(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let (a_chunks, a_rem) = a[..n].as_chunks::<8>();
    let (b_chunks, b_rem) = b[..n].as_chunks::<8>();
    let mut s = [0.0f32; 8];
    for (ac, bc) in a_chunks.iter().zip(b_chunks) {
        for i in 0..8 {
            let d = ac[i] - bc[i];
            s[i] += d * d;
        }
    }
    let mut sum = ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]));
    for (&x, &y) in a_rem.iter().zip(b_rem) {
        let d = x - y;
        sum += d * d;
    }
    sum.sqrt()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector_meta::Metric;

    fn record(chunk: u32, hlc_ms: u64) -> VectorRecord {
        VectorRecord {
            source: DocId::Int64(7),
            chunk,
            source_hlc: Hlc::new(hlc_ms, 0),
            source_node: crate::NodeId::from_bytes([0; 16]),
            source_epoch: crate::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(hlc_ms, 1),
            source_oldest: None,
            vector: vec![1.0, 0.0],
            text: "hello".into(),
            config: None,
            text_fp: None,
        }
    }

    /// The version stamped `at` whose text is the one fingerprinted `[1; 16]`.
    fn version(at: Hlc) -> SourceVersion {
        SourceVersion { stamp: at, text: [1; 16] }
    }

    #[test]
    fn chunk_ids_are_derived_and_reversible() {
        let source = ChunkSource::from(&DocId::Int64(7));
        let id = VectorRecord::id(&source, 3);
        assert_eq!(id, DocId::String("7#3".into()));
        assert_eq!(VectorRecord::parse_id(&id), Some((ChunkSource::Int64(7), 3)));
    }

    #[test]
    fn re_embedding_overwrites_rather_than_accumulating() {
        // The id depends only on the source and chunk number, so writing the
        // same chunk twice replaces it instead of adding a duplicate.
        let source = ChunkSource::from(&DocId::Int64(7));
        assert_eq!(VectorRecord::id(&source, 0), VectorRecord::id(&source, 0));
        assert_ne!(VectorRecord::id(&source, 0), VectorRecord::id(&source, 1));
    }

    #[test]
    fn a_source_id_containing_a_hash_still_parses() {
        // Splitting from the left would truncate the id at the wrong '#'.
        let source = ChunkSource::String("order#42".into());
        let id = VectorRecord::id(&source, 2);
        assert_eq!(VectorRecord::parse_id(&id), Some((source, 2)));
    }

    #[test]
    fn malformed_chunk_ids_are_rejected() {
        assert_eq!(VectorRecord::parse_id(&DocId::String("nohash".into())), None);
        assert_eq!(VectorRecord::parse_id(&DocId::String("x#notanumber".into())), None);
        assert_eq!(VectorRecord::parse_id(&DocId::Int64(1)), None);
    }

    // -----------------------------------------------------------------------
    // The chunk-id encoding (ADR-239)
    // -----------------------------------------------------------------------

    /// `DocId`'s `Display` as 0.50.0 wrote it, frozen: what every chunk id was
    /// built from until 0.51.0.
    fn display_050(id: &DocId) -> String {
        match id {
            DocId::ObjectId(oid) => oid.to_hex(),
            DocId::String(s) => s.clone(),
            DocId::Int64(i) => i.to_string(),
            DocId::Binary { bytes, .. } => format!("bin({} bytes)", bytes.len()),
            // No Decimal128 `_id` existed in 0.50.0; this is its `Display`, which
            // is the twin a String can be made to collide with.
            DocId::Decimal128(d) => d.to_string(),
        }
    }

    /// The 0.50.0 chunk id, frozen.
    fn id_050(source: &DocId, chunk: u32) -> DocId {
        DocId::String(format!("{}#{chunk}", display_050(source)))
    }

    fn text(id: &DocId) -> &str {
        match id {
            DocId::String(s) => s,
            other => panic!("a chunk id is a String, not {other:?}"),
        }
    }

    /// An `_id` as a client or a test writes it, with what kimmydb keys it as.
    #[derive(Clone, Debug)]
    enum Value {
        Bson(bson::Bson),
        /// A `Decimal128` `_id`'s bytes, any 19 of them: the encoding is tested
        /// over bytes that are not a canonical id too; `Value::Bson` carries the
        /// real ones.
        Decimal([u8; 19]),
    }

    /// Two values are one source exactly when kimmydb keys them as one
    /// document, which for a binary includes its subtype. Computed from the
    /// document key, independently of the encoding under test.
    #[derive(Debug, PartialEq, Eq)]
    enum Identity {
        Key(Vec<u8>),
        Decimal([u8; 19]),
    }

    impl Value {
        fn identity(&self) -> Identity {
            match self {
                Value::Bson(b) => {
                    let id = DocId::try_from_bson(b).unwrap();
                    Identity::Key(crate::keyenc::encode(&id.to_bson()).unwrap())
                }
                Value::Decimal(bytes) => Identity::Decimal(*bytes),
            }
        }

        fn source(&self) -> ChunkSource {
            match self {
                Value::Bson(b) => ChunkSource::from(&DocId::try_from_bson(b).unwrap()),
                Value::Decimal(bytes) => ChunkSource::Decimal128(*bytes),
            }
        }
    }

    fn binary(subtype: u8, bytes: Vec<u8>) -> bson::Bson {
        bson::Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::from(subtype),
            bytes,
        })
    }

    mod encoding {
        use proptest::prelude::*;

        use super::*;

        /// Strings weighted to the shapes the escape exists for: 24 hex digits,
        /// canonical and non-canonical decimals, a leading `~`, `#`, and the
        /// other kinds' encodings.
        fn any_string() -> impl Strategy<Value = String> {
            prop_oneof![
                "[0-9a-fA-F~#:.bsd-]{0,6}",
                "[0-9a-f]{24}",
                "[0-9A-F]{24}",
                "[0-9a-f]{23,25}",
                any::<i64>().prop_map(|i| i.to_string()),
                any::<i32>().prop_map(|i| format!("+{i}")),
                "0[0-9]{1,3}",
                Just("-0".to_string()),
                Just("9223372036854775808".to_string()),
                Just("-9223372036854775809".to_string()),
                "~[sbd]?:?[0-9a-f.]{0,8}",
                "[a-z0-9]{0,3}#[0-9]{0,3}",
                "bin\\([0-9]{1,2} bytes\\)",
                Just(String::new()),
            ]
        }

        fn any_value() -> impl Strategy<Value = Value> {
            prop_oneof![
                any::<[u8; 12]>().prop_map(|b| Value::Bson(bson::Bson::ObjectId(
                    bson::oid::ObjectId::from_bytes(b)
                ))),
                any_string().prop_map(|s| Value::Bson(bson::Bson::String(s))),
                prop_oneof![any::<i32>(), Just(i32::MIN), Just(i32::MAX), Just(0)]
                    .prop_map(|i| Value::Bson(bson::Bson::Int32(i))),
                prop_oneof![any::<i64>(), Just(i64::MIN), Just(i64::MAX), Just(-1), Just(0)]
                    .prop_map(|i| Value::Bson(bson::Bson::Int64(i))),
                (any::<u8>(), prop::collection::vec(any::<u8>(), 0..=40))
                    .prop_map(|(st, b)| Value::Bson(binary(st, b))),
                // Short binaries under the common subtypes, so equal bytes
                // under two subtypes come up.
                (
                    prop_oneof![Just(0u8), Just(4u8), Just(3u8), Just(0x80u8)],
                    prop::collection::vec(0u8..2, 0..=2)
                )
                    .prop_map(|(st, b)| Value::Bson(binary(st, b))),
                any::<[u8; 19]>().prop_map(Value::Decimal),
                // Real decimals, which `DocId` keys by value: an integral one in
                // range is an `Int64` (and one source with it), the rest are
                // `DocId::Decimal128`.
                (any::<u64>(), -40i32..40).prop_map(|(c, e)| Value::Bson(bson::Bson::Decimal128(
                    format!("{c}E{e}").parse().unwrap()
                ))),
            ]
        }

        /// A value and a second one often made from it: its 0.50 display, its
        /// encoding, the same bytes under another subtype, the same number in
        /// another width — the twins the old ids collided on.
        fn any_pair() -> impl Strategy<Value = (Value, Value)> {
            (any_value(), any_value(), 0u8..10, any::<u8>()).prop_map(|(a, other, how, st)| {
                let b = match (how, &a) {
                    (0, Value::Bson(b)) => Value::Bson(bson::Bson::String(display_050(
                        &DocId::try_from_bson(b).unwrap(),
                    ))),
                    (1, _) => Value::Bson(bson::Bson::String(a.source().encode())),
                    (2, _) => Value::Bson(bson::Bson::String(format!("{}#0", a.source().encode()))),
                    (3, Value::Bson(bson::Bson::Binary(bin))) => {
                        Value::Bson(binary(st, bin.bytes.clone()))
                    }
                    (4, Value::Bson(bson::Bson::Int32(i))) => {
                        Value::Bson(bson::Bson::Int64(i64::from(*i)))
                    }
                    (4, Value::Bson(bson::Bson::Int64(i))) => {
                        Value::Bson(bson::Bson::String(format!("~s:{i}")))
                    }
                    (5, _) => a.clone(),
                    _ => other,
                };
                (a, b)
            })
        }

        fn any_chunk() -> impl Strategy<Value = u32> {
            prop_oneof![Just(0u32), Just(1), Just(10), Just(u32::MAX), any::<u32>()]
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(4000))]

            /// Test 1, injectivity: two values kimmydb keys as different
            /// documents, or that differ only by a binary's subtype, never
            /// share a chunk id at any pair of chunk numbers; values it keys as
            /// one document (Int32 5 and Int64 5) share one source.
            #[test]
            fn chunk_ids_are_injective_over_sources(
                (a, b) in any_pair(), n in any_chunk(), m in any_chunk()
            ) {
                let same = a.identity() == b.identity();
                prop_assert_eq!(a.source() == b.source(), same, "{:?} / {:?}", a, b);
                let (ia, ib) = (VectorRecord::id(&a.source(), n), VectorRecord::id(&b.source(), m));
                prop_assert_eq!(ia == ib, same && n == m, "{:?}#{} / {:?}#{}: {:?}", a, n, b, m, ia);
            }

            /// A source names the document its key identifies, a binary's
            /// subtype included: what the graph's key pre-filter looks up.
            #[test]
            fn a_source_names_the_document_its_key_identifies(a in any_value()) {
                let source = a.source();
                let expected = match &a {
                    Value::Bson(b) => Some(DocId::try_from_bson(b).unwrap()),
                    Value::Decimal(_) => None,
                };
                prop_assert_eq!(source.document(), expected.clone());
                if let Some(document) = expected {
                    prop_assert!(source.is_of(&document));
                }
            }

            /// The canonical-number checks are what writing the number back
            /// and comparing would say, without the allocation.
            #[test]
            fn canonical_numbers_are_what_writing_them_back_says(
                t in prop_oneof!["[-+0-9]{0,21}", any::<i64>().prop_map(|i| i.to_string())]
            ) {
                prop_assert_eq!(
                    is_canonical_i64(&t),
                    t.parse::<i64>().is_ok_and(|n| n.to_string() == t)
                );
                prop_assert_eq!(
                    parse_chunk(&t),
                    t.parse::<u32>().ok().filter(|n| n.to_string() == t)
                );
            }

            /// Test 2, the round trip.
            #[test]
            fn every_chunk_id_parses_back_to_its_source(a in any_value(), n in any_chunk()) {
                let id = VectorRecord::id(&a.source(), n);
                prop_assert_eq!(VectorRecord::parse_id(&id), Some((a.source(), n)));
            }

            /// Test 3, strictness: whatever the parse accepts encodes to itself.
            #[test]
            fn every_accepted_id_re_encodes_to_itself(t in "[0-9a-fA-F~#:.bsdx+-]{0,30}") {
                let id = DocId::String(t);
                if let Some((source, chunk)) = VectorRecord::parse_id(&id) {
                    prop_assert_eq!(VectorRecord::id(&source, chunk), id);
                }
            }

            /// And over every value's id, each changed by one character.
            #[test]
            fn a_near_miss_is_refused_or_re_encodes_to_itself(
                a in any_value(), n in any_chunk(), at in any::<prop::sample::Index>(),
                with in prop::sample::select(vec!['0', '9', 'a', 'f', 'A', '~', '#', '.', ':', '-', '+'])
            ) {
                let mut t: Vec<char> = text(&VectorRecord::id(&a.source(), n)).chars().collect();
                let i = at.index(t.len());
                t[i] = with;
                let id = DocId::String(t.into_iter().collect());
                if let Some((source, chunk)) = VectorRecord::parse_id(&id) {
                    prop_assert_eq!(VectorRecord::id(&source, chunk), id);
                }
            }

            /// Test 4, the 0.50 forms: an ObjectId's, an Int64's and every
            /// String's that is not reserved are the ids 0.50.0 wrote.
            #[test]
            fn the_050_id_is_kept_where_it_was_unambiguous(a in any_value(), n in any_chunk()) {
                let Value::Bson(b) = &a else { return Ok(()) };
                let id = DocId::try_from_bson(b).unwrap();
                let kept = match &id {
                    DocId::ObjectId(_) | DocId::Int64(_) => true,
                    DocId::String(s) => !is_reserved(s),
                    DocId::Binary { .. } => false,
                    // There was no such id in 0.50.0, so there is no 0.50 form to keep.
                    DocId::Decimal128(_) => return Ok(()),
                };
                let now = VectorRecord::id(&ChunkSource::from(&id), n);
                prop_assert_eq!(now == id_050(&id, n), kept, "{:?}: {:?}", id, now);
            }

            /// Test 5, the binary run: an id begins with the run prefix of
            /// `BinData(s, b)` exactly when it is a chunk of that source, so
            /// another subtype's chunks of the same bytes are not in the run.
            #[test]
            fn the_binary_run_is_prefix_closed(
                bytes in prop::collection::vec(0u8..3, 0..=4),
                (other, _) in any_pair(),
                cut in 0usize..5, st in any::<u8>(), own in any::<u8>(), n in any_chunk(),
            ) {
                let document = DocId::Binary { subtype: own, bytes: bytes.clone() };
                let prefix = VectorRecord::run_prefix(&document);
                let mut near = bytes.clone();
                near.truncate(cut);
                near.push(st % 3);
                for candidate in [
                    other.source(),
                    ChunkSource::Binary { subtype: st, bytes: bytes.clone() },
                    ChunkSource::Binary { subtype: st, bytes: near },
                    ChunkSource::String(format!("{prefix}00")),
                    ChunkSource::String(prefix.clone()),
                ] {
                    let id = VectorRecord::id(&candidate, n);
                    let of = matches!(&candidate,
                        ChunkSource::Binary { subtype, bytes: b } if *subtype == own && *b == bytes);
                    prop_assert_eq!(text(&id).starts_with(&prefix), of, "{:?}", candidate);
                    prop_assert_eq!(candidate.is_of(&document), of);
                }
            }
        }
    }

    /// A `Decimal128` `_id`'s chunk id is `~d:` and the 38 hex digits of its canonical
    /// bytes (sign, exponent, coefficient), and equal values are one source.
    #[test]
    fn a_decimal128_id_has_a_pinned_chunk_id() {
        let id = |text: &str| DocId::try_from_bson(&bson::Bson::Decimal128(text.parse().unwrap()));
        let one_and_a_half = id("1.5").unwrap();
        let source = ChunkSource::from(&one_and_a_half);
        assert_eq!(source.encode(), "~d:00ffff0000000000000000000000000000000f");
        assert_eq!(source.document(), Some(one_and_a_half.clone()));
        assert!(source.is_of(&one_and_a_half));
        assert_eq!(ChunkSource::from(&id("1.50").unwrap()), source, "equal values, one source");
        assert_ne!(ChunkSource::from(&id("-1.5").unwrap()), source);
        let chunk = VectorRecord::id(&source, 3);
        assert_eq!(VectorRecord::parse_id(&chunk), Some((source.clone(), 3)));
        assert!(text(&chunk).starts_with(&VectorRecord::run_prefix(&one_and_a_half)));
        // An integral decimal in range is the Int64 id of that value: one source with it.
        assert_eq!(ChunkSource::from(&id("5.00").unwrap()), ChunkSource::from(&DocId::Int64(5)));
    }

    /// Test 3's refusals, by name.
    #[test]
    fn the_parse_refuses_what_the_encoding_never_writes() {
        let refused = [
            // Chunk numbers: a leading zero, a sign, past `u32::MAX`, none.
            "7#01",
            "7#+1",
            "7#4294967296",
            "7#",
            "7#-1",
            // `~s:` before a String that needs no escape.
            "~s:plain#0",
            "~s:#0",
            "~s:0a#0",
            // Hex that is odd, uppercase, or not hex.
            "~b:0.00#0",
            "~b:0A.00#0",
            "~b:zz.00#0",
            "~d:00#0",
            "~d:000000000000000000000000000000000000000A#0",
            // A subtype that is not two digits.
            "~b:00.0#0",
            "~b:00.000#0",
            "~b:00#0",
            "~b:00.#0",
            "~b:00.0g#0",
            "~b:0.0.00#0",
            // An unknown tag, and a bare `~`.
            "~x:00#0",
            "~#0",
            "~bin#0",
        ];
        for text in refused {
            assert_eq!(VectorRecord::parse_id(&DocId::String(text.into())), None, "{text}");
        }
        // Their near neighbours that the encoding does write.
        for text in ["7#1", "~s:7#0", "~s:~x#0", "~b:.00#0", "~b:00.04#4294967295", "#0"] {
            let id = DocId::String(text.into());
            let (source, chunk) = VectorRecord::parse_id(&id).unwrap_or_else(|| panic!("{text}"));
            assert_eq!(VectorRecord::id(&source, chunk), id, "{text}");
        }
    }

    /// Test 6: one pinned id per kind, so a later change to the format fails
    /// here, loudly, rather than moving every stored chunk.
    #[test]
    fn chunk_ids_are_pinned_to_exact_strings() {
        let oid = bson::oid::ObjectId::parse_str("65f1a2b3c4d5e6f708192a3b").unwrap();
        let golden: [(ChunkSource, u32, &str); 13] = [
            (ChunkSource::from(&DocId::ObjectId(oid)), 0, "65f1a2b3c4d5e6f708192a3b#0"),
            (ChunkSource::from(&DocId::Int64(7)), 3, "7#3"),
            (ChunkSource::from(&DocId::Int64(i64::MIN)), 0, "-9223372036854775808#0"),
            (ChunkSource::String("report".into()), 12, "report#12"),
            (ChunkSource::String("a#1".into()), 0, "a#1#0"),
            (ChunkSource::String("7".into()), 0, "~s:7#0"),
            (
                ChunkSource::String("65f1a2b3c4d5e6f708192a3b".into()),
                1,
                "~s:65f1a2b3c4d5e6f708192a3b#1",
            ),
            (ChunkSource::String("~x".into()), 0, "~s:~x#0"),
            (ChunkSource::String("007".into()), 0, "007#0"),
            (
                ChunkSource::from(&DocId::Binary { subtype: 0, bytes: vec![0, 1, 0xfe] }),
                2,
                "~b:0001fe.00#2",
            ),
            (
                ChunkSource::from(&DocId::Binary { subtype: 4, bytes: vec![0xab; 16] }),
                0,
                "~b:abababababababababababababababab.04#0",
            ),
            (ChunkSource::Decimal128([0x11; 19]), 0, "~d:11111111111111111111111111111111111111#0"),
            (
                ChunkSource::Binary { subtype: 0x80, bytes: Vec::new() },
                4294967295,
                "~b:.80#4294967295",
            ),
        ];
        for (source, chunk, expected) in golden {
            assert_eq!(VectorRecord::id(&source, chunk), DocId::String(expected.into()));
        }
        assert_eq!(
            VectorRecord::run_prefix(&DocId::Binary { subtype: 0, bytes: vec![0, 1] }),
            "~b:0001.00#"
        );
        assert_eq!(
            VectorRecord::run_prefix(&DocId::Binary { subtype: 0x80, bytes: vec![0, 1] }),
            "~b:0001.80#"
        );
        assert_eq!(VectorRecord::run_prefix(&DocId::String("7".into())), "~s:7#");
        assert_eq!(VectorRecord::run_prefix(&DocId::Int64(7)), "7#");
        assert_eq!(VectorRecord::source_key(&DocId::String("7".into())), "~s:7");
        assert_eq!(VectorRecord::source_key(&DocId::Int64(7)), "7");
    }

    /// A binary source is exact: its subtype is part of the source, the
    /// document it names, the run it belongs to and its source key.
    #[test]
    fn a_binary_source_is_exact_in_its_subtype() {
        let zero = DocId::Binary { subtype: 0, bytes: vec![1, 2] };
        let four = DocId::Binary { subtype: 4, bytes: vec![1, 2] };
        let (s0, s4) = (ChunkSource::from(&zero), ChunkSource::from(&four));
        assert_eq!(s0, ChunkSource::Binary { subtype: 0, bytes: vec![1, 2] });
        assert_eq!(s4, ChunkSource::Binary { subtype: 4, bytes: vec![1, 2] });
        assert_eq!(s0.document(), Some(zero.clone()));
        assert_eq!(s4.document(), Some(four.clone()));
        assert!(s0.is_of(&zero) && s4.is_of(&four));
        assert!(!s0.is_of(&four) && !s4.is_of(&zero));
        assert_ne!(VectorRecord::source_key(&zero), VectorRecord::source_key(&four));
        // The run of BinData(4, X) matches none of BinData(0, X)'s chunk ids, and
        // the other way round.
        let (run0, run4) = (VectorRecord::run_prefix(&zero), VectorRecord::run_prefix(&four));
        for n in [0, 1, 9, 10, u32::MAX] {
            let chunk0 = VectorRecord::id(&s0, n);
            let chunk4 = VectorRecord::id(&s4, n);
            assert!(text(&chunk0).starts_with(&run0) && !text(&chunk0).starts_with(&run4), "{n}");
            assert!(text(&chunk4).starts_with(&run4) && !text(&chunk4).starts_with(&run0), "{n}");
        }
    }

    /// Above `i64::MAX`, as half of all fingerprints are: the value BSON would
    /// refuse as a `u64`.
    const HIGH: u64 = 0xdead_beef_0bad_c0de;

    #[test]
    fn staleness_compares_against_the_document_version() {
        let current = 7;
        for config in [None, Some(current)] {
            for unstamped in [Unstamped::ByVersion, Unstamped::Stale] {
                let r = VectorRecord { config, ..record(0, 100) };
                let stale = |hlc_ms| r.is_stale(version(Hlc::new(hlc_ms, 0)), current, unstamped);
                assert!(stale(200), "a newer document makes vectors stale");
                if config.is_some() || unstamped == Unstamped::ByVersion {
                    assert!(!stale(100), "the same version is not stale");
                    assert!(!stale(50), "an older version must not mark it stale");
                }
            }
        }
    }

    /// The configuration a record says made it (ADR-203): another one makes it
    /// stale whatever its version, and the current one leaves the version to
    /// decide, even when records with no fingerprint are to be read as stale.
    #[test]
    fn staleness_compares_the_configuration_a_record_carries() {
        let at = Hlc::new(100, 0);
        let under = |config| VectorRecord { config: Some(config), ..record(0, 100) };
        for unstamped in [Unstamped::ByVersion, Unstamped::Stale] {
            assert!(
                under(HIGH).is_stale(version(at), 7, unstamped),
                "made under another configuration"
            );
            assert!(!under(HIGH).is_stale(version(at), HIGH, unstamped), "made under this one");
        }
    }

    /// A record with no fingerprint (a client's in a collection the server
    /// embeds) is judged by its version unless the caller knows the
    /// configuration changed. Reading it as stale everywhere would re-embed
    /// every such record.
    #[test]
    fn a_record_without_a_fingerprint_is_judged_as_the_caller_says() {
        let r = record(0, 100);
        assert!(!r.is_stale(version(Hlc::new(100, 0)), HIGH, Unstamped::ByVersion));
        assert!(r.is_stale(version(Hlc::new(100, 0)), HIGH, Unstamped::Stale));
    }

    /// At the document's own stamp the text decides.
    #[test]
    fn at_an_equal_stamp_another_text_is_stale() {
        let r = VectorRecord { text_fp: Some([2; 16]), ..record(0, 100) };
        let at = |ms| version(Hlc::new(ms, 0));
        assert!(r.is_stale(at(100), 7, Unstamped::ByVersion), "made from another text");
        let same = VectorRecord { text_fp: Some([1; 16]), ..record(0, 100) };
        assert!(!same.is_stale(at(100), 7, Unstamped::ByVersion), "made from this one");
    }

    /// A record made from a stamp above this member's is of a document this member has yet to take: made again here it
    /// would be made from the older text, over the newer.
    #[test]
    fn above_the_stored_stamp_another_text_is_left() {
        let r = VectorRecord { text_fp: Some([2; 16]), ..record(0, 100) };
        assert!(!r.is_stale(version(Hlc::new(50, 0)), 7, Unstamped::ByVersion));
    }

    #[test]
    fn a_record_with_no_text_fingerprint_is_judged_by_its_version_alone() {
        let r = record(0, 100);
        assert!(!r.is_stale(version(Hlc::new(100, 0)), 7, Unstamped::ByVersion));
        assert!(r.is_stale(version(Hlc::new(101, 0)), 7, Unstamped::ByVersion));
    }

    /// An empty set is believed only with both fingerprints of the stored document, and left where it is from above.
    #[test]
    fn an_empty_set_is_current_only_with_both_fingerprints() {
        let at = Hlc::new(100, 0);
        let set = |config, text_fp, from: u64| {
            VectorRecord::empty_set(
                DocId::Int64(7),
                Stamp::new(Hlc::new(from, 0), NodeId::from_bytes([0; 16]), Epoch::ZERO),
                Hlc::new(from, 1),
                None,
                Vec::new(),
                config,
                text_fp,
            )
        };
        for unstamped in [Unstamped::ByVersion, Unstamped::Stale] {
            let stale = |r: &VectorRecord| r.is_stale(version(at), 7, unstamped);
            assert!(!stale(&set(Some(7), Some([1; 16]), 100)), "the owner's own is current");
            assert!(stale(&set(None, None, 100)), "a client's is not");
            assert!(stale(&set(Some(7), None, 100)), "one with no text fingerprint is not");
            assert!(stale(&set(None, Some([1; 16]), 100)), "one with no configuration is not");
            assert!(stale(&set(Some(8), Some([1; 16]), 100)), "another configuration's is not");
            assert!(stale(&set(Some(7), Some([2; 16]), 100)), "another text's is not");
            assert!(stale(&set(Some(7), Some([1; 16]), 50)), "one from below is stale");
            assert!(!stale(&set(None, None, 150)), "one from above is left");
        }
    }

    /// The order of the sets: the version of the document first, then the id.
    #[test]
    fn the_sets_of_a_document_are_ordered_by_version_then_id() {
        let (a, b) = (record(0, 100), record(0, 200));
        use std::cmp::Ordering::{Equal, Greater, Less};
        assert_eq!(a.cmp_set(&b), Less);
        let later_id = VectorRecord { set: Hlc::new(100, 9), ..record(0, 100) };
        assert!(a.cmp_set(&later_id) == Less && later_id.cmp_set(&b) == Less);
        // The same set is the same, whichever chunk is asked.
        assert_eq!(a.cmp_set(&VectorRecord { chunk: 3, ..a.clone() }), Equal);
        // One hlc, two stamps: the node and then the epoch decide, whatever the set ids.
        let node = |n: u8, set: u64| VectorRecord {
            source_node: NodeId::from_bytes([n; 16]),
            set: Hlc::new(set, 0),
            ..record(0, 100)
        };
        assert_eq!(node(9, 1).cmp_set(&node(1, 9)), Greater);
        assert_eq!(node(1, 9).cmp_set(&node(9, 1)), Less);
        let epoch = |e: u64, set: u64| VectorRecord {
            source_epoch: Epoch::from_u64(e),
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(set, 0),
            ..record(0, 100)
        };
        assert_eq!(epoch(7, 1).cmp_set(&epoch(2, 9)), Greater);
        assert!(!a.is_empty_set() && VectorRecord { vector: vec![], ..a }.is_empty_set());
    }

    /// The stored form: sixteen bytes of binary or a null, under a key that is always there. A record that lacks the
    /// key does not decode, and is never read as one with no fingerprint.
    #[test]
    fn the_text_fingerprint_is_a_stored_value_whether_or_not_there_is_one() {
        let fingerprint: [u8; 16] = std::array::from_fn(|i| i as u8 * 16);
        for text_fp in [None, Some(fingerprint)] {
            let r = VectorRecord { text_fp, ..record(1, 5) };
            let doc = bson::serialize_to_document(&r).unwrap();
            match (text_fp, doc.get("text_fp")) {
                (None, Some(bson::Bson::Null)) => {}
                (Some(bytes), Some(bson::Bson::Binary(stored))) => {
                    assert_eq!(stored.bytes, bytes);
                }
                other => panic!("the stored value: {other:?}"),
            }
            let bytes = bson::serialize_to_vec(&r).unwrap();
            assert_eq!(bson::deserialize_from_slice::<VectorRecord>(&bytes).unwrap(), r);
            assert_eq!(bson::deserialize_from_document::<VectorRecord>(doc.clone()).unwrap(), r);
            let text = serde_json::to_string(&r).unwrap();
            assert_eq!(serde_json::from_str::<VectorRecord>(&text).unwrap(), r);
            let mut lacking = doc;
            lacking.remove("text_fp");
            assert!(bson::deserialize_from_document::<VectorRecord>(lacking).is_err());
        }
    }

    /// The lives a record was made from are a stored value whether or not there are any: the key is always written, and a
    /// record that lacks it does not decode, in any of the forms a record travels in.
    #[test]
    fn the_lives_are_a_stored_value_whether_or_not_there_are_any() {
        let node = crate::NodeId::from_bytes([3; 16]);
        let life = |ms: u64| Stamp::new(Hlc::new(ms, 0), node, crate::Epoch::ZERO);
        for lives in [Vec::new(), vec![life(7)], vec![life(7), life(9)]] {
            let r = VectorRecord { source_lives: lives.clone(), ..record(1, 5) };
            let doc = bson::serialize_to_document(&r).unwrap();
            assert_eq!(doc.get_array("source_lives").map(Vec::len).ok(), Some(lives.len()));
            let bytes = bson::serialize_to_vec(&r).unwrap();
            assert_eq!(bson::deserialize_from_slice::<VectorRecord>(&bytes).unwrap(), r);
            assert_eq!(bson::deserialize_from_document::<VectorRecord>(doc.clone()).unwrap(), r);
            let text = serde_json::to_string(&r).unwrap();
            assert_eq!(serde_json::from_str::<VectorRecord>(&text).unwrap(), r);
            let mut lacking = doc;
            lacking.remove("source_lives");
            assert!(bson::deserialize_from_document::<VectorRecord>(lacking).is_err());
            let mut json: serde_json::Value = serde_json::from_str(&text).unwrap();
            json.as_object_mut().unwrap().remove("source_lives");
            assert!(serde_json::from_value::<VectorRecord>(json).is_err());
        }
    }

    #[test]
    fn records_round_trip_through_json() {
        let r = record(1, 5);
        let text = serde_json::to_string(&r).unwrap();
        assert_eq!(serde_json::from_str::<VectorRecord>(&text).unwrap(), r);
        let stamped = VectorRecord { config: Some(HIGH), ..record(1, 5) };
        let text = serde_json::to_string(&stamped).unwrap();
        assert_eq!(serde_json::from_str::<VectorRecord>(&text).unwrap(), stamped);
    }

    /// A record with no fingerprint stores no `config` key.
    #[test]
    fn a_record_with_no_fingerprint_stores_no_key() {
        let doc = bson::serialize_to_document(&record(3, 42)).unwrap();
        assert!(!doc.contains_key("config"), "{doc:?}");
        let stamped = VectorRecord { config: Some(HIGH), ..record(3, 42) };
        let doc = bson::serialize_to_document(&stamped).unwrap();
        assert!(doc.contains_key("config"), "the fingerprint is stored: {doc:?}");
        // A fingerprint above `i64::MAX` encodes at all, which as a plain `u64`
        // BSON would refuse, and it comes back whole.
        assert_eq!(bson::deserialize_from_document::<VectorRecord>(doc).unwrap(), stamped);
    }

    // -----------------------------------------------------------------------
    // Similarity
    // -----------------------------------------------------------------------

    #[test]
    fn cosine_ranks_by_angle_not_magnitude() {
        let query = [1.0, 0.0];
        // Same direction, very different length — cosine should call them equal.
        assert!((cosine(&query, &[1.0, 0.0]) - 1.0).abs() < 1e-6);
        assert!((cosine(&query, &[100.0, 0.0]) - 1.0).abs() < 1e-6);
        // Orthogonal, then opposite.
        assert!(cosine(&query, &[0.0, 1.0]).abs() < 1e-6);
        assert!((cosine(&query, &[-1.0, 0.0]) + 1.0).abs() < 1e-6);
    }

    #[test]
    fn a_zero_vector_scores_neutral_rather_than_nan() {
        // A NaN here would poison the ranking comparison silently.
        let score = similarity(&[0.0, 0.0], &[1.0, 0.0], Metric::Cosine);
        assert!(score.is_finite(), "got {score}");
        assert_eq!(score, 0.0);
    }

    #[test]
    fn every_metric_scores_higher_for_a_closer_match() {
        // The ranking layer must not need to know which metrics are distances.
        let query = [1.0, 0.0];
        let near = [0.9, 0.1];
        let far = [-1.0, 0.0];

        for metric in [Metric::Cosine, Metric::Dot, Metric::Euclidean] {
            let near_score = similarity(&query, &near, metric);
            let far_score = similarity(&query, &far, metric);
            assert!(
                near_score > far_score,
                "{metric:?}: near {near_score} should outrank far {far_score}"
            );
        }
    }

    #[test]
    fn euclidean_is_negated_so_higher_is_better() {
        let identical = similarity(&[1.0, 2.0], &[1.0, 2.0], Metric::Euclidean);
        assert_eq!(identical, 0.0, "an exact match is the maximum euclidean score");
        assert!(similarity(&[0.0, 0.0], &[3.0, 4.0], Metric::Euclidean) < 0.0);
    }

    #[test]
    fn similarity_matches_scalar_reference_across_lengths_and_edge_cases() {
        let scalar_dot = |a: &[f32], b: &[f32]| -> f32 {
            a.iter().zip(b).map(|(x, y)| f64::from(*x) * f64::from(*y)).sum::<f64>() as f32
        };
        let scalar_cosine = |a: &[f32], b: &[f32]| -> f32 {
            let na: f64 = a.iter().map(|x| f64::from(*x) * f64::from(*x)).sum();
            let nb: f64 = b.iter().map(|x| f64::from(*x) * f64::from(*x)).sum();
            let denom = na.sqrt() * nb.sqrt();
            if denom == 0.0 {
                return 0.0;
            }
            let d: f64 = a.iter().zip(b).map(|(x, y)| f64::from(*x) * f64::from(*y)).sum();
            (d / denom) as f32
        };
        let scalar_euclid = |a: &[f32], b: &[f32]| -> f32 {
            -(a.iter()
                .zip(b)
                .map(|(x, y)| {
                    let d = f64::from(*x) - f64::from(*y);
                    d * d
                })
                .sum::<f64>()
                .sqrt() as f32)
        };

        let make = |seed: u64, n: usize| -> Vec<f32> {
            let mut s = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (0..n)
                .map(|_| {
                    s = s.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                    ((s >> 33) as f32 / (u32::MAX as f32)) - 0.5
                })
                .collect()
        };

        for len in [0usize, 1, 2, 3, 4, 5, 7, 8, 15, 16, 384, 1536] {
            let a = make(17 + len as u64, len);
            let b = make(91 + len as u64, len);
            let tol = if len == 0 { 0.0 } else { 1e-4 };
            assert!(
                (similarity(&a, &b, Metric::Dot) - scalar_dot(&a, &b)).abs() <= tol,
                "dot mismatch at len={len}"
            );
            assert!(
                (similarity(&a, &b, Metric::Cosine) - scalar_cosine(&a, &b)).abs() <= 1e-5,
                "cosine mismatch at len={len}"
            );
            assert!(
                (similarity(&a, &b, Metric::Euclidean) - scalar_euclid(&a, &b)).abs() <= tol,
                "euclidean mismatch at len={len}"
            );
        }

        // Large magnitudes where `na_sum * nb_sum` would overflow f32, while
        // `na_sum.sqrt() * nb_sum.sqrt()` stays finite.
        let large_a = [1e15_f32, 0.0, 0.0, 0.0, 0.0];
        let large_b = [1e15_f32, 0.0, 0.0, 0.0, 0.0];
        let large_cos = similarity(&large_a, &large_b, Metric::Cosine);
        assert!((large_cos - 1.0).abs() < 1e-6, "large_cos={large_cos}");

        // Overflowing squares behave like the previous scalar implementation.
        assert!(
            similarity(&[3e38, 0.0, 0.0, 0.0], &[3e38, 0.0, 0.0, 0.0], Metric::Cosine).is_nan()
        );
        assert_eq!(similarity(&[1e20, 0.0, 0.0, 0.0], &[1.0, 0.0, 0.0, 0.0], Metric::Cosine), 0.0);

        // Zero vectors and NaN inputs.
        assert_eq!(similarity(&[0.0; 7], &[1.0; 7], Metric::Cosine), 0.0);
        assert_eq!(similarity(&[1.0; 7], &[0.0; 7], Metric::Cosine), 0.0);
        assert!(similarity(&[f32::NAN, 1.0, 0.0, 0.0, 0.0], &[1.0; 5], Metric::Cosine).is_nan());
        assert!(similarity(&[f32::NAN, 1.0, 0.0, 0.0, 0.0], &[1.0; 5], Metric::Dot).is_nan());
        assert!(similarity(&[f32::NAN, 1.0, 0.0, 0.0, 0.0], &[1.0; 5], Metric::Euclidean).is_nan());

        // Mismatched lengths include tail components in each vector's own norm,
        // matching `dot(a, b) / (norm(a) * norm(b))`.
        let mismatched = similarity(&[3.0, 0.0], &[3.0, 0.0, 4.0], Metric::Cosine);
        assert!((mismatched - 0.6).abs() < 1e-6, "mismatched={mismatched}");
        let mismatched_rev = similarity(&[3.0, 0.0, 4.0], &[3.0, 0.0], Metric::Cosine);
        assert!((mismatched_rev - 0.6).abs() < 1e-6, "mismatched_rev={mismatched_rev}");
    }

    #[test]
    fn marker_and_record_are_ordered_by_lives_under_field_and_by_stamp_under_document() {
        use std::cmp::Ordering;
        let node = crate::NodeId::from_bytes([5; 16]);
        let st = |ms: u64| Stamp::new(Hlc::new(ms, 0), node, crate::Epoch::ZERO);
        let l1 = st(10);
        let l2 = st(20);
        let head = |ms: u64, set: u64, lives: Vec<Stamp>, marker: bool| SetHead {
            source_stamp: st(ms),
            set: Hlc::new(set, 0),
            lives,
            marker,
        };

        // Field: marker naming L1 outranks record naming L1 even with a lower stamp and set id.
        let m_l1 = head(100, 100, vec![l1], true);
        let r_l1_high = head(500, 500, vec![l1], false);
        assert_eq!(r_l1_high.cmp_set(&m_l1), Ordering::Less);
        assert_eq!(m_l1.cmp_set(&r_l1_high), Ordering::Greater);

        // Field: marker naming L1 is BELOW record naming L2 even when marker has a higher stamp.
        let m_l1_high = head(900, 900, vec![l1], true);
        let r_l2_low = head(50, 50, vec![l2], false);
        assert_eq!(r_l2_low.cmp_set(&m_l1_high), Ordering::Greater);
        assert_eq!(m_l1_high.cmp_set(&r_l2_low), Ordering::Less);

        // Field: marker must name EVERY life of a two-life record to outrank it.
        let r_both = head(50, 50, vec![l1, l2], false);
        assert_eq!(r_both.cmp_set(&m_l1_high), Ordering::Greater);
        assert_eq!(m_l1_high.cmp_set(&r_both), Ordering::Less);
        let m_both_low = head(10, 10, vec![l1, l2], true);
        assert_eq!(r_both.cmp_set(&m_both_low), Ordering::Less);
        assert_eq!(m_both_low.cmp_set(&r_both), Ordering::Greater);

        // Two markers are ordered by stamp/set, not lives.
        assert_eq!(m_l1_high.cmp_set(&m_both_low), Ordering::Greater);
        assert_eq!(m_both_low.cmp_set(&m_l1_high), Ordering::Less);

        // Client empty set (marker = false) is ordered by stamp/set, never as a marker.
        let client_empty = head(100, 100, vec![l1], false);
        assert_eq!(r_l1_high.cmp_set(&client_empty), Ordering::Greater);
        assert_eq!(client_empty.cmp_set(&r_l1_high), Ordering::Less);

        // Document collection (non-marker has empty lives): marker is ordered by stamp/set.
        let doc_marker_low = head(100, 100, Vec::new(), true);
        let doc_rec_high = head(200, 200, Vec::new(), false);
        assert_eq!(doc_rec_high.cmp_set(&doc_marker_low), Ordering::Greater);
        assert_eq!(doc_marker_low.cmp_set(&doc_rec_high), Ordering::Less);

        // Serialization: cleanup_marker sets marker=true, empty_set sets marker=false (omitted).
        let mk = VectorRecord::cleanup_marker(DocId::Int64(1), st(100), Hlc::new(100, 0), vec![l1]);
        assert!(mk.marker);
        let mk_doc = bson::serialize_to_document(&mk).unwrap();
        assert_eq!(mk_doc.get_bool("marker").ok(), Some(true));
        assert_eq!(bson::deserialize_from_document::<VectorRecord>(mk_doc).unwrap(), mk);

        let em = VectorRecord::empty_set(
            DocId::Int64(1),
            st(100),
            Hlc::new(101, 0),
            None,
            vec![l1],
            None,
            None,
        );
        assert!(!em.marker);
        let em_doc = bson::serialize_to_document(&em).unwrap();
        assert!(!em_doc.contains_key("marker"));
        assert_eq!(bson::deserialize_from_document::<VectorRecord>(em_doc).unwrap(), em);
    }

    #[test]
    fn cosine_with_norms_matches_similarity_bit_for_bit() {
        for dim in [0usize, 1, 3, 7, 8, 9, 15, 16, 384, 1536] {
            let a: Vec<f32> = (0..dim).map(|i| ((i as f32 * 0.37).sin()) * 1.3 - 0.2).collect();
            let b: Vec<f32> = (0..dim).map(|i| ((i as f32 * 0.73).cos()) * 0.9 + 0.1).collect();
            let direct = similarity(&a, &b, Metric::Cosine);
            let cached = cosine_with_norms(&a, vector_norm(&a), &b, vector_norm(&b));
            assert_eq!(
                direct.to_bits(),
                cached.to_bits(),
                "bit-for-bit mismatch at dim={dim}: direct={direct} cached={cached}"
            );
        }
        // Zero vector yields 0.0 identically.
        let z = vec![0.0f32; 13];
        let v = vec![1.0f32; 13];
        assert_eq!(
            similarity(&z, &v, Metric::Cosine).to_bits(),
            cosine_with_norms(&z, vector_norm(&z), &v, vector_norm(&v)).to_bits()
        );
    }

    #[test]
    fn encode_bson_with_id_first_is_byte_identical_to_serde_across_all_variants() {
        let reference = |id: &DocId, rec: &VectorRecord| -> Vec<u8> {
            let doc = bson::serialize_to_document(rec).expect("serde serialize_to_document");
            let mut out = bson::Document::new();
            out.insert("_id", id.to_bson());
            for (k, v) in doc {
                if k != "_id" {
                    out.insert(k, v);
                }
            }
            bson::serialize_to_vec(&out).expect("bson serialize_to_vec")
        };

        let dec_id = DocId::try_from_bson(&bson::Bson::Decimal128("12.345".parse().unwrap()))
            .expect("decimal id");
        let sources = [
            DocId::ObjectId(bson::oid::ObjectId::from_bytes([0xab; 12])),
            DocId::String("plain-doc-id".into()),
            DocId::String("~s:reserved#hash".into()),
            DocId::Int64(-9_876_543_210),
            DocId::Binary { subtype: 4, bytes: vec![1, 2, 3, 4, 5, 6] },
            dec_id,
        ];
        let node1 = NodeId::from_bytes([1; 16]);
        let node2 = NodeId::from_bytes([0xde; 16]);
        let ep1 = Epoch::ZERO;
        let ep2 = Epoch::from_u64(0x1234_5678_9abc_def0);
        let live1 = Stamp::new(Hlc::new(10_000, 1), node1, ep1);
        let live2 = Stamp::new(Hlc::new(20_000, 65_535), node2, ep2);
        let vec384: Vec<f32> = (0..384).map(|i| ((i as f32) - 192.0) * 0.0137).collect();

        for (i, src) in sources.iter().enumerate() {
            let chunk_id = VectorRecord::id(&ChunkSource::from(src), i as u32);
            let cases = [
                // Typical 384D byo record
                VectorRecord {
                    source: src.clone(),
                    chunk: i as u32,
                    source_hlc: Hlc::new(1_700_000_000_000 + i as u64, i as u16),
                    source_node: node1,
                    source_epoch: ep2,
                    source_lives: vec![],
                    marker: false,
                    set: Hlc::new(1_700_000_000_999, 7),
                    vector: vec384.clone(),
                    text: "hello world café — chunk text".into(),
                    config: Some(u64::MAX - i as u64),
                    source_oldest: Some(Hlc::new(1_700_000_000_000, 0)),
                    text_fp: None,
                },
                // Field collection record with lives, text_fp, marker=true, no config, empty vec
                VectorRecord {
                    source: src.clone(),
                    chunk: u32::MAX,
                    source_hlc: Hlc::new(0, 0),
                    source_node: node2,
                    source_epoch: ep1,
                    source_lives: vec![live1, live2],
                    marker: true,
                    set: Hlc::new(999, 12),
                    vector: vec![],
                    text: String::new(),
                    config: None,
                    source_oldest: None,
                    text_fp: Some([0xfe; 16]),
                },
            ];
            for rec in &cases {
                let fast = rec.encode_bson_with_id_first(&chunk_id).expect("fast encode");
                let slow = reference(&chunk_id, rec);
                assert_eq!(fast, slow, "byte mismatch for source={src:?} marker={}", rec.marker);
                // Also test non-String `_id` directly to cover every `DocId` arm of `_id`.
                let fast_self = rec.encode_bson_with_id_first(src).expect("fast encode self id");
                let slow_self = reference(src, rec);
                assert_eq!(fast_self, slow_self, "byte mismatch for _id={src:?}");
            }
        }

        // `wall_ms > i64::MAX` returns an error just like `bson::serialize_to_document`.
        let bad = VectorRecord {
            source: DocId::Int64(1),
            chunk: 0,
            source_hlc: Hlc::new(u64::MAX, 0),
            source_node: node1,
            source_epoch: ep1,
            source_lives: vec![],
            marker: false,
            set: Hlc::new(1, 0),
            vector: vec![0.1],
            text: String::new(),
            config: None,
            source_oldest: None,
            text_fp: None,
        };
        assert!(bad.encode_bson_with_id_first(&DocId::String("1#0".into())).is_err());
    }
}
