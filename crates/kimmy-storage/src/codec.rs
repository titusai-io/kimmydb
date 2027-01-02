//! On-disk binary formats for the hot-path records.
//!
//! These are hand-rolled rather than derived. A derive-based codec ties the
//! on-disk layout to a dependency's internal versioning, and the oplog format
//! is also the replication wire format — two reasons the bytes need to be
//! something we specify explicitly and can evolve deliberately. Every record
//! leads with a format version so a future change is detectable rather than
//! silently misparsed.
//!
//! Cold metadata (collection definitions) uses JSON instead; see
//! [`crate::meta`]. It is read rarely and being human-inspectable during
//! debugging is worth more than the bytes. [`from_row`] reads it.

use std::borrow::Cow;

use kimmy_core::merge_state::{MergeState, WriterId};
use kimmy_core::{
    DocId, DocRecord, HLC_ENCODED_LEN, Hlc, OpKind, OplogEntry, Stamp, ids::CollectionId,
};

use crate::error::{Result, StorageError};

/// Bumped only for incompatible layout changes.
pub const FORMAT_VERSION: u8 = 1;

/// A stamp's stored width: `hlc ‖ node ‖ epoch`, 44 bytes ([`Stamp::KEY_LEN`]).
pub(crate) const STAMP_LEN: usize = Stamp::KEY_LEN;
/// Sentinel length meaning "this optional field is absent".
const NONE_LEN: u32 = u32::MAX;

fn corrupt(what: &str) -> StorageError {
    StorageError::Corrupt(what.to_string())
}

// ---------------------------------------------------------------------------
// JSON rows
// ---------------------------------------------------------------------------

/// The most levels of nesting (an array or an object is one) that a JSON reader takes unless it
/// is told otherwise, and so the most a definition may have when it is set
/// ([`crate::meta::check_definition`]).
pub(crate) const MAX_JSON_LEVELS: usize = 127;

/// The most levels [`from_row`] reads. A definition arrives in JSON of at most
/// [`MAX_JSON_LEVELS`], and its row puts at most three levels around it and three in the place
/// of one value, so no release has stored a row near this. A row is read by recursion, and
/// this many levels take a small part of the stack of a server's thread.
pub(crate) const MAX_ROW_LEVELS: usize = 256;

/// How deep the brackets of `json` are nested. Of JSON that this process wrote: nothing else about
/// it is checked.
pub(crate) fn json_levels(json: &[u8]) -> usize {
    let (mut open, mut most) = (0_usize, 0);
    let mut bytes = json.iter();
    while let Some(byte) = bytes.next() {
        match byte {
            b'[' | b'{' => {
                open += 1;
                most = most.max(open);
            }
            b']' | b'}' => open = open.saturating_sub(1),
            // A string to its end, over the character after each backslash.
            b'"' => {
                while let Some(byte) = bytes.next() {
                    match byte {
                        b'\\' => _ = bytes.next(),
                        b'"' => break,
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    most
}

/// Read a row stored as JSON: **every such row is read here**, whatever it holds.
///
/// Up to 0.75.0 a definition (a validator, a partial index filter, the schema of a summary) was
/// stored without a look at how deep its row became, and the reader's own limit then refused the
/// row: the collection could not be read, listed or dropped, and the node did not start again. A
/// definition that deep is refused when it is set now, and the rows that hold one are read here.
pub(crate) fn from_row<T: serde::de::DeserializeOwned>(json: &[u8]) -> serde_json::Result<T> {
    let limited = match serde_json::from_slice(json) {
        Ok(row) => return Ok(row),
        Err(e) => e,
    };
    if !(MAX_JSON_LEVELS + 1..=MAX_ROW_LEVELS).contains(&json_levels(json)) {
        return Err(limited);
    }
    let mut reader = serde_json::Deserializer::from_slice(json);
    reader.disable_recursion_limit();
    let row = T::deserialize(&mut reader)?;
    reader.end()?;
    Ok(row)
}

// ---------------------------------------------------------------------------
// Primitives
// ---------------------------------------------------------------------------

fn put_stamp(stamp: &Stamp, out: &mut Vec<u8>) {
    out.extend_from_slice(&stamp.to_key_bytes());
}

fn take_stamp(input: &mut &[u8]) -> Result<Stamp> {
    let bytes = take(input, STAMP_LEN)?;
    let key: [u8; STAMP_LEN] = bytes.try_into().expect("STAMP_LEN bytes");
    Ok(Stamp::from_key_bytes(key))
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if input.len() < n {
        return Err(corrupt("record ended early"));
    }
    let (head, tail) = input.split_at(n);
    *input = tail;
    Ok(head)
}

fn take_u32(input: &mut &[u8]) -> Result<u32> {
    let bytes = take(input, 4)?;
    Ok(u32::from_be_bytes(bytes.try_into().expect("4 bytes")))
}

fn put_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn take_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = take_u32(input)? as usize;
    take(input, len)
}

fn put_opt_bytes(bytes: Option<&[u8]>, out: &mut Vec<u8>) {
    match bytes {
        Some(b) => put_bytes(b, out),
        None => out.extend_from_slice(&NONE_LEN.to_be_bytes()),
    }
}

fn take_opt_bytes<'a>(input: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
    let len = take_u32(input)?;
    if len == NONE_LEN {
        return Ok(None);
    }
    Ok(Some(take(input, len as usize)?))
}

fn check_version(input: &mut &[u8]) -> Result<()> {
    let version = take(input, 1)?[0];
    if version != FORMAT_VERSION {
        return Err(StorageError::UnsupportedFormat { found: version, expected: FORMAT_VERSION });
    }
    Ok(())
}

/// The format version of a record that carries the merge state of a `field` collection's
/// document: `version ‖ stamp ‖ deleted ‖ varint meta_len ‖ meta ‖ body` for a document
/// record, and the same flag for an oplog entry. A `document` collection never writes it.
pub const META_FORMAT_VERSION: u8 = 2;

/// The format version of a record whose merge state is the one a fresh insert of its body gives, and is therefore
/// not stored (ADR-308): in its place stands the state's hash. `version ‖ stamp ‖ 0 ‖ hash ‖ body` for a document
/// record; for an oplog entry the hash is where version 2 has the state.
///
/// The state is built again from the body, the stamp and [`MergeState::encode_fresh_insert_compact`] when it is
/// asked for, and the hash has to agree. **What that function gives is part of this format.**
pub const FRESH_FORMAT_VERSION: u8 = 3;

/// The width of a merge state's hash.
const HASH_LEN: usize = 16;

/// How a record or an entry holds its merge state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Form {
    /// It has none: a `document` collection's.
    Without,
    /// Its bytes are stored.
    Stored,
    /// It is a fresh insert's: only its hash is stored.
    Fresh,
}

fn take_form(input: &mut &[u8]) -> Result<Form> {
    match take(input, 1)?[0] {
        FORMAT_VERSION => Ok(Form::Without),
        META_FORMAT_VERSION => Ok(Form::Stored),
        FRESH_FORMAT_VERSION => Ok(Form::Fresh),
        found => Err(StorageError::UnsupportedFormat { found, expected: FRESH_FORMAT_VERSION }),
    }
}

fn take_hash(input: &mut &[u8]) -> Result<[u8; HASH_LEN]> {
    Ok(take(input, HASH_LEN)?.try_into().expect("HASH_LEN bytes"))
}

/// The merge state of a fresh insert of `body` at `stamp`, which has the hash `hash`.
fn fresh_state(stamp: &Stamp, body: &[u8], hash: &[u8; HASH_LEN]) -> Result<Vec<u8>> {
    let writer = WriterId { node: stamp.node, epoch: stamp.epoch };
    let document = kimmy_core::document_of_body(body)?;
    let (state, found) = MergeState::encode_fresh_insert_compact(writer, stamp.hlc, &document)
        .map_err(|e| corrupt(&format!("a fresh record's body has no merge state: {e:?}")))?;
    if found != *hash {
        return Err(corrupt("the merge state of a fresh record is not the one it was stored with"));
    }
    Ok(state)
}

/// The hash of `state` if it is the merge state of a fresh insert of `body` at `stamp`, byte for byte: then it can be
/// left out. What is stored is thereby a function of what it says, whichever way it came to this member.
fn fresh_hash(stamp: &Stamp, body: &[u8], state: &[u8]) -> Option<[u8; HASH_LEN]> {
    fresh_document(stamp, body, state).map(|(hash, _)| hash)
}

/// [`fresh_hash`], with the document it read from the body.
fn fresh_document(
    stamp: &Stamp,
    body: &[u8],
    state: &[u8],
) -> Option<([u8; HASH_LEN], bson::Document)> {
    let writer = WriterId { node: stamp.node, epoch: stamp.epoch };
    if !MergeState::may_be_a_fresh_insert(state, &writer, stamp.hlc) {
        return None;
    }
    let document = kimmy_core::document_of_body(body).ok()?;
    let (fresh, hash) =
        MergeState::encode_fresh_insert_compact(writer, stamp.hlc, &document).ok()?;
    (fresh == state).then_some((hash, document))
}

/// The hash with which a fresh insert of `document` by this member can be stored without its state, or `None` if it has
/// to be stored with it. `body` is what the document is stored as, `state` the insert's merge state and `hash` its hash.
///
/// `state` was made of the document and is made again of the body, so the document has to come back from the body as it
/// is. Every value does but a regular expression, whose options are stored in order.
pub(crate) fn fresh_hash_of_insert(
    stamp: &Stamp,
    document: &bson::Document,
    body: &[u8],
    state: Option<&[u8]>,
    hash: &[u8; HASH_LEN],
) -> Option<[u8; HASH_LEN]> {
    fn comes_back(value: &bson::Bson) -> bool {
        use bson::Bson;
        match value {
            Bson::RegularExpression(regex) => regex.options.as_str().len() < 2,
            Bson::Array(items) => items.iter().all(comes_back),
            Bson::Document(document) => document.values().all(comes_back),
            Bson::JavaScriptCodeWithScope(code) => code.scope.values().all(comes_back),
            Bson::Double(_)
            | Bson::String(_)
            | Bson::Boolean(_)
            | Bson::Null
            | Bson::JavaScriptCode(_)
            | Bson::Int32(_)
            | Bson::Int64(_)
            | Bson::Timestamp(_)
            | Bson::Binary(_)
            | Bson::ObjectId(_)
            | Bson::DateTime(_)
            | Bson::Symbol(_)
            | Bson::Decimal128(_)
            | Bson::Undefined
            | Bson::MaxKey
            | Bson::MinKey
            | Bson::DbPointer(_) => true,
        }
    }
    let compared = || fresh_hash(stamp, body, state?);
    let fresh = if document.values().all(comes_back) { Some(*hash) } else { compared() };
    debug_assert_eq!(fresh, compared(), "a state that is left out can be made again: {document}");
    fresh
}

/// The merge state of a stored record, as far as it can be told without building or decoding one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RawState<'a> {
    /// A `document` collection's record.
    Without,
    /// The state's bytes.
    Stored(&'a [u8]),
    /// The state of a fresh insert: its hash, and one write seen, which is the record's stamp.
    Fresh([u8; HASH_LEN]),
}

impl RawState<'_> {
    /// The hash of the state without its loss records, or `None` for a record without one.
    pub fn hash(&self) -> Result<Option<[u8; HASH_LEN]>> {
        match self {
            Self::Without => Ok(None),
            Self::Stored(state) => MergeState::loss_free_hash_of(state)
                .map(Some)
                .map_err(|e| corrupt(&format!("the merge state of a record: {e:?}"))),
            Self::Fresh(hash) => Ok(Some(*hash)),
        }
    }

    /// Whether the record stored at `stamp` has seen each write in `asked`. The version vector of the state is read only
    /// when something is asked.
    pub fn covers(&self, stamp: &Stamp, asked: &[Stamp]) -> Result<Vec<bool>> {
        if asked.is_empty() {
            return Ok(Vec::new());
        }
        Ok(match self {
            Self::Without => asked.iter().map(|s| stamp >= s).collect(),
            Self::Fresh(_) => {
                asked.iter().map(|s| s.origin() == stamp.origin() && stamp.hlc >= s.hlc).collect()
            }
            Self::Stored(state) => {
                let vv = MergeState::vv_of(state)
                    .map_err(|e| corrupt(&format!("the merge state of a record: {e:?}")))?;
                let seen = |s: &Stamp| {
                    let writer = WriterId { node: s.node, epoch: s.epoch };
                    vv.get(&writer).is_some_and(|seen| *seen >= s.hlc)
                };
                asked.iter().map(seen).collect()
            }
        })
    }
}

/// A stored document record, borrowed: every reader of one goes through this.
struct RawRecord<'a> {
    stamp: Stamp,
    deleted: bool,
    state: RawState<'a>,
    body: &'a [u8],
}

impl<'a> RawRecord<'a> {
    fn read(mut input: &'a [u8]) -> Result<Self> {
        let form = take_form(&mut input)?;
        let stamp = take_stamp(&mut input)?;
        let deleted = take(&mut input, 1)?[0] != 0;
        let state = match form {
            Form::Without => RawState::Without,
            Form::Stored => {
                let len = take_varint(&mut input)?;
                RawState::Stored(take(&mut input, len)?)
            }
            Form::Fresh if deleted => {
                return Err(corrupt("a tombstone is stored as a fresh insert"));
            }
            Form::Fresh => RawState::Fresh(take_hash(&mut input)?),
        };
        // The body is the remainder; no length prefix needed since it is last.
        Ok(Self { stamp, deleted, state, body: input })
    }

    fn meta(&self) -> Result<Option<Cow<'a, [u8]>>> {
        Ok(match &self.state {
            RawState::Without => None,
            RawState::Stored(state) => Some(Cow::Borrowed(*state)),
            RawState::Fresh(hash) => Some(Cow::Owned(fresh_state(&self.stamp, self.body, hash)?)),
        })
    }
}

fn put_varint(mut n: usize, out: &mut Vec<u8>) {
    while n >= 0x80 {
        out.push((n as u8 & 0x7f) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn take_varint(input: &mut &[u8]) -> Result<usize> {
    let mut n = 0usize;
    for shift in (0..35).step_by(7) {
        let b = take(input, 1)?[0];
        n |= usize::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(n);
        }
    }
    Err(corrupt("a length is longer than five bytes"))
}

// ---------------------------------------------------------------------------
// DocId
// ---------------------------------------------------------------------------

// Unlike an index key, a document id must be *decodable* — replication has to
// reconstruct it — so this is a separate encoding from `keyenc`, which is
// one-way by design.
const DOC_ID_OBJECT_ID: u8 = 1;
const DOC_ID_STRING: u8 = 2;
const DOC_ID_INT64: u8 = 3;
const DOC_ID_BINARY: u8 = 4;
// Tag 5 was `Uuid` and is retired; it decodes as an unknown tag.
/// A `Decimal128` id: its 19 canonical bytes (`DocId`'s `Decimal128Id`).
const DOC_ID_DECIMAL128: u8 = 6;

pub fn doc_id_encoded_len(id: &DocId) -> usize {
    match id {
        DocId::ObjectId(_) => 1 + 12,
        DocId::String(s) => 1 + 4 + s.len(),
        DocId::Int64(_) => 1 + 8,
        DocId::Binary { bytes, .. } => 1 + 1 + 4 + bytes.len(),
        DocId::Decimal128(_) => 1 + kimmy_core::DECIMAL128_ID_LEN,
    }
}

pub fn encode_doc_id(id: &DocId, out: &mut Vec<u8>) {
    match id {
        DocId::ObjectId(oid) => {
            out.push(DOC_ID_OBJECT_ID);
            out.extend_from_slice(&oid.bytes());
        }
        DocId::String(s) => {
            out.push(DOC_ID_STRING);
            put_bytes(s.as_bytes(), out);
        }
        DocId::Int64(v) => {
            out.push(DOC_ID_INT64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        DocId::Binary { subtype, bytes } => {
            out.push(DOC_ID_BINARY);
            out.push(*subtype);
            put_bytes(bytes, out);
        }
        DocId::Decimal128(d) => {
            out.push(DOC_ID_DECIMAL128);
            out.extend_from_slice(&d.to_bytes());
        }
    }
}

pub fn decode_doc_id(input: &mut &[u8]) -> Result<DocId> {
    let tag = take(input, 1)?[0];
    Ok(match tag {
        DOC_ID_OBJECT_ID => {
            let bytes: [u8; 12] = take(input, 12)?.try_into().expect("12 bytes");
            DocId::ObjectId(bson::oid::ObjectId::from_bytes(bytes))
        }
        DOC_ID_STRING => {
            let bytes = take_bytes(input)?;
            DocId::String(
                String::from_utf8(bytes.to_vec())
                    .map_err(|_| corrupt("document id is not valid utf-8"))?,
            )
        }
        DOC_ID_INT64 => {
            let bytes: [u8; 8] = take(input, 8)?.try_into().expect("8 bytes");
            DocId::Int64(i64::from_be_bytes(bytes))
        }
        DOC_ID_BINARY => {
            let subtype = take(input, 1)?[0];
            DocId::Binary { subtype, bytes: take_bytes(input)?.to_vec() }
        }
        DOC_ID_DECIMAL128 => {
            let bytes = take(input, kimmy_core::DECIMAL128_ID_LEN)?;
            DocId::Decimal128(
                kimmy_core::Decimal128Id::from_bytes(bytes)
                    .ok_or_else(|| corrupt("document id is not a canonical Decimal128"))?,
            )
        }
        other => return Err(corrupt(&format!("unknown document id tag {other}"))),
    })
}

// ---------------------------------------------------------------------------
// DocRecord
// ---------------------------------------------------------------------------

/// Zero-clone encoder for a document record from borrowed parts (ADR-299). It stores `meta` as it is given:
/// [`encode_doc_record`] leaves out one that can be built again.
pub fn encode_doc_record_parts(
    stamp: &Stamp,
    deleted: bool,
    body: &[u8],
    meta: Option<&[u8]>,
) -> Vec<u8> {
    let meta_len = meta.map_or(0, <[u8]>::len);
    let mut out = Vec::with_capacity(1 + STAMP_LEN + 1 + 5 + meta_len + body.len());
    out.push(if meta.is_some() { META_FORMAT_VERSION } else { FORMAT_VERSION });
    put_stamp(stamp, &mut out);
    out.push(u8::from(deleted));
    if let Some(meta) = meta {
        put_varint(meta.len(), &mut out);
        out.extend_from_slice(meta);
    }
    out.extend_from_slice(body);
    out
}

pub fn encode_doc_record(record: &DocRecord) -> Vec<u8> {
    if let (false, Some(meta)) = (record.deleted, &record.meta)
        && let Some(hash) = fresh_hash(&record.stamp, &record.body, meta)
    {
        return encode_fresh_doc_record(&record.stamp, &record.body, &hash);
    }
    encode_doc_record_parts(&record.stamp, record.deleted, &record.body, record.meta.as_deref())
}

/// The record without its merge state: the body-only reader, for every site that reads and
/// does not write the record back. `meta` is skipped, not copied, and is `None` in the result.
pub fn decode_doc_record(input: &[u8]) -> Result<DocRecord> {
    decode_doc_record_inner(input, false)
}

/// The record with its merge state, for a site that reads a record and writes it back (a
/// body-only read there would drop the state without a sound).
pub fn decode_doc_record_with_meta(input: &[u8]) -> Result<DocRecord> {
    decode_doc_record_inner(input, true)
}

fn decode_doc_record_inner(input: &[u8], keep_meta: bool) -> Result<DocRecord> {
    let raw = RawRecord::read(input)?;
    let meta = if keep_meta { raw.meta()?.map(Cow::into_owned) } else { None };
    Ok(DocRecord { stamp: raw.stamp, deleted: raw.deleted, body: raw.body.to_vec(), meta })
}

/// Whether the document record `stored` is what the oplog entry of its version, `input` under `key`, made: the entry is an
/// insert, and the record has the entry's merge state. It has another in a `field` collection where a peer inserted a
/// document that was here already: under the version of the newer insert two upserts are joined, and of two plain
/// inserts it says that the older one is lost.
pub(crate) fn is_as_inserted(stored: &[u8], key: &[u8], input: &[u8]) -> Result<bool> {
    if decode_oplog_kind_and_collection(input)?.0 != OpKind::Insert {
        return Ok(false);
    }
    let state = RawRecord::read(stored)?.state;
    if matches!(state, RawState::Without) {
        return Ok(true);
    }
    let (entry, left_out) = decode_oplog_entry_leaving_out(key, input)?;
    Ok(match state {
        RawState::Without => true,
        RawState::Stored(state) => entry.meta.as_deref() == Some(state),
        RawState::Fresh(hash) => left_out == Some(hash),
    })
}

/// A live document record whose merge state is a fresh insert's, with the hash `hash`: the state is not stored
/// ([`FRESH_FORMAT_VERSION`]). The caller has built the state and knows that it is that one.
pub(crate) fn encode_fresh_doc_record(stamp: &Stamp, body: &[u8], hash: &[u8; 16]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + STAMP_LEN + 1 + HASH_LEN + body.len());
    out.push(FRESH_FORMAT_VERSION);
    put_stamp(stamp, &mut out);
    out.push(0);
    out.extend_from_slice(hash);
    out.extend_from_slice(body);
    out
}

/// The hash of the merged state an encoded document record carries, read from the stored bytes
/// without copying or decoding the state: `None` for a version 1 record (no state) or bytes
/// that are not a record.
pub fn doc_record_state_hash(input: &[u8]) -> Option<[u8; 16]> {
    RawRecord::read(input).ok()?.state.hash().ok()?
}

/// The merged-state bytes of an encoded record: `None` for a version 1 record.
pub(crate) fn doc_record_meta(input: &[u8]) -> Result<Option<Cow<'_, [u8]>>> {
    RawRecord::read(input)?.meta()
}

/// What a read of the record answers besides the document: its version identity and, for each
/// write in `asked`, whether the record has seen it. Under `field` (a record with a merged state)
/// a write is seen when the state's version vector holds its origin at or above its HLC; under
/// `document` when the stored stamp is at or above it. The state is decoded only when something
/// is asked.
pub fn doc_record_seen(
    record: &DocRecord,
    raw: &[u8],
    asked: &[Stamp],
) -> Result<crate::docs::Seen> {
    let version = doc_record_version(record, raw);
    let covers = RawRecord::read(raw)?.state.covers(&record.stamp, asked)?;
    Ok(crate::docs::Seen { version, covers })
}

/// The version identity of a record read from `raw`: its stamp, and the hash of the merged state
/// its bytes carry when they carry one (an etag), else the stamp alone.
pub fn doc_record_version(record: &DocRecord, raw: &[u8]) -> kimmy_core::DocVersion {
    match doc_record_state_hash(raw) {
        Some(hash) => kimmy_core::DocVersion::Etag(record.stamp, hash),
        None => kimmy_core::DocVersion::Stamp(record.stamp),
    }
}

/// Header-only [`doc_record_seen`]: reads the record's version identity and optional `covers`
/// answers directly from `raw` without copying or decoding the BSON body.
pub fn doc_record_seen_raw(raw: &[u8], asked: &[Stamp]) -> Result<crate::docs::Seen> {
    let RawRecord { stamp, state, .. } = RawRecord::read(raw)?;
    let version = match state.hash().ok().flatten() {
        Some(hash) => kimmy_core::DocVersion::Etag(stamp, hash),
        None => kimmy_core::DocVersion::Stamp(stamp),
    };
    Ok(crate::docs::Seen { version, covers: state.covers(&stamp, asked)? })
}

/// Borrowed header, optional merge state, and raw BSON body of a live record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RawDocParts<'a> {
    pub stamp: Stamp,
    pub state: RawState<'a>,
    pub body: &'a [u8],
}

/// The header, optional borrowed merge state, and raw BSON body of an encoded
/// live document record, with zero allocations.
///
/// Returns `Ok(None)` for a tombstone, or `Ok(Some(RawDocParts))` for
/// a live record. Validates the format version byte, stamp, deleted flag, and
/// varint-prefixed merge state length identically to [`decode_doc_record_with_meta`].
pub fn doc_record_raw_parts(input: &[u8]) -> Result<Option<RawDocParts<'_>>> {
    let RawRecord { stamp, deleted, state, body } = RawRecord::read(input)?;
    Ok((!deleted).then_some(RawDocParts { stamp, state, body }))
}

/// The raw BSON body of an encoded live document record, borrowed with zero
/// allocations: `Ok(None)` for a tombstone, `Ok(Some(body))` for a live record.
///
/// Validates the version byte, skips the 44-byte stamp, checks the deleted flag,
/// and skips what the record has of its merge state: the varint-prefixed state
/// (`META_FORMAT_VERSION`) or its hash (`FRESH_FORMAT_VERSION`).
pub fn doc_record_live_body(input: &[u8]) -> Result<Option<&[u8]>> {
    let raw = RawRecord::read(input)?;
    Ok((!raw.deleted).then_some(raw.body))
}

/// Whether an encoded document record is live, read from its fixed-width header
/// without touching the body.
///
/// For a walk that only counts: every record is judged on its first
/// `1 + STAMP_LEN + 1` bytes, and nothing is copied or decoded. The bytes read
/// from disk are the same — redb keeps a value in the leaf page that holds its
/// key — but the copy [`decode_doc_record`] makes of every body, and the BSON
/// parse a document read adds to it, are not (ADR-133's addendum).
pub fn doc_record_is_live(mut input: &[u8]) -> Result<bool> {
    take_form(&mut input)?;
    take(&mut input, STAMP_LEN)?;
    Ok(take(&mut input, 1)?[0] == 0)
}

/// The stamp of an encoded document record and whether it is live, read from
/// its fixed-width header with no copy of the body.
///
/// For a walk that asks only whether any record was written after a point, as
/// [`doc_record_is_live`] is for one that only counts.
pub fn doc_record_header(mut input: &[u8]) -> Result<(Stamp, bool)> {
    take_form(&mut input)?;
    let stamp = take_stamp(&mut input)?;
    Ok((stamp, take(&mut input, 1)?[0] == 0))
}

/// What the digest folds of an encoded record: its newest stamp, whether it is live and, for a
/// record that carries a merged state (a `field` collection's), the hash of that state and the
/// version vector of the state. A record without a merged state is its stamp alone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordView {
    pub stamp: Stamp,
    pub live: bool,
    /// The hash of the merged state's compact bytes without its loss records
    /// ([`kimmy_core::merge_state::MergeState::loss_free_hash`]); `None` for a `document` record.
    pub state: Option<[u8; 16]>,
    /// Every origin the merged state has seen, with its newest write: what the record vouches for
    /// beyond the origin of its own newest stamp. Empty for a `document` record.
    pub origins: Vec<(kimmy_core::Origin, Hlc)>,
}

impl RecordView {
    /// A record of a `document` collection: the stamp and liveness, no state.
    pub fn plain(stamp: Stamp, live: bool) -> Self {
        Self { stamp, live, state: None, origins: Vec::new() }
    }
}

/// [`RecordView`] of an encoded record. A version 1 record is read from its header alone, as
/// [`doc_record_header`] does; of a version 2 record's merged state the version vector is read. A version 3 record is read from its header
/// and its hash: its state has seen the write that made it and no other.
pub fn doc_record_view(input: &[u8]) -> Result<RecordView> {
    let RawRecord { stamp, deleted, state: raw, .. } = RawRecord::read(input)?;
    let live = !deleted;
    let meta = match raw {
        RawState::Without => return Ok(RecordView::plain(stamp, live)),
        // It has seen its own write and no other.
        RawState::Fresh(hash) => {
            let origins = vec![(stamp.origin(), stamp.hlc)];
            return Ok(RecordView { stamp, live, state: Some(hash), origins });
        }
        RawState::Stored(meta) => meta,
    };
    let vv = MergeState::vv_of(meta)
        .map_err(|e| StorageError::Corrupt(format!("the merge state of a record: {e:?}")))?;
    // Without its loss records: read from the header.
    let hash = raw.hash()?;
    let origins =
        vv.iter().map(|(w, h)| (kimmy_core::Origin { node: w.node, epoch: w.epoch }, *h)).collect();
    Ok(RecordView { stamp, live, state: hash, origins })
}

// ---------------------------------------------------------------------------
// OplogEntry
// ---------------------------------------------------------------------------

fn op_kind_tag(kind: OpKind) -> u8 {
    match kind {
        OpKind::Insert => 1,
        OpKind::Update => 2,
        OpKind::Replace => 3,
        OpKind::Delete => 4,
        OpKind::Collection => 5,
        OpKind::UniqueViolation => 6,
        OpKind::CreateCollection => 7,
        OpKind::DropCollection => 8,
        OpKind::CreateIndex => 9,
        OpKind::DropIndex => 10,
        OpKind::ConfigureVectors => 11,
        OpKind::ConfigureValidator => 12,
        OpKind::UnkeyedDocument => 13,
        OpKind::LossRecord => 14,
        OpKind::BindCollection => 15,
        OpKind::AbandonStage => 16,
        OpKind::OutLossRecord => 17,
        OpKind::OutReplaced => 18,
        OpKind::CollectionReplaced => 19,
        OpKind::ConfigureSummaries => 20,
    }
}

fn op_kind_from_tag(tag: u8) -> Result<OpKind> {
    Ok(match tag {
        1 => OpKind::Insert,
        2 => OpKind::Update,
        3 => OpKind::Replace,
        4 => OpKind::Delete,
        5 => OpKind::Collection,
        6 => OpKind::UniqueViolation,
        7 => OpKind::CreateCollection,
        8 => OpKind::DropCollection,
        9 => OpKind::CreateIndex,
        10 => OpKind::DropIndex,
        11 => OpKind::ConfigureVectors,
        12 => OpKind::ConfigureValidator,
        13 => OpKind::UnkeyedDocument,
        14 => OpKind::LossRecord,
        15 => OpKind::BindCollection,
        16 => OpKind::AbandonStage,
        17 => OpKind::OutLossRecord,
        18 => OpKind::OutReplaced,
        19 => OpKind::CollectionReplaced,
        20 => OpKind::ConfigureSummaries,
        other => return Err(corrupt(&format!("unknown op kind {other}"))),
    })
}

/// An oplog entry as the `OPLOG` table stores it: `FORMAT_VERSION ‖ kind ‖ collection ‖ …`.
///
/// **The stamp is not in the value.** It is the row's key ([`oplog_key`]), and a copy in the
/// value was 44 bytes of the same thing; [`decode_oplog_entry`] takes the key and puts the
/// stamp back. The entry on the wire (serde) keeps its stamp.
/// Encode an [`OplogEntry`] into `out`, appending directly with exact pre-reservation and zero
/// temporary allocations (ADR-299).
pub fn encode_oplog_entry_into(entry: &OplogEntry, out: &mut Vec<u8>) {
    encode_oplog_row_into(entry, fresh_hash_of_entry(entry).as_ref(), out);
}

/// The hash of the entry's merge state if that is a fresh insert's.
pub(crate) fn fresh_hash_of_entry(entry: &OplogEntry) -> Option<[u8; 16]> {
    fresh_hash(&entry.stamp, entry.body.as_deref()?, entry.meta.as_deref()?)
}

/// A replicated entry whose merge state is the one a fresh insert of its body gives: proven once, when it arrives, and
/// handed to what applies it. The state then says nothing the entry's stamp and body do not: one life, born at the stamp,
/// every cell of it and the version vector at that stamp, no delete and no loss record.
pub(crate) struct FreshInsert {
    /// The state's hash.
    pub(crate) hash: [u8; HASH_LEN],
    /// The entry's body, read.
    pub(crate) document: bson::Document,
}

impl FreshInsert {
    /// The proof for `entry`, or `None` where its state has to be read. The body is also the bytes this member would write
    /// for the document: a join stores what the state renders, and only then is that the body as it came.
    pub(crate) fn of(entry: &OplogEntry) -> Option<Self> {
        let (body, state) = (entry.body.as_deref()?, entry.meta.as_deref()?);
        let (hash, document) = fresh_document(&entry.stamp, body, state)?;
        let written = bson::serialize_to_vec(&document).ok()?;
        (written == body).then_some(Self { hash, document })
    }
}

/// The proofs of a batch's entries, made on a few threads before the writer is taken ([`crate::side_by_side`]). Each is
/// taken once, by the entry's place in the batch.
pub(crate) struct Proofs(Vec<Option<FreshInsert>>);

impl Proofs {
    /// How many bytes of bodies are read ahead of the apply at most: a full window of small documents. What is read is held in
    /// memory until then, and a document of many small values takes some thirty times its bytes there.
    const AHEAD: usize = 1 << 20;

    pub(crate) fn of(entries: &[OplogEntry]) -> Self {
        let mut bytes = 0;
        let ahead = entries.iter().take_while(|entry| {
            bytes += entry.body.as_ref().filter(|_| entry.meta.is_some()).map_or(0, Vec::len);
            bytes <= Self::AHEAD
        });
        let ahead = &entries[..ahead.count()];
        // Of a `document` collection's entries there is nothing to prove.
        if ahead.iter().all(|entry| entry.meta.is_none()) {
            return Self(ahead.iter().map(|_| None).collect());
        }
        Self(crate::side_by_side::each(ahead, FreshInsert::of))
    }

    /// The proof for `entry`, which is the batch's `nth`. Asked of the same one again, as after a refusal, it is `None`: the
    /// entry's state is then read.
    pub(crate) fn take(&mut self, nth: usize, entry: &OplogEntry) -> Option<FreshInsert> {
        match self.0.get_mut(nth) {
            Some(proof) => proof.take(),
            None => FreshInsert::of(entry),
        }
    }
}

/// How long the row of [`encode_oplog_row_into`] is.
pub(crate) fn oplog_row_len(entry: &OplogEntry, fresh: Option<&[u8; 16]>) -> usize {
    let id_len = entry.doc_id.as_ref().map_or(0, doc_id_encoded_len);
    let body_len = entry.body.as_ref().map_or(0, Vec::len);
    let meta_part = match fresh {
        Some(hash) => hash.len(),
        None => entry.meta.as_ref().map_or(0, |m| 4 + m.len()),
    };
    1 + 1 + 8 + 4 + id_len + 4 + body_len + meta_part
}

/// [`encode_oplog_entry_into`] by a caller that knows: `fresh` is the hash of the entry's merge state if that is a fresh
/// insert's, and the state is then not stored ([`FRESH_FORMAT_VERSION`]).
pub(crate) fn encode_oplog_row_into(
    entry: &OplogEntry,
    fresh: Option<&[u8; 16]>,
    out: &mut Vec<u8>,
) {
    let id_len = entry.doc_id.as_ref().map_or(0, doc_id_encoded_len);
    let total = oplog_row_len(entry, fresh);
    out.reserve(total);
    out.push(match (fresh, &entry.meta) {
        (Some(_), _) => FRESH_FORMAT_VERSION,
        (None, Some(_)) => META_FORMAT_VERSION,
        (None, None) => FORMAT_VERSION,
    });
    out.push(op_kind_tag(entry.kind));
    out.extend_from_slice(&entry.collection.0.to_be_bytes());

    match &entry.doc_id {
        Some(id) => {
            out.extend_from_slice(&(id_len as u32).to_be_bytes());
            encode_doc_id(id, out);
        }
        None => out.extend_from_slice(&NONE_LEN.to_be_bytes()),
    }

    put_opt_bytes(entry.body.as_deref(), out);
    // The merge state follows the body, or the hash of one that is not stored.
    match (fresh, &entry.meta) {
        (Some(hash), _) => out.extend_from_slice(hash),
        (None, Some(meta)) => put_bytes(meta, out),
        (None, None) => {}
    }
}

pub fn encode_oplog_entry(entry: &OplogEntry) -> Vec<u8> {
    let mut out = Vec::new();
    encode_oplog_entry_into(entry, &mut out);
    out
}

/// Whether an encoded oplog entry carries a merge state, which its version byte says before anything else is read: the entry
/// of a `field` collection does. One of a `document` collection does not, but for the delete of an expiry: what that carries
/// is no document's state, and [`decode_oplog_entry_body`] gives it.
pub fn oplog_entry_carries_state(input: &[u8]) -> bool {
    matches!(input.first(), Some(&(META_FORMAT_VERSION | FRESH_FORMAT_VERSION)))
}

/// The kind and collection of an encoded oplog entry, read from its fixed-width
/// header without touching the document id or the body.
///
/// For a walk that wants one kind of entry for one collection: every other
/// entry is judged on these nine bytes, and only a match pays for
/// [`decode_oplog_entry`] and the copy of its body.
pub fn decode_oplog_kind_and_collection(mut input: &[u8]) -> Result<(OpKind, CollectionId)> {
    take_form(&mut input)?;
    let kind = op_kind_from_tag(take(&mut input, 1)?[0])?;
    let collection =
        CollectionId(u64::from_be_bytes(take(&mut input, 8)?.try_into().expect("8 bytes")));
    Ok((kind, collection))
}

/// The entry stored under `key` with value `input`: the stamp is the key's
/// ([`decode_oplog_key`]), the rest is the value ([`encode_oplog_entry`]).
pub fn decode_oplog_entry(key: &[u8], input: &[u8]) -> Result<OplogEntry> {
    let (mut entry, left_out) = decode_oplog_entry_leaving_out(key, input)?;
    if let Some(hash) = left_out {
        entry.meta = Some(state_left_out(&entry, &hash)?);
    }
    Ok(entry)
}

/// [`decode_oplog_entry`] for a reader of many: a merge state that the row leaves out ([`FRESH_FORMAT_VERSION`]) is not
/// built, and its hash is given beside the entry, for [`state_left_out`].
pub(crate) fn decode_oplog_entry_leaving_out(
    key: &[u8],
    input: &[u8],
) -> Result<(OplogEntry, Option<[u8; HASH_LEN]>)> {
    decode_oplog_entry_inner(key, input, true)
}

/// The merge state that the row of `entry` leaves out, whose hash is `hash`.
pub(crate) fn state_left_out(entry: &OplogEntry, hash: &[u8; HASH_LEN]) -> Result<Vec<u8>> {
    let body = entry.body.as_deref();
    let body = body.ok_or_else(|| corrupt("a fresh insert's entry has no body"))?;
    fresh_state(&entry.stamp, body, hash)
}

/// The entry without its merge state, for a reader that shows the change and joins nothing: `meta` is `None` in the
/// result, and nothing is built or copied for it. The version that an expiry names in a `document` collection stays: it says
/// what the delete ended ([`OplogEntry::place`]).
pub fn decode_oplog_entry_body(key: &[u8], input: &[u8]) -> Result<OplogEntry> {
    Ok(decode_oplog_entry_inner(key, input, false)?.0)
}

fn decode_oplog_entry_inner(
    key: &[u8],
    mut input: &[u8],
    keep_meta: bool,
) -> Result<(OplogEntry, Option<[u8; HASH_LEN]>)> {
    let stamp = decode_oplog_key(key)?;
    let form = take_form(&mut input)?;
    let kind = op_kind_from_tag(take(&mut input, 1)?[0])?;
    let collection =
        CollectionId(u64::from_be_bytes(take(&mut input, 8)?.try_into().expect("8 bytes")));

    let doc_id = match take_opt_bytes(&mut input)? {
        Some(mut bytes) => Some(decode_doc_id(&mut bytes)?),
        None => None,
    };
    let body = take_opt_bytes(&mut input)?;
    let (meta, left_out) = match form {
        Form::Without => (None, None),
        Form::Stored if !keep_meta && kind == OpKind::Delete => {
            let meta = take_bytes(&mut input)?;
            let names_a_version =
                kimmy_core::Place::of_delete(stamp, Some(meta)).expired_version().is_some();
            (names_a_version.then(|| meta.to_vec()), None)
        }
        _ if !keep_meta => (None, None),
        Form::Stored => (Some(take_bytes(&mut input)?.to_vec()), None),
        Form::Fresh => (None, Some(take_hash(&mut input)?)),
    };
    let body = body.map(<[u8]>::to_vec);

    Ok((OplogEntry { stamp, kind, collection, doc_id, body, meta }, left_out))
}

/// An entry encoded for the `OPLOG` table and read back under its own key: the round trip a
/// test wants.
#[cfg(test)]
pub(crate) fn oplog_round_trip(entry: &OplogEntry) -> Result<OplogEntry> {
    decode_oplog_entry(&oplog_key(&entry.stamp), &encode_oplog_entry(entry))
}

/// The oplog's primary key: `(hlc, node, epoch)` encoded so that `memcmp` yields the
/// total write order. Scanning the oplog forwards is therefore just a redb
/// range scan.
pub fn oplog_key(stamp: &Stamp) -> [u8; STAMP_LEN] {
    stamp.to_key_bytes()
}

/// The lowest possible oplog key at or after `hlc`.
pub fn oplog_key_lower_bound(hlc: Hlc) -> [u8; STAMP_LEN] {
    let mut key = [0u8; STAMP_LEN];
    key[..HLC_ENCODED_LEN].copy_from_slice(&hlc.to_bytes());
    key
}

pub fn decode_oplog_key(key: &[u8]) -> Result<Stamp> {
    let mut input = key;
    take_stamp(&mut input)
}

#[cfg(test)]
mod tests {
    use kimmy_core::ids::CollectionId;
    use kimmy_core::{Epoch, NodeId};

    use super::*;

    fn stamp(ms: u64, n: u8) -> Stamp {
        Stamp::new(Hlc::new(ms, 3), NodeId::from_bytes([n; 16]), Epoch::ZERO)
    }

    fn meta_of(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i % 251) as u8).collect()
    }

    /// Every kind and the tag it is stored under. The numbers are the stored format (storage schema
    /// 12 added 15, 16 and 17, schema 15 added 18 and 19, schema 17 added 20) and are never
    /// renumbered or reused.
    const OP_KIND_TAGS: [(OpKind, u8); 20] = [
        (OpKind::Insert, 1),
        (OpKind::Update, 2),
        (OpKind::Replace, 3),
        (OpKind::Delete, 4),
        (OpKind::Collection, 5),
        (OpKind::UniqueViolation, 6),
        (OpKind::CreateCollection, 7),
        (OpKind::DropCollection, 8),
        (OpKind::CreateIndex, 9),
        (OpKind::DropIndex, 10),
        (OpKind::ConfigureVectors, 11),
        (OpKind::ConfigureValidator, 12),
        (OpKind::UnkeyedDocument, 13),
        (OpKind::LossRecord, 14),
        (OpKind::BindCollection, 15),
        (OpKind::AbandonStage, 16),
        (OpKind::OutLossRecord, 17),
        (OpKind::OutReplaced, 18),
        (OpKind::CollectionReplaced, 19),
        (OpKind::ConfigureSummaries, 20),
    ];

    #[test]
    fn every_op_kind_is_stored_under_its_own_tag_and_no_other_tag_decodes() {
        for (kind, tag) in OP_KIND_TAGS {
            assert_eq!(op_kind_tag(kind), tag, "{kind:?} is stored as {tag}");
            assert_eq!(op_kind_from_tag(tag).unwrap(), kind, "{tag} reads back as {kind:?}");
        }
        for tag in (0..=u8::MAX).filter(|t| !OP_KIND_TAGS.iter().any(|(_, known)| known == t)) {
            assert!(op_kind_from_tag(tag).is_err(), "{tag} names no kind");
        }
    }

    /// The bytes of a swap entry as the `OPLOG` table stores it: `version ‖ kind ‖ collection ‖
    /// document id ‖ body`. The body is BSON of the payload (`kimmy_core::swap`); a change of any
    /// of these bytes is a format change.
    #[test]
    fn a_swap_entry_is_these_bytes_and_reads_back() {
        let logical = CollectionId(0x0102_0304_0506_0708);
        let bind = OplogEntry {
            stamp: stamp(100, 1),
            kind: OpKind::BindCollection,
            collection: logical,
            doc_id: None,
            body: Some(vec![0xAA, 0xBB]),
            meta: None,
        };
        let mut want = vec![FORMAT_VERSION, 15, 1, 2, 3, 4, 5, 6, 7, 8];
        want.extend_from_slice(&u32::MAX.to_be_bytes()); // no document id
        want.extend_from_slice(&[0, 0, 0, 2, 0xAA, 0xBB]); // the body
        assert_eq!(encode_oplog_entry(&bind), want);

        let abandon =
            OplogEntry { kind: OpKind::AbandonStage, body: Some(vec![7]), ..bind.clone() };
        let mut want = vec![FORMAT_VERSION, 16, 1, 2, 3, 4, 5, 6, 7, 8];
        want.extend_from_slice(&u32::MAX.to_be_bytes());
        want.extend_from_slice(&[0, 0, 0, 1, 7]);
        assert_eq!(encode_oplog_entry(&abandon), want);

        // The loss record names the document it is about: the id is `_id`, an int64 here.
        let loss = OplogEntry {
            kind: OpKind::OutLossRecord,
            doc_id: Some(DocId::Int64(9)),
            body: Some(vec![]),
            ..bind.clone()
        };
        let bytes = encode_oplog_entry(&loss);
        assert_eq!(&bytes[..10], &[FORMAT_VERSION, 17, 1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(&bytes[bytes.len() - 4..], &[0, 0, 0, 0], "an empty body is not an absent one");
        assert_ne!(&bytes[10..14], &u32::MAX.to_be_bytes(), "the id is present");

        for entry in [bind, abandon, loss] {
            assert_eq!(oplog_round_trip(&entry).unwrap(), entry);
            let (kind, collection) =
                decode_oplog_kind_and_collection(&encode_oplog_entry(&entry)).unwrap();
            assert_eq!((kind, collection), (entry.kind, logical));
        }
    }

    #[test]
    fn a_record_without_meta_is_the_version_1_bytes_it_always_was() {
        let r = DocRecord::live(stamp(100, 1), b"body".to_vec());
        let bytes = encode_doc_record(&r);
        let mut want = vec![FORMAT_VERSION];
        put_stamp(&r.stamp, &mut want);
        want.push(0);
        want.extend_from_slice(b"body");
        assert_eq!(bytes, want, "a document record's bytes do not change");
        assert_eq!(bytes.len(), 1 + STAMP_LEN + 1 + 4);
        let t = encode_doc_record(&DocRecord::tombstone(stamp(5, 2)));
        assert_eq!((t[0], t[1 + STAMP_LEN], t.len()), (1, 1, 1 + STAMP_LEN + 1));
    }

    #[test]
    fn a_record_with_meta_round_trips_live_tombstone_empty_and_large() {
        for meta in [meta_of(0), meta_of(1), meta_of(127), meta_of(128), meta_of(65_536)] {
            for base in [
                DocRecord::live(stamp(100, 1), b"body-bytes".to_vec()),
                DocRecord::live(stamp(0, 0), Vec::new()),
                DocRecord::tombstone(stamp(200, 2)),
            ] {
                let record = base.with_meta(meta.clone());
                let bytes = encode_doc_record(&record);
                assert_eq!(bytes[0], META_FORMAT_VERSION);
                assert_eq!(decode_doc_record_with_meta(&bytes).unwrap(), record);
                // the body-only reader: the same stamp, flag and body, and no meta
                let body_only = decode_doc_record(&bytes).unwrap();
                assert_eq!(body_only.meta, None);
                assert_eq!(
                    (body_only.stamp, body_only.deleted, &body_only.body),
                    (record.stamp, record.deleted, &record.body)
                );
                // the headers read the same two facts from either version
                assert_eq!(doc_record_header(&bytes).unwrap(), (record.stamp, record.is_live()));
                assert_eq!(doc_record_is_live(&bytes).unwrap(), record.is_live());
            }
        }
    }

    #[test]
    fn the_with_meta_reader_reads_a_version_1_record_as_no_meta() {
        let r = DocRecord::live(stamp(9, 9), b"x".to_vec());
        assert_eq!(decode_doc_record_with_meta(&encode_doc_record(&r)).unwrap(), r);
    }

    #[test]
    fn a_meta_length_past_the_end_is_corrupt_and_version_4_is_unsupported() {
        let good =
            encode_doc_record(&DocRecord::live(stamp(1, 1), Vec::new()).with_meta(meta_of(10)));
        // cut inside the meta
        let cut = &good[..good.len() - 3];
        for f in [decode_doc_record, decode_doc_record_with_meta] {
            assert!(matches!(f(cut), Err(StorageError::Corrupt(_))), "{:?}", f(cut));
        }
        // a length of 2^31 and a length that never ends
        let at = 1 + STAMP_LEN + 1;
        let mut big = good[..at].to_vec();
        big.extend_from_slice(&[0x80, 0x80, 0x80, 0x80, 0x08]);
        assert!(decode_doc_record(&big).is_err());
        let mut endless = good[..at].to_vec();
        endless.extend_from_slice(&[0xff; 8]);
        assert!(decode_doc_record(&endless).is_err());
        let mut v4 = good.clone();
        v4[0] = 4;
        for r in [decode_doc_record(&v4), decode_doc_record_with_meta(&v4)] {
            assert!(matches!(r, Err(StorageError::UnsupportedFormat { found: 4, .. })));
        }
        assert!(doc_record_header(&v4).is_err() && doc_record_is_live(&v4).is_err());
    }

    #[test]
    fn doc_record_round_trips() {
        for record in [
            DocRecord::live(stamp(100, 1), b"body-bytes".to_vec()),
            DocRecord::tombstone(stamp(200, 2)),
            DocRecord::live(stamp(0, 0), Vec::new()),
        ] {
            let decoded = decode_doc_record(&encode_doc_record(&record)).unwrap();
            assert_eq!(decoded, record);
        }
    }

    #[test]
    fn doc_id_round_trips_every_variant() {
        let ids = [
            DocId::ObjectId(bson::oid::ObjectId::new()),
            DocId::String("hello".into()),
            DocId::String(String::new()),
            DocId::Int64(i64::MIN),
            DocId::Int64(0),
            DocId::Binary { subtype: 0, bytes: vec![0, 1, 2, 255] },
            DocId::Binary { subtype: 0, bytes: Vec::new() },
            DocId::Binary { subtype: 4, bytes: vec![7; 16] },
            DocId::Binary { subtype: 0x80, bytes: vec![1] },
            DocId::Binary { subtype: 0xFF, bytes: Vec::new() },
            DocId::try_from_bson(&bson::Bson::Decimal128("-1.5".parse().unwrap())).unwrap(),
            DocId::try_from_bson(&bson::Bson::Decimal128("1E+6144".parse().unwrap())).unwrap(),
        ];
        assert!(
            ids.iter().filter(|id| matches!(id, DocId::Decimal128(_))).count() == 2,
            "the fixture must carry decimal ids"
        );
        for id in ids {
            let mut buf = Vec::new();
            encode_doc_id(&id, &mut buf);
            let mut slice = buf.as_slice();
            assert_eq!(decode_doc_id(&mut slice).unwrap(), id);
            assert!(slice.is_empty(), "decoder left trailing bytes for {id:?}");
        }
    }

    #[test]
    fn binary_doc_id_keeps_its_subtype_and_tag_5_is_refused() {
        let mut buf = Vec::new();
        encode_doc_id(&DocId::Binary { subtype: 4, bytes: vec![9, 8] }, &mut buf);
        assert_eq!(buf[0], 4);
        assert_eq!(buf[1], 4);
        let mut slice = buf.as_slice();
        assert_eq!(
            decode_doc_id(&mut slice).unwrap(),
            DocId::Binary { subtype: 4, bytes: vec![9, 8] }
        );
        let mut other = Vec::new();
        encode_doc_id(&DocId::Binary { subtype: 0, bytes: vec![9, 8] }, &mut other);
        assert_ne!(buf, other);

        let mut retired = vec![5u8];
        retired.extend_from_slice(&[0; 16]);
        assert!(decode_doc_id(&mut retired.as_slice()).is_err());
    }

    #[test]
    fn an_oplog_entry_without_meta_is_the_version_1_bytes_and_one_with_meta_round_trips() {
        let base = OplogEntry {
            stamp: stamp(100, 1),
            kind: OpKind::Insert,
            collection: CollectionId(7),
            doc_id: Some(DocId::String("k".into())),
            body: Some(b"doc".to_vec()),
            meta: None,
        };
        let v1 = encode_oplog_entry(&base);
        assert_eq!(v1[0], FORMAT_VERSION);
        // version 1: kind, collection, id (length-prefixed), body (length-prefixed), nothing after
        let id_len = 1 + 4 + 1; // tag, length, "k"
        assert_eq!(v1.len(), 1 + 1 + 8 + 4 + id_len + 4 + 3);
        for meta in [Vec::new(), vec![1, 2, 3], vec![9; 70_000]] {
            let with = OplogEntry { meta: Some(meta), ..base.clone() };
            let bytes = encode_oplog_entry(&with);
            assert_eq!(bytes[0], META_FORMAT_VERSION);
            assert_eq!(
                &bytes[1..v1.len()],
                &v1[1..],
                "the rest of the entry is the version 1 layout"
            );
            assert_eq!(oplog_round_trip(&with).unwrap(), with);
            assert_eq!(
                decode_oplog_kind_and_collection(&bytes).unwrap(),
                (OpKind::Insert, CollectionId(7))
            );
            let mut cut = bytes.clone();
            cut.truncate(bytes.len() - 1);
            assert!(decode_oplog_entry(&oplog_key(&with.stamp), &cut).is_err());
        }
        assert_eq!(oplog_round_trip(&base).unwrap(), base);
    }

    #[test]
    fn the_wire_form_of_an_entry_without_meta_has_no_meta_key_and_one_with_meta_is_binary() {
        let base = OplogEntry {
            stamp: stamp(100, 1),
            kind: OpKind::Insert,
            collection: CollectionId(7),
            doc_id: Some(DocId::String("k".into())),
            body: Some(b"doc".to_vec()),
            meta: None,
        };
        let plain = bson::serialize_to_vec(&base).unwrap();
        assert!(!plain.windows(5).any(|w| w == b"meta\0"), "no meta key without meta");
        let with = OplogEntry { meta: Some(vec![7; 1000]), ..base.clone() };
        let wire = bson::serialize_to_vec(&with).unwrap();
        assert!(wire.len() < plain.len() + 1100, "binary, not an int32 per byte: {}", wire.len());
        let back: OplogEntry = bson::deserialize_from_slice(&wire).unwrap();
        assert_eq!(back, with);
        let back: OplogEntry = bson::deserialize_from_slice(&plain).unwrap();
        assert_eq!(back, base);
    }

    #[test]
    fn oplog_entry_round_trips() {
        let entries = [
            OplogEntry {
                stamp: stamp(100, 1),
                kind: OpKind::Insert,
                collection: CollectionId(7),
                doc_id: Some(DocId::String("k".into())),
                body: Some(b"doc".to_vec()),
                meta: None,
            },
            // A delete carries no body.
            OplogEntry {
                stamp: stamp(101, 1),
                kind: OpKind::Delete,
                collection: CollectionId(7),
                doc_id: Some(DocId::Int64(42)),
                body: None,
                meta: None,
            },
            // A collection-level op carries neither id nor body.
            OplogEntry {
                stamp: stamp(102, 1),
                kind: OpKind::Collection,
                collection: CollectionId(u64::MAX),
                doc_id: None,
                body: None,
                meta: None,
            },
        ];
        for entry in entries {
            let decoded = oplog_round_trip(&entry).unwrap();
            assert_eq!(decoded, entry);
        }
    }

    #[test]
    fn an_empty_body_is_distinct_from_no_body() {
        // `Some(vec![])` and `None` must not collapse, or a replicated replace
        // with an empty document would be applied as a delete.
        let base = OplogEntry {
            stamp: stamp(1, 1),
            kind: OpKind::Replace,
            collection: CollectionId(1),
            doc_id: Some(DocId::Int64(1)),
            body: Some(Vec::new()),
            meta: None,
        };
        let none = OplogEntry { body: None, ..base.clone() };
        assert_ne!(encode_oplog_entry(&base), encode_oplog_entry(&none));
        assert_eq!(oplog_round_trip(&base).unwrap().body, Some(Vec::new()));
        assert_eq!(oplog_round_trip(&none).unwrap().body, None);
    }

    #[test]
    fn oplog_keys_sort_in_write_order() {
        let mut keys =
            [oplog_key(&stamp(200, 1)), oplog_key(&stamp(100, 9)), oplog_key(&stamp(100, 1))];
        keys.sort();
        assert_eq!(keys[0], oplog_key(&stamp(100, 1)));
        assert_eq!(keys[1], oplog_key(&stamp(100, 9)));
        assert_eq!(keys[2], oplog_key(&stamp(200, 1)));
    }

    #[test]
    fn oplog_key_round_trips() {
        let s = stamp(12345, 7);
        assert_eq!(decode_oplog_key(&oplog_key(&s)).unwrap(), s);
    }

    #[test]
    fn lower_bound_sorts_at_or_before_every_key_with_that_hlc() {
        let hlc = Hlc::new(500, 2);
        let bound = oplog_key_lower_bound(hlc);
        // Node id 0 is the smallest possible, so the bound must not exceed it.
        assert!(bound <= oplog_key(&Stamp::new(hlc, NodeId::from_bytes([0; 16]), Epoch::ZERO)));
        assert!(bound < oplog_key(&Stamp::new(hlc, NodeId::from_bytes([255; 16]), Epoch::ZERO)));
    }

    #[test]
    fn a_future_format_version_is_rejected() {
        let mut bytes = encode_doc_record(&DocRecord::tombstone(stamp(1, 1)));
        bytes[0] = FRESH_FORMAT_VERSION + 1;
        assert!(matches!(decode_doc_record(&bytes), Err(StorageError::UnsupportedFormat { .. })));
    }

    #[test]
    fn truncated_records_error_rather_than_panic() {
        let entry = OplogEntry {
            stamp: stamp(1, 1),
            kind: OpKind::Insert,
            collection: CollectionId(1),
            doc_id: Some(DocId::String("abc".into())),
            body: Some(b"xyz".to_vec()),
            meta: None,
        };
        let key = oplog_key(&entry.stamp);
        let full = encode_oplog_entry(&entry);
        for cut in 1..full.len() {
            // Every truncation must be a clean error; a panic here would take
            // down the server on a single corrupt page.
            assert!(decode_oplog_entry(&key, &full[..cut]).is_err(), "no error at cut {cut}");
        }
        // and so is a key that is not a stamp's
        assert!(decode_oplog_entry(&key[..43], &full).is_err());
    }

    #[test]
    fn doc_record_live_body_matches_decode_doc_record_across_versions_and_errors() {
        let doc = bson::doc! { "_id": 1i64, "k": "value" };
        let body = bson::serialize_to_vec(&doc).unwrap();
        let records = [
            DocRecord::live(stamp(100, 1), body.clone()),
            DocRecord::tombstone(stamp(200, 2)),
            DocRecord::live(stamp(300, 3), Vec::new()),
            DocRecord::live(stamp(400, 4), body.clone()).with_meta(meta_of(0)),
            DocRecord::live(stamp(500, 5), body.clone()).with_meta(meta_of(1)),
            DocRecord::live(stamp(600, 6), body.clone()).with_meta(meta_of(127)),
            DocRecord::live(stamp(700, 7), body.clone()).with_meta(meta_of(128)),
            DocRecord::live(stamp(800, 8), body.clone()).with_meta(meta_of(65_536)),
            DocRecord::tombstone(stamp(900, 9)).with_meta(meta_of(32)),
        ];
        for record in &records {
            let raw = encode_doc_record(record);
            let decoded = decode_doc_record_with_meta(&raw).unwrap();
            let got = doc_record_live_body(&raw).unwrap();
            let parts = doc_record_raw_parts(&raw).unwrap();
            if decoded.deleted {
                assert_eq!(got, None);
                assert_eq!(parts, None);
                assert_eq!(decoded.document().unwrap(), None);
            } else {
                let got_body = got.expect("live record returns Some(body)");
                let parts = parts.expect("live record returns Some(parts)");
                assert_eq!(parts.stamp, decoded.stamp);
                let state = decoded.meta.as_deref().map_or(RawState::Without, RawState::Stored);
                assert_eq!(parts.state, state);
                assert_eq!(parts.body, decoded.body.as_slice());
                assert_eq!(got_body, decoded.body.as_slice());
                if !got_body.is_empty() {
                    let parsed: bson::Document = bson::deserialize_from_slice(got_body).unwrap();
                    assert_eq!(Some(parsed), decoded.document().unwrap());
                }
            }
        }

        // Truncated v1 header and v2 meta produce errors matching decode_doc_record.
        let v1 = encode_doc_record(&DocRecord::live(stamp(1, 1), body.clone()));
        for cut in 0..(1 + STAMP_LEN + 1) {
            assert!(decode_doc_record(&v1[..cut]).is_err());
            assert!(doc_record_live_body(&v1[..cut]).is_err(), "v1 cut {cut}");
            assert!(doc_record_raw_parts(&v1[..cut]).is_err(), "v1 parts cut {cut}");
        }

        let v2_live = encode_doc_record(&DocRecord::live(stamp(2, 2), body).with_meta(meta_of(10)));
        let v2_header_and_meta = 1 + STAMP_LEN + 1 + 1 + 10;
        for cut in 0..v2_header_and_meta {
            assert!(decode_doc_record(&v2_live[..cut]).is_err());
            assert!(doc_record_live_body(&v2_live[..cut]).is_err(), "v2 live cut {cut}");
            assert!(doc_record_raw_parts(&v2_live[..cut]).is_err(), "v2 parts cut {cut}");
        }

        let v2_tomb = encode_doc_record(&DocRecord::tombstone(stamp(3, 3)).with_meta(meta_of(10)));
        for cut in 0..v2_tomb.len() {
            assert!(decode_doc_record(&v2_tomb[..cut]).is_err());
            assert!(doc_record_live_body(&v2_tomb[..cut]).is_err(), "v2 tomb cut {cut}");
            assert!(doc_record_raw_parts(&v2_tomb[..cut]).is_err(), "v2 tomb parts cut {cut}");
        }

        // Corrupt varint and unsupported format version.
        let at = 1 + STAMP_LEN + 1;
        let mut endless = v2_live[..at].to_vec();
        endless.extend_from_slice(&[0xff; 8]);
        assert!(matches!(doc_record_live_body(&endless), Err(StorageError::Corrupt(_))));
        assert!(matches!(doc_record_raw_parts(&endless), Err(StorageError::Corrupt(_))));

        let mut v4 = v1;
        v4[0] = FRESH_FORMAT_VERSION + 1;
        assert!(matches!(
            doc_record_live_body(&v4),
            Err(StorageError::UnsupportedFormat { found: 4, .. })
        ));
        assert!(matches!(
            doc_record_raw_parts(&v4),
            Err(StorageError::UnsupportedFormat { found: 4, .. })
        ));
    }

    #[test]
    fn doc_record_seen_raw_matches_doc_record_seen_for_v1_and_v2_records() {
        let doc = bson::doc! { "_id": 1i64, "k": "value" };
        let body = bson::serialize_to_vec(&doc).unwrap();
        let s1 = stamp(100, 1);
        let s2 = stamp(200, 2);
        let s3 = stamp(50, 1);
        let asked_lists: &[&[Stamp]] = &[&[], &[s1], &[s3, s1, s2]];

        // v1 record (document merge policy).
        let v1_rec = DocRecord::live(s1, body.clone());
        let v1_raw = encode_doc_record(&v1_rec);
        for asked in asked_lists {
            let expected = doc_record_seen(&v1_rec, &v1_raw, asked).unwrap();
            let got = doc_record_seen_raw(&v1_raw, asked).unwrap();
            assert_eq!(got, expected);
        }

        // v2 record (field merge policy with real MergeState).
        let mut state = kimmy_core::merge_state::MergeState::default();
        state
            .vv
            .insert(kimmy_core::merge_state::WriterId { node: s1.node, epoch: s1.epoch }, s1.hlc);
        let meta = state.encode_compact();
        let v2_rec = DocRecord::live(s1, body).with_meta(meta);
        let v2_raw = encode_doc_record(&v2_rec);
        for asked in asked_lists {
            let expected = doc_record_seen(&v2_rec, &v2_raw, asked).unwrap();
            let got = doc_record_seen_raw(&v2_raw, asked).unwrap();
            assert_eq!(got, expected);
        }

        // Truncated header and unsupported version fail cleanly.
        assert!(doc_record_seen_raw(&v1_raw[..10], &[]).is_err());
        let mut v4 = v1_raw;
        v4[0] = FRESH_FORMAT_VERSION + 1;
        assert!(matches!(
            doc_record_seen_raw(&v4, &[]),
            Err(StorageError::UnsupportedFormat { found: 4, .. })
        ));
    }
}
