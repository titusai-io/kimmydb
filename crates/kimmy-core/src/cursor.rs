//! An opaque continuation token for paging a collection.
//!
//! # What it is, and why that is enough
//!
//! The encoded document key of the last row of a page. On a name a replacing `$out`
//! has replaced, also the stamp of the replacement the name was served by (below).
//!
//! That works because [`crate::keyenc`] is **order-preserving**: the byte order
//! of two encoded keys is the canonical BSON order of the `_id`s they came
//! from. So "the next page" is "keys strictly greater than these bytes", which
//! is a range bound the storage engine already knows how to take — and the
//! documents table and every index candidate list are already in that order.
//! No new comparison logic, no sorting, no state.
//!
//! # Why it is opaque
//!
//! The same reasoning as [`crate::ResumeToken`], whose convention this follows
//! down to the base64url alphabet: a client treats it as a blob, so the
//! encoding can change without breaking anyone. `keyenc` is deliberately
//! one-way, which makes opacity honest rather than a request.
//!
//! # Why it is portable between nodes
//!
//! It holds nothing on the server — no cursor id, no session, nothing a particular
//! node holds. Two nodes that hold the same document agree on its key, because
//! the encoding is a pure function of the `_id`. So a page fetched from one
//! node continues correctly on another, which matters because a client fails
//! over between nodes and may finish a walk somewhere it did not start
//! ([ADR-055](../../../docs/decisions.md)).
//! Change-stream resume tokens already have this property and it has been
//! verified on a real cluster; this inherits it by construction rather than by
//! arrangement.
//!
//! # Bound to a replacement
//!
//! On a name a replacing `$out` has replaced, the visible binding's stamp is part of the token, so
//! a member refuses a token issued on another replacement instead of continuing from a key of
//! another collection. Every member serving the same replacement agrees on the stamp, so the
//! token is still portable between them. A collection with no replacement keeps the key alone.
//!

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use crate::error::{Error, Result};
use crate::hlc::Stamp;
use crate::index_meta::{IndexMeta, stored_filter};

/// Leading magic byte for framed cursors (ADR-272, decision 10; sorted cursors).
///
/// `keyenc::encode` only produces leading type-tag bytes in `0x01..=0xF0`, so `0xFF` can never
/// collide with a raw encoded `_id` key. Unswapped `_id` collections keep issuing raw key bytes.
/// The invariant is pinned by `keyenc`'s tests (`every_key_starts_below_the_bound_cursor_frame`),
/// which read this constant.
pub(crate) const BOUND_CURSOR_MAGIC: u8 = 0xFF;
const BOUND_CURSOR_VERSION: u8 = 0x01;
const SORTED_CURSOR_VERSION: u8 = 0x02;
const BOUND_CURSOR_HEADER_LEN: usize = 2 + Stamp::KEY_LEN;
const SORTED_FLAG_UNBOUND: u8 = 0x00;
const SORTED_FLAG_BOUND: u8 = 0x01;

/// Deterministic 128-bit digest of a sorted cursor's normalized sort specification and backing
/// index definition/walk direction.
pub type SortFingerprint = [u8; 16];

/// Compute a deterministic, node-portable fingerprint identifying the normalized sort order and
/// backing index definition/direction of a sorted cursor.
///
/// Any change to the normalized sort (fields, directions, order, or `_id` tie-break), or dropping
/// and recreating the backing index with a different id, field list, direction, or partial filter,
/// yields a different fingerprint so mismatched cursors are refused cleanly.
pub fn sort_fingerprint(
    index: &IndexMeta,
    normalized_sort: &[(&str, bool)],
    reverse: bool,
    tie_descending: bool,
) -> SortFingerprint {
    let mut buf = Vec::with_capacity(128);
    buf.extend_from_slice(b"kimmy.sorted_cursor.v1\0");
    buf.extend_from_slice(&index.id.to_be_bytes());
    buf.extend_from_slice(&(index.fields.len() as u32).to_be_bytes());
    for field in &index.fields {
        buf.extend_from_slice(&(field.path.len() as u32).to_be_bytes());
        buf.extend_from_slice(field.path.as_bytes());
        buf.push(u8::from(field.descending));
    }
    match stored_filter::compared(&index.partial_filter) {
        None => buf.push(0),
        Some(filter_json) => {
            buf.push(1);
            buf.extend_from_slice(&(filter_json.len() as u32).to_be_bytes());
            buf.extend_from_slice(filter_json.as_bytes());
        }
    }
    buf.push(u8::from(reverse));
    buf.push(u8::from(tie_descending));
    buf.extend_from_slice(&(normalized_sort.len() as u32).to_be_bytes());
    for &(path, descending) in normalized_sort {
        buf.extend_from_slice(&(path.len() as u32).to_be_bytes());
        buf.extend_from_slice(path.as_bytes());
        buf.push(u8::from(descending));
    }
    crate::merge_state::hash128(&buf)
}

/// A position in `_id` order, exclusive: paging resumes *after* it.
///
/// When issued on a collection whose visible physical is governed by a swap-register event
/// (`bound_at: Some(stamp)`), the cursor carries that stamp so a page requested after a
/// replacing `$out` flip or recreation is refused rather than silently crossing two collections.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct Cursor {
    bound_at: Option<Stamp>,
    key: Vec<u8>,
}

impl Cursor {
    /// Build one from a stored document key (unbound: a plain collection with no register event).
    pub fn from_key(key: Vec<u8>) -> Self {
        Self { bound_at: None, key }
    }

    /// Build one from a stored document key, bound to the visible register stamp (`None` for a
    /// plain identity collection, `Some(stamp)` for a bound stage or recreated physical).
    pub fn from_key_bound(key: Vec<u8>, bound_at: Option<Stamp>) -> Self {
        Self { bound_at, key }
    }

    /// The stored key, as an exclusive lower bound for the next scan.
    pub fn key(&self) -> &[u8] {
        &self.key
    }

    /// The visible register stamp this cursor was issued against, or `None` for a plain identity.
    pub fn bound_at(&self) -> Option<Stamp> {
        self.bound_at
    }

    /// The token: raw key bytes for an unbound cursor, or `0xFF 0x01 ‖ stamp ‖ key` when bound,
    /// base64url-encoded without padding.
    pub fn encode(&self) -> String {
        match self.bound_at {
            None => URL_SAFE_NO_PAD.encode(&self.key),
            Some(stamp) => {
                let mut raw = Vec::with_capacity(BOUND_CURSOR_HEADER_LEN + self.key.len());
                raw.push(BOUND_CURSOR_MAGIC);
                raw.push(BOUND_CURSOR_VERSION);
                raw.extend_from_slice(&stamp.to_key_bytes());
                raw.extend_from_slice(&self.key);
                URL_SAFE_NO_PAD.encode(&raw)
            }
        }
    }

    /// Read a token into the key (and optional binding stamp) it names.
    ///
    /// Accepts only `_id`-ordered tokens (raw key bytes or `[0xFF, 0x01]` bound frames). Sorted
    /// cursor tokens (`[0xFF, 0x02]`) are refused here so routes that only page in `_id` order
    /// cannot accidentally interpret a sorted cursor as a document key.
    pub fn decode(s: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| Error::MalformedCursor)?;
        Self::decode_bytes(raw)
    }

    fn decode_bytes(raw: Vec<u8>) -> Result<Self> {
        // An empty key would mean "after the beginning", which is just the
        // first page — expressible by sending no cursor at all. Refusing it
        // keeps one way to say one thing.
        if raw.is_empty() {
            return Err(Error::MalformedCursor);
        }
        if raw[0] == BOUND_CURSOR_MAGIC {
            if raw.len() <= BOUND_CURSOR_HEADER_LEN || raw[1] != BOUND_CURSOR_VERSION {
                return Err(Error::MalformedCursor);
            }
            let stamp_bytes: [u8; Stamp::KEY_LEN] =
                raw[2..BOUND_CURSOR_HEADER_LEN].try_into().map_err(|_| Error::MalformedCursor)?;
            let bound_at = Stamp::from_key_bytes(stamp_bytes);
            let key = raw[BOUND_CURSOR_HEADER_LEN..].to_vec();
            return Ok(Self { bound_at: Some(bound_at), key });
        }
        Ok(Self { bound_at: None, key: raw })
    }
}

/// Where a cursor's binding stands against what this member serves the name from now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorStanding {
    /// The cursor was issued on what the name serves now, or on no replacement of a name that has none.
    Current,
    /// The name is served by another replacement than the one the cursor was issued on: a replacing
    /// flip, or a drop and recreation, has happened since. The walk cannot continue.
    Replaced,
    /// The cursor names a replacement this member has not made visible yet (a member that is behind
    /// the one that issued it). The same request succeeds once the member has caught up.
    NotYetVisible,
}

fn cursor_standing(
    bound_at: Option<Stamp>,
    visible: Option<Stamp>,
    newest_event: Option<Stamp>,
) -> CursorStanding {
    match (bound_at, visible) {
        (None, None) => CursorStanding::Current,
        (None, Some(_)) => CursorStanding::Replaced,
        (Some(issued), Some(served)) if issued == served => CursorStanding::Current,
        (Some(issued), Some(served)) if issued < served => CursorStanding::Replaced,
        (Some(_), Some(_)) => CursorStanding::NotYetVisible,
        (Some(issued), None) => match newest_event {
            Some(newest) if issued < newest => CursorStanding::Replaced,
            _ => CursorStanding::NotYetVisible,
        },
    }
}

impl Cursor {
    /// Judge the cursor against the stamp the name is served from here (`visible`), and the newest
    /// register event of the name this member holds (`newest_event`, `None` when it holds none).
    ///
    /// A stamp older than the visible one, or any binding on a cursor issued on no replacement while
    /// one is visible, is a replacement. A stamp newer than the visible one is a member that is
    /// behind. Where no replacement is visible, a bound cursor is replaced only when the member holds
    /// an event of the name above its stamp; otherwise the member is behind. That covers a name the
    /// member holds no event of, which cannot tell a token for a flip it has not heard of from a
    /// made-up one, and a stamp equal to the newest event held, a binding the member has and does
    /// not serve yet: a token a peer can have issued is never declared dead.
    pub fn standing(&self, visible: Option<Stamp>, newest_event: Option<Stamp>) -> CursorStanding {
        cursor_standing(self.bound_at, visible, newest_event)
    }
}

impl std::fmt::Display for Cursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.encode())
    }
}

/// An exclusive resume position in an index-ordered sort walk (`[0xFF, 0x02]` wire framing).
///
/// Carries the deterministic [`SortFingerprint`] of the normalized sort and backing index
/// definition/direction, an optional swap-register binding stamp (`bound_at`), and the exact
/// `(index_key, doc_key)` pair of the last document on the previous page so paging resumes
/// strictly past it with deterministic `_id` tie-breaking.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SortedCursor {
    sort_fingerprint: SortFingerprint,
    bound_at: Option<Stamp>,
    index_key: Vec<u8>,
    doc_key: Vec<u8>,
}

impl SortedCursor {
    /// Build a sorted cursor from its fingerprint, optional swap-register binding stamp, encoded
    /// index key, and encoded document key.
    pub fn new(
        sort_fingerprint: SortFingerprint,
        bound_at: Option<Stamp>,
        index_key: Vec<u8>,
        doc_key: Vec<u8>,
    ) -> Self {
        debug_assert!(!index_key.is_empty(), "sorted cursor index_key must not be empty");
        debug_assert!(!doc_key.is_empty(), "sorted cursor doc_key must not be empty");
        Self { sort_fingerprint, bound_at, index_key, doc_key }
    }

    /// Fingerprint of the normalized sort specification and backing index definition/direction.
    pub fn sort_fingerprint(&self) -> SortFingerprint {
        self.sort_fingerprint
    }

    /// The visible register stamp this cursor was issued against, or `None` for a plain identity.
    pub fn bound_at(&self) -> Option<Stamp> {
        self.bound_at
    }

    /// Encoded index key of the last document returned on the previous page.
    pub fn index_key(&self) -> &[u8] {
        &self.index_key
    }

    /// Encoded `_id` document key of the last document returned on the previous page.
    pub fn doc_key(&self) -> &[u8] {
        &self.doc_key
    }

    /// Judge this cursor's swap-register binding using the same standing rules as [`Cursor`].
    pub fn standing(&self, visible: Option<Stamp>, newest_event: Option<Stamp>) -> CursorStanding {
        cursor_standing(self.bound_at, visible, newest_event)
    }

    /// Canonical `[0xFF, 0x02]` encoding, base64url without padding:
    /// `0xFF 0x02 ‖ flags ‖ sort_fingerprint(16) ‖ [bound_at(26)] ‖ len(index_key)(u32 BE) ‖ index_key ‖ len(doc_key)(u32 BE) ‖ doc_key`.
    pub fn encode(&self) -> String {
        let stamp_len = if self.bound_at.is_some() { Stamp::KEY_LEN } else { 0 };
        let cap = 3
            + self.sort_fingerprint.len()
            + stamp_len
            + 4
            + self.index_key.len()
            + 4
            + self.doc_key.len();
        let mut raw = Vec::with_capacity(cap);
        raw.push(BOUND_CURSOR_MAGIC);
        raw.push(SORTED_CURSOR_VERSION);
        raw.push(if self.bound_at.is_some() { SORTED_FLAG_BOUND } else { SORTED_FLAG_UNBOUND });
        raw.extend_from_slice(&self.sort_fingerprint);
        if let Some(stamp) = self.bound_at {
            raw.extend_from_slice(&stamp.to_key_bytes());
        }
        raw.extend_from_slice(&(self.index_key.len() as u32).to_be_bytes());
        raw.extend_from_slice(&self.index_key);
        raw.extend_from_slice(&(self.doc_key.len() as u32).to_be_bytes());
        raw.extend_from_slice(&self.doc_key);
        URL_SAFE_NO_PAD.encode(&raw)
    }

    /// Decode a `[0xFF, 0x02]` sorted cursor token.
    pub fn decode(s: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| Error::MalformedCursor)?;
        Self::decode_bytes(&raw)
    }

    fn decode_bytes(raw: &[u8]) -> Result<Self> {
        if raw.len() < 3 + 16 || raw[0] != BOUND_CURSOR_MAGIC || raw[1] != SORTED_CURSOR_VERSION {
            return Err(Error::MalformedCursor);
        }
        let has_bound = match raw[2] {
            SORTED_FLAG_UNBOUND => false,
            SORTED_FLAG_BOUND => true,
            _ => return Err(Error::MalformedCursor),
        };
        let sort_fingerprint: SortFingerprint =
            raw[3..19].try_into().map_err(|_| Error::MalformedCursor)?;
        let mut offset = 19usize;
        let bound_at = if has_bound {
            let end = offset.checked_add(Stamp::KEY_LEN).ok_or(Error::MalformedCursor)?;
            if end > raw.len() {
                return Err(Error::MalformedCursor);
            }
            let stamp_bytes: [u8; Stamp::KEY_LEN] =
                raw[offset..end].try_into().map_err(|_| Error::MalformedCursor)?;
            offset = end;
            Some(Stamp::from_key_bytes(stamp_bytes))
        } else {
            None
        };
        let read_non_empty = |offset: &mut usize| -> Result<Vec<u8>> {
            let len_end = offset.checked_add(4).ok_or(Error::MalformedCursor)?;
            if len_end > raw.len() {
                return Err(Error::MalformedCursor);
            }
            let len_bytes: [u8; 4] =
                raw[*offset..len_end].try_into().map_err(|_| Error::MalformedCursor)?;
            let len = usize::try_from(u32::from_be_bytes(len_bytes))
                .map_err(|_| Error::MalformedCursor)?;
            if len == 0 {
                return Err(Error::MalformedCursor);
            }
            let data_end = len_end.checked_add(len).ok_or(Error::MalformedCursor)?;
            if data_end > raw.len() {
                return Err(Error::MalformedCursor);
            }
            let out = raw[len_end..data_end].to_vec();
            *offset = data_end;
            Ok(out)
        };
        let index_key = read_non_empty(&mut offset)?;
        let doc_key = read_non_empty(&mut offset)?;
        if offset != raw.len() {
            return Err(Error::MalformedCursor);
        }
        Ok(Self { sort_fingerprint, bound_at, index_key, doc_key })
    }
}

impl std::fmt::Display for SortedCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.encode())
    }
}

/// Any cursor token accepted by `find`: either an `_id`-ordered cursor (raw `keyenc` or
/// `[0xFF, 0x01]`) or an index-ordered sorted cursor (`[0xFF, 0x02]`).
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum CursorToken {
    Id(Cursor),
    Sorted(SortedCursor),
}

impl CursorToken {
    /// Decode either an `_id` cursor or a sorted cursor token.
    pub fn decode(s: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| Error::MalformedCursor)?;
        if raw.is_empty() {
            return Err(Error::MalformedCursor);
        }
        if raw[0] == BOUND_CURSOR_MAGIC {
            if raw.len() < 2 {
                return Err(Error::MalformedCursor);
            }
            return match raw[1] {
                BOUND_CURSOR_VERSION => Cursor::decode_bytes(raw).map(Self::Id),
                SORTED_CURSOR_VERSION => SortedCursor::decode_bytes(&raw).map(Self::Sorted),
                _ => Err(Error::MalformedCursor),
            };
        }
        Cursor::decode_bytes(raw).map(Self::Id)
    }

    /// Encode this token to its wire representation.
    pub fn encode(&self) -> String {
        match self {
            Self::Id(c) => c.encode(),
            Self::Sorted(c) => c.encode(),
        }
    }

    /// The visible register stamp this cursor was issued against, or `None` for a plain identity.
    pub fn bound_at(&self) -> Option<Stamp> {
        match self {
            Self::Id(c) => c.bound_at(),
            Self::Sorted(c) => c.bound_at(),
        }
    }

    /// Judge this token's swap-register binding against the collection's visible stamp.
    pub fn standing(&self, visible: Option<Stamp>, newest_event: Option<Stamp>) -> CursorStanding {
        cursor_standing(self.bound_at(), visible, newest_event)
    }
}

impl std::fmt::Display for CursorToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.encode())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DocId, keyenc};

    fn key_of(id: &DocId) -> Vec<u8> {
        keyenc::encode(&id.to_bson()).unwrap()
    }

    #[test]
    fn a_cursor_round_trips() {
        for id in [
            DocId::Int64(42),
            DocId::String("abc".into()),
            DocId::ObjectId(bson::oid::ObjectId::new()),
        ] {
            let c = Cursor::from_key(key_of(&id));
            assert_eq!(Cursor::decode(&c.encode()).unwrap(), c);
        }
    }

    #[test]
    fn a_malformed_cursor_is_refused() {
        assert!(Cursor::decode("not base64 !!").is_err());
        assert!(Cursor::decode("").is_err(), "empty means the first page; say that by omitting it");
    }

    #[test]
    fn cursor_order_is_id_order() {
        // The property the whole design rests on: comparing tokens as bytes
        // has to agree with comparing the `_id`s they came from, or paging
        // skips or repeats documents.
        let mut ids: Vec<DocId> = (0..200i64).map(DocId::Int64).collect();
        ids.extend((0..50).map(|n| DocId::String(format!("s{n:03}"))));

        let mut by_id = ids.clone();
        by_id.sort_by(|a, b| crate::canonical_cmp(&a.to_bson(), &b.to_bson()));

        // Compared on the key bytes, which is what the scan bound compares.
        // Base64 of a length-varying byte string is *not* order-preserving,
        // so the token text deliberately is not what gets compared anywhere.
        let mut by_key = ids;
        by_key.sort_by_key(key_of);
        assert_eq!(by_key, by_id, "encoded key order must be _id order");
    }

    #[test]
    fn a_cursor_is_a_pure_function_of_the_id() {
        // What makes it portable between nodes: no node identity, no session,
        // nothing local. The same document yields the same token anywhere.
        let id = DocId::String("shared".into());
        assert_eq!(Cursor::from_key(key_of(&id)), Cursor::from_key(key_of(&id)));
    }

    #[test]
    fn a_token_is_the_base64_of_the_key_and_reads_back_to_it() {
        let decimal =
            DocId::try_from_bson(&bson::Bson::Decimal128("1.5".parse().unwrap())).unwrap();
        for id in [
            DocId::Int64(5),
            DocId::Int64(-5),
            DocId::Int64(0x5000_0081_0180_0000),
            DocId::String("abc".into()),
            decimal,
        ] {
            let stored = key_of(&id);
            let token = Cursor::from_key(stored.clone()).encode();
            let raw = URL_SAFE_NO_PAD.decode(&token).unwrap();
            assert_eq!(raw, stored, "{id:?}: issued as the key");
            assert_eq!(Cursor::decode(&token).unwrap().key(), stored, "{id:?}: read back");
        }
        assert!(Cursor::decode(&URL_SAFE_NO_PAD.encode([] as [u8; 0])).is_err());
    }

    #[test]
    fn a_bound_cursor_round_trips_and_rejects_malformed_headers() {
        let stamp_a = Stamp::new(
            crate::Hlc::new(1_700_000_000_000, 1),
            crate::NodeId::generate(),
            crate::Epoch::ZERO,
        );
        let stamp_b = Stamp::new(
            crate::Hlc::new(1_700_000_000_001, 0),
            crate::NodeId::generate(),
            crate::Epoch::ZERO,
        );
        let key = key_of(&DocId::Int64(42));
        let unbound = Cursor::from_key(key.clone());
        let bound_a = Cursor::from_key_bound(key.clone(), Some(stamp_a));
        let bound_b = Cursor::from_key_bound(key.clone(), Some(stamp_b));

        assert_eq!(Cursor::decode(&unbound.encode()).unwrap().bound_at(), None);
        let decoded_a = Cursor::decode(&bound_a.encode()).unwrap();
        assert_eq!(decoded_a.bound_at(), Some(stamp_a));
        assert_eq!(decoded_a.key(), key.as_slice());
        assert_ne!(bound_a.encode(), unbound.encode());
        assert_ne!(bound_a.encode(), bound_b.encode());

        // Truncated header, missing key bytes, or unknown version must be refused.
        assert!(Cursor::decode(&URL_SAFE_NO_PAD.encode([BOUND_CURSOR_MAGIC])).is_err());
        assert!(
            Cursor::decode(&URL_SAFE_NO_PAD.encode([BOUND_CURSOR_MAGIC, BOUND_CURSOR_VERSION]))
                .is_err()
        );
        let mut no_key = vec![BOUND_CURSOR_MAGIC, BOUND_CURSOR_VERSION];
        no_key.extend_from_slice(&stamp_a.to_key_bytes());
        assert!(Cursor::decode(&URL_SAFE_NO_PAD.encode(&no_key)).is_err());

        let mut bad_ver = vec![BOUND_CURSOR_MAGIC, 0x02];
        bad_ver.extend_from_slice(&stamp_a.to_key_bytes());
        bad_ver.extend_from_slice(&key);
        assert!(Cursor::decode(&URL_SAFE_NO_PAD.encode(&bad_ver)).is_err());
    }

    fn stamp(wall_ms: u64) -> Stamp {
        Stamp::new(
            crate::Hlc::new(wall_ms, 0),
            crate::NodeId::from_bytes([7; 16]),
            crate::Epoch::ZERO,
        )
    }

    /// What a member answers a token, from the replacement it serves the name from (`visible`) and the
    /// newest register event it holds for the name (`newest`).
    #[test]
    fn a_cursor_is_judged_against_what_the_name_serves_and_what_the_member_holds() {
        use CursorStanding::{Current, NotYetVisible, Replaced};
        let key = key_of(&DocId::Int64(1));
        let plain = Cursor::from_key(key.clone());
        let bound = |wall_ms| Cursor::from_key_bound(key.clone(), Some(stamp(wall_ms)));

        // Nothing replaced the name: the plain token continues, and a plain token on a replaced
        // name was issued on another collection.
        assert_eq!(plain.standing(None, None), Current);
        assert_eq!(plain.standing(None, Some(stamp(10))), Current);
        assert_eq!(plain.standing(Some(stamp(10)), Some(stamp(10))), Replaced);

        // A replacement is visible: the same one continues, an older one was replaced, a newer one
        // is a member that is behind. What else the member holds changes none of the three.
        for newest in [None, Some(stamp(10)), Some(stamp(99))] {
            assert_eq!(bound(10).standing(Some(stamp(10)), newest), Current, "{newest:?}");
            assert_eq!(bound(5).standing(Some(stamp(10)), newest), Replaced, "{newest:?}");
            assert_eq!(bound(20).standing(Some(stamp(10)), newest), NotYetVisible, "{newest:?}");
        }

        // No replacement is visible: a token is a member that is behind unless the member holds an
        // event of the name above it. A member that holds none cannot tell a token from a flip it
        // has not heard of from a made-up one, and a token on the newest event it holds names a
        // binding it has and does not serve yet.
        assert_eq!(bound(20).standing(None, Some(stamp(10))), NotYetVisible);
        assert_eq!(bound(10).standing(None, Some(stamp(10))), NotYetVisible);
        assert_eq!(bound(5).standing(None, Some(stamp(10))), Replaced);
        assert_eq!(bound(20).standing(None, None), NotYetVisible);
    }

    fn sample_index(name: &str, fields: Vec<crate::IndexField>) -> IndexMeta {
        IndexMeta {
            id: IndexMeta::derive_id(name),
            name: name.into(),
            fields,
            unique: false,
            enforcement: crate::Enforcement::Local,
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: None,
        }
    }

    #[test]
    fn sorted_cursor_round_trips_unbound_and_bound_and_rejects_malformed() {
        let idx = sample_index("ts_1", vec![crate::IndexField::ascending("ts")]);
        let fp = sort_fingerprint(&idx, &[("ts", false), ("_id", false)], false, false);
        let index_key = keyenc::encode(&bson::Bson::Int64(1234)).unwrap();
        let doc_key = key_of(&DocId::String("doc-7".into()));
        let bound_stamp = stamp(42_000);

        for bound_at in [None, Some(bound_stamp)] {
            let c = SortedCursor::new(fp, bound_at, index_key.clone(), doc_key.clone());
            let encoded = c.encode();
            let raw = URL_SAFE_NO_PAD.decode(&encoded).unwrap();
            assert_eq!(raw[0], BOUND_CURSOR_MAGIC);
            assert_eq!(raw[1], SORTED_CURSOR_VERSION);

            // Round-trips via SortedCursor::decode and CursorToken::decode.
            assert_eq!(SortedCursor::decode(&encoded).unwrap(), c);
            assert_eq!(CursorToken::decode(&encoded).unwrap(), CursorToken::Sorted(c.clone()));
            assert_eq!(c.sort_fingerprint(), fp);
            assert_eq!(c.bound_at(), bound_at);
            assert_eq!(c.index_key(), index_key.as_slice());
            assert_eq!(c.doc_key(), doc_key.as_slice());

            // _id-only Cursor::decode refuses [0xFF, 0x02] tokens.
            assert!(Cursor::decode(&encoded).is_err());
        }

        // Plain and [0xFF, 0x01] tokens decode as CursorToken::Id and are refused by SortedCursor::decode.
        let plain = Cursor::from_key(doc_key.clone());
        let bound_id = Cursor::from_key_bound(doc_key.clone(), Some(bound_stamp));
        assert_eq!(CursorToken::decode(&plain.encode()).unwrap(), CursorToken::Id(plain.clone()));
        assert_eq!(
            CursorToken::decode(&bound_id.encode()).unwrap(),
            CursorToken::Id(bound_id.clone())
        );
        assert!(SortedCursor::decode(&plain.encode()).is_err());
        assert!(SortedCursor::decode(&bound_id.encode()).is_err());

        // Malformed [0xFF, 0x02] frames must all fail decode cleanly.
        let valid_unbound = URL_SAFE_NO_PAD
            .decode(SortedCursor::new(fp, None, index_key.clone(), doc_key.clone()).encode())
            .unwrap();
        let valid_bound = URL_SAFE_NO_PAD
            .decode(
                SortedCursor::new(fp, Some(bound_stamp), index_key.clone(), doc_key.clone())
                    .encode(),
            )
            .unwrap();

        // Every prefix truncation of both unbound and bound tokens fails.
        for valid in [&valid_unbound, &valid_bound] {
            for cut in 0..valid.len() {
                let tok = URL_SAFE_NO_PAD.encode(&valid[..cut]);
                assert!(SortedCursor::decode(&tok).is_err(), "cut {cut} should fail");
                if cut >= 2 && valid[0] == BOUND_CURSOR_MAGIC {
                    assert!(CursorToken::decode(&tok).is_err(), "cut {cut} should fail");
                }
            }
            // Any trailing byte fails.
            let mut extra = valid.clone();
            extra.push(0x00);
            let tok = URL_SAFE_NO_PAD.encode(&extra);
            assert!(SortedCursor::decode(&tok).is_err());
            assert!(CursorToken::decode(&tok).is_err());
        }

        // Invalid flags byte (0x02), unknown version (0x03), zero-length index_key, zero-length doc_key.
        let mut bad_flags = valid_unbound.clone();
        bad_flags[2] = 0x02;
        assert!(CursorToken::decode(&URL_SAFE_NO_PAD.encode(&bad_flags)).is_err());

        let mut bad_ver = valid_unbound.clone();
        bad_ver[1] = 0x03;
        assert!(CursorToken::decode(&URL_SAFE_NO_PAD.encode(&bad_ver)).is_err());

        let mut zero_ik = vec![BOUND_CURSOR_MAGIC, SORTED_CURSOR_VERSION, SORTED_FLAG_UNBOUND];
        zero_ik.extend_from_slice(&fp);
        zero_ik.extend_from_slice(&0u32.to_be_bytes());
        zero_ik.extend_from_slice(&(doc_key.len() as u32).to_be_bytes());
        zero_ik.extend_from_slice(&doc_key);
        assert!(CursorToken::decode(&URL_SAFE_NO_PAD.encode(&zero_ik)).is_err());

        let mut zero_dk = vec![BOUND_CURSOR_MAGIC, SORTED_CURSOR_VERSION, SORTED_FLAG_UNBOUND];
        zero_dk.extend_from_slice(&fp);
        zero_dk.extend_from_slice(&(index_key.len() as u32).to_be_bytes());
        zero_dk.extend_from_slice(&index_key);
        zero_dk.extend_from_slice(&0u32.to_be_bytes());
        assert!(CursorToken::decode(&URL_SAFE_NO_PAD.encode(&zero_dk)).is_err());

        // Standing matches Cursor::standing identically.
        let s_unbound = SortedCursor::new(fp, None, index_key.clone(), doc_key.clone());
        let s_bound = SortedCursor::new(fp, Some(stamp(10)), index_key, doc_key);
        assert_eq!(s_unbound.standing(None, None), CursorStanding::Current);
        assert_eq!(s_unbound.standing(Some(stamp(10)), Some(stamp(10))), CursorStanding::Replaced);
        assert_eq!(s_bound.standing(Some(stamp(10)), None), CursorStanding::Current);
        assert_eq!(s_bound.standing(Some(stamp(20)), None), CursorStanding::Replaced);
        assert_eq!(s_bound.standing(Some(stamp(5)), None), CursorStanding::NotYetVisible);
    }

    #[test]
    fn sort_fingerprint_changes_on_any_sort_or_index_change() {
        let base_idx = sample_index(
            "ab",
            vec![crate::IndexField::ascending("a"), crate::IndexField::descending("b")],
        );
        let base =
            sort_fingerprint(&base_idx, &[("a", false), ("b", true), ("_id", false)], false, false);

        // Deterministic on identical inputs.
        assert_eq!(
            base,
            sort_fingerprint(&base_idx, &[("a", false), ("b", true), ("_id", false)], false, false)
        );

        // Sort direction / field / order / tie-break changes.
        assert_ne!(
            base,
            sort_fingerprint(&base_idx, &[("a", true), ("b", false), ("_id", false)], true, false)
        );
        assert_ne!(
            base,
            sort_fingerprint(&base_idx, &[("a", false), ("b", true), ("_id", true)], false, true)
        );
        assert_ne!(
            base,
            sort_fingerprint(&base_idx, &[("b", true), ("a", false), ("_id", false)], false, false)
        );
        assert_ne!(
            base,
            sort_fingerprint(&base_idx, &[("a", false), ("c", true), ("_id", false)], false, false)
        );

        // Index id (name), fields, field direction, and partial filter changes.
        let renamed = sample_index(
            "ab_v2",
            vec![crate::IndexField::ascending("a"), crate::IndexField::descending("b")],
        );
        assert_ne!(
            base,
            sort_fingerprint(&renamed, &[("a", false), ("b", true), ("_id", false)], false, false)
        );

        let flipped_dir = sample_index(
            "ab",
            vec![crate::IndexField::ascending("a"), crate::IndexField::ascending("b")],
        );
        assert_ne!(
            base,
            sort_fingerprint(
                &flipped_dir,
                &[("a", false), ("b", true), ("_id", false)],
                false,
                false
            )
        );

        let mut partial = base_idx.clone();
        partial.partial_filter = Some(bson::doc! { "active": true });
        assert_ne!(
            base,
            sort_fingerprint(&partial, &[("a", false), ("b", true), ("_id", false)], false, false)
        );
    }
}
