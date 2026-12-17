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

/// Leading magic byte for a cursor bound to a visible register stamp (ADR-272, decision 10).
///
/// `keyenc::encode` only produces leading type-tag bytes in `0x01..=0xF0`, so `0xFF` can never
/// collide with a raw encoded `_id` key. Unswapped collections keep issuing raw key bytes. The
/// invariant is pinned by `keyenc`'s tests (`every_key_starts_below_the_bound_cursor_frame`), which
/// read this constant.
pub(crate) const BOUND_CURSOR_MAGIC: u8 = 0xFF;
const BOUND_CURSOR_VERSION: u8 = 0x01;
const BOUND_CURSOR_HEADER_LEN: usize = 2 + Stamp::KEY_LEN;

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
    pub fn decode(s: &str) -> Result<Self> {
        let raw = URL_SAFE_NO_PAD.decode(s).map_err(|_| Error::MalformedCursor)?;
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
        match (self.bound_at, visible) {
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
}

impl std::fmt::Display for Cursor {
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
}
