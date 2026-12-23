//! Each collection's cut digest, kept (B3, half 1).
//!
//! The divergence check's digest half compares what two members hold for a
//! collection, by `(_id, stamp)`, at a point both have processed. Walking a
//! collection for that would read every page of it on every contact, as the
//! count half once did (ADR-174), so the digest is kept the way the count is:
//! one row per collection, moved in the transaction of every write to `DOCS`,
//! through the same two functions ([`crate::live_count::put_record`] and
//! [`crate::live_count::remove_record`]) and written once per transaction by
//! [`crate::live_count::flush`].
//!
//! **The row.** `digest` is the XOR of [`term`] over the collection's *live*
//! records, where the term of a record is `xxh3_128(key || stamp)`. A tombstone
//! contributes nothing, so two members that collected a tombstone at different
//! times still agree. `maxw` is the highest *record* stamp per origin, live or
//! tombstone, and never falls: a replace or a remove does not lower it. It is
//! what says whether a collection is quiet at a cut. `bare_max` is the highest
//! stamp per origin of a tombstone no oplog entry stands behind (ADR-228); a
//! probe defers while one is above the cut.
//!
//! **XOR, so a delta composes.** A write moves the row by the term it removes
//! and the term it adds, and a correction can be applied to a row that has
//! moved since it was computed. Both are the design's reason for XOR.
//!
//! **Its own mark.** [`tables::LIVE_DIGESTS_THROUGH`] holds the same bytes as
//! the counts' mark behind a format number, written and carried with it. A
//! shared mark would let a build that keeps the counts and not the digests keep
//! it current.

use std::collections::BTreeMap;

use kimmy_core::{Hlc, Origin, Stamp};
use redb::{ReadableTable, WriteTransaction};

use crate::codec::RecordView;
use crate::error::{Result, StorageError};
use crate::tables;

/// The digest format: what is hashed, and how a row is laid out. A build that
/// changes either changes this, which moves the mark, so rows written under
/// the old format are rebuilt rather than trusted.
pub const FORMAT: u8 = 4;

/// The key of the digest mark in [`tables::LIVE_DIGESTS_THROUGH`].
pub(crate) const THROUGH: &str = "arrival";

/// The key of the open walk's cursor in [`tables::LIVE_DIGESTS_THROUGH`].
pub(crate) const WALK: &str = "walk";

/// The row layout's own version.
const ROW_VERSION: u8 = 2;

/// A collection's cut digest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DigestRow {
    /// The XOR of [`term`] over the live records.
    pub digest: u128,
    /// The highest record stamp per origin, live or tombstone. Never falls.
    pub maxw: BTreeMap<Origin, Hlc>,
    /// The highest stamp per origin of a tombstone written with no oplog entry
    /// behind it.
    pub bare_max: BTreeMap<Origin, Hlc>,
}

impl DigestRow {
    /// Fold one record in or out of the digest.
    pub fn flip(&mut self, key: &[u8], stamp: &Stamp) {
        self.digest ^= term(key, stamp);
    }

    /// Raise `maxw` to `stamp`, never lowering it.
    pub fn raise_maxw(&mut self, stamp: &Stamp) {
        raise(&mut self.maxw, stamp);
    }

    /// Raise `maxw` to everything a record vouches for: its newest stamp and, for a record that
    /// carries a merged state, the newest write of every origin the state has seen.
    pub fn raise_view(&mut self, view: &RecordView) {
        self.raise_maxw(&view.stamp);
        for (origin, hlc) in &view.origins {
            self.raise_maxw(&Stamp::new(*hlc, origin.node, origin.epoch));
        }
    }

    /// Raise `bare_max` to `stamp`, never lowering it.
    pub fn raise_bare(&mut self, stamp: &Stamp) {
        raise(&mut self.bare_max, stamp);
    }

    /// Merge `other`'s highest stamps into this row's.
    fn raise_from(&mut self, other: &DigestRow) {
        for (origin, hlc) in &other.maxw {
            raise(&mut self.maxw, &Stamp::new(*hlc, origin.node, origin.epoch));
        }
        for (origin, hlc) in &other.bare_max {
            raise(&mut self.bare_max, &Stamp::new(*hlc, origin.node, origin.epoch));
        }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 16 + 2 + 44 * (self.maxw.len() + self.bare_max.len()));
        out.push(ROW_VERSION);
        out.extend_from_slice(&self.digest.to_be_bytes());
        for map in [&self.maxw, &self.bare_max] {
            out.extend_from_slice(&(map.len() as u16).to_be_bytes());
            for (origin, hlc) in map {
                out.extend_from_slice(&origin.to_bytes());
                out.extend_from_slice(&hlc.to_bytes());
            }
        }
        out
    }

    pub(crate) fn decode(mut input: &[u8]) -> Result<Self> {
        let version = take(&mut input, 1)?[0];
        if version != ROW_VERSION {
            return Err(StorageError::UnsupportedFormat { found: version, expected: ROW_VERSION });
        }
        let digest = u128::from_be_bytes(take(&mut input, 16)?.try_into().expect("16 bytes"));
        let mut maps = [BTreeMap::new(), BTreeMap::new()];
        for map in &mut maps {
            let n = u16::from_be_bytes(take(&mut input, 2)?.try_into().expect("2 bytes"));
            for _ in 0..n {
                let origin = Origin::from_bytes(
                    take(&mut input, Origin::LEN)?.try_into().expect("an origin's bytes"),
                );
                let hlc = Hlc::from_bytes(take(&mut input, 10)?.try_into().expect("10 bytes"));
                map.insert(origin, hlc);
            }
        }
        if !input.is_empty() {
            return Err(StorageError::Corrupt("digest row has trailing bytes".into()));
        }
        let [maxw, bare_max] = maps;
        Ok(Self { digest, maxw, bare_max })
    }
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    if input.len() < n {
        return Err(StorageError::Corrupt("digest row ended early".into()));
    }
    let (head, tail) = input.split_at(n);
    *input = tail;
    Ok(head)
}

fn raise(map: &mut BTreeMap<Origin, Hlc>, stamp: &Stamp) {
    let slot = map.entry(stamp.origin()).or_insert(Hlc::ZERO);
    if stamp.hlc > *slot {
        *slot = stamp.hlc;
    }
}

/// The term one live record contributes to its collection's digest:
/// `xxh3_128(key || stamp)`, over the record's key, the stamp being its full
/// 44-byte key form `hlc || node || epoch`. The stamp is fixed width and
/// last, so the pair encodes unambiguously. It is the resolved stamp, never a
/// store-local value: two members must hash the same bytes for the same write.
pub fn term(key: &[u8], stamp: &Stamp) -> u128 {
    let mut hasher = xxhash_rust::xxh3::Xxh3::new();
    hasher.update(key);
    hasher.update(&stamp.to_key_bytes());
    hasher.digest128()
}

/// The term of a live record as the digest folds it. A record of a `document` collection folds its
/// stamp ([`term`]); a record that carries a merged state folds `xxh3_128(key || state_hash)`, so two
/// members whose records stand at the same newest stamp over different states do not compare equal,
/// and members holding the same state compare equal however it arrived.
/// Compute the digest term directly from `(key, stamp, state_hash)` without constructing a
/// [`RecordView`] or allocating an `origins` vector (ADR-299).
pub fn term_of_parts(key: &[u8], stamp: &Stamp, state: Option<&[u8; 16]>) -> u128 {
    match state {
        None => term(key, stamp),
        Some(hash) => {
            let mut hasher = xxhash_rust::xxh3::Xxh3::new();
            hasher.update(key);
            hasher.update(hash);
            hasher.digest128()
        }
    }
}

pub fn term_of(key: &[u8], view: &RecordView) -> u128 {
    term_of_parts(key, &view.stamp, view.state.as_ref())
}

/// What one transaction owes one collection's row, gathered as it writes and
/// applied once by [`flush`].
#[derive(Default)]
pub(crate) struct Delta {
    /// The XOR of the terms removed and added.
    xor: u128,
    /// The highest record stamps this transaction wrote.
    raised: DigestRow,
    /// The row is deleted at the flush: the last chunk of a drop purge, after
    /// which no record stands under the id.
    forget_row: bool,
}

impl Delta {
    /// One write: the record that was there (if any) and the one now, under its
    /// key.
    pub(crate) fn wrote(
        &mut self,
        key: &[u8],
        before: Option<&RecordView>,
        after: Option<&RecordView>,
    ) {
        if let Some(view) = before
            && view.live
        {
            self.xor ^= term_of(key, view);
        }
        if let Some(view) = after {
            if view.live {
                self.xor ^= term_of(key, view);
            }
            self.raised.raise_view(view);
        }
    }

    /// Apply a pre-accumulated batch delta (`xor` over all written records, plus the maximum
    /// single-origin stamp observed in the batch) in O(1) map updates (ADR-299).
    pub(crate) fn apply_batch_summary(&mut self, xor: u128, max_single_origin: Option<Stamp>) {
        self.xor ^= xor;
        if let Some(stamp) = max_single_origin {
            self.raised.raise_maxw(&stamp);
        }
    }

    /// The write just recorded was a tombstone with no oplog entry behind it.
    pub(crate) fn bare(&mut self, stamp: &Stamp) {
        self.raised.raise_bare(stamp);
    }

    /// Delete the row at the flush.
    pub(crate) fn forget_row(&mut self) {
        self.forget_row = true;
    }

    /// Whether this transaction has raised a record stamp of some origin to `hlc` or above.
    pub(crate) fn raised_at_or_above(&self, hlc: Hlc) -> bool {
        self.raised.maxw.values().any(|stored| *stored >= hlc)
    }

    fn moves_nothing(&self) -> bool {
        !self.forget_row
            && self.xor == 0
            && self.raised.maxw.is_empty()
            && self.raised.bare_max.is_empty()
    }
}

/// Apply what a transaction gathered, in that transaction. Each collection's
/// row is read, moved and written once however many writes it held.
pub(crate) fn flush(
    txn: &WriteTransaction,
    deltas: &std::collections::BTreeMap<u64, Delta>,
) -> Result<()> {
    let deltas: Vec<_> = deltas.iter().filter(|(_, d)| !d.moves_nothing()).collect();
    if deltas.is_empty() {
        return Ok(());
    }
    let mut rows = txn.open_table(tables::LIVE_DIGESTS)?;
    for (collection, delta) in deltas {
        // A row that cannot be read is started afresh and said so, as a count
        // that is wrong is saturated rather than failing the write: refusing a
        // write for a derived value would turn a wrong number into lost
        // availability, and the self-check finds and corrects the drift.
        let current = match rows.get(*collection)? {
            Some(raw) => match DigestRow::decode(raw.value()) {
                Ok(row) => Some(row),
                Err(e) => {
                    tracing::warn!(error = %e, "an unreadable digest row was replaced");
                    None
                }
            },
            None => None,
        };
        let mut row = current.clone().unwrap_or_default();
        row.digest ^= delta.xor;
        row.raise_from(&delta.raised);
        if delta.forget_row {
            if current.is_some() {
                rows.remove(*collection)?;
            }
            continue;
        }
        if current.as_ref() != Some(&row) {
            rows.insert(*collection, row.encode().as_slice())?;
        }
    }
    Ok(())
}

/// The digest mark's bytes for a counts mark: the format number, then the
/// same bytes.
pub(crate) fn mark_bytes(mark: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + mark.len());
    out.push(FORMAT);
    out.extend_from_slice(mark);
    out
}

/// Record, in the transaction of the write that moved it, that the digests are
/// kept through `mark` (the counts' mark bytes).
pub(crate) fn mark_through(txn: &WriteTransaction, mark: &[u8]) -> Result<()> {
    txn.open_table(tables::LIVE_DIGESTS_THROUGH)?.insert(THROUGH, mark_bytes(mark).as_slice())?;
    Ok(())
}

/// Carry the digest mark from `before` to `after` across a removal that
/// appends nothing, **only if it matched `before`** (the counts' rule).
pub(crate) fn carry_mark(txn: &WriteTransaction, before: &[u8], after: &[u8]) -> Result<()> {
    let mut table = txn.open_table(tables::LIVE_DIGESTS_THROUGH)?;
    let current = table.get(THROUGH)?.is_some_and(|stored| stored.value() == mark_bytes(before));
    if current {
        table.insert(THROUGH, mark_bytes(after).as_slice())?;
    }
    Ok(())
}

/// Whether the kept digest mark matches `mark` (the counts' mark bytes now).
pub(crate) fn mark_matches(
    through: &impl ReadableTable<&'static str, &'static [u8]>,
    mark: &[u8],
) -> Result<bool> {
    Ok(through.get(THROUGH)?.is_some_and(|stored| stored.value() == mark_bytes(mark)))
}

/// A collection created again under an id a dropped one held starts with no
/// row.
pub(crate) fn reset(txn: &WriteTransaction, collection: kimmy_core::CollectionId) -> Result<()> {
    txn.open_table(tables::LIVE_DIGESTS)?.remove(collection.0)?;
    Ok(())
}

/// The row of `collection` as kept, in a read transaction.
pub(crate) fn kept_row(
    rows: &impl ReadableTable<u64, &'static [u8]>,
    collection: u64,
) -> Result<Option<DigestRow>> {
    match rows.get(collection)? {
        Some(raw) => Ok(Some(DigestRow::decode(raw.value())?)),
        None => Ok(None),
    }
}

/// Fold a record found by a walk into the rows being rebuilt. A tombstone
/// raises `bare_max` too: the walk sees headers, not whether an oplog entry
/// stands behind a tombstone, so the rebuilt value is the highest tombstone
/// stamp per origin. That defers longer after a rebuild than a maintained row
/// would, never less, and ages out as the cut rises (B3 design 2.1).
pub(crate) fn fold_walked(
    rows: &mut BTreeMap<u64, DigestRow>,
    collection: u64,
    key: &[u8],
    view: &RecordView,
) {
    let row = rows.entry(collection).or_default();
    if view.live {
        row.digest ^= term_of(key, view);
    } else {
        row.raise_bare(&view.stamp);
    }
    row.raise_view(view);
}

#[cfg(test)]
mod tests {
    use super::*;
    use kimmy_core::Epoch;
    use kimmy_core::NodeId;

    fn k(bytes: &[u8]) -> Vec<u8> {
        bytes.to_vec()
    }

    fn stamp(wall: u64, node: u8) -> Stamp {
        Stamp::new(Hlc::new(wall, 0), NodeId::from_bytes([node; 16]), Epoch::ZERO)
    }

    #[test]
    fn a_row_round_trips() {
        let mut row = DigestRow::default();
        row.flip(&k(b"a"), &stamp(5, 1));
        row.raise_maxw(&stamp(5, 1));
        row.raise_maxw(&stamp(9, 2));
        row.raise_bare(&stamp(7, 2));
        let back = DigestRow::decode(&row.encode()).unwrap();
        assert_eq!(back, row);
        assert!(DigestRow::decode(&[]).is_err());
        let mut longer = row.encode();
        longer.push(0);
        assert!(DigestRow::decode(&longer).is_err(), "trailing bytes are refused");
        let mut other = row.encode();
        other[0] = 9;
        assert!(DigestRow::decode(&other).is_err(), "an unknown row version is refused");
    }

    #[test]
    fn the_term_depends_on_the_key_and_the_whole_stamp() {
        let base = term(&k(b"k"), &stamp(5, 1));
        assert_ne!(base, term(&k(b"j"), &stamp(5, 1)));
        assert_ne!(base, term(&k(b"k"), &stamp(6, 1)));
        assert_ne!(base, term(&k(b"k"), &stamp(5, 2)));
        assert_ne!(
            base,
            term(&k(b"k"), &Stamp::new(Hlc::new(5, 1), NodeId::from_bytes([1; 16]), Epoch::ZERO))
        );
        assert_eq!(base, term(&k(b"k"), &stamp(5, 1)));
        // the epoch is part of the stamp: the same write by another epoch of the node is
        // another write (a restored member's new writes must not hash like the lost ones)
        let at_epoch = |epoch: u64| {
            Stamp::new(Hlc::new(5, 0), NodeId::from_bytes([1; 16]), Epoch::from_u64(epoch))
        };
        assert_ne!(term(&k(b"k"), &at_epoch(1)), term(&k(b"k"), &at_epoch(2)));
        // The stamp is fixed width and last: moving a byte between the key
        // and the stamp cannot give the same input.
        assert_ne!(term(&k(b"ab"), &stamp(5, 1)), term(&k(b"a"), &stamp(5, 1)));
    }

    #[test]
    fn a_term_folds_in_and_out() {
        let mut row = DigestRow::default();
        row.flip(&k(b"a"), &stamp(1, 1));
        row.flip(&k(b"b"), &stamp(2, 1));
        let both = row.digest;
        row.flip(&k(b"a"), &stamp(1, 1));
        assert_eq!(row.digest, term(&k(b"b"), &stamp(2, 1)));
        row.flip(&k(b"b"), &stamp(2, 1));
        assert_eq!(row.digest, 0);
        assert_ne!(both, 0);
    }

    #[test]
    fn the_highest_stamps_only_rise() {
        let mut row = DigestRow::default();
        row.raise_maxw(&stamp(9, 1));
        row.raise_maxw(&stamp(3, 1));
        assert_eq!(
            row.maxw
                [&kimmy_core::Origin::new(NodeId::from_bytes([1; 16]), kimmy_core::Epoch::ZERO)],
            Hlc::new(9, 0)
        );
    }

    /// A node's epochs are separate origins in the row: one entry each, in origin order,
    /// and they survive the row's encoding.
    #[test]
    fn two_epochs_of_one_node_are_two_entries_of_the_row() {
        let at = |wall: u64, epoch: u64| {
            Stamp::new(Hlc::new(wall, 0), NodeId::from_bytes([1; 16]), Epoch::from_u64(epoch))
        };
        let mut row = DigestRow::default();
        row.raise_maxw(&at(9, 2));
        row.raise_maxw(&at(3, 1));
        row.raise_bare(&at(4, 2));
        assert_eq!(row.maxw.len(), 2);
        assert_eq!(row.maxw[&at(3, 1).origin()], Hlc::new(3, 0));
        assert_eq!(row.maxw[&at(9, 2).origin()], Hlc::new(9, 0));
        let bytes = row.encode();
        // version, digest, then per map a u16 count and 44 bytes an entry
        assert_eq!(bytes.len(), 1 + 16 + (2 + 2 * 44) + (2 + 44));
        assert_eq!(DigestRow::decode(&bytes).unwrap(), row);
    }

    /// The digest changed under this format: its terms hash the 44-byte stamp and its rows
    /// hold origins, so a store of the earlier format is rebuilt, not trusted.
    #[test]
    fn the_format_and_the_row_version_moved_with_the_stamp() {
        assert_eq!(FORMAT, 4);
        assert_eq!(ROW_VERSION, 2);
        let mut old = DigestRow::default().encode();
        old[0] = 1;
        assert!(DigestRow::decode(&old).is_err(), "a row of the earlier version is refused");
    }

    #[test]
    fn a_delta_that_nets_to_nothing_moves_no_row() {
        let mut delta = Delta::default();
        delta.wrote(&k(b"k"), None, Some(&RecordView::plain(stamp(1, 1), true)));
        assert!(!delta.moves_nothing());
        let mut delta = Delta::default();
        // Written live and removed again inside one transaction: the digest
        // nets to nothing, but the stamp was still seen.
        delta.wrote(&k(b"k"), None, Some(&RecordView::plain(stamp(1, 1), true)));
        delta.wrote(&k(b"k"), Some(&RecordView::plain(stamp(1, 1), true)), None);
        assert_eq!(delta.xor, 0);
        assert!(!delta.moves_nothing(), "maxw rose");
    }
}
