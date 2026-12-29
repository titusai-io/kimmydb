//! The key ranges of an index plan, with the bytes they share held once.
//!
//! A `$in` behind an equality is one range for each value, and every one of them begins with the
//! encoded values of the equality. Written out, a list of ten thousand numbers behind a string of
//! 100,000 characters is two gigabytes of the same string (ADR-320).

use std::borrow::Cow;
use std::cmp::Ordering;

/// `(lower, upper)` bounds on encoded index keys, in key order and disjoint, that all begin with
/// the same bytes. Those are held once, and a bound is written out only while it is used.
///
/// Whether an upper bound belongs to its range is said by whoever holds the ranges.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyRanges {
    shared: Vec<u8>,
    ends: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Ranges that share nothing, or whose bounds are few: each is held as it is.
impl From<Vec<(Vec<u8>, Vec<u8>)>> for KeyRanges {
    fn from(ends: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        Self { shared: Vec::new(), ends }
    }
}

impl KeyRanges {
    /// Ranges whose bounds are `shared` followed by those in `ends`.
    pub fn after(shared: Vec<u8>, ends: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        Self { shared, ends }
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    fn whole<'a>(&'a self, end: &'a [u8]) -> Cow<'a, [u8]> {
        if self.shared.is_empty() {
            Cow::Borrowed(end)
        } else {
            Cow::Owned([&self.shared, end].concat())
        }
    }

    /// The range at `i`, written out.
    pub fn at(&self, i: usize) -> (Cow<'_, [u8]>, Cow<'_, [u8]>) {
        (self.lower(i), self.whole(&self.ends[i].1))
    }

    /// The lower bound of the range at `i`, written out.
    pub fn lower(&self, i: usize) -> Cow<'_, [u8]> {
        self.whole(&self.ends[i].0)
    }

    /// The bytes that the shared ones take where one bound of every range is written out.
    pub fn repeated(&self) -> usize {
        self.shared.len().saturating_mul(self.len())
    }

    /// The ranges in key order, each written out as it is reached.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (Cow<'_, [u8]>, Cow<'_, [u8]>)> {
        (0..self.len()).map(|i| self.at(i))
    }

    /// `key` against `shared` followed by `end`, which is not written out.
    fn compare(&self, key: &[u8], end: &[u8]) -> Ordering {
        // A key that ends within the shared bytes is below everything that goes on after them.
        let (head, rest) = key.split_at(key.len().min(self.shared.len()));
        head.cmp(&self.shared).then_with(|| rest.cmp(end))
    }

    /// `key` against the lower bound of the range at `i`.
    pub fn compare_lower(&self, i: usize, key: &[u8]) -> Ordering {
        self.compare(key, &self.ends[i].0)
    }

    /// `key` against the upper bound of the range at `i`.
    pub fn compare_upper(&self, i: usize, key: &[u8]) -> Ordering {
        self.compare(key, &self.ends[i].1)
    }

    /// The first range that does not end below `key`: the one that holds it, or that begins
    /// above it. `len` when there is none.
    pub fn first_reaching(&self, key: &[u8]) -> usize {
        self.ends.partition_point(|(_, upper)| self.compare(key, upper).is_gt())
    }

    /// The ranges at `kept` alone, which are in order.
    pub fn only(&self, kept: &[usize]) -> Self {
        let ends = kept.iter().map(|&i| self.ends[i].clone()).collect();
        Self { shared: self.shared.clone(), ends }
    }

    /// Whether `key` is in one of the ranges, their upper bounds included.
    pub fn hold(&self, key: &[u8]) -> bool {
        // Between two keys that begin with the shared bytes there is none that does not.
        let Some(rest) = key.strip_prefix(self.shared.as_slice()) else { return false };
        let begun = self.ends.partition_point(|(lower, _)| lower.as_slice() <= rest);
        begun > 0 && rest <= self.ends[begun - 1].1.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every key of up to three letters of a small alphabet, against ranges behind each prefix:
    /// what is said without writing the bounds out is what the written bounds say.
    #[test]
    fn a_shared_prefix_changes_no_comparison() {
        const LETTERS: [u8; 4] = [0x00, 0x05, 0x06, 0xFF];
        let mut keys: Vec<Vec<u8>> = vec![Vec::new()];
        for from in [0, 1, 5] {
            let longer: Vec<Vec<u8>> = keys[from..]
                .iter()
                .flat_map(|k| LETTERS.map(|l| [k.as_slice(), &[l]].concat()))
                .collect();
            keys.extend(longer);
        }
        keys.sort();
        keys.dedup();
        let ends = vec![
            (vec![0x00], vec![0x00, 0x05]),
            (vec![0x05], vec![0x05, 0xFF]),
            (vec![0x06, 0x05], vec![0x06, 0x06]),
        ];
        let mut within = 0;
        for shared in [&[][..], &[0x05], &[0x05, 0x06], &[0xFF], &[0x05, 0x05, 0x05, 0x05]] {
            let ranges = KeyRanges::after(shared.to_vec(), ends.clone());
            let written: Vec<(Vec<u8>, Vec<u8>)> = ends
                .iter()
                .map(|(lower, upper)| ([shared, lower].concat(), [shared, upper].concat()))
                .collect();
            let told: Vec<_> =
                ranges.iter().map(|(l, u)| (l.into_owned(), u.into_owned())).collect();
            assert_eq!(told, written);
            for key in &keys {
                for (i, (lower, upper)) in written.iter().enumerate() {
                    assert_eq!(ranges.compare_lower(i, key), key.cmp(lower), "{key:?} {lower:?}");
                    assert_eq!(ranges.compare_upper(i, key), key.cmp(upper), "{key:?} {upper:?}");
                }
                let held = written.iter().any(|(lower, upper)| key >= lower && key <= upper);
                assert_eq!(ranges.hold(key), held, "{key:?} in {written:?}");
                within += usize::from(held);
            }
        }
        assert!(within > 20, "keys inside the ranges were compared: {within}");
    }
}
