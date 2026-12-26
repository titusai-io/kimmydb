//! Writes held in memory, by where in the file they go.

use std::collections::BTreeMap;
use std::ops::Range;

/// Bytes for the file, in pieces that do not overlap: a later write takes the place of what it
/// covers. As a rule a piece is one page of redb's.
#[derive(Debug, Default)]
pub(super) struct Pages {
    pieces: BTreeMap<u64, Vec<u8>>,
    bytes: usize,
}

impl Pages {
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (u64, &[u8])> {
        self.pieces.iter().map(|(at, piece)| (*at, piece.as_slice()))
    }

    pub(super) fn put(&mut self, offset: u64, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        if let Some(piece) = self.pieces.get_mut(&offset)
            && piece.len() == data.len()
        {
            piece.copy_from_slice(data);
            return;
        }
        self.cut_out(offset..offset + data.len() as u64);
        self.insert(offset, data.to_vec());
    }

    fn insert(&mut self, offset: u64, piece: Vec<u8>) {
        self.bytes += piece.len();
        self.pieces.insert(offset, piece);
    }

    /// Hold nothing of `range`. redb writes a page of another size over an earlier one when it
    /// gives the space out again.
    fn cut_out(&mut self, range: Range<u64>) {
        let before = self.pieces.range(..range.start).next_back();
        if let Some((&at, piece)) = before
            && at + piece.len() as u64 > range.start
        {
            self.cut_piece(at, &range);
        }
        while let Some(at) = self.pieces.range(range.clone()).next().map(|(at, _)| *at) {
            self.cut_piece(at, &range);
        }
    }

    /// Take `range` out of the piece at `at`, which leaves what is before it and what is after.
    fn cut_piece(&mut self, at: u64, range: &Range<u64>) {
        let Some(mut piece) = self.pieces.remove(&at) else { return };
        self.bytes -= piece.len();
        let end = at + piece.len() as u64;
        if end > range.end {
            self.insert(range.end, piece[(range.end - at) as usize..].to_vec());
        }
        if at < range.start {
            piece.truncate((range.start - at) as usize);
            self.insert(at, piece);
        }
    }

    /// Copy what is held of `wanted` into `out`, whose first byte is the file's `base`, and give
    /// `missing` the parts that are not held.
    pub(super) fn copy_to(
        &self,
        wanted: Range<u64>,
        base: u64,
        out: &mut [u8],
        missing: &mut Vec<Range<u64>>,
    ) {
        let first =
            self.pieces.range(..=wanted.start).next_back().map_or(wanted.start, |(at, _)| *at);
        let mut from = wanted.start;
        for (at, piece) in self.pieces.range(first..wanted.end) {
            let part = from.max(*at)..wanted.end.min(at + piece.len() as u64);
            if part.is_empty() {
                continue;
            }
            if part.start > from {
                missing.push(from..part.start);
            }
            let held = &piece[(part.start - at) as usize..(part.end - at) as usize];
            out[(part.start - base) as usize..(part.end - base) as usize].copy_from_slice(held);
            from = part.end;
        }
        if from < wanted.end {
            missing.push(from..wanted.end);
        }
    }
}
