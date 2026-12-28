//! What can be read of an encoded state without building it: its version vector, how much there is
//! of it, and the state without its cells.
//!
//! A decoded state takes many times its bytes, as each field is a register and an order entry under
//! a path of its own. A record is looked at far more often than it is written: the digest, a page
//! of a snapshot and a read that asks what a document covers want the version vector alone.
//!
//! Lengths, tags and table indexes are checked as [`MergeState::decode_compact`] checks them,
//! because the walk needs them. What the entries say together is not: their order, their names, and
//! the invariants of `check_decoded`. Whoever writes a state back decodes it.

use super::*;

/// How much there is of an encoded state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extent {
    /// Its registers, counter slots and order entries.
    pub cells: usize,
    /// The names in the paths of those, and in the field orders of its lives.
    pub names: usize,
    /// The elements of its arrays, and the fields of the documents in them.
    pub items: usize,
    /// The documents that are values: elements of arrays, or empty.
    pub documents: usize,
    /// Its arrays, in arrays too.
    pub arrays: usize,
}

impl MergeState {
    /// The version vector of an encoded state.
    pub fn vv_of(bytes: &[u8]) -> Result<Vv, DecodeError> {
        let mut r = R::new(bytes);
        r.header()?;
        r.tables()?;
        r.skip_lives()?;
        r.skip_cells(&mut Extent::default())?;
        r.vv()
    }

    /// How much there is of an encoded state.
    pub fn extent_of(bytes: &[u8]) -> Result<Extent, DecodeError> {
        let mut r = R::new(bytes);
        let mut found = Extent::default();
        r.header()?;
        r.tables()?;
        found.names += r.skip_lives()?;
        r.skip_cells(&mut found)?;
        r.vv()?;
        for _ in 0..r.len()? {
            r.loss_key()?;
            r.loss_value()?;
        }
        for _ in 0..r.count(&mut found.cells)? {
            r.life()?;
            found.names += r.skip_path()?;
            r.skip_field_ord()?;
        }
        Ok(found)
    }

    /// An encoded state without its registers, its counter slots and its order entries.
    ///
    /// It is what a delete needs. The delete has seen everything the state holds, so no life is
    /// alive after it, the cells of all of them go, and none is a loss.
    pub fn decode_without_cells(bytes: &[u8]) -> Result<MergeState, DecodeError> {
        let mut r = R::new(bytes);
        let version = r.header()?;
        r.tables()?;
        let mut s = r.lives_and_deletes()?;
        r.skip_cells(&mut Extent::default())?;
        s.vv = r.vv()?;
        s.losses = r.losses()?;
        s.check_decoded()?;
        if (version == VERSION_WITH_RECORDS) == s.losses.is_empty() {
            return Err(DecodeError::VersionDisagreesWithRecords);
        }
        Ok(s)
    }
}

impl R<'_> {
    /// [`R::len`], added to `sum`.
    fn count(&mut self, sum: &mut usize) -> Result<usize, DecodeError> {
        let n = self.len()?;
        *sum += n;
        Ok(n)
    }

    fn skip_str(&mut self) -> Result<(), DecodeError> {
        let n = self.len()?;
        self.take(n).map(drop)
    }

    /// Step over a path, or the root of an order entry; the number of its names.
    fn skip_path(&mut self) -> Result<usize, DecodeError> {
        let n = self.len()?;
        for _ in 0..n {
            self.skip_str()?;
        }
        Ok(n)
    }

    /// Step over sections 3 to 5; the number of the names in the field orders.
    fn skip_lives(&mut self) -> Result<usize, DecodeError> {
        let mut names = 0;
        for _ in 0..self.len()? {
            self.life()?;
            for _ in 0..self.len()? {
                self.stamp()?;
            }
            for _ in 0..self.len()? {
                names += self.skip_path()?;
            }
            self.u8()?;
        }
        for _ in 0..self.len()? {
            self.life()?;
        }
        for _ in 0..self.len()? {
            self.stamp()?;
            self.vv()?;
        }
        Ok(names)
    }

    /// Step over sections 6 and 7.
    fn skip_cells(&mut self, found: &mut Extent) -> Result<(), DecodeError> {
        for _ in 0..self.count(&mut found.cells)? {
            self.life()?;
            found.names += self.skip_path()?;
            let flags = self.u8()?;
            if flags & FLAG_STAMP_IS_LIFE == 0 {
                self.stamp()?;
            }
            self.skip_value(0, found)?;
            if flags & FLAG_GEN_MASK == FLAG_GEN_OTHER {
                self.stamp()?;
            }
            if flags & FLAG_GEN_MASK != 0 {
                for _ in 0..self.len()? {
                    self.obs_key()?;
                    self.total()?;
                }
            }
        }
        for _ in 0..self.count(&mut found.cells)? {
            self.life()?;
            found.names += self.skip_path()?;
            self.wid()?;
            self.opt_stamp()?;
            self.stamp()?;
            let flags = self.u8()?;
            self.num_payload((flags >> SLOT_TOTAL_TYPE_SHIFT) & 3)?;
            if flags & SLOT_ABSORBED != 0 {
                for _ in 0..self.len()? {
                    self.life()?;
                    self.stamp()?;
                    self.total()?;
                }
            }
            for at in [SLOT_WIDE, SLOT_DECIMAL] {
                if flags & at != 0 {
                    self.stamp()?;
                }
            }
        }
        Ok(())
    }

    /// Step over a value nested `depth` deep, no deeper than [`R::value_at`] goes.
    fn skip_value(&mut self, depth: usize, found: &mut Extent) -> Result<(), DecodeError> {
        let fixed = match self.u8()? {
            0 | 5 | 6 | 15 => 0,
            9 => 1,
            7 => 4,
            1 | 2 | 10 | 13 => 8,
            11 => 12,
            8 => 16,
            3 => return self.skip_str(),
            12 => {
                self.u8()?;
                return self.skip_str();
            }
            14 => {
                self.skip_str()?;
                return self.skip_str();
            }
            tag @ (4 | 16) => {
                if depth >= MAX_VALUE_DEPTH {
                    return Err(DecodeError::TooDeep);
                }
                found.documents += usize::from(tag == 16);
                found.arrays += usize::from(tag == 4);
                for _ in 0..self.count(&mut found.items)? {
                    if tag == 16 {
                        self.skip_str()?;
                    }
                    self.skip_value(depth + 1, found)?;
                }
                return Ok(());
            }
            t => return Err(DecodeError::BadTag(t)),
        };
        self.take(fixed).map(drop)
    }

    fn skip_field_ord(&mut self) -> Result<(), DecodeError> {
        match self.u8()? {
            0 => {}
            1 | 3 => {
                self.stamp()?;
                self.hlc()?;
            }
            2 => {
                self.stamp()?;
            }
            b => return Err(DecodeError::OrdBadFloor(b)),
        }
        for _ in 0..self.len()? {
            self.wid()?;
            self.cand()?;
        }
        let flags = self.u8()?;
        if flags & 1 != 0 {
            self.cand()?;
        }
        if flags & 2 != 0 {
            self.stamp()?;
        }
        Ok(())
    }
}
