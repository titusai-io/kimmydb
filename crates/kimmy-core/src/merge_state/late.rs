//! The cells of a merge state that a swap made late (ADR-272, decision 8, the `field` half).
//!
//! A write into a `field` physical that a replacing `$out` has since replaced is judged late by the same rule as a `document`
//! collection's: its stamp is above the stamp of the register event that superseded the physical. What is reported of it is not the
//! document but each lost cell: a register, a counter slot, an insert, a delete, or a record of a loss that Q7 had already made. A
//! cell's record keeps the value the cell had, cut as Q7 cuts a record's value, so that the record is a function of its key whichever
//! member makes it and from whichever form of the state (a write's own state, a stored row, a page's version) it reads the cell.

use std::collections::BTreeMap;

use super::loss_cut::{cut_fields, cut_value};
use super::state::MergeState;
use super::types::{LossAt, LossValue, MStamp, Path, Value};

/// One lost cell of a state: where it is in the document, the stamp of the write that made it, and the value the cell kept.
#[derive(Clone, Debug, PartialEq)]
pub struct LateCell {
    /// The field the cell is, or the whole document (an insert or a delete).
    pub at: LossAt,
    /// The write that made the cell.
    pub stamp: MStamp,
    /// What a record keeps of the cell, already cut to the cut; `None` for a delete, which keeps nothing.
    pub value: Option<LossValue>,
}

/// Whether the register of `path` in `life`, an explicit marker of a sub-document written at `stamp`, is a cell of its own. A marker
/// holds up the cells under it (`{ m: { a: 1 } }` writes `m` and `m.a`), and is then no cell: what the write lost is the cells. A marker
/// with no cell of the same write under it (`{ $set: { m: {} } }`) is the whole of what the write made: its cell is the empty document.
/// The same on every member, being a function of the state.
fn is_a_cell_of_its_own(state: &MergeState, life: &MStamp, path: &Path, stamp: &MStamp) -> bool {
    let regs_below =
        state.regs.iter().any(|((l, p), reg)| l == life && reg.stamp == *stamp && p.is_below(path));
    let slots_below = state
        .slots
        .iter()
        .any(|((l, p, _, _), slot)| l == life && slot.stamp == *stamp && p.is_below(path));
    !regs_below && !slots_below
}

/// The cells of `state` that were written after `after` (the stamp of the register event that superseded the physical), in the order of
/// their keys: its registers, its counter slots, the whole-document write of each insert and each delete, and, unless `only` is set, the
/// records of losses the state holds (a record names a write whose cell the state no longer holds).
///
/// `only` restricts the answer to the cells one write made: an entry's own write, whose state is the writer's whole state after the
/// write. With `None` every late cell is an answer (a stored row, or a page's version, which is judged cell by cell).
///
/// A cell's value is the one a record of it keeps, cut to `cut` bytes as Q7 cuts: a register's value through [`cut_value`], an insert's
/// field order through [`cut_fields`], a slot's total never. So a register or an insert read from a state is equal, byte for byte, to
/// the record a Q7 join makes of the same cell lost, and a record the state holds is the value it holds already (cut by the same cut:
/// a record that comes in over the cut is refused, never cut again).
pub fn late_cells(
    state: &MergeState,
    after: &MStamp,
    only: Option<&MStamp>,
    cut: usize,
) -> Vec<LateCell> {
    let want = |stamp: &MStamp| stamp > after && only.is_none_or(|only| only == stamp);
    let mut out: BTreeMap<(LossAt, MStamp), Option<LossValue>> = BTreeMap::new();
    for ((life, path), reg) in &state.regs {
        let lost = match reg.value {
            Value::ImplicitMap => false,
            Value::Map => is_a_cell_of_its_own(state, life, path, &reg.stamp),
            _ => true,
        };
        if want(&reg.stamp) && lost {
            out.entry((LossAt::Field(path.clone()), reg.stamp))
                .or_insert_with(|| Some(cut_value(&reg.value, cut)));
        }
    }
    for ((_, path, _, _), slot) in &state.slots {
        if want(&slot.stamp) {
            out.entry((LossAt::Field(path.clone()), slot.stamp))
                .or_insert_with(|| Some(LossValue::Total(slot.total)));
        }
    }
    // an insert is also a write of the whole document (Q7's `insertLost` names it at the document level, with the field list): a
    // life's stamp is the insert's stamp
    for (stamp, life) in &state.lives {
        if want(stamp) {
            out.entry((LossAt::Document, *stamp))
                .or_insert_with(|| Some(cut_fields(&life.order, cut)));
        }
    }
    for stamp in state.deletes.keys() {
        if want(stamp) {
            out.entry((LossAt::Document, *stamp)).or_insert(None);
        }
    }
    if only.is_none() {
        for (key, value) in &state.losses {
            if want(&key.stamp) {
                out.entry((key.at.clone(), key.stamp)).or_insert_with(|| Some(value.clone()));
            }
        }
    }
    out.into_iter().map(|((at, stamp), value)| LateCell { at, stamp, value }).collect()
}
