//! The cells of a merge state that a swap made late (ADR-272, decision 8, the `field` half).
//!
//! A write into a `field` physical that a replacing `$out` has since replaced is judged late by the same rule as a `document`
//! collection's: its stamp is above the stamp of the register event that superseded the physical. What is reported of it is not the
//! document but each lost cell: a register, a counter slot, an insert, a delete, or a record of a loss that Q7 had already made. A
//! cell's record keeps the value the cell had, cut as Q7 cuts a record's value, so that the record is a function of its key whichever
//! member makes it and from whichever form of the state (a write's own state, a stored row, a page's version) it reads the cell.

use std::collections::{BTreeMap, BTreeSet};

use super::loss_cut::{cut_fields, cut_value};
use super::state::MergeState;
use super::types::{LossAt, LossValue, MStamp, Path, Value};
use crate::hlc::Stamp;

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

/// Whether the register of `path` in `life`, an explicit marker of a sub-document written at `stamp`, is a cell of its own. A marker holds
/// up what the state holds under it (`{ m: { a: 1 } }` writes `m` and `m.a`), and is then no cell: what the write lost is the cells
/// under it. A marker with no register and no counter slot under it **at or above its own stamp** is the empty document some write set
/// (`{ $set: { m: {} } }`). What lies under it below its stamp is of an earlier write (the tombstones and counters of a map the write
/// replaced) or of a concurrent lower one, and says nothing of what this write set. A later write that sets or unsets `m.a` leaves a
/// register above the stamp, so a marker whose cells a later write overwrote is not mistaken for an empty document the write never set.
/// The same on every member, being a function of the state.
fn is_a_cell_of_its_own(state: &MergeState, life: &MStamp, path: &Path, stamp: &MStamp) -> bool {
    let regs_below =
        state.regs.iter().any(|((l, p), reg)| l == life && reg.stamp >= *stamp && p.is_below(path));
    let slots_below = state
        .slots
        .iter()
        .any(|((l, p, _, _), slot)| l == life && slot.stamp >= *stamp && p.is_below(path));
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
    // What an expiry ended was lost to that, and is reported as its delete.
    let asleep = state.asleep();
    let mut out: BTreeMap<(LossAt, MStamp), Option<LossValue>> = BTreeMap::new();
    for ((life, path), reg) in &state.regs {
        // `_id` is no cell: every event names the document by its key
        if path.names().eq(["_id"]) || asleep.contains(life) {
            continue;
        }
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
    for ((life, path, _, _), slot) in &state.slots {
        if want(&slot.stamp) && !asleep.contains(life) {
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

/// The cells a document's window of `cap` keeps, of the cells of its lost writes that reached a member (ADR-272, decision 8, `K` of
/// each kind): **one cell of each lost write before a second cell of any**, the newest writes first.
///
/// A cell's place in its write is its index among the cells of that write the member holds, the whole document (an insert or a delete)
/// first and then the fields by name (not `LossAt`'s own order, which puts the whole document at the name `_`, after a field that
/// starts with a capital or a digit). The kept cells are the `cap` of least place, and among those of one place the newest write's first.
///
/// Every member applies it to the cells that reached it and to nothing else, with no leader, and they end with the same cells: more
/// cells can only push a cell to a later place, never an earlier one, so a cell that `cap` others are ahead of stays out of every larger
/// set (it is refused again if it comes back, and needs no tombstone), and `window_keeps(window_keeps(a) + b)` is
/// `window_keeps(a + b)`. The cells are distinct: a cell given twice is one.
pub fn window_keeps(
    cells: impl IntoIterator<Item = (Stamp, LossAt)>,
    cap: usize,
) -> BTreeSet<(Stamp, LossAt)> {
    let mut writes: BTreeMap<Stamp, Vec<LossAt>> = BTreeMap::new();
    for (stamp, at) in cells.into_iter().collect::<BTreeSet<_>>() {
        writes.entry(stamp).or_default().push(at);
    }
    let mut ranked: Vec<(usize, std::cmp::Reverse<Stamp>, LossAt)> = Vec::new();
    for (stamp, mut ats) in writes {
        // the whole document first, then the fields by name
        ats.sort_by(|a, b| {
            (matches!(a, LossAt::Field(_)), a).cmp(&(matches!(b, LossAt::Field(_)), b))
        });
        ranked.extend(
            ats.into_iter().enumerate().map(|(place, at)| (place, std::cmp::Reverse(stamp), at)),
        );
    }
    ranked.sort();
    ranked.into_iter().take(cap).map(|(_, std::cmp::Reverse(stamp), at)| (stamp, at)).collect()
}
