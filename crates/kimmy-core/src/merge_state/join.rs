//! The join of two merge states (the model's `join`).

use std::borrow::Cow;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use super::counter::Num;
use super::expiry::{Expired, join_with_expiries};
use super::loss_cut::{cap_losses, cut_fields, cut_value, within_cut};
use super::ord::ord_join;
use super::spent::dropped_by_a_side;
use super::state::{LifeKind, MergeState, Reg, Slot, Vv, cov, sub_ret};
use super::types::{
    LossKey, LossKind, LossValue, MAX_LOSS_CAP, MAX_LOSS_CUT, MIN_LOSS_CAP, MIN_LOSS_CUT, MStamp,
    Path, Value, WriterId,
};
use crate::hlc::Hlc;

/// A refused integer bound: it must not be negative.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("merge state: the integer bound {0} is negative")]
pub struct InvalidIntBound(pub i64);

/// Refused limits of the loss records of a document: `K` must be in `[MIN_LOSS_CAP, MAX_LOSS_CAP]` and the cut in
/// `[MIN_LOSS_CUT, MAX_LOSS_CUT]`.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error(
    "merge state: loss limits (records {cap}, cut {cut} bytes) are outside {MIN_LOSS_CAP}..={MAX_LOSS_CAP} records and {MIN_LOSS_CUT}..={MAX_LOSS_CUT} bytes"
)]
pub struct InvalidLossLimits {
    pub cap: usize,
    pub cut: usize,
}

/// Parameters of the join and of the read side.
///
/// The fields are private so that the set of fields never depends on a build
/// configuration: build one with [`JoinOptions::new`] or [`Default`], and change the
/// retention through the public field. The mutation switches (horizon-first,
/// supersession, reported cells, `$setOnInsert` suppression, the v3 generation rule, the
/// two read and creation rules of the B1 and M1 fixes, the rule of the counter cell's fold (only the
/// counted slots), write normalisation, the six nested
/// mutants: the type rule's recency, a marker that hides, `typeClash`, `arrayClash`, the
/// sub-document diff and the refusal below a scalar, and the nine mutants of the order state:
/// the floor, the earliest candidate, `last`, the order itself, the survivor clamp, the level
/// floor, the update bit, the reset of a replace and the position inside a write, and the six of the
/// writer's feed: no ancestor candidates, no hybrid floor, a no-op unset that stands, the update bit
/// unpacked, no first recorded, a replace without reset, a reorder that is a no-op) can be
/// changed only in a test or `merge-mutants` build, through the `set_*` methods that exist
/// there: they let the harness reproduce the model's mutants. The production code path is
/// the same code with the switches at their correct values.
#[derive(Clone, Debug)]
pub struct JoinOptions {
    /// `R`: how far behind the newest known HLC (in wall milliseconds) deletes,
    /// dead lives and loss records are kept.
    pub retention: u64,
    /// `BOUND` (Q11): an integer total saturates to `[-bound - 1, bound]`. Never negative.
    int_bound: i64,
    /// `K`: a document keeps at most this many loss records, the greatest by rank (the cap). Per collection, fixed at
    /// its creation. [`JoinOptions::default`] is the widest the codecs allow; a collection's options carry its own.
    loss_cap: usize,
    /// The cut: the most bytes of its compact encoding that a record's value keeps (see [`super::loss_cut`]).
    loss_cut: usize,
    /// Whether a writer drops the spent lives of its state and a join follows it (ADR-321, [`super::spent`]).
    spent_lives: bool,
    /// Spent lives mutant: a dead life goes though the state holds no delete that kills it.
    #[cfg(any(test, feature = "merge-mutants"))]
    spent_without_delete: bool,
    /// Spent lives mutant: a dead life goes before the document is made again.
    #[cfg(any(test, feature = "merge-mutants"))]
    spent_without_remake: bool,
    /// Spent lives mutant: a join drops a life that the side without it has not seen.
    #[cfg(any(test, feature = "merge-mutants"))]
    spent_follow_unseen: bool,
    /// V3M1: filter by the JOINED horizon before the union.
    #[cfg(any(test, feature = "merge-mutants"))]
    horizon_first: bool,
    /// Q2: concurrent first inserts, the newest whole document wins.
    #[cfg(any(test, feature = "merge-mutants"))]
    supersede: bool,
    /// V6M1: writes into a superseded first insert are reported.
    #[cfg(any(test, feature = "merge-mutants"))]
    cells_reported: bool,
    /// V6m2/V7m1: `$setOnInsert` creation cells of an upsert are dropped from
    /// the read side while an explicit insert is alive.
    #[cfg(any(test, feature = "merge-mutants"))]
    suppress_soi: bool,
    /// V3M3: the v3 generation rule (the newest non-numeric base counts, even
    /// when it lost). Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    v3_generation: bool,
    /// B1 mutant: the read side ignores the slot stamp against its absorbed stamp, so a
    /// counter whose increments net to 0 is absent again. Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    value_ignores_slot_stamp: bool,
    /// M1 mutant: an upsert creation with a non-numeric value starts no
    /// generation (the model before the fix). Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    creation_without_generation: bool,
    /// Counter cell mutant (review item M2): a base write folds into the absorbed pairs only the
    /// slots it counts (the winning base's generation and newer), not every slot of the path the
    /// writer holds in an alive life. Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    fold_counted_only: bool,
    /// Counter cell mutant (review m5): a base write folds only the slots of the life it writes in
    /// (the newest alive life), not those of the other alive lives of the path. Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    fold_life_only: bool,
    /// Counter cell mutant (the absorbed pair's keying): a base write files its absorbed pair under
    /// the life of the slot it names, not under the life the write is made in (the old rule). Off in
    /// the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    absorb_by_slot_life: bool,
    /// Counter cell mutant (the absorbed pair's layout): a join keeps ONE pair per slot, the highest
    /// stamp, picked before the alive filter, so a dominated pair of a surviving life is lost with the
    /// winner's life. Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    single_pair: bool,
    /// Counter cell mutant (review m5): a write of a map marker (`$set a {..}` over a counter at
    /// `a`) folds no slot of the path; the other base writes do. Off in the design.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_fold_marker: bool,
    /// The model's `NORMALIZE_WRITES`: a writer normalises its own state through
    /// a join with the empty state after each write (off only to reproduce the
    /// un-normalised states of `model5.Member`).
    #[cfg(any(test, feature = "merge-mutants"))]
    normalize_writes: bool,
    /// Nested mutant: a scalar register hides every child, even a newer one.
    #[cfg(any(test, feature = "merge-mutants"))]
    type_ignores_recency: bool,
    /// Nested mutant: a map marker hides its children.
    #[cfg(any(test, feature = "merge-mutants"))]
    marker_hides: bool,
    /// Nested mutant: the join reports no `typeClash`.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_type_clash: bool,
    /// Nested mutant: two concurrent arrays are reported as a plain `clash`.
    #[cfg(any(test, feature = "merge-mutants"))]
    array_clash_as_clash: bool,
    /// Nested mutant: a sub-document write rewrites every leaf, changed or not.
    #[cfg(any(test, feature = "merge-mutants"))]
    rewrite_unchanged: bool,
    /// Nested mutant: a write below a scalar or an array is accepted.
    #[cfg(any(test, feature = "merge-mutants"))]
    write_below_scalar: bool,
    /// Nested mutant: an `$unset` (or the removal of a field by a replace or a `$set` of a
    /// sub-document) unsets the direct children of a map only, leaving the deeper cells set.
    #[cfg(any(test, feature = "merge-mutants"))]
    unset_shallow: bool,
    /// Nested mutant: a leaf write under an absent map writes no implicit marker there (the model's
    /// `NO_IMPLICIT_MARKER`): an emptied map vanishes, and the join has no marker to rank.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_implicit_marker: bool,
    /// The read side adds a cell's slots in the order of their stamps instead of the canonical
    /// order (writer `(node, epoch)`, then life and generation): a `Decimal128` total then
    /// depends on whose write was the later.
    #[cfg(any(test, feature = "merge-mutants"))]
    sum_in_stamp_order: bool,
    /// An integer cell that crosses the integer bound wraps instead of saturating.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_saturation: bool,
    /// A `Decimal128` cell that overflows from finite parts becomes an infinity instead of
    /// saturating at the largest finite value of its sign.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_decimal_saturation: bool,
    /// An `Int32` cell that outgrows the `i32` range saturates instead of becoming an `Int64`.
    #[cfg(any(test, feature = "merge-mutants"))]
    int32_saturates: bool,
    /// A local `$inc` by a 65th contributor is accepted.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_contributor_cap: bool,
    /// A local write by a 257th writer is accepted.
    #[cfg(any(test, feature = "merge-mutants"))]
    no_writer_cap: bool,
    /// R1 mutant: an `Int64` base that fits an `i32` counts as an `Int32` in the type of a counter:
    /// the base's own label does not count.
    #[cfg(any(test, feature = "merge-mutants"))]
    counter_ignores_base: bool,
    /// R1 mutant: the type of what a slot gained keeps the width of the operands a base write
    /// absorbed (the slot's label is the join of every operand it ever took).
    #[cfg(any(test, feature = "merge-mutants"))]
    counter_label_survives_absorb: bool,
    /// R1 mutant: the type of a counter is read from the VALUE of each part (an `Int32` amount past
    /// the `i32` range counts as an `Int64`), not from its label: the sticky widening R1 replaced.
    #[cfg(any(test, feature = "merge-mutants"))]
    counter_kind_by_value: bool,
    /// Order mutant: the candidates of an order entry are not voided by its floor.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_keep_all: bool,
    /// Order mutant: a path takes the LATEST valid candidate as its position, not the earliest.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_latest: bool,
    /// Order mutant: the latest write to a path (`last`) is not a candidate.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_last: bool,
    /// Order mutant: the ordered document ignores the order state (fields by path).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_by_name: bool,
    /// Order mutant: no survivor clamp (content that survives an unset keeps its own position).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_survivor_clamp: bool,
    /// Order mutant: no level floor (a document-valued write does not order the fields it never
    /// saw after its own).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_level_floor: bool,
    /// Order mutant: the update bit of a `u` floor is ignored (survivors are not placed after
    /// every field the unsetting write wrote).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_ignores_bit: bool,
    /// Order mutant (feed): a replace does not raise the floor, so the old candidates stay.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_reset: bool,
    /// Order mutant (feed): the position inside a write is ignored (every field has position 0).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_pos: bool,
    /// Order mutant (writer): a write below a map is not a write to the map (the ancestors of a
    /// written path get no candidate).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_ancestor: bool,
    /// Order mutant (writer): the hybrid floor is off: the floor of a no-op `$unset` inside an
    /// update that another change already stamps is dropped.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_hybrid: bool,
    /// Order mutant (writer): a no-op `$unset` is a write in its own right (it mints a stamp and
    /// raises a floor, standalone or not).
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_noop_unset_stands: bool,
    /// Order mutant (writer): the update bit is never set in the floor an unset leaves.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_bit_unpacked: bool,
    /// Order mutant (writer): the first write of a writer to a path is not recorded.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_no_first: bool,
    /// Order mutant (writer): a replace names its fields as plain writes, not resets.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_replace_without_reset: bool,
    /// Order mutant (writer), and the stage-A rule: a write that changes the ORDER of the fields
    /// and no value (a `$set` of a sub-document, or a replace, in another field order) is a no-op,
    /// as in a model that has no field order. The differentials against that model set it.
    #[cfg(any(test, feature = "merge-mutants"))]
    ord_reorder_is_noop: bool,
}

impl Default for JoinOptions {
    fn default() -> Self {
        Self {
            // The model's default (10^9), far beyond any test horizon.
            retention: 1_000_000_000,
            int_bound: i64::MAX,
            loss_cap: MAX_LOSS_CAP,
            loss_cut: MAX_LOSS_CUT,
            spent_lives: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            spent_without_delete: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            spent_without_remake: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            spent_follow_unseen: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            horizon_first: true,
            #[cfg(any(test, feature = "merge-mutants"))]
            supersede: true,
            #[cfg(any(test, feature = "merge-mutants"))]
            cells_reported: true,
            #[cfg(any(test, feature = "merge-mutants"))]
            suppress_soi: true,
            #[cfg(any(test, feature = "merge-mutants"))]
            v3_generation: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            value_ignores_slot_stamp: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            creation_without_generation: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            fold_counted_only: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            fold_life_only: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            absorb_by_slot_life: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            single_pair: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_fold_marker: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            normalize_writes: true,
            #[cfg(any(test, feature = "merge-mutants"))]
            type_ignores_recency: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            marker_hides: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_type_clash: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            array_clash_as_clash: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            rewrite_unchanged: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            write_below_scalar: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            unset_shallow: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_implicit_marker: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            sum_in_stamp_order: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_saturation: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_decimal_saturation: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            int32_saturates: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_contributor_cap: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            no_writer_cap: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            counter_ignores_base: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            counter_label_survives_absorb: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            counter_kind_by_value: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_keep_all: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_latest: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_last: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_by_name: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_survivor_clamp: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_level_floor: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_ignores_bit: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_reset: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_pos: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_ancestor: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_hybrid: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_noop_unset_stands: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_bit_unpacked: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_no_first: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_replace_without_reset: false,
            #[cfg(any(test, feature = "merge-mutants"))]
            ord_reorder_is_noop: false,
        }
    }
}

/// One accessor per mutation switch: the field in a test or `merge-mutants` build, the
/// correct value otherwise.
macro_rules! switch {
    ($name:ident, $setter:ident, $correct:expr) => {
        #[cfg(any(test, feature = "merge-mutants"))]
        pub(super) fn $name(&self) -> bool {
            self.$name
        }
        #[cfg(not(any(test, feature = "merge-mutants")))]
        #[allow(dead_code)]
        pub(super) fn $name(&self) -> bool {
            $correct
        }
        #[cfg(any(test, feature = "merge-mutants"))]
        pub fn $setter(&mut self, on: bool) {
            self.$name = on;
        }
    };
}

impl JoinOptions {
    /// Options with the given retention and integer bound. The bound must not be negative.
    pub fn new(retention: u64, int_bound: i64) -> Result<Self, InvalidIntBound> {
        let mut o = Self { retention, ..Self::default() };
        o.set_int_bound(int_bound)?;
        Ok(o)
    }

    /// These options with the join retention `R` set to `retention` (wall milliseconds): how far behind the
    /// newest known HLC deletes, dead lives and loss records are kept. Everything else is as it was.
    #[must_use]
    pub fn with_retention(self, retention: u64) -> Self {
        Self { retention, ..self }
    }

    /// These options with the loss limits of a collection: `K` records per document, each value cut to `cut` bytes.
    /// Refused outside the bounds (`4..=64` records, `64..=4096` bytes).
    pub fn with_loss_limits(self, cap: usize, cut: usize) -> Result<Self, InvalidLossLimits> {
        if !(MIN_LOSS_CAP..=MAX_LOSS_CAP).contains(&cap)
            || !(MIN_LOSS_CUT..=MAX_LOSS_CUT).contains(&cut)
        {
            return Err(InvalidLossLimits { cap, cut });
        }
        Ok(Self { loss_cap: cap, loss_cut: cut, ..self })
    }

    /// The same without the bounds, for the tests that need a cap of one or a cut of a few bytes. Not in a release build.
    #[cfg(any(test, feature = "merge-mutants"))]
    #[must_use]
    pub fn with_loss_limits_unchecked(self, cap: usize, cut: usize) -> Self {
        Self { loss_cap: cap, loss_cut: cut, ..self }
    }

    /// These options with the spent lives dropped, or kept (ADR-321). Kept is the default, and what every release
    /// before 0.76.0 does.
    #[must_use]
    pub fn with_spent_lives_dropped(self, spent_lives: bool) -> Self {
        Self { spent_lives, ..self }
    }

    /// Whether spent lives are dropped.
    pub fn drops_spent_lives(&self) -> bool {
        self.spent_lives
    }

    /// `K`, the most loss records a document keeps.
    pub fn loss_cap(&self) -> usize {
        self.loss_cap
    }

    /// The most bytes of compact encoding a record's value keeps.
    pub fn loss_cut(&self) -> usize {
        self.loss_cut
    }

    /// The integer bound: totals saturate to `[-bound - 1, bound]`.
    pub fn int_bound(&self) -> i64 {
        self.int_bound
    }

    /// Change the integer bound; a negative one is refused and nothing changes.
    pub fn set_int_bound(&mut self, bound: i64) -> Result<(), InvalidIntBound> {
        if bound < 0 {
            return Err(InvalidIntBound(bound));
        }
        self.int_bound = bound;
        Ok(())
    }

    switch!(horizon_first, set_horizon_first, true);
    switch!(supersede, set_supersede, true);
    switch!(cells_reported, set_cells_reported, true);
    switch!(suppress_soi, set_suppress_soi, true);
    switch!(v3_generation, set_v3_generation, false);
    switch!(value_ignores_slot_stamp, set_value_ignores_slot_stamp, false);
    switch!(creation_without_generation, set_creation_without_generation, false);
    switch!(fold_counted_only, set_fold_counted_only, false);
    switch!(fold_life_only, set_fold_life_only, false);
    switch!(absorb_by_slot_life, set_absorb_by_slot_life, false);
    switch!(single_pair, set_single_pair, false);
    switch!(no_fold_marker, set_no_fold_marker, false);
    switch!(normalize_writes, set_normalize_writes, true);
    switch!(type_ignores_recency, set_type_ignores_recency, false);
    switch!(marker_hides, set_marker_hides, false);
    switch!(no_type_clash, set_no_type_clash, false);
    switch!(array_clash_as_clash, set_array_clash_as_clash, false);
    switch!(rewrite_unchanged, set_rewrite_unchanged, false);
    switch!(write_below_scalar, set_write_below_scalar, false);
    switch!(unset_shallow, set_unset_shallow, false);
    switch!(no_implicit_marker, set_no_implicit_marker, false);
    switch!(sum_in_stamp_order, set_sum_in_stamp_order, false);
    switch!(no_saturation, set_no_saturation, false);
    switch!(no_decimal_saturation, set_no_decimal_saturation, false);
    switch!(int32_saturates, set_int32_saturates, false);
    switch!(no_contributor_cap, set_no_contributor_cap, false);
    switch!(no_writer_cap, set_no_writer_cap, false);
    switch!(counter_ignores_base, set_counter_ignores_base, false);
    switch!(counter_label_survives_absorb, set_counter_label_survives_absorb, false);
    switch!(counter_kind_by_value, set_counter_kind_by_value, false);
    switch!(ord_keep_all, set_ord_keep_all, false);
    switch!(ord_latest, set_ord_latest, false);
    switch!(ord_no_last, set_ord_no_last, false);
    switch!(ord_by_name, set_ord_by_name, false);
    switch!(ord_no_survivor_clamp, set_ord_no_survivor_clamp, false);
    switch!(ord_no_level_floor, set_ord_no_level_floor, false);
    switch!(ord_ignores_bit, set_ord_ignores_bit, false);
    switch!(ord_no_reset, set_ord_no_reset, false);
    switch!(ord_no_pos, set_ord_no_pos, false);
    switch!(ord_no_ancestor, set_ord_no_ancestor, false);
    switch!(ord_no_hybrid, set_ord_no_hybrid, false);
    switch!(ord_noop_unset_stands, set_ord_noop_unset_stands, false);
    switch!(ord_bit_unpacked, set_ord_bit_unpacked, false);
    switch!(ord_no_first, set_ord_no_first, false);
    switch!(ord_replace_without_reset, set_ord_replace_without_reset, false);
    switch!(ord_reorder_is_noop, set_ord_reorder_is_noop, false);
    switch!(spent_without_delete, set_spent_without_delete, false);
    switch!(spent_without_remake, set_spent_without_remake, false);
    switch!(spent_follow_unseen, set_spent_follow_unseen, false);
}

/// The model's `_prefilter` of one state, in place: drop deletes and dead lives older than `h`.
fn prefilter(st: &mut MergeState, h: Hlc) {
    st.deletes.retain(|d, _| d.hlc >= h);
    let gone: Vec<MStamp> = st.dead.iter().filter(|l| l.hlc < h).copied().collect();
    for l in gone {
        st.dead.remove(&l);
        st.lives.remove(&l);
    }
}

/// Is a life alive? Cells come in runs of one life (the maps are ordered by life first), so the
/// answer for the last life asked is kept.
struct Alive<'a> {
    set: &'a BTreeSet<MStamp>,
    last: Cell<Option<(MStamp, bool)>>,
}

impl<'a> Alive<'a> {
    fn new(set: &'a BTreeSet<MStamp>) -> Self {
        Self { set, last: Cell::new(None) }
    }

    fn has(&self, l: &MStamp) -> bool {
        if let Some((m, yes)) = self.last.get()
            && m == *l
        {
            return yes;
        }
        let yes = self.set.contains(l);
        self.last.set(Some((*l, yes)));
        yes
    }
}

/// The cells of one side of a join as the loss detection reads them: the registers, the counter
/// slots and the version vector, as they were before the join.
struct Side<'a> {
    regs: &'a BTreeMap<(MStamp, Path), Reg>,
    slots: &'a BTreeMap<(MStamp, Path, WriterId, Option<MStamp>), Slot>,
    vv: &'a Vv,
}

/// The delta (a): a marker cell whose own write also left a cell below it in the same life is not
/// reported beside that cell (the child carries the loss, with its value); a marker that is the
/// only head of its write (`a = {}`) is. A child is a register with a value that is not a marker
/// (an unset counts) or a counter slot, of the marker's own stamp, on either side. The registers of
/// a life are ordered by `(life, path)`, so the paths below one are a single run.
fn marker_with_child(sides: &[&Side<'_>; 2], k: &(MStamp, Path), r: &Reg) -> bool {
    if !r.value.is_marker() {
        return false;
    }
    sides.iter().any(|side| {
        side.regs
            .range((k.0, k.1.clone())..)
            .skip_while(|((_, q), _)| *q == k.1)
            .take_while(|((l, q), _)| *l == k.0 && q.is_below(&k.1))
            .any(|(_, c)| c.stamp == r.stamp && !c.value.is_marker())
            || side
                .slots
                .range((k.0, k.1.clone(), WriterId::from_bytes([0; WriterId::LEN]), None)..)
                .take_while(|((l, q, _, _), _)| *l == k.0 && (*q == k.1 || q.is_below(&k.1)))
                .any(|((_, q, _, _), v)| *q != k.1 && v.stamp == r.stamp)
    })
}

/// A cell below a path, for the `typeClash` search: the value or total it would report.
enum Held<'a> {
    Value(&'a Value),
    Total(Num),
}

/// Join `t` into `s`. Returns the new state and the keys of the loss records
/// that are new relative to `s` (the model's `fresh`).
///
/// V3M1: the horizon of the JOINED version vectors is applied to both sides
/// BEFORE the union and before aliveness.
pub fn join(s: &MergeState, t: &MergeState, o: &JoinOptions) -> (MergeState, BTreeSet<LossKey>) {
    join_into(s.clone(), t, o)
}

/// What the cap and the cut did to the loss records of one join: records that came in and were refused by the cap
/// (`K` greater ones are held), records the state already held that a newer one displaced (`evicted`), and records
/// that came in with a value over the cut (`oversize`, refused, never cut again).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LossCounts {
    pub refused: usize,
    pub evicted: usize,
    pub oversize: usize,
}

/// [`join()`], and what the cap and the cut did to the records.
pub fn join_counted(
    s: &MergeState,
    t: &MergeState,
    o: &JoinOptions,
) -> (MergeState, BTreeSet<LossKey>, LossCounts) {
    join_into_counted(s.clone(), Cow::Borrowed(t), o)
}

/// [`join()`] with the first state handed over: the result is built in it, so a caller that does
/// not need the old state (a writer normalising its own state against the empty one) pays no
/// copy of it.
///
/// The loss detection reads the cells of both sides as they were before the join, so the cells
/// and the version vector of `out` are changed last; what it reads of `out` before that is the
/// lives, the dead lives and the deletes, which are joined first.
pub(super) fn join_into(
    out: MergeState,
    t: &MergeState,
    o: &JoinOptions,
) -> (MergeState, BTreeSet<LossKey>) {
    let (out, fresh, _) = join_into_counted(out, Cow::Borrowed(t), o);
    (out, fresh)
}

/// The entries of a map, to keep or to copy.
fn entries<K: Clone, V: Clone>(
    m: Cow<'_, BTreeMap<K, V>>,
    mut each: impl FnMut(Cow<'_, K>, Cow<'_, V>),
) {
    match m {
        Cow::Borrowed(m) => m.iter().for_each(|(k, v)| each(Cow::Borrowed(k), Cow::Borrowed(v))),
        Cow::Owned(m) => m.into_iter().for_each(|(k, v)| each(Cow::Owned(k), Cow::Owned(v))),
    }
}

/// [`join_into`] with what the cap and the cut did. What is owned of `t` is moved: a member that
/// takes in a document it does not have, or one with new fields, holds them once.
pub(super) fn join_into_counted(
    out: MergeState,
    t: Cow<'_, MergeState>,
    o: &JoinOptions,
) -> (MergeState, BTreeSet<LossKey>, LossCounts) {
    if out.has_expiry() || t.has_expiry() {
        return join_with_expiries(out, t, o);
    }
    join_writes(out, t, o, &Expired::default())
}

/// The join of two states without expiries (ADR-335). The caller has taken them out, and `expired` says what they were.
pub(super) fn join_writes(
    mut out: MergeState,
    t: Cow<'_, MergeState>,
    o: &JoinOptions,
    expired: &Expired,
) -> (MergeState, BTreeSet<LossKey>, LossCounts) {
    let taken = t;
    let t = &*taken;
    let ret = o.retention;
    let h0 = sub_ret(out.max_vv().max(t.max_vv()), ret);
    let hf = o.horizon_first();
    if hf {
        prefilter(&mut out, h0);
    }
    // `t` as prefiltered: a dead life older than the horizon is gone from its lives and its dead
    // set, and the deletes older than it from its deletes. Nothing else of it is filtered.
    let t_gone = |l: &MStamp| hf && l.hlc < h0 && t.dead.contains(l);
    let t_kept = |h: Hlc| !hf || h >= h0;
    let spent = if o.drops_spent_lives() {
        dropped_by_a_side(&out, t, o, &expired.expiries)
    } else {
        Vec::new()
    };

    // Union. `ok` is evaluated against the dead set of the moment, as in the model.
    for (l, v) in &t.lives {
        if !t_gone(l) && !out.dead.contains(l) {
            out.lives.entry(*l).or_insert_with(|| v.clone());
        }
    }
    out.dead.extend(t.dead.iter().filter(|l| t_kept(l.hlc)).copied());
    for (d, vv) in &t.deletes {
        if t_kept(d.hlc) {
            out.deletes.entry(*d).or_insert_with(|| vv.clone());
        }
    }

    let mut new: BTreeMap<LossKey, LossValue> = BTreeMap::new();
    let key =
        |kind: LossKind, path: &Path, stamp: MStamp| LossKey::field(kind, path.clone(), stamp);

    // Q2: concurrent FIRST inserts of one _id (explicit inserts whose creator had
    // seen no delete): the newest whole document wins, the others are superseded
    // and reported. Re-inserts after a delete and upserts still merge.
    let first: Vec<MStamp> = out
        .lives
        .iter()
        .filter(|(_, v)| v.kind == LifeKind::Insert && v.seen.is_empty())
        .map(|(l, _)| *l)
        .collect();
    let newest_first = first.iter().max().copied();
    let superseded: BTreeSet<MStamp> =
        first.iter().copied().filter(|l| Some(*l) != newest_first).collect();
    let reported: BTreeSet<MStamp>;
    if o.supersede() {
        out.dead.extend(superseded.iter().copied());
        // V6m1: a first insert that a delete already killed is dead, not lost to a newer insert.
        let killed: BTreeSet<MStamp> = superseded
            .iter()
            .copied()
            .filter(|l| {
                out.deletes
                    .keys()
                    .any(|d| !out.lives[l].seen.contains(d) && d.hlc >= sub_ret(l.hlc, ret))
            })
            .collect();
        reported = superseded.difference(&killed).copied().collect();
        for l in &reported {
            new.insert(
                LossKey::document(LossKind::InsertLost, *l),
                LossValue::Fields(out.lives[l].order.clone()),
            );
        }
    } else {
        reported = BTreeSet::new();
    }
    let al = out.alive_set(ret);
    let not_alive: Vec<MStamp> = out.lives.keys().filter(|l| !al.contains(l)).copied().collect();
    out.dead.extend(not_alive);
    let alive = Alive::new(&al);

    {
        // A cell of a life that is asleep hides nothing: it is no competitor of any other.
        let awake: Cow<'_, BTreeSet<MStamp>> = match expired.asleep.is_empty() {
            true => Cow::Borrowed(&al),
            false => Cow::Owned(al.difference(&expired.asleep).copied().collect()),
        };
        let al = &*awake;
        let awake = Alive::new(al);
        // The cells of both sides, before the join.
        let s = Side { regs: &out.regs, slots: &out.slots, vv: &out.vv };
        let t_side = Side { regs: &t.regs, slots: &t.slots, vv: &t.vv };
        // A creation cell that an alive explicit insert suppresses (V6m2) is not a competitor of the
        // insert's own cells: it takes part in no clash and no typeClash, and is reported by the
        // insertLost below (the delta (c)). THE predicate of the read side, the one place it is decided,
        // with its mutant switch.
        let insert_alive = std::cell::RefCell::new(None);
        let suppressed =
            |l: &MStamp, r: &Reg| out.suppressed(l, r, al, o, &mut insert_alive.borrow_mut());

        // (1) same-path register clashes: a register of s against a register of t,
        // concurrent by the version vectors. Two arrays are an `arrayClash`. Only a register
        // that the other side's version vector does not cover can clash, so only those are
        // grouped by path (each side in the order of its map, that is by life), and the
        // registers of s only where t has one.
        let mut by_path: BTreeMap<&Path, (Vec<&Reg>, Vec<&Reg>)> = BTreeMap::new();
        #[cfg(test)]
        super::work::bump(super::work::Counter::Visits, t_side.regs.len());
        for ((l, p), r) in t_side.regs {
            if awake.has(l) && !cov(s.vv, &r.stamp) && !suppressed(l, r) {
                by_path.entry(p).or_default().1.push(r);
            }
        }
        if !by_path.is_empty() {
            #[cfg(test)]
            super::work::bump(super::work::Counter::Visits, s.regs.len());
            for ((l, p), r) in s.regs {
                if awake.has(l)
                    && !cov(t_side.vv, &r.stamp)
                    && !suppressed(l, r)
                    && let Some(group) = by_path.get_mut(p)
                {
                    group.0.push(r);
                }
            }
        }
        for (p, (rs, rt)) in by_path {
            for a in &rs {
                for b in &rt {
                    if a.stamp != b.stamp {
                        let lo = if a.stamp < b.stamp { a } else { b };
                        // an implicit marker carries no user value: never a reported loser
                        // (model6.py line 659)
                        if lo.value == Value::ImplicitMap {
                            continue;
                        }
                        // An explicit map that loses to a concurrent map IS a clash: its cell is gone after
                        // this join, so a later delete or supersession could otherwise leave its write with
                        // no record (the covered-entry skip never joins its entry again).
                        let arrays =
                            matches!((&a.value, &b.value), (Value::Array(_), Value::Array(_)));
                        let kind = if arrays && !o.array_clash_as_clash() {
                            LossKind::ArrayClash
                        } else {
                            LossKind::Clash
                        };
                        new.insert(key(kind, p, lo.stamp), LossValue::Value(lo.value.clone()));
                    }
                }
            }
        }

        // (1b) typeClash: a scalar or array register at p against a cell below p (a register
        // with a plain value, or a counter slot), concurrent by the version vectors. The loser
        // is the side the type rule hides: the older stamp (a newer register at p hides the cell
        // below; a newer cell below makes p a map, and the register at p loses). Any depth below
        // counts.
        if !o.no_type_clash() {
            for (a_st, b_st) in [(&s, &t_side), (&t_side, &s)] {
                // b's cells in path order, so that those below a path are one run; listed when
                // the first register of a asks for them.
                if b_st.regs.is_empty() && b_st.slots.is_empty() {
                    continue;
                }
                let mut cells: Option<Vec<(&Path, MStamp, Held)>> = None;
                for ((l, p), r) in a_st.regs {
                    if !awake.has(l)
                        || !r.value.is_plain()
                        || cov(b_st.vv, &r.stamp)
                        || suppressed(l, r)
                    {
                        continue;
                    }
                    let cells = cells.get_or_insert_with(|| {
                        let mut cells: Vec<(&Path, MStamp, Held)> = b_st
                            .regs
                            .iter()
                            .filter(|(k, r)| {
                                awake.has(&k.0) && r.value.is_plain() && !suppressed(&k.0, r)
                            })
                            .map(|(k, r)| (&k.1, r.stamp, Held::Value(&r.value)))
                            .chain(
                                b_st.slots
                                    .iter()
                                    .filter(|(k, _)| awake.has(&k.0))
                                    .map(|(k, v)| (&k.1, v.stamp, Held::Total(v.total))),
                            )
                            .collect();
                        cells.sort_by(|x, y| x.0.cmp(y.0));
                        cells
                    });
                    let start = cells.partition_point(|c| c.0 <= p);
                    for (q, qst, qv) in cells[start..].iter().take_while(|c| c.0.is_below(p)) {
                        if *qst != r.stamp && !cov(a_st.vv, qst) {
                            if r.stamp > *qst {
                                let v = match qv {
                                    Held::Value(v) => LossValue::Value((*v).clone()),
                                    Held::Total(n) => LossValue::Total(*n),
                                };
                                new.insert(key(LossKind::TypeClash, q, *qst), v);
                            } else {
                                new.insert(
                                    key(LossKind::TypeClash, p, r.stamp),
                                    LossValue::Value(r.value.clone()),
                                );
                            }
                        }
                    }
                }
            }
        }

        // (2) a cell in a dead life that no known delete saw.
        let seen_by_delete = |st: &MStamp| out.deletes.values().any(|vv| cov(vv, st));
        for src in [&s, &t_side] {
            for (k, r) in src.regs {
                if o.cells_reported() && reported.contains(&k.0) && r.stamp != k.0 {
                    // V6M1: a write made into the losing life.
                    if !marker_with_child(&[&s, &t_side], k, r) {
                        new.insert(
                            key(LossKind::InsertLost, &k.1, r.stamp),
                            LossValue::Value(r.value.clone()),
                        );
                    }
                } else if !alive.has(&k.0)
                    && !reported.contains(&k.0)
                    && !seen_by_delete(&r.stamp)
                    && !marker_with_child(&[&s, &t_side], k, r)
                {
                    new.insert(
                        key(LossKind::DeleteWon, &k.1, r.stamp),
                        LossValue::Value(r.value.clone()),
                    );
                }
            }
            for (k, v) in src.slots {
                if o.cells_reported() && reported.contains(&k.0) {
                    new.insert(key(LossKind::InsertLost, &k.1, v.stamp), LossValue::Total(v.total));
                } else if !alive.has(&k.0) && !reported.contains(&k.0) && !seen_by_delete(&v.stamp)
                {
                    new.insert(key(LossKind::DeleteWon, &k.1, v.stamp), LossValue::Total(v.total));
                }
            }
        }

        // V6m2: creation cells of an upsert life dropped for an alive explicit first insert: the cells
        // the predicate suppresses, each reported (at least once) as an insertLost.
        for src in [&s, &t_side] {
            for (k, r) in src.regs {
                if awake.has(&k.0) && suppressed(&k.0, r) {
                    new.insert(
                        key(LossKind::InsertLost, &k.1, r.stamp),
                        LossValue::Value(r.value.clone()),
                    );
                }
            }
        }
    }

    // From here on `t` is taken apart, a map at a time, each gone when it is done with.
    let (t_regs, t_slots, t_gens, t_ords, t_vv, t_losses) = match taken {
        Cow::Borrowed(t) => (
            Cow::Borrowed(&t.regs),
            Cow::Borrowed(&t.slots),
            Cow::Borrowed(&t.gens),
            Cow::Borrowed(&t.ords),
            Cow::Borrowed(&t.vv),
            Cow::Borrowed(&t.losses),
        ),
        Cow::Owned(t) => (
            Cow::Owned(t.regs),
            Cow::Owned(t.slots),
            Cow::Owned(t.gens),
            Cow::Owned(t.ords),
            Cow::Owned(t.vv),
            Cow::Owned(t.losses),
        ),
    };
    // The cells: the higher stamp wins. A cell of a life that is not alive is dropped, as the
    // model drops it after the union.
    entries(t_regs, |k, r| {
        if alive.has(&k.0) && out.regs.get(&*k).is_none_or(|x| r.stamp > x.stamp) {
            out.regs.insert(k.into_owned(), r.into_owned());
        }
    });
    // A slot: the higher stamp wins; its absorbed pairs join on their own, by writing life, the higher
    // stamp per life winning (the pairs of the slot that lost are kept). A pair of a life that is not
    // alive goes after the union, below, with the slot of a life that is not alive.
    entries(t_slots, |k, v| {
        if !alive.has(&k.0) {
            return;
        }
        match out.slots.get_mut(&*k) {
            None => {
                out.slots.insert(k.into_owned(), v.into_owned());
            }
            Some(x) => {
                let absorbed = Slot::join_pairs(&x.absorbed, &v.absorbed);
                // the stamps of the latest wide and decimal operands: the slot is one writer's
                // history, so the later of two states of it holds the later stamps, and the join
                // takes the later of each (the same answer for honest states, a join for any)
                let (wide_at, decimal_at) =
                    (x.wide_at.max(v.wide_at), x.decimal_at.max(v.decimal_at));
                if v.stamp > x.stamp {
                    *x = v.into_owned();
                }
                x.absorbed = absorbed;
                x.wide_at = wide_at;
                x.decimal_at = decimal_at;
            }
        }
    });
    entries(t_gens, |k, g| {
        if alive.has(&k.0) && out.gens.get(&*k).is_none_or(|x| g.0 > x.0) {
            out.gens.insert(k.into_owned(), g.into_owned());
        }
    });
    // The order state: the entries of one path join; an entry only `t` has is normalised, as the
    // model's `ord_join(None, o)` does.
    entries(t_ords, |k, x| {
        if !alive.has(&k.0) {
            return;
        }
        match out.ords.get_mut(&*k) {
            // (the join of a normal entry with itself is that entry)
            Some(mine) if *mine == *x && mine.is_normal(o) => {}
            Some(mine) => *mine = ord_join(mine, &x, o),
            None => {
                let mut x = x.into_owned();
                x.normalise(o);
                out.ords.insert(k.into_owned(), x);
            }
        }
    });
    for (w, h) in &*t_vv {
        let e = out.vv.entry(*w).or_insert(Hlc::ZERO);
        *e = (*e).max(*h);
    }

    // Drop cells of dead lives; filter records by the horizon.
    let alive = Alive::new(&al);
    out.regs.retain(|k, _| alive.has(&k.0));
    out.slots.retain(|k, _| alive.has(&k.0));
    // The pairs: a pair goes with its writing life, and with the life of its slot (the slot is gone
    // above, and its pairs with it): no pair without its slot, as the model's join drops it. (The
    // mutant `single_pair` keeps one pair per slot, the highest stamp, picked BEFORE this filter,
    // so the pair of a life that stays is lost with the winner's life.)
    #[cfg(any(test, feature = "merge-mutants"))]
    if o.single_pair() {
        for s in out.slots.values_mut() {
            if let Some(best) = s.absorbed.iter().max_by_key(|p| (p.stamp, p.life)).copied() {
                s.absorbed = vec![best];
            }
        }
    }
    for s in out.slots.values_mut() {
        s.absorbed.retain(|p| alive.has(&p.life));
    }
    out.gens.retain(|k, _| alive.has(&k.0));
    // an entry that says nothing is no entry: an empty one and none are the same state
    out.ords.retain(|k, x| alive.has(&k.0) && !x.is_empty());
    let h = out.horizon(o);
    out.deletes.retain(|d, _| d.hlc >= h);
    let dead_old: Vec<MStamp> =
        out.lives.keys().filter(|l| l.hlc < h && out.dead.contains(l)).copied().collect();
    for l in dead_old {
        out.lives.remove(&l);
    }
    out.dead.retain(|l| l.hlc >= h);
    for l in spent {
        if out.dead.remove(&l) {
            out.lives.remove(&l);
        }
    }
    // The records: those of `s` (which `out` still holds) and then `t`'s and the new ones, newest
    // horizon only; the first to name a key keeps it. A record the join makes is cut to the collection's cut as it is
    // made; one that comes in from `t` must already fit it (it is refused, not cut again). Then the cap: the `K`
    // greatest by rank stay, `cap(F_h(S ∪ T))`, and what `s` did not have and the cap kept is `fresh`.
    out.losses.retain(|k, _| k.stamp.hlc >= h);
    let mut counts = LossCounts::default();
    let mut incoming = BTreeSet::new();
    let cut = o.loss_cut();
    let mut consider = |k: LossKey, v: LossValue, out: &mut MergeState| {
        if k.stamp.hlc < h || out.losses.contains_key(&k) {
            return;
        }
        if !within_cut(&v, cut) {
            counts.oversize += 1;
            return;
        }
        out.losses.insert(k.clone(), v);
        incoming.insert(k);
    };
    for (k, v) in &*t_losses {
        if !out.losses.contains_key(k) {
            consider(k.clone(), v.clone(), &mut out);
        }
    }
    for (k, v) in new {
        // what an expiry had seen is not lost to another write
        if cov(&expired.seen, &k.stamp) {
            continue;
        }
        let v = match v {
            LossValue::Value(x) => cut_value(&x, cut),
            LossValue::Fields(f) => cut_fields(&f, cut),
            other => other,
        };
        super::loss_cut::sink_note(&k, &v);
        consider(k, v, &mut out);
    }
    for dropped in cap_losses(&mut out.losses, o.loss_cap()) {
        if incoming.remove(&dropped) {
            counts.refused += 1;
        } else {
            counts.evicted += 1;
        }
    }
    (out, incoming, counts)
}

impl MergeState {
    /// `join(self, other)`, see [`join()`].
    pub fn join(&self, other: &MergeState, o: &JoinOptions) -> (MergeState, BTreeSet<LossKey>) {
        join(self, other, o)
    }
}
