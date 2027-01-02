//! Spent lives (ADR-321): the dead lives a state need not list.
//!
//! A document that is inserted and deleted over and over gets a dead life and a delete for each round, and the
//! dead life of a round lists the deletes of all the rounds before it. So the state grows with the square of the
//! rounds inside the join retention, and what the writes of those rounds store with the cube.
//!
//! A dead life is **spent** when the state holds a delete at or above its stamp that the life had not seen, and a
//! life was made after a delete that old. Such a life says nothing that the delete does not say:
//!
//! - The delete kills it in every join in which another state brings it back. A writer's clock is above every stamp
//!   it has seen, so a delete at or above a life is never one the life had seen.
//! - The delete goes no earlier than the mark it stands for. The horizon and an incarnation floor cut by the stamp,
//!   and the delete's is not the lower one.
//! - The cells of a dead life are gone already, and a loss is found by the cells and by the vector the delete holds,
//!   not by the mark.
//!
//! The second condition, a life made after the delete, is for the readers of a tombstone: it lists the lives it
//! ended until the document is made again.
//!
//! A **writer** drops the spent lives of the state it writes ([`MergeState::drop_spent_lives`]). A **join** drops a
//! life that one side has seen and does not list and holds the delete for ([`dropped_by_a_side`]): without it, a
//! member that still lists the life would give it back. Both are under one option, which is off by default. With it
//! off the join is the one every earlier release has, and takes a state that a writer has shortened as any other: the
//! life comes back dead, or not at all.
//!
//! An expiry (ADR-335) is not one of these deletes: it kills no life. What it put to sleep is left out by a rule of its
//! own ([`super::expiry`]).
//!
//! The deletes all stay, and a new life still lists them all: a member that holds an older delete the new life did
//! not name would take the new life for one that delete killed.

use super::expiry::Expiries;
use super::join::JoinOptions;
use super::state::{Life, MergeState, cov};
use super::types::MStamp;
use crate::hlc::Hlc;

impl MergeState {
    /// The highest stamp a spent life of this state can have: a life was made after a delete at or above it. `expiry` tells
    /// which of the stamps that a life has seen are no deletes.
    fn remade_after(&self, expiry: impl Fn(&MStamp) -> bool) -> Option<Hlc> {
        self.lives
            .iter()
            .filter_map(|(made, life)| {
                let delete = life.seen.iter().rev().find(|end| !expiry(end))?;
                Some(delete.hlc.min(made.hlc))
            })
            .max()
    }

    fn is_expiry(&self, stamp: &MStamp) -> bool {
        self.deletes.get(stamp).is_some_and(|saw| !cov(saw, stamp))
    }

    /// Whether the state holds a delete at or above `life` that `seen` does not name.
    fn holds_the_delete_of(&self, life: &MStamp, made: Option<&Life>) -> bool {
        self.full_deletes()
            .rev()
            .take_while(|delete| delete.hlc >= life.hlc)
            .any(|delete| made.is_none_or(|made| !made.seen.contains(delete)))
    }

    /// Drop the spent lives, with their marks: what a writer does to the state it writes.
    pub(super) fn drop_spent_lives(&mut self, o: &JoinOptions) {
        if self.dead.is_empty() {
            return;
        }
        let upto = if o.spent_without_remake() {
            Some(Hlc::MAX)
        } else {
            self.remade_after(|end| self.is_expiry(end))
        };
        let Some(upto) = upto else { return };
        let spent: Vec<MStamp> = self
            .dead
            .iter()
            .take_while(|life| life.hlc <= upto)
            .filter(|life| {
                o.spent_without_delete() || self.holds_the_delete_of(life, self.lives.get(life))
            })
            .copied()
            .collect();
        for life in spent {
            self.dead.remove(&life);
            self.lives.remove(&life);
        }
    }

    /// Whether this state has seen `life`, does not list it, and holds what makes it a spent one: the life was made
    /// and has ended, though the state no longer names it.
    pub fn has_spent(&self, life: &MStamp) -> bool {
        !self.lives.contains_key(life)
            && self.has_seen(life)
            && self.remade_after(|end| self.is_expiry(end)).is_some_and(|upto| life.hlc <= upto)
            && self.holds_the_delete_of(life, None)
    }

    fn has_seen(&self, stamp: &MStamp) -> bool {
        self.vv.get(&stamp.writer).is_some_and(|seen| *seen >= stamp.hlc)
    }
}

/// The lives one of the two states lists and the other has spent. The caller drops those that are dead in the join.
/// The two are without their `expiries`.
pub(super) fn dropped_by_a_side(
    s: &MergeState,
    t: &MergeState,
    o: &JoinOptions,
    expiries: &Expiries,
) -> Vec<MStamp> {
    let mut gone = Vec::new();
    for (lists, other) in [(s, t), (t, s)] {
        let mut upto = None;
        for (life, made) in &lists.lives {
            if other.lives.contains_key(life) || !(other.has_seen(life) || o.spent_follow_unseen())
            {
                continue;
            }
            let upto =
                *upto.get_or_insert_with(|| other.remade_after(|end| expiries.contains_key(end)));
            if upto.is_some_and(|upto| life.hlc <= upto)
                && other.holds_the_delete_of(life, Some(made))
            {
                gone.push(*life);
            }
        }
    }
    gone
}
