//! The stamp of a write, put into a state that is encoded already.
//!
//! A client's write is made before its stamp is minted: what it leaves is shown to the validator
//! and the indexes first, and a write that is refused mints nothing (ADR-148). So it is made with a
//! stamp that stands in for the real one, above everything the state has seen, and was then made a
//! second time. For a state in which stamps are only compared the second time gives the same bytes
//! but for that one HLC, and [`MergeState::stamps_are_only_compared`] says which those are.
//!
//! Why that is all of it. The stand-in and the real stamp are of one writer and both above every
//! stamp of the state, so each comparison with another stamp ends the same way, and with it the
//! order of every map. A stamp is measured, and not compared, in one place: the join retention,
//! which ends deletes, dead lives and loss records (`sub_ret`). A state of one life with none of
//! those has none after an update or a replace either.

use super::MergeState;
use crate::hlc::Hlc;

/// Where an encoded state has the HLC of the write that made it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StampPlaces(Vec<usize>);

impl StampPlaces {
    /// Put `hlc` there. `state` is what [`MergeState::encode_to_stamp`] gave with these places.
    pub fn put(&self, hlc: Hlc, state: &mut [u8]) {
        let hlc = hlc.to_bytes();
        for at in &self.0 {
            state[*at..*at + hlc.len()].copy_from_slice(&hlc);
        }
    }
}

impl MergeState {
    /// Can the stamp of a write into this state be put in when the write is made, if the write is
    /// an update or a replace?
    pub fn stamps_are_only_compared(&self) -> bool {
        self.lives.len() == 1
            && self.deletes.is_empty()
            && self.dead.is_empty()
            && self.losses.is_empty()
    }

    /// [`MergeState::encode_compact`], and where in it `made_at` is: the HLC of the write that made
    /// this state, which is above every other.
    pub fn encode_to_stamp(&self, made_at: Hlc) -> (Vec<u8>, StampPlaces) {
        let (bytes, mut places) = self.encode_to_stamps(&[made_at]);
        (bytes, places.pop().expect("one for each"))
    }

    /// [`MergeState::encode_to_stamp`] of a state that several writes made one after the other, at `made_at`, which
    /// are above every other HLC and are to be put in in the same order. Over no state that is a creation and the
    /// increments beside it.
    pub fn encode_to_stamps(&self, made_at: &[Hlc]) -> (Vec<u8>, Vec<StampPlaces>) {
        let (bytes, places) = self.encode_compact_marking(made_at);
        (bytes, places.into_iter().map(StampPlaces).collect())
    }
}
