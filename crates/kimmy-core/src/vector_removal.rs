//! The removal record of a vector collection: what one transaction removed of one document's vectors on a member.
//!
//! A removal of a vector row writes no tombstone and no log entry: what travels is the writer's own rows, and a member
//! that did not hold them removes by the door. So that a member's own past can still be read (a rewind to a time before
//! the removal must put the row back), every transaction that removes rows names them in **one record per document**,
//! stamped with a time minted after the last row of the transaction. The record is a stored value of this member, kept
//! by a backup and collected by retention when the oplog horizon reaches its own time.
//!
//! The form is a struct of named fields, never a tuple: a later rule adds to a row's rank (the lives it was made from)
//! or to the record (the names of refused rows) with a default, and no stored record changes form.

use serde::{Deserialize, Serialize};

use crate::{DocId, Hlc, SetHead, Stamp, VectorRecord};

/// The place of a removed row's set in the order of a document's sets: the whole stamp of the version the set was
/// made from, the set's id, the lives it names, and whether it is a cleanup marker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetRank {
    /// The whole stamp of the version of the document the set was made from.
    pub source_stamp: Stamp,
    /// The id of the write that made the set.
    pub set: Hlc,
    /// The lives the set names (empty under `document`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lives: Vec<Stamp>,
    /// Whether the removed row was a cleanup's own marker.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub marker: bool,
}

impl From<SetHead> for SetRank {
    fn from(head: SetHead) -> Self {
        Self {
            source_stamp: head.source_stamp,
            set: head.set,
            lives: head.lives,
            marker: head.marker,
        }
    }
}

impl SetRank {
    /// What the order of sets reads of it.
    pub fn head(&self) -> SetHead {
        SetHead {
            source_stamp: self.source_stamp,
            set: self.set,
            lives: self.lives.clone(),
            marker: self.marker,
        }
    }
}

/// One row a transaction removed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemovedRow {
    /// The row's `_id` in the vector collection: its key.
    pub id: DocId,
    /// The row's own stamp: what a rewind asks to know whether the row stood at a time.
    pub stamp: Stamp,
    /// The order of the set it belonged to.
    pub rank: SetRank,
    /// The oldest text it was made from (`source_oldest`), which stays a stored value of its own.
    #[serde(deserialize_with = "Option::deserialize")]
    pub oldest: Option<Hlc>,
    /// An empty set that was removed is kept whole: its body and its full stamp, fingerprints included. Absent for a
    /// row that is a chunk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_set: Option<VectorRecord>,
    /// **The time of what caused the removal**: the `hlc` of the stamp of the row that arrived and ended this one, the
    /// bound that made it history, or, for a write of this member's own, the record's own time. A rewind to `T` puts
    /// the row back only where this is above `T`: what was already ended at `T` is not brought back by an arrival that
    /// happened to reach this member later. `None` where the cause cannot be known, a stored value of its own, and a
    /// rewind that needs it stops and names the document: it never guesses.
    #[serde(deserialize_with = "Option::deserialize")]
    pub cause: Option<Hlc>,
}

/// Why a row that reached a door was not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalCause {
    /// Its set is lower than the set this member holds of the document.
    LowerThanTheSetHeld,
    /// It loses by its row stamp to a row of its own set.
    LosesByRowStamp,
    /// It is an empty set past the cutoff that ended nothing.
    EmptySetPastTheCutoff,
    /// Under merge policy `field`, every life the record names is ended on this member.
    MadeFromEndedLives,
}

/// One row a door refused, and named. It is not stored: this is all that is kept of it here.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RefusedRow {
    /// The row's `_id` in the vector collection: its key.
    pub id: DocId,
    /// The stamp the row arrived under.
    pub stamp: Stamp,
    /// The order of the set it belonged to.
    pub rank: SetRank,
    /// The oldest text it was made from, a stored value of its own.
    #[serde(deserialize_with = "Option::deserialize")]
    pub oldest: Option<Hlc>,
    /// Why it was refused.
    pub cause: RefusalCause,
    /// A refused empty set is kept whole, fingerprints included: the owner's empty set is read as current by them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub empty_set: Option<VectorRecord>,
}

/// What one transaction removed of one document's vectors, and what it refused of them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Removal {
    /// The document whose vectors they were.
    pub source: DocId,
    /// Every row removed, none twice.
    pub rows: Vec<RemovedRow>,
    /// Every row refused at a door and named, none twice. Absent when none was.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<RefusedRow>,
}

/// A removal as a collection holds it: the time it was minted, and the vector collection it is of.
#[derive(Clone, Debug, PartialEq)]
pub struct RemovalRecord {
    /// Minted after the last row of the transaction. Retention collects the record when the oplog horizon passes it.
    pub time: Hlc,
    /// The vector collection the rows were removed from.
    pub collection: crate::CollectionId,
    pub removal: Removal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Epoch, NodeId};

    fn row() -> RemovedRow {
        let stamp = Stamp::new(Hlc::new(5, 1), NodeId::from_bytes([3; 16]), Epoch::ZERO);
        RemovedRow {
            id: DocId::String("1#1".into()),
            stamp,
            rank: SetRank {
                source_stamp: stamp,
                set: Hlc::new(7, 0),
                lives: Vec::new(),
                marker: false,
            },
            oldest: None,
            empty_set: None,
            cause: Some(Hlc::new(6, 0)),
        }
    }

    #[test]
    fn a_removal_round_trips_and_none_is_a_stored_value() {
        let removal = Removal { source: DocId::Int64(1), rows: vec![row()], refused: Vec::new() };
        let bytes = bson::serialize_to_vec(&removal).unwrap();
        assert_eq!(bson::deserialize_from_slice::<Removal>(&bytes).unwrap(), removal);
        let mut without = bson::serialize_to_document(&removal).unwrap();
        without.get_array_mut("rows").unwrap()[0].as_document_mut().unwrap().remove("oldest");
        assert!(
            bson::deserialize_from_document::<Removal>(without).is_err(),
            "a row with no `oldest` key does not decode: None is a value of its own"
        );
        let mut without = bson::serialize_to_document(&removal).unwrap();
        without.get_array_mut("rows").unwrap()[0].as_document_mut().unwrap().remove("cause");
        assert!(
            bson::deserialize_from_document::<Removal>(without).is_err(),
            "a row with no `cause` key does not decode: a cause that cannot be known is a stored None"
        );
        let mut unknown = removal.clone();
        unknown.rows[0].cause = None;
        let bytes = bson::serialize_to_vec(&unknown).unwrap();
        assert_eq!(
            bson::deserialize_from_slice::<Removal>(&bytes).unwrap(),
            unknown,
            "a cause that cannot be known round-trips as such"
        );
    }
}
