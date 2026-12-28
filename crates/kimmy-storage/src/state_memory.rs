//! What a client's write of a document of a `field` collection may take of this member's memory (ADR-318).
//!
//! A write decodes the merge state of its document, and decoded a state takes more than 20 times what it takes stored: each
//! field is a register and a place in the order of its document, each under a path of its own. Two requests of 150 bytes
//! can make a document of 400,000 fields, which is under every limit on bytes, and from then on every small write of it
//! took gigabytes.
//!
//! So what the state will take is worked out before it is decoded, from how much there is of it
//! ([`MergeState::extent_of`]) and of the fields that the write adds, and a write that would take more than its share is
//! refused. The share follows the member's memory (`kimmyd` sets it to a quarter), because no one figure fits a member of
//! 1 GB and one of 1 TB. One write has the writer at a time, so one share is all that writes take.
//!
//! A write that adds no field and no element of an array may take twice as much. The join of what two members wrote apart
//! can be larger than either let a client make it, and a document that is over the share must not be closed to the writes
//! that make it smaller. A delete decodes no field, and is held to nothing.
//!
//! What a peer sends is not held to this: no join may be refused.

use bson::{Bson, Document};
use kimmy_core::Error as CoreError;
use kimmy_core::limits::MAX_FIELD_POLICY_LEVELS;
use kimmy_core::merge_state::{Extent, MergeState};

use crate::error::{Result, StorageError};

/// What a write takes for each register, counter slot and order entry of the state, for each name in their paths, for each
/// element of an array and each field of a document in one, for each such document, and for each byte of the stored state
/// and of the document. Measured, the documents of the write counted in, on 64 bits
/// (`tests/memory_of_a_wide_document.rs`).
const CELL: usize = 700;
const NAME: usize = 20;
const ITEM: usize = 300;
const DOCUMENT: usize = 700;
const STATE_BYTE: usize = 6;
const BODY_BYTE: usize = 12;

/// At least what a write takes for one byte of a stored state, whatever it is part of: a cell has 4 bytes there beside its
/// names, a name and an element one each, and a document in an array two.
const ANY_STATE_BYTE: usize = (ITEM + DOCUMENT) / 2 + STATE_BYTE;
const _: () = assert!(ANY_STATE_BYTE >= CELL / 4 + STATE_BYTE);
const _: () = assert!(ANY_STATE_BYTE >= NAME + STATE_BYTE && ANY_STATE_BYTE >= ITEM + STATE_BYTE);

/// At least what it takes for one byte of a document, whatever it is part of: a field has 3 bytes, and up to as many names
/// in its path as a document has levels.
const ANY_BODY_BYTE: usize = (2 * CELL + 3 * MAX_FIELD_POLICY_LEVELS * NAME) / 3 + BODY_BYTE;

/// Up to this many bytes a stored state is an ordinary one. Of the longer ones two are not held at once where one will do:
/// a write that has to be made twice decodes its state again and does not copy it, and reads take turns.
pub(crate) const ORDINARY_STATE_BYTES: usize = 64 * 1024;

/// The memory that one write may take, in bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StateMemory(pub usize);

/// The record that a write is made over.
#[derive(Clone, Copy)]
pub(crate) struct Before<'a> {
    /// Its merge state as it is stored.
    pub state: &'a [u8],
    /// The document, if one stands.
    pub document: Option<&'a Document>,
}

impl crate::Engine {
    /// The memory that a client's write of a document of a `field` collection may take, in bytes (ADR-318). Not set, it
    /// may take any.
    pub fn set_merge_state_memory(&self, bytes: usize) {
        self.merge_state_memory.store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// [`Self::set_merge_state_memory`], as it was set.
    pub(crate) fn memory_of_a_write(&self) -> usize {
        self.merge_state_memory.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What a client's write to a `field` collection is held to, or `None` where no cap applies.
    pub(crate) fn held_to(&self) -> Option<StateMemory> {
        self.caps_apply().then_some(StateMemory(self.memory_of_a_write()))
    }

    /// Whether an insert of `doc`, `body` bytes of it, into a collection with the merge policy `field` would be refused
    /// because the document takes too much with its merge state: to be sent (ADR-311), or in memory (ADR-318).
    pub fn too_large_with_its_state(&self, doc: &Document, body: usize) -> bool {
        crate::field_write::prepare_fresh(self.held_to(), doc, body).is_err()
    }

    /// What `read` makes of the merge state `meta` of a record, for one who does not have the writer. There can be any
    /// number of those, so of the states that are no ordinary ones they decode one at a time. `read` must not come here
    /// again.
    pub(crate) fn read_state<T>(
        &self,
        meta: Option<&[u8]>,
        read: impl FnOnce(&MergeState) -> T,
    ) -> Result<T> {
        let wide = meta.is_some_and(|meta| meta.len() > ORDINARY_STATE_BYTES);
        let _turn = wide.then(|| self.wide_state_turn.lock());
        Ok(read(&crate::field_write::load(meta)?))
    }
}

impl Before<'_> {
    /// No record.
    pub(crate) const NONE: Self = Self { state: &[], document: None };
}

impl StateMemory {
    /// What a member may take that was never told: a tool or a test, which has one document at a time.
    pub(crate) const UNSET: Self = Self(usize::MAX);

    /// Refuse a write that is to leave `next`, `body` bytes of it, over `before`, if it would take more than it may.
    pub(crate) fn admit(self, before: Before<'_>, next: &Document, body: usize) -> Result<()> {
        // Nothing is counted for an ordinary document.
        if at_most(before.state.len(), body) <= self.0 {
            return Ok(());
        }
        let (memory, grows) = takes(before, next, body)?;
        let may = if grows { self.0 } else { self.0.saturating_mul(2) };
        if memory > may {
            return Err(StorageError::Core(CoreError::MergeStateMemory { memory, max: self.0 }));
        }
        Ok(())
    }
}

/// At least what any write takes that leaves a document of `body` bytes over a state of `state` bytes.
pub(crate) fn at_most(state: usize, body: usize) -> usize {
    state.saturating_mul(ANY_STATE_BYTE).saturating_add(body.saturating_mul(ANY_BODY_BYTE))
}

/// What a write takes that is to leave `next`, `body` bytes of it, over `before`, and whether it makes the document
/// larger: by a field, or by an element of an array.
pub(crate) fn takes(before: Before<'_>, next: &Document, body: usize) -> Result<(usize, bool)> {
    let mut extent = if before.state.is_empty() {
        Extent::default()
    } else {
        MergeState::extent_of(before.state)
            .map_err(|e| StorageError::Corrupt(format!("the merge state of a record: {e:?}")))?
    };
    let had = extent;
    add_fields(next, before.document, 1, &mut extent);
    // The arrays of the document as it is; it has every field that it has.
    let mut was = Extent::default();
    if let Some(document) = before.document {
        add_fields(document, Some(document), 1, &mut was);
    }
    let grows = extent.cells > had.cells || extent.items - had.items > was.items;
    let memory = CELL * extent.cells
        + NAME * extent.names
        + ITEM * extent.items
        + DOCUMENT * extent.documents
        + STATE_BYTE * before.state.len()
        + BODY_BYTE * body;
    Ok((memory, grows))
}

/// Add to `extent` the fields of `doc` that `before` does not have, `depth` names deep, and the elements of its arrays.
fn add_fields(doc: &Document, before: Option<&Document>, depth: usize, extent: &mut Extent) {
    for (name, value) in doc {
        let held = before.and_then(|before| before.get(name));
        if held.is_none() {
            // A register and an order entry, and the path again in the order of its life.
            extent.cells += 2;
            extent.names += 3 * depth;
        }
        match value {
            Bson::Document(inner) => {
                add_fields(inner, held.and_then(Bson::as_document), depth + 1, extent);
            }
            Bson::Array(items) => count_items(items, extent),
            _ => {}
        }
    }
}

fn count_items(items: &[Bson], extent: &mut Extent) {
    extent.items += items.len();
    for item in items {
        count_item(item, extent);
    }
}

fn count_item(item: &Bson, extent: &mut Extent) {
    match item {
        Bson::Array(items) => count_items(items, extent),
        Bson::Document(doc) => {
            extent.documents += 1;
            extent.items += doc.len();
            doc.values().for_each(|value| count_item(value, extent));
        }
        _ => {}
    }
}
