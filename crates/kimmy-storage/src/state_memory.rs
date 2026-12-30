//! What a client's write of a document of a `field` collection may take of this member's memory (ADR-318).
//!
//! A write decodes the merge state of its document, and decoded a state takes more than 20 times what it takes stored: each
//! field is a register and a place in the order of its document, each under a path of its own. Two requests of 150 bytes
//! can make a document of 400,000 fields, which is under every limit on bytes, and from then on every small write of it
//! took gigabytes.
//!
//! So what the state will take is worked out before it is decoded, from how much there is of it
//! ([`MergeState::extent_of`]) and of the fields that the write adds, and a write that would take more than its share is
//! refused. The share follows the member's memory (`kimmyd` sets it to a quarter of what the store leaves of it), because
//! no one figure fits a member of 1 GB and one of 1 TB. One write has the writer at a time, so one share is all that writes take.
//!
//! A write that adds no field and no element of an array may take twice as much. The join of what two members wrote apart
//! can be larger than either let a client make it, and a document that is over the share must not be closed to the writes
//! that make it smaller. A delete decodes no field, and is held to nothing.
//!
//! What a peer sends is not held to this: no join may be refused.
//!
//! A `document` collection has no merge state, but an update changes a copy, so the document is in memory twice, and an array
//! of small documents takes some 40 times there what it takes stored. The two may take twice the share if the
//! update adds something, half of what the store leaves, and two and a half times if it does not
//! ([`crate::Engine::admit_update`]). The rest is for what other requests hold meanwhile, their answers and what the
//! allocator has not given back.
//!
//! The pages of documents that clients read are the other large thing in that rest. So a write that is no small one says
//! what it takes, and is refused if there is no room for it beside them ([`WriteRoom`], ADR-322).
//!
//! It has the writer then and cannot wait. Who can, before it asks for the writer, learns from
//! [`crate::Engine::memory_of_an_update`] what an update will take, without decoding the document (ADR-334).

use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use bson::{Bson, Document, RawBsonRef, RawDocument};
use kimmy_core::Error as CoreError;
use kimmy_core::MergePolicy;
use kimmy_core::limits::MAX_FIELD_POLICY_LEVELS;
use kimmy_core::merge_state::{Extent, MergeState, PreparedFreshInsert};
use redb::{ReadableDatabase, ReadableTable};

use crate::codec::RawState;
use crate::engine::WriteTxn;
use crate::error::{Result, StorageError};
use crate::field_write::{FieldWriter, state_of_any_insert};
use crate::index::ENTRY_BYTES_ENDING_A_COMMIT;
use crate::modify::Prepared;

/// What a write takes for each register, counter slot and order entry of the state, and for each name in their paths; for
/// each element of an array and each field of a document in one, each such document and each array, in the state and in
/// the document before and after; and for each byte of the stored state and of the document. Together they are at or
/// above what was measured, for every shape of document, with the documents of the write counted in, on 64 bits
/// (`tests/memory_of_a_wide_document.rs`).
const CELL: usize = 820;
const NAME: usize = 25;
const ITEM: usize = 300;
const DOCUMENT: usize = 400;
const ARRAY: usize = 260;
const STATE_BYTE: usize = 9;
const BODY_BYTE: usize = 13;

/// The bytes that a field takes in a stored state beside its value and its path, which is in there three times
/// ([`kimmy_core::merge_state::PreparedFreshInsert::encoded_len_at_most`]).
const STATE_OF_A_FIELD: usize = 46;

const LARGER: usize = if DOCUMENT > ARRAY { DOCUMENT } else { ARRAY };

/// At least what a write takes for one byte of a stored state, whatever it is part of: a cell has 4 bytes there beside its
/// names, a name and an element one each, and a document or an array two. What is in an array is in the document as well.
const ANY_STATE_BYTE: usize = CELL / 4 + NAME + 2 * ITEM + LARGER + STATE_BYTE;

/// At least what it takes for one byte of a document, whatever it is part of: a field has 3 bytes, and up to as many names
/// in its path as a document has levels, and a document and an array have 8.
const ANY_BODY_BYTE: usize =
    (2 * CELL + 3 * MAX_FIELD_POLICY_LEVELS * NAME) / 3 + ITEM + 3 * LARGER / 8 + BODY_BYTE;

/// What a write keeps until its commit is made and published for one byte that it stores of a document: the entry to
/// publish, the pages of the document and of its entry in the oplog, and the record for the commit log. And for one byte
/// of index entries, which are pages and record (`tests/memory_of_a_commit.rs`).
const KEPT_OF_A_STORED_BYTE: usize = 8;
const KEPT_OF_AN_ENTRY_BYTE: usize = 4;

/// At least what an update takes for one byte of a document of a `document` collection, which is there twice: an element
/// has 3 bytes, and a document and an array have 8 for three of them.
const ANY_COPIED_BYTE: usize = 2 * (ITEM / 3 + 3 * LARGER / 8) + BODY_BYTE;

/// What a document that a filtered write has matched takes for a byte of its body, beside its fields and elements: what is
/// in them, and the body as it is stored.
const MATCHED_BODY_BYTE: usize = 2;

/// Up to this many bytes a stored state is an ordinary one. Of the longer ones two are not held at once where one will do:
/// a write that has to be made twice decodes its state again and does not copy it, and reads take turns.
pub(crate) const ORDINARY_STATE_BYTES: usize = 64 * 1024;

/// What gives freed memory back to the system, where the allocator keeps it. It is the process's, as the allocator is.
static GIVE_BACK: OnceLock<Box<dyn Fn() + Send + Sync>> = OnceLock::new();

/// Have `give_back` called before a write that takes much of what one write may take. What the last such write freed is
/// not in the figure, and an allocator that keeps it for a while would have the member hold both.
pub fn before_a_large_write(give_back: impl Fn() + Send + Sync + 'static) {
    let _ = GIVE_BACK.set(Box::new(give_back));
}

/// Give freed memory back now: before a large write, and for who is about to hold as much in another way.
pub fn give_back() {
    if let Some(give_back) = GIVE_BACK.get() {
        give_back();
    }
}

/// The memory that one write may take, in bytes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct StateMemory(pub usize);

/// Room that was taken: it is given back when this is dropped.
pub type Room = Box<dyn std::any::Any + Send>;

type TakeRoom = dyn Fn(usize) -> kimmy_core::Result<Room> + Send + Sync;

/// The room of the write that has the writer, in an account that this crate does not know: there is one writer, so there
/// is one. A write takes it when its document has been measured and holds it until it lets the writer go.
#[derive(Default)]
pub(crate) struct WriteRoom {
    take: OnceLock<Box<TakeRoom>>,
    held: parking_lot::Mutex<Option<Room>>,
    /// What the write that has the writer said it takes, if it is no small one.
    writing: AtomicUsize,
    /// The creation that is made before its write has the writer. There is one at a time, and it stands in the share of
    /// the one writer: a write that needs the memory gets it.
    prepared: parking_lot::Mutex<Place>,
    let_go: parking_lot::Condvar,
}

/// The place of a creation that is made before its write has the writer.
#[derive(Default)]
struct Place {
    /// What it takes, from before it is made until it is written or let go; 0 for none, and for an ordinary one.
    memory: usize,
    /// The creation, once it is made.
    made: Option<Prepared>,
    /// Another write needs the memory: it is let go as soon as it is made.
    unwanted: bool,
}

/// The use of the one [`Place`], by who has `turn`. However it ends, the place is free then.
pub(crate) struct Preparation<'e> {
    room: &'e WriteRoom,
    _turn: parking_lot::MutexGuard<'e, ()>,
}

impl Preparation<'_> {
    /// Keep what was made for the write, unless another write needs the memory.
    pub(crate) fn keep(&self, made: Prepared) {
        let mut place = self.room.prepared.lock();
        if place.unwanted {
            drop(made);
            place.memory = 0;
            self.room.let_go.notify_all();
        } else {
            place.made = Some(made);
        }
    }

    /// What was made, for the write that has the writer now. `None` if another write had it let go.
    pub(crate) fn take(&self) -> Option<Prepared> {
        let mut place = self.room.prepared.lock();
        place.memory = 0;
        place.made.take()
    }
}

impl Drop for Preparation<'_> {
    fn drop(&mut self) {
        *self.room.prepared.lock() = Place::default();
        self.room.let_go.notify_all();
    }
}

impl WriteRoom {
    /// Room for `bytes`, in the place of what the writer has: it has one document at a time. If they and a creation that
    /// is prepared are more than `share`, that one is let go first.
    fn hold(&self, bytes: usize, share: usize) -> Result<()> {
        self.have_let_go(bytes, share);
        if let Some(take) = self.take.get() {
            let mut held = self.held.lock();
            drop(held.take());
            *held = Some(take(bytes)?);
        }
        Ok(())
    }

    fn have_let_go(&self, bytes: usize, share: usize) {
        let mut place = self.prepared.lock();
        self.writing.store(bytes, Relaxed);
        if place.memory == 0 || place.memory.saturating_add(bytes) <= share {
            return;
        }
        place.unwanted = true;
        if place.made.take().is_some() {
            place.memory = 0;
        }
        // One that is being made needs neither the writer nor anything of this write, and ends.
        while place.memory > 0 {
            self.let_go.wait(&mut place);
        }
        drop(place);
        give_back();
    }

    /// The place for a creation of `memory` bytes, by who has `turn`. `None` if the write that has the writer needs so
    /// much that they would take more than `share` together.
    pub(crate) fn prepare<'e>(
        &'e self,
        turn: parking_lot::MutexGuard<'e, ()>,
        memory: usize,
        share: usize,
    ) -> Option<Preparation<'e>> {
        let mut place = self.prepared.lock();
        let writing = self.writing.load(Relaxed);
        if writing > 0 && writing.saturating_add(memory) > share {
            return None;
        }
        *place = Place { memory, ..Place::default() };
        Some(Preparation { room: self, _turn: turn })
    }

    /// What the creation that is prepared takes, and whether it is made.
    #[cfg(test)]
    pub(crate) fn prepared(&self) -> (usize, bool) {
        let place = self.prepared.lock();
        (place.memory, place.made.is_some())
    }

    /// The writer is let go. Whether it had room.
    pub(crate) fn leave(&self) -> bool {
        self.writing.store(0, Relaxed);
        self.held.lock().take().is_some()
    }
}

/// The record that a write is made over.
#[derive(Clone, Copy)]
pub(crate) struct Before<'a> {
    /// Its merge state as it is stored.
    pub state: &'a [u8],
    /// The document, if one stands, and the length of its body.
    pub document: Option<&'a Document>,
    pub body: usize,
}

impl crate::Engine {
    /// The memory that a client's write of a document of a `field` collection may take, in bytes (ADR-318). Not set, it
    /// may take any.
    pub fn set_merge_state_memory(&self, bytes: usize) {
        self.merge_state_memory.store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Have a write that takes much of what one write may take its room with `take` first, and be refused with what that
    /// says if there is none (ADR-322). It has the writer when it asks, so `take` must not wait.
    pub fn set_room_of_large_writes(
        &self,
        take: impl Fn(usize) -> kimmy_core::Result<Room> + Send + Sync + 'static,
    ) {
        let _ = self.write_room.take.set(Box::new(take));
    }

    /// Make room for a write that has the writer and takes `memory` bytes, as [`StateMemory::admit`] says. A small one asks
    /// for nothing.
    pub(crate) fn make_room(&self, memory: usize) -> Result<()> {
        let share = self.memory_of_a_write();
        if memory > share / 8 { self.write_room.hold(memory, share) } else { Ok(()) }
    }

    /// What an update that adds nothing takes of memory for the largest document that `candidates` names by its key, in
    /// bytes, or 0 where that is an ordinary write, for which [`Self::make_room`] asks for nothing. It is worked out from
    /// the stored bytes, for one who does not have the writer yet: what is there may have changed when it has.
    ///
    /// Candidates that are found through an index or a scan are not looked up here, and are 0.
    pub fn memory_of_an_update(
        &self,
        coll: &crate::CollectionMeta,
        candidates: &crate::Candidates,
    ) -> Result<usize> {
        let ordinary = self.memory_of_a_write() / 8;
        let crate::Candidates::Keys(keys) = candidates else { return Ok(0) };
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(crate::tables::DOCS)?;
        let mut most = 0;
        for key in keys {
            let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else { continue };
            let Some(stored) = crate::codec::doc_record_raw_parts(raw.value())? else { continue };
            // What cannot be read is refused by the write itself.
            let look = || memory_of_stored(&stored, ordinary).unwrap_or(0);
            let long = raw.value().len() > ORDINARY_STATE_BYTES;
            most = most.max(if long { crate::blocking(look) } else { look() });
        }
        Ok(if most > ordinary { most } else { 0 })
    }

    /// [`crate::field_write::validate_insert`], with room for the state that a tombstone holds. An insert over nothing
    /// builds none.
    pub(crate) fn validate_insert<'a>(
        &self,
        writer: FieldWriter,
        prior: Option<&[u8]>,
        doc: &'a Document,
        body: usize,
    ) -> Result<Option<PreparedFreshInsert<'a>>> {
        if let Some(state) = prior {
            self.make_room(writer.admit_memory(Before { state, ..Before::NONE }, doc, body)?)?;
        }
        crate::field_write::validate_insert(writer, prior, doc, body)
    }

    /// [`Self::set_merge_state_memory`], as it was set.
    pub(crate) fn memory_of_a_write(&self) -> usize {
        self.merge_state_memory.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// What the documents of one commit may take, in bytes, where a request makes as many commits as it needs: half of what
    /// one write may take, so that the document which passes it has its own copies beside it.
    pub(crate) fn memory_of_a_commit(&self) -> usize {
        self.memory_of_a_write() / 2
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

/// What a filtered write takes for a document that it has matched, `body` bytes of it: the document and its stored body
/// until it is written, and what is kept of the write until the commit.
pub(crate) fn of_a_match(doc: &Document, body: usize) -> usize {
    Held::of(doc).bytes + body.saturating_mul(MATCHED_BODY_BYTE + KEPT_OF_A_STORED_BYTE)
}

impl WriteTxn<'_> {
    /// Whether a request that is made in several commits ends one here, and goes on with the next: it has moved
    /// [`ENTRY_BYTES_ENDING_A_COMMIT`] of index entries, or keeps as much as the documents of one commit may take.
    pub(crate) fn ends_a_commit(&self) -> bool {
        let entries = self.entry_bytes();
        let kept = (self.stored_bytes().saturating_mul(KEPT_OF_A_STORED_BYTE))
            .saturating_add(entries.saturating_mul(KEPT_OF_AN_ENTRY_BYTE));
        entries >= ENTRY_BYTES_ENDING_A_COMMIT || kept >= self.engine().memory_of_a_commit()
    }
}

impl Before<'_> {
    /// No record.
    pub(crate) const NONE: Self = Self { state: &[], document: None, body: 0 };
}

impl StateMemory {
    /// What a member may take that was never told: a tool or a test, which has one document at a time.
    pub(crate) const UNSET: Self = Self(usize::MAX);

    /// Refuse a write that is to leave `next`, `body` bytes of it, over `before`, if it would take more than it may. If
    /// not, this is what it takes, or 0 for an ordinary one: a state and the two documents take less than an eighth of
    /// [`at_most`], since a field or an element is several bytes there and the figure is for each one.
    pub(crate) fn admit(self, before: Before<'_>, next: &Document, body: usize) -> Result<usize> {
        // Nothing is counted for an ordinary document.
        if at_most(before, body) <= self.0 {
            return Ok(0);
        }
        let (memory, grows) = takes(before, next, body)?;
        let may = if grows { self.0 } else { self.0.saturating_mul(2) };
        if memory > may {
            return Err(StorageError::Core(CoreError::MergeStateMemory { memory, max: self.0 }));
        }
        if memory > self.0 / 8 {
            give_back();
        }
        Ok(memory)
    }
}

/// What a document takes in memory beside its bytes, and how many fields and elements there are in it.
#[derive(Clone, Copy)]
struct Held {
    bytes: usize,
    items: usize,
}

impl Held {
    fn of(doc: &Document) -> Self {
        let mut of = Extent { items: doc.len(), ..Extent::default() };
        doc.values().for_each(|value| count(value, true, &mut of));
        Self {
            bytes: ITEM * of.items + DOCUMENT * of.documents + ARRAY * of.arrays,
            items: of.items,
        }
    }
}

/// An update of a document of a `document` collection that may be made, for what it leaves to be judged as well.
pub(crate) struct AdmittedUpdate {
    /// Its share, the document as it was and the bytes of that; `None` where no cap applies.
    held: Option<(StateMemory, Held, usize)>,
}

impl crate::Engine {
    /// Refuse an update that changes a copy of `doc`, `body` bytes of it, if the two would take more than one that adds
    /// nothing may. It is asked before the copy is made. A `field` collection is not looked at here: there the document
    /// is judged with its merge state.
    pub(crate) fn admit_update(
        &self,
        policy: MergePolicy,
        doc: &Document,
        body: usize,
    ) -> Result<AdmittedUpdate> {
        let share = if policy == MergePolicy::Document { self.held_to() } else { None };
        let held = share.map(|share| (share, Held::of(doc), body));
        if let Some((share, was, body)) = held {
            let memory = share.admit_copies(was, was, body)?;
            if memory > share.0 / 8 {
                give_back();
            }
            self.make_room(memory)?;
        }
        Ok(AdmittedUpdate { held })
    }
}

impl AdmittedUpdate {
    /// Refuse the update if what it leaves, `next`, takes too much beside what was there.
    pub(crate) fn admit(&self, engine: &crate::Engine, next: &Document) -> Result<()> {
        if let Some((share, was, body)) = self.held {
            engine.make_room(share.admit_copies(was, Held::of(next), body)?)?;
        }
        Ok(())
    }
}

impl StateMemory {
    /// What the two copies of an update take, if it is no more than they may.
    fn admit_copies(self, was: Held, is: Held, body: usize) -> Result<usize> {
        let memory = was.bytes + is.bytes + BODY_BYTE * body;
        // What adds nothing may take a little more, so that a document which grew as far as it may can still be changed.
        let halves = if is.items > was.items { 4 } else { 5 };
        let max = self.0.saturating_mul(halves) / 2;
        if memory > max {
            return Err(StorageError::Core(CoreError::UpdateMemory { memory, max }));
        }
        Ok(memory)
    }
}

/// At least what any write takes that leaves a document of `body` bytes over `before`.
pub(crate) fn at_most(before: Before<'_>, body: usize) -> usize {
    (before.state.len().saturating_mul(ANY_STATE_BYTE))
        .saturating_add(body.max(before.body).saturating_mul(ANY_BODY_BYTE))
        .saturating_add(state_of_any_insert(body).saturating_mul(STATE_BYTE))
}

/// What a write takes that is to leave `next`, `body` bytes of it, over `before`, and whether it makes the document
/// larger: by a field, or by an element of an array.
///
/// It is counted for the larger of the state that is there and the one that the write leaves, and for the larger of the two
/// documents in the place of the one before. So an insert, which builds no state, is counted for what the next write of
/// the document takes, and what was let in can be written again.
pub(crate) fn takes(before: Before<'_>, next: &Document, body: usize) -> Result<(usize, bool)> {
    let found = if before.state.is_empty() {
        Extent::default()
    } else {
        MergeState::extent_of(before.state)
            .map_err(|e| StorageError::Corrupt(format!("the merge state of a record: {e:?}")))?
    };
    let mut left = found;
    let mut state = before.state.len() + body.saturating_sub(before.body);
    add_fields(next, before.document, 1, 1, &mut left, &mut state);
    let (mut was, mut is) = (Extent::default(), Extent::default());
    before.document.into_iter().flat_map(Document::values).for_each(|v| count(v, false, &mut was));
    next.values().for_each(|value| count(value, false, &mut is));
    let grows = left.cells > found.cells || is.items > was.items;
    let all = |of: fn(&Extent) -> usize| {
        let (found, was, is) = (of(&found), of(&was), of(&is));
        found.max(found.saturating_sub(was) + is) + was.max(is) + is
    };
    let memory = CELL * left.cells
        + NAME * left.names
        + ITEM * all(|extent| extent.items)
        + DOCUMENT * all(|extent| extent.documents)
        + ARRAY * all(|extent| extent.arrays)
        + STATE_BYTE * state
        + BODY_BYTE * body.max(before.body);
    Ok((memory, grows))
}

/// Add to `extent` and to the bytes of the `state` the fields of `doc` that `before` does not have, `depth` names deep and
/// under `above` bytes of a path.
fn add_fields(
    doc: &Document,
    before: Option<&Document>,
    depth: usize,
    above: usize,
    extent: &mut Extent,
    state: &mut usize,
) {
    for (name, value) in doc {
        let held = before.and_then(|before| before.get(name));
        // With the length of the name.
        let path = above + name.len() + if name.len() < 128 { 1 } else { 4 };
        if held.is_none() {
            // A register and an order entry, and the path again in the order of its life.
            extent.cells += 2;
            extent.names += 3 * depth;
            *state += 3 * path + STATE_OF_A_FIELD;
        }
        if let Bson::Document(inner) = value {
            add_fields(inner, held.and_then(Bson::as_document), depth + 1, path, extent, state);
        }
    }
}

/// Add to `extent` what there is of arrays in `value`, which is in one or in none.
fn count(value: &Bson, in_array: bool, extent: &mut Extent) {
    match value {
        Bson::Array(items) => {
            extent.arrays += 1;
            extent.items += items.len();
            items.iter().for_each(|item| count(item, true, extent));
        }
        Bson::Document(doc) => {
            if in_array {
                extent.documents += 1;
                extent.items += doc.len();
            }
            doc.values().for_each(|value| count(value, in_array, extent));
        }
        _ => {}
    }
}

/// What an update that adds nothing takes over the record `stored`, as [`takes`] and [`StateMemory::admit_copies`] say, or 0
/// where it cannot be more than an `ordinary` write takes. `None` if the record cannot be read.
fn memory_of_stored(stored: &crate::codec::RawDocParts<'_>, ordinary: usize) -> Option<usize> {
    let body = stored.body.len();
    let state = match stored.state {
        RawState::Without => {
            if body.saturating_mul(ANY_COPIED_BYTE) <= ordinary {
                return Some(0);
            }
            let doc = RawDocument::from_bytes(stored.body).ok()?;
            let mut of = Extent::default();
            for field in doc {
                of.items += 1;
                count_raw(field.ok()?.1, true, &mut of)?;
            }
            let copy = ITEM * of.items + DOCUMENT * of.documents + ARRAY * of.arrays;
            return Some(2 * copy + BODY_BYTE * body);
        }
        RawState::Stored(state) => Some(state),
        RawState::Fresh(_) => None,
    };
    let before = Before { state: state.unwrap_or_default(), document: None, body };
    if at_most(before, body) <= ordinary {
        return Some(0);
    }
    let doc = RawDocument::from_bytes(stored.body).ok()?;
    let (mut in_state, mut bytes) = (Extent::default(), before.state.len());
    let mut in_doc = Extent::default();
    for field in doc {
        count_raw(field.ok()?.1, false, &mut in_doc)?;
    }
    if let Some(state) = state {
        in_state = MergeState::extent_of(state).ok()?;
    } else {
        // A fresh insert's state is built from the document.
        add_raw_fields(doc, 1, 1, &mut in_state, &mut bytes)?;
        (in_state.items, in_state.documents, in_state.arrays) =
            (in_doc.items, in_doc.documents, in_doc.arrays);
    }
    Some(
        CELL * in_state.cells
            + NAME * in_state.names
            + ITEM * (in_state.items + 2 * in_doc.items)
            + DOCUMENT * (in_state.documents + 2 * in_doc.documents)
            + ARRAY * (in_state.arrays + 2 * in_doc.arrays)
            + STATE_BYTE * bytes
            + BODY_BYTE * body,
    )
}

/// [`add_fields`] for all fields of a document that has not been decoded.
fn add_raw_fields(
    doc: &RawDocument,
    depth: usize,
    above: usize,
    extent: &mut Extent,
    state: &mut usize,
) -> Option<()> {
    for field in doc {
        let (name, value) = field.ok()?;
        let name = name.as_str().len();
        let path = above + name + if name < 128 { 1 } else { 4 };
        extent.cells += 2;
        extent.names += 3 * depth;
        *state += 3 * path + STATE_OF_A_FIELD;
        if let RawBsonRef::Document(inner) = value {
            add_raw_fields(inner, depth + 1, path, extent, state)?;
        }
    }
    Some(())
}

/// [`count`] for a value that has not been decoded.
fn count_raw(value: RawBsonRef<'_>, in_array: bool, extent: &mut Extent) -> Option<()> {
    match value {
        RawBsonRef::Array(items) => {
            extent.arrays += 1;
            for item in items {
                extent.items += 1;
                count_raw(item.ok()?, true, extent)?;
            }
        }
        RawBsonRef::Document(doc) => {
            extent.documents += usize::from(in_array);
            for field in doc {
                extent.items += usize::from(in_array);
                count_raw(field.ok()?.1, in_array, extent)?;
            }
        }
        _ => {}
    }
    Some(())
}
