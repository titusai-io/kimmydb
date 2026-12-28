//! Catching up a peer whose history has been collected, and repairing one
//! collection on a peer that holds a hole in it.
//!
//! Anti-entropy works by replaying oplog entries, which only reaches back as
//! far as `oplog_retention_secs`. A node joining a cluster older than that
//! window asks for history nobody still has: it receives nothing it can apply,
//! its version vector never advances, and it retries forever. With the default
//! retention that is *any* node added to a cluster more than a day old — which
//! is to say, adding a node to a running cluster.
//!
//! So when a peer asks from below the horizon, it is sent **current state**
//! instead of history: the sender's collection tombstones first, then the
//! collection definitions, then documents in pages — live ones and, by key, the
//! tombstones of deleted ones (ADR-167) — then the sender's coverage.
//! The receiver is caught up when it has all of them.
//!
//! The tombstones come first and that order is load-bearing — a page carrying
//! both a drop and the definition of the life that replaced it must bury before
//! it creates, or the definition is a no-op against the name still standing and
//! the drop then takes it (ADR-162).
//!
//! # Why documents arrive as oplog entries
//!
//! Each snapshot document is applied through the same `apply_remote_in_txn`
//! that replication uses, carrying the stamp the document actually has. That
//! is not a trick to save code — it is what makes the result *correct*:
//!
//! - last-writer-wins still decides, so a receiver that already holds a newer
//!   version of a document keeps it;
//! - secondary indexes are maintained, so the new node can answer index-backed
//!   queries;
//! - unique violations are detected and reported, rather than being smuggled in
//!   through a side door that skips the check.
//!
//! What that path does *not* decide is whether a document belongs to a life of
//! its collection this node has already buried: `apply_remote_in_txn` compares
//! the document against the one standing under its id, and a document from a
//! collection that was dropped has nothing there to lose to. So a page's
//! documents are put to [`Engine::is_history`] first — the predicate the
//! entries path applies, in the one place it is written — and a definition is
//! not recreated over a tombstone this node holds. A snapshot is the sender's
//! current state, not an instruction, and a sender that has not applied a drop
//! yet still serves the collection.
//!
//! Collection definitions are *not* logged. One travels with the incarnation
//! it began at (`CollectionState::created`), which is what a drop is judged
//! against and what this node advertises once it holds it — but not with a
//! place in this node's own history, which it has none of. Inventing one would
//! be worse than omitting it.
//!
//! # A page is one transaction
//!
//! Every document of a page goes into one write transaction, committed once,
//! and not at all when every document on the page lost last-writer-wins here
//! — a page a member already holds must not cost an fsync (ADR-152). The
//! first form of this restore applied one document per transaction, 512 per
//! page, which on a member that already held the documents was hundreds of
//! thousands of transactions taken and released against the single writer for
//! a repair that changed nothing. What has to follow the commit — recording
//! unique violations, publishing to change streams — is done after it, in
//! document order, exactly as a replicated batch's run does (ADR-119).
//! Collection definitions still go through the DDL path with transactions of
//! their own, for the reason ADR-119 gives for a run ending at a schema change.
//!
//! # A snapshot can be of one collection
//!
//! A repair (ADR-148) is planned for *one* collection, and a snapshot scoped
//! to it walks only that collection's key range and sends only its definition
//! — or, when the sender has since dropped it, the drop's stamp, on every page
//! and not the first alone, because a repair runs for as long as the
//! collection takes and the drop lands where it lands. The receiver records
//! the tombstone and the entries it was stopped at become history rather than
//! a stop that repeats. Where the receiver still holds the
//! incarnation that stamp names, it goes with the tombstone: keeping it would
//! leave this node advertising a collection the cluster has agreed is deleted,
//! and re-seeding it onto the members that applied the drop. The
//! whole-database snapshot remains what a member below a peer's retention
//! horizon is served; a scoped one grants no coverage, because coverage is per
//! origin and cannot be scoped to a collection.
//!
//! # A snapshot resumes, and the coverage it grants
//!
//! [`SnapshotProgress`] is what the receiver carries between pages and, since
//! ADR-152, between rounds: a page applied stays applied, and the next round
//! asks for the page after it rather than page one. The coverage a completed
//! whole-database snapshot grants is the sender's vector **as served with the
//! first page**, which the sender reads before that page's documents, and it
//! is recorded only when the final page lands. The first page's, not the
//! last's: a document the sender wrote *behind* the cursor while the snapshot
//! ran is not in the snapshot, and the final page's vector covers its entry —
//! adopting that would witness past an entry this node was never served, the
//! hole ADR-148 exists to close. Every document committed before the first
//! page's vector was read is at or ahead of the cursor when its range is
//! walked, so the first page's vector never claims a document the snapshot
//! did not carry; whatever the sender wrote after it is above that vector and
//! the next round pulls it from the oplog, which is where it still is.

use kimmy_core::Epoch;
use std::fmt;

use kimmy_core::{
    CollectionId, DocId, Hlc, IndexMeta, NodeId, OpKind, OplogEntry, Stamp, VectorConfig,
    VersionVector,
};
use redb::{ReadableDatabase, ReadableTable};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::codec;
use crate::docs::RemoteApplied;
use crate::engine::{Engine, Position, WriterHolder};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::remake::Remade;
use crate::sync::{Memo, Pending};
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// How many of the live rows a document repair left are named in its log line.
pub const LEFT_IDS_NAMED: usize = 10;

/// Documents per page.
///
/// Bounded so a large collection crosses the wire in several frames rather than
/// one the receiver may not have the memory to hold.
pub const SNAPSHOT_PAGE: usize = 512;

/// The bytes one snapshot page holds: the cluster's frame (`MAX_FRAME`, 64 MiB,
/// which asserts this) less 1 MiB, the room `write_frame` needs beyond what is
/// counted here (the tombstone horizon, the message's own framing).
///
/// **What is counted against it.** The page's fixed parts, measured as they will
/// be encoded: the definitions (the first page's), the drops, the sender's
/// vector. Then its rows, in order, each with a bound on its framing: the
/// documents and tombstones, a document's `_id` at the size it crosses in
/// ([`id_wire_len`]). And the cursor the page cuts, at the size its key crosses
/// in ([`cursor_reserve`]): the key of the row it would end at, reserved with
/// each row. [`SNAPSHOT_PAGE`] still caps the documents and tombstones by count
/// (ADR-249).
///
/// **Progress.** A row that does not fit what the page has left goes first on
/// the next page. A row that does not fit a page holding nothing else, its
/// definitions aside, **cannot cross on a page at all**: a document larger than
/// a frame. It is refused, naming it
/// ([`crate::StorageError::SnapshotRowTooLarge`]), rather than sent in a frame
/// `write_frame` refuses; a document that size cannot cross in a window either
/// (its oplog entry is over a frame), and it crosses once it is smaller. On the
/// first page, which carries the definitions, such a row waits for the second.
/// Before this bound a page of 512 documents averaging over 128 KiB was over a
/// frame, and its pull failed for good (v0.51.0).
pub const SNAPSHOT_PAGE_BYTES: usize = 63 * 1024 * 1024;

/// What a document on a page costs beyond its body and its `_id` as it
/// crosses ([`id_wire_len`]): its collection and stamp, the `_id`'s variant, the
/// field names and their framing, a bound and not a measure.
///
/// Measured (`the_row_overheads_bound_the_encoding`'s shapes, BSON through
/// `serialize_to_vec`, so the stamp's epoch is an 18-byte binary, 30 bytes in a
/// frame): at most 186 across the `_id` kinds, 156 before the stamp had an epoch,
/// against 160 then. The slack of 4 is kept.
pub(crate) const DOCUMENT_OVERHEAD: usize = 190;

/// What a tombstone on a page costs beyond its key (sent as bytes), likewise;
/// 168 measured at the widest collection id and stamp, 138 before the stamp had
/// an epoch, against 160 then. The slack of 22 is kept.
pub(crate) const TOMBSTONE_OVERHEAD: usize = 190;

/// What the cursor a page cuts costs beyond its key as it crosses: its
/// collection and its framing, a bound.
pub(crate) const CURSOR_OVERHEAD: usize = 256;

/// The bytes `n` bytes cross in when serde writes them as a sequence, which it
/// does for a `Vec<u8>` without `serde_bytes`: a BSON array of `int32`s, each an
/// element of a type byte, its decimal index as a C string and four bytes, about
/// ten bytes a byte. So crosses a cursor's key ([`SnapshotCursor::after_key`]);
/// the wire is left as it is.
pub(crate) fn byte_array_wire_len(n: usize) -> usize {
    // The array's length and its terminator, and each element's type byte, the
    // index's terminator and the int32.
    let mut total = 5 + 6 * n;
    // And each index's digits: one each below 10, two below 100, and so on.
    let (mut start, mut end, mut digits) = (0usize, 10usize, 1usize);
    while start < n {
        total += (end.min(n) - start) * digits;
        start = end;
        end = end.saturating_mul(10);
        digits += 1;
    }
    total
}

/// What a document's `_id` costs on a page as it crosses, a bound: a binary one
/// is its bytes and at most 32 more for the subtype and framing, a string its
/// bytes and their length and terminator, every other kind at most 32 bytes. The variant's
/// name and framing are in [`DOCUMENT_OVERHEAD`].
pub(crate) fn id_wire_len(id: &DocId) -> usize {
    match id {
        DocId::Binary { bytes, .. } => bytes.len() + 32,
        DocId::String(text) => text.len() + 5,
        _ => 32,
    }
}

/// What a page's row for a live document costs, a bound: a body of `body` bytes and a merge state of `state`.
pub(crate) fn document_wire_len(body: usize, state: usize, id: &DocId) -> usize {
    body + state + id_wire_len(id) + DOCUMENT_OVERHEAD
}

/// What a page's row for a tombstone costs, likewise, with a key of `key` bytes.
pub(crate) fn tombstone_wire_len(key: usize, state: usize) -> usize {
    key + state + TOMBSTONE_OVERHEAD
}

/// How many leading bytes of a binary or string `_id` its name carries.
const ID_NAME_PREFIX: usize = 24;

/// An `_id` named by its kind, its length and its first bytes, for an error
/// text or a log line: the refusal of a row whose `_id` is megabytes long is
/// sent to the requester and logged every round, so it never carries the id
/// itself. At most a few hundred bytes whatever the id; the same id always
/// gives the same name.
pub(crate) fn id_name(id: &DocId) -> String {
    match id {
        DocId::Binary { subtype, bytes } => {
            let shown = &bytes[..bytes.len().min(ID_NAME_PREFIX)];
            let hex: String = shown.iter().map(|byte| format!("{byte:02x}")).collect();
            let more = if shown.len() < bytes.len() { "..." } else { "" };
            format!(
                "binary _id of subtype {subtype} and {} bytes starting {hex}{more}",
                bytes.len()
            )
        }
        DocId::String(text) => {
            let mut end = 0;
            for (at, c) in text.char_indices() {
                if at + c.len_utf8() > ID_NAME_PREFIX {
                    break;
                }
                end = at + c.len_utf8();
            }
            let more = if end < text.len() { "..." } else { "" };
            format!("string _id of {} bytes starting {:?}{more}", text.len(), &text[..end])
        }
        other => format!("_id {other:?}"),
    }
}

/// What the cursor a page cuts after a row whose key is `key` bytes long costs
/// it, a bound: the key crosses as an array of `int32`s, and so does the key the
/// snapshot ends at (`until` bytes; 0 when it has none), with its field.
pub(crate) fn cursor_reserve(key: usize, until: usize) -> usize {
    CURSOR_OVERHEAD
        + byte_array_wire_len(key)
        + UNTIL_FIELD_OVERHEAD
        + byte_array_wire_len(until)
        + CARRY_FIELD_OVERHEAD
}

/// The cursor at the start of the document walk, with no carry left: what the page that ends the carry names for the next page to begin the
/// documents. The walk resumes strictly after the cursor's key, and no stored key is empty, so the cursor (collection 0, an empty key) reads
/// as before the first row of the first collection, whether or not a collection of id 0 exists.
fn doc_start() -> SnapshotCursor {
    SnapshotCursor {
        collection: CollectionId(0),
        after_key: Vec::new(),
        until_key: None,
        carry: Carry::Done,
    }
}

/// The `carry` field's name, type byte and framing in a cursor that cuts a document walk, which is a bare `"Done"`: a bound.
const CARRY_FIELD_OVERHEAD: usize = 32;

/// The `until_key` field's name, type byte and framing in a cursor, a bound.
const UNTIL_FIELD_OVERHEAD: usize = 32;

/// What applying a snapshot page does (ADR-148, ADR-152, and the repair of a
/// confirmed digest finding).
///
/// Carried by the pull's [`SnapshotProgress`] and never stored with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SnapshotPolicy {
    /// Everything a page can do: collections and their definitions, the vector
    /// state, the carried collection and index drops, and the documents. The
    /// whole-database catch-up and the count half's scoped repair.
    #[default]
    All,
    /// **Documents only**, and of those only what this member can judge by
    /// itself. A row is applied over a row this member already holds (live or a
    /// tombstone) and only if strictly newer; an id this member holds nothing
    /// for is counted `left` and nothing is written, a tombstone for it
    /// included (no bare tombstone). Every other part of the page is skipped, so
    /// a page can never create an index, change a configuration, drop anything
    /// or plan a shadow repair through this route. Never persists, resumes or
    /// forgets a stored cursor; grants nothing.
    Converge,
    /// **The first page only, and of it only the plain indexes this member lacks**
    /// (repair design section 12): the definition repair builds at most one plain index
    /// by name that a peer holds and this member lacks, if every clause of the table
    /// admits it. Documents, drops and the vector state are ignored. Never persists,
    /// resumes or forgets a stored cursor; grants nothing.
    Definitions,
}

/// Where a snapshot left off, so it can resume rather than restart.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotCursor {
    /// `CollectionId`, not a bare `u64`: BSON has no unsigned 64-bit type, and
    /// half of all derived ids sit above `i64::MAX`. A bare integer here made
    /// every snapshot page naming such a collection unencodable, so a node
    /// beyond a peer's retention horizon — the only case a snapshot serves —
    /// could never catch up. Same defect as ADR-031's, on the other wire type.
    pub collection: CollectionId,
    /// Encoded document key; the next page starts strictly after it.
    pub after_key: Vec<u8>,
    /// For a snapshot of one collection: the last key the collection held when the first
    /// page was served, which every later page stops at. A pull that goes on for rounds
    /// would otherwise walk every key written ahead of its cursor and, under sustained
    /// inserts at the tail of the key range, never reach the end, advancing every round and
    /// so holding the peer's one repair slot for ever. What is written after the first page
    /// reaches the receiver by entries (a scoped snapshot grants no coverage). `None` for a
    /// whole-database snapshot, and for a collection that had no rows. The sender sets it
    /// and every cursor it returns carries it back: the receiver stores the cursor whole.
    pub until_key: Option<Vec<u8>>,
    /// For a whole-database snapshot: where the CARRY stands, the rows of the sender's names table and base options that ride the first
    /// pages, before the documents (ADR-272). [`Carry::At`] while carry rows remain to be sent, and the cursor then names no
    /// document (the document walk begins when the carry is done); [`Carry::Done`] once they are all sent, on every cursor that cuts the
    /// document walk, and always on a scoped page.
    ///
    /// REQUIRED, and not an `Option`: serde reads a missing `Option` as `None`, so a cursor written before the carry existed, a stored
    /// progress record among them, would have read as a carry that is done and resumed the pull past the rows it never received. As a
    /// two-variant enum with no default, a cursor that does not name its carry does not decode, and a stored record that does not decode
    /// is read as none: the pull starts again from its first page (`stored_snapshot_scope`, `snapshots_to_resume`).
    ///
    /// It is a part of this cursor, and not a second one beside it, so that the one cursor a pull holds (`SnapshotProgress::after`, which
    /// a page's request carries back whole and a restart stores whole) is the whole of where the pull stands; a snapshot is complete
    /// when the page's cursor is `None`, which is when both walks are done.
    pub carry: Carry,
}

/// Where the carry of a snapshot cursor stands: sent whole, or resuming after a row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Carry {
    /// Every row of the carry has been sent.
    Done,
    /// The carry resumes strictly after this row.
    At(CarryCursor),
}

/// Where the carry of a whole-database snapshot stands: after the row at `after_key` of the table `table`. Tables are walked in tag order
/// and each in key order, so a cursor names one row and the next page resumes strictly after it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarryCursor {
    /// The table the row is of: [`CARRY_NAMES`] or [`CARRY_OPTIONS`].
    pub table: u8,
    /// The row's key in that table (empty before the first row of the table).
    pub after_key: Vec<u8>,
}

/// The tag of the register stages table (`REGISTER_STAGES`) on the wire.
pub const CARRY_REGISTER_STAGES: u8 = 1;
/// The tag of the in-effect register events table (`REGISTER`) on the wire.
pub const CARRY_REGISTER_EVENTS: u8 = 2;
/// The tag of the parked register events table (`REGISTER_INFO`) on the wire.
pub const CARRY_REGISTER_PARKED: u8 = 3;
/// The tag of the drop facts table (`DROP_FACTS`) on the wire.
pub const CARRY_DROP_FACTS: u8 = 4;
/// The tag of the register drop rows table (`REGISTER_DROPS`) on the wire.
pub const CARRY_REGISTER_DROPS: u8 = 5;
/// The tag of the names table (`REGISTER_NAMES`) on the wire. The wire's own, not the backup's.
pub const CARRY_NAMES: u8 = 6;
/// The tag of the base options table (`COLLECTION_BASE_OPTIONS`) on the wire.
pub const CARRY_OPTIONS: u8 = 7;
/// The tag of a swap's loss records waiting for their physical's burial (`OUT_LOSS_PENDING`) on the wire. Walked before the records in
/// effect: a burial on the sender between two pages moves a row from this table to that one, which the walk then still reaches.
pub const CARRY_OUT_LOSS_PENDING: u8 = 8;
/// The tag of a swap's loss records in effect (`OUT_LOSS_RECORDS`) on the wire.
pub const CARRY_OUT_LOSS_RECORDS: u8 = 9;
/// The tag of the page versions this member keeps of a buried physical (`OUT_RETAINED_VERSIONS`) on the wire.
pub const CARRY_OUT_RETAINED: u8 = 10;
/// The tag of the entries this member keeps as never applied that are writes to a physical a register event superseded, on the wire:
/// the oplog's own key and value.
pub const CARRY_OUT_KEPT_ENTRY: u8 = 11;

/// Whether a carry wire tag belongs to the portion that stays staged until the grant: the register and its facts, and a swap's loss
/// records, waiting or in effect, which the grant judges by what it covers.
pub(crate) const fn is_register_carry_tag(tag: u8) -> bool {
    (tag >= CARRY_REGISTER_STAGES && tag <= CARRY_REGISTER_DROPS)
        || tag == CARRY_OUT_LOSS_PENDING
        || tag == CARRY_OUT_LOSS_RECORDS
        || tag == CARRY_OUT_RETAINED
        || tag == CARRY_OUT_KEPT_ENTRY
}

/// Whether a carry wire tag is a version of a buried physical's document (a page's version kept, or an entry kept as never applied): the
/// rows of a pull that can be as many as a member keeps of a late load, so a grant reads them from the stage a chunk at a time and never
/// all at once.
pub(crate) const fn is_version_carry_tag(tag: u8) -> bool {
    tag == CARRY_OUT_RETAINED || tag == CARRY_OUT_KEPT_ENTRY
}

/// On a scoped snapshot request for an id owned by the swap register, what kind of register id
/// it is: a swapped identity (where covered writes are history) or a stage/recreation physical
/// (where the answer carries its creation stamp and whether the sender holds it parked, and never
/// marks covered writes as history).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScopedRegisterAnswer {
    /// The requested id is the identity of a swapped name.
    Identity,
    /// The requested id is a stage's or recreation's physical.
    Physical {
        /// The stage's creation stamp or the recreation's `Create` event stamp.
        created: Stamp,
        /// Whether the sender holds that event parked (`false` for stages).
        parked: bool,
        /// For a recreation physical, its logical collection id; `None` for a stage physical.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        recreation_logical: Option<CollectionId>,
    },
}

/// A fact brought by a page of a whole-database pull, recorded as part of the pull's stored
/// progress (`SNAPSHOT_PROGRESS`) so it outlives `merge_carry` and restarts, and is cleared at
/// the pull's grant, on restart from page one, or when the pull is forgotten.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CarriedFactNote {
    /// Canonical identity of the carried register fact.
    pub fact: crate::register_detector::RegisterFact,
    /// Whether the sender held this fact parked (`REGISTER_INFO`).
    pub parked: bool,
}

/// Stored live reasons keeping a whole-database pull's cursor (`SNAPSHOT_PROGRESS`) alive.
///
/// A stored cursor is forgotten once none of its live reasons stands (and the peer does not owe
/// replay). Persisted on [`SnapshotProgress`] so reasons survive restarts.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorLiveReasons {
    /// Set only by an ordinary window ask's `BeyondHorizon` refusal off the wire (never by a
    /// replay refusal or a planned repair's own refusal). Cleared only when the cursor itself ends.
    #[serde(default)]
    pub by_refusal: bool,
    /// IDs of the exact pending register repair records this peer's pull was planned for.
    /// Discharged IDs are removed in the discharging grant's transaction.
    #[serde(default)]
    pub register_record_ids: Vec<u64>,
    /// Hidden physical collection id for a count-repair whole pull.
    #[serde(default)]
    pub count_repair_hidden_collection: Option<CollectionId>,
}

impl CursorLiveReasons {
    /// Whether any stored live reason is currently set on this cursor.
    pub fn any_stored(&self) -> bool {
        self.by_refusal
            || !self.register_record_ids.is_empty()
            || self.count_repair_hidden_collection.is_some()
    }
}

/// Default rows per bounded write transaction during chunked register carry apply.
const REGISTER_APPLY_CHUNK: usize = 256;

/// Bounded retry count for the post-grant database tombstone sweep.
const POST_GRANT_SWEEP_ATTEMPTS: usize = 3;

/// One row of the carry, as its table stores it: a page lists them by table and key, and the receiver judges them whole when the join
/// completes (`SnapshotPage::carried`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CarriedRow {
    /// The table the row is of: [`CARRY_NAMES`] or [`CARRY_OPTIONS`].
    pub table: u8,
    pub key: serde_bytes::ByteBuf,
    pub value: serde_bytes::ByteBuf,
}

/// `collection/hex-key`, for a log line that says where a snapshot stands.
impl fmt::Display for SnapshotCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/", self.collection)?;
        for byte in &self.after_key {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

/// A collection's definition, without its documents.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CollectionState {
    pub db: String,
    pub name: String,
    pub indexes: Vec<IndexMeta>,
    pub vector: Option<VectorConfig>,
    /// The stamp of the create that produced this incarnation *at its
    /// origin* (`CollectionMeta::created`), which the receiver restores it
    /// under and judges its own tombstone against.
    ///
    /// Without it a restored collection's `created` was the receiver's clock
    /// at apply time — later than the incarnation truly began, so a drop that
    /// legitimately followed the create was judged to predate it and ignored
    /// (`sync::apply_ddl`), and the incarnation advertised to a peer's
    /// divergence check looked newer than the tombstone that peer holds for
    /// it. Both are the same resurrection through different doors.
    ///
    pub created: Hlc,
    /// The stamp of the latest change to `vector`: a configuration, a change of it,
    /// or turning it off (`CollectionMeta::vector_changed`, ADR-226).
    ///
    /// `vector` is a presence only, so a page could say "configured" and not "turned
    /// off": a member holding the configuration kept it, and a completed snapshot's
    /// grant meant the entry that turned it off was never served again. With the
    /// stamp, "off at s" is a dated fact, and a receiver applies it when it is newer
    /// than its own and the sender's coverage names it (ADR-163). `None` when the
    /// collection's vector configuration was never changed: a page without one
    /// never overrides a stamped local value.
    pub vector_changed: Option<Stamp>,
    /// The sender's incarnation floor for this life (`CollectionMeta::incarnation_floor`):
    /// the drop it was created after. The one fact on a page that tells a life made
    /// after a drop from a life made by another member at the same time with no drop
    /// between, which `created` alone cannot: with the drop's tombstone aged out on the
    /// sender, the receiver holding the life before had nothing to learn the first from
    /// (ADR-235). `None` for a life with no floor, which a receiver reads as no
    /// evidence, so nothing is buried.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub incarnation_floor: Option<Hlc>,
    /// The sender's definition floor for this physical (`CollectionMeta::definition_floor`; ADR-272, decision 6): the `hlc` at or
    /// below which a definition belongs to an earlier life of the name. A receiver adopts it only when the sender's coverage names it
    /// (ADR-163), into its own definition floor and never into the incarnation floor, which refuses documents. `None` for a physical that
    /// replaced nothing, and from a sender that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub definition_floor: Option<Hlc>,
    /// The creation of a stage (`CollectionMeta::stage`: the stamp of its creation entry and its deadline; ADR-272, decisions 4 and 9;
    /// Q6.6). A receiver that makes the collection from this state writes the stage's row in the same transaction as the
    /// collection, as the creation arm does, so no member holds a stage it has no creation row for. `None` for an ordinary collection,
    /// and from a sender that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<kimmy_core::StageMeta>,
    /// The collection's validator (`CollectionMeta::validator`, ADR-257), absent when it
    /// has none. Absent on a page from a sender that never had one, and also when the
    /// sender removed it: `validator_changed` says which.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validator: Option<kimmy_core::ValidatorSpec>,
    /// The stamp of the latest change to `validator`, as `vector_changed` is for the
    /// vector configuration (ADR-226): "off at s" is a dated fact a receiver applies
    /// when it is newer than its own and the sender's coverage names it (ADR-163).
    /// `None` when the validator was never changed: a page without one never overrides
    /// a stamped local value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validator_changed: Option<Stamp>,
    /// The collection's summary configuration (`CollectionMeta::summary`, ADR-290).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<kimmy_core::SummaryConfig>,
    /// The stamp of the latest change to `summary`, following the same LWW semantics as
    /// `vector_changed` and `validator_changed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_changed: Option<Stamp>,
    /// The collection's merge policy (`CollectionMeta::merge_policy`), fixed at creation. No
    /// serde default: a page without it does not decode.
    pub merge_policy: kimmy_core::MergePolicy,
    /// The creation the policy came from (`CollectionMeta::merge_policy_at`), so a receiver
    /// holding another creation of the name settles on the later one. `None` reads as `created`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub merge_policy_at: Option<Hlc>,
    /// The collection's join retention `R` (`CollectionMeta::join_retention_ms`), carried with the
    /// creation it belongs to, so a member that takes the collection by snapshot holds the creator's
    /// value and never its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub join_retention_ms: Option<u64>,
    /// The collection's loss limits (`CollectionMeta::loss_limits`), carried with the creation as `R` is.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss_limits: Option<kimmy_core::LossLimits>,
    /// Whether the collection is append-only (`CollectionMeta::append_only`), carried with the creation.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub append_only: bool,
}

impl From<CollectionMeta> for CollectionState {
    fn from(meta: CollectionMeta) -> Self {
        CollectionState {
            db: meta.db,
            name: meta.name,
            indexes: meta.indexes,
            vector: meta.vector,
            created: meta.created,
            vector_changed: meta.vector_changed,
            incarnation_floor: meta.incarnation_floor,
            definition_floor: meta.definition_floor,
            stage: meta.stage,
            validator: meta.validator,
            validator_changed: meta.validator_changed,
            summary: meta.summary,
            summary_changed: meta.summary_changed,
            merge_policy: meta.merge_policy,
            merge_policy_at: meta.merge_policy_at,
            join_retention_ms: meta.join_retention_ms,
            loss_limits: meta.loss_limits,
            append_only: meta.append_only,
        }
    }
}

/// Whether a time that carries no origin is named by a page's `versions`: some origin's
/// coverage reaches it (ADR-163).
pub(crate) fn hlc_is_named(hlc: Hlc, versions: &VersionVector) -> bool {
    versions.iter().any(|(_, covered)| hlc <= covered)
}

/// The latest definition a page's state names (an index's creation, a vector configuration, a validator change) that the sender's
/// coverage names: the fact a collection gone here may be made again for. A state's own `created` is not one: it is the life's
/// creation, and the options row says what that life began as.
fn state_fact(state: &CollectionState, versions: &VersionVector) -> Option<Hlc> {
    state
        .indexes
        .iter()
        .filter_map(|index| index.created)
        .chain(state.vector_changed)
        .chain(state.validator_changed)
        .chain(state.summary_changed)
        .map(|stamp| stamp.hlc)
        .filter(|hlc| hlc_is_named(*hlc, versions))
        .max()
}

/// One document, as it currently stands.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotDoc {
    /// See [`SnapshotCursor::collection`] for why this is not a `u64`.
    pub collection: CollectionId,
    pub id: DocId,
    pub stamp: Stamp,
    /// Always `Some` on a page a sender builds.
    ///
    /// A deleted document does **not** travel as a `SnapshotDoc`: a tombstone
    /// has no `_id` to put in `id`, so it travels by key in
    /// [`SnapshotPage::deleted_documents`] instead (ADR-167). This field is
    /// `Option` because the record it is built from is, and an older receiver
    /// reads `None` here as a tombstone for `id` — which is why a tombstone
    /// must never be sent in this shape with a placeholder id.
    ///
    /// Binary rather than serde's default array-of-int32s, for the reason on
    /// [`kimmy_core::OplogEntry::body`]. It matters at least as much here: a
    /// snapshot is a whole collection by definition, so this is the largest
    /// thing the cluster ever sends.
    #[serde(with = "serde_bytes")]
    pub body: Option<Vec<u8>>,
    /// The merged state of a document of a `field` collection, in the compact form: what the receiver
    /// joins (the body is the document that state renders). `None` for a `document` collection's.
    /// Left out of the wire form when `None`, so a page of document collections is the bytes it was.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "serde_bytes")]
    pub meta: Option<Vec<u8>>,
}

/// One deleted document, as the sender's walk found it: by **key**, because a
/// tombstone keeps no body and `keyenc` is one-way, so there is no `_id` to
/// send. See [`SnapshotPage::deleted_documents`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotTombstone {
    /// See [`SnapshotCursor::collection`] for why this is not a `u64`.
    pub collection: CollectionId,
    /// The encoded document key the tombstone is stored under.
    #[serde(with = "serde_bytes")]
    pub key: Vec<u8>,
    /// The stamp of the delete.
    pub stamp: Stamp,
    /// The merged state a deleted document of a `field` collection keeps (the delete and its
    /// context), as it is stored; `None` for a collection of any other policy, whose tombstone is
    /// a stamp and the `_id`. A `field` tombstone without it is not a valid row.
    #[serde(default, skip_serializing_if = "Option::is_none", with = "serde_bytes")]
    pub meta: Option<Vec<u8>>,
    /// The `_id` of the deleted document, which its tombstone keeps whatever its collection's policy (the key is one-way and
    /// the merge state keeps none): a member that holds the document only as this tombstone can still name it. `None` for a
    /// tombstone written before tombstones kept it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<DocId>,
}

/// The write a page's document is, as the entry the sender would have served it as.
fn page_version(document: &SnapshotDoc) -> OplogEntry {
    OplogEntry {
        stamp: document.stamp,
        kind: OpKind::Replace,
        collection: document.collection,
        doc_id: Some(document.id.clone()),
        body: document.body.clone(),
        meta: document.meta.clone(),
    }
}

/// A delete a received page carries, as the receiver's paths work with it.
///
/// Only [`CarriedDelete::of_page`] makes one.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CarriedDelete {
    collection: CollectionId,
    /// The stored key.
    key: Vec<u8>,
    stamp: Stamp,
    /// The state a `field` document's delete keeps.
    meta: Option<Vec<u8>>,
    /// The `_id` its tombstone kept at the sender, if it kept one.
    id: Option<DocId>,
}

impl CarriedDelete {
    /// The page's carried deletes.
    fn of_page(page: &SnapshotPage) -> Vec<Self> {
        page.deleted_documents
            .iter()
            .map(|tombstone| CarriedDelete {
                collection: tombstone.collection,
                key: tombstone.key.clone(),
                stamp: tombstone.stamp,
                meta: tombstone.meta.clone(),
                id: tombstone.id.clone(),
            })
            .collect()
    }
}

/// What restoring a collection a page defines came to, or one step of it.
enum Restored {
    /// Done, with this many definitions the node could not take and skipped.
    Done(usize),
    /// The collection went while its definitions were being restored. The page stops there
    /// ([`SnapshotApplied::overtaken`]).
    Gone,
}

/// What applying one snapshot page did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotApplied {
    /// Documents the page wrote — those that won last-writer-wins here —
    /// deletes it applied included (ADR-167).
    pub applied: usize,
    /// Index definitions on the page this node's documents refused and it
    /// skipped (ADR-123). Folded into `SyncOutcome::ddl_refused` by the
    /// transport, so a refusal reached through a snapshot is counted where
    /// one reached through the oplog is.
    pub ddl_refused: usize,
    /// Documents and deletes on the page that address a life of their collection this
    /// node has buried — `Engine::is_history`, the predicate the entries
    /// path applies — plus those whose collection the page tried and failed
    /// to recreate over a tombstone held here.
    ///
    /// Logged by the transport rather than folded into the round's outcome:
    /// it is what tells a repair that wrote nothing because everything on it
    /// was already buried from one that is stalling, and reading it as the
    /// round's `superseded` would count on this route only part of what that
    /// name counts on the entries path (a last-writer-wins loser is not
    /// counted here — a page a member already holds is the ordinary case for
    /// a repair, and it is not news).
    pub superseded: usize,
    /// The vector shadows of collections the page's definitions left
    /// configured here, that this node does not hold and the page did not
    /// carry (ADR-178). A page creates no shadow: the shadow is its own
    /// collection, with its own `created` and its own documents, and minting
    /// one here would give it this node's clock. A scoped snapshot of a
    /// configured collection carries only that collection, so the transport
    /// plans a scoped snapshot of each shadow named here from the same peer.
    pub shadows_missing: Vec<CollectionId>,
    /// The vector shadows the page carried and restored nothing of, because
    /// the collection each serves is absent here under a tombstone newer
    /// than the shadow's `created` (ADR-178): the page's sender is behind on
    /// that drop, and restoring the shadow would leave it parentless here
    /// (ADR-138). The transport cancels a repair still queued for each.
    pub shadows_orphaned: Vec<CollectionId>,
    /// Under [`SnapshotPolicy::Converge`]: the rows of the page (live or
    /// tombstone) this node held nothing for, which the policy does not write.
    /// Always 0 under `All`.
    pub left: usize,
    /// Under [`SnapshotPolicy::Converge`]: the ids of the first ten live rows this page left,
    /// for the line that tells the operator which rows the rule is about.
    pub left_ids: Vec<DocId>,
    /// Under [`SnapshotPolicy::Converge`]: the **tombstone** rows of the page this node
    /// held nothing for. They are digest-invisible (the digest folds live records only),
    /// travel by key with no `_id`, and cannot be named, so they are counted apart from
    /// `left` and never raise the operator warning. Always 0 under `All`.
    pub left_tombstone: usize,
    /// Under [`SnapshotPolicy::Converge`]: the live rows this node held nothing for and
    /// wrote because they are **young** (newer than every tombstone cutoff either member
    /// of the pair has applied, design section 13): the lost inserts the pull closed.
    /// Not counted in `applied`. Always 0 under `All`.
    pub created: usize,
    /// Under [`SnapshotPolicy::Converge`]: of `applied`, the rows (documents and deletes)
    /// stamped **at or below the cut of the finding that planned the pull**: the ones
    /// ordinary replication would not have delivered. A repair's progress is these and
    /// `created_at_cut`, and not the rest, which under live writes are tail rows the
    /// ordinary route also brings. Always 0 under `All`.
    pub applied_at_cut: usize,
    /// Under [`SnapshotPolicy::Definitions`]: what the page's indexes came to. All zero
    /// under every other policy.
    pub definitions: crate::definition_repair::DefinitionRestore,
    /// Under [`SnapshotPolicy::Definitions`]: the first ten indexes the page left, as
    /// `name (kind)`, for the line that tells the operator which kind each one is. Empty
    /// for a skip that names no index (the collection is gone, or the life was buried).
    pub definitions_left: Vec<String>,
    /// Under [`SnapshotPolicy::Converge`]: of `created`, those at or below the cut.
    pub created_at_cut: usize,
    /// Under [`SnapshotPolicy::Converge`] and [`SnapshotPolicy::Definitions`]: the first page's
    /// life of the collection followed a drop this member has not taken, which reaches the life
    /// standing here (`sync::page_floor_reaches_the_standing_life`, with the sender's floor named by its own
    /// coverage): its rows and its indexes belong to a life this member has not buried yet.
    /// Nothing was applied and the pull ends; the count kind's snapshot buries it (ADR-235).
    pub history: bool,
    /// Under [`SnapshotPolicy::Converge`]: the page said the sender no longer
    /// holds the collection (`SnapshotPage::dropped`). Nothing was applied and
    /// the progress did not move; the repair is abandoned, not applied.
    pub sender_dropped: bool,
    /// A collection the page defines that this node cannot create yet,
    /// because a drop of an earlier collection of that name still has rows
    /// under its id (ADR-189). The page applied nothing past its drops,
    /// `progress` did not move, and the drop purger has been asked to take
    /// the id next: the same page is asked for again in a later round.
    pub purge_pending: Option<CollectionId>,
    /// A collection the page defines that went while the page was restoring its
    /// definitions (ADR-257): a drop committed in between. The page applied
    /// nothing past that point, `progress` did not move, and the same page is
    /// asked for again in a later round, which judges it from its top. Not a
    /// purge wait: there may be nothing to purge.
    pub overtaken: Option<CollectionId>,
    /// A document of a `field` collection on the page whose clock is more than
    /// `max_clock_skew_secs` ahead of this member's physical clock (U1). The page was rolled back
    /// whole: nothing on it was applied, `progress` did not move, and no coverage was granted. It is
    /// a stop, never a skip: the same page is asked for again in a later round and applies once the
    /// document is due. Not an error, because the peer is not at fault.
    pub clock_refused: Option<crate::clock_bound::ClockStop>,
    /// On a whole-database pull: the last page found a stage its sender lists as not alive, created within the grant, that this member's
    /// own tests did not bury (held and alive after the passes, or held none of) while the carry holds an event of the stage's name
    /// stamped above the grant: the sender buried the stage after the first page read it, by an event the grant does not cover. The page
    /// was rolled back whole (no carry, no grant, no burial), the progress is reset to page one, and the pull asks again from the
    /// first page (ADR-272, decision 9). 1 on that page and 0 on every other. Read by the puller, which counts it.
    pub restarts: usize,
    /// On a scoped pull: the sender's register answer when the requested id belongs to the swap
    /// register (`Identity` or `Physical`). `None` for ordinary collections and whole pulls.
    pub register_answer: Option<ScopedRegisterAnswer>,
    /// On a completed whole-database pull: pending register repair record IDs discharged in the
    /// grant's transaction. Empty on non-final pages or scoped pulls.
    pub discharged_register_records: Vec<u64>,
}

/// What a test's hook on a sender's page reader is called with: the engine, and the cursor the page is asked after.
#[cfg(any(test, feature = "test-hooks"))]
pub type SnapshotReaderHook = dyn Fn(&Engine, Option<&SnapshotCursor>) + Send + Sync;

/// The register a whole-database snapshot carries on its LAST page (ADR-272, decisions 4 and 6): the sender's events in
/// effect, every stage row and the post-drop rows, as the tables hold them (raw, by id: a register row does not carry its name). Never
/// the events ahead of their position (REGISTER_INFO): a parked event is above the sender's own coverage, and no page names an entry
/// above its sender's coverage. The receiver holds every event to the grant it recorded from the first page and puts the rest in effect in
/// the last page's transaction, in the order the register's door needs (stage rows, events, post-drop rows, the grant, the settle pass).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RegisterCarry {
    /// `REGISTER` rows: key = the logical name's id (8) then the stamp's key (44), value = the event.
    pub events: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>,
    /// `REGISTER_STAGES` rows: key = the stage's id (8), value as the table stores it.
    pub stages: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>,
    /// `REGISTER_POST` rows: key = the logical name's id (8), value = the row.
    pub posts: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>,
    /// The ids (8 bytes each) of the stage rows above whose collection is NOT alive on the sender (ADR-272, decision 9): a
    /// stage it buried, or never held. The receiver asks its own tests about each, and takes nothing else from the sender.
    #[serde(default)]
    pub not_alive: Vec<serde_bytes::ByteBuf>,
    /// Newest in-effect `REGISTER` event stamp per logical name of any stage in `not_alive`, so
    /// the receiver can still detect a stage buried above page 1's grant after the carry walk.
    #[serde(default)]
    pub not_alive_events: Vec<(CollectionId, Stamp)>,
    /// `OUT_LATE_FROM` rows read in the same single read transaction as the last-page register
    /// carry and `tombstone_horizon`: `(physical_id_be_bytes, encoded LateFrom with walk cleared)`.
    /// Optional on the wire so cluster protocol 7 stays unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub late_from: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)>,
}

/// What a row of the carry costs on the wire besides its key and value: the array that holds the pair and the two binary headers. A bound,
/// as [`DOCUMENT_OVERHEAD`] is for a document.
pub(crate) const CARRY_ROW_FRAME: usize = 32;
/// What a row of the names and options carry (a [`CarriedRow`]) costs on the wire besides its key and value, a bound the sender counts
/// its page against. Its own, and not [`CARRY_ROW_FRAME`], which was sized for the register carry's bare pairs: a `CarriedRow` is a
/// three-field struct in an array, so it also costs its index as text in the array (up to 6 digits in a page of at most 64 MiB), the
/// document's frame, and the name, type and length of its three fields. Measured against the real encoding at the widest index by
/// `the_carried_row_overhead_bounds_the_encoding`.
pub(crate) const CARRIED_ROW_FRAME: usize = 64;
/// What the carry costs besides its rows: its three lists and the field that holds it.
pub(crate) const CARRY_FRAME: usize = 64;

impl RegisterCarry {
    /// The bytes the carry takes on a page, as the sender measures it: the length of every key and value, a frame for each row and one
    /// for the carry.
    pub fn encoded_len(&self) -> usize {
        let rows = |rows: &[(serde_bytes::ByteBuf, serde_bytes::ByteBuf)]| -> usize {
            rows.iter().map(|(key, value)| key.len() + value.len() + CARRY_ROW_FRAME).sum()
        };
        let ids: usize = self.not_alive.iter().map(|id| id.len() + CARRY_ROW_FRAME).sum();
        let newest: usize = self.not_alive_events.len() * (8 + Stamp::KEY_LEN + CARRY_ROW_FRAME);
        CARRY_FRAME
            + rows(&self.events)
            + rows(&self.stages)
            + rows(&self.posts)
            + rows(&self.late_from)
            + ids
            + newest
    }
}

/// One page of a snapshot.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotPage {
    /// Collection definitions. Sent with the first page only: every
    /// collection for a whole-database snapshot, the one collection for a
    /// scoped one — or none, when the sender no longer holds it.
    pub collections: Vec<CollectionState>,
    pub documents: Vec<SnapshotDoc>,
    /// Where to resume, or `None` when the snapshot is complete.
    pub next: Option<SnapshotCursor>,
    /// The sender's coverage, read before this page's documents. A
    /// whole-database snapshot grants the vector served with its *first*
    /// page, and only once the final page has landed — see the module docs
    /// for why that vector and not the last one. A scoped snapshot grants
    /// none.
    pub versions: VersionVector,
    /// For a snapshot of one collection the sender no longer holds: the
    /// stamp of its drop, when a tombstone still records it.
    ///
    /// On **every** page of a scoped snapshot, not the first alone: the drop
    /// can land between two pages of a repair that runs for minutes, and a
    /// resumed page that could not carry it left the receiver holding a
    /// partial copy of the dropped incarnation and calling the pull complete.
    /// A whole-database snapshot carries its drops in `dropped_collections`
    /// instead: this field names one collection, and that route has to deny
    /// many.
    ///
    /// `None` on a whole-database page and when the collection is not dropped
    /// (ADR-152).
    pub dropped: Option<Stamp>,
    /// For a whole-database snapshot: every collection tombstone the sender
    /// holds, so the page conveys **absence** and not only presence.
    ///
    /// `collections` says what the sender still has. Nothing on the page used
    /// to say what it had and deleted, so a collection the receiver held and
    /// the sender had dropped survived the snapshot — and, because completing
    /// one grants the receiver coverage of the sender's history, the
    /// `DropCollection` entry was never served to it afterwards either. The
    /// collection stayed live, served and writable, on one member only, with
    /// nothing reporting the disagreement. See ADR-162.
    ///
    /// On **every** page, not the first alone, for the reason ADR-152 found
    /// for the scoped route: a drop can land between two pages of a snapshot
    /// that runs for minutes, and a page that could not carry it would leave
    /// the receiver holding a collection the sender deleted while the transfer
    /// was in flight. The list is bounded by `tombstone_retention_secs`, which
    /// is what makes re-sending it affordable.
    ///
    /// **A receiver honours an entry only where `versions` covers its stamp**
    /// — a peer may only deny what its own coverage names (ADR-163). Both
    /// halves of a pair come off the wire here, so without that gate one
    /// malformed entry destroys an arbitrary collection unrecoverably.
    pub dropped_collections: Vec<(CollectionId, Stamp)>,
    /// The document tombstones the page's walk passed, so a page conveys a
    /// document's **absence** as well as a collection's (ADR-167).
    ///
    /// The walk used to skip them. A receiver that held a document the sender
    /// has since deleted kept it, and on a whole-database snapshot that is
    /// permanent for the reason ADR-162 gives one level up: completing the
    /// snapshot grants coverage of the sender's history, the `Delete` is inside
    /// it, and no peer serves it again. A scoped repair walked the same way and
    /// healed nothing either.
    ///
    /// By key, in a list of its own, and never as a `SnapshotDoc` with no body:
    /// that type needs a `DocId`, which a tombstone does not have, and a receiver
    /// would apply a bodiless `SnapshotDoc` as a delete of whatever id it carried.
    ///
    /// Tombstones share the page with documents — they count toward
    /// [`SNAPSHOT_PAGE`] and can end a page — so the cursor stays one walk in
    /// key order. A receiver applies one whether or not `versions` covers its stamp
    /// (ADR-163's gate is kept for a collection's drop, not for a
    /// document's delete), refused only past its clock bound, and over a live
    /// document only where it out-stamps it: see `Engine::apply_carried_document_deletes`.
    pub deleted_documents: Vec<SnapshotTombstone>,
    /// The indexes the sender has dropped, by collection and derived index id with
    /// the stamp of the drop, so a page conveys an index's **absence** as well as
    /// its presence (ADR-225).
    ///
    /// `collections` lists the indexes the sender still has. Nothing on the page
    /// used to say what it had dropped, so a receiver holding an index the sender
    /// had dropped kept it, and on a whole-database snapshot that is permanent for
    /// the reason ADR-162 gives for collections: completing the snapshot grants
    /// the receiver coverage of the sender's history, the `DropIndex` entry is
    /// inside it, and no peer serves it again. A unique index the cluster had
    /// dropped went on refusing inserts on that one member.
    ///
    /// On **every** page, for the reason ADR-152 found for the scoped route and
    /// ADR-162 applied to the whole-database one: a drop can land between two
    /// pages of a transfer that runs for minutes. For a scoped snapshot, those of
    /// the one collection. Bounded by `tombstone_retention_secs`, as the sender's
    /// collection tombstones are.
    ///
    /// **A receiver honours an entry only where `versions` covers its stamp**
    /// (ADR-163), and judges it as a replicated `DropIndex` is judged (ADR-132): an
    /// index created after the drop is left alone. Denials are applied before the
    /// definitions on the same page, so an index dropped and recreated arrives as
    /// the new definition and the old drop, and the new one stands.
    pub dropped_indexes: Vec<(CollectionId, u32, Stamp)>,
    /// The sender's collected-through horizon: the highest tombstone cutoff its
    /// retention passes have applied, read **in or after the walk this page's rows came
    /// from** so it is never older than the documents it vouches for (design v3.4,
    /// section 13.1). The young-stamp rule of a `Converge` pull compares a row's stamp
    /// with the larger of this and the receiver's own.
    ///
    /// **An `Option`, never an `Hlc` defaulting to zero.** `None` when the sender
    /// has collected nothing: the receiver's rule is then off for that pull, and every
    /// row it holds nothing for is `left`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tombstone_horizon: Option<Hlc>,
    /// The sender's register, on the last page of a whole-database snapshot only (see [`RegisterCarry`]); `None` on every other page, on
    /// a scoped one, and from a sender that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub register: Option<RegisterCarry>,
    /// The rows of the sender's names table and base options this page carries, on a whole-database snapshot: the first pages, before the
    /// documents (ADR-272). REQUIRED (no default): a page without the list is malformed, and an empty list says there are no rows
    /// on this page. The receiver stages them, by sender, as they arrive and merges them in the transaction of the page that ends the carry's walk, before
    /// that page's first document and not at the grant.
    pub carried: Vec<CarriedRow>,
    /// For a snapshot of one collection the sender no longer holds: the stamp of the DATABASE's drop, when the sender holds that tombstone
    /// (ADR-272). The collection may be gone because its database was dropped, with no tombstone of its own (the database's expands
    /// lazily into the tombstones of the collections it reaches), and `dropped` names only the collection's own. Held to the sender's own
    /// coverage by the receiver, as every drop a page names is (ADR-163). `None` on a whole-database page, on a page of a collection that
    /// stands, and when the sender holds no such tombstone.
    ///
    /// REQUIRED, and not an `Option` read as absent: a page without the field is malformed (see [`required`]).
    #[serde(deserialize_with = "required")]
    pub dropped_database: Option<Stamp>,
    /// On a scoped page for an id owned by the swap register: names the kind (`Identity` or
    /// `Physical { created, parked }`). `None` on whole-database pages and ordinary collections.
    /// REQUIRED on the wire (no default): a page without the field is malformed.
    #[serde(deserialize_with = "required")]
    pub register_answer: Option<ScopedRegisterAnswer>,
}

impl SnapshotPage {
    /// Whether this scoped page answered that the requested collection id is a swapped identity.
    pub fn is_name_swapped(&self) -> bool {
        matches!(self.register_answer, Some(ScopedRegisterAnswer::Identity))
    }
}

/// Read an `Option` field that must be present on the wire: serde reads a missing `Option` as `None`, which would make a page from a sender
/// that predates the field read as one that has nothing to say. A field read with this does not decode when it is missing, and `null`
/// still says there is no value.
fn required<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

/// Where a snapshot pull stands on the receiver.
///
/// Carried between pages and, since ADR-152, between rounds: a page applied
/// stays applied, and the next round asks for the page after it rather than
/// page one. Holds the coverage a completed whole-database snapshot grants —
/// the sender's vector as served with the first page — so that a snapshot
/// resumed rounds later still adopts the one vector every document it carried
/// is at or below.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SnapshotProgress {
    /// What applying a page does (see [`SnapshotPolicy`]). **Never stored**: a
    /// persisted row is always an `All` pull, and a row read back is one, so a
    /// restart or a rollback cannot resume a `Converge` cursor as a pull that
    /// restores definitions.
    #[serde(skip)]
    policy: SnapshotPolicy,
    /// Under [`SnapshotPolicy::Converge`]: the cut of the finding that planned the pull
    /// (`min` of the two members' witnessed vectors when the digest was compared). A row
    /// stamped at or below it is one ordinary replication should have delivered already;
    /// the pull counts those apart ([`SnapshotApplied::applied_at_cut`]), because they
    /// are the progress of a repair. Never stored; empty for every other pull.
    #[serde(skip)]
    cut: VersionVector,
    /// Under [`SnapshotPolicy::Definitions`]: the most live documents the collection may
    /// hold for an index to be built (`cluster.repair_max_index_documents`). Never stored.
    #[serde(skip)]
    max_index_documents: u64,
    /// The one collection the snapshot is of, or `None` for the whole
    /// database.
    scope: Option<CollectionId>,
    /// Where the next page begins. `None` before the first page has been
    /// applied, and again — with `complete` set — after the last.
    after: Option<SnapshotCursor>,
    /// The sender's vector as served with the first page; what the snapshot
    /// grants once complete. `None` for a scoped snapshot, which grants
    /// nothing, and before the first page.
    granted: Option<VersionVector>,
    /// Pages applied so far, across every round.
    pages: usize,
    /// Documents written so far — those that won last-writer-wins here.
    documents: usize,
    /// Under [`SnapshotPolicy::Converge`]: the rows the applied pages carried,
    /// documents and tombstones, written here or not, which is what its bound is
    /// measured in (the transport's `bound_converge`). Never stored, as that pull
    /// never is; 0 for every other pull.
    #[serde(skip)]
    rows: usize,
    /// Whether the final page has been applied.
    complete: bool,
    /// Per-pull notes of facts carried by earlier pages of this pull (`SNAPSHOT_PROGRESS`),
    /// outliving `merge_carry` and restarts, cleared at the grant, on restart from page one, or
    /// when the pull is forgotten.
    #[serde(default)]
    carried_facts: Vec<CarriedFactNote>,
    /// Live reasons stored with this pull's cursor (`SNAPSHOT_PROGRESS`).
    #[serde(default)]
    live_reasons: CursorLiveReasons,
    /// Physical wall-clock timestamp (ms since epoch) when this pull began, persisted on the
    /// stored cursor so pull age survives restarts.
    #[serde(default)]
    begin_ms: Option<u64>,
    /// Set while the peer gives its pages in place of entries that no frame holds, and this member lacks no history of it
    /// (ADR-311): the oldest write that it lacks. Never stored: the peer says it in each contact.
    #[serde(skip)]
    in_place_since: Option<Hlc>,
}

impl SnapshotProgress {
    /// A whole-database snapshot, not yet started: what a member below a
    /// peer's retention horizon pulls.
    pub fn whole_database() -> Self {
        Self::new(None)
    }

    /// A snapshot of one collection, not yet started: what a repair pulls
    /// (ADR-148).
    pub fn of_collection(id: CollectionId) -> Self {
        Self::new(Some(id))
    }

    /// A scoped snapshot under [`SnapshotPolicy::Converge`], not yet started:
    /// what the document repair of a confirmed digest finding pulls. It is
    /// never persisted, resumed or forgotten, and grants nothing.
    pub fn of_collection_converging(id: CollectionId, cut: VersionVector) -> Self {
        SnapshotProgress { policy: SnapshotPolicy::Converge, cut, ..Self::new(Some(id)) }
    }

    /// A scoped snapshot under [`SnapshotPolicy::Definitions`], not yet started: what the
    /// definition repair pulls. One page, never persisted, grants nothing.
    pub fn of_collection_definitions(id: CollectionId, max_index_documents: u64) -> Self {
        SnapshotProgress {
            policy: SnapshotPolicy::Definitions,
            max_index_documents,
            ..Self::new(Some(id))
        }
    }

    /// The gate on the live documents of a collection that is given an index.
    pub fn max_index_documents(&self) -> u64 {
        self.max_index_documents
    }

    /// A pull that applies one page and ends: the page is counted and the pull is complete,
    /// whatever `next` it carried.
    pub(crate) fn finish_after_one_page(&mut self) {
        self.pages += 1;
        self.after = None;
        self.complete = true;
    }

    /// This progress after the join it is of restarts: page one again, no grant, nothing counted, and the kind of pull it was,
    /// which is what a superseding pull starts from (`PeerStalls::snapshot_progress` makes the same fresh one).
    pub(crate) fn restarted(&self) -> Self {
        SnapshotProgress {
            policy: self.policy,
            cut: self.cut.clone(),
            max_index_documents: self.max_index_documents,
            live_reasons: self.live_reasons.clone(),
            begin_ms: self.begin_ms,
            ..Self::new(self.scope)
        }
    }

    fn new(scope: Option<CollectionId>) -> Self {
        SnapshotProgress {
            policy: SnapshotPolicy::All,
            cut: VersionVector::default(),
            max_index_documents: 0,
            scope,
            after: None,
            granted: None,
            pages: 0,
            documents: 0,
            rows: 0,
            complete: false,
            carried_facts: Vec::new(),
            live_reasons: CursorLiveReasons::default(),
            begin_ms: None,
            in_place_since: None,
        }
    }

    /// What the peer said of the pages that come now: that they stand in place of entries, the oldest at `since`, or `None`
    /// for a pull for history, or a repair.
    pub fn set_in_place_since(&mut self, since: Option<Hlc>) {
        self.in_place_since = since;
    }

    /// Facts recorded by earlier pages of this pull.
    pub fn carried_facts(&self) -> &[CarriedFactNote] {
        &self.carried_facts
    }

    /// Append newly arrived fact notes to this pull's progress (deduplicated).
    pub(crate) fn note_carried_facts(&mut self, notes: &[CarriedFactNote]) {
        for note in notes {
            if !self.carried_facts.contains(note) {
                self.carried_facts.push(*note);
            }
        }
    }

    /// Stored live reasons keeping this pull's cursor alive.
    pub fn live_reasons(&self) -> &CursorLiveReasons {
        &self.live_reasons
    }

    /// Mutable access to this pull's stored live reasons.
    pub fn live_reasons_mut(&mut self) -> &mut CursorLiveReasons {
        &mut self.live_reasons
    }

    /// Wall-clock timestamp (ms since epoch) when this pull began, if recorded.
    pub fn begin_ms(&self) -> Option<u64> {
        self.begin_ms
    }

    /// Set the pull's begin timestamp (ms since epoch).
    pub fn set_begin_ms(&mut self, ms: u64) {
        self.begin_ms = Some(ms);
    }

    /// This progress as it stands after `page` has been applied, `applied`
    /// documents of it having been written here; `deletes` the deletes it
    /// carried (`CarriedDelete::of_page`, the one reader of them).
    ///
    /// Split out because the record persisted in the page's own transaction
    /// has to be the state the page LEAVES, and that transaction commits
    /// before the caller's `progress` is advanced. One function so the two
    /// cannot drift: a persisted cursor that disagreed with the in-memory one
    /// would resume somewhere neither had been.
    fn advanced(&self, page: &SnapshotPage, applied: usize, deletes: usize) -> Self {
        let mut next = self.clone();
        if next.pages == 0 && next.begin_ms.is_none() {
            next.begin_ms = Some(crate::engine::physical_now_ms());
        }
        next.after = page.next.clone();
        next.pages += 1;
        next.documents += applied;
        if self.policy == SnapshotPolicy::Converge {
            next.rows += page.documents.len() + deletes;
        }
        next.complete = page.next.is_none();
        if next.complete {
            next.carried_facts.clear();
        }
        next
    }

    /// A progress that has applied a page and not finished, for another crate's
    /// tests of what the planner does with one. Under `cfg(test)` and the
    /// `test-hooks` feature, absent from every build that ships.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn test_mark_paged(&mut self) {
        self.pages = 1;
        self.complete = false;
    }

    /// Under `Converge`, the cut of the finding that planned the pull; empty otherwise.
    pub fn cut(&self) -> &VersionVector {
        &self.cut
    }

    /// The collection the snapshot is scoped to, if any.
    pub fn scope(&self) -> Option<CollectionId> {
        self.scope
    }

    /// What applying a page of this pull does.
    pub fn policy(&self) -> SnapshotPolicy {
        self.policy
    }

    /// Where the next page begins; what to ask the sender for.
    pub fn after(&self) -> Option<&SnapshotCursor> {
        self.after.as_ref()
    }

    /// Pages applied so far.
    pub fn pages(&self) -> usize {
        self.pages
    }

    /// Documents written so far.
    pub fn documents(&self) -> usize {
        self.documents
    }

    /// Under [`SnapshotPolicy::Converge`]: the rows (documents and tombstones)
    /// the applied pages carried, written here or not. 0 for every other pull.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether the final page has been applied.
    pub fn is_complete(&self) -> bool {
        self.complete
    }
}

/// What a `Converge` page counts of the deletes it carries: the rows left (this member holds
/// nothing for them), the tombstones it replaced at the finding's cut (progress), and the
/// cut itself.
/// What a page's rows left of the page: the bytes they used of the room and, when the walk is exhausted, the cursor after the last row they
/// sent, which an early end resumes after.
struct RowsWalk {
    used: usize,
    end: Option<SnapshotCursor>,
}

struct ConvergeTombstones<'a> {
    left: &'a mut usize,
    replaced_at_cut: &'a mut usize,
    at_cut: &'a dyn Fn(Stamp) -> bool,
}
/// The prefix of the staging rows of one pull of the carry: the sender, then the pull's scope (a byte, and the collection's id when it is
/// one collection's), so that a scoped repair run against a peer in the middle of that peer's whole-database pull neither clears nor
/// merges the staging of the other.
fn carry_stage_prefix(peer: NodeId, scope: Option<CollectionId>) -> Vec<u8> {
    let mut prefix = peer.to_bytes().to_vec();
    match scope {
        None => prefix.push(0),
        Some(id) => {
            prefix.push(1);
            prefix.extend_from_slice(&id.0.to_be_bytes());
        }
    }
    prefix
}

/// The key of one staged row: the pull's prefix, the carry's wire tag and the row's key.
fn carry_stage_key(prefix: &[u8], table: u8, key: &[u8]) -> Vec<u8> {
    let mut staged = prefix.to_vec();
    staged.push(table);
    staged.extend_from_slice(key);
    staged
}

/// The range of the keys that begin with `prefix`: a wire tag is 1 or 2, so a key never reaches `prefix` and 0xff.
fn carry_stage_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    end.push(0xff);
    end
}

/// Whether a write transaction holds the table: opening it there would create it, and a table is created by its first row.
fn holds_table(
    txn: &crate::capture::Txn,
    definition: redb::TableDefinition<'static, &'static [u8], &'static [u8]>,
) -> Result<bool> {
    use redb::TableHandle as _;
    let name = definition.name();
    Ok(txn.list_tables()?.any(|held| held.name() == name))
}

/// Judge the rows a page carries, and keep those that would still change the table they are of: a row this member already holds as it
/// stands (a names row held, an options row that does not rise) is nothing to stage or to merge, so a page this member already holds costs
/// it no write. A damaged row fails the page, before anything of it is held. Returned as (wire tag, key, value).
fn carried_news(
    txn: &crate::capture::Txn,
    rows: &[Judged<'_>],
) -> Result<Vec<crate::register::WireRow>> {
    let mut news = Vec::new();
    let held = crate::register::CarryTables::open(txn)?;
    for judged in rows {
        if held.is_news(&judged.kind)? {
            let row = judged.row;
            news.push((row.table, row.key.to_vec(), row.value.to_vec()));
        }
    }
    Ok(news)
}

/// Add the news among the rows a page carries to the staging of the pull (`tables::SNAPSHOT_CARRY_STAGE`). A row already staged as it
/// arrives is not written again. Returns whether the staging changed.
fn stage_carried_rows(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
    rows: &[Judged<'_>],
) -> Result<bool> {
    let news = carried_news(txn, rows)?;
    if news.is_empty() {
        return Ok(false);
    }
    let prefix = carry_stage_prefix(peer, scope);
    let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let mut wrote = false;
    for (tag, key, value) in &news {
        let staged = carry_stage_key(&prefix, *tag, key);
        let held = table.get(staged.as_slice())?.map(|raw| raw.value().to_vec());
        if held.as_deref() != Some(value.as_slice()) {
            table.insert(staged.as_slice(), value.as_slice())?;
            wrote = true;
        }
    }
    Ok(wrote)
}

/// The first page of a pull: its staging becomes the news among the rows the page carries, whatever an earlier pull left. Returns whether
/// the staging changed, so that a page this member already holds, which leaves it as it was, writes nothing.
fn restage_carry(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
    rows: &[Judged<'_>],
) -> Result<bool> {
    let news = carried_news(txn, rows)?;
    type Held = std::collections::BTreeMap<(u8, Vec<u8>), Vec<u8>>;
    let news: Held = news.into_iter().map(|(tag, key, value)| ((tag, key), value)).collect();
    let prefix = carry_stage_prefix(peer, scope);
    if carry_stage_is(txn, &prefix, &news)? {
        return Ok(false);
    }
    clear_carry_stage(txn, peer, scope)?;
    if !news.is_empty() {
        let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
        for ((tag, key), value) in &news {
            table.insert(carry_stage_key(&prefix, *tag, key).as_slice(), value.as_slice())?;
        }
    }
    Ok(true)
}

/// Whether the staging under `prefix` is exactly `rows`. It reads a stored body only of a row that `rows` names, so what an earlier
/// pull left is never held, whatever its size.
fn carry_stage_is(
    txn: &crate::capture::Txn,
    prefix: &[u8],
    rows: &std::collections::BTreeMap<(u8, Vec<u8>), Vec<u8>>,
) -> Result<bool> {
    use std::ops::Bound;
    if !holds_table(txn, tables::SNAPSHOT_CARRY_STAGE)? {
        return Ok(rows.is_empty());
    }
    let end = carry_stage_end(prefix);
    let table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let bounds = (Bound::Included(prefix), Bound::Excluded(end.as_slice()));
    let mut seen = 0;
    for row in table.range(bounds)? {
        let (key, value) = row?;
        let key = key.value();
        let Some(&tag) = key.get(prefix.len()) else {
            return Err(crate::StorageError::Corrupt("a staged carry row with no table".into()));
        };
        match rows.get(&(tag, key[prefix.len() + 1..].to_vec())) {
            Some(held) if held.as_slice() == value.value() => seen += 1,
            _ => return Ok(false),
        }
    }
    Ok(seen == rows.len())
}

/// The page that ENDS the carry's walk: merge what the pull staged on its earlier pages for
/// `CARRY_NAMES` and `CARRY_OPTIONS` (nothing on page 0, where any earlier pull's staging is
/// cleared) and the names/options rows this page carries into their tables, names first and then
/// options, before the pull's first document. Any register/facts rows (`1..=5`) from earlier pages
/// stay staged until the grant; if `stage_register_rows` is true (`!complete`), register rows on
/// this page are also staged.
fn merge_carry(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
    discard_staged: bool,
    stage_register_rows: bool,
    rows: &[Judged<'_>],
) -> Result<(bool, Vec<CollectionId>)> {
    let mut wrote = false;
    let previous_names_options = if discard_staged {
        wrote |= clear_carry_stage(txn, peer, scope)?;
        Vec::new()
    } else {
        let taken = take_names_options_stage(txn, peer, scope)?;
        wrote |= !taken.is_empty();
        taken
    };
    if stage_register_rows {
        let reg_rows: Vec<&Judged<'_>> =
            rows.iter().filter(|j| is_register_carry_tag(j.row.table)).collect();
        if !reg_rows.is_empty() {
            let owned_judged: Vec<Judged<'_>> = reg_rows
                .into_iter()
                .map(|j| Judged {
                    row: j.row,
                    kind: crate::register::judge_carried_row(j.row.table, &j.row.key, &j.row.value)
                        .expect("already judged"),
                })
                .collect();
            wrote |= stage_carried_rows(txn, peer, scope, &owned_judged)?;
        }
    }
    let mut staged = Vec::new();
    for (tag, key, value) in &previous_names_options {
        staged.push((*tag, crate::register::judge_carried_row(*tag, key, value)?));
    }
    let mut order: Vec<(u8, &crate::register::CarriedRowKind)> =
        staged.iter().map(|(tag, kind)| (*tag, kind)).collect();
    order.extend(
        rows.iter()
            .filter(|j| !is_register_carry_tag(j.row.table))
            .map(|judged| (judged.row.table, &judged.kind)),
    );
    // the names table first: its tag is the lower
    order.sort_by_key(|(tag, _)| *tag);
    // the collections whose options rows were merged: the ones a remake may be owed
    let mut named = Vec::new();
    for (_, kind) in order {
        wrote |= crate::register::merge_carried_row(txn, kind)?;
        if let crate::register::CarriedRowKind::Options(options) = kind {
            named.push(CollectionId::derive(&options.db, &options.name));
        }
    }
    Ok((wrote, named))
}

/// Take and remove only `CARRY_NAMES` and `CARRY_OPTIONS` rows staged for one pull, leaving
/// register/facts rows (`1..=5`) staged until the grant.
fn take_names_options_stage(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
) -> Result<Vec<crate::register::WireRow>> {
    use std::ops::Bound;
    if !holds_table(txn, tables::SNAPSHOT_CARRY_STAGE)? {
        return Ok(Vec::new());
    }
    let prefix = carry_stage_prefix(peer, scope);
    let end = carry_stage_end(&prefix);
    let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
    let mut taken = Vec::new();
    for row in table.range(bounds)? {
        let (key, value) = row?;
        let key = key.value();
        let Some(&tag) = key.get(prefix.len()) else {
            return Err(crate::StorageError::Corrupt("a staged carry row with no table".into()));
        };
        if !is_register_carry_tag(tag) {
            taken.push((tag, key[prefix.len() + 1..].to_vec(), value.value().to_vec()));
        }
    }
    for (tag, key, _) in &taken {
        table.remove(carry_stage_key(&prefix, *tag, key).as_slice())?;
    }
    Ok(taken)
}

/// Read the register/facts rows (`1..=5`) staged for one pull without removing them.
fn read_register_stage(
    txn: &redb::ReadTransaction,
    peer: NodeId,
    scope: Option<CollectionId>,
) -> Result<Vec<crate::register::WireRow>> {
    use std::ops::Bound;
    let table = match txn.open_table(tables::SNAPSHOT_CARRY_STAGE) {
        Ok(table) => table,
        Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let prefix = carry_stage_prefix(peer, scope);
    let end = carry_stage_end(&prefix);
    let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
    let mut out = Vec::new();
    for row in table.range(bounds)? {
        let (key, value) = row?;
        let key = key.value();
        let Some(&tag) = key.get(prefix.len()) else {
            return Err(crate::StorageError::Corrupt("a staged carry row with no table".into()));
        };
        if is_register_carry_tag(tag) && !is_version_carry_tag(tag) {
            out.push((tag, key[prefix.len() + 1..].to_vec(), value.value().to_vec()));
        }
    }
    Ok(out)
}

/// The versions the pull's earlier pages staged, read `chunk` rows at a time from strictly after `after` (the staged key of the last
/// row of the chunk before): the rows themselves, as (staged key, value), at most `chunk` of them.
fn staged_version_chunk(
    txn: &crate::capture::Txn,
    prefix: &[u8],
    tag: u8,
    after: Option<&[u8]>,
    chunk: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    use std::ops::Bound;
    let table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let begin = carry_stage_key(prefix, tag, &[]);
    let end = carry_stage_key(prefix, tag + 1, &[]);
    let start = after.map_or(Bound::Included(begin.as_slice()), Bound::Excluded);
    let mut rows = Vec::new();
    for row in table.range((start, Bound::Excluded(end.as_slice())))? {
        let (key, value) = row?;
        rows.push((key.value().to_vec(), value.value().to_vec()));
        if rows.len() >= chunk {
            break;
        }
    }
    Ok(rows)
}

/// The rows staged for one pull, removed from the staging and returned as (wire tag, key, value), in the order of the carry. Only the
/// tests read the staging back whole; the grant clears it by key ([`clear_carry_stage`]).
#[cfg(test)]
fn take_carry_stage(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
) -> Result<Vec<crate::register::WireRow>> {
    use std::ops::Bound;
    if !holds_table(txn, tables::SNAPSHOT_CARRY_STAGE)? {
        return Ok(Vec::new());
    }
    let prefix = carry_stage_prefix(peer, scope);
    let end = carry_stage_end(&prefix);
    let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
    let mut taken = Vec::new();
    for row in table.range(bounds)? {
        let (key, value) = row?;
        let key = key.value();
        let Some(&tag) = key.get(prefix.len()) else {
            return Err(crate::StorageError::Corrupt("a staged carry row with no table".into()));
        };
        #[cfg(test)]
        CARRY_STAGE_BODIES_READ.with(|read| read.set(read.get() + 1));
        taken.push((tag, key[prefix.len() + 1..].to_vec(), value.value().to_vec()));
    }
    for (tag, key, _) in &taken {
        table.remove(carry_stage_key(&prefix, *tag, key).as_slice())?;
    }
    Ok(taken)
}

/// How many keys of the staging [`clear_carry_stage`] holds at a time.
const CLEAR_CARRY_STAGE_KEYS: usize = 1024;

#[cfg(test)]
thread_local! {
    /// How many staged rows [`take_carry_stage`] has read the body of on this thread: a clear that reads a body is a clear that
    /// holds it.
    pub(crate) static CARRY_STAGE_BODIES_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Empty the staging of one pull without merging it. Returns whether there was anything to remove.
///
/// **By key, never by body:** the staging of a pull can hold every version of a large late load, and the grant clears it in its
/// transaction, so a key is held at a time and a body not at all.
pub(crate) fn clear_carry_stage(
    txn: &crate::capture::Txn,
    peer: NodeId,
    scope: Option<CollectionId>,
) -> Result<bool> {
    use std::ops::Bound;
    if !holds_table(txn, tables::SNAPSHOT_CARRY_STAGE)? {
        return Ok(false);
    }
    let prefix = carry_stage_prefix(peer, scope);
    let end = carry_stage_end(&prefix);
    let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE)?;
    let mut removed = false;
    loop {
        let mut keys: Vec<Vec<u8>> = Vec::new();
        {
            let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
            for row in table.range(bounds)?.take(CLEAR_CARRY_STAGE_KEYS) {
                keys.push(row?.0.value().to_vec());
            }
        }
        if keys.is_empty() {
            return Ok(removed);
        }
        for key in &keys {
            table.remove(key.as_slice())?;
        }
        removed = true;
    }
}

/// A row of a page's carry, judged once on arrival and carried on from there: the row as it crossed and what it names.
struct Judged<'a> {
    row: &'a CarriedRow,
    kind: crate::register::CarriedRowKind,
}

/// Judge every row a page carries before anything of the page is applied: each by its table's rules, and on a scoped page each must be
/// the scoped collection's own (its key is the scoped id) and must not be a register carry row or name a hidden collection.
fn judge_page_carry(scope: Option<CollectionId>, page: &SnapshotPage) -> Result<Vec<Judged<'_>>> {
    let mut judged = Vec::with_capacity(page.carried.len());
    for row in &page.carried {
        let kind = crate::register::judge_carried_row(row.table, &row.key, &row.value)?;
        if let Some(id) = scope {
            if is_register_carry_tag(row.table) {
                return Err(crate::StorageError::Corrupt(
                    "a scoped snapshot page carries a register carry row".into(),
                ));
            }
            if row.key.as_slice() != id.0.to_be_bytes().as_slice() {
                return Err(crate::StorageError::Corrupt(
                    "a scoped snapshot page carries a row that is not its collection's".into(),
                ));
            }
            match &kind {
                crate::register::CarriedRowKind::Names { physical, .. }
                    if kimmy_core::is_hidden_name(physical) =>
                {
                    return Err(crate::StorageError::Corrupt(
                        "a scoped snapshot page carries a names row for a hidden collection".into(),
                    ));
                }
                crate::register::CarriedRowKind::Options(options)
                    if kimmy_core::is_hidden_name(&options.name) =>
                {
                    return Err(crate::StorageError::Corrupt(
                        "a scoped snapshot page carries an options row for a hidden collection"
                            .into(),
                    ));
                }
                _ => {}
            }
        }
        judged.push(Judged { row, kind });
    }
    Ok(judged)
}

/// Extract per-pull fact notes from a whole-database page: stage definitions on
/// `CollectionState`, act-now `dropped_collections`, paged carry rows on `page.carried`, and
/// any inline `page.register` stage/event rows.
fn fact_notes_of_page(page: &SnapshotPage, carry_rows: &[Judged<'_>]) -> Vec<CarriedFactNote> {
    use crate::register_detector::{RegisterDropKind, RegisterFact, RegisterFactKind};
    let mut notes = Vec::new();
    for state in &page.collections {
        if let Some(stage) = state.stage {
            notes.push(CarriedFactNote {
                fact: RegisterFact {
                    name_id: CollectionId::derive(&state.db, &state.name),
                    stamp: stage.created,
                    kind: RegisterFactKind::StageCreation,
                },
                parked: false,
            });
        }
    }
    for &(id, stamp) in &page.dropped_collections {
        notes.push(CarriedFactNote {
            fact: RegisterFact { name_id: id, stamp, kind: RegisterFactKind::CollectionDrop },
            parked: false,
        });
    }
    for judged in carry_rows {
        match &judged.kind {
            crate::register::CarriedRowKind::Stage { row, .. } => {
                notes.push(CarriedFactNote {
                    fact: RegisterFact {
                        name_id: CollectionId::derive(&row.db, &row.physical),
                        stamp: row.meta.created,
                        kind: RegisterFactKind::StageCreation,
                    },
                    parked: false,
                });
            }
            crate::register::CarriedRowKind::Event { logical_id, stamp, event, parked, .. } => {
                match event {
                    kimmy_core::RegisterEvent::Bind { .. } => {
                        notes.push(CarriedFactNote {
                            fact: RegisterFact {
                                name_id: *logical_id,
                                stamp: *stamp,
                                kind: RegisterFactKind::Binding,
                            },
                            parked: *parked,
                        });
                    }
                    kimmy_core::RegisterEvent::Create { .. } => {
                        notes.push(CarriedFactNote {
                            fact: RegisterFact {
                                name_id: *logical_id,
                                stamp: *stamp,
                                kind: RegisterFactKind::Recreation,
                            },
                            parked: *parked,
                        });
                    }
                    kimmy_core::RegisterEvent::LogicalDrop => {
                        if *parked {
                            notes.push(CarriedFactNote {
                                fact: RegisterFact {
                                    name_id: *logical_id,
                                    stamp: *stamp,
                                    kind: RegisterFactKind::CollectionDrop,
                                },
                                parked: true,
                            });
                        }
                    }
                }
            }
            crate::register::CarriedRowKind::DropFact(fact) => {
                notes.push(CarriedFactNote {
                    fact: RegisterFact {
                        name_id: fact.scope,
                        stamp: fact.stamp,
                        kind: RegisterFactKind::CollectionDrop,
                    },
                    parked: false,
                });
            }
            crate::register::CarriedRowKind::RegisterDrop { id, stamp, kind } => {
                if *kind == crate::ended_marks::KIND_DROP {
                    notes.push(CarriedFactNote {
                        fact: RegisterFact {
                            name_id: *id,
                            stamp: *stamp,
                            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::Drop),
                        },
                        parked: false,
                    });
                    notes.push(CarriedFactNote {
                        fact: RegisterFact {
                            name_id: *id,
                            stamp: *stamp,
                            kind: RegisterFactKind::CollectionDrop,
                        },
                        parked: false,
                    });
                } else if *kind == crate::ended_marks::KIND_DATABASE_DROP {
                    notes.push(CarriedFactNote {
                        fact: RegisterFact {
                            name_id: *id,
                            stamp: *stamp,
                            kind: RegisterFactKind::RegisterDrop(RegisterDropKind::DatabaseDrop),
                        },
                        parked: false,
                    });
                }
            }
            crate::register::CarriedRowKind::Names { .. }
            | crate::register::CarriedRowKind::Options(_)
            | crate::register::CarriedRowKind::OutLoss(_)
            | crate::register::CarriedRowKind::Version(_) => {}
        }
    }
    if let Some(reg) = &page.register {
        for (key, value) in &reg.stages {
            if let Ok(row) = crate::register::stage_row_meta(key, value) {
                notes.push(CarriedFactNote {
                    fact: RegisterFact {
                        name_id: CollectionId::derive(&row.db, &row.physical),
                        stamp: row.meta.created,
                        kind: RegisterFactKind::StageCreation,
                    },
                    parked: false,
                });
            }
        }
        for (key, value) in &reg.events {
            if key.len() == 8 + Stamp::KEY_LEN
                && let Ok(stamp) = crate::codec::decode_oplog_key(&key[8..])
                && let Ok(event) = kimmy_core::RegisterEvent::decode(value)
            {
                let logical_id = CollectionId(u64::from_be_bytes(key[..8].try_into().unwrap()));
                match event {
                    kimmy_core::RegisterEvent::Bind { .. } => {
                        notes.push(CarriedFactNote {
                            fact: RegisterFact {
                                name_id: logical_id,
                                stamp,
                                kind: RegisterFactKind::Binding,
                            },
                            parked: false,
                        });
                    }
                    kimmy_core::RegisterEvent::Create { .. } => {
                        notes.push(CarriedFactNote {
                            fact: RegisterFact {
                                name_id: logical_id,
                                stamp,
                                kind: RegisterFactKind::Recreation,
                            },
                            parked: false,
                        });
                    }
                    kimmy_core::RegisterEvent::LogicalDrop => {}
                }
            }
        }
    }
    notes.sort();
    notes.dedup();
    notes
}

impl Engine {
    /// A scoped page of a collection the sender no longer holds may name the drop of its DATABASE (ADR-272): the collection's own
    /// tombstone, which `dropped` carries, does not follow a database dropped after it. Believed only up to the sender's own coverage
    /// (ADR-163), it is applied to the collection as a CARRIED DROP, as `dropped` is: a collection this member holds standing goes through
    /// the incarnation test, the sweep of what a life above the drop may still hold, the keeping of later writes and the register's
    /// deferral, and a member that holds nothing records the tombstone of the collection and its shadow after the register's deferral. It
    /// is never the database's own tombstone that is recorded: that would sweep the other collections of it, which a scoped pull has no word
    /// about. The page's rows were judged, and are the collection's own, before anything was applied.
    fn apply_page_database_drop(&self, id: CollectionId, page: &SnapshotPage) -> Result<()> {
        let Some(stamp) = page.dropped_database else { return Ok(()) };
        if stamp.hlc > page.versions.get(stamp.origin()) {
            return Ok(());
        }
        self.witness_covered(&stamp, &page.versions);
        // Whether this member holds the collection is decided BEFORE the drop is applied: a collection the drop buries reads as held no
        // longer afterwards, and it was buried with its shadow, in the parent's transaction.
        let held = self.collection_by_id(id)?.is_some();
        self.restore_collection_drop(id, stamp)?;
        // A member that holds nothing under the id records the collection's shadow too, as a burial records both: a shadow's chunks are
        // judged by the shadow's own id. The database and the name are the page's own judged rows', and the register's deferral is asked
        // of the PARENT's id, as `restore_collection_drop` asks it: what the register owns is recorded for neither.
        if !held {
            self.record_the_shadow_a_page_names(id, stamp, page)?;
        }
        Ok(())
    }

    /// A scoped page's drop of a collection this member does not hold is recorded under its vector shadow's id too, as a
    /// drop is on every other route (ADR-231). An id does not give a name: the database and the name are those of the
    /// page's own judged rows, and a page that carries none leaves the collection's id alone recorded. The register's
    /// deferral is asked of the collection's id, as `restore_collection_drop` asks it: what the register owns is
    /// recorded for neither.
    fn record_the_shadow_a_page_names(
        &self,
        id: CollectionId,
        stamp: Stamp,
        page: &SnapshotPage,
    ) -> Result<()> {
        let rows =
            page.carried.iter().map(|row| (row.table, row.key.as_slice(), row.value.as_slice()));
        if let Some((db, name)) = crate::register::database_and_name_of(rows) {
            let shadows = kimmy_core::summary_meta::dependent_shadow_names(&name);
            if !shadows.is_empty() {
                let owned = {
                    let txn = self.db().begin_read()?;
                    crate::register::owns_id(&txn, id)?
                };
                if !owned {
                    let shadow_ids: Vec<CollectionId> =
                        shadows.iter().map(|s| CollectionId::derive(&db, s)).collect();
                    self.record_ids_at(
                        &shadow_ids,
                        stamp,
                        crate::ended_marks::Cause::Parent,
                        None,
                    )?;
                }
            }
        }
        Ok(())
    }

    /// Whether the staging holds a row of the pull with `peer` of `scope`, read without the writer.
    pub(crate) fn carry_stage_has_rows(
        &self,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> Result<bool> {
        use std::ops::Bound;
        let txn = self.db().begin_read()?;
        let table = match txn.open_table(tables::SNAPSHOT_CARRY_STAGE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        let prefix = carry_stage_prefix(peer, scope);
        let end = carry_stage_end(&prefix);
        let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
        let mut rows = table.range(bounds)?;
        Ok(rows.next().transpose()?.is_some())
    }

    /// The rows the whole-database pull with `peer` has staged of the carry, as (wire tag, key, value), for a test.
    #[cfg(test)]
    pub(crate) fn carry_stage_rows_for_test(&self, peer: NodeId) -> Vec<(u8, Vec<u8>, Vec<u8>)> {
        use std::ops::Bound;
        let txn = self.db().begin_read().unwrap();
        let Ok(table) = txn.open_table(tables::SNAPSHOT_CARRY_STAGE) else { return Vec::new() };
        let prefix = carry_stage_prefix(peer, None);
        let end = carry_stage_end(&prefix);
        let bounds = (Bound::Included(prefix.as_slice()), Bound::Excluded(end.as_slice()));
        let mut staged = Vec::new();
        for row in table.range(bounds).unwrap() {
            let (key, value) = row.unwrap();
            let key = key.value();
            let tag = key[prefix.len()];
            staged.push((tag, key[prefix.len() + 1..].to_vec(), value.value().to_vec()));
        }
        staged
    }

    /// Produce one page of a snapshot of current state: the whole database,
    /// or — for a repair — the one collection `scope` names.
    pub fn snapshot_page(
        &self,
        after: Option<SnapshotCursor>,
        scope: Option<CollectionId>,
    ) -> Result<SnapshotPage> {
        // A test's doing to this sender what a client does between two pages: before anything of the page is read, so
        // what it did is what the page is read from. Taken out of the lock first, so a hook may take the engine's writer.
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let hook = self.snapshot_reader_hook_for_test.lock().clone();
            if let Some(hook) = hook {
                hook(self, after.as_ref());
            }
        }
        // Read before the documents, on every page. The receiver adopts the
        // first page's vector once the snapshot completes, and the order is
        // what makes that safe: a document committed before this read is at
        // or ahead of the cursor when its range is walked, so the vector
        // never claims a document the snapshot does not carry. Read after
        // the documents, as it was, it could name an entry for a document
        // written behind the cursor in between.
        //
        // **A2** (ADR-282): the vector advertised is the figure, so a joiner's grant stands on no
        // observation of this member's, which no window carries and which a joiner could never hand on.
        let versions = self.figure_vector()?;

        // Definitions ride the first page, so the receiver can create the
        // collections before any document needs one. For a scoped snapshot
        // that is the one collection — or, when it is gone here, its drop,
        // and **that rides every page, resumed pages included**.
        //
        // A repair runs for as long as the collection takes, and a drop
        // lands where it lands. Sent on the first page alone, a drop between
        // pages reached the receiver as an empty page with no definition, no
        // documents, no drop and no cursor — indistinguishable from a
        // snapshot that had simply run out — so the pull reported itself
        // complete and the receiver kept a partial copy of the incarnation
        // the cluster had just agreed to delete, with no tombstone of its
        // own. Measured on a live-shaped fixture, not inferred: 512 documents
        // applied, sender drops, resumed page empty, receiver still holding
        // 512. That receiver is then the member that re-seeds the collection
        // onto the ones that applied the drop, which is the finding, and the
        // window is permanent exactly when the drop entry has already aged
        // out of the oplog — which is when a repair is running at all.
        //
        // The tombstone is not read on its own: a collection recreated after
        // a drop keeps the tombstone that floored it, so "a tombstone exists"
        // does not mean "the collection is gone", and a page that carried one
        // regardless would tell a receiver holding an older incarnation to
        // destroy the copy this very snapshot is filling.
        // C6 / C10: a scoped request for an id owned by the swap register (a swapped identity, a
        // stage physical, or a recreation physical) is answered with no collection, no documents,
        // no drop, and no database drop — only its register answer.
        if let Some(id) = scope {
            let standing = self.collection_by_id(id)?;
            let answer = {
                let txn = self.db().begin_read()?;
                crate::register::scoped_register_answer(&txn, id, standing.as_ref())?
            };
            if let Some(answer) = answer {
                let tombstone_horizon = self.tombstone_horizon()?;
                return Ok(SnapshotPage {
                    collections: Vec::new(),
                    documents: Vec::new(),
                    next: None,
                    versions,
                    dropped: None,
                    dropped_collections: Vec::new(),
                    deleted_documents: Vec::new(),
                    dropped_indexes: Vec::new(),
                    tombstone_horizon,
                    register: None,
                    carried: Vec::new(),
                    dropped_database: None,
                    register_answer: Some(answer),
                });
            }
        }

        let (collections, dropped) = match scope {
            Some(id) => match self.collection_by_id(id)? {
                Some(meta) if after.is_none() => (vec![CollectionState::from(meta)], None),
                Some(_) => (Vec::new(), None),
                None => (Vec::new(), self.ended_at(id)?),
            },
            None if after.is_none() => (self.collection_states()?, None),
            None => (Vec::new(), None),
        };
        // The rows of the carry that are the scoped collection's own, and the drop of its DATABASE when that reached it (ADR-272):
        // the collection's names row and options row ride the first page of a scoped snapshot, and a collection that is gone names
        // the database's drop, which its own tombstone does not follow when the database was dropped later. The sender's own coverage
        // bounds what it names, as for every drop a page carries (ADR-163).
        let scoped_rows = match scope {
            Some(id) => {
                let txn = self.db().begin_read()?;
                crate::register::rows_of(&txn, id)?
            }
            None => Vec::new(),
        };
        let dropped_database = match scope {
            Some(id) if collections.is_empty() && self.collection_by_id(id)?.is_none() => {
                let rows = scoped_rows
                    .iter()
                    .map(|(tag, key, value)| (*tag, key.as_slice(), value.as_slice()));
                let named = crate::register::database_and_name_of(rows);
                match named {
                    Some((db, _)) => self
                        .database_dropped_at(&db)?
                        .filter(|stamp| stamp.hlc <= versions.get(stamp.origin())),
                    None => None,
                }
            }
            _ => None,
        };
        // C4: act-now drop list on whole-database pages holds only drop facts (`DROP_FACTS`, never
        // marks) of names the sender's register reads as never swapped, reading a vector shadow by
        // its parent's name. Drops of swapped names travel as facts in the paged carry.
        let dropped_collections = if scope.is_none() {
            let txn = self.db().begin_read()?;
            crate::ended_marks::never_swapped_drop_facts(&txn)?
        } else {
            Vec::new()
        };
        // And the indexes it has dropped, on both routes (ADR-225): all of them for
        // the whole database, the one collection's for a repair.
        let dropped_indexes = self.indexes_dropped(scope)?;

        // The page's parts other than its rows, measured as they will be
        // encoded: what its rows have left of `SNAPSHOT_PAGE_BYTES`.
        let fixed = bson::serialize_to_vec(&SnapshotPage {
            collections: collections.clone(),
            documents: Vec::new(),
            next: None,
            versions: versions.clone(),
            dropped,
            dropped_collections: dropped_collections.clone(),
            deleted_documents: Vec::new(),
            dropped_indexes: dropped_indexes.clone(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database,
            register_answer: None,
        })
        .map_or(0, |bytes| bytes.len());
        let first = after.is_none();
        let rows_room = self.snapshot_rows_room(fixed);
        // The carry of a whole-database snapshot (ADR-272): the rows of the names table and the base options go first, on the first
        // page after the definitions and on the pages after it, and the documents after them. The first page holds the documents too when
        // the carry leaves it room, so a small database is still one page; a later page that ends the carry holds nothing else, so that a
        // document too large for what the carry left is never refused for a room it does not have. The cursor says which walk the next
        // page resumes: the carry's while rows remain, and the document walk's start after them (collection 0 has no rows, and an empty
        // key is no key, so the walk reads it as before the first collection).
        let mut carried: Vec<CarriedRow> = Vec::new();
        let mut carry_used = 0usize;
        if scope.is_some() && first {
            carried = scoped_rows
                .iter()
                .map(|(table, key, value)| CarriedRow {
                    table: *table,
                    key: serde_bytes::ByteBuf::from(key.clone()),
                    value: serde_bytes::ByteBuf::from(value.clone()),
                })
                .collect();
            carry_used =
                carried.iter().map(|row| row.key.len() + row.value.len() + CARRIED_ROW_FRAME).sum();
        }
        let in_the_carry = scope.is_none() && after.as_ref().is_none_or(|c| c.carry != Carry::Done);
        if in_the_carry {
            // the cursor that cuts the carry names a row's key, which crosses as an array: reserved once, from the longest key
            let room = rows_room.saturating_sub(cursor_reserve(crate::register::CARRY_KEY_LEN, 0));
            let resume = match after.as_ref().map(|c| &c.carry) {
                Some(Carry::At(at)) => Some((at.table, at.after_key.as_slice())),
                _ => None,
            };
            let (rows, used, more) = {
                let txn = self.db().begin_read()?;
                crate::register::carry_rows(&txn, resume, room)?
            };
            carried = rows
                .into_iter()
                .map(|(table, key, value)| CarriedRow {
                    table,
                    key: serde_bytes::ByteBuf::from(key),
                    value: serde_bytes::ByteBuf::from(value),
                })
                .collect();
            carry_used = used;
            let cursor = match more {
                Some((table, after_key)) => {
                    let mut cursor = doc_start();
                    cursor.carry = Carry::At(CarryCursor { table, after_key });
                    Some(cursor)
                }
                // the carry ends on a page that is not the first: the documents begin on the next
                None if !first => Some(doc_start()),
                None => None,
            };
            if let Some(next) = cursor {
                let tombstone_horizon = self.tombstone_horizon()?;
                return Ok(SnapshotPage {
                    collections,
                    documents: Vec::new(),
                    next: Some(next),
                    versions,
                    dropped,
                    dropped_collections,
                    deleted_documents: Vec::new(),
                    dropped_indexes,
                    tombstone_horizon,
                    register: None,
                    carried,
                    dropped_database: None,
                    register_answer: None,
                });
            }
        }
        let docs_room = rows_room.saturating_sub(carry_used);
        let (documents, deleted_documents, mut next, walk) =
            self.snapshot_rows(after, scope, docs_room, first)?;
        // After the walk: monotone, so a value read later is at least what the rows
        // above were collected under (design 13.1, "where it is read"). On the last page of a
        // whole-database snapshot this is replaced by the horizon read atomically inside
        // `register_carry()`'s single read transaction alongside the register carry and
        // `OUT_LATE_FROM`.
        let mut tombstone_horizon = self.tombstone_horizon()?;
        // The register rides the LAST page of a whole-database snapshot, read after `versions` (the order is what makes the carry safe: an
        // event applied between the two reads has a stamp above `versions`, which the receiver drops)
        // It is measured once, here, on the page that exhausts the walk. With the rows it fits one page, and nothing changes. If it does not,
        // this page ends early, after its last row, and the carry rides the next page, which has nothing else on it and the whole room; and
        // one that does not fit even that is refused by name, never cut (a truncated register is a silently wrong one).
        let mut register = None;
        if scope.is_none() && next.is_none() {
            let (carry, names, atomic_horizon) = self.register_carry()?;
            // counted with the register, as the page's rows are: the names of its events ride it
            let bytes = carry.encoded_len()
                + names
                    .iter()
                    .map(|row| row.key.len() + row.value.len() + CARRIED_ROW_FRAME)
                    .sum::<usize>();
            let has_rows =
                !documents.is_empty() || !deleted_documents.is_empty() || !carried.is_empty();
            if walk.used + carry_used + bytes <= rows_room {
                register = Some(carry);
                carried.extend(names);
                tombstone_horizon = atomic_horizon;
            } else if bytes <= rows_room && has_rows {
                // after the last row the page sent, or at the start of the document walk when it sent none
                next = walk.end.or_else(|| Some(doc_start()));
            } else {
                return Err(crate::StorageError::SnapshotRegisterCarryTooLarge {
                    bytes,
                    cap: rows_room,
                });
            }
        }
        Ok(SnapshotPage {
            collections,
            documents,
            next,
            versions,
            dropped,
            dropped_collections,
            deleted_documents,
            dropped_indexes,
            tombstone_horizon,
            register,
            carried,
            dropped_database,
            register_answer: None,
        })
    }

    /// The sender's last-page register unit: post-drop rows (`REGISTER_POST`), stages not alive on
    /// the sender (`not_alive`), the newest in-effect event stamp for each not-alive stage's
    /// logical name (`not_alive_events`), `OUT_LATE_FROM` rows, and `META_TOMBSTONE_HORIZON`, ALL
    /// read in one single read transaction so sender compaction can never pair a stale horizon
    /// with post-compaction register state. Register events and stage rows are paged earlier on
    /// the carry cursor (`CARRY_REGISTER_STAGES`, `CARRY_REGISTER_EVENTS`, `CARRY_REGISTER_PARKED`).
    fn register_carry(&self) -> Result<(RegisterCarry, Vec<CarriedRow>, Option<Hlc>)> {
        use crate::register::Carried;
        let txn = self.db().begin_read()?;
        let posts: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)> =
            crate::register::carried_rows(&txn, Carried::Post)?
                .into_iter()
                .map(|(key, value)| {
                    (serde_bytes::ByteBuf::from(key), serde_bytes::ByteBuf::from(value))
                })
                .collect();
        let not_alive_raw = crate::register::not_alive_stage_ids(&txn)?;
        let not_alive_events =
            crate::register::not_alive_stage_newest_events(&txn, &not_alive_raw)?;
        let late_from: Vec<(serde_bytes::ByteBuf, serde_bytes::ByteBuf)> =
            crate::out_loss::carry_late_from_rows(&txn)?
                .into_iter()
                .map(|(key, value)| {
                    (serde_bytes::ByteBuf::from(key), serde_bytes::ByteBuf::from(value))
                })
                .collect();
        let tombstone_horizon = crate::tombstone_horizon::read_in_read_txn(&txn)?;
        let carry = RegisterCarry {
            events: Vec::new(),
            stages: Vec::new(),
            posts,
            not_alive: not_alive_raw.into_iter().map(serde_bytes::ByteBuf::from).collect(),
            not_alive_events,
            late_from,
        };
        // Refresh the register carry size gauge against the full register so the gauge and quarter/
        // half warnings reflect total register size across paged carry and last-page unit.
        let measured = crate::register_carry::measure_register_carry_in(&txn)?;
        self.register_carry_state.record(
            measured.bytes,
            measured.stage_rows,
            measured.events,
            self.register_carry_limit(),
            crate::physical_now_ms(),
        );
        Ok((carry, Vec::new(), tombstone_horizon))
    }

    /// What a page can hold: [`SNAPSHOT_PAGE_BYTES`], or a test's own budget.
    fn snapshot_carry_cap(&self) -> usize {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let set = self.snapshot_page_bytes_for_test.load(std::sync::atomic::Ordering::Relaxed);
            if set != 0 {
                return set;
            }
        }
        SNAPSHOT_PAGE_BYTES
    }

    /// Record the carry's size in `kimmy_snapshot_register_carry_bytes` and
    /// evaluate the quarter and half warnings against [`Engine::register_carry_limit`].
    fn note_register_carry(&self, carry: &RegisterCarry, names_bytes: usize) {
        let bytes = carry.encoded_len() + names_bytes;
        self.register_carry_state.record(
            bytes,
            carry.stages.len(),
            carry.events.len(),
            self.register_carry_limit(),
            crate::physical_now_ms(),
        );
    }

    /// What a page's rows have of [`SNAPSHOT_PAGE_BYTES`] once its other parts,
    /// `fixed` bytes of them, are counted; a test's own room when it set one, or
    /// what a test's own page budget leaves them.
    pub(crate) fn snapshot_rows_room(&self, fixed: usize) -> usize {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            use std::sync::atomic::Ordering::Relaxed;
            let set = self.snapshot_room_for_test.load(Relaxed);
            if set != 0 {
                return set;
            }
            let page = self.snapshot_page_bytes_for_test.load(Relaxed);
            if page != 0 {
                return page.saturating_sub(fixed);
            }
        }
        SNAPSHOT_PAGE_BYTES.saturating_sub(fixed)
    }

    /// Give every snapshot page a budget of `bytes` in place of
    /// [`SNAPSHOT_PAGE_BYTES`], which its other parts are counted against as there,
    /// for a test of that count without 63 MiB of rows; `None` for the real one.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_snapshot_page_bytes_for_test(&self, bytes: Option<usize>) {
        let bytes = bytes.unwrap_or(0);
        self.snapshot_page_bytes_for_test.store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// Give every snapshot page `bytes` for its rows, whatever its other parts
    /// take, for a test that pages by bytes without writing 63 MiB; `None` for
    /// [`SNAPSHOT_PAGE_BYTES`] less them.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_snapshot_room_for_test(&self, bytes: Option<usize>) {
        self.snapshot_room_for_test.store(bytes.unwrap_or(0), std::sync::atomic::Ordering::Relaxed);
    }

    /// Call `hook` at the start of every snapshot page this member serves, with the cursor the page is asked after (`None` for page
    /// one), before anything of the page is read; `None` takes it off. For a test that does to a sender what a client does between two
    /// pages of a join.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_snapshot_reader_hook_for_test(
        &self,
        hook: Option<std::sync::Arc<SnapshotReaderHook>>,
    ) {
        *self.snapshot_reader_hook_for_test.lock() = hook;
    }

    /// The stages this member has restarted a whole-database join with `peer` for, and so does not restart it for again; empty once the
    /// join completes.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn snapshot_restarted_for_test(&self, peer: NodeId) -> Vec<CollectionId> {
        self.snapshot_restarted
            .lock()
            .get(&peer)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Record that this member already restarted a join with `peer` for `stages`, as a restart does.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn note_restarted_for_test(&self, peer: NodeId, stages: &[CollectionId]) {
        self.snapshot_restarted.lock().entry(peer).or_default().extend(stages.iter().copied());
    }

    /// Whole-database joins this member restarted since start (`kimmy_snapshot_join_restarts_total`): the sender buried a stage after
    /// the first page read it, by an event the first page's grant does not cover.
    pub fn snapshot_join_restarts(&self) -> u64 {
        self.snapshot_join_restarts.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Stages a completed join's last page listed as not alive at the sender that this member left standing, or held none of, and did not
    /// restart for (`kimmy_snapshot_listed_stages_left_total`): the sender's burial of them is not a fact this member has.
    pub fn snapshot_listed_stages_left(&self) -> u64 {
        self.snapshot_listed_stages_left.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Lift the caps a client write is held to (ADR-250) for this engine, so a test
    /// can store a document or an `_id` over them: state a peer could carry that no
    /// client could write.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn lift_admission_caps_for_test(&self) {
        self.caps_lifted_for_test.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether the caps of a client write apply (always, outside a test).
    pub(crate) fn caps_apply(&self) -> bool {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            !self.caps_lifted_for_test.load(std::sync::atomic::Ordering::Relaxed)
        }
        #[cfg(not(any(test, feature = "test-hooks")))]
        {
            true
        }
    }

    fn collection_states(&self) -> Result<Vec<CollectionState>> {
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;

        let mut out = Vec::new();
        for row in collections.iter()? {
            let (_, value) = row?;
            let meta: CollectionMeta = crate::codec::from_row(value.value())?;
            out.push(CollectionState::from(meta));
        }
        Ok(out)
    }

    /// One page's rows, documents and tombstones, resuming after `cursor` (its
    /// key in the stored form): up to [`SNAPSHOT_PAGE`] of them, and within the
    /// `room` bytes the page has for them ([`SNAPSHOT_PAGE_BYTES`]).
    ///
    /// **Collection by collection, in id order**, each its rows of `docs` in key
    /// order, which is `(collection, id)`; a scoped snapshot is the same walk over
    /// its one collection.
    ///
    /// Only the rows of a collection that stands, read in this walk's own
    /// transaction: under an id with no collection over it lies what a drop left
    /// for the drop purger (ADR-189), or residue an older collector orphaned, a
    /// life that has ended, which a receiver must never be handed.
    ///
    /// **Bytes** (ADR-249): each row is counted at its body, its `_id` as it
    /// crosses and a bound on its framing, with the cursor the page would cut at
    /// it. A row that does not fit what the page has left goes first on the next;
    /// one that does not fit a page holding nothing else is refused, naming it,
    /// unless this is the first page (`first`), whose definitions it waits behind.
    #[allow(clippy::type_complexity)]
    fn snapshot_rows(
        &self,
        after: Option<SnapshotCursor>,
        scope: Option<CollectionId>,
        room: usize,
        first: bool,
    ) -> Result<(Vec<SnapshotDoc>, Vec<SnapshotTombstone>, Option<SnapshotCursor>, RowsWalk)> {
        use std::ops::Bound;

        /// A document or a tombstone a page sends, once it is known to fit.
        enum PageRow {
            Document(SnapshotDoc),
            Tombstone(SnapshotTombstone),
        }

        let txn = self.db().begin_read()?;
        // A page served to a peer, which no client asked for, so it ends at the
        // signal.
        let walk = self.walk(WalkScope::Background);
        let docs = open_walk_table(&txn, tables::DOCS, walk)?;
        // The records this member holds aside (AS-4): walked beside the documents, a row of the side sorting right after
        // the stored row of its chunk, so a page carries them in the form of stored rows and its cursor covers both. A
        // whole snapshot grants this member's coverage, which covers their entries: a page that left them out would
        // lose them for the receiver, which no member sends them again.
        let side = open_walk_table(&txn, tables::VECTOR_ASIDE, walk)?;
        // Only a whole-database walk grants coverage, so only it carries the side: a scoped page, a converge's
        // included, grants nothing, and an entry still brings what it leaves out.
        let carries_the_side = scope.is_none();
        // The collections that stand (the scoped one, for a scoped walk): a
        // drop's rows lie under their id for as long as its purge runs, so this
        // is an ordinary state, not a narrow one. Read in the walk's own
        // transaction, so the set and the rows are one snapshot.
        let live: std::collections::BTreeSet<u64> = {
            let collections = open_walk_table(&txn, tables::COLLECTIONS, walk)?;
            let mut live = std::collections::BTreeSet::new();
            for row in collections.iter()? {
                let (_, value) = row?;
                let meta: CollectionMeta = crate::codec::from_row(value.value())?;
                if scope.is_none_or(|id| id == meta.id) {
                    live.insert(meta.id.0);
                }
            }
            live
        };
        let next_after = |id: u64| {
            // not a row: the next collection id the walk visits, from the set above.
            live.range((Bound::Excluded(id), Bound::Unbounded)).next().copied()
        };

        // Where a snapshot of one collection ends: the last key it held when the first page
        // was served, carried by every cursor after it (`SnapshotCursor::until_key`).
        let until: Option<Vec<u8>> = match (&after, scope) {
            // Only a snapshot of one collection ends at a key: a whole-database walk grants
            // coverage, so cutting it would lose the rows past the cut for good.
            (Some(cursor), Some(_)) => cursor.until_key.clone(),
            (Some(_), None) => None,
            (None, Some(id)) => {
                let end = match id.0.checked_add(1) {
                    Some(next) => Bound::Excluded((next, [].as_slice())),
                    None => Bound::Unbounded,
                };
                let mut rows = docs.range((Bound::Included((id.0, [].as_slice())), end))?;
                if let Some(row) = rows.next_back() {
                    Some(row?.0.value().1.to_vec())
                } else {
                    None
                }
            }
            (None, None) => None,
        };
        let mut out = Vec::new();
        let mut deleted = Vec::new();
        // What the page's rows have used of `room`.
        let mut used = 0usize;
        // Where the walk stands: after the last row this page sent, across
        // collections, or where it began. What a page cut short, by count or by
        // bytes, resumes after.
        let mut resume: Option<(u64, Vec<u8>)> = None;
        // The collection being walked, and the key after which: `None` from its
        // first row.
        let mut at: (u64, Option<Vec<u8>>) = match after {
            // not a row: the first standing collection id, from the set above.
            None => match live.iter().next() {
                Some(lowest) => (*lowest, None),
                None => return Ok((out, deleted, None, RowsWalk { used: 0, end: None })),
            },
            Some(cursor) => (cursor.collection.0, Some(cursor.after_key)),
        };
        // A page cut short: after the last row it sent.
        let resumed = |resume: &Option<(u64, Vec<u8>)>| {
            resume.clone().map(|(collection, after_key)| SnapshotCursor {
                collection: CollectionId(collection),
                after_key,
                until_key: until.clone(),
                carry: Carry::Done,
            })
        };
        loop {
            let (id, after_key) = at;
            if resume.is_none() || after_key.is_none() {
                // not a row: where this collection's walk begins.
                resume = Some((id, after_key.clone().unwrap_or_default()));
            }
            if live.contains(&id) {
                // `Excluded` on the resume point, so the row that ended the last
                // page is not sent twice.
                let start = match &after_key {
                    Some(key) => Bound::Excluded((id, key.as_slice())),
                    None => Bound::Included((id, [].as_slice())),
                };
                let end = match id.checked_add(1) {
                    Some(next) => Bound::Excluded((next, [].as_slice())),
                    None => Bound::Unbounded,
                };
                // The rows aside of a key sort right after its stored row (`tables::VECTOR_ASIDE`), so a walk resumed
                // after a key resumes the side after every set of it. An empty key is no key: a cursor that names where
                // a collection's walk begins, which resumes the side from its first row.
                let side_after = after_key
                    .as_deref()
                    .filter(|key| !key.is_empty())
                    .map(crate::vector_aside::past_every_set);
                let side_start = match &side_after {
                    Some(key) => Bound::Excluded((id, key.as_slice())),
                    None => Bound::Included((id, [].as_slice())),
                };
                let mut stored = docs.range((start, end))?;
                let mut aside = side.range((side_start, end))?;
                // The next row of each walk, read ahead and owned: its key in the collection and its value. A row that
                // does not read is the walk's error, taken with `?` here.
                macro_rules! ahead {
                    ($rows:expr) => {{
                        let row = $rows.next().transpose()?;
                        row.map(|(key, value)| (key.value().1.to_vec(), value.value().to_vec()))
                    }};
                }
                let mut next_stored: Option<(Vec<u8>, Vec<u8>)> = ahead!(stored);
                let mut next_aside: Option<(Vec<u8>, Vec<u8>)> =
                    if carries_the_side { ahead!(aside) } else { None };
                loop {
                    let stored_key = next_stored.as_ref().map(|(key, _)| key.clone());
                    let side_key = next_aside
                        .as_ref()
                        .map(|(key, _)| crate::vector_aside::chunk_key_of(key).to_vec());
                    // The next key of the two walks, and **every row at it, the stored row and the rows aside, as one
                    // unit a page never cuts**: the cursor names a key, and a promotion between two pages moves a row
                    // from the side to the stored row of its own key, so a page cut inside a key would lose it.
                    let doc_key = match (stored_key, side_key) {
                        (None, None) => break,
                        (Some(key), None) | (None, Some(key)) => key,
                        (Some(left), Some(right)) => left.min(right),
                    };
                    // A scoped snapshot ends at the last key it had when it began.
                    if until.as_deref().is_some_and(|until| doc_key.as_slice() > until) {
                        break;
                    }
                    if out.len() + deleted.len() >= SNAPSHOT_PAGE {
                        // Another row exists past a full page, so there is a next
                        // page; the cursor names the last row sent. Looking one
                        // row ahead is what lets a snapshot of exactly a page's
                        // worth end here rather than with an empty page after it.
                        return Ok((out, deleted, resumed(&resume), RowsWalk { used, end: None }));
                    }
                    let mut unit: Vec<(usize, PageRow)> = Vec::new();
                    if next_stored.as_ref().is_some_and(|(key, _)| *key == doc_key) {
                        let (_, value) = next_stored.take().expect("read ahead");
                        next_stored = ahead!(stored);
                        let record = codec::decode_doc_record_with_meta(&value)?;
                        // A tombstone travels by KEY (ADR-167): it has no `_id` to
                        // recover, so it cannot be a `SnapshotDoc`, and a receiver
                        // below this node's horizon may well hold the document.
                        if !record.is_live() {
                            let state = record.meta.as_ref().map_or(0, Vec::len);
                            let bytes = tombstone_wire_len(doc_key.len(), state);
                            let tombstone = SnapshotTombstone {
                                collection: CollectionId(id),
                                key: doc_key.clone(),
                                stamp: record.stamp,
                                id: record.tombstone_id(),
                                meta: record.meta,
                            };
                            unit.push((bytes, PageRow::Tombstone(tombstone)));
                        } else if let Some(document) = record.document()?
                            && let Some(value) = document.get(crate::ID_FIELD)
                        {
                            let doc_id = DocId::try_from_bson(value)?;
                            let state = record.meta.as_ref().map_or(0, Vec::len);
                            let bytes = document_wire_len(record.body.len(), state, &doc_id);
                            let document = SnapshotDoc {
                                collection: CollectionId(id),
                                id: doc_id,
                                stamp: record.stamp,
                                body: Some(record.body),
                                meta: record.meta,
                            };
                            unit.push((bytes, PageRow::Document(document)));
                        }
                    }
                    // The rows aside at the key (AS-4), in the form of stored rows: the receiver puts each through its
                    // own door.
                    while next_aside.as_ref().is_some_and(|(key, _)| {
                        crate::vector_aside::chunk_key_of(key) == doc_key.as_slice()
                    }) {
                        let (_, value) = next_aside.take().expect("read ahead");
                        next_aside = ahead!(aside);
                        let entry = crate::vector_aside::decode_row(&value)?;
                        let (Some(doc_id), Some(body)) = (entry.doc_id, entry.body) else {
                            continue;
                        };
                        let state = entry.meta.as_ref().map_or(0, Vec::len);
                        let bytes = document_wire_len(body.len(), state, &doc_id);
                        let document = SnapshotDoc {
                            collection: CollectionId(id),
                            id: doc_id,
                            stamp: entry.stamp,
                            body: Some(body),
                            meta: entry.meta,
                        };
                        unit.push((bytes, PageRow::Document(document)));
                    }
                    let bytes: usize = unit.iter().map(|(bytes, _)| bytes).sum();
                    // With the cursor the page cuts if it ends at this key, whose
                    // key crosses as an array: one cursor a page, so reserved with
                    // each key and not added up.
                    let reserved =
                        cursor_reserve(doc_key.len(), until.as_ref().map_or(0, Vec::len));
                    if !unit.is_empty() && used + bytes + reserved > room {
                        if out.is_empty() && deleted.is_empty() && !first {
                            self.note_too_large_for_a_page(id, &doc_key);
                            let what = match &unit[0].1 {
                                PageRow::Document(document) if unit.len() == 1 => format!(
                                    "document with {} of collection {}",
                                    id_name(&document.id),
                                    document.collection
                                ),
                                PageRow::Document(document) => format!(
                                    "the {} rows of a vector record with {} of collection {}, held and aside",
                                    unit.len(),
                                    id_name(&document.id),
                                    document.collection
                                ),
                                PageRow::Tombstone(tombstone) => {
                                    format!("a tombstone of collection {}", tombstone.collection)
                                }
                            };
                            return Err(crate::StorageError::SnapshotRowTooLarge {
                                what,
                                bytes: bytes + reserved,
                                room,
                            });
                        }
                        // Not on this page: first on the next.
                        return Ok((out, deleted, resumed(&resume), RowsWalk { used, end: None }));
                    }
                    used += bytes;
                    for (_, item) in unit {
                        match item {
                            PageRow::Document(document) => out.push(document),
                            PageRow::Tombstone(tombstone) => deleted.push(tombstone),
                        }
                    }
                    resume = Some((id, doc_key));
                }
            }
            // The collection's rows are done: on to the next.
            match next_after(id) {
                Some(next) => at = (next, None),
                None => {
                    return Ok((out, deleted, None, RowsWalk { used, end: resumed(&resume) }));
                }
            }
        }
    }

    /// The first collection `page` defines that this node cannot create yet,
    /// because it is absent here and a drop's rows remain under its id; every
    /// such id is asked for next.
    fn page_waits_on_a_purge(
        &self,
        page: &SnapshotPage,
        carried: &[Judged<'_>],
    ) -> Result<Option<CollectionId>> {
        let mut waits = None;
        // A row the page carries that makes a collection gone here again waits on the drop's rows as a definition does: the
        // remake would be made over them. The carry's merge makes it, in the page's transaction, and a page whose first pages staged
        // the row is waited for there.
        for judged in carried {
            let crate::register::CarriedRowKind::Options(options) = &judged.kind else { continue };
            let id = CollectionId::derive(&options.db, &options.name);
            if self.remake_is_wanted(id, None, Some(options))? && self.purge_pending(id)? {
                self.prioritise_purge(id);
                waits.get_or_insert(id);
            }
        }
        for state in &page.collections {
            match self.get_collection(&state.db, &state.name) {
                Ok(_) => continue,
                Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                    ..
                })) => {}
                Err(e) => return Err(e),
            }
            // A swapped name is not made again beside its buried identity: `restore_collection`'s swapped branch creates no identity, so
            // it has nothing to wait for (the same predicate as that branch). A vector shadow is judged by its PARENT's name: its own is
            // never swapped (no stage carries its prefix), and a shadow of a swapped name is not made either.
            if self.name_or_parent_is_swapped(&state.db, &state.name)? {
                continue;
            }
            let id = CollectionId::derive(&state.db, &state.name);
            // A definition the tombstone here makes history is not restored
            // (`restore_collection`'s rule), so it waits on nothing, unless a definition of it above the floor makes the collection
            // again.
            if self.the_register_marks(id)?
                || self.is_compacted_buried(&state.db, &state.name, id)?
            {
                continue;
            }
            let remade = self.remake_is_wanted(id, state_fact(state, &page.versions), None)?;
            if let Some(dropped) = self.ended_at(id)?
                && crate::sync::creation_is_history(state.created, dropped.hlc)
                && !remade
            {
                continue;
            }
            // Nor one the drop of its database makes history (ADR-229).
            if self.database_refusal(&state.db, state.created)?.is_some() && !remade {
                continue;
            }
            if self.purge_pending(id)? {
                self.prioritise_purge(id);
                waits.get_or_insert(id);
            }
        }
        Ok(waits)
    }

    /// Apply one page of a peer's snapshot, and move `progress` past it.
    ///
    /// The page's documents are one transaction: every one that wins
    /// last-writer-wins is written into it through `apply_remote_in_txn`,
    /// it is committed once if anything was written and aborted if nothing
    /// was, and what has to follow the commit — unique-violation records,
    /// change-stream publishes — is done after it in document order, the
    /// shape `commit_run` gives a replicated batch (ADR-119, ADR-152). The
    /// final page of a whole-database snapshot records the coverage the
    /// snapshot grants in that same transaction. A failure after the commit
    /// still advances `progress`: the page is durable, and asking for it
    /// again would only re-apply it as superseded.
    ///
    /// `progress` is the receiver's, carried between pages and rounds; a
    /// page applied under it is never asked for again.
    ///
    /// **A document whose clock is past the bound (U1) stops the snapshot here, never skips.** The page
    /// is one transaction, so the refusal rolls the whole page back: nothing on it is applied, `progress`
    /// does not move and no coverage is granted, and the answer is `Ok` with
    /// [`SnapshotApplied::clock_refused`] set, not an error, because the peer is not at fault. The same
    /// page is asked for again in a later round and applies once the document is due. Skipping the
    /// document instead would let the completed snapshot's coverage mark its origin covered, and it
    /// would never be sent again.
    pub fn apply_snapshot_page(
        &self,
        peer: NodeId,
        progress: &mut SnapshotProgress,
        page: &SnapshotPage,
    ) -> Result<SnapshotApplied> {
        // What the sender says about its own clock and coverage is believed up to the clock bound
        // and no further, once, before anything below reads it (see `believed_page`).
        let believed = self.believed_page(page);
        let page = believed.as_ref().unwrap_or(page);
        // A page restores state its coverage is granted for only when the snapshot completes: no state check hashes while one applies.
        let _fence = self.register_apply_fence().enter();
        // The pull is IN FLIGHT from before the first row of its first page is judged (ADR-272): a row the member already holds is judged
        // not news and not staged, and the pull relies on the copy staying until it completes, so the collector of the options rows leaves
        // every row alone while a pull is registered. In memory only: a pull a restart interrupts is sent again from page one.
        self.pulls_in_flight.lock().insert((peer, progress.scope));
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(crate::engine::FailPoint::SnapshotPageApply)?;
        let applied = match self.apply_snapshot_page_inner(peer, progress, page) {
            // The one place the refusal is turned into the page's stop: nothing else matches it.
            Err(crate::StorageError::ClockRefused(stop)) => {
                self.count_clock_refused(&stop.origin, 1);
                warn!(
                    origin = %stop.origin.node,
                    reason = %stop.reason,
                    stamp = ?stop.stamp,
                    due_in_ms = stop.due_in_ms,
                    "refused a snapshot page: a document, a delete, a drop or a creation on it is stamped more than \
                     max_clock_skew_secs ahead of this member's clock; the page was rolled back whole, the \
                     snapshot did not move, and it is asked for again and applies once it is due"
                );
                Ok(SnapshotApplied { clock_refused: Some(*stop), ..Default::default() })
            }
            other => other,
        };
        // The pull is over when its last page applied: nothing relies on a held copy after the grant.
        if applied.is_ok() && progress.is_complete() {
            self.pulls_in_flight.lock().remove(&(peer, progress.scope));
        }
        #[cfg(any(test, feature = "test-hooks"))]
        if applied.is_ok() {
            self.fail_if_armed(crate::engine::FailPoint::SnapshotPageAfterCommit)?;
        }
        applied
    }

    /// The page as this member may believe it (the frame check): `None` when its coverage is not past the clock
    /// bound, so a page is copied only when it was lying about the future.
    ///
    /// `versions` is the coverage the sender grants. A whole-database page's is absorbed into this member's
    /// witnessed and servable vectors, so a component far ahead would mark every real entry of its origin below it
    /// as held, never to be asked for; and it is the evidence that makes a carried drop or creation "named by the
    /// sender's coverage" and so safe to move this member's own clock to. It is clamped
    /// ([`Self::clamp_peer_vector`]): a component past the bound is lowered to it and an origin minted past it is
    /// left out, and a carried stamp past the bound is then not named, which the page's own judgement already
    /// ignores and warns of.
    ///
    /// The page's `tombstone_horizon` is **not** changed here: it is read raw by the young-stamp rule and clamped
    /// where it is adopted ([`Self::adoptable_horizon`]), because the two uses are safe in opposite directions.
    fn believed_page(&self, page: &SnapshotPage) -> Option<SnapshotPage> {
        let versions = self.clamp_peer_vector(&page.versions);
        if versions == page.versions {
            return None;
        }
        let mut believed = page.clone();
        believed.versions = versions;
        Some(believed)
    }

    /// The horizon a completed whole-database page may raise this member's own to: the sender's, and no further
    /// than this member's physical clock.
    ///
    /// Adoption is a maximum, written once and never lowered, so a horizon ahead of the clock would make this
    /// member forget every delete up to a future time, and a forgotten delete cannot be brought back. LOWERING what
    /// is adopted is the safe direction (tombstones are kept longer). An honest horizon is the sender's clock minus
    /// the tombstone retention, which 3.6 holds to at least the oplog retention plus the clock bound, and a
    /// sender's clock is at most the bound ahead of this member's: so it is at most this member's clock minus the
    /// oplog retention, and this clamp never bites on an honest sender. A sender whose horizon is ahead of the
    /// clock is counted under the sender in `kimmy_sync_clock_refused_total` and said once.
    fn adoptable_horizon(&self, peer: NodeId, sender: Hlc) -> Hlc {
        let now = Hlc::new(self.clock_bound_now_ms(), 0);
        if sender <= now {
            return sender;
        }
        self.count_clock_refused(
            &kimmy_core::Origin { node: peer, epoch: kimmy_core::Epoch::ZERO },
            1,
        );
        warn!(
            %peer,
            horizon = ?sender,
            now = ?now,
            "a snapshot page's tombstone horizon is ahead of this member's clock, which an honest sender's \
             never is; it is adopted only up to this member's clock"
        );
        now
    }

    /// U1 for the schema stamps a page carries (the frame check): the drops it names, and the creation,
    /// definition and floor stamps of the collections it defines. A stamp that carries no origin (a
    /// creation's `created`, a floor) is the sender's.
    fn refuse_far_future_definitions(&self, peer: NodeId, page: &SnapshotPage) -> Result<()> {
        let named = |hlc: Hlc| Stamp::new(hlc, peer, Epoch::ZERO);
        let mut stamps: Vec<Stamp> = Vec::new();
        stamps.extend(page.dropped);
        stamps.extend(page.dropped_database);
        stamps.extend(page.dropped_collections.iter().map(|(_, stamp)| *stamp));
        for state in &page.collections {
            stamps.push(named(state.created));
            stamps.extend(state.vector_changed);
            stamps.extend(state.validator_changed);
            stamps.extend(state.summary_changed);
            stamps.extend(
                [state.merge_policy_at, state.incarnation_floor, state.definition_floor]
                    .into_iter()
                    .flatten()
                    .map(named),
            );
        }
        let (bound, now) = (self.clock_bound(), self.clock_bound_now_ms());
        match stamps.iter().find_map(|stamp| bound.check_stamp(now, stamp)) {
            Some(stop) => Err(crate::StorageError::ClockRefused(Box::new(stop))),
            None => Ok(()),
        }
    }

    fn apply_snapshot_page_inner(
        &self,
        peer: NodeId,
        progress: &mut SnapshotProgress,
        page: &SnapshotPage,
    ) -> Result<SnapshotApplied> {
        // The wire boundary, first and before the policy dispatch (module docs):
        // every carried delete's key in the stored form, which is all any path
        // below reads. `page.next` is left as received.
        let deletes = CarriedDelete::of_page(page);
        // A drop or a creation the page carries, stamped more than `max_clock_skew_secs` ahead of this
        // member's clock, is refused until due whatever the collection's merge policy, before anything is
        // applied: the page is a stop, as a far-future document of a `field` collection is.
        self.refuse_far_future_definitions(peer, page)?;
        // A damaged row of the carry refuses the page before anything of it is applied (ADR-272).
        let carry_rows = judge_page_carry(progress.scope, page)?;
        // C6 / C10: handle scoped register answers and refuse any scoped page defining a hidden
        // collection (stage or recreation) before any policy dispatch or write.
        if progress.scope.is_none() && page.register_answer.is_some() {
            return Err(crate::StorageError::Corrupt(
                "a whole-database snapshot page carries a scoped register answer".into(),
            ));
        }
        if let Some(id) = progress.scope {
            if page.collections.iter().any(|state| {
                state.stage.is_some()
                    || kimmy_core::swap::logical_of_stage(&state.name).is_some()
                    || kimmy_core::logical_of_recreation(&state.name).is_some()
            }) {
                return Err(crate::StorageError::Corrupt(
                    "a scoped snapshot page defines a hidden collection".into(),
                ));
            }
            if let Some(answer) = &page.register_answer {
                if progress.policy == SnapshotPolicy::Converge {
                    return Ok(SnapshotApplied {
                        sender_dropped: true,
                        register_answer: Some(answer.clone()),
                        ..Default::default()
                    });
                }
                if matches!(answer, ScopedRegisterAnswer::Identity) {
                    self.record_answered_name_swapped(id, &page.versions);
                }
                progress.finish_after_one_page();
                if self.snapshot_progress_recorded(peer, progress.scope)? {
                    self.forget_snapshot_progress(peer, progress.scope)?;
                }
                return Ok(SnapshotApplied {
                    register_answer: Some(answer.clone()),
                    ..Default::default()
                });
            }
        }
        if progress.policy == SnapshotPolicy::Converge {
            return self.apply_converge_page(progress, page, &deletes);
        }
        if progress.policy == SnapshotPolicy::Definitions {
            return self.apply_definitions_page(progress, page);
        }
        // Definitions first, through the DDL path with transactions of its
        // own — the reason a replicated run ends at a schema change
        // (ADR-119) — so every document below has a collection to land in.
        // DENIALS FIRST, THEN DEFINITIONS. The order is load-bearing and the
        // reverse loses data.
        //
        // A collection the sender dropped and recreated arrives on the page as
        // a definition of the NEW life and a tombstone for the OLD one. If the
        // receiver holds the old life and definitions are restored first,
        // `restore_collection` sees the name already present and does nothing
        // -- it does not compare incarnations, which is ADR-155's second
        // residual -- and the tombstone then drops the life it found. The
        // receiver ends with NO collection at all, and on a completed
        // whole-database snapshot that is permanent, because the coverage
        // grant means the `CreateCollection` entry is never served to it
        // either.
        //
        // Applied first, the tombstone takes the old life, `restore_collection`
        // then finds the name absent, checks the tombstone it has just written
        // -- the new life's `created` is above it -- and creates the new life.
        //
        // The reverse order is safe in the other direction too: a receiver
        // holding a life NEWER than the tombstone keeps it, because
        // `aims_at_a_previous_incarnation` judges the tombstone against what
        // stands here whenever it runs.
        // A page defining a collection this node cannot create yet waits,
        // whole, before any of it is applied (ADR-189): `progress` is not
        // moved, so the same page comes again once the drop purger is done.
        if let Some(id) = self.page_waits_on_a_purge(page, &carry_rows)? {
            return Ok(SnapshotApplied { purge_pending: Some(id), ..Default::default() });
        }
        if let (Some(dropped), Some(id)) = (page.dropped, progress.scope) {
            self.witness_covered(&dropped, &page.versions);
            let held = self.collection_by_id(id)?.is_some();
            self.restore_collection_drop(id, dropped)?;
            if !held {
                self.record_the_shadow_a_page_names(id, dropped, page)?;
            }
        }
        if let Some(id) = progress.scope {
            self.apply_page_database_drop(id, page)?;
        }
        // The whole-database route's own denials, through the same predicate
        // the scoped one uses -- `restore_collection_drop` asks
        // `aims_at_a_previous_incarnation`, so a tombstone below the
        // incarnation standing here is ignored and one aimed at it takes it.
        //
        // Each is first held to what the sender's own coverage names (ADR-163).
        // The scoped route above cannot deny anything the pull was not about,
        // because it takes the id from `progress.scope` and never from the
        // page; this route takes both the id and the stamp from the wire, so
        // without a gate an arbitrary pair destroys an arbitrary collection.
        if progress.scope.is_none() {
            // C5: database tombstones are recorded here, while the database sweep runs ONCE after
            // the staged register is applied with the grant on the final page.
            self.apply_carried_drops(page, progress.pages == 0)?;
        }
        // And the indexes it dropped, on both routes, before the definitions for the
        // reason above: an index dropped and recreated arrives as the new
        // definition and the old drop (ADR-225).
        self.apply_carried_index_drops(page, progress.scope)?;
        let mut ddl_refused = 0usize;
        let mut withheld: Vec<Stamp> = Vec::new();
        // What a stage's creation arm may seed against: on a whole-database pull, the grant (the
        // first page's vector, which is this page's own on the first page); none on a collection's
        // own pull
        let seed_grant = match (progress.scope, progress.pages) {
            (Some(_), _) => None,
            (None, 0) => Some(page.versions.clone()),
            (None, _) => progress.granted.clone(),
        };
        for state in &page.collections {
            // The sender's tombstone for this id, which a whole page carries
            // (ADR-162): the burial of a life the arriving one followed is named
            // by it when it is the drop the floor stands for (ADR-236).
            let carried = match progress.scope {
                Some(_) => None,
                None => {
                    let id = CollectionId::derive(&state.db, &state.name);
                    page.dropped_collections.iter().find(|(c, _)| *c == id).map(|(_, s)| *s)
                }
            };
            let shadow_on_page = (!kimmy_core::vector_meta::is_shadow(&state.name))
                .then(|| {
                    let shadow_name = kimmy_core::vector_meta::shadow_name(&state.name);
                    page.collections.iter().find(|s| s.db == state.db && s.name == shadow_name)
                })
                .flatten();
            // When a whole-database snapshot disables a parent's vectors AND carries the shadow
            // dated strictly above that disable stamp, the sender genuinely holds post-floor
            // shadow facts (a remade/kept shadow above the disable). Pass that stamp so the
            // receiver defers retirement only if it is also above the receiver's own drop floor.
            let shadow_page_created = if state.vector.is_none()
                && let Some(changed) = state.vector_changed
                && let Some(shadow_state) = shadow_on_page
                && shadow_state.created > changed.hlc
            {
                Some(shadow_state.created)
            } else {
                None
            };
            let shadow_kept_above_floor = state.incarnation_floor.is_some_and(|floor| {
                shadow_on_page.is_some_and(|s| {
                    s.stage.is_none()
                        && s.created > floor
                        && (state.vector.is_some()
                            || state.vector_changed.is_none_or(|changed| s.created > changed.hlc))
                })
            });
            let restored = self.restore_collection(
                state,
                &page.versions,
                carried,
                seed_grant.as_ref(),
                shadow_page_created,
                shadow_kept_above_floor,
            );
            // A vector shadow the page named and this member did not make, for being history by its parent, leaves a
            // record under its id (ADR-231).
            if restored.is_ok() && kimmy_core::summary_meta::is_any_shadow(&state.name) {
                self.record_a_shadow_refused_as_history(&state.db, &state.name, state.created)?;
            }
            match restored {
                // The one place a step's "gone" is judged, on a page. Gone on, the page would be credited with the
                // definitions it could not put anywhere, and what the carried options row or a document then makes
                // again holds none of them.
                Ok(Restored::Gone) => {
                    info!(
                        db = %state.db,
                        collection = %state.name,
                        "a collection a snapshot page was restoring went while its definitions were; the page stops \
                         here without moving on, and is judged from its top when it is asked for again"
                    );
                    let id = CollectionId::derive(&state.db, &state.name);
                    return Ok(SnapshotApplied { overtaken: Some(id), ..Default::default() });
                }
                Ok(Restored::Done(refused)) => {
                    ddl_refused += refused;
                    if progress.scope.is_none() {
                        withheld.extend(self.definitions_a_refused_life_keeps(state)?);
                    }
                }
                // The page's own drops just buried a life of this name, and
                // its rows are the purger's now. What the page committed so
                // far is its drops and the definitions before this one, and
                // both are idempotent when the page is asked for again: the
                // tombstone is already here, and a definition present is left
                // alone. Nothing past them is applied, and `progress` is not
                // moved.
                Err(crate::StorageError::CollectionPurging { id, .. }) => {
                    return Ok(SnapshotApplied { purge_pending: Some(id), ..Default::default() });
                }
                Err(e) => return Err(e),
            }
        }
        // A scoped page from a sender that holds no life of the collection, which leaves
        // it absent here: the answer to a stop at a definition stamped after the drop, for
        // every definition the sender's coverage names (`Engine::answered_by_a_page`,
        // ADR-236 item 4). On the first page, the one that carries the definition when
        // the sender holds one, and on any page that carries the collection's drop: its
        // sender lacked the collection when it cut that page, and read its vector first.
        // A pull cut short while the sender held a life, and resumed after it buried it,
        // is answered so. Not on every page: a resumed page from a sender that holds a
        // life carries no definition either.
        if let Some(id) = progress.scope
            && (progress.pages == 0 || page.dropped.is_some())
            && page.collections.is_empty()
            && self.collection_by_id(id)?.is_none()
        {
            self.record_answered_absent(id, &page.versions);
        }
        let shadows_missing = self.shadows_missing(page)?;
        let shadows_orphaned = self.shadows_orphaned(page)?;

        // The coverage a whole-database snapshot grants is the first page's
        // vector (module docs), remembered here and recorded with the last. Short of
        // each definition of a life this page left absent here that its drop keeps
        // (`definitions_a_refused_life_keeps`): this member takes it as the entries
        // route does, once the life reaches it.
        if progress.scope.is_none() && progress.pages == 0 {
            let mut granted = page.versions.clone();
            for stamp in withheld {
                if stamp.hlc <= granted.get(stamp.origin()) {
                    granted.insert(stamp.origin(), stamp.hlc.predecessor());
                }
            }
            progress.granted = Some(granted);
        }
        let complete = page.next.is_none();
        // The page that ENDS the carry's walk: the names and options rows are merged there, in that page's transaction and BEFORE
        // the pull's first document is applied, and not at the grant, so that every remake from a carried row happens before any document of
        // the pull. A whole-database pull ends its carry on the page whose cursor leaves it (the first page when the rows fit it, with the
        // documents after them; otherwise a later page that holds nothing else); a scoped pull, whose rows ride its first page only, ends it
        // on that page. The register's events and stage rows stay staged until the grant.
        let carry_done_before = match progress.scope {
            Some(_) => progress.pages > 0,
            None => progress.after().is_some_and(|cursor| cursor.carry == Carry::Done),
        };
        let carry_done_after = progress.scope.is_some()
            || page.next.as_ref().is_none_or(|next| next.carry == Carry::Done);
        let ends_the_carry = !carry_done_before && carry_done_after;
        // Until the carry ends a page's rows are staged. From the page that ends it ONWARD, the rows a page carries are merged in that page's
        // own transaction, before its documents and before the register is applied: the last page of a whole pull carries the names rows of
        // the register's events (`snapshot_page`), which are neither staged nor refused, and the events are named from them.
        let merges_here = ends_the_carry || (carry_done_before && !carry_rows.is_empty());
        // Cloned rather than borrowed: the borrow would outlive the page's
        // transaction and keep `progress` frozen past the point it is
        // advanced. It is one vector, on the last page only.
        let grant = if complete { progress.granted.clone() } else { None };

        let page_notes = if progress.scope.is_none() {
            fact_notes_of_page(page, &carry_rows)
        } else {
            Vec::new()
        };
        let has_new_notes = page_notes.iter().any(|n| !progress.carried_facts.contains(n));
        let persist_new_notes = has_new_notes && self.has_pending_register_repair_records()?;
        let holds_stage = (progress.pages == 0 || ends_the_carry || complete)
            && self.carry_stage_has_rows(peer, progress.scope)?;
        let stale = progress.pages == 0 && holds_stage;
        let owes_a_merge = ends_the_carry && holds_stage;

        // Gather staged + inline register work on the last page of a whole-database pull, and
        // apply prefix chunks in bounded write transactions (holding purges via `PURGE_NOT_BEFORE`)
        // whenever the staged work exceeds the chunk size.
        let mut final_register_work: Option<crate::register::StagedRegisterWork> = None;
        let mut all_carried_events_for_restart: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut prefix_settled_names: Vec<(String, String)> = Vec::new();
        let mut names_already_merged = false;
        if let Some(granted) = &grant {
            let staged_reg = if progress.pages > 0 {
                let txn = self.db().begin_read()?;
                read_register_stage(&txn, peer, progress.scope)?
            } else {
                Vec::new()
            };
            let work = Self::collect_staged_register_work(
                &staged_reg,
                &carry_rows,
                page.register.as_ref(),
            )?;
            all_carried_events_for_restart = work.events.clone();
            let chunk = self.register_apply_chunk();
            let total_rows = work.stages.len()
                + work.drop_facts.len()
                + work.register_drops.len()
                + work.events.len()
                + work.out_loss.len()
                + work.versions.len();
            if total_rows > chunk {
                // Ensure names/options from this page are merged before chunked register apply
                // resolves unnamed groups.
                if merges_here {
                    let txn = self.begin_write(WriterHolder::Repair)?;
                    let (merged, named) = merge_carry(
                        &txn,
                        peer,
                        progress.scope,
                        progress.pages == 0,
                        false,
                        &carry_rows,
                    )?;
                    let mut remade_now = Vec::new();
                    let mut wrote_names = merged;
                    for id in named {
                        match self.remake_in_txn(&txn, id, None)? {
                            Remade::Made(meta) => {
                                remade_now.push((meta.db.clone(), meta.name.clone()));
                                wrote_names = true;
                            }
                            Remade::Purging { id, .. } => {
                                txn.abort()?;
                                return Ok(SnapshotApplied {
                                    purge_pending: Some(id),
                                    ..Default::default()
                                });
                            }
                            Remade::Held | Remade::Unwanted => {}
                        }
                    }
                    if wrote_names {
                        txn.commit()?;
                        for (db, name) in &remade_now {
                            self.finish_what_a_held_shadow_owes(db, name)?;
                        }
                    } else {
                        txn.abort()?;
                    }
                    names_already_merged = true;
                }
                let (remaining, settled) =
                    self.apply_staged_register_prefix_chunks(work, granted, chunk)?;
                prefix_settled_names = settled;
                final_register_work = Some(remaining);
            } else {
                final_register_work = Some(work);
            }
        }

        let mut applied = 0usize;
        let mut superseded = 0usize;
        let mut failed = None;
        let mut discharged_register_records = Vec::new();
        let mut persisted_meta: Option<(CursorLiveReasons, Option<u64>)> = None;
        let restart_clears_old_cursor = progress.pages == 0
            && !complete
            && progress.scope.is_none()
            && self.snapshot_progress_has_carried_facts(peer, None)?;
        if !page.documents.is_empty()
            || !deletes.is_empty()
            || grant.is_some()
            || !page.carried.is_empty()
            || stale
            || owes_a_merge
            || persist_new_notes
            || restart_clears_old_cursor
        {
            // Resolved per distinct collection rather than per document —
            // a page is one collection's worth of documents, usually — and
            // outside the writer, from the state the definitions above left.
            // The same memo a batch carries, for the same two questions
            // (`sync::Memo`); nothing below is a schema change, so it stands
            // for the whole page.
            let mut memo = Memo::default();
            let txn = self.begin_write(WriterHolder::Repair)?;
            if let Some(since) = progress.in_place_since {
                txn.applies_in_place_of_entries(since);
            }
            let mut pending = Vec::new();
            // The collections this page makes again from their rows, which can stand over a held vector shadow.
            let mut remade: Vec<(String, String)> = Vec::new();
            // The rows of the carry, merged before the first document of the pull: this is the page that ends the carry's walk.
            let mut merged_before_the_documents = false;
            if merges_here && !names_already_merged {
                let (merged, named) = merge_carry(
                    &txn,
                    peer,
                    progress.scope,
                    progress.pages == 0,
                    !complete && progress.scope.is_none(),
                    &carry_rows,
                )?;
                merged_before_the_documents = merged;
                // Every remake from a carried row happens here, before any document of the pull: a collection that is gone here, whose
                // row now says it was made above its floor, is made again from the row. One whose drop's rows are not purged yet makes
                // the page wait whole, as a page that defines one it cannot create does: nothing of it is kept.
                for id in named {
                    match self.remake_in_txn(&txn, id, None)? {
                        Remade::Made(meta) => {
                            remade.push((meta.db.clone(), meta.name.clone()));
                            memo.put_collection(*meta);
                            merged_before_the_documents = true;
                        }
                        Remade::Purging { id, .. } => {
                            txn.abort()?;
                            return Ok(SnapshotApplied {
                                purge_pending: Some(id),
                                ..Default::default()
                            });
                        }
                        Remade::Held | Remade::Unwanted => {}
                    }
                }
            }
            // Documents whose stored state moved with the document as it was: written into the transaction.
            let mut state_moved = 0usize;
            // Versions of a buried physical a page brought that were kept and judged: writes into the transaction.
            let mut retained = 0usize;
            let mut named_refusals = 0usize;
            for document in &page.documents {
                let mut collection = self.memo_collection(&mut memo, document.collection)?;
                // A document stamped above the floor of a collection that is gone here makes it again from its row, in the
                // page's transaction: one whose drop's rows are not purged yet makes the page wait whole
                if collection.is_none() {
                    if self
                        .memo_gone_plan(&mut memo, document.collection)?
                        .wants(Some(document.stamp.hlc))
                    {
                        match self.remake_in_txn(
                            &txn,
                            document.collection,
                            Some(document.stamp.hlc),
                        )? {
                            Remade::Made(meta) => {
                                remade.push((meta.db.clone(), meta.name.clone()));
                                collection = Some(memo.put_collection(*meta));
                            }
                            Remade::Purging { id, .. } => {
                                txn.abort()?;
                                return Ok(SnapshotApplied {
                                    purge_pending: Some(id),
                                    ..Default::default()
                                });
                            }
                            Remade::Held => {
                                memo.forget_collection(document.collection);
                                collection =
                                    self.memo_collection(&mut memo, document.collection)?;
                            }
                            Remade::Unwanted => {}
                        }
                    } else if let Some(body) = document.body.as_deref()
                        && self
                            .memo_has_standing_parent_for_shadow(&mut memo, document.collection)?
                    {
                        match self.remake_shadow_in_txn(
                            &txn,
                            document.collection,
                            document.stamp.hlc,
                            crate::remake::ShadowFact::Document(body),
                        )? {
                            crate::remake::ShadowRemake::Made(meta) => {
                                remade.push((meta.db.clone(), meta.name.clone()));
                                collection = Some(memo.put_collection(*meta));
                            }
                            crate::remake::ShadowRemake::Purging { id, .. } => {
                                txn.abort()?;
                                return Ok(SnapshotApplied {
                                    purge_pending: Some(id),
                                    ..Default::default()
                                });
                            }
                            crate::remake::ShadowRemake::Held => {
                                memo.forget_collection(document.collection);
                                collection =
                                    self.memo_collection(&mut memo, document.collection)?;
                            }
                            crate::remake::ShadowRemake::History => {
                                superseded += 1;
                                continue;
                            }
                            crate::remake::ShadowRemake::Unwanted => {}
                        }
                    }
                }

                // The predicate the entries path applies, applied here too:
                // `apply_remote_in_txn` below decides last-writer-wins on the
                // document's own stamp and consults neither the tombstone nor
                // the incarnation floor, so a repair pulled from a peer that
                // has not applied the drop yet wrote the buried life straight
                // back in.
                if self.is_history(
                    &mut memo,
                    collection.as_deref(),
                    document.collection,
                    document.stamp,
                )? {
                    // a version of a physical a register event buried here is a late write, kept and judged
                    retained +=
                        usize::from(self.retain_page_version_in(&txn, &page_version(document))?);
                    superseded += 1;
                    continue;
                }
                // And a vector chunk made from what its parent's bound has ended (ADR-231).
                if let (Some(shadow), Some(body)) =
                    (collection.as_deref(), document.body.as_deref())
                    && self.refuses_chunk_of_history_in(&txn, shadow, body)?
                {
                    superseded += 1;
                    continue;
                }

                let Some(collection) = collection else {
                    // Gone here with a tombstone to say so — including the
                    // definition on this very page that `restore_collection`
                    // refused to recreate over one — is history, exactly as
                    // it is in `sync::apply_one`. Without one it means a
                    // truncated or reordered snapshot: the definition should
                    // have arrived on the first page. Not a failure of the
                    // page (a physical of a swapped name this member never
                    // held, or a vector shadow whose parent was buried, is
                    // covered by the grant and skipped, and failing would
                    // stall a join for good), but loud and counted, by
                    // whether the grant covers the document.
                    if self.memo_dropped_at(&mut memo, document.collection)?.is_some() {
                        superseded += 1;
                        continue;
                    }
                    let granted = progress.granted.as_ref().unwrap_or(&page.versions);
                    let within_grant = document.stamp.hlc <= granted.get(document.stamp.origin());
                    self.count_snapshot_document_skipped(within_grant);
                    crate::vector_removal::Unnamed::NoCollection.say();
                    warn!(
                        collection = document.collection.0,
                        within_grant, "snapshot document has no collection: skipped"
                    );
                    continue;
                };

                // Reconstructed as an ordinary replicated write, so
                // last-writer-wins decides, indexes are maintained, and a
                // unique violation is reported rather than smuggled past the
                // check.
                let entry = OplogEntry {
                    stamp: document.stamp,
                    kind: OpKind::Replace,
                    collection: collection.id,
                    doc_id: Some(document.id.clone()),
                    body: document.body.clone(),
                    meta: document.meta.clone(),
                };
                // `Hold`: a snapshot document must not move the vectors —
                // the coverage is granted once, below, and the reason is on
                // `Position::Hold`.
                match self.apply_remote_in_txn(&txn, &collection, &entry, Position::Hold)? {
                    RemoteApplied::Applied { id, violations, unkeyed, .. } => {
                        pending.push(Pending { collection, entry, id, violations, unkeyed });
                    }
                    // The state stored for the document moved and the document did not: the row is in
                    // this transaction, and a page that aborts for want of a write would roll it back.
                    RemoteApplied::Written { .. } => state_moved += 1,
                    // A refusal that was named: the page commits it, and it moved nothing a count reads.
                    RemoteApplied::Refused { .. } => named_refusals += 1,
                    RemoteApplied::Superseded { .. } => {}
                }
            }

            // The page's deletes, in the same transaction as its documents, so
            // they share its cursor and, on the last page, its grant (ADR-167).
            let recorded = match self.apply_carried_document_deletes(
                &txn,
                &mut memo,
                &deletes,
                &mut pending,
                &mut superseded,
                None,
                &mut remade,
            ) {
                Ok(recorded) => recorded,
                // a delete above the floor of a gone collection whose drop's rows are not purged yet: the page waits whole
                Err(crate::StorageError::CollectionPurging { id, .. }) => {
                    txn.abort()?;
                    return Ok(SnapshotApplied { purge_pending: Some(id), ..Default::default() });
                }
                Err(e) => return Err(e),
            };

            // Only a *completed* snapshot grants coverage: adopting it
            // earlier would stop the receiver asking for pages it has not
            // been sent. It rides in the last page's transaction, so a
            // snapshot costs no commit of bookkeeping (ADR-119's rule for a
            // batch's vector).
            // A bare tombstone (ADR-228) is a write that has nothing to publish, so it
            // is not in `pending`; a page that only recorded those must still commit.
            let mut wrote = !pending.is_empty()
                || recorded > 0
                || state_moved > 0
                || retained > 0
                || named_refusals > 0
                || merged_before_the_documents;
            if !merges_here && !carry_done_before {
                // a page in the middle of the carry stages its rows (the first page empties what an earlier pull left)
                let scope = progress.scope;
                if progress.pages == 0 {
                    wrote |= restage_carry(&txn, peer, scope, &carry_rows)?;
                } else {
                    wrote |= stage_carried_rows(&txn, peer, scope, &carry_rows)?;
                }
            }
            // The remaining (or single-chunk) register carry put in effect BEFORE the grant is
            // absorbed and settled AFTER it, in this final transaction.
            let mut carried = Vec::new();
            if let (Some(work), Some(granted)) = (&final_register_work, &grant) {
                let applied = crate::register::apply_carried(&txn, work, granted)?;
                wrote |= applied.wrote;
                carried = applied.names;
            }
            if let Some(granted) = &grant {
                wrote |= Engine::absorb_version_vector_in_txn(&txn, granted)?;
                // Snapshot grant settlement never counts a live swap or emits `CollectionReplaced`,
                // even if this joiner previously held a parked binding covered by the grant.
                txn.clear_register_effects();
                for name in &carried {
                    crate::ended_marks::note_name(&name.db, &name.logical);
                }
                for (db, logical) in &prefix_settled_names {
                    crate::ended_marks::note_name(db, logical);
                }
                wrote |= self.settle_noted_names_in_txn(&txn)?;
                // Merge carried `OUT_LATE_FROM` rows (keeping the minimum superseding stamp per
                // physical) and bury any local non-served physical whose birth was compacted on
                // the sender through the normal burial path (running the D11 state scan, never
                // misclassifying it as an orphan).
                if let Some(carry) = &page.register
                    && !carry.late_from.is_empty()
                {
                    let (merged_wrote, covered_late_from) =
                        self.merge_carried_late_from_in(&txn, &carry.late_from, granted)?;
                    wrote |= merged_wrote;
                    wrote |= self.bury_compacted_physicals_in_txn(&txn, &covered_late_from)?;
                }
                // The swap's loss records the pull carried, once the grant's register work is settled: those whose entry it covers
                if let Some(work) = &final_register_work {
                    wrote |= crate::out_loss::merge_granted(&txn, &work.out_loss, granted)?;
                    // Then the versions: those of the last page, which a page bounds, and those the earlier pages staged, which are
                    // read a chunk at a time. A joiner's own record of a late write it mints for a version it has not yet merged is
                    // the same entry the carried record names, so the order costs no more than the one extra entry.
                    wrote |=
                        crate::out_retained::merge_granted(self, &txn, &work.versions, granted)?;
                    if progress.pages > 0 {
                        wrote |= self.merge_staged_versions_in(
                            &txn,
                            peer,
                            progress.scope,
                            granted,
                            self.register_apply_chunk(),
                        )?;
                    }
                }
                // The stages the sender lists as not alive, after the grant's events took effect and the passes ran: each is asked of this
                // member's own tests, and a tombstone is recorded for the ones they bury and this member holds no collection of (D-1)
                if let Some(carry) = &page.register {
                    let listed =
                        Engine::tombstone_listed_stages_in_txn(&txn, &carry.not_alive, granted)?;
                    wrote |= !listed.buried.is_empty() || !listed.refused.is_empty();
                    let across = Self::listed_stages_buried_above_the_grant(
                        &txn,
                        carry,
                        &all_carried_events_for_restart,
                        &listed,
                        granted,
                    )?;
                    let (repeated, fresh): (Vec<_>, Vec<_>) = {
                        let remembered = self.snapshot_restarted.lock();
                        let seen = remembered.get(&peer);
                        across.iter().partition(|id| seen.is_some_and(|seen| seen.contains(*id)))
                    };
                    if !fresh.is_empty() {
                        let fresh: Vec<CollectionId> = fresh.into_iter().copied().collect();
                        txn.abort()?;
                        return self.restart_join(peer, progress, &fresh);
                    }
                    let standing = listed.held.len() + listed.left.len();
                    if standing > 0 {
                        self.snapshot_listed_stages_left
                            .fetch_add(standing as u64, std::sync::atomic::Ordering::Relaxed);
                        warn!(
                            stages = standing,
                            restarted_before = repeated.len(),
                            "the sender lists stages as not alive that this member holds, or holds none of, and its own tests do not \
                             bury; the join completes and leaves them (a stage that already restarted this join is not restarted for \
                             again)"
                        );
                    }
                }
                // And the sender's forgetting with it: a member that was behind forgets
                // what the sender has forgotten, and serves on with that horizon.
                if let Some(sender) = page.tombstone_horizon {
                    wrote |= crate::tombstone_horizon::adopt_in_txn(
                        &txn,
                        self.adoptable_horizon(peer, sender),
                    )?;
                }
                // C2: release carry-held purge deferrals in the grant's transaction.
                wrote |= Engine::release_carry_purge_holds_in_txn(&txn)?;
                // Clear any remaining staged register rows for this pull.
                wrote |= clear_carry_stage(&txn, peer, progress.scope)?;
                // Evaluate pending register repair records in the grant's transaction (after
                // carry apply and settle): write any own-origin grant row, discharge records whose
                // every fact was carried unparked and is recorded here, and strip discharged IDs
                // from stored cursor rows in the same transaction.
                let mut all_pull_notes = progress.carried_facts.clone();
                for note in &page_notes {
                    if !all_pull_notes.contains(note) {
                        all_pull_notes.push(*note);
                    }
                }
                let discharge = crate::register_repair::evaluate_register_repair_grant_in_txn(
                    &txn,
                    self.node_id(),
                    granted,
                    &all_pull_notes,
                )?;
                if discharge.own_origin_row_raised
                    || !discharge.discharged_record_ids.is_empty()
                    || discharge.cursor_rows_updated > 0
                {
                    wrote = true;
                }
                discharged_register_records = discharge.discharged_record_ids;
            }
            // Per-page fact-note hook inside the page's transaction; stored as part of
            // `SNAPSHOT_PROGRESS` so notes outlive `merge_carry` and restarts, and cleared at the
            // grant.
            let mut next_progress = progress.advanced(page, pending.len(), deletes.len());
            if !complete && has_new_notes {
                next_progress.note_carried_facts(&page_notes);
                if persist_new_notes {
                    wrote = true;
                }
            }
            if restart_clears_old_cursor {
                wrote = true;
            }
            if complete {
                wrote |= Engine::forget_snapshot_progress_in_txn(&txn, peer, progress.scope)?;
            } else if wrote {
                persisted_meta =
                    Some(Engine::persist_snapshot_progress_in_txn(&txn, peer, &next_progress)?);
            }
            if wrote {
                txn.commit()?;
                for (db, name) in &remade {
                    self.finish_what_a_held_shadow_owes(db, name)?;
                }
            } else {
                // Nothing was written, so nothing is committed — a page
                // this node already holds must not cost an fsync.
                txn.abort()?;
            }

            let (count, error) = self.report_pending(pending);
            applied = count;
            failed = error;
        }

        if !complete && has_new_notes {
            progress.note_carried_facts(&page_notes);
        }
        *progress = progress.advanced(page, applied, deletes.len());
        if let Some((live_reasons, begin_ms)) = persisted_meta {
            *progress.live_reasons_mut() = live_reasons;
            if let Some(ms) = begin_ms {
                progress.set_begin_ms(ms);
            }
        }
        // The one completion with no page transaction to ride in: a final page
        // that wrote nothing, which cannot clear a record an earlier page
        // left. Checked before it is opened, so a snapshot that never
        // persisted a cursor costs nothing here. ADR-161.
        if complete
            && page.documents.is_empty()
            && deletes.is_empty()
            && grant.is_none()
            && self.snapshot_progress_recorded(peer, progress.scope)?
        {
            self.forget_snapshot_progress(peer, progress.scope)?;
        }
        if complete {
            if progress.scope.is_none() {
                self.snapshot_restarted.lock().remove(&peer);
                // C5: run the database tombstone sweep ONCE after the staged register is applied
                // with the grant, with bounded retry and non-fatal GC fallback.
                self.run_post_grant_database_sweep();
            }
            match progress.scope {
                None => info!(
                    pages = progress.pages,
                    documents = progress.documents,
                    "snapshot complete; the coverage it grants is recorded"
                ),
                Some(collection) => info!(
                    %collection,
                    pages = progress.pages,
                    documents = progress.documents,
                    "snapshot of the collection complete"
                ),
            }
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(SnapshotApplied {
                applied,
                ddl_refused,
                superseded,
                shadows_missing,
                shadows_orphaned,
                left: 0,
                left_ids: Vec::new(),
                left_tombstone: 0,
                created: 0,
                applied_at_cut: 0,
                definitions: Default::default(),
                definitions_left: Vec::new(),
                created_at_cut: 0,
                history: false,
                sender_dropped: false,
                purge_pending: None,
                overtaken: None,
                clock_refused: None,
                restarts: 0,
                register_answer: None,
                discharged_register_records,
            }),
        }
    }

    /// Apply one page of a scoped pull under [`SnapshotPolicy::Converge`].
    ///
    /// The document repair of a confirmed digest finding: ruling F2 done by the
    /// requester on its own state. A row is applied over a row this member
    /// already holds, live or a tombstone, and only if strictly newer (the
    /// ordinary replicated write decides, so indexes, violations, the oplog
    /// append under `Position::Hold` and change-stream publication are as for any
    /// replicated row). An id this member holds nothing for is counted `left` and
    /// nothing is written: it may never have arrived, or may have been deleted
    /// with the tombstone since collected, and the page cannot say which.
    ///
    /// **Everything else a page can do is skipped**, each with a test:
    /// `page.collections` (so no definition, index, vector state or collection is
    /// created, superseded or restored), `page.dropped` (the sender no longer
    /// holds the collection: the repair is abandoned, [`SnapshotApplied::sender_dropped`]),
    /// `page.dropped_collections`, the carried index drops and the burial sweeps.
    /// The shadow plan and cancel the caller derives from `page.collections` are
    /// therefore empty. The bare tombstone of ADR-228 is never recorded.
    ///
    /// **Never persists, resumes or forgets a stored cursor**, and grants no
    /// coverage: a restart or a rollback starts from page one, a stored cursor of
    /// an `All` pull is neither taken nor deleted by a `Converge` completion, and
    /// the in-memory progress alone advances.
    fn apply_converge_page(
        &self,
        progress: &mut SnapshotProgress,
        page: &SnapshotPage,
        deletes: &[CarriedDelete],
    ) -> Result<SnapshotApplied> {
        debug_assert!(progress.scope.is_some(), "a Converge pull is always scoped");
        if page.dropped.is_some() {
            return Ok(SnapshotApplied { sender_dropped: true, ..Default::default() });
        }
        if progress.pages == 0
            && self.first_page_is_a_life_this_member_has_not_buried(progress, page)?
        {
            return Ok(SnapshotApplied { history: true, ..Default::default() });
        }
        let mut applied = 0usize;
        let mut superseded = 0usize;
        let mut left = 0usize;
        let mut left_ids: Vec<DocId> = Vec::new();
        let mut left_tombstone = 0usize;
        let mut created = 0usize;
        let mut applied_at_cut = 0usize;
        let mut created_at_cut = 0usize;
        let mut failed = None;
        // At or below the cut of the finding that planned the pull.
        let at_cut = |stamp: Stamp| stamp.hlc <= progress.cut.get(stamp.origin());
        if !page.documents.is_empty() || !deletes.is_empty() {
            let mut memo = Memo::default();
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::ConvergePage);
            let txn = self.begin_write(WriterHolder::Repair)?;
            // The young-stamp rule's two horizons (design section 13.2). The receiver's own
            // is read **in this write transaction**, beside the "no row" read below, so a
            // collection that commits between a plan and this page cannot leave the page
            // judging with a horizon that has not moved while the tombstone is gone. The
            // sender's rides on the page; absent (a sender that has collected nothing) turns
            // the rule off for the pull. An absent own key fails closed too.
            // The sender's is read RAW, never lowered to this member's clock as adoption's is: here a
            // lower horizon is the unsafe direction (more rows count as young, so a row whose delete the
            // sender collected is written back, resurrected), and a higher one only leaves more rows. An
            // honest horizon is always below this member's clock (see `adoptable_horizon`), so a raw value
            // is never above it; a sender that lies about a horizon in the future can only stall the
            // converge it is the sender of.
            let young_above =
                match (crate::tombstone_horizon::read_in_txn(&txn)?, page.tombstone_horizon) {
                    (Some(own), Some(sender)) => Some(own.max(sender)),
                    _ => None,
                };
            // What a vector row's young test reads: the horizons above, and the cutoff of this member's collector of empty
            // sets. A set whose end this member collected is not young either, whatever the horizons say: a vector delete
            // leaves no tombstone and a document with no text has none to leave, so the horizons can stand below a set
            // whose empty set was collected, and a converge from a member that still holds the set would bring it back.
            // Read in this transaction, beside the horizon. Only the vector rows read it: a document row's rule is the
            // horizons', and a higher bound there would leave documents a repair is meant to bring.
            let vector_young_above = match (young_above, crate::empty_cutoff::read_in_txn(&txn)?) {
                (Some(above), Some(cutoff)) => Some(above.max(cutoff)),
                (above, _) => above,
            };
            // Per collection, once: whether it owes ADR-231's sweep. Judged under this
            // transaction, next to the row write, because the sweep is chunked with the
            // writer released between chunks and the floor is set last.
            let mut owing: std::collections::HashMap<CollectionId, bool> =
                std::collections::HashMap::new();
            let mut pending = Vec::new();
            // Rows held here whose stored state moved with the document as it was: written into the
            // transaction, and the repair's progress (the state is what the pull exists to move).
            let mut state_moved = 0usize;
            let mut retained = 0usize;
            let mut named_refusals = 0usize;
            for document in &page.documents {
                let collection = self.memo_collection(&mut memo, document.collection)?;
                if self.is_history(
                    &mut memo,
                    collection.as_deref(),
                    document.collection,
                    document.stamp,
                )? {
                    retained +=
                        usize::from(self.retain_page_version_in(&txn, &page_version(document))?);
                    superseded += 1;
                    continue;
                }
                // And a vector chunk made from what its parent's bound has ended (ADR-231).
                if let (Some(shadow), Some(body)) =
                    (collection.as_deref(), document.body.as_deref())
                    && self.refuses_chunk_of_history_in(&txn, shadow, body)?
                {
                    superseded += 1;
                    continue;
                }
                // No collection here: nothing for the policy to judge, and it
                // creates none. A tombstone for it is history and counted above.
                let Some(collection) = collection else {
                    crate::vector_removal::Unnamed::NoCollection.say();
                    left += 1;
                    if left_ids.len() < LEFT_IDS_NAMED {
                        left_ids.push(document.id.clone());
                    }
                    continue;
                };
                let key = crate::docs::doc_key(&document.id)?;
                let held = {
                    let docs = txn.open_table(tables::DOCS)?;
                    docs.get((collection.id.0, key.as_slice()))?.is_some()
                };
                let entry = OplogEntry {
                    stamp: document.stamp,
                    kind: OpKind::Replace,
                    collection: collection.id,
                    doc_id: Some(document.id.clone()),
                    body: document.body.clone(),
                    meta: document.meta.clone(),
                };
                // Per collection, once: whether it owes ADR-231's sweep.
                let owes = match owing.get(&collection.id) {
                    Some(owes) => *owes,
                    None => {
                        let owes = self.owes_a_sweep_in_txn(&txn, &collection)?;
                        owing.insert(collection.id, owes);
                        owes
                    }
                };
                let mut young = false;
                if let Some(record) = Self::vector_record_of(&collection, &entry) {
                    // **A row of a vector collection is taken by the three rules of the converge's door**
                    // (`converge_door_in`): a sweep owed, a document this member holds a row of, or none held, where the
                    // set's id decides and never the row's stamp.
                    match self.converge_door_in(&txn, &collection, &record, held, owes)? {
                        crate::vector_set::Converge::Apply => {}
                        crate::vector_set::Converge::Left(name) => {
                            match name {
                                // Lower than a set held that is not history: named, and so committed.
                                Some(cause) => {
                                    txn.vector_removals().lock().note_refused(
                                        &collection,
                                        &record.source,
                                        kimmy_core::RefusedRow {
                                            id: document.id.clone(),
                                            stamp: document.stamp,
                                            rank: record.set_head().into(),
                                            oldest: record.source_oldest,
                                            cause,
                                            empty_set: record
                                                .is_empty_set()
                                                .then(|| record.clone()),
                                        },
                                    )?;
                                    named_refusals += 1;
                                }
                                None => crate::vector_removal::Unnamed::NotYoung.say(),
                            }
                            left += 1;
                            if left_ids.len() < LEFT_IDS_NAMED {
                                left_ids.push(document.id.clone());
                            }
                            continue;
                        }
                        crate::vector_set::Converge::Young => {
                            // The set's id, whole: a row of a set whose rows carry stamps either side of the horizon is
                            // taken with its set or left with it.
                            if !vector_young_above.is_some_and(|above| record.set > above) {
                                crate::vector_removal::Unnamed::NotYoung.say();
                                left += 1;
                                if left_ids.len() < LEFT_IDS_NAMED {
                                    left_ids.push(document.id.clone());
                                }
                                continue;
                            }
                            young = true;
                        }
                    }
                } else if !held {
                    // A row this member holds nothing for: never arrived, or deleted and
                    // the tombstone collected. Written only if young, and only into a
                    // life that owes no sweep; otherwise left (F2).
                    let is_young = match young_above {
                        Some(above) => Self::row_is_young(&txn, &collection, document, above)?,
                        None => false,
                    };
                    if !is_young || owes {
                        crate::vector_removal::Unnamed::NotYoung.say();
                        left += 1;
                        if left_ids.len() < LEFT_IDS_NAMED {
                            left_ids.push(document.id.clone());
                        }
                        continue;
                    }
                    young = true;
                }
                match self.apply_remote_in_txn(&txn, &collection, &entry, Position::Hold)? {
                    RemoteApplied::Applied { id, violations, unkeyed, .. } => {
                        let at_the_cut = usize::from(Self::row_is_at_the_cut(
                            &txn,
                            &collection,
                            document,
                            &progress.cut,
                        )?);
                        if young {
                            created += 1;
                            created_at_cut += at_the_cut;
                        } else {
                            applied_at_cut += at_the_cut;
                        }
                        pending.push(Pending { collection, entry, id, violations, unkeyed });
                    }
                    RemoteApplied::Written { .. } => {
                        // A page whose only effect is a state move is still a write: without this the page
                        // aborts and the move is rolled back, and the repair that planned the pull is judged
                        // ineffective for ever.
                        state_moved += 1;
                        applied_at_cut += usize::from(Self::row_is_at_the_cut(
                            &txn,
                            &collection,
                            document,
                            &progress.cut,
                        )?);
                    }
                    // Named, so the converge commits it; and it is no progress of the repair: it adds to no count.
                    RemoteApplied::Refused { .. } => named_refusals += 1,
                    RemoteApplied::Superseded { .. } => {}
                }
            }
            let documents_applied = pending.len();
            let mut replaced_at_cut = 0usize;
            let replaced = self.apply_carried_document_deletes(
                &txn,
                &mut memo,
                deletes,
                &mut pending,
                &mut superseded,
                Some(ConvergeTombstones {
                    left: &mut left_tombstone,
                    replaced_at_cut: &mut replaced_at_cut,
                    at_cut: &at_cut,
                }),
                // Under `Converge` nothing is made again.
                &mut Vec::new(),
            )?;
            applied_at_cut += replaced_at_cut
                + pending[documents_applied..].iter().filter(|p| at_cut(p.entry.stamp)).count();
            if pending.is_empty()
                && replaced == 0
                && state_moved == 0
                && retained == 0
                && named_refusals == 0
            {
                txn.abort()?;
            } else {
                txn.commit()?;
            }
            let (count, error) = self.report_pending(pending);
            applied = count - created + replaced + state_moved;
            failed = error;
        }
        *progress = progress.advanced(page, applied + created, deletes.len());
        if progress.complete {
            info!(
                collection = ?progress.scope,
                pages = progress.pages,
                documents = progress.documents,
                "converge pull of the collection complete"
            );
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(SnapshotApplied {
                applied,
                superseded,
                left,
                left_ids,
                left_tombstone,
                created,
                applied_at_cut,
                created_at_cut,
                ..Default::default()
            }),
        }
    }

    /// The state a page document of a `field` collection brings, held to the floor of the collection as
    /// every state is on its way in (the cells of the life before a drop are history): what a row would
    /// leave here. `None` for a state that does not decode, which is judged by nothing.
    fn row_state(
        txn: &crate::engine::WriteTxn<'_>,
        collection: &CollectionMeta,
        document: &SnapshotDoc,
    ) -> Result<Option<kimmy_core::merge_state::MergeState>> {
        let Ok(mut state) = crate::field_write::load(document.meta.as_deref()) else {
            return Ok(None);
        };
        if let Some(floor) = Self::floor_of(txn, collection)? {
            state.drop_at_or_below(floor.cut());
        }
        Ok(Some(state))
    }

    /// Whether a row of a `Converge` page that this member holds nothing for is young: newer than every
    /// tombstone either member has collected, so that no delete it has forgotten can have killed it.
    /// `above` is the later of the two horizons.
    ///
    /// A `document` row is the one record and its stamp is the answer. The stamp of a `field` row is only
    /// its newest write; the state under it holds the lives, and a delete kills the lives whose creator
    /// had not seen it, whatever the stamps, so a life made at or below the horizon may be one a collected
    /// delete killed. A `field` row is young when every life of its state that is not dead was made above
    /// the horizon, the state held to the floor first (a life only the cells before a drop keep is gone
    /// from what the row would leave). A row that is not young is left whole: a life is not brought back
    /// without the lives beside it, so a member past the retention horizon diverges on the document as it
    /// does for a `document` row. A state that does not decode is not young.
    fn row_is_young(
        txn: &crate::engine::WriteTxn<'_>,
        collection: &CollectionMeta,
        document: &SnapshotDoc,
        above: Hlc,
    ) -> Result<bool> {
        if collection.merge_policy != kimmy_core::MergePolicy::Field {
            return Ok(document.stamp.hlc > above);
        }
        Ok(Self::row_state(txn, collection, document)?
            .is_some_and(|state| state.alive_lives().all(|life| life.hlc > above)))
    }

    /// Whether a row of a `Converge` page is at the cut of the finding that planned the pull: one that
    /// ordinary replication would not have delivered, and so progress of the repair.
    ///
    /// A `document` row is at the cut when its stamp is at or below the cut of the origin that made it. The
    /// stamp of a `field` row is only its newest write, and its state can hold writes at or below the cut
    /// under a record stamp above it, so a `field` row is at the cut when any write its state records, the
    /// state held to the floor as the row would leave it, is at or below the cut of the origin that made
    /// that write. A state that does not decode is judged by its record stamp.
    fn row_is_at_the_cut(
        txn: &crate::engine::WriteTxn<'_>,
        collection: &CollectionMeta,
        document: &SnapshotDoc,
        cut: &VersionVector,
    ) -> Result<bool> {
        let by_record = document.stamp.hlc <= cut.get(document.stamp.origin());
        if collection.merge_policy != kimmy_core::MergePolicy::Field {
            return Ok(by_record);
        }
        Ok(match Self::row_state(txn, collection, document)? {
            Some(state) => state.write_stamps().any(|write| {
                write.hlc <= cut.get(kimmy_core::Origin::new(write.writer.node, write.writer.epoch))
            }),
            None => by_record,
        })
    }

    /// Whether the first page of a scoped repair pull carries the successor of the life
    /// standing here: its floor (named by the sender's own coverage, ADR-163) is a drop that
    /// ended the standing life, so the page's rows and indexes belong to a life this member
    /// has not buried. A `Converge` pull would write them into the ended life and a
    /// `Definitions` pull would build its indexes there; both end instead, and the count
    /// kind's scoped snapshot buries through ADR-235's route.
    pub(crate) fn first_page_is_a_life_this_member_has_not_buried(
        &self,
        progress: &SnapshotProgress,
        page: &SnapshotPage,
    ) -> Result<bool> {
        let Some(scope) = progress.scope else {
            return Ok(false);
        };
        let Some(state) = page
            .collections
            .iter()
            .find(|state| CollectionId::derive(&state.db, &state.name) == scope)
        else {
            return Ok(false);
        };
        let Some(floor) =
            state.incarnation_floor.filter(|floor| hlc_is_named(*floor, &page.versions))
        else {
            return Ok(false);
        };
        let Some(standing) = Self::unless_gone(self.get_collection(&state.db, &state.name))? else {
            return Ok(false);
        };
        Ok(crate::sync::page_floor_reaches_the_standing_life(&standing, Some(floor)))
    }

    /// Whether `collection` owes ADR-231's sweep for either tombstone that could end the
    /// life before it: its own and its database's, read through the caller's write
    /// transaction. (The digests use [`owes_a_sweep`] for the collection's alone; the
    /// repair is the stricter reader.)
    pub(crate) fn owes_a_sweep_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        collection: &CollectionMeta,
    ) -> Result<bool> {
        if collection.sweep_owed.is_some() {
            return Ok(true);
        }
        // Finite drop floors only (`drops_floor_at`), never `by_register`: a register burial stamp (such as a binding) is
        // not a drop and must not make a standing collection owe a sweep.
        for id in [collection.id, kimmy_core::database_drop_id(&collection.db)] {
            if let Some(dropped) = crate::ended_marks::drops_floor_at(txn, id)?
                && crate::late_drop::owes_a_sweep(collection, dropped)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// What had to wait for the commit, for every applied document whether or
    /// not an earlier report failed, and the first error afterwards: a report
    /// skipped for an entry that is already durable would never publish and never
    /// mint its violation (`commit_run`, ADR-029).
    fn report_pending(&self, pending: Vec<Pending>) -> (usize, Option<crate::StorageError>) {
        let count = pending.len();
        let mut failed = None;
        let mut published = Vec::with_capacity(count);
        for Pending { collection, entry, id, violations, unkeyed } in pending {
            match self.report_remote_write(
                WriterHolder::Repair,
                &collection,
                &entry,
                &id,
                &violations,
                &unkeyed,
            ) {
                Ok(entries) => published.extend(entries),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        self.publish(published);
        (count, failed)
    }

    /// Apply the document tombstones a page carries (ADR-167), inside the
    /// page's transaction. A delete that lands goes into `pending` like any
    /// applied document.
    ///
    /// Each tombstone is held to three questions, in order:
    ///
    /// 1. **Does the sender's own coverage name it?** A peer may only deny what
    ///    its coverage names (ADR-163). The key and the stamp both come off the
    ///    wire, so without this an arbitrary pair deletes an arbitrary document.
    /// 2. **Is it history here?** The predicate the page's documents answer, so
    ///    a delete aimed at a buried life of the collection is not applied to
    ///    the life standing here. Not redundant with the next question: a
    ///    document below its own floor can still be held (a store written
    ///    before the restore moved the clock past the floor, as it now does), and
    ///    a delete of it from a peer can out-stamp it while sitting below the
    ///    floor. The delete out-stamps the document; this turns it away (the
    ///    collection's tombstone or its floor, whichever the stamp sits below), as
    ///    the entries route does.
    /// 3. **Does this node hold a live document the tombstone strictly
    ///    out-stamps?** Then it is deleted through the ordinary replicated-delete
    ///    path — `apply_remote_in_txn` under `Position::Hold` — which maintains
    ///    the indexes and appends a `Delete` entry carrying the document's
    ///    `_id`, read from this node's own copy, the only place one is needed.
    ///    That entry is served onward like any other. **Otherwise nothing is
    ///    written**: not over a newer write, not over a tombstone, and not where
    ///    nothing is held.
    ///
    /// Recording a tombstone by key where nothing is held was built and cut
    /// (ADR-167 says why). With no `_id` it can mint no entry, and a record at a
    /// stamp whose `Delete` entry is still owed makes that entry look already
    /// applied when it comes — `apply_remote_in_txn` supersedes an equal stamp
    /// before it appends — so this node's oplog never held the delete and a
    /// member pulling entries from here kept the document.
    ///
    /// `deletes` are the page's, with their keys in the stored form
    /// ([`CarriedDelete::of_page`]): the read, the comparison with the held
    /// document's own key and the bare tombstone's write all use that key.
    #[allow(clippy::too_many_arguments)]
    fn apply_carried_document_deletes(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        memo: &mut Memo,
        deletes: &[CarriedDelete],
        pending: &mut Vec<Pending>,
        superseded: &mut usize,
        converge: Option<ConvergeTombstones<'_>>,
        remade: &mut Vec<(String, String)>,
    ) -> Result<usize> {
        // Under `Converge` (`converge` carries the count of rows left) a tombstone
        // is applied over a live document it out-stamps, and carried over an older
        // tombstone (the branch below, review C m2); where this node holds nothing,
        // nothing is written, and the bare tombstone of ADR-228 is never recorded
        // over nothing.
        let mut converge = converge;
        let mut recorded = 0usize;
        // No gate by the sender's coverage (C1; fault 14). A record above a sender's coverage can have replaced
        // one within it (a delete taken bare over an older one, ADR-228), so whoever takes the coverage takes the
        // sender's whole state for it: a delete the coverage does not name is applied as any other. It is refused only
        // past this member's clock bound, which stops the page (`record_bare_tombstone`, and the apply's own bound over a
        // live document). A collection's drop on a page keeps ADR-163's gate.
        for tombstone in deletes {
            let mut collection = self.memo_collection(memo, tombstone.collection)?;
            // A delete stamped above the floor of a collection that is gone here makes it again from its row, as a document
            // does: not under `Converge`, which repairs what stands. One whose drop's rows are not purged yet fails the page with the
            // wait, which the page's caller answers (`SnapshotApplied::purge_pending`).
            if collection.is_none() && converge.is_none() {
                if self.memo_gone_plan(memo, tombstone.collection)?.wants(Some(tombstone.stamp.hlc))
                {
                    match self.remake_in_txn(
                        txn,
                        tombstone.collection,
                        Some(tombstone.stamp.hlc),
                    )? {
                        Remade::Made(meta) => {
                            remade.push((meta.db.clone(), meta.name.clone()));
                            collection = Some(memo.put_collection(*meta));
                        }
                        Remade::Purging { db, name, id } => {
                            return Err(crate::StorageError::CollectionPurging { db, name, id });
                        }
                        Remade::Held => {
                            memo.forget_collection(tombstone.collection);
                            collection = self.memo_collection(memo, tombstone.collection)?;
                        }
                        Remade::Unwanted => {}
                    }
                } else if self.memo_has_standing_parent_for_shadow(memo, tombstone.collection)? {
                    match self.remake_shadow_in_txn(
                        txn,
                        tombstone.collection,
                        tombstone.stamp.hlc,
                        crate::remake::ShadowFact::Delete,
                    )? {
                        crate::remake::ShadowRemake::Made(meta) => {
                            remade.push((meta.db.clone(), meta.name.clone()));
                            collection = Some(memo.put_collection(*meta));
                        }
                        crate::remake::ShadowRemake::Purging { db, name, id } => {
                            return Err(crate::StorageError::CollectionPurging { db, name, id });
                        }
                        crate::remake::ShadowRemake::Held => {
                            memo.forget_collection(tombstone.collection);
                            collection = self.memo_collection(memo, tombstone.collection)?;
                        }
                        crate::remake::ShadowRemake::History => {
                            *superseded += 1;
                            continue;
                        }
                        crate::remake::ShadowRemake::Unwanted => {}
                    }
                }
            }
            if self.is_history(
                memo,
                collection.as_deref(),
                tombstone.collection,
                tombstone.stamp,
            )? {
                // a delete of a physical a register event buried here is a late write too, when it names its document: the `_id`
                // the sender kept, if it encodes to the key the delete is of (as at the other sites that read it)
                match &tombstone.id {
                    Some(id) if crate::docs::doc_key(id)? == tombstone.key => {
                        recorded += usize::from(self.retain_page_version_in(
                            txn,
                            &OplogEntry {
                                stamp: tombstone.stamp,
                                kind: OpKind::Delete,
                                collection: tombstone.collection,
                                doc_id: Some(id.clone()),
                                body: None,
                                meta: None,
                            },
                        )?);
                    }
                    Some(_) => warn!(
                        collection = %tombstone.collection,
                        "a carried delete's _id does not encode to the key it is stored under; it is not kept as a late write"
                    ),
                    None => {}
                }
                *superseded += 1;
                continue;
            }
            let Some(collection) = collection else {
                // No collection here: under `Converge` the row is a tombstone this member holds
                // nothing for, and says so.
                if let Some(c) = converge.as_mut() {
                    *c.left += 1;
                }
                continue;
            };
            // A tombstone of a `field` collection keeps the document's merged state and carries it: it is
            // joined, as a page document's state is, and never compared by its stamp or recorded bare.
            if collection.merge_policy == kimmy_core::MergePolicy::Field {
                if self.apply_carried_field_tombstone(
                    txn,
                    &collection,
                    tombstone,
                    converge.as_mut(),
                    pending,
                )? {
                    recorded += 1;
                }
                continue;
            }

            let existing = {
                let docs = txn.open_table(tables::DOCS)?;
                match docs.get((collection.id.0, tombstone.key.as_slice()))? {
                    Some(raw) => Some(codec::decode_doc_record(raw.value())?),
                    None => None,
                }
            };
            let Some(current) = existing else {
                if let Some(c) = converge.as_mut() {
                    *c.left += 1;
                    continue;
                }
                self.record_bare_tombstone(txn, &collection, tombstone)?;
                recorded += 1;
                continue;
            };
            if !tombstone.stamp.wins_over(&current.stamp) {
                continue;
            }
            let Some(document) = current.document()? else {
                // A tombstone here, at an older stamp: the newer delete is the one to
                // carry (ADR-228). `Converge` carries it too (repair review C m2): the
                // stamp is the sender's, bounded by this member's clock (C1: no longer
                // gated by the sender's coverage, ADR-163's addendum), and the replaced
                // tombstone is a delete of the same document, so nothing is brought back
                // and no row is written; without it a live row stamped between the two
                // deletes, taken later from a third member, would show until a later repair.
                self.record_bare_tombstone(txn, &collection, tombstone)?;
                recorded += 1;
                // A replaced tombstone at the finding's cut is progress, as a row is.
                if let Some(c) = converge.as_mut() {
                    *c.replaced_at_cut += usize::from((c.at_cut)(tombstone.stamp));
                }
                continue;
            };
            let id = match document.get(crate::ID_FIELD) {
                Some(value) => DocId::try_from_bson(value)?,
                None => continue,
            };
            // The id read back from the body must encode to the key the
            // tombstone names, or the delete would land on another document. A
            // stored id of a well-formed row agrees with it; a row that does
            // not keeps its delete here rather than lose another's.
            if crate::docs::doc_key(&id)? != tombstone.key {
                warn!(
                    collection = %tombstone.collection,
                    "a document's _id does not encode to the key it is stored under; the carried \
                     delete is not applied"
                );
                continue;
            }
            let entry = OplogEntry {
                stamp: tombstone.stamp,
                kind: OpKind::Delete,
                collection: collection.id,
                doc_id: Some(id),
                body: None,
                meta: None,
            };
            if let RemoteApplied::Applied { id, violations, unkeyed, .. } =
                self.apply_remote_in_txn(txn, &collection, &entry, Position::Hold)?
            {
                pending.push(Pending { collection, entry, id, violations, unkeyed });
            }
        }
        Ok(recorded)
    }

    /// The carried delete of one document of a `field` collection (item 3.2): the state the tombstone
    /// keeps is joined into what is held under its key ([`Self::apply_carried_field_delete`], bounded
    /// by U1), whatever is held there: a live document is killed, in the life the delete saw, by its
    /// context and not by the stamp; a tombstone or nothing takes the state, so the context of the
    /// delete is not lost. `true` when it recorded a state where no document was held or the delete
    /// out-stamps the tombstone held (what [`Self::apply_carried_document_deletes`] counts as recorded).
    ///
    /// A tombstone of a `field` collection with no state is not a valid row: refused, by name.
    ///
    /// Under `Converge` nothing is written where nothing is held, as for a document.
    fn apply_carried_field_tombstone(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        collection: &std::sync::Arc<CollectionMeta>,
        tombstone: &CarriedDelete,
        mut converge: Option<&mut ConvergeTombstones<'_>>,
        pending: &mut Vec<Pending>,
    ) -> Result<bool> {
        let Some(meta) = tombstone.meta.clone() else {
            return Err(crate::StorageError::Corrupt(format!(
                "a carried delete of field collection {} carries no state",
                tombstone.collection
            )));
        };
        let existing = {
            let docs = txn.open_table(tables::DOCS)?;
            match docs.get((collection.id.0, tombstone.key.as_slice()))? {
                Some(raw) => Some(codec::decode_doc_record(raw.value())?),
                None => None,
            }
        };
        if existing.is_none()
            && let Some(c) = converge.as_mut()
        {
            *c.left += 1;
            return Ok(false);
        }
        let held_id = match existing.as_ref().map(|record| record.document()).transpose()?.flatten()
        {
            Some(document) => {
                let Some(value) = document.get(crate::ID_FIELD) else {
                    return Ok(false);
                };
                let id = DocId::try_from_bson(value)?;
                // The id read back from the body must encode to the key the tombstone names, or the
                // delete would land on another document.
                if crate::docs::doc_key(&id)? != tombstone.key {
                    warn!(
                        collection = %tombstone.collection,
                        "a document's _id does not encode to the key it is stored under; the carried \
                         delete is not applied"
                    );
                    return Ok(false);
                }
                Some(id)
            }
            // No live document is held: the id the sender's tombstone kept, if it names this key.
            None => match &tombstone.id {
                Some(id) if crate::docs::doc_key(id)? == tombstone.key => Some(id.clone()),
                _ => None,
            },
        };
        let entry = OplogEntry {
            stamp: tombstone.stamp,
            kind: OpKind::Delete,
            collection: collection.id,
            doc_id: held_id.clone(),
            body: None,
            meta: Some(meta),
        };
        let first_state_here = existing.as_ref().is_none_or(|current| {
            current.document().ok().flatten().is_none() && tombstone.stamp.wins_over(&current.stamp)
        });
        match self.apply_carried_field_delete(txn, collection, &entry, &tombstone.key, held_id)? {
            RemoteApplied::Applied { id, violations, unkeyed, .. } => {
                pending.push(Pending {
                    collection: collection.clone(),
                    entry,
                    id,
                    violations,
                    unkeyed,
                });
                Ok(false)
            }
            // The state the carried delete keeps moved the state held under the key (a tombstone's, where the
            // document is as it was): the row is written, so it is recorded, or a page with nothing else on it
            // aborts and rolls the move back.
            RemoteApplied::Written { .. } => {
                if let Some(c) = converge.as_mut() {
                    *c.replaced_at_cut += usize::from((c.at_cut)(tombstone.stamp));
                }
                Ok(true)
            }
            RemoteApplied::Superseded { .. } | RemoteApplied::Refused { .. } => {
                if first_state_here && let Some(c) = converge.as_mut() {
                    *c.replaced_at_cut += usize::from((c.at_cut)(tombstone.stamp));
                }
                Ok(first_state_here)
            }
        }
    }

    /// Record a delete this node holds nothing for, as a tombstone under the key the
    /// page names (ADR-228), so that it carries the delete onward and the entry that
    /// comes for it is not mistaken for a write it has applied.
    ///
    /// Reached for a tombstone that is not history here, whether or not the sender's
    /// coverage names it (C1), and whose key is **absent or held as a tombstone
    /// at an older stamp**; **its stamp is bounded first:** past this member's clock bound
    /// it is refused (`ClockRefused`), which stops the page as a far-future document does; a live document keeps its delete through the replicated path, and a
    /// newer record keeps its own. **Writes the record and the delete's held span**
    /// (`record_state_held_at_in_txn` at its stamp: the delete is held as state, so a
    /// resume whose token does not cover it is refused; no mark is raised) **and
    /// nothing else**: no oplog
    /// entry (there is no `_id` to mint one from, and the entry that does come is
    /// appended by the equal-stamp rule in `apply_remote_in_txn`), no index
    /// maintenance (nothing was held to unindex), no count decrement (`put_record`
    /// moves the count by liveness, and a tombstone over nothing or over a tombstone
    /// moves nothing), and nothing published (no entry is made; the entry that does
    /// arrive is published once, as a delete of a document never held is by entries).
    fn record_bare_tombstone(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        collection: &CollectionMeta,
        tombstone: &CarriedDelete,
    ) -> Result<()> {
        // The bound, on the tombstone's own stamp: the sender's coverage no longer stands ahead of this (C1), so a delete
        // past the bound reaches here, and is the page's stop, as on the live route (`apply_remote_in_txn`).
        self.refuse_if_past_the_bound(&tombstone.stamp, None)?;
        // The `_id` the sender's tombstone kept, if it names this key: a tombstone this member holds names the document too
        let record = match &tombstone.id {
            Some(id) if crate::docs::doc_key(id)? == tombstone.key => {
                kimmy_core::DocRecord::tombstone_of(tombstone.stamp, id)
            }
            _ => kimmy_core::DocRecord::tombstone(tombstone.stamp),
        };
        let mut docs = txn.open_table(tables::DOCS)?;
        crate::live_count::put_bare_tombstone(
            txn,
            &mut docs,
            collection.id.0,
            &tombstone.key,
            &codec::encode_doc_record(&record),
            crate::vector_removal::Why::NeverLive,
        )?;
        drop(docs);
        // The delete is held as state and not as an entry: a span at its stamp, so a resume whose token does not cover it
        // is refused rather than served over it (NR-26). No mark: a stream already open goes on.
        Engine::record_state_held_at_in_txn(txn, tombstone.stamp.origin(), tombstone.stamp.hlc)?;
        // The clock, as `apply_remote_in_txn` does for any entry it meets.
        self.witness(&tombstone.stamp);
        Ok(())
    }

    /// Apply the tombstones a whole-database page carries (ADR-162), held to
    /// what the sender's own coverage names (ADR-163).
    ///
    /// # Why this is not `restore_collection_drop` in a loop
    ///
    /// It was, and that cost the receiver `O(tombstones × collections)` per
    /// page. `restore_collection_drop` asks `collection_by_id`, which was then a
    /// **full walk of `COLLECTIONS` with a `serde_json` deserialise per row**,
    /// and `record_collection_drop` opens a second read transaction after it.
    /// Per tombstone, on every page. `sync::Memo` does not help: it caches by
    /// id, and a page's tombstones are hundreds of thousands of *distinct*
    /// ids, so every lookup missed and paid the walk.
    ///
    /// Measured at 600 tombstones against 600 local collections, release
    /// build: 161 ms per page with **nothing to do**, against 0.5 ms here.
    /// That is a cost ADR-152's rule says a page a member already holds must
    /// not pay, and it lands on the node least able to absorb it, since a node
    /// taking a whole-database snapshot is by definition the one that fell
    /// behind.
    ///
    /// So the two questions are asked once for the whole list instead of once
    /// per tombstone, and the tombstones to record are written in one
    /// transaction rather than one each. The map is used **only to skip**: an
    /// id it reports live falls through to `restore_collection_drop`, which
    /// re-reads authoritatively, so the expensive branch is unchanged.
    ///
    /// # Why a stale `live` set cannot skip a drop that mattered
    ///
    /// Not because nothing in this loop creates a collection — that is true
    /// but it is the weak reason, and it would stop being true the moment
    /// someone added one. **The skip is equivalent to doing the work, and the
    /// tombstone comparison is what makes it so**, which holds against a
    /// concurrent writer this loop does not control.
    ///
    /// Take the bad case: a collection is created between the prefetch and the
    /// lookup, so `live` wrongly says absent and the re-read is skipped.
    /// Reaching the skip at all requires `dropped <= held[id]`, and:
    ///
    /// - a collection standing under that id must have `created` **above**
    ///   `held[id].hlc`, because `restore_collection` and `sync::apply_ddl`
    ///   both refuse a create with `created <= dropped.hlc`;
    /// - so `dropped.hlc <= held[id].hlc < current.created`, which is exactly
    ///   `aims_at_a_previous_incarnation`'s `predates_create` — the drop would
    ///   have been **ignored** by the branch that was skipped;
    /// - and that branch's `record_collection_drop` would have left the higher
    ///   tombstone standing, since `dropped <= existing` writes nothing, and its
    ///   sweep is owed only by a life whose floor is below `dropped`, which a
    ///   life created over the higher tombstone is not.
    ///
    /// Both halves are no-ops, so the skip loses nothing.
    ///
    /// A stale `held` goes the harmless way in both directions too: a
    /// tombstone recorded concurrently costs at worst a redundant batch write,
    /// which is idempotent, and one collected by GC costs at worst
    /// re-recording something already past retention.
    fn apply_carried_drops(&self, page: &SnapshotPage, first_page: bool) -> Result<()> {
        if page.dropped_collections.is_empty() {
            return Ok(());
        }
        let live: std::collections::HashSet<CollectionId> = self
            .collections(crate::engine::PairedShadows::Included)?
            .into_iter()
            .map(|meta| meta.id)
            .collect();
        let held: std::collections::HashMap<CollectionId, Stamp> =
            self.ended_ids()?.into_iter().collect();

        // The database tombstones first, whatever order the list is in: a
        // collection's drop met before its database's own tombstone is recorded
        // would otherwise be judged without it (ADR-229's guard reads it). Held
        // to the sender's coverage like every pair below.
        let live_database_drop_ids: std::collections::HashSet<CollectionId> = self
            .collections(crate::engine::PairedShadows::Included)?
            .into_iter()
            .map(|meta| kimmy_core::database_drop_id(&meta.db))
            .collect();
        let database_drops: Vec<(CollectionId, Stamp)> = {
            let txn = self.db().begin_read()?;
            let mut drops = Vec::new();
            for &(id, dropped) in &page.dropped_collections {
                if dropped.hlc > page.versions.get(dropped.origin()) {
                    continue;
                }
                if !held.get(&id).is_none_or(|existing| dropped > *existing) {
                    continue;
                }
                if live_database_drop_ids.contains(&id)
                    || crate::ended_marks::is_recorded_database_drop_id(&txn, id)?
                {
                    drops.push((id, dropped));
                }
            }
            drops
        };
        // Before they are recorded, so no write minted in between sits below a
        // database's tombstone this node already holds.
        for (_, dropped) in &database_drops {
            self.witness(dropped);
        }
        // Each with its expansions (ADR-236): one commit per database, and a page
        // carries a database's drop rarely.
        for (id, dropped) in &database_drops {
            self.record_database_tombstone_by_id(*id, *dropped)?;
        }
        // A peer may only deny what its own coverage names (ADR-163). The list rides every page, so what it denies beside
        // that is said once for the pull, with the first.
        let (named, unnamed): (Vec<_>, Vec<_>) = page
            .dropped_collections
            .iter()
            .partition(|(_, dropped)| dropped.hlc <= page.versions.get(dropped.origin()));
        if let Some((id, dropped)) = unnamed.first().filter(|_| first_page) {
            warn!(
                collections = unnamed.len(),
                first = %id,
                stamp = ?dropped,
                covered_to = ?page.versions.get(dropped.origin()),
                "a whole-database page denied a collection with a stamp its sender's own \
                 coverage does not name; ignored"
            );
        }
        let mut absent = Vec::new();
        for (id, dropped) in &named {
            // Named by the sender's coverage, so safe to fold into the clock: the
            // floor this node restores from the tombstone is this stamp.
            self.witness(dropped);
            if live.contains(id) {
                // PG-1: pass the page's decision to the carried drop when this same page defines a
                // non-stage life of `id` dated above the drop, noting the page's creation options
                // first (when covered) so the keep test dates the kept life by the creation rather
                // than re-dating it to the drop's successor.
                let page_state = page.collections.iter().find(|state| {
                    state.stage.is_none()
                        && CollectionId::derive(&state.db, &state.name) == *id
                        && state.created > dropped.hlc
                });
                if let Some(state) = page_state {
                    let creation_at = state.merge_policy_at.unwrap_or(state.created);
                    if hlc_is_named(creation_at, &page.versions) {
                        let creation_seen = crate::register::BaseOptions::of_creation(
                            &state.db,
                            &state.name,
                            creation_at,
                            state.merge_policy,
                            state.join_retention_ms,
                            state.loss_limits,
                            None,
                            state.append_only,
                        );
                        self.note_creation_seen(&creation_seen)?;
                    }
                }
                let shadow_kept = page_state.is_some_and(|parent_state| {
                    !kimmy_core::vector_meta::is_shadow(&parent_state.name) && {
                        let shadow_name = kimmy_core::vector_meta::shadow_name(&parent_state.name);
                        page.collections.iter().any(|s| {
                            s.stage.is_none()
                                && s.db == parent_state.db
                                && s.name == shadow_name
                                && s.created > dropped.hlc
                                && (parent_state.vector.is_some()
                                    || parent_state
                                        .vector_changed
                                        .is_none_or(|changed| s.created > changed.hlc))
                        })
                    }
                });
                self.restore_collection_drop_with(
                    *id,
                    *dropped,
                    crate::late_drop::PageHold { self_kept: page_state.is_some(), shadow_kept },
                    crate::ended_marks::Cause::Drop,
                )?;
            } else {
                absent.push((*id, *dropped));
            }
        }
        if absent.is_empty() {
            return Ok(());
        }
        // Refresh held tombstones after live burials so a shadow tombstone just written beside its buried parent is
        // recognised as already held rather than falsely deferred.
        let held: std::collections::HashMap<CollectionId, Stamp> =
            self.ended_ids()?.into_iter().collect();
        let mut to_record = Vec::new();
        // One read of the register (owned ids + their vector shadows, including parked events) for every id this member
        // holds nothing under, computed once when the first is met (a page whose ids are all held reads nothing).
        let mut deferred_owned: Option<std::collections::HashSet<CollectionId>> = None;
        for (id, dropped) in absent {
            // The receiver never held this collection, which ADR-162 notes is
            // the ordinary case for most of a sender's list. Nothing to do at
            // all once a tombstone at or above this one is recorded — which is
            // every page after the one that recorded it.
            if held.get(&id).is_some_and(|existing| dropped <= *existing) {
                continue;
            }
            // Not recorded when the register owns the id (or its parent, for a vector shadow): this list is where a
            // whole-database page's tombstone for an id this member holds nothing under is recorded, and
            // `restore_collection_drop` is never reached for it.
            if deferred_owned.is_none() {
                let txn = self.db().begin_read()?;
                deferred_owned = Some(crate::register::deferred_owned_ids(&txn)?);
            }
            let owned = deferred_owned.as_ref().expect("computed just above");
            if self.defers_a_carried_burial_the_register_owns(owned, id, dropped) {
                continue;
            }
            debug!(
                collection = %id,
                stamp = ?dropped,
                "recording a peer's collection tombstone; entries addressed to it are history"
            );
            to_record.push((id, dropped));
        }
        // One transaction for the list rather than one per tombstone. The
        // first page of a catch-up records the sender's whole list, and
        // `record_collection_drop` takes the writer and fsyncs for each.
        self.record_collection_drops(&to_record)
    }

    /// Apply the index drops a page carries (ADR-225): each is judged as the
    /// replicated `DropIndex` is (ADR-132), and **recorded** whether or not the
    /// index is held here, so a member that took a snapshot serves the drop onward
    /// and treats an older `CreateIndex` as history.
    ///
    /// - **Gated by the sender's coverage** (ADR-163): a stamp its `versions` does
    ///   not name is ignored. The id and the stamp both come off the wire.
    /// - **A scoped snapshot honours only its own collection's.** The page builder
    ///   sends only those, and this does not trust it.
    /// - **Matched by the derived index id**, which is all a page carries (the
    ///   tombstone table is keyed by it, as is the `DropIndex` entry's tombstone).
    ///   The entries path matches by name. Two index names that derive the same
    ///   32-bit id on one collection are therefore one index to a page's drop,
    ///   where the entries path tells them apart; the chance is 2^-32 per pair of
    ///   names, the standing index is spared when it was created after the drop,
    ///   and the tombstone table already conflates them (ADR-123). Pinned by a
    ///   test, so it is a decision and not an accident.
    /// - **Idempotent across pages.** The list rides every page; the tombstones
    ///   already held are read once, and an entry at or below one is skipped
    ///   without taking the writer.
    fn apply_carried_index_drops(
        &self,
        page: &SnapshotPage,
        scope: Option<CollectionId>,
    ) -> Result<()> {
        if page.dropped_indexes.is_empty() {
            return Ok(());
        }
        let held: std::collections::HashMap<(CollectionId, u32), Stamp> =
            self.indexes_dropped(None)?.into_iter().map(|(c, i, s)| ((c, i), s)).collect();
        for (collection, index_id, dropped) in &page.dropped_indexes {
            if scope.is_some_and(|scope| scope != *collection) {
                continue;
            }
            if dropped.hlc > page.versions.get(dropped.origin()) {
                warn!(
                    collection = %collection,
                    stamp = ?dropped,
                    covered_to = ?page.versions.get(dropped.origin()),
                    "a snapshot page dropped an index with a stamp its sender's own coverage \
                     does not name; ignored"
                );
                continue;
            }
            self.witness(dropped);
            if held.get(&(*collection, *index_id)).is_some_and(|seen| seen >= dropped) {
                continue;
            }
            let standing = match self.collection_by_id(*collection)? {
                Some(meta) => meta
                    .indexes
                    .iter()
                    .find(|index| index.id == *index_id)
                    .map(|index| (meta.db.clone(), meta.name.clone(), index.name.clone())),
                None => None,
            };
            match standing {
                Some((db, name, index)) => {
                    // Through the replicated drop, which judges the incarnation
                    // under the writer, removes the entries and records the
                    // tombstone in one transaction. A collection that went away
                    // in between is history and the tombstone is still recorded.
                    match self.drop_index_inner(&db, &name, &index, Some(*dropped)) {
                        Ok(_) => {}
                        Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                            ..
                        })) => self.record_index_drop(*collection, *index_id, *dropped)?,
                        Err(e) => return Err(e),
                    }
                }
                None => self.record_index_drop(*collection, *index_id, *dropped)?,
            }
        }
        Ok(())
    }

    /// Apply a drop the sender carried: the one collection a scoped snapshot
    /// is of (`page.dropped`), or one of the tombstones a whole-database page
    /// carries (`page.dropped_collections`, ADR-162). In both cases so that
    /// the entries this node was stopped at for it become history
    /// (ADR-148's tombstone rule) rather than a stop that repeats for the
    /// life of the process — and, when this node still holds the very
    /// incarnation that was dropped, apply the drop here as well.
    ///
    /// Which incarnation it is aimed at decides it, and that question is
    /// asked in one place — `sync::aims_at_a_previous_incarnation`, which the
    /// replicated `DropCollection` arm asks too. A drop aimed at the copy
    /// standing here takes it: leaving it is the resurrection the tombstone
    /// exists to stop, since this node would go on advertising a collection
    /// the cluster has agreed is deleted, and the peers that applied the drop
    /// would pull it back from here. A drop aimed at a life that has already
    /// ended is ignored, but its tombstone is recorded, as the replicated
    /// `DropCollection` arm records it (ADR-236): the floor already refuses
    /// what the tombstone would, but the tombstone is what the existence half
    /// reads (`collection_tombstones`) and what every whole-database page this
    /// node serves carries on, so a member that took the drop this way and one
    /// that took it as an entry end with the same table.
    fn restore_collection_drop(&self, id: CollectionId, dropped: Stamp) -> Result<()> {
        self.restore_collection_drop_with(
            id,
            dropped,
            crate::late_drop::PageHold::none(),
            crate::ended_marks::Cause::Drop,
        )
    }

    /// [`Self::restore_collection_drop`] with the page's decision (P10b): see [`Engine::drop_keeping_later_writes_with`].
    fn restore_collection_drop_with(
        &self,
        id: CollectionId,
        dropped: Stamp,
        hold: crate::late_drop::PageHold,
        cause: crate::ended_marks::Cause,
    ) -> Result<()> {
        // What the drop is recorded under (ADR-231): the shadow's id too, where this member can say the name.
        let mut recorded = vec![id];
        let mut named: Option<(String, String)> = None;
        if let Some(current) = self.collection_by_id(id)? {
            named = Some((current.db.clone(), current.name.clone()));
            recorded =
                crate::vector_source::ids_a_drop_is_recorded_under(&current.db, &current.name, id);
            // The burial of a swapped name, or of one of its stages, is the register's to judge (ADR-272, decisions 5 and 6).
            // A bare tombstone cannot say whether the burial of the identity is a drop of the name or the loser of a swap, nor
            // whether the burial of a stage is the drop or a later binding's; applied by the stamp rule it takes the collection
            // this member serves, and the binding that would put the name right is covered by the grant and never served. So it
            // is not applied and no drop fact is recorded for it: the register decides it.
            if self.carried_burial_is_the_registers(&current, dropped)? {
                warn!(
                    db = %current.db,
                    collection = %current.name,
                    stamp = ?dropped,
                    "a snapshot carried the burial of a swapped name, or of one of its stages, and it was not \
                     applied: the register decides it"
                );
                return Ok(());
            }
            if crate::sync::aims_at_a_previous_incarnation(&current, dropped.hlc) {
                debug!(collection = %id, "a snapshot carried a drop of a life of this collection that has already ended; ignored, its tombstone recorded");
                // Recorded first, as the entries arm does, so a straggler that
                // arrives while the sweep runs is refused as history.
                self.record_ids_at(
                    &recorded,
                    dropped,
                    cause,
                    named.as_ref().map(|(db, name)| (db.as_str(), name.as_str())),
                )?;
                // The life standing here may hold what the one before put in it
                // (ADR-231).
                return self.sweep_after_an_ignored_drop(&current, dropped);
            }
            // What is removed is a partial copy of a life that has ended
            // everywhere else, which on a collection a repair was part-way
            // through can be a large removal. It is chunked, as every drop is
            // since ADR-158, so the receiver's writer is held for one chunk of
            // it at a time; the tombstone is recorded before the first of
            // them, so this node stops serving and re-seeding that copy at the
            // drop's first commit rather than at its last.
            //
            // Writes stamped after the drop are kept, as when it arrives as an
            // entry (ADR-231, extended), whether or not the database's own drop
            // covers the life (ADR-236): one rule, judged in the burying
            // transaction.
            match self.drop_keeping_later_writes_with(
                &current.db,
                &current.name,
                dropped,
                &|| self.check_walk(crate::WalkScope::Background),
                crate::database_tombstone::Notify::Each,
                hold,
                cause,
            )? {
                crate::late_drop::Dropped::Kept => {
                    return self.record_ids_at(
                        &recorded,
                        dropped,
                        cause,
                        named.as_ref().map(|(db, name)| (db.as_str(), name.as_str())),
                    );
                }
                crate::late_drop::Dropped::Buried(buried) => {
                    if buried {
                        warn!(
                            db = %current.db,
                            collection = %current.name,
                            stamp = ?dropped,
                            "the peer has dropped the collection this snapshot was to repair, and \
                             the copy held here is of the incarnation it dropped; dropped it too"
                        );
                    }
                }
            }
        } else {
            // This member holds no collection under the id, and the register may still own it (or its parent, for a vector
            // shadow; see `defers_a_carried_burial_the_register_owns`): the burial is its to judge, as the held branch above
            // judges it.
            let owned = {
                let txn = self.db().begin_read()?;
                crate::register::deferred_owned_ids(&txn)?
            };
            if self.defers_a_carried_burial_the_register_owns(&owned, id, dropped) {
                return Ok(());
            }
            // `debug`, not `warn`. On the scoped route this is one line for the
            // one collection the pull is about. On the whole-database route
            // (ADR-162) it is the ORDINARY case for most of the sender's
            // tombstones -- the receiver never held those collections -- and
            // the list replays on every page, so at `warn` a single catch-up
            // writes hundreds of thousands of lines saying nothing happened.
            debug!(
                collection = %id,
                stamp = ?dropped,
                "recording a peer's collection tombstone; entries addressed to it are history"
            );
        }
        // Recorded on both paths that reach here, and after the drop rather
        // than instead of it: `drop_collection_inner` writes the tombstone at
        // the sender's stamp in its own transaction, and a node that never
        // held the collection still needs one. The pair `sync::apply_ddl`'s
        // drop arm writes, for its reasons.
        // A collection not held is recorded by its id alone here, since an id does not give a name. The scoped route
        // names it from the page's rows (`record_the_shadow_a_page_names`); the whole-database list carries ids only.
        self.record_ids_at(
            &recorded,
            dropped,
            cause,
            named.as_ref().map(|(db, name)| (db.as_str(), name.as_str())),
        )
    }

    /// Whether the register owns `id` although this member holds no collection under it, in which case the carried burial is NOT recorded:
    /// a stage whose creation this member knows (its row stays when the collection goes) or the identity of a name whose events it holds,
    /// in effect or ahead of their position. A recorded tombstone would refuse what the register serves (ADR-272, decision 6).
    /// The deferral is counted and warned, as the held branch's is. Asked by id: a register row does not carry its name. Both
    /// routes that record a sender's tombstone for an id this member holds nothing under ask it: a scoped pull
    /// (`restore_collection_drop`) and the whole-database list (`apply_carried_drops`, which records the list in one transaction and
    /// never reaches `restore_collection_drop` for an id that is not live). Read through the caller's transaction, so the whole-database
    /// list, where an id this member never held is the ordinary case, reads the register once for all of them. Counted per delivery: a
    /// deferral records no tombstone, so a page delivered again is deferred and counted again.
    fn defers_a_carried_burial_the_register_owns(
        &self,
        owned: &std::collections::HashSet<CollectionId>,
        id: CollectionId,
        dropped: Stamp,
    ) -> bool {
        let is_owned = owned.contains(&id);
        if is_owned {
            warn!(
                collection = %id,
                stamp = ?dropped,
                "a snapshot carried the burial of a stage, a swapped identity, a recreation, or its vector shadow, that \
                 this member holds no collection of and the register owns, and it was not recorded: the register decides it"
            );
        }
        is_owned
    }

    /// The chunk size for bounded register carry apply on the last page.
    fn register_apply_chunk(&self) -> usize {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let custom =
                self.register_apply_chunk_for_test.load(std::sync::atomic::Ordering::SeqCst);
            if custom > 0 {
                return custom;
            }
        }
        REGISTER_APPLY_CHUNK
    }

    /// Merge the versions the pull's earlier pages staged (`CARRY_OUT_RETAINED` and `CARRY_OUT_KEPT_ENTRY`), in the grant's transaction
    /// after the records, as the rows of the last page are: each is judged and kept as a page version is, when the grant covers it.
    /// They are read from the stage `chunk` rows at a time, so a joiner pulling a late load held for a superseded physical never holds
    /// them all in memory, and merged in the order of their keys. A row is judged on its own and a version already held is not kept
    /// again, so a pull that restarts merges the rest and repeats nothing.
    fn merge_staged_versions_in(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        peer: NodeId,
        scope: Option<CollectionId>,
        granted: &VersionVector,
        chunk: usize,
    ) -> Result<bool> {
        if !holds_table(txn, tables::SNAPSHOT_CARRY_STAGE)? {
            return Ok(false);
        }
        let prefix = carry_stage_prefix(peer, scope);
        let mut wrote = false;
        for tag in [CARRY_OUT_RETAINED, CARRY_OUT_KEPT_ENTRY] {
            let mut after: Option<Vec<u8>> = None;
            loop {
                let rows = staged_version_chunk(txn, &prefix, tag, after.as_deref(), chunk.max(1))?;
                let Some((last, _)) = rows.last() else { break };
                let last = last.clone();
                let mut versions = Vec::with_capacity(rows.len());
                for (key, value) in &rows {
                    match crate::register::judge_carried_row(tag, &key[prefix.len() + 1..], value)?
                    {
                        crate::register::CarriedRowKind::Version(entry) => versions.push(*entry),
                        _ => {
                            return Err(crate::StorageError::Corrupt(
                                "a staged version row that is no version".into(),
                            ));
                        }
                    }
                }
                #[cfg(any(test, feature = "test-hooks"))]
                self.staged_version_chunks_for_test.lock().push(rows.len());
                wrote |= crate::out_retained::merge_granted(self, txn, &versions, granted)?;
                if rows.len() < chunk.max(1) {
                    break;
                }
                after = Some(last);
            }
        }
        Ok(wrote)
    }

    /// Combine staged register carry rows (`1..=5`), register rows on the final page, and any
    /// inline `page.register` rows into one validated work list.
    fn collect_staged_register_work(
        staged_reg: &[crate::register::WireRow],
        carry_rows: &[Judged<'_>],
        register: Option<&RegisterCarry>,
    ) -> Result<crate::register::StagedRegisterWork> {
        let mut stages: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut events: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut drop_facts: Vec<crate::ended_marks::DropFact> = Vec::new();
        let mut register_drops: Vec<(CollectionId, Stamp, u8)> = Vec::new();
        let mut out_loss: Vec<crate::out_loss::Record> = Vec::new();
        let mut versions: Vec<OplogEntry> = Vec::new();
        let mut push_kind = |kind: crate::register::CarriedRowKind| match kind {
            crate::register::CarriedRowKind::Stage { raw_key, raw_value, .. } => {
                stages.push((raw_key, raw_value));
            }
            crate::register::CarriedRowKind::Event {
                parked: false, raw_key, raw_value, ..
            } => {
                events.push((raw_key, raw_value));
            }
            crate::register::CarriedRowKind::Event { parked: true, .. } => {}
            crate::register::CarriedRowKind::DropFact(fact) => drop_facts.push(fact),
            crate::register::CarriedRowKind::RegisterDrop { id, stamp, kind } => {
                register_drops.push((id, stamp, kind));
            }
            crate::register::CarriedRowKind::OutLoss(record) => out_loss.push(*record),
            crate::register::CarriedRowKind::Version(entry) => versions.push(*entry),
            crate::register::CarriedRowKind::Names { .. }
            | crate::register::CarriedRowKind::Options(_) => {}
        };
        for (tag, key, value) in staged_reg {
            push_kind(crate::register::judge_carried_row(*tag, key, value)?);
        }
        for judged in carry_rows {
            if is_register_carry_tag(judged.row.table) {
                push_kind(crate::register::judge_carried_row(
                    judged.row.table,
                    &judged.row.key,
                    &judged.row.value,
                )?);
            }
        }
        let mut posts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        if let Some(carry) = register {
            for (k, v) in &carry.stages {
                stages.push((k.to_vec(), v.to_vec()));
            }
            for (k, v) in &carry.events {
                events.push((k.to_vec(), v.to_vec()));
            }
            for (k, v) in &carry.posts {
                posts.push((k.to_vec(), v.to_vec()));
            }
        }
        Ok(crate::register::StagedRegisterWork {
            stages,
            events,
            drop_facts,
            register_drops,
            posts,
            out_loss,
            versions,
        })
    }

    /// Apply prefix chunks of staged register work in bounded write transactions (holding purges
    /// via `PURGE_NOT_BEFORE = u64::MAX`), returning the remaining final chunk (and posts) for the
    /// grant transaction plus the `(db, logical)` names settled by prefix chunks.
    fn apply_staged_register_prefix_chunks(
        &self,
        work: crate::register::StagedRegisterWork,
        granted: &VersionVector,
        chunk: usize,
    ) -> Result<(crate::register::StagedRegisterWork, Vec<(String, String)>)> {
        let mut fresh: std::collections::BTreeSet<u64> = Default::default();
        let mut names: std::collections::BTreeMap<u64, (String, String)> = Default::default();
        let mut settled_names: Vec<(String, String)> = Vec::new();
        let mut seen_settled: std::collections::BTreeSet<(String, String)> = Default::default();

        // 1. Stage rows in bounded chunks (C3: held to `granted`).
        for slice in work.stages.chunks(chunk) {
            let txn = self.begin_write(WriterHolder::Repair)?;
            txn.set_hold_purge();
            let wrote = crate::register::apply_carried_stages_in(
                &txn, slice, granted, &mut fresh, &mut names,
            )?;
            if wrote {
                txn.commit()?;
            } else {
                txn.abort()?;
            }
        }

        // 2. Drop facts and register drop rows in bounded chunks.
        for slice in work.drop_facts.chunks(chunk) {
            let txn = self.begin_write(WriterHolder::Repair)?;
            txn.set_hold_purge();
            let wrote = crate::register::apply_carried_drops_in(&txn, slice, &[], granted)?;
            if wrote {
                txn.commit()?;
            } else {
                txn.abort()?;
            }
        }
        for slice in work.register_drops.chunks(chunk) {
            let txn = self.begin_write(WriterHolder::Repair)?;
            txn.set_hold_purge();
            let wrote = crate::register::apply_carried_drops_in(&txn, &[], slice, granted)?;
            if wrote {
                txn.commit()?;
            } else {
                txn.abort()?;
            }
        }

        // 3. Register events in bounded chunks, keeping the last chunk for the grant transaction.
        let total_events = work.events.len();
        let split_at = total_events.saturating_sub(chunk);
        let (prefix_events, tail_events) = work.events.split_at(split_at);
        for slice in prefix_events.chunks(chunk) {
            let txn = self.begin_write(WriterHolder::Repair)?;
            txn.set_hold_purge();
            let applied =
                crate::register::apply_carried_events_in(&txn, slice, granted, &fresh, &mut names)?;
            for name in &applied.names {
                crate::ended_marks::note_name(&name.db, &name.logical);
                if seen_settled.insert((name.db.clone(), name.logical.clone())) {
                    settled_names.push((name.db.clone(), name.logical.clone()));
                }
            }
            if applied.wrote || !applied.names.is_empty() {
                txn.commit()?;
            } else {
                txn.abort()?;
            }
        }
        // Any fresh stage name not yet settled by an event chunk gets settled at the grant.
        for id in &fresh {
            if let Some((db, logical)) = names.get(id)
                && seen_settled.insert((db.clone(), logical.clone()))
            {
                settled_names.push((db.clone(), logical.clone()));
            }
        }
        let remaining = crate::register::StagedRegisterWork {
            stages: Vec::new(),
            events: tail_events.to_vec(),
            drop_facts: Vec::new(),
            register_drops: Vec::new(),
            posts: work.posts,
            out_loss: work.out_loss,
            versions: work.versions,
        };
        Ok((remaining, settled_names))
    }

    /// C5: run the database tombstone sweep ONCE after a whole-database snapshot's grant commits,
    /// with bounded retries and non-fatal fallback to the retention pass on exhaustion.
    fn run_post_grant_database_sweep(&self) {
        for attempt in 1..=POST_GRANT_SWEEP_ATTEMPTS {
            #[cfg(any(test, feature = "test-hooks"))]
            let result = self
                .fail_if_armed(crate::engine::FailPoint::PostGrantDatabaseSweep)
                .and_then(|()| self.bury_under_database_tombstones());
            #[cfg(not(any(test, feature = "test-hooks")))]
            let result = self.bury_under_database_tombstones();
            match result {
                Ok(_) => return,
                Err(crate::StorageError::Stopping(_)) => return,
                Err(error) => {
                    warn!(
                        attempt,
                        max_attempts = POST_GRANT_SWEEP_ATTEMPTS,
                        %error,
                        "post-grant database tombstone sweep failed"
                    );
                }
            }
        }
        warn!(
            attempts = POST_GRANT_SWEEP_ATTEMPTS,
            "post-grant database tombstone sweep exhausted bounded retries; leaving pending sweep to the retention pass"
        );
    }

    /// The listed stages (held here after the passes, or held none of) whose name the carry holds an event of stamped ABOVE the grant:
    /// the ones the sender buried by an event the first page's grant does not cover (ADR-272, decision 9). A stage whose
    /// creation is above the grant is not in `listed` at all.
    fn listed_stages_buried_above_the_grant(
        txn: &crate::engine::WriteTxn<'_>,
        carry: &RegisterCarry,
        carried_events: &[(Vec<u8>, Vec<u8>)],
        listed: &crate::engine::ListedStages,
        granted: &VersionVector,
    ) -> Result<Vec<CollectionId>> {
        let mut across = Vec::new();
        for id in listed.held.iter().chain(&listed.left) {
            let Some(stage) = crate::register::stage_row_named(txn, *id)? else { continue };
            let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) else {
                continue;
            };
            let logical_id = CollectionId::derive(&stage.db, logical);
            let name = logical_id.0.to_be_bytes();
            let above_from_events = carried_events.iter().any(|(key, _)| {
                let Ok(rest) = <[u8; Stamp::KEY_LEN]>::try_from(key.get(8..).unwrap_or_default())
                else {
                    return false;
                };
                let stamp = Stamp::from_key_bytes(rest);
                key[..8] == name && stamp.hlc > granted.get(stamp.origin())
            });
            let above_from_not_alive = carry
                .not_alive_events
                .iter()
                .any(|(id, stamp)| *id == logical_id && stamp.hlc > granted.get(stamp.origin()));
            if above_from_events || above_from_not_alive {
                across.push(*id);
            }
        }
        Ok(across)
    }

    /// The join with `peer` restarts for `stages`: they are remembered (a stage restarts a join once), the cursor the earlier pages
    /// persisted is forgotten in a transaction of its own, and the progress is the one a superseding pull starts from. The page that found
    /// them was abandoned whole by the caller.
    fn restart_join(
        &self,
        peer: NodeId,
        progress: &mut SnapshotProgress,
        stages: &[CollectionId],
    ) -> Result<SnapshotApplied> {
        self.forget_snapshot_progress(peer, progress.scope)?;
        self.snapshot_restarted.lock().entry(peer).or_default().extend(stages.iter().copied());
        *progress = progress.restarted();
        self.snapshot_join_restarts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        warn!(
            stages = stages.len(),
            "the sender buried a stage after the first page of this snapshot read it, by an event the grant of that page does not cover: \
             the last page was not applied and the snapshot restarts from its first page, whose grant covers the event"
        );
        Ok(SnapshotApplied { restarts: 1, ..Default::default() })
    }

    /// Whether the burial of `current` that a snapshot carries, a drop stamped `dropped`, is the register's to judge: `current` is a stage
    /// of a swap, or the drop is a logical drop of the name here. The same rule as a replicated drop entry's (`register::a_drop_is_logical`):
    /// a held stage created ABOVE the drop does not make it one, so the drop is applied as a plain drop on this route as on that one.
    fn carried_burial_is_the_registers(
        &self,
        current: &crate::meta::CollectionMeta,
        dropped: Stamp,
    ) -> Result<bool> {
        let target = kimmy_core::summary_meta::parent_chain(&current.name)
            .last()
            .copied()
            .unwrap_or(&current.name);
        if kimmy_core::is_hidden_name(target) {
            return Ok(true);
        }
        let txn = self.db().begin_read()?;
        crate::register::a_drop_is_logical(&txn, &current.db, target, &dropped)
    }

    /// Move this node's clock past a stamp a page carries, **once the sender's own
    /// coverage names it** (ADR-163: the stamp comes off the wire, and a clock
    /// moved to an arbitrary one would mint far-future stamps for ever).
    ///
    /// What a snapshot restores with the sender's stamp is state this node then
    /// holds and serves: a collection's creation and drop tombstone, the floor it
    /// restores from them, an index's drop (an index's creation moves the clock when
    /// its restored entry is appended, `relogged`). Every other stamp this
    /// node accepts moves its clock (`apply_remote_in_txn`, `apply_ddl`), and a
    /// restore that did not left a receiver whose clock ran behind its sender's
    /// minting a write below the floor it had just restored, which every peer then
    /// judged history and dropped, silently.
    fn witness_covered(&self, stamp: &Stamp, versions: &kimmy_core::VersionVector) {
        if stamp.hlc <= versions.get(stamp.origin()) {
            self.witness(stamp);
        }
    }

    /// [`Self::witness_covered`] for a time that carries no origin. It is the
    /// create of some origin the sender has processed, so it is named if any
    /// origin's coverage reaches it.
    fn witness_covered_hlc(&self, hlc: Hlc, versions: &kimmy_core::VersionVector) {
        if hlc_is_named(hlc, versions) {
            self.witness_hlc(hlc);
        }
    }

    /// The definitions of a whole page's life, left absent here under a drop, that the
    /// drop keeps: an index created, or a vector configuration changed, **stamped after**
    /// the later of the collection's tombstone and its database's (`Hlc`, a tie is the
    /// drop's; the judgement `defines_a_later_life` makes of the same entry).
    ///
    /// A page carrying a life this member refuses (created at or before its drop, from a
    /// sender that has not heard the drop) is refused whole, its definitions with it. A
    /// definition made after the drop is not of the life the drop ended: the drop keeps it
    /// (ADR-231, extended), and the sender keeps the life, re-dated, with it once it hears
    /// the drop. Its entry is not granted (ADR-236 item 4): granted, this member held the
    /// coverage of a definition it never held, and its own pages granted it on to a member
    /// that keeps the life, which then never received the definition, and nothing replays
    /// a definition. Not granted, it is served again, stops the batch as a later-life
    /// definition does, and arrives with the life, by the scoped page or by a whole page
    /// once the sender has re-dated it. A document of the life is history here as it is by
    /// entries (ADR-148), and the existence and count halves repair it.
    ///
    /// For a swapped name whose identity is buried this still runs after the swapped branch of `restore_collection` has applied the page's
    /// definitions through the register, and may withhold the coverage of one the branch applied (it judges them against the identity's
    /// tombstone). Accepted as harmless (Q6.5-4): a definition whose coverage is withheld is served again, and the arms judge it by the one
    /// rule; nothing is lost and nothing is applied twice.
    fn definitions_a_refused_life_keeps(&self, state: &CollectionState) -> Result<Vec<Stamp>> {
        if self.get_collection(&state.db, &state.name).is_ok() {
            return Ok(Vec::new());
        }
        let id = CollectionId::derive(&state.db, &state.name);
        let drops = [self.ended_at(id)?, self.database_dropped_at(&state.db)?];
        let Some(dropped) = drops.into_iter().flatten().max() else {
            return Ok(Vec::new());
        };
        Ok(state
            .indexes
            .iter()
            .filter_map(|index| index.created)
            .chain(state.vector_changed)
            .chain(state.validator_changed)
            .chain(state.summary_changed)
            .filter(|stamp| stamp.hlc > dropped.hlc)
            .collect())
    }

    /// A page's life began after a drop that ended the one standing here, and no
    /// tombstone for that drop reached this node (it aged out on the sender, or was
    /// not carried): end the standing life as that drop would (ADR-235).
    ///
    /// The evidence is the sender's incarnation floor, judged by
    /// [`crate::sync::page_floor_reaches_the_standing_life`] against what stands here,
    /// and named by the sender's own coverage like every stamp off the wire (ADR-163).
    /// The drop is applied through the one path a carried drop takes
    /// (`restore_collection_drop`: the late-drop sweep that keeps what was written
    /// after the drop, the tombstone recorded), **at the drop's own stamp when the page
    /// carries its tombstone** (`carried`, a whole page's tombstone for this id, at the
    /// floor's `Hlc`; ADR-236), so the receiver names the drop as its maker and every
    /// other member do. A whole page applies its carried drops before its definitions,
    /// so this is the case of a tombstone its sender holds and its coverage does not
    /// name (the sender took the drop by a scoped page): the carried pair is not applied
    /// as a drop (ADR-163), but the floor is named, and the floor is the drop's time.
    /// **Otherwise** (a scoped page, which carries no tombstone for a collection its
    /// sender holds, or a sender whose tombstone aged out) the stamp is the floor and the
    /// **zero node**, because the page carries the floor as a time and not the origin of
    /// the drop. `record_collection_drop` keeps the greater stamp, so the real tombstone,
    /// in the same `Hlc` from any node or in a later one, replaces it when it arrives. With
    /// the sender's node it could sort above the real tombstone of its own `Hlc` and stay
    /// there for good, naming as the dropper a member that dropped nothing, and pages
    /// carried it to every member (generated seed 86387, F19).
    /// With no floor on the page, nothing is buried: two members that create one name
    /// with no drop between them are not a life ended.
    pub(crate) fn bury_the_life_this_one_followed(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
        carried: Option<Stamp>,
    ) -> Result<()> {
        self.bury_the_life_this_one_followed_with(state, versions, carried, false)
    }

    fn bury_the_life_this_one_followed_with(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
        carried: Option<Stamp>,
        shadow_kept_above_floor: bool,
    ) -> Result<()> {
        let Some(floor) = state.incarnation_floor.filter(|floor| hlc_is_named(*floor, versions))
        else {
            return Ok(());
        };
        let Ok(standing) = self.get_collection(&state.db, &state.name) else {
            return Ok(());
        };
        // The life standing here began after the drop the page names and its floor is
        // below it (or it has none): the sweep that drop owes it (ADR-231), as when its
        // tombstone arrives. This is how a life taken without the floor (from a relay that
        // could not vouch for it, from a 0.49.0 sender, or by a copy made before the floor
        // was carried) comes to hold it: a member that took the life from such a source and
        // is then granted coverage past the drop is never served the drop again, and
        // without the floor its own pages would grant that coverage on without burying the
        // life before. Disjoint from the burial below (`floor < standing.created` here,
        // `>=` there), it needs no lineage condition: any life created after the floor owes
        // the sweep, whichever life the page carries. It writes no tombstone, so nothing
        // synthetic rides this member's pages.
        //
        // The clock needs no witness here: the sweep passes it over the floor it takes, as
        // every sweep does (ADR-236 item 6). The standing life's `created` does not: a life
        // installed from a page whose coverage did not name its creation is stored above
        // the clock.
        //
        // Both this sweep and the burial below are stamped as the drop: by the tombstone
        // the page carries for it when there is one (ADR-236), so the records and index
        // drops the sweep writes carry the stamp the drop's maker and every member that
        // applied the drop gave them. Without it the stamp is the floor with the zero node,
        // which sorts below the real drop's in the same `Hlc`, so the real tombstone
        // replaces it wherever it arrives (F19). A write whose `Hlc` equals the drop's is
        // history by the floor rule whatever its node (`is_history` compares
        // `stamp.hlc <= floor`); were that rule ever node-aware, the zero node is the side
        // that never buries a write the real drop keeps.
        let stamp = carried
            .filter(|dropped| dropped.hlc == floor)
            .unwrap_or_else(|| Stamp::new(floor, NodeId::from_bytes([0; 16]), Epoch::ZERO));
        if crate::late_drop::owes_a_sweep(&standing, floor) {
            return self.sweep_after_an_ignored_drop(&standing, stamp);
        }
        if !crate::sync::page_floor_reaches_the_standing_life(&standing, Some(floor)) {
            return Ok(());
        }
        warn!(
            db = %state.db,
            collection = %state.name,
            standing_created = ?standing.created,
            arriving_created = ?state.created,
            floor = ?floor,
            "a snapshot's life of this collection began after a drop that ended the one \
             standing here, and no tombstone for it arrived; ending the standing life as \
             that drop would, keeping what was written after it"
        );
        self.witness_hlc(floor);
        // The page shows the life stands above the floor (its own life is dated above it): the standing life is kept and swept in place
        // when the keep test finds nothing of it above the drop, and not buried to wait for the purger (P10b)
        self.restore_collection_drop_with(
            CollectionId::derive(&state.db, &state.name),
            stamp,
            crate::late_drop::PageHold {
                self_kept: state.created > floor,
                shadow_kept: shadow_kept_above_floor,
            },
            crate::ended_marks::Cause::Floor,
        )
    }

    /// Recreate a collection and its indexes from a snapshot.
    ///
    /// Returns how many of its index definitions this node refused. A
    /// snapshot is served to exactly the peer most likely to hold documents
    /// a definition does not fit — one that was away long enough to write on
    /// its own past the origin's retention — and a bare error here failed the
    /// whole snapshot round, the same wedge as a replayed `CreateIndex`
    /// reached through the other route. Such documents are filed unkeyed
    /// now (ADR-139); what is still refused is a definition this build cannot
    /// apply. So the
    /// definitions go through the same classification as replicated DDL
    /// (`sync::settle`, ADR-123): a refused one is warned and counted, and
    /// the restore goes on to the documents; any other error still fails
    /// the page.
    fn restore_collection(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
        carried: Option<Stamp>,
        _granted: Option<&VersionVector>,
        shadow_page_created: Option<Hlc>,
        shadow_kept_above_floor: bool,
    ) -> Result<Restored> {
        // A definition under a name the swap reserves with nothing to make it the swap's is not made (ADR-272): the page is its sender's
        // current state, and a stage carries its information and a recreation its stamp, so this is a member whose own check was bypassed.
        // Refused, counted and warned of, and the rest of the page goes on.
        if self.refuse_a_reserved_name_of_no_swap(
            &state.db,
            &state.name,
            state.stage.is_some(),
            "a snapshot page's definition",
        ) {
            return Ok(Restored::Done(0));
        }
        // The creation is SEEN, whatever becomes of it below (history under a drop, a swapped name, adopted by a collection standing, made):
        // its base options are kept for the name's id when they rise. The `Hlc` is the creation's policy stamp, as the policy is
        // adopted below (`merge_policy_at`, else `created`), and NOT `created`, which sits too low after a later creation and too high
        // after a re-dated life (the drop's successor), so a joined member and an entry-fed one would hold different rows. Held to what
        // the sender's coverage names (ADR-163), as the policy is: a stamp it does not name raises nothing.
        let creation_at = state.merge_policy_at.unwrap_or(state.created);
        let creation_seen = crate::register::BaseOptions::of_creation(
            &state.db,
            &state.name,
            creation_at,
            state.merge_policy,
            state.join_retention_ms,
            state.loss_limits,
            state.stage.map(|stage| stage.info),
            state.append_only,
        );
        creation_seen.warn_if_asked_options_are_not_kept(
            "page",
            state.merge_policy,
            state.join_retention_ms,
            state.loss_limits,
            state.append_only,
        );
        let creation_named = hlc_is_named(creation_at, versions);
        if creation_named {
            self.note_creation_seen(&creation_seen)?;
        }
        // The creation, before it is stored: the clock must be past the incarnation this
        // node is about to serve, or its next local write is stamped below it.
        self.witness_covered_hlc(state.created, versions);
        self.bury_the_life_this_one_followed_with(
            state,
            versions,
            carried,
            shadow_kept_above_floor,
        )?;
        // A name this member swapped, whose identity is buried (the register answers from a stage or a recreation, or the name is absent under
        // a drop in effect): the identity is not made again beside it, and what the page offers is judged and applied through the register as
        // the replicated arms do (ADR-272, decision 6; Q6.5-4).
        if self.get_collection(&state.db, &state.name).is_err()
            && self.name_has_events(&state.db, &state.name)?
        {
            // A page older than the drop of its database (ADR-229) is refused as the create branch refuses it, and leaves the tombstone
            // that makes the entries which follow history and not a stop.
            if self.database_refusal(&state.db, state.created)?.is_some() {
                self.record_database_refusal(&state.db, &state.name, state.created)?;
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a definition of a swapped name older than the drop of its database"
                );
                return Ok(Restored::Done(0));
            }
            return self.restore_definitions_of_a_swapped_name(state, versions).map(Restored::Done);
        }
        // A vector shadow of a swapped name whose identity is gone: the swap discarded the parent's vector configuration, so the shadow
        // has no parent to serve, and made here it would stand beside a name whose configuration this very page discards. Before the flip the
        // identity still stands with its vectors, and its shadow is legitimate. It is not made, and the page
        // reports it orphaned (`shadows_orphaned`), so that the pull planned for it is cancelled.
        if kimmy_core::summary_meta::parent_chain(&state.name)
            .into_iter()
            .any(|parent| self.parent_is_swapped_and_absent(&state.db, parent).unwrap_or(false))
            && self.get_collection(&state.db, &state.name).is_err()
        {
            debug!(
                db = %state.db,
                collection = %state.name,
                "ignored a shadow of a swapped name"
            );
            return Ok(Restored::Done(0));
        }
        // A definition of the page stamped above the floor of a collection that is gone here makes it again from its row: the
        // life the page's state names is history, and what stands is what the row says, taking the definitions above the floor. A name
        // this member swapped was answered above. One whose drop's rows are not purged yet is waited for before the page
        // (`page_waits_on_a_purge`); met here all the same, it is the wait.
        // Presence-first for register-marked ids: an absent physical (identity, stage, recreation, or shadow) that the
        // register has ended is permanently history and is never recreated from a behind sender's page. (Swapped identities
        // whose register holds events were already intercepted above so their definitions above the drop are still carried.)
        if self.get_collection(&state.db, &state.name).is_err() {
            let id = CollectionId::derive(&state.db, &state.name);
            if self.the_register_marks(id)?
                || self.is_compacted_buried(&state.db, &state.name, id)?
            {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a collection state whose id carries a register end mark or compacted burial"
                );
                return Ok(Restored::Done(0));
            }
            let refused_as_history = match self.ended_at(id)? {
                Some(dropped) if crate::sync::creation_is_history(state.created, dropped.hlc) => {
                    true
                }
                _ => self.database_refusal(&state.db, state.created)?.is_some(),
            };
            let fact = state_fact(state, versions);
            if refused_as_history
                && self.remake_is_wanted(id, fact, None)?
                && let crate::remake::Remade::Purging { db, name, id } =
                    self.remake_from_the_row(id, fact)?
            {
                return Err(crate::StorageError::CollectionPurging { db, name, id });
            }
        }
        if self.get_collection(&state.db, &state.name).is_err() {
            // A snapshot must not recreate a life this node has buried. The
            // page is current state on its sender, not an instruction: a peer
            // that has not applied the drop yet still serves the collection,
            // and creating it here would put it back on every member that had
            // it right. The same rule `sync::apply_ddl` applies to a replayed
            // `CreateCollection`, in the one place a collection can otherwise
            // arrive without an entry behind it.
            let id = CollectionId::derive(&state.db, &state.name);
            if let Some(dropped) = self.ended_at(id)?
                && crate::sync::creation_is_history(state.created, dropped.hlc)
            {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a creation older than the drop that removed it"
                );
                return Ok(Restored::Done(0));
            }
            // And one older than the drop of its database (ADR-229), which
            // leaves the collection's own tombstone behind: the entries that
            // follow this definition (an index, a vector configuration, a
            // write after the page's vector) are history here, not a stop that
            // lasts until a snapshot, and snapshot coverage would hide the
            // creation that would have recorded it.
            if self.database_refusal(&state.db, state.created)?.is_some() {
                self.record_database_refusal(&state.db, &state.name, state.created)?;
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a definition older than the drop of its database"
                );
                return Ok(Restored::Done(0));
            }
            if self.parent_buried_since(&state.db, &state.name, state.created)? {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a vector shadow whose collection was dropped here after it was created"
                );
                return Ok(Restored::Done(0));
            }
            let adopted = state.incarnation_floor.filter(|floor| hlc_is_named(*floor, versions));
            if kimmy_core::vector_meta::is_shadow(&state.name)
                && self.shadow_superseded_by_disable(
                    &state.db,
                    &state.name,
                    state.created,
                    &state.indexes,
                    adopted,
                )?
            {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    "ignored a vector shadow state superseded by a newer disable under a drop floor"
                );
                return Ok(Restored::Done(0));
            }
            // `state.created` and not this node's clock: it is the stamp the
            // create carries at its origin, which is what a replayed drop is
            // judged against (`create_collection_inner`) and what this node
            // then advertises as the incarnation it holds.
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::Restore);
            // The tombstone rule above, judged again under the writer.
            let history =
                |dropped: Stamp| crate::sync::creation_is_history(state.created, dropped.hlc);
            // The floor the page carries and its coverage names. The clock passes it as it
            // passes the floor a burial restores (ADR-233): the page may name the floor and
            // not the life's creation, and a clock left behind would mint writes at or below
            // the floor this member is about to hold.
            if let Some(floor) = adopted {
                self.witness_hlc(floor);
            }
            match self.create_collection_marked(
                &state.db,
                &state.name,
                false,
                Some(state.created),
                &history,
                adopted,
                // the page's own policy stamp, whether or not its coverage names it: a collection the page MAKES takes its creation, policy
                // and options from the page, so the stamp is no new trust (the coverage gate stays for adoption over a held definition)
                Some(creation_at),
                None,
                state.merge_policy,
                state.join_retention_ms,
                state.loss_limits,
                // a stage is made with its creation and its row in this one transaction, as the creation arm makes it
                // the page carries the stage's definitions as it carries any collection's, so the creation makes none
                state.stage.map(|stage| crate::engine::StageArg {
                    info: stage.info,
                    created: Some(stage.created),
                    indexes: Vec::new(),
                }),
                state.append_only,
            ) {
                Ok(Some(_)) => {
                    #[cfg(test)]
                    crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::RestoreCreated);
                }
                Ok(None) => {
                    #[cfg(test)]
                    crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::Restore);
                    // A database's drop that landed since the check above.
                    self.record_database_refusal(&state.db, &state.name, state.created)?;
                    return Ok(Restored::Done(0));
                }
                // Checked outside the writer, so the name can be created in
                // between, by a pull or a push applying its creation. Found
                // here, it is the case the check above already leaves alone:
                // the name is held, and the indexes and documents below go
                // into what stands, as they would have a moment later.
                Err(crate::StorageError::Core(kimmy_core::Error::CollectionExists { .. })) => {
                    #[cfg(test)]
                    crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::Restore);
                }
                Err(e) => return Err(e),
            }
        }

        // The collection is held now, by this page's creation or by another of the name.
        // A stage has one creation. A held stage whose creation is not the page's is an inconsistent sender, refused by name as two
        // join retentions for one creation are.
        {
            let held = self.get_collection(&state.db, &state.name)?;
            if let (Some(own), Some(theirs)) = (held.stage, state.stage)
                && own != theirs
            {
                return Err(crate::StorageError::Core(kimmy_core::Error::Unsupported(format!(
                    "a stage cannot have two creations: {}.{} holds {own:?} and the page carries \
                     {theirs:?}",
                    state.db, state.name
                ))));
            }
        }
        // The definition follows the options row (`follow_the_options_row`): the row rose above only for a creation the sender's coverage
        // names (written at the top of this restore), so the coverage gate holds where it protects what this member holds, and a page that
        // carries another `R` than the one held for a creation is no inconsistency to refuse: the row orders the two.
        self.follow_the_options_row(&state.db, &state.name)?;

        // The definition floor the page carries, when its coverage names it (ADR-163): adopted into the physical's definition floor, and
        // never into its incarnation floor, which refuses documents. The collection is held here by now, made by this page or held before,
        // and the definitions judged below see the floor.
        let adopted = state.definition_floor.filter(|floor| hlc_is_named(*floor, versions));
        if let Some(floor) = adopted {
            let _ = self.adopt_definition_floor(&state.db, &state.name, floor)?;
        }

        // A page can name a life of the collection this node has seen dropped
        // and recreated since: a peer behind on the drop still serves the old
        // life. A definition that life made at or before the drop is that life's,
        // and restored into the one standing here it gave it an index, or a vector
        // configuration, its peers never had. One made **after** the drop is not:
        // the drop keeps it (ADR-231, extended), and the sender's life keeps it
        // once it hears the drop. So each definition is judged by its own stamp
        // against the floor and the tombstones here, as the entries route judges it
        // (`definition_of_an_ended_life`), under the writer (ADR-236); judged by the life, as it was, a member that
        // took this page took the sender's coverage of the definition with it and
        // never held it.
        let earlier = |standing: &CollectionMeta| {
            standing.floor_in_force().is_some_and(|floor| state.created <= floor)
        };
        // By the rule the entries route uses (`definition_of_an_ended_life`: the floor,
        // and the collection's and the database's tombstones, which close the window
        // between a drop's sweep and its floor).
        let of_the_life_before =
            |standing: &CollectionMeta, created: Option<Stamp>| -> Result<bool> {
                match created {
                    Some(created) => self.definition_of_an_ended_life_on_a_page(standing, created),
                    None => Ok(earlier(standing)),
                }
            };
        // Judged here to answer cheaply, neither restored nor refused, and again under
        // the writer by each definition it does restore.
        let standing = self.get_collection(&state.db, &state.name)?;
        let mut indexes: Vec<&kimmy_core::IndexMeta> = Vec::new();
        for index in &state.indexes {
            if of_the_life_before(&standing, index.created)? {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    index = %index.name,
                    "a snapshot page named an index of a life of the collection dropped since; \
                     not restored into the one that stands"
                );
            } else {
                indexes.push(index);
            }
        }
        let vectors_of_the_life_before = match state.vector_changed {
            Some(changed) => self.definition_of_an_ended_life(&standing, changed)?,
            None => false,
        };
        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::RestoreDefinitions);
        #[cfg(any(test, feature = "test-hooks"))]
        if self.overtake_next_page_restore.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Ok(Restored::Gone);
        }

        let mut refused = 0usize;
        for index in indexes {
            // Gone since the check above: a concurrent local drop, as for the index
            // creation below (`Ddl::Gone`), and not a failure of the page, which stops.
            let Some(existing) = Self::unless_gone(self.get_collection(&state.db, &state.name))?
            else {
                return Ok(Restored::Gone);
            };
            let created = self.create_index_inner(
                &state.db,
                &state.name,
                index.fields.clone(),
                index.unique,
                index.enforcement,
                Some(index.name.clone()),
                // A restored TTL index keeps its policy: dropping it here
                // would leave a collection that silently stopped expiring.
                index.expire_after_secs,
                index.partial_filter.clone(),
                // The definition's own creation stamp, the one ordering fact
                // the page carries for it. A name already held here by a
                // different definition is resolved against it exactly as a
                // replicated `CreateIndex` is (ADR-132), and a definition
                // already here under this name is returned unchanged. A
                // snapshot written before the stamp existed carries none, and
                // such a rival is refused and counted rather than silently
                // skipped as it was.
                //
                // With a stamp, the entry behind the definition is rebuilt at
                // it and appended with the restore (ADR-180): the page grants
                // this node coverage of that stamp, and without the entry the
                // node would serve windows across it that leave the index out.
                match index.created {
                    Some(created) => crate::index::CreateOrigin::Restored(created),
                    None => crate::index::CreateOrigin::Replicated { created: None, logged: None },
                },
                //
                // And judged against this node's own tombstone for the index, as the
                // replicated `CreateIndex` is (`sync.rs`): a definition made before this
                // node dropped the index is history here, though the sender, which has
                // not heard of the drop, still serves it. `dropped` is read where the
                // build is decided, under the writer. A definition with no stamp
                // is history over a tombstone: building it is the defect, a real
                // recreation arrives by the entries route with a stamp, and with no
                // tombstone it is restored as it was.
                &|standing, dropped| {
                    Ok(of_the_life_before(standing, index.created)?
                        || dropped
                            .is_some_and(|at| index.created.is_none_or(|created| created < at)))
                },
            );
            match crate::sync::settle(created)? {
                crate::sync::Ddl::Applied((_, violations)) => {
                    // A replicated definition is built over whatever this
                    // node already holds, collisions reported rather than
                    // refused (ADR-020, ADR-123). Usually nothing: the
                    // indexes are restored before the documents.
                    if !violations.is_empty() {
                        self.report_index_backfill_violations(&existing, &violations)?;
                    }
                }
                // The collection was created or found moments ago; gone now
                // means a concurrent local drop, and the page stops: gone on, a
                // collection made again before the next step would take the rest
                // of the page's definitions without its indexes.
                crate::sync::Ddl::Gone => return Ok(Restored::Gone),
                // An index creation creates no collection, so it cannot wait
                // on the drop purger; were it ever to, the rest of the
                // collection's indexes would be left.
                crate::sync::Ddl::PurgePending(_) => break,
                crate::sync::Ddl::Refused(reason) => {
                    refused += 1;
                    warn!(
                        db = %state.db,
                        collection = %state.name,
                        index = %index.name,
                        reason = %reason,
                        "skipped an index in a snapshot this node cannot build; the \
                         definition stands on its peers and the divergence is counted in \
                         kimmy_sync_ddl_refused_total"
                    );
                    // Remembered for the definition digest, when the page says
                    // when the definition was made (a floor needs a stamp).
                    if let Some(stamp) = index.created {
                        self.note_refused_index(
                            CollectionId::derive(&state.db, &state.name),
                            index,
                            stamp,
                        )?;
                    }
                }
            }
        }

        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::RestoreIndexed);
        if !vectors_of_the_life_before {
            match self.restore_vector_state(state, versions, shadow_page_created)? {
                Restored::Done(skipped) => refused += skipped,
                Restored::Gone => return Ok(Restored::Gone),
            }
        }
        let validator_of_the_life_before = match state.validator_changed {
            Some(changed) => self.definition_of_an_ended_life_on_a_page(&standing, changed)?,
            None => false,
        };
        if !validator_of_the_life_before
            && let Restored::Gone = self.restore_validator_state(state, versions)?
        {
            return Ok(Restored::Gone);
        }
        let summary_of_the_life_before = match state.summary_changed {
            Some(changed) => self.definition_of_an_ended_life(&standing, changed)?,
            None => false,
        };
        if !summary_of_the_life_before {
            match self.restore_summary_state(state, versions)? {
                Restored::Done(skipped) => refused += skipped,
                Restored::Gone => return Ok(Restored::Gone),
            }
        }
        Ok(Restored::Done(refused))
    }

    /// Whether this member has swapped `name`: it has register events of it, in effect or ahead of their position, or holds a stage of it.
    fn name_is_swapped(&self, db: &str, name: &str) -> Result<bool> {
        let txn = self.db().begin_read()?;
        crate::register::is_swapped(&txn, db, name)
    }

    /// Whether `name` has a register event on this member, in effect or ahead of its position. A stage that is held and not bound does not
    /// make a name swapped (ADR-272, decision 16): the name is plain, and a page's identity of it is made as the entries route makes it.
    fn name_has_events(&self, db: &str, name: &str) -> Result<bool> {
        let txn = self.db().begin_read()?;
        crate::register::has_events(&txn, db, name)
    }

    /// [`Self::name_has_events`] for the name that decides it: a vector shadow is judged by its parent's name, which is swapped by the
    /// shadow rule's own test, left as it was.
    fn name_or_parent_is_swapped(&self, db: &str, name: &str) -> Result<bool> {
        let ancestors = kimmy_core::summary_meta::parent_chain(name);
        if ancestors.is_empty() {
            return self.name_has_events(db, name);
        }
        for parent in ancestors {
            if self.parent_is_swapped_and_absent(db, parent)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `name` is any shadow whose parent/ancestor name is swapped here and absent.
    fn is_a_shadow_of_a_swapped_name(&self, db: &str, name: &str) -> Result<bool> {
        for parent in kimmy_core::summary_meta::parent_chain(name) {
            if self.parent_is_swapped_and_absent(db, parent)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a shadow's parent `parent` is swapped here AND its identity is not held. A name is swapped as soon as a stage of it is held or
    /// an event is parked, before the flip, while the identity still stands with its vectors and its shadow: that shadow is the identity's own
    /// and legitimate. Only a swapped name whose identity is gone keeps no vector configuration.
    fn parent_is_swapped_and_absent(&self, db: &str, parent: &str) -> Result<bool> {
        Ok(self.get_collection(db, parent).is_err() && self.name_is_swapped(db, parent)?)
    }

    /// What a page offers for a name this member swapped and whose identity is buried: each index is judged by the one rule against the
    /// collection the name answers from and restored through the name's door; a name absent under a drop in effect sends it the way the
    /// arms do (history at or below the drop, otherwise the post-drop row); the validator goes through the same door. A vector
    /// configuration is not restored: a swapped name keeps none (decision 12, "the swap wins"). Returns how many it refused.
    fn restore_definitions_of_a_swapped_name(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
    ) -> Result<usize> {
        // A page is a delivery: the vector configuration it names for a swapped name is discarded, warned and counted, as an entry's is
        // (decision 12, "the swap wins"), once per page that names one
        if state.vector_changed.is_some() {
            self.record_vector_config_discarded();
            warn!(
                db = %state.db,
                collection = %state.name,
                "discarded the vector configuration a snapshot page named for a swapped name: a swapped name keeps no vector \
                 configuration in this release; counted in kimmy_out_vector_config_discarded_total"
            );
        }
        let Some(standing) = Self::unless_gone(self.definition_target(&state.db, &state.name))?
        else {
            for index in &state.indexes {
                let Some(created) = index.created else { continue };
                self.definition_for_an_absent_swapped_name(
                    &state.db,
                    &state.name,
                    crate::join::Definition::Index(index),
                    created,
                )?;
            }
            return Ok(0);
        };
        let mut refused = 0usize;
        for index in &state.indexes {
            // A definition with no stamp (a sender before ADR-132) is NOT restored into a swapped name: with no stamp nothing can place it
            // against a drop of the name or the floor of the physical that stands, so it is skipped, and the entries route brings the
            // definition with its stamp. (The ordinary loop restores it when no tombstone says otherwise; a swapped name has the register's
            // events and a floor to say otherwise, and a swap is new in 0.62.0, so no stampless sender can be a peer of a swapped name.)
            let Some(created) = index.created else { continue };
            if self.definition_of_an_ended_life(&standing, created)? {
                debug!(
                    db = %state.db,
                    collection = %state.name,
                    index = %index.name,
                    "a snapshot page named an index of a life of the swapped name that has ended; not restored"
                );
                continue;
            }
            // By the physical that stands, as a restored definition names the physical it is made on (`CreateOrigin::Restored`): the logical
            // name would be read exactly and find the buried identity.
            let built = self.create_index_inner(
                &state.db,
                &standing.name,
                index.fields.clone(),
                index.unique,
                index.enforcement,
                Some(index.name.clone()),
                index.expire_after_secs,
                index.partial_filter.clone(),
                crate::index::CreateOrigin::Restored(created),
                &|held, dropped| {
                    Ok(self.definition_of_an_ended_life(held, created)?
                        || dropped.is_some_and(|at| created < at))
                },
            );
            match crate::sync::settle(built)? {
                crate::sync::Ddl::Applied((_, violations)) => {
                    if !violations.is_empty() {
                        self.report_index_backfill_violations(&standing, &violations)?;
                    }
                }
                crate::sync::Ddl::Gone | crate::sync::Ddl::PurgePending(_) => break,
                crate::sync::Ddl::Refused(reason) => {
                    refused += 1;
                    warn!(
                        db = %state.db,
                        collection = %state.name,
                        index = %index.name,
                        reason = %reason,
                        "skipped an index in a snapshot this node cannot build; the definition stands on its peers and the \
                         divergence is counted in kimmy_sync_ddl_refused_total"
                    );
                    self.note_refused_index(standing.id, index, created)?;
                }
            }
        }
        self.restore_validator_state(state, versions)?;
        Ok(refused)
    }

    /// The validator a page describes, applied by the stamp it carries (ADR-257), as
    /// [`Self::restore_vector_state`] applies a vector configuration (ADR-226).
    ///
    /// A page whose `validator_changed` is `None` describes a collection whose validator
    /// was never changed and has nothing to apply. Otherwise it is applied when the
    /// sender's own coverage names the stamp (ADR-163) and it is newer than the standing
    /// change, judged where the change is made, under the writer: a validator is set, or
    /// removed (**"off at s"**), and the stamp recorded either way. The clock observes
    /// the stamp, so a later local change cannot mint one below it. It is never
    /// validated against the documents held (ADR-257), and a schema this build cannot
    /// parse is stored as sent.
    fn restore_validator_state(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
    ) -> Result<Restored> {
        let Some(stamp) = state.validator_changed else {
            return Ok(Restored::Done(0));
        };
        // through the register's door: a name with no register event is `get_collection` exactly, and a swapped name finds the physical it answers from
        if Self::unless_gone(self.definition_target(&state.db, &state.name))?.is_none() {
            // Gone only where no collection stands under the name: the register can read a name as absent over one that
            // does, with nothing dropped, and a page stopped for that would stop there every time it was asked for.
            return Ok(match Self::unless_gone(self.get_collection(&state.db, &state.name))? {
                None => Restored::Gone,
                Some(_) => Restored::Done(0),
            });
        }
        if stamp.hlc > versions.get(stamp.origin()) {
            warn!(
                db = %state.db,
                collection = %state.name,
                stamp = ?stamp,
                covered_to = ?versions.get(stamp.origin()),
                "a snapshot page changed a validator at a stamp its sender's own coverage \
                 does not name; ignored"
            );
            return Ok(Restored::Done(0));
        }
        self.witness(&stamp);
        let applied = self.set_validator_inner(
            &state.db,
            &state.name,
            state.validator.clone(),
            crate::validator::Validated::FromSnapshot(stamp),
            &|standing| self.definition_of_an_ended_life_on_a_page(standing, stamp),
        );
        match crate::sync::settle(applied)? {
            crate::sync::Ddl::Applied(_) => Ok(Restored::Done(0)),
            crate::sync::Ddl::Gone => Ok(Restored::Gone),
            crate::sync::Ddl::PurgePending(_) => Err(crate::StorageError::CollectionPurging {
                db: state.db.clone(),
                name: state.name.clone(),
                id: CollectionId::derive(&state.db, &state.name),
            }),
            crate::sync::Ddl::Refused(reason) => {
                warn!(
                    db = %state.db,
                    collection = %state.name,
                    reason = %reason,
                    "skipped a validator in a snapshot this node cannot apply"
                );
                Ok(Restored::Done(0))
            }
        }
    }

    /// The vector configuration a page describes, applied by the stamp it carries
    /// (ADR-226).
    ///
    /// A page whose `vector_changed` is `None` describes a collection whose vector
    /// state was never changed, and has nothing to apply. Otherwise it is applied
    /// when the sender's own coverage names the stamp (ADR-163; it comes off the
    /// wire) and it is **newer than the standing change** (judged where the change is
    /// made, under the writer). A configuration is set, a turned-off configuration is
    /// turned off, and the stamp is recorded either way. The clock observes the
    /// stamp, so a later local change cannot mint one below it. It is judged by its
    /// stamp against the floor, as the entries route judges a `ConfigureVectors`
    /// (ADR-236).
    fn restore_vector_state(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
        shadow_page_created: Option<Hlc>,
    ) -> Result<Restored> {
        if Self::unless_gone(self.get_collection(&state.db, &state.name))?.is_none() {
            // Dropped here since the definitions began: nothing to put it on.
            return Ok(Restored::Gone);
        }
        let Some(stamp) = state.vector_changed else {
            return Ok(Restored::Done(0));
        };
        if stamp.hlc > versions.get(stamp.origin()) {
            warn!(
                db = %state.db,
                collection = %state.name,
                stamp = ?stamp,
                covered_to = ?versions.get(stamp.origin()),
                "a snapshot page changed a vector configuration at a stamp its sender's own \
                 coverage does not name; ignored"
            );
            return Ok(Restored::Done(0));
        }
        // The clock observes a stamp the sender's coverage names whether or not it is
        // newer than ours: it is covered, so safe, and the judgement of which change
        // wins is made once, under the writer, in `configure_vectors_inner` and
        // `disable_vectors_inner` (last writer wins, on the stamp).
        self.witness(&stamp);
        // A hidden physical keeps no vector configuration, and a stage never has one (decision 12): the step is skipped for it WHATEVER the
        // state says, a configuration or a turn-off, as the entries route refuses a ConfigureVectors addressed to it. Skipped as a
        // refusal is, and the rest of the state (its indexes, its validator) goes on being applied. The one predicate of the local doors.
        if kimmy_core::Error::refuse_stage_name(&state.name).is_err() {
            return self
                .skipped_vector_step(
                    state,
                    "the state is a hidden physical, which keeps no vector configuration",
                )
                .map(Restored::Done);
        }
        let history = |standing: &CollectionMeta| self.definition_of_an_ended_life(standing, stamp);
        let history: &dyn Fn(&CollectionMeta) -> Result<bool> = &history;
        let by = crate::vectors::Configured::FromSnapshot { stamp, shadow_page_created };
        match &state.vector {
            Some(config) => self.settled_vector_step(
                state,
                self.configure_vectors_inner(&state.db, &state.name, config.clone(), by, history),
            ),
            // Never `drop_vectors`: the stored vectors are not this page's to
            // discard, as for an entry from elsewhere.
            None => self.settled_vector_step(
                state,
                self.disable_vectors_inner(&state.db, &state.name, false, by, history),
            ),
        }
    }

    /// The summary configuration a page describes, applied by the stamp it carries (ADR-290).
    fn restore_summary_state(
        &self,
        state: &CollectionState,
        versions: &VersionVector,
    ) -> Result<Restored> {
        if Self::unless_gone(self.get_collection(&state.db, &state.name))?.is_none() {
            return Ok(Restored::Gone);
        }
        let Some(stamp) = state.summary_changed else {
            return Ok(Restored::Done(0));
        };
        if stamp.hlc > versions.get(stamp.origin()) {
            warn!(
                db = %state.db,
                collection = %state.name,
                stamp = ?stamp,
                covered_to = ?versions.get(stamp.origin()),
                "a snapshot page changed a summary configuration at a stamp its sender's own \
                 coverage does not name; ignored"
            );
            return Ok(Restored::Done(0));
        }
        self.witness(&stamp);
        if kimmy_core::Error::refuse_stage_name(&state.name).is_err() {
            warn!(
                db = %state.db,
                collection = %state.name,
                "skipped a summary configuration in a snapshot for a hidden physical"
            );
            return Ok(Restored::Done(1));
        }
        let history = |standing: &CollectionMeta| self.definition_of_an_ended_life(standing, stamp);
        let history: &dyn Fn(&CollectionMeta) -> Result<bool> = &history;
        let by = crate::summaries::SummaryConfigured::FromSnapshot { stamp };
        let applied = match &state.summary {
            Some(config) => crate::sync::settle(self.configure_summaries_inner(
                &state.db,
                &state.name,
                config.clone(),
                by,
                history,
            ))?
            .map(|_| ()),
            None => crate::sync::settle(self.disable_summaries_inner(
                &state.db,
                &state.name,
                false,
                by,
                history,
            ))?
            .map(|_| ()),
        };
        match applied {
            crate::sync::Ddl::Applied(()) => Ok(Restored::Done(0)),
            crate::sync::Ddl::Gone => Ok(Restored::Gone),
            crate::sync::Ddl::PurgePending(_) => Err(crate::StorageError::CollectionPurging {
                db: state.db.clone(),
                name: state.name.clone(),
                id: CollectionId::derive(&state.db, &state.name),
            }),
            crate::sync::Ddl::Refused(reason) => {
                warn!(
                    db = %state.db,
                    collection = %state.name,
                    reason = %reason,
                    "skipped a summary configuration in a snapshot this node cannot apply; \
                     counted in kimmy_sync_ddl_refused_total"
                );
                Ok(Restored::Done(1))
            }
        }
    }

    /// `None` for a collection that is gone, the error otherwise. Not `settle`: a
    /// collection waiting on the drop purger is not gone, and a page reading it fails and
    /// retries rather than skipping what it cannot place (unreachable for a read today).
    pub(crate) fn unless_gone<T>(read: Result<T>) -> Result<Option<T>> {
        match read {
            Ok(value) => Ok(Some(value)),
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => {
                Ok(None)
            }
            Err(e) => Err(e),
        }
    }

    /// What a page's vector step came to, settled as the entries path settles the same
    /// change (ADR-227): a refusal is skipped, logged and counted, not raised.
    ///
    /// Raised, it failed the page, and a page that fails the same way every round is a
    /// member stuck catching up with the marker set, refusing requests, until its sender
    /// changes the configuration back or the store is wiped. Skipped, the page lands and
    /// grants its coverage; the one configuration this node cannot hold differs from its
    /// peers', which is what `kimmy_sync_ddl_refused_total` counts, as for an index the
    /// page carried that this node cannot build. A collection gone since the page's
    /// definitions began is a concurrent local drop: there is nowhere to put it, and the page stops.
    fn settled_vector_step<T>(
        &self,
        state: &CollectionState,
        applied: Result<T>,
    ) -> Result<Restored> {
        match crate::sync::settle(applied)? {
            crate::sync::Ddl::Applied(_) => Ok(Restored::Done(0)),
            crate::sync::Ddl::Gone => Ok(Restored::Gone),
            // Unreachable today: a configuration applied from a page creates no shadow (it
            // is its own collection on the page), so nothing in it waits on a purge. Were
            // that ever to change, the safe answer is to fail the page and retry it once
            // the purger has finished, as for a creation (`restore_collection`): skipped,
            // the page would grant its coverage with the definition never applied and no
            // entry left to bring it.
            crate::sync::Ddl::PurgePending(_) => Err(crate::StorageError::CollectionPurging {
                db: state.db.clone(),
                name: state.name.clone(),
                id: CollectionId::derive(&state.db, &state.name),
            }),
            crate::sync::Ddl::Refused(reason) => {
                self.skipped_vector_step(state, reason).map(Restored::Done)
            }
        }
    }

    /// A page's vector step that is skipped and counted, not raised: warned of, remembered for the definition digest, and `1` for
    /// `ddl_refused`. The one tail of every refusal of the step, so none of them can differ.
    fn skipped_vector_step(
        &self,
        state: &CollectionState,
        reason: impl std::fmt::Display,
    ) -> Result<usize> {
        warn!(
            db = %state.db,
            collection = %state.name,
            reason = %reason,
            "skipped a vector configuration in a snapshot this node cannot apply; the \
             configuration stands on its peers and the divergence is counted in \
             kimmy_sync_ddl_refused_total"
        );
        if let Some(stamp) = state.vector_changed {
            self.note_refused_vector(&state.db, &state.name, state.vector.as_ref(), stamp)?;
        }
        Ok(1)
    }

    /// The shadows of the vector configurations `page` restored or found
    /// standing, that neither this node nor the page holds.
    ///
    /// Two conditions decide: the configuration stands here, and this node
    /// holds no shadow. The other two — the page carried a configuration, and
    /// did not carry the shadow — are belt-and-braces: this runs after the
    /// page's definitions are restored. A configuration standing here that
    /// the page did not carry was made by an entry, which creates its shadow
    /// with it, or by an earlier page, which listed the shadow then; a shadow
    /// the page carried is held here unless its restore was refused, and
    /// pulled again it would be refused the same way. They keep the listing
    /// to what this page restored, and cost nothing.
    fn shadows_missing(&self, page: &SnapshotPage) -> Result<Vec<CollectionId>> {
        let mut missing = Vec::new();
        for state in &page.collections {
            let mut wanted = Vec::new();
            if state.vector.is_some() {
                wanted.push((true, kimmy_core::vector_meta::shadow_name(&state.name)));
            }
            if state.summary.is_some() {
                wanted.push((false, kimmy_core::summary_meta::shadow_name(&state.name)));
            }
            for (is_vector, shadow) in wanted {
                if page.collections.iter().any(|s| s.db == state.db && s.name == shadow) {
                    continue;
                }
                let configured = match self.get_collection(&state.db, &state.name) {
                    Ok(standing) => {
                        if is_vector {
                            standing.vector.is_some()
                        } else {
                            standing.summary.is_some()
                        }
                    }
                    Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                        ..
                    })) => false,
                    Err(e) => return Err(e),
                };
                if !configured {
                    continue;
                }
                match self.get_collection(&state.db, &shadow) {
                    Ok(_) => {}
                    Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                        ..
                    })) => {
                        missing.push(CollectionId::derive(&state.db, &shadow));
                    }
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(missing)
    }

    /// The shadows `page` carried that this node does not hold because the
    /// collection each serves is buried here since it was created.
    fn shadows_orphaned(&self, page: &SnapshotPage) -> Result<Vec<CollectionId>> {
        let mut orphaned = Vec::new();
        for state in &page.collections {
            if (self.parent_buried_since(&state.db, &state.name, state.created)?
                || self.is_a_shadow_of_a_swapped_name(&state.db, &state.name)?)
                && self.get_collection(&state.db, &state.name).is_err()
            {
                orphaned.push(CollectionId::derive(&state.db, &state.name));
            }
        }
        Ok(orphaned)
    }

    /// Whether `name` is a vector shadow whose parent is absent here under a
    /// tombstone at or after `created`: a shadow the parent's drop ended,
    /// though a node that never held the shadow buried none (ADR-178). A
    /// parent absent with no tombstone has not arrived yet: `false`.
    /// Answered cheaply here; `create_collection_in_txn` judges it again
    /// under the writer.
    fn parent_buried_since(&self, db: &str, name: &str, created: Hlc) -> Result<bool> {
        for base in kimmy_core::summary_meta::parent_chain(name) {
            match self.get_collection(db, base) {
                Ok(_) => continue,
                Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                    ..
                })) => {}
                Err(e) => return Err(e),
            }
            let parent_id = CollectionId::derive(db, base);
            if self.the_register_marks(parent_id)?
                || self.is_compacted_buried(db, base, parent_id)?
                || self.ended_at(parent_id)?.is_some_and(|buried| created <= buried.hlc)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether a peer asking from `from` can be served from the oplog.
    ///
    /// `false` means the history it needs has been collected, and serving it
    /// incrementally would hand it a silent gap.
    ///
    /// Compared against what retention has actually *removed*, not against the
    /// oldest retained entry: on a node that has never collected anything the
    /// oldest entry is just the first write ever made, and a peer asking from
    /// before it would be sent a full snapshot for no reason.
    pub fn can_serve_from_oplog(&self, from: Hlc) -> Result<bool> {
        Ok(self.serve_verdict_from(from)? == ServeVerdict::Serve)
    }

    /// [`Self::can_serve_from_oplog`], saying which kind of history is missing when
    /// it is not `Serve`: collected (retention), or held only as a snapshot's state.
    ///
    /// A request that names a threshold and nothing of what the peer holds (a
    /// `Repair::Replay`, or a requester older than ADR-097) asks for **every origin's
    /// entries from `from`**, so a hole whose top is above `from` at any origin
    /// holds some of what it asks for: refusing below the highest is conservative
    /// (its cost is a snapshot), and it is the same rule retention's coarse horizon
    /// applies to that request.
    pub fn serve_verdict_from(&self, from: Hlc) -> Result<ServeVerdict> {
        if from < self.oplog_collected_through()? {
            return Ok(ServeVerdict::Collected);
        }
        let highest = self.state_held()?.iter().map(|(_, hlc)| hlc).max();
        Ok(match highest {
            Some(highest) if from < highest => ServeVerdict::StateHeld,
            _ => ServeVerdict::Serve,
        })
    }

    /// Whether a peer that has processed `held` can be served from the oplog.
    ///
    /// The per-origin form of [`Self::can_serve_from_oplog`], for a peer that
    /// sent its vector rather than only the threshold it derived from it.
    /// `false` when, at any origin this node is ahead of the peer, retention
    /// has removed an entry the peer lacks — that is the silent gap. `true`
    /// otherwise, *even when the threshold is below the coarse horizon*:
    /// then every entry the peer lacks is still here to serve, and the gap
    /// between its threshold and the horizon is made of entries it holds.
    ///
    /// The case that needs this is an origin that wrote nothing for longer
    /// than retention and then wrote once. A peer that had everything asks
    /// from the previous write — collected long ago, along with everything
    /// around it — and the coarse horizon can only answer with a snapshot,
    /// for a gap that holds exactly one servable entry (ADR-097).
    pub fn can_serve_peer_holding(&self, held: &VersionVector) -> Result<bool> {
        Ok(self.serve_verdict(held)? == ServeVerdict::Serve)
    }

    /// [`Self::can_serve_peer_holding`], saying which kind of history the peer lacks
    /// when it cannot be served.
    ///
    /// **Two ways a window can be unservable**, and both are the same answer on the
    /// wire (`BeyondHorizon`): retention removed an entry the peer lacks
    /// (`collected`), or this node never held it, because a whole-database snapshot
    /// gave it the state and raised its servable vector over the entries (ADR-224,
    /// `state_held`). The second is the gap ADR-169's definition of the servable
    /// vector leaves if it is read as a promise: "this node can serve a contiguous
    /// window containing this". `Collected` is judged first, so a peer that lacks
    /// both is told what retention would have told it before.
    pub fn serve_verdict(&self, held: &VersionVector) -> Result<ServeVerdict> {
        let txn = self.db().begin_read()?;
        Self::serve_verdict_in(&txn, held)
    }

    /// [`Self::serve_verdict`] in a read transaction the caller holds, so that a
    /// reader which also reads rows and keys reads this beside them (B3).
    ///
    /// Compares against the member's figure ([`Self::figure_vector_in`], ADR-282)
    /// rather than raw `OPLOG_VERSIONS`: member-local observations above the figure
    /// are never shipped to peers and are excluded from snapshot grants, so
    /// collecting one must not answer `Collected` against a peer already at the
    /// figure.
    pub(crate) fn serve_verdict_in(
        txn: &redb::ReadTransaction,
        held: &VersionVector,
    ) -> Result<ServeVerdict> {
        let mine = Self::figure_vector_in(txn)?;
        let collected = Self::oplog_collected_figure_in(txn)?;
        if crate::sync::lacks_collected(held, &mine, &collected) {
            return Ok(ServeVerdict::Collected);
        }
        let state_held = Self::state_held_in(txn)?;
        if !crate::sync::lacks_collected(held, &mine, &state_held) {
            return Ok(ServeVerdict::Serve);
        }
        let in_place = Self::state_in_place_in(txn, &state_held)?;
        let mut history = state_held.clone();
        for (origin, row) in &in_place {
            history.insert(*origin, row.before);
        }
        if crate::sync::lacks_collected(held, &mine, &history) {
            return Ok(ServeVerdict::StateHeld);
        }
        let lacks = |origin: &kimmy_core::Origin| {
            held.get(*origin) < mine.get(*origin).min(state_held.get(*origin))
        };
        let since = in_place.iter().filter(|(origin, _)| lacks(origin)).map(|(_, row)| row.since);
        Ok(match since.min() {
            Some(since) => ServeVerdict::InPlaceOfEntries { since },
            None => ServeVerdict::StateHeld,
        })
    }
}

/// Whether a node can serve a peer an incremental window, and if not, why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServeVerdict {
    /// Every entry the peer lacks is here to serve.
    Serve,
    /// Retention removed an entry the peer lacks.
    Collected,
    /// An entry the peer lacks was never here: a whole-database snapshot gave this
    /// node the state it describes and raised its servable vector over it
    /// (ADR-224).
    StateHeld,
    /// As [`Self::StateHeld`], but this node took that state only because an entry that no frame holds kept the entries from
    /// it (ADR-311), and retention would still have them. The peer needs a snapshot, and is not behind history. `since` is
    /// the oldest write that it can lack.
    InPlaceOfEntries { since: Hlc },
}

impl ServeVerdict {
    /// Whether this node lacks the entries because it took their state, and not because retention has removed them.
    pub fn is_state_held(self) -> bool {
        matches!(self, Self::StateHeld | Self::InPlaceOfEntries { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use kimmy_core::Epoch;

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    fn field(path: &str) -> crate::meta::IndexField {
        crate::meta::IndexField { path: path.into(), descending: false }
    }

    /// Transfer a snapshot from `from` into `into` under `progress`, page by
    /// page, exactly as the transport does across its rounds.
    fn transfer_under(into: &Engine, from: &Engine, progress: &mut SnapshotProgress) -> usize {
        let mut applied = 0;
        let mut waited = false;
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            // 12 = 4 x 3, the most measured
            let outcome = crate::test_pull::counted(
                &mut pages_applied,
                12,
                into.apply_snapshot_page(from.node_id(), progress, &page).unwrap(),
            );
            assert!(
                outcome.clock_refused.is_none(),
                "a page refused until due by the clock bound never completes: {outcome:?}"
            );
            // A page that waits on a purge moved nothing. Between rounds the
            // receiver's drop purger runs, so a transfer finishes it here,
            // once; a page that waits again after that would never advance,
            // and says so rather than looping.
            if outcome.purge_pending.is_some() {
                assert!(!waited, "a page waited on a purge the purger had finished: {outcome:?}");
                waited = true;
                into.finish_purges_now().unwrap();
                continue;
            }
            waited = false;
            applied += outcome.applied;
        }
        applied
    }

    /// A peer id for a fixture that hand-builds a page and has no sender
    /// engine to take one from. The peer is only a key to
    /// `apply_snapshot_page` -- it is stored and never interpreted -- so any
    /// stable value does, and a named one says that rather than leaving a
    /// reader to wonder whose node it is.
    fn no_sender() -> NodeId {
        NodeId::from_bytes([7; 16])
    }

    /// Transfer a full snapshot from `from` into `into`.
    fn transfer(into: &Engine, from: &Engine) -> usize {
        transfer_under(into, from, &mut SnapshotProgress::whole_database())
    }

    /// A `(db, name)` whose derived id has the top bit set — the half of the
    /// id space BSON cannot carry as an unsigned integer.
    fn high_bit_collection(db: &str) -> String {
        (0u32..)
            .map(|i| format!("orders-{i}"))
            .find(|name| CollectionId::derive(db, name).0 > i64::MAX as u64)
            .unwrap()
    }

    #[test]
    fn a_snapshot_page_naming_a_high_bit_collection_survives_bson() {
        // The in-process transfer above never serialises, which is how a page
        // that BSON refused to encode passed every test here while every real
        // snapshot on a cluster failed with "cannot fit into BSON".
        let (a, _da) = engine();
        let name = high_bit_collection("shop");
        let ca = a.create_collection("shop", &name).unwrap();
        assert!(ca.id.0 > i64::MAX as u64, "the fixture must sit in the unencodable half");
        for i in 0..(SNAPSHOT_PAGE + 1) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        let page = a.snapshot_page(None, None).unwrap();
        assert!(page.next.is_some(), "the cursor must be exercised too");
        let bytes = bson::serialize_to_vec(&page).expect("a page must always encode");
        let back: SnapshotPage = bson::deserialize_from_slice(&bytes).unwrap();
        assert_eq!(back, page, "and round-trip exactly, cursor included");

        let (b, _db) = engine();
        assert_eq!(transfer(&b, &a), SNAPSHOT_PAGE + 1);
        let cb = b.get_collection("shop", &name).unwrap();
        assert_eq!(cb.id, ca.id);
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap() as usize, SNAPSHOT_PAGE + 1);
    }

    #[test]
    fn a_snapshot_restoring_a_collection_a_pull_creates_meanwhile_restores_into_it() {
        // `restore_collection` checks the name outside the writer, so a pull
        // applying the collection's creation can land between the check and
        // the create. The restore used to fail the page on `CollectionExists`.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = std::sync::Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("item")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        for i in 0..10i64 {
            a.insert(&ca, doc! { "_id": i, "item": format!("item-{i}") }).unwrap();
        }
        let theirs = a.version_vector().unwrap();
        let window = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        let page = a.snapshot_page(None, None).unwrap();

        let pulling = std::sync::Arc::clone(&b);
        let (restored, pulled) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::Restore,
            move || {
                pulling.apply_peer_batch(
                    &theirs,
                    &window.entries,
                    window.scanned_to,
                    window.exhausted,
                )
            },
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );
        pulled.expect("the pull creates the collection");
        restored.expect("the restore finds it and restores into it, not fails the page");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 10);
        assert!(cb.indexes.iter().any(|i| i.name == "item_1"), "{cb:?}");
        crate::sync::race_hooks::assert_absorbed(crate::sync::race_hooks::Race::Restore);
    }

    #[test]
    fn a_snapshot_page_does_not_restore_a_collection_dropped_while_it_applied() {
        // The page names the collection's life before a drop. The restore's
        // tombstone check is made before the writer, and a pull applying the
        // creation and the drop can land in between; the restore then
        // recreated the dropped life.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = std::sync::Arc::new(b);
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1 }).unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let window = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();

        let pulling = std::sync::Arc::clone(&b);
        let (restored, pulled) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::Restore,
            move || {
                pulling.apply_peer_batch(
                    &theirs,
                    &window.entries,
                    window.scanned_to,
                    window.exhausted,
                )
            },
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );
        pulled.expect("the pull creates and drops the collection");
        restored.expect("the page applies");
        assert!(b.get_collection("shop", "orders").is_err(), "the drop stands");
        crate::sync::race_hooks::assert_absorbed(crate::sync::race_hooks::Race::Restore);
    }

    /// A member behind on a drop and a recreation (`stale`), still holding
    /// the first life with an index only it had, and a member (`current`)
    /// holding the second life without it.
    fn a_stale_and_a_current_member()
    -> (Engine, Engine, tempfile::TempDir, tempfile::TempDir, Engine, tempfile::TempDir) {
        let (a, da) = engine();
        let (stale, ds) = engine();
        let (current, dc) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("life1_only".into()))
            .unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        transfer(&stale, &a);
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let window = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        current
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
        (stale, current, ds, dc, a, da)
    }

    fn index_names(engine: &Engine) -> Vec<String> {
        engine
            .get_collection("shop", "orders")
            .unwrap()
            .indexes
            .into_iter()
            .map(|i| i.name)
            .collect()
    }

    #[test]
    fn a_stale_page_does_not_give_the_standing_life_the_dropped_lifes_index() {
        // A page from a member behind on the drop names the first life. The
        // restore found the name taken and restored that life's index into
        // the second: the member kept an index none of its peers held, and
        // nothing converged it away.
        let (stale, current, _ds, _dc, a, _da) = a_stale_and_a_current_member();
        // The page's index made one this node refuses, so a definition of the
        // dropped life that reached the restore at all is counted: the page
        // check is what keeps it from being judged, not only from landing.
        let mut progress = SnapshotProgress::whole_database();
        let mut refused = 0;
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let mut page =
                stale.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            for state in &mut page.collections {
                for index in &mut state.indexes {
                    index.enforcement = kimmy_core::Enforcement::Coordinated;
                }
            }
            refused += crate::test_pull::counted(
                &mut pages_applied,
                8,
                current.apply_snapshot_page(stale.node_id(), &mut progress, &page).unwrap(),
            )
            .ddl_refused;
        }
        assert_eq!(refused, 0, "a dropped life's definition is neither restored nor refused");
        assert!(index_names(&current).is_empty(), "{:?}", index_names(&current));
        assert!(index_names(&a).is_empty());
        let held = current.get_collection("shop", "orders").unwrap();
        assert!(held.vector.is_none(), "nor its vector configuration: {:?}", held.vector);
    }

    #[test]
    fn a_page_judged_current_before_a_drop_and_recreation_land_restores_no_definition() {
        // The page's life judged current against the definition standing
        // then, and a drop and recreation landing before its indexes are
        // restored: each index is judged again under the writer.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = std::sync::Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let created = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        // The member holds the first life, not yet its index.
        b.apply_peer_batch(&theirs, &created.entries, created.scanned_to, created.exhausted)
            .unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("life1_only".into()))
            .unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let window = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        let n = window.entries.len();
        let after = crate::watch::OplogWindow {
            entries: window.entries[n - 2..].to_vec(),
            scanned_to: window.scanned_to,
            exhausted: window.exhausted,
            passed_through: None,
        };
        assert_eq!(
            after.entries.iter().map(|e| e.kind).collect::<Vec<_>>(),
            [OpKind::DropCollection, OpKind::CreateCollection]
        );

        let recreating = std::sync::Arc::clone(&b);
        let (restored, recreated) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::RestoreDefinitions,
            move || {
                recreating.apply_peer_batch(
                    &theirs,
                    &after.entries,
                    after.scanned_to,
                    after.exhausted,
                )
            },
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );
        recreated.expect("the drop and the recreation apply");
        restored.expect("the page applies");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created);
        assert!(held.index("life1_only").is_none(), "{:?}", held.indexes);
        crate::sync::race_hooks::assert_absorbed(crate::sync::race_hooks::Race::IndexHistory);
    }

    #[test]
    fn a_page_judged_current_before_a_drop_and_recreation_land_restores_no_vectors() {
        // As for indexes: the page's vector configuration is judged again,
        // under the writer, against the life that stands.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = std::sync::Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let created = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        b.apply_peer_batch(&theirs, &created.entries, created.scanned_to, created.exhausted)
            .unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        // The parent's page alone: the shadow is its own collection.
        page.collections.retain(|state| state.name == "orders");
        let orders = a.get_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let second = a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let window = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        let after = crate::watch::OplogWindow {
            entries: window
                .entries
                .iter()
                .filter(|e| {
                    e.collection == orders.id
                        && matches!(e.kind, OpKind::DropCollection | OpKind::CreateCollection)
                        && e.stamp.hlc > orders.created
                })
                .cloned()
                .collect(),
            scanned_to: window.scanned_to,
            exhausted: window.exhausted,
            passed_through: None,
        };
        assert_eq!(
            after.entries.iter().map(|e| e.kind).collect::<Vec<_>>(),
            [OpKind::DropCollection, OpKind::CreateCollection]
        );

        let recreating = std::sync::Arc::clone(&b);
        let (restored, recreated) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::RestoreDefinitions,
            move || {
                recreating.apply_peer_batch(
                    &theirs,
                    &after.entries,
                    after.scanned_to,
                    after.exhausted,
                )
            },
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );
        recreated.expect("the drop and the recreation apply");
        let restored = restored.expect("the page applies");
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, second.created);
        assert!(held.vector.is_none(), "{:?}", held.vector);
        assert!(b.vector_collection("shop", "orders").unwrap().is_none(), "and no shadow");
        // The page carried a configuration and this node holds no shadow, but
        // the configuration did not stand: nothing to pull (ADR-178).
        assert_eq!(restored.shadows_missing, [], "nor one to pull");
        crate::sync::race_hooks::assert_absorbed(crate::sync::race_hooks::Race::VectorHistory);
    }

    /// And by the drop's tombstone, not by the floor alone (ADR-236): a tombstone at or
    /// above the page's configuration that lands after the page was judged, as a drop's
    /// first commit leaves it before its sweep takes the floor, makes the configuration
    /// history when it is applied.
    #[test]
    fn a_tombstone_that_lands_before_a_pages_vector_configuration_applies_makes_it_history() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let b = std::sync::Arc::new(b);
        a.create_collection("shop", "orders").unwrap();
        let theirs = a.version_vector().unwrap();
        let created = a.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        b.apply_peer_batch(&theirs, &created.entries, created.scanned_to, created.exhausted)
            .unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        page.collections.retain(|state| state.name == "orders");
        let changed = page.collections[0].vector_changed.expect("premise: a dated page");
        let orders = CollectionId::derive("shop", "orders");
        let above = Stamp::new(
            Hlc::new(changed.hlc.wall_ms + 1, 0),
            kimmy_core::NodeId::from_bytes([7; 16]),
            Epoch::ZERO,
        );
        let landing = std::sync::Arc::clone(&b);
        let (restored, ()) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::RestoreDefinitions,
            move || landing.record_collection_drop(orders, above).unwrap(),
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );
        restored.expect("the page applies");
        let held = b.get_collection("shop", "orders").unwrap();
        assert!(held.vector.is_none(), "a configuration of an ended life: {:?}", held.vector);
    }

    #[test]
    fn a_pages_vector_configuration_makes_no_shadow_the_shadow_has_its_own_page() {
        // A page's configuration used to mint the shadow here, at this
        // member's clock, logged: a second creation of a shadow the origin
        // had already created, with its own `created` (ADR-178).
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors(
            "shop",
            "orders",
            VectorConfig {
                fields: vec!["text".into()],
                provider: kimmy_core::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
        let shadow_name = kimmy_core::vector_meta::shadow_name("orders");
        let origin = a.get_collection("shop", &shadow_name).unwrap();
        let whole = a.snapshot_page(None, None).unwrap();
        let (mut parent, mut shadow) = (whole.clone(), whole);
        parent.collections.retain(|state| state.name == "orders");
        shadow.collections.retain(|state| state.name == shadow_name);

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &parent)
            .unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some());
        assert!(
            matches!(
                b.get_collection("shop", &shadow_name),
                Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. }))
            ),
            "no shadow from it"
        );
        let logged =
            b.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap().entries;
        assert!(
            logged.iter().all(|e| e.collection != origin.id),
            "nor a logged creation of one: {logged:?}"
        );

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &shadow)
            .unwrap();
        let held = b.get_collection("shop", &shadow_name).unwrap();
        assert_eq!(held.created, origin.created, "the shadow's page restores it at its stamp");
    }

    fn byo() -> VectorConfig {
        VectorConfig {
            fields: vec!["text".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    /// The scoped snapshot of a collection, page by page, with the shadows
    /// its pages named missing and orphaned.
    fn scoped(
        into: &Engine,
        from: &Engine,
        id: CollectionId,
    ) -> (Vec<CollectionId>, Vec<CollectionId>) {
        let (mut missing, mut orphaned) = (Vec::new(), Vec::new());
        let mut progress = SnapshotProgress::of_collection(id);
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            let applied = crate::test_pull::counted(
                &mut pages_applied,
                8,
                into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
            );
            missing.extend(applied.shadows_missing);
            orphaned.extend(applied.shadows_orphaned);
        }
        (missing, orphaned)
    }

    /// ADR-178's repair made the ADR-138 orphan reachable. B takes the
    /// parent's scoped snapshot from A, which names the shadow; X drops the
    /// parent. Returned with B holding the parent and no shadow, and with X's
    /// drop, which buries no shadow on a node that holds none, still to reach
    /// it; A is behind on the drop and still serves the shadow.
    #[allow(clippy::type_complexity)]
    fn a_shadow_pull_behind_its_parents_drop() -> (
        [(Engine, tempfile::TempDir); 3],
        CollectionMeta,
        (VersionVector, crate::watch::OplogWindow),
    ) {
        let (a, x, b) = (engine(), engine(), engine());
        let orders = a.0.create_collection("shop", "orders").unwrap();
        a.0.configure_vectors("shop", "orders", byo()).unwrap();
        a.0.insert(&orders, doc! { "_id": 1, "text": "hello" }).unwrap();
        let shadow = a.0.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"));
        let shadow = shadow.unwrap();

        let theirs = a.0.version_vector().unwrap();
        let window = a.0.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        x.0.apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
        x.0.drop_collection("shop", "orders").unwrap();

        assert_eq!(scoped(&b.0, &a.0, orders.id), (vec![shadow.id], vec![]), "the parent names it");

        // X's own entries only: A's would bring the configuration, whose
        // replay makes the shadow here.
        let theirs = x.0.version_vector().unwrap();
        let mut window =
            x.0.entries_for_peer(Hlc::ZERO, 1_024, crate::WalkScope::Background).unwrap();
        window.entries.retain(|e| e.stamp.node == x.0.node_id());
        assert!(window.entries.iter().any(|e| e.kind == OpKind::DropCollection));
        ([a, x, b], shadow, (theirs, window))
    }

    fn holds_no_shadow_and_nothing_else(b: &Engine, shadow: &CollectionMeta) {
        assert!(
            matches!(
                b.get_collection("shop", &shadow.name),
                Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. }))
            ),
            "no shadow restored"
        );
        assert!(b.all_collection_ids().unwrap().is_empty(), "nothing, as on A's peers");
    }

    #[test]
    fn a_shadows_page_restores_nothing_under_a_parent_buried_after_the_shadow() {
        let ([(a, _da), _x, (b, _db)], shadow, (theirs, drop)) =
            a_shadow_pull_behind_its_parents_drop();
        b.apply_peer_batch(&theirs, &drop.entries, drop.scanned_to, drop.exhausted).unwrap();
        let buried = b.collection_dropped_at(CollectionId::derive("shop", "orders")).unwrap();
        let buried = buried.expect("the parent is buried");
        assert!(shadow.created < buried.hlc, "the fixture must bury the parent after the shadow");

        assert_eq!(scoped(&b, &a, shadow.id), (vec![], vec![shadow.id]), "named orphaned");
        holds_no_shadow_and_nothing_else(&b, &shadow);
    }

    #[test]
    fn a_shadows_page_restores_nothing_under_a_parent_buried_while_it_applied() {
        // The parent's tombstone is checked before the writer; the drop can
        // land in between, and is judged again under it.
        let ([(a, _da), _x, (b, _db)], shadow, (theirs, drop)) =
            a_shadow_pull_behind_its_parents_drop();
        let b = std::sync::Arc::new(b);
        let page = a.snapshot_page(None, Some(shadow.id)).unwrap();
        let pulling = std::sync::Arc::clone(&b);
        let (restored, pulled) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::Restore,
            move || {
                pulling.apply_peer_batch(&theirs, &drop.entries, drop.scanned_to, drop.exhausted)
            },
            || {
                b.apply_snapshot_page(
                    a.node_id(),
                    &mut SnapshotProgress::of_collection(shadow.id),
                    &page,
                )
            },
        );
        pulled.expect("the drop applies");
        assert_eq!(restored.expect("the page applies").shadows_orphaned, [shadow.id]);
        holds_no_shadow_and_nothing_else(&b, &shadow);
        crate::sync::race_hooks::assert_absorbed(crate::sync::race_hooks::Race::Restore);
    }

    #[test]
    fn a_scoped_snapshot_names_no_shadow_this_node_already_holds() {
        // Listed regardless, every scoped repair of a configured collection
        // pulled its whole shadow again, vectors and all.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", byo()).unwrap();
        a.insert(&orders, doc! { "_id": 1, "text": "hello" }).unwrap();
        let shadow = a.get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"));
        let shadow = shadow.unwrap();
        assert_eq!(scoped(&b, &a, orders.id), (vec![shadow.id], vec![]));
        assert_eq!(scoped(&b, &a, shadow.id), (vec![], vec![]));

        assert_eq!(scoped(&b, &a, orders.id), (vec![], vec![]), "held, so not pulled again");
    }

    #[test]
    fn a_snapshot_carries_collections_indexes_and_documents() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("item")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        for i in 0..10i64 {
            a.insert(&ca, doc! { "_id": i, "item": format!("item-{i}") }).unwrap();
        }

        transfer(&b, &a);

        let cb = b.get_collection("shop", "orders").expect("the collection must arrive");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 10);
        let index = cb.indexes.iter().find(|i| i.name == "item_1").expect("the index must arrive");
        assert!(index.unique);
    }

    #[test]
    fn a_snapshot_index_over_a_document_this_node_cannot_key_builds_and_files_it_unkeyed() {
        // The route served to exactly the peer most likely to hold divergent
        // documents. B wrote a two-array document while away; A's snapshot
        // carries a compound index over those two fields. ADR-123 refused
        // the definition here and counted it; under ADR-139 it builds, B's
        // document is filed unkeyed under it, and every document restores.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("tags"), field("cats")], false, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1", "tags": ["x"] }).unwrap();
        a.insert(&ca, doc! { "_id": "a-2", "cats": ["p"] }).unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "both", "tags": ["x", "y"], "cats": ["p", "q"] }).unwrap();

        let page = a.snapshot_page(None, None).unwrap();
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .expect("the page applies");
        assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");
        assert_eq!(outcome.applied, 2, "the documents restore: {outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.index("tags_1_cats_1").expect("the definition builds here too");
        assert_eq!(b.unkeyed_count(&cb, index.id).unwrap(), 1, "B's own document, filed unkeyed");
        let reported: Vec<_> = b
            .read_oplog_from(kimmy_core::Hlc::ZERO, 1_000, crate::WalkScope::Request)
            .unwrap()
            .into_iter()
            .filter(|e| e.kind == kimmy_core::OpKind::UnkeyedDocument)
            .map(|e| {
                bson::deserialize_from_slice::<kimmy_core::UnkeyedDocumentDetail>(&e.body.unwrap())
                    .unwrap()
            })
            .collect();
        assert_eq!(reported.len(), 1, "and reported once, on B: {reported:?}");
        assert_eq!(reported[0].id, DocId::String("both".into()));
        assert_eq!(reported[0].index, "tags_1_cats_1");
        for id in ["a-1", "a-2", "both"] {
            assert!(b.get(&cb, &DocId::String(id.into())).unwrap().is_some(), "{id}");
        }
    }

    #[test]
    fn a_snapshot_partial_index_decides_the_decimals_at_its_filtered_path() {
        // The other way partial-index membership reaches a member: not a local
        // write and not a replicated entry, but a page. It rides on the
        // backfill in `create_index_inner` and on `apply_remote`, and nothing
        // in-tree named it, so a restore that filed these documents wrongly
        // would have looked the same. Through schema 4 the decimals below
        // were held in ADR-185's undecidable run; since ADR-238 the filter
        // decides each by its value, on this route as on the others.
        //
        // B holds documents of its own with decimals at the filtered path, so
        // the receiver's own documents and the page's both have to be decided,
        // which a build that only walked the page would miss.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        let dec = |s: &str| bson::Bson::Decimal128(s.parse().unwrap());
        a.insert(&ca, doc! { "_id": "a-dec", "note": "n", "k": dec("1") }).unwrap();
        a.insert(&ca, doc! { "_id": "a-dec-in", "note": "n", "k": dec("5.5") }).unwrap();
        a.insert(&ca, doc! { "_id": "a-in", "note": "n", "k": 9 }).unwrap();
        a.insert(&ca, doc! { "_id": "a-out", "note": "n", "k": 1 }).unwrap();
        a.create_index_with(
            "shop",
            "orders",
            vec![field("note")],
            false,
            Default::default(),
            Some("by_note".into()),
            None,
            Some(doc! { "k": { "$gt": 5 } }),
        )
        .unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "b-dec", "note": "n", "k": dec("2") }).unwrap();
        b.insert(&cb, doc! { "_id": "b-dec-in", "note": "n", "k": dec("5E+1") }).unwrap();

        let page = a.snapshot_page(None, None).unwrap();
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .expect("the page applies");
        assert_eq!(outcome.ddl_refused, 0, "{outcome:?}");

        let cb = b.get_collection("shop", "orders").unwrap();
        let index = cb.index("by_note").expect("the definition builds here too").clone();
        assert_eq!(b.unkeyed_count(&cb, index.id).unwrap(), 0, "nothing is unkeyed");
        // Which documents, not only how many: the ones the filter selects are
        // keyed, a decimal among them on each side, and the ones it decides
        // against are absent, a decimal among them on each side.
        let candidates: std::collections::BTreeSet<Vec<u8>> =
            b.index_candidates(&cb, index.id, &[], &[0xFF]).unwrap().into_iter().collect();
        let key = |id: &str| crate::index::doc_key_for(&DocId::String(id.into())).unwrap();
        let held: std::collections::BTreeSet<Vec<u8>> =
            ["a-in", "a-dec-in", "b-dec-in"].map(key).into_iter().collect();
        assert_eq!(candidates, held, "exactly what the filter selects, on both sides of the page");
    }

    #[test]
    fn a_snapshot_index_this_node_cannot_apply_is_skipped_and_the_documents_restore() {
        // The refusal class ADR-123 keeps, reached through the snapshot
        // route: a definition this build cannot apply — a TTL over two
        // fields, which no member can mint but a page written by another
        // build could carry — is warned, counted, and skipped, and the
        // page's documents still restore.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("tags"), field("cats")], false, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1", "tags": ["x"] }).unwrap();
        b.create_collection("shop", "orders").unwrap();

        let mut page = a.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            for index in &mut state.indexes {
                index.expire_after_secs = Some(60);
            }
        }
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .expect("a refused index must not fail the page");
        assert_eq!(outcome.ddl_refused, 1, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "the documents restore: {outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(cb.index("tags_1_cats_1").is_none(), "a definition this build cannot apply");
        assert!(b.get(&cb, &DocId::String("a-1".into())).unwrap().is_some());
    }

    #[test]
    fn a_snapshot_index_refused_for_its_operator_is_skipped_and_the_documents_restore() {
        // The same class as the test above, through the variant that used to
        // escape it. `PartialFilter::parse` refuses an unknown operator with
        // `UnsupportedOperator`, not `Unsupported`, and `settle` carried a list
        // of three variants that did not name it -- so the `?` on
        // `settle(created)` in `restore_collection` propagated, the whole page
        // failed, and the member could not catch up from that peer at all.
        //
        // The page is doctored rather than created, because no door of this
        // build stores such a filter: it is what a page from a build whose
        // parser accepted the operator would carry.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("size")], false, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1", "size": 10 }).unwrap();
        b.create_collection("shop", "orders").unwrap();

        let filter = doc! {"size": {"$sameShapeAs": 5}};
        assert!(
            matches!(
                kimmy_core::PartialFilter::parse(&filter),
                Err(kimmy_core::Error::UnsupportedOperator { .. })
            ),
            "premise: refused for its operator, not as an invalid query"
        );
        let mut page = a.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            for index in &mut state.indexes {
                index.partial_filter = Some(filter.clone());
            }
        }
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .expect("a refused index must not fail the page");

        assert_eq!(outcome.ddl_refused, 1, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "the documents restore: {outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(cb.index("size_1").is_none(), "a definition this build cannot apply");
        assert!(b.get(&cb, &DocId::String("a-1".into())).unwrap().is_some());
    }

    #[test]
    fn a_snapshot_index_holding_a_regex_value_is_skipped_and_the_documents_restore() {
        // A bare regular expression as a field's value is a pattern in a filter
        // (ADR-267), and the partial-filter language has no patterns, so this build
        // refuses a definition that holds one -- `InvalidQuery`, a request
        // refusal that `settle` skips and counts. No released build stores one (the
        // boundary did not read `$regularExpression` before), so the page is
        // doctored.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("size")], false, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a-1", "size": 10 }).unwrap();
        b.create_collection("shop", "orders").unwrap();

        let filter = doc! {"size": bson::Bson::RegularExpression(bson::Regex {
            pattern: "^a".try_into().unwrap(),
            options: "".try_into().unwrap(),
        })};
        assert!(
            matches!(
                kimmy_core::PartialFilter::parse(&filter),
                Err(kimmy_core::Error::InvalidQuery(_))
            ),
            "premise: refused as an invalid query: {:?}",
            kimmy_core::PartialFilter::parse(&filter)
        );
        let mut page = a.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            for index in &mut state.indexes {
                index.partial_filter = Some(filter.clone());
            }
        }
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .expect("a refused index must not fail the page");

        assert_eq!(outcome.ddl_refused, 1, "{outcome:?}");
        assert_eq!(outcome.applied, 1, "the documents restore: {outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(cb.index("size_1").is_none(), "a definition this build refuses");
        assert!(b.get(&cb, &DocId::String("a-1".into())).unwrap().is_some());
    }

    /// Rewrite an index's creation stamp in place, so a test can put the
    /// receiver's definition in a known order against the snapshot's without
    /// racing the wall clock.
    fn restamp_index(engine: &Engine, db: &str, collection: &str, name: &str, created: Stamp) {
        let mut meta = engine.get_collection(db, collection).unwrap();
        meta.indexes.iter_mut().find(|i| i.name == name).expect("the index is here").created =
            Some(created);
        let db = engine.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(crate::tables::COLLECTIONS)
            .unwrap()
            .insert((meta.db.as_str(), collection), serde_json::to_vec(&meta).unwrap().as_slice())
            .unwrap();
        txn.commit().unwrap();
    }

    /// The grant clears what a pull staged by key, and reads no body: the staging can hold every version of a large late load, and the
    /// clear runs in the grant's transaction. Rows of this pull and of another are staged, with bodies; the clear removes this pull's
    /// alone, more keys than it holds at a time, and the count of bodies read stays where it was.
    #[test]
    fn clearing_a_pulls_staging_reads_no_body_of_it_and_leaves_another_pulls() {
        let (e, _d) = engine();
        let (this, other) = (NodeId::from_bytes([1; 16]), NodeId::from_bytes([2; 16]));
        let scope = None;
        let rows = 2 * CLEAR_CARRY_STAGE_KEYS + 5;
        let db = e.db();
        let txn = db.begin_write().unwrap();
        let txn = crate::capture::Unlogged::new(txn);
        {
            let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE).unwrap();
            let body = vec![7u8; 64];
            for peer in [this, other] {
                let prefix = carry_stage_prefix(peer, scope);
                for i in 0..rows {
                    let tag = if i % 2 == 0 { CARRY_OUT_RETAINED } else { CARRY_OUT_KEPT_ENTRY };
                    let key = carry_stage_key(&prefix, tag, &(i as u64).to_be_bytes());
                    table.insert(key.as_slice(), body.as_slice()).unwrap();
                }
            }
        }
        let read_before = CARRY_STAGE_BODIES_READ.with(std::cell::Cell::get);
        assert!(clear_carry_stage(&txn, this, scope).unwrap(), "it had rows to clear");
        assert_eq!(
            CARRY_STAGE_BODIES_READ.with(std::cell::Cell::get),
            read_before,
            "CLAIM: the clear read no staged body"
        );
        assert!(!clear_carry_stage(&txn, this, scope).unwrap(), "nothing is left to clear");
        let left = {
            let table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE).unwrap();
            redb::ReadableTableMetadata::len(&table).unwrap()
        };
        assert_eq!(left, rows as u64, "CLAIM: the other pull's staging is untouched");
        assert_eq!(
            take_carry_stage(&txn, other, scope).unwrap().len(),
            rows,
            "the other pull's rows are all there, with their bodies"
        );
        txn.commit().unwrap();
    }

    /// The first page of a pull restages only when the staging is not already what its news is, and "what its news is" is the keys and
    /// the bodies: an earlier pull from the same sender and scope that left the same keys with other bodies is not the page's news, or
    /// the page's carry would be lost. A staging that is exactly the rows is, and so is none of it for no rows; a row more or fewer,
    /// or one body different, is not.
    #[test]
    fn a_staging_with_the_same_keys_and_other_bodies_is_not_the_news_of_a_page() {
        let (e, _d) = engine();
        let (this, other) = (NodeId::from_bytes([1; 16]), NodeId::from_bytes([2; 16]));
        let scope = None;
        let prefix = carry_stage_prefix(this, scope);
        let held =
            |bodies: &[(u8, &[u8], &[u8])]| -> std::collections::BTreeMap<(u8, Vec<u8>), Vec<u8>> {
                bodies
                    .iter()
                    .map(|(tag, key, body)| ((*tag, key.to_vec()), body.to_vec()))
                    .collect()
            };
        let db = e.db();
        let txn = db.begin_write().unwrap();
        let txn = crate::capture::Unlogged::new(txn);
        {
            let mut table = txn.open_table(tables::SNAPSHOT_CARRY_STAGE).unwrap();
            for (tag, key, body) in [
                (CARRY_OUT_RETAINED, b"a".as_slice(), b"one".as_slice()),
                (CARRY_OUT_KEPT_ENTRY, b"b".as_slice(), b"two".as_slice()),
            ] {
                table.insert(carry_stage_key(&prefix, tag, key).as_slice(), body).unwrap();
            }
            // another pull's staging is no part of this one's
            let theirs = carry_stage_prefix(other, scope);
            table
                .insert(
                    carry_stage_key(&theirs, CARRY_OUT_RETAINED, b"z").as_slice(),
                    b"nine".as_slice(),
                )
                .unwrap();
        }
        let same =
            held(&[(CARRY_OUT_RETAINED, b"a", b"one"), (CARRY_OUT_KEPT_ENTRY, b"b", b"two")]);
        assert!(carry_stage_is(&txn, &prefix, &same).unwrap(), "the staging as it is");
        let other_body =
            held(&[(CARRY_OUT_RETAINED, b"a", b"one"), (CARRY_OUT_KEPT_ENTRY, b"b", b"other")]);
        assert!(
            !carry_stage_is(&txn, &prefix, &other_body).unwrap(),
            "CLAIM: the same keys with one body changed is not the staging"
        );
        let fewer = held(&[(CARRY_OUT_RETAINED, b"a", b"one")]);
        assert!(!carry_stage_is(&txn, &prefix, &fewer).unwrap(), "a row the news does not name");
        let more = held(&[
            (CARRY_OUT_RETAINED, b"a", b"one"),
            (CARRY_OUT_KEPT_ENTRY, b"b", b"two"),
            (CARRY_OUT_KEPT_ENTRY, b"c", b"three"),
        ]);
        assert!(!carry_stage_is(&txn, &prefix, &more).unwrap(), "a row the staging lacks");
        assert!(!carry_stage_is(&txn, &prefix, &held(&[])).unwrap(), "no news, a staging of rows");
        txn.commit().unwrap();
    }

    #[test]
    fn a_snapshot_definition_under_a_taken_name_settles_on_the_later_stamp() {
        // The snapshot route follows the rule the replicated `CreateIndex`
        // route follows (ADR-132), where before it silently kept whatever the
        // name already held. B's definition is older than anything A can
        // mint, so A's replaces it; C's is newer, so C keeps its own and the
        // arrival is history.
        let node = |n: u8| kimmy_core::NodeId::from_bytes([n; 16]);
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("item")], true, Some("by_item".into()))
            .unwrap();

        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        b.create_index("shop", "orders", vec![field("item")], false, Some("by_item".into()))
            .unwrap();
        restamp_index(
            &b,
            "shop",
            "orders",
            "by_item",
            Stamp::new(Hlc::new(1, 0), node(1), Epoch::ZERO),
        );

        let (c, _dc) = engine();
        c.create_collection("shop", "orders").unwrap();
        c.create_index("shop", "orders", vec![field("item")], false, Some("by_item".into()))
            .unwrap();
        // Far ahead of any clock, but still an encodable stamp: `Hlc::MAX`
        // holds a `wall_ms` above `i64::MAX`, which BSON cannot carry, and a
        // fixture must not pin a value the wire would refuse.
        restamp_index(
            &c,
            "shop",
            "orders",
            "by_item",
            Stamp::new(Hlc::new(i64::MAX as u64, 0), node(1), Epoch::ZERO),
        );

        let page = a.snapshot_page(None, None).unwrap();
        let into_b = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .unwrap();
        assert_eq!(into_b.ddl_refused, 0, "the later definition is not a refusal: {into_b:?}");
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_item").unwrap().unique,
            "the snapshot's definition is the later one and replaces B's"
        );

        let into_c = c
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
            .unwrap();
        assert_eq!(
            into_c.ddl_refused, 0,
            "an older definition is history, not a refusal: {into_c:?}"
        );
        assert!(
            !c.get_collection("shop", "orders").unwrap().index("by_item").unwrap().unique,
            "C's definition is the later one and stands"
        );
    }

    #[test]
    fn a_snapshot_pages_a_collection_larger_than_one_page() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let total = SNAPSHOT_PAGE * 2 + 7;
        for i in 0..total as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        transfer(&b, &a);

        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            total as u64,
            "every page must arrive exactly once"
        );
    }

    /// The transaction rule (ADR-152): a page of `SNAPSHOT_PAGE` documents is
    /// one commit on the receiver — the final page's coverage included, so a
    /// snapshot that fits one page is one commit in all — where it was one
    /// per document. Fails on the per-document form with a delta of 512.
    #[test]
    fn a_snapshot_page_is_one_commit_however_many_documents_it_holds() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..SNAPSHOT_PAGE as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        // The collection is here already, so the page's definitions cost no
        // DDL commit and what is measured is the documents alone.
        b.create_collection("shop", "orders").unwrap();

        let page = a.snapshot_page(None, None).unwrap();
        assert_eq!(page.documents.len(), SNAPSHOT_PAGE);
        assert!(page.next.is_none(), "exactly a page's worth ends the snapshot without a trailer");

        let before = b.commits();
        let mut progress = SnapshotProgress::whole_database();
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(outcome.applied, SNAPSHOT_PAGE);
        assert_eq!(b.commits() - before, 1, "one page, one commit, coverage included");
        assert!(progress.is_complete());
        assert!(
            b.version_vector().unwrap().covers(&page.versions),
            "and the coverage rode in that commit"
        );
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap() as usize, SNAPSHOT_PAGE);
    }

    /// The other half of the rule: a page whose every document this node
    /// already holds — the ordinary case for a repair, which re-sends a
    /// collection the member mostly has — writes nothing and commits
    /// nothing. Fails on the per-document form, which aborted 512 times and
    /// committed none, but only because it never opened the page's own
    /// transaction; here the page's transaction is opened and let go.
    #[test]
    fn a_page_whose_documents_are_all_superseded_commits_nothing() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 1) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);

        // Again, scoped: a repair's shape, and the shape with no coverage to
        // record on the final page either.
        let mut progress = SnapshotProgress::of_collection(ca.id);
        let before = b.commits();
        let first = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert!(first.next.is_some());
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        assert_eq!(outcome.applied, 0, "every document already here: {outcome:?}");
        let last = a.snapshot_page(progress.after().cloned(), Some(ca.id)).unwrap();
        assert!(last.next.is_none());
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &last).unwrap();
        assert_eq!(outcome.applied, 0, "{outcome:?}");
        assert_eq!(b.commits() - before, 0, "a superseded page must not cost a commit");
        assert!(progress.is_complete());
        assert_eq!(progress.documents(), 0);
        assert_eq!(progress.pages(), 2);
    }

    /// A scoped snapshot (ADR-152) carries one collection: its definition on
    /// the first page, its documents and nothing else's, a cursor that
    /// resumes inside it, and an end at the collection's end. It grants no
    /// coverage, because coverage is per origin and cannot be scoped.
    #[test]
    fn a_snapshot_scoped_to_one_collection_carries_only_that_collection() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        // Three collections, so the scoped one has neighbours on both sides
        // of its key range whichever ids the names derive.
        let mut ids = Vec::new();
        for name in ["alpha", "orders", "zeta"] {
            let c = a.create_collection("shop", name).unwrap();
            for i in 0..10i64 {
                a.insert(&c, doc! { "_id": i, "in": name }).unwrap();
            }
            ids.push(c.id);
        }
        let orders = a.get_collection("shop", "orders").unwrap();
        for i in 10..(SNAPSHOT_PAGE as i64 + 5) {
            a.insert(&orders, doc! { "_id": i, "in": "orders" }).unwrap();
        }
        let b_before = b.version_vector().unwrap();

        let first = a.snapshot_page(None, Some(orders.id)).unwrap();
        assert_eq!(first.collections.len(), 1, "the one definition: {:?}", first.collections);
        assert_eq!(first.collections[0].name, "orders");
        assert_eq!(first.documents.len(), SNAPSHOT_PAGE);
        assert!(first.documents.iter().all(|d| d.collection == orders.id));
        let cursor = first.next.clone().expect("more of the collection follows");
        assert_eq!(cursor.collection, orders.id, "the cursor is inside the collection");
        assert_eq!(first.dropped, None);

        let last = a.snapshot_page(Some(cursor), Some(orders.id)).unwrap();
        assert!(last.collections.is_empty(), "definitions ride the first page only");
        assert_eq!(last.documents.len(), 5, "the rest of the collection and nothing else");
        assert!(last.documents.iter().all(|d| d.collection == orders.id));
        assert!(last.next.is_none(), "ends at the collection's end");

        let mut progress = SnapshotProgress::of_collection(orders.id);
        assert_eq!(
            b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap().applied,
            SNAPSHOT_PAGE
        );
        assert_eq!(b.apply_snapshot_page(a.node_id(), &mut progress, &last).unwrap().applied, 5);
        assert!(progress.is_complete());
        assert_eq!(progress.documents(), SNAPSHOT_PAGE + 5);

        let ob = b.get_collection("shop", "orders").unwrap();
        assert_eq!(b.count(&ob, crate::WalkScope::Request).unwrap() as usize, SNAPSHOT_PAGE + 5);
        assert!(b.get_collection("shop", "alpha").is_err(), "a scoped snapshot brings one");
        assert!(b.get_collection("shop", "zeta").is_err());
        // B's own origin moved — creating the collection here minted an
        // entry — and A's did not: a scoped snapshot grants no coverage, and
        // its documents move no vector either. The position carries the rest.
        assert_eq!(b.version_vector().unwrap().get(a.origin()), b_before.get(a.origin()));
        assert_eq!(b.witnessed_vector().unwrap().get(a.origin()), Hlc::ZERO);

        // The whole-database snapshot is what it was: every collection,
        // every document, coverage at the end.
        let (c, _dc) = engine();
        assert_eq!(transfer(&c, &a), 30 + SNAPSHOT_PAGE - 5);
        for name in ["alpha", "orders", "zeta"] {
            assert!(c.get_collection("shop", name).is_ok(), "{name}");
        }
        assert!(c.version_vector().unwrap().covers(&a.version_vector().unwrap()));
    }

    /// The last collection in id order is scoped by a range with no upper
    /// bound, and a scope on an id with no successor must not panic or
    /// overrun; both are the same walk bounded correctly.
    #[test]
    fn a_scoped_snapshot_of_the_top_id_walks_to_the_end_of_the_table() {
        let (a, _da) = engine();
        let names = ["alpha", "beta", "gamma", "delta"];
        for name in names {
            let c = a.create_collection("shop", name).unwrap();
            a.insert(&c, doc! { "_id": 1, "in": name }).unwrap();
        }
        let top = names
            .iter()
            .map(|name| a.get_collection("shop", name).unwrap())
            .max_by_key(|c| c.id.0)
            .unwrap();
        let page = a.snapshot_page(None, Some(top.id)).unwrap();
        assert_eq!(page.documents.len(), 1, "{:?}", page.documents);
        assert_eq!(page.documents[0].collection, top.id);
        assert!(page.next.is_none());

        // And an id nothing derives, at the very top: an empty snapshot,
        // not a panic on the successor.
        let page = a.snapshot_page(None, Some(CollectionId(u64::MAX))).unwrap();
        assert!(page.collections.is_empty() && page.documents.is_empty() && page.next.is_none());
    }

    /// The coverage a snapshot grants is the vector served with its first
    /// page (ADR-152). A document the sender writes behind the cursor while
    /// the snapshot runs is not carried, and its entry sits above that vector
    /// — so the receiver still asks for it — where the final page's vector
    /// covers it and would have left a hole nothing re-serves. A document
    /// written ahead of the cursor is carried, and is above the vector too,
    /// which only costs a superseded re-delivery — and applying it must not
    /// move the vector to its stamp either, which is what appending a
    /// replicated entry does for a window and what the first form of this
    /// restore did per document: that carried the position over the
    /// document behind the cursor just the same.
    #[test]
    fn the_coverage_a_snapshot_grants_is_the_vector_served_with_its_first_page() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 1) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        let mut progress = SnapshotProgress::whole_database();
        let first = a.snapshot_page(None, None).unwrap();
        let first_vector = first.versions.clone();
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        assert!(!progress.is_complete());

        // Between pages: one document behind the cursor, one ahead of it.
        // Int64 keys sort numerically, so -1 is behind every id sent.
        a.insert(&ca, doc! { "_id": -1, "written": "behind" }).unwrap();
        a.insert(&ca, doc! { "_id": 100_000, "written": "ahead" }).unwrap();
        let last = a.snapshot_page(progress.after().cloned(), None).unwrap();
        assert!(last.next.is_none());
        assert!(last.versions != first_vector, "the final page's vector names the new writes");
        b.apply_snapshot_page(a.node_id(), &mut progress, &last).unwrap();
        assert!(progress.is_complete());

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.get(&cb, &DocId::Int64(100_000)).unwrap().is_some(), "ahead: carried");
        assert!(b.get(&cb, &DocId::Int64(-1)).unwrap().is_none(), "behind: not carried");
        let granted = b.witnessed_vector().unwrap();
        assert!(granted.covers(&first_vector), "the first page's vector was adopted");
        assert!(
            !granted.covers(&last.versions),
            "and not the last page's: the receiver still asks for what was written behind \
             the cursor"
        );
        assert_eq!(
            granted.behind(&a.version_vector().unwrap()),
            Some(first_vector.get(a.origin())),
            "the next round asks from where the snapshot's vector left it"
        );
    }

    /// A scoped snapshot of a collection the sender has since dropped
    /// carries the drop (ADR-152): the receiver, which was stopped at
    /// entries for a collection it has no record of, records the tombstone
    /// and those entries are history on the next batch rather than a stop
    /// that repeats.
    #[test]
    fn a_scoped_snapshot_of_a_dropped_collection_carries_its_tombstone() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        let entry = a
            .entries_for_peer(Hlc::ZERO, 10, crate::WalkScope::Background)
            .unwrap()
            .entries
            .pop()
            .unwrap();
        assert_eq!(entry.collection, ca.id, "the insert, which B is about to be stopped at");
        a.drop_collection("shop", "orders").unwrap();
        let dropped_at = a.collection_dropped_at(ca.id).unwrap().expect("a tombstone");

        // B has no record of the collection: the entry stops its batch.
        let stopped = b.apply_batch(std::slice::from_ref(&entry)).unwrap();
        assert_eq!(stopped.unknown_collection, 1, "{stopped:?}");

        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert!(page.collections.is_empty() && page.documents.is_empty(), "{page:?}");
        assert_eq!(page.dropped, Some(dropped_at), "the drop travels in its place");
        assert!(page.next.is_none());
        let mut progress = SnapshotProgress::of_collection(ca.id);
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(progress.is_complete());
        assert_eq!(b.collection_dropped_at(ca.id).unwrap(), Some(dropped_at));

        let history = b.apply_batch(std::slice::from_ref(&entry)).unwrap();
        assert_eq!(history.unknown_collection, 0, "history now: {history:?}");
        assert_eq!(history.superseded, 1, "{history:?}");
        assert!(b.get_collection("shop", "orders").is_err(), "and nothing was resurrected");

        // The whole-database route names no single collection in `dropped` --
        // that field is the scoped route's -- but it does deny, in
        // `dropped_collections`, and that is ADR-162.
        let whole = a.snapshot_page(None, None).unwrap();
        assert_eq!(whole.dropped, None);
        assert!(
            whole.dropped_collections.iter().any(|(id, _)| *id == ca.id),
            "a whole-database page must carry the sender's tombstones: {:?}",
            whole.dropped_collections
        );
    }

    /// A moment, so an engine's clock separates what happens on either side
    /// of it. The stamps these tests compare are minted from physical time,
    /// and a fixture must not race the millisecond it is pinning.
    fn a_moment() {
        std::thread::sleep(std::time::Duration::from_millis(2));
    }

    /// A snapshot is current state on its sender, not an instruction: a peer
    /// that has not applied the drop yet still holds the collection and still
    /// serves it. Recreating it here would put it back on every member that
    /// had it right — the finding, reached through the repair rather than
    /// through a replayed `CreateCollection`, which `sync::apply_ddl` has
    /// refused since ADR-034. The GUARD half (split in 0.62.0): the page holds
    /// the life, and one document of it, both at or below the drop here, and
    /// nothing is made.
    #[test]
    fn a_snapshot_does_not_recreate_a_collection_this_node_has_dropped() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        b.create_collection("shop", "orders").unwrap();
        a_moment();
        b.drop_collection("shop", "orders").unwrap();
        let dropped = b.collection_dropped_at(ca.id).unwrap().expect("a tombstone");
        assert!(ca.created <= dropped.hlc, "the fixture must drop after the sender's create");

        let outcome = b
            .apply_snapshot_page(
                a.node_id(),
                &mut SnapshotProgress::whole_database(),
                &a.snapshot_page(None, None).unwrap(),
            )
            .unwrap();
        assert!(b.get_collection("shop", "orders").is_err(), "the drop stands");
        assert_eq!(outcome.applied, 0, "{outcome:?}");
        assert_eq!(
            outcome.superseded, 1,
            "the document at or below the drop is history, counted rather than passed over: {outcome:?}"
        );
    }

    /// The FLIP half: a second document, written on A *after* the drop it has not heard about,
    /// is a fact above the collection's floor. The life the page names is history here, and the
    /// document at or below the drop with it, but the document above the drop makes the collection again
    /// from the row this node kept (the write-after-a-drop ruling): dated just above the drop, re-dated,
    /// holding that document alone.
    #[test]
    fn a_snapshot_document_above_the_drop_makes_the_dropped_collection_again_with_that_document_alone()
     {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        b.create_collection("shop", "orders").unwrap();
        a_moment();
        b.drop_collection("shop", "orders").unwrap();
        let dropped = b.collection_dropped_at(ca.id).unwrap().expect("a tombstone");
        a_moment();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();

        let outcome = b
            .apply_snapshot_page(
                a.node_id(),
                &mut SnapshotProgress::whole_database(),
                &a.snapshot_page(None, None).unwrap(),
            )
            .unwrap();
        let made = b.get_collection("shop", "orders").expect("the document above the drop made it");
        assert_eq!(made.created, dropped.hlc.successor(), "dated just above the drop");
        assert!(made.is_redated(), "the remains of the life the drop ended");
        assert_eq!(outcome.applied, 1, "{outcome:?}");
        assert_eq!(
            outcome.superseded, 1,
            "the document at or below the drop is history: {outcome:?}"
        );
        assert_eq!(b.count(&made, crate::WalkScope::Request).unwrap(), 1);
        assert!(b.get(&made, &kimmy_core::DocId::Int64(2)).unwrap().is_some(), "document 2");
        assert!(
            b.get(&made, &kimmy_core::DocId::Int64(1)).unwrap().is_none(),
            "and not document 1"
        );
    }

    /// The same rule under a **chunked** drop (ADR-158). A drop clears what
    /// the collection held a chunk at a time, and a repair from a peer that
    /// has not applied the drop yet can arrive during any of them — the
    /// window that chunking widens and this is the guard on it. The tombstone
    /// is recorded in the drop's first commit, so the refusal is in place for
    /// the whole of the purge rather than from its end: neither the
    /// definition nor a document of the buried life comes back. The GUARD half
    /// (split in 0.62.0): the page's one document is at or below the drop.
    #[test]
    fn a_snapshot_does_not_recreate_a_collection_whose_drop_is_still_purging() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 1 }).unwrap();
        a_moment();
        // B's drop, stopped after its first commit: definition gone,
        // tombstone written, every document still filed under the id.
        b.bury_collection("shop", "orders", None).unwrap().expect("dropped");
        let dropped = b.collection_dropped_at(cb.id).unwrap().expect("a tombstone");
        assert!(ca.created <= dropped.hlc, "the fixture must drop after the sender's create");

        let outcome = b
            .apply_snapshot_page(
                a.node_id(),
                &mut SnapshotProgress::whole_database(),
                &a.snapshot_page(None, None).unwrap(),
            )
            .unwrap();

        assert!(b.get_collection("shop", "orders").is_err(), "the drop stands mid-purge");
        assert_eq!(outcome.applied, 0, "{outcome:?}");
        assert_eq!(outcome.superseded, 1, "the document is history: {outcome:?}");
        // And the purge finishes over the top of the refused page.
        assert_eq!(b.purge_dropped_collection(cb.id).unwrap(), 1, "the one document it held");
        assert!(b.get_collection("shop", "orders").is_err());
    }

    /// The FLIP half of the chunked drop: a document above the drop, met while the drop's rows are
    /// still filed under the id, makes the page WAIT whole (the remake would be made over them): nothing
    /// is applied and the progress does not move; the purge is asked for. After the purge the same page
    /// applies and makes the collection again from the row, holding document 2 alone.
    #[test]
    fn a_snapshot_document_above_a_drop_that_is_still_purging_waits_and_then_remakes_the_collection()
     {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 1 }).unwrap();
        a_moment();
        b.bury_collection("shop", "orders", None).unwrap().expect("dropped");
        a_moment();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();

        let page = a.snapshot_page(None, None).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        let waited = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(waited.purge_pending, Some(cb.id), "the remake waits for the purge: {waited:?}");
        assert_eq!(progress.pages(), 0, "and the progress did not move");
        assert!(b.get_collection("shop", "orders").is_err(), "nothing of the page was applied");

        assert_eq!(b.purge_dropped_collection(cb.id).unwrap(), 1, "the one document it held");
        let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(applied.purge_pending, None, "{applied:?}");
        let made = b.get_collection("shop", "orders").expect("the document above the drop made it");
        assert_eq!(b.count(&made, crate::WalkScope::Request).unwrap(), 1, "document 2 alone");
        assert!(b.get(&made, &kimmy_core::DocId::Int64(2)).unwrap().is_some());
    }

    /// A snapshot is served from collections that stand, never from rows under
    /// an id with none over it (ADR-189): what a drop left for the purger,
    /// and residue with no tombstone at all. The walk used to serve both as
    /// documents; a receiver discarded the first against the tombstone the
    /// page carried, and had nothing to discard the second against.
    #[test]
    fn a_snapshot_serves_no_row_of_a_collection_that_does_not_stand() {
        let (a, _da) = engine();
        let keep = a.create_collection("shop", "keep").unwrap();
        a.insert(&keep, doc! { "_id": "k" }).unwrap();
        let dropped = a.create_collection("shop", "dropped").unwrap();
        let orphaned = a.create_collection("shop", "orphaned").unwrap();
        for i in 0..5i64 {
            a.insert(&dropped, doc! { "_id": i }).unwrap();
            a.insert(&orphaned, doc! { "_id": i }).unwrap();
        }
        a.drop_collection("shop", "dropped").unwrap();
        a.forget_collection_leaving_rows("shop", "orphaned").unwrap();
        assert!(a.rows_under(dropped.id).unwrap() > 0 && a.rows_under(orphaned.id).unwrap() > 0);

        let whole = a.snapshot_page(None, None).unwrap();
        let served: Vec<CollectionId> = whole.documents.iter().map(|d| d.collection).collect();
        assert_eq!(served, vec![keep.id], "only the standing collection's document: {whole:?}");
        assert!(whole.deleted_documents.is_empty(), "{whole:?}");

        for id in [dropped.id, orphaned.id] {
            let scoped = a.snapshot_page(None, Some(id)).unwrap();
            assert!(scoped.documents.is_empty() && scoped.next.is_none(), "{scoped:?}");
        }
    }

    /// A whole-database page that would create a collection whose earlier
    /// life's rows are still being purged here waits, whole: nothing on it is
    /// applied and `progress` does not move, so the same page comes again
    /// (the second ruling's N3). Once the purge is done it applies.
    #[test]
    fn a_whole_database_page_waiting_on_one_purge_moves_nothing_and_applies_after_it() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let old = b.create_collection("shop", "orders").unwrap();
        b.insert(&old, doc! { "_id": 1 }).unwrap();
        b.drop_collection("shop", "orders").unwrap();
        a_moment();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 2 }).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        a.insert(&other, doc! { "_id": 3 }).unwrap();

        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(None, None).unwrap();
        let waited = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(waited.purge_pending, Some(old.id), "{waited:?}");
        assert_eq!(progress.pages(), 0, "progress did not move");
        assert!(b.get_collection("shop", "other").is_err(), "nothing on the page was applied");
        assert_eq!(b.queued_purges().first(), Some(&old.id), "and the purge was asked for");

        b.finish_purges_now().unwrap();
        let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(applied.purge_pending, None, "{applied:?}");
        assert!(progress.is_complete());
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.created, orders.created, "the sender's life");
        assert!(b.get(&held, &DocId::Int64(1)).unwrap().is_none(), "none of the old one");
        assert!(b.get(&held, &DocId::Int64(2)).unwrap().is_some());
        assert!(b.get_collection("shop", "other").is_ok());
    }

    /// The page's pre-check runs before anything on the page is applied (the
    /// second ruling's N3). A page carrying a drop, and defining a collection
    /// that sorts before the one that waits, applies neither. Without the
    /// pre-check the drop and that collection land before the definition
    /// that waits is refused, and the page is left half applied.
    #[test]
    fn a_page_waiting_on_a_purge_applies_none_of_its_drops_or_earlier_definitions() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let victim = a.create_collection("shop", "victim").unwrap();
        a.insert(&victim, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        assert!(b.get_collection("shop", "victim").is_ok(), "B holds the collection A drops");

        let old = b.create_collection("shop", "orders").unwrap();
        b.insert(&old, doc! { "_id": 1 }).unwrap();
        b.drop_collection("shop", "orders").unwrap();
        a_moment();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 2 }).unwrap();
        let first = a.create_collection("shop", "aaa").unwrap();
        a.insert(&first, doc! { "_id": 3 }).unwrap();
        a.drop_collection("shop", "victim").unwrap();
        a.finish_purges_now().unwrap();

        let page = a.snapshot_page(None, None).unwrap();
        let names: Vec<&str> = page.collections.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names.first(), Some(&"aaa"), "the page defines aaa first: {names:?}");
        assert!(page.dropped_collections.iter().any(|(id, _)| *id == victim.id), "{page:?}");

        let mut progress = SnapshotProgress::whole_database();
        let waited = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(waited.purge_pending, Some(old.id), "{waited:?}");
        assert!(b.get_collection("shop", "aaa").is_err(), "the earlier definition was not applied");
        assert!(b.get_collection("shop", "victim").is_ok(), "nor was the carried drop");
        assert_eq!(progress.pages(), 0, "and progress did not move");
    }

    /// The other side of the same rule, and the reason it is a comparison
    /// rather than a refusal: a collection genuinely recreated after the drop
    /// is restored, under the sender's incarnation.
    #[test]
    fn a_snapshot_recreates_a_collection_created_after_the_drop_held_here() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        b.drop_collection("shop", "orders").unwrap();
        a_moment();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        let dropped = b.collection_dropped_at(ca.id).unwrap().expect("a tombstone");
        assert!(ca.created > dropped.hlc, "the fixture must create after the drop");

        let outcome = b
            .apply_snapshot_page(
                a.node_id(),
                &mut SnapshotProgress::whole_database(),
                &a.snapshot_page(None, None).unwrap(),
            )
            .unwrap();
        assert_eq!(outcome.applied, 1, "{outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(cb.created, ca.created, "restored under the sender's incarnation");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 1);
    }

    /// A restored collection carries the **sender's** `created`, not this
    /// node's clock at apply time.
    ///
    /// Not tidying. `create_collection_inner` states what `created` is for: a
    /// replayed drop is judged against it, and the local apply clock sits
    /// after the whole catch-up backlog, so a drop that legitimately followed
    /// the create reads as older than the incarnation and is ignored. It is
    /// also the incarnation this node then advertises to a peer's divergence
    /// check, which would read a local clock as a recreation newer than the
    /// tombstone that peer holds — and pull the collection back.
    #[test]
    fn a_whole_database_snapshot_restores_every_collection_under_the_senders_incarnation() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let mut sent = Vec::new();
        for name in ["alpha", "orders", "zeta"] {
            let c = a.create_collection("shop", name).unwrap();
            a.insert(&c, doc! { "_id": 1 }).unwrap();
            sent.push((name, c.created));
        }
        // So that a `created` taken from this node's clock could not pass
        // for the sender's.
        a_moment();

        transfer(&b, &a);

        for (name, created) in sent {
            assert_eq!(
                b.get_collection("shop", name).unwrap().created,
                created,
                "collection {name} must keep the incarnation it began at"
            );
        }
    }

    /// The document half of the rule (`Engine::is_history`, the predicate the
    /// entries path applies). Every snapshot document went straight to
    /// `apply_remote_in_txn`, which decides last-writer-wins on the
    /// document's own stamp and consults neither the tombstone nor the
    /// incarnation floor — so a repair pulled from a peer that had not
    /// applied the drop wrote the buried life back into its replacement.
    #[test]
    fn a_snapshot_document_from_a_life_buried_here_is_history_and_is_counted() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "life": "the first" }).unwrap();

        // Dropped and created again here: the same derived id, and an
        // incarnation floor at the drop.
        b.create_collection("shop", "orders").unwrap();
        a_moment();
        b.drop_collection("shop", "orders").unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        assert!(cb.incarnation_floor.is_some(), "the replacement must carry a floor");

        let mut progress = SnapshotProgress::of_collection(ca.id);
        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(outcome.applied, 0, "{outcome:?}");
        assert_eq!(outcome.superseded, 1, "{outcome:?}");
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            0,
            "the previous life must not enter the replacement"
        );

        // And the same page's next document, written after the drop, is not
        // history and lands: this is a floor, not a gate on the collection.
        a_moment();
        a.insert(&ca, doc! { "_id": 2, "life": "after the drop" }).unwrap();
        let mut progress = SnapshotProgress::of_collection(ca.id);
        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!((outcome.applied, outcome.superseded), (1, 1), "{outcome:?}");
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_some());
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_none());
    }

    /// A scoped snapshot answering with a drop of the very incarnation this
    /// node holds applies it here too.
    ///
    /// Recording the tombstone and keeping the copy leaves this node
    /// advertising a collection the cluster has agreed is deleted, and every
    /// peer that applied the drop then sees a divergence against it and
    /// repairs the copy back out — after this node has re-seeded them from
    /// it. It is a replicated drop: the sender's stamp on the tombstone, and
    /// no entry of this node's own.
    #[test]
    fn a_snapshot_carrying_a_drop_of_the_incarnation_held_here_drops_it_here_too() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().created,
            ca.created,
            "B holds the incarnation A is about to drop"
        );
        let b_own = b.version_vector().unwrap().get(b.origin());

        a_moment();
        a.drop_collection("shop", "orders").unwrap();
        let dropped = a.collection_dropped_at(ca.id).unwrap().expect("a tombstone");

        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert_eq!(page.dropped, Some(dropped), "the drop travels in the collection's place");
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(ca.id), &page)
            .unwrap();

        assert!(b.get_collection("shop", "orders").is_err(), "the copy held here went with it");
        assert_eq!(b.count_by_id(ca.id).unwrap(), None);
        assert_eq!(
            b.collection_dropped_at(ca.id).unwrap(),
            Some(dropped),
            "at the sender's stamp, so a recreation that followed it is still usable"
        );
        assert_eq!(
            b.version_vector().unwrap().get(b.origin()),
            b_own,
            "a replicated drop mints no entry of this node's own"
        );
    }

    /// The sender is the one that is behind: it dropped a life this node has
    /// already replaced. The collection standing here is not the one the drop
    /// names, so it stays — the rule `sync::apply_ddl` applies to a replayed
    /// `DropCollection`, for the same reason.
    #[test]
    fn a_snapshot_carrying_a_drop_older_than_the_incarnation_held_here_is_ignored() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let dropped = a.collection_dropped_at(ca.id).unwrap().expect("a tombstone");

        a_moment();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 1 }).unwrap();
        assert!(cb.created > dropped.hlc, "the fixture must create after the sender's drop");

        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert_eq!(page.dropped, Some(dropped));
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(ca.id), &page)
            .unwrap();

        assert_eq!(b.get_collection("shop", "orders").unwrap().created, cb.created);
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            1,
            "the newer incarnation and its documents stand"
        );
    }

    /// The same drop, carried by a snapshot page to a member whose newer life
    /// had already taken in a document of the one the drop ended: the page's
    /// drop is ignored for the collection and the document goes (ADR-231), as it
    /// does when the drop arrives as an entry.
    #[test]
    fn a_snapshot_carrying_a_late_drop_removes_what_the_newer_life_took_in_of_the_one_before() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 7 }).unwrap();
        let before = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let dropped = a.collection_dropped_at(ca.id).unwrap().expect("a tombstone");

        a_moment();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 1 }).unwrap();
        // The document of A's life reaches B before the drop does.
        let insert: Vec<_> = before.iter().filter(|e| e.kind == OpKind::Insert).cloned().collect();
        b.apply_batch(&insert).unwrap();
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 2, "premise");
        assert!(cb.created > dropped.hlc);

        let page = a.snapshot_page(None, Some(ca.id)).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(ca.id), &page)
            .unwrap();

        assert_eq!(b.get_collection("shop", "orders").unwrap().created, cb.created);
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 1, "document 7 goes");
        assert!(b.get(&cb, &DocId::Int64(7)).unwrap().is_none());
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().incarnation_floor,
            Some(dropped.hlc)
        );
    }

    /// The drop landing **between two pages** of a repair, which is where it
    /// lands whenever a repair runs long enough to matter.
    ///
    /// The resumed page carries it, so the receiver's partial copy of the
    /// dropped incarnation goes with it. Before this, that page came back with
    /// no definition, no documents, no drop and no cursor — the same thing a
    /// snapshot that had run out looks like — so the pull reported itself
    /// complete and left the receiver advertising a collection the cluster had
    /// agreed to delete, with no tombstone of its own to stop it being served
    /// or re-seeded.
    #[test]
    fn a_scoped_snapshot_resumed_after_its_sender_dropped_the_collection_carries_the_drop() {
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 88) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        let mut progress = SnapshotProgress::of_collection(ca.id);
        let first = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert!(first.next.is_some(), "the fixture needs a page left to resume");
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        assert_eq!(outcome.applied, SNAPSHOT_PAGE, "{outcome:?}");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap() as usize,
            SNAPSHOT_PAGE,
            "the partial copy is here"
        );
        // Read after the first page, which created the collection: what must
        // not move is B's own coverage, because a replicated drop mints no
        // entry of the receiver's own.
        let b_own = b.version_vector().unwrap().get(b.origin());

        // Between the pages.
        a.drop_collection("shop", "orders").unwrap();
        let dropped = a.collection_dropped_at(ca.id).unwrap().expect("a tombstone");

        let resumed = a.snapshot_page(progress.after().cloned(), Some(ca.id)).unwrap();
        assert_eq!(resumed.dropped, Some(dropped), "a resumed page carries the drop too");
        assert!(resumed.collections.is_empty(), "definitions still ride the first page alone");
        assert!(resumed.documents.is_empty() && resumed.next.is_none(), "{resumed:?}");
        b.apply_snapshot_page(a.node_id(), &mut progress, &resumed).unwrap();
        assert!(progress.is_complete());

        assert!(
            b.get_collection("shop", "orders").is_err(),
            "the partial copy of the dropped incarnation goes with the drop"
        );
        assert_eq!(b.count_by_id(ca.id).unwrap(), None, "and its documents with it");
        assert_eq!(
            b.collection_dropped_at(ca.id).unwrap(),
            Some(dropped),
            "at the sender's stamp, so a recreation that follows it is still usable"
        );
        assert_eq!(b.version_vector().unwrap().get(b.origin()), b_own, "no entry of its own");

        // The whole-database route names nothing in `dropped` on any page --
        // that field is the scoped route's -- and carries its denials in
        // `dropped_collections` on every page, resumed ones included
        // (ADR-162). Asked with the first page's cursor rather than
        // `progress.after()`, which is `None` by now: the resumed arm is the
        // one this could regress, and a first page is pinned elsewhere in this
        // file.
        let resumed = a.snapshot_page(first.next.clone(), None).unwrap();
        assert_eq!(resumed.dropped, None);
        assert!(
            resumed.dropped_collections.iter().any(|(id, _)| *id == ca.id),
            "a resumed whole-database page must deny too, or a drop that lands \
             mid-transfer is lost: {:?}",
            resumed.dropped_collections
        );
    }

    /// A tombstone alone cannot stand for "the collection is gone": a
    /// collection recreated after a drop keeps the tombstone that floored it.
    /// A resumed page that read the tombstone without checking would tell a
    /// receiver holding an older incarnation to destroy the very copy this
    /// snapshot is filling.
    #[test]
    fn a_resumed_scoped_page_of_a_collection_recreated_after_a_drop_carries_no_drop() {
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let ca = a.create_collection("shop", "orders").unwrap();
        assert!(ca.incarnation_floor.is_some(), "the tombstone survives the recreation");
        for i in 0..(SNAPSHOT_PAGE + 1) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }

        let first = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert_eq!(first.dropped, None);
        assert_eq!(first.collections.len(), 1, "the definition rides the first page");
        let resumed = a.snapshot_page(first.next.clone(), Some(ca.id)).unwrap();
        assert_eq!(resumed.dropped, None, "the sender holds it; a floor is not news");
        assert!(resumed.collections.is_empty(), "definitions still ride the first page alone");
        assert_eq!(resumed.documents.len(), 1, "and the page it was asked for still arrives");
    }

    /// Two nodes minting the same `Hlc` in the same millisecond, with the
    /// create's node sorting above the drop's. `low` stamps the drop, `high`
    /// the create.
    fn tied_nodes() -> (kimmy_core::NodeId, kimmy_core::NodeId) {
        let low = kimmy_core::NodeId::from_bytes([1; 16]);
        let high = kimmy_core::NodeId::from_bytes([2; 16]);
        assert!(high > low, "the fixture depends on the node ids breaking the tie this way");
        (low, high)
    }

    /// A collection standing at exactly its own incarnation floor, which is
    /// what a create that beat a same-millisecond drop on the node id left
    /// before ADR-236: `apply_ddl`'s creation rule compared `Stamp` strictly, so
    /// the create was not history and was applied, taking `created` from its
    /// origin and the floor from the tombstone that survived it. Both are the
    /// same `Hlc`. A tie is the drop's now (`sync::creation_is_history`), so a
    /// store reaches this only from a build before it; the fixture applies the
    /// create one tick later and writes the `created` such a build stored.
    ///
    /// Returned with the drop's stamp, which is the one a peer that applied
    /// the drop and never saw the create still answers a repair with, and
    /// with that same drop as the oplog entry the other route delivers.
    fn at_its_own_floor(b: &Engine, wall: u64) -> (CollectionMeta, Stamp, OplogEntry) {
        let (low, high) = tied_nodes();
        let tie = Hlc::new(wall, 0);
        let dropped = Stamp::new(tie, low, Epoch::ZERO);

        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, 10, crate::WalkScope::Background).unwrap().entries;
        let of = |kind| {
            entries.iter().find(|e| e.kind == kind).cloned().expect("the entry the drop minted")
        };
        let create = of(OpKind::CreateCollection);
        let drop = OplogEntry { stamp: dropped, ..of(OpKind::DropCollection) };

        b.record_collection_drop(ca.id, dropped).unwrap();
        b.apply_batch(&[OplogEntry {
            stamp: Stamp::new(tie, high, Epoch::ZERO),
            ..create.clone()
        }])
        .unwrap();
        assert!(
            b.get_collection("shop", "orders").is_err(),
            "a creation in the drop's own Hlc is history (ADR-236)"
        );
        b.apply_batch(&[OplogEntry {
            stamp: Stamp::new(tie.successor(), high, Epoch::ZERO),
            ..create
        }])
        .unwrap();
        let mut legacy = b.get_collection("shop", "orders").unwrap();
        legacy.created = tie;
        let txn = b.begin_write(crate::WriterHolder::Ddl).unwrap();
        Engine::put_collection_meta(&txn, &legacy).unwrap();
        txn.commit().unwrap();

        let current = b.get_collection("shop", "orders").unwrap();
        assert_eq!(current.created, tie, "the create was applied under its own origin stamp");
        assert_eq!(current.incarnation_floor, Some(tie), "and over the tombstone that survived");
        (current, dropped, drop)
    }

    /// The tie the whole change is built around, at the drop's door: a
    /// collection whose `created` *equals* its floor, and the drop that
    /// produced that floor arriving again through a repair.
    ///
    /// The two routes have to agree, and only the floor clause makes them:
    /// the drop neither predates the incarnation standing here nor is newer
    /// than it, so a comparison against `created` alone reads it as aimed at
    /// this copy and destroys a collection the replicated `DropCollection`
    /// arm defends. Reachable, not merely constructible — a repair planned
    /// while this node lacked the collection runs a round later, after the
    /// drop and the create have both landed.
    #[test]
    fn a_snapshot_carrying_the_drop_a_collection_was_created_over_is_ignored() {
        let (b, _db) = engine();
        let (current, dropped, as_an_entry) = at_its_own_floor(&b, 1_000);
        b.insert(&current, doc! { "_id": 1 }).unwrap();

        let page = SnapshotPage {
            collections: Vec::new(),
            documents: Vec::new(),
            next: None,
            versions: VersionVector::new(),
            dropped: Some(dropped),
            dropped_collections: Vec::new(),
            deleted_documents: Vec::new(),
            dropped_indexes: Vec::new(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        };
        b.apply_snapshot_page(no_sender(), &mut SnapshotProgress::of_collection(current.id), &page)
            .unwrap();

        assert_eq!(
            b.get_collection("shop", "orders").unwrap().created,
            current.created,
            "the incarnation the drop was already accounted for must stand"
        );
        assert_eq!(
            b.count(&current, crate::WalkScope::Request).unwrap(),
            1,
            "and its documents with it"
        );

        // The same drop down the other route, on the same state: the two
        // answers are one predicate, so they cannot differ.
        let outcome = b.apply_batch(std::slice::from_ref(&as_an_entry)).unwrap();
        assert_eq!(outcome.ddl, 1, "{outcome:?}");
        assert_eq!(b.get_collection("shop", "orders").unwrap().created, current.created);
        assert_eq!(
            b.count(&current, crate::WalkScope::Request).unwrap(),
            1,
            "however the drop reaches this node"
        );
    }

    /// The floor half of `Engine::is_history` on the snapshot route, with the
    /// tombstone half unable to account for it: the document is stamped in the
    /// same millisecond as the drop by a node sorting above the one that
    /// stamped it, so it sorts *after* the tombstone as a `Stamp` and only the
    /// floor — `Hlc`, and not strict — turns it away. A last pre-drop write
    /// racing the drop is exactly how it arrives.
    #[test]
    fn a_snapshot_document_at_the_incarnation_floor_is_history_though_it_outranks_the_tombstone() {
        let (b, _db) = engine();
        let (low, high) = tied_nodes();
        let tie = Hlc::new(1, 0);
        let id = CollectionId::derive("shop", "orders");
        b.record_collection_drop(id, Stamp::new(tie, low, Epoch::ZERO)).unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        assert_eq!(cb.incarnation_floor, Some(tie));
        assert!(
            Stamp::new(tie, high, Epoch::ZERO) > Stamp::new(tie, low, Epoch::ZERO),
            "the tombstone cannot turn it away"
        );

        let document = |wall: u64, key: i64| SnapshotDoc {
            collection: id,
            id: DocId::Int64(key),
            stamp: Stamp::new(Hlc::new(wall, 0), high, Epoch::ZERO),
            body: Some(bson::serialize_to_vec(&doc! { "_id": key }).unwrap()),
            meta: None,
        };
        let page = SnapshotPage {
            collections: Vec::new(),
            // At the floor, and one above it: the floor is a boundary, not a
            // gate on the collection.
            documents: vec![document(1, 1), document(2, 2)],
            next: None,
            versions: VersionVector::new(),
            dropped: None,
            dropped_collections: Vec::new(),
            deleted_documents: Vec::new(),
            dropped_indexes: Vec::new(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        };
        let outcome = b
            .apply_snapshot_page(no_sender(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();
        assert_eq!((outcome.applied, outcome.superseded), (1, 1), "{outcome:?}");
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_none(), "the previous life stays buried");
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_some(), "the one above the floor lands");
    }

    #[test]
    fn a_snapshot_makes_a_node_beyond_the_horizon_able_to_catch_up() {
        // The failure this exists for: A's oplog is collected, so B asking for
        // history receives nothing it can apply and never advances.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..20i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

        // Incremental sync cannot help.
        let from = b.version_vector().unwrap().behind(&a.version_vector().unwrap()).unwrap();
        assert!(!a.can_serve_from_oplog(from).unwrap(), "a should know it cannot serve this");

        transfer(&b, &a);

        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 20);
        assert!(
            b.version_vector().unwrap().covers(&a.version_vector().unwrap()),
            "after a snapshot the receiver must stop asking for collected history"
        );
    }

    #[test]
    fn a_snapshot_does_not_overwrite_a_newer_local_version() {
        // Last-writer-wins still decides. A snapshot is state, not authority.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "v": "older" }).unwrap();

        let cb = b.create_collection("shop", "orders").unwrap();
        b.replace(&cb, &DocId::Int64(1), doc! { "_id": 1, "v": "newer" }, true).unwrap();

        transfer(&b, &a);

        let kept = b.get(&cb, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(kept.get_str("v").unwrap(), "newer", "a snapshot must not undo a newer write");
    }

    #[test]
    fn absorbing_coverage_keeps_the_receivers_own_writes() {
        // The receiver may hold writes the sender never saw; adopting the
        // sender's vector outright would claim it had forgotten them.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": "local-only" }).unwrap();
        let b_own = b.version_vector().unwrap().get(b.origin());

        transfer(&b, &a);

        assert_eq!(
            b.version_vector().unwrap().get(b.origin()),
            b_own,
            "the receiver's own coverage must survive"
        );
    }

    #[test]
    fn a_completed_snapshot_survives_a_restart() {
        // The version vector was derived from the oplog, which would have
        // recomputed the granted coverage away on the next open and sent the
        // node back to asking for history it cannot be given.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

        let granted = {
            let b = Engine::open(&path).unwrap();
            transfer(&b, &a);
            b.version_vector().unwrap()
        };

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(
            reopened.version_vector().unwrap(),
            granted,
            "a restart must not undo coverage a snapshot granted"
        );
    }

    /// A sender with more documents than one snapshot page carries, so a
    /// single `apply_snapshot_page` leaves the transfer genuinely unfinished.
    fn sender_of_two_pages() -> (Engine, tempfile::TempDir) {
        let (a, da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 4) as i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        (a, da)
    }

    #[test]
    fn a_restart_part_way_through_a_snapshot_does_not_claim_the_coverage() {
        // The defect ADR-160 closes, and the case ADR-152 recorded as untested.
        //
        // A snapshot document is appended under `Position::Hold` precisely
        // because the receiver holds it as STATE and cannot serve a contiguous
        // window containing it. `Engine::open` then rebuilt the vector from the
        // oplog and raised the position over it anyway -- it could not tell a
        // document held as state from one held as history. The node came back
        // up claiming to be able to serve entries it had never seen, and the
        // hole ADR-148 forbids was opened by a restart rather than by a page.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let (a, _da) = sender_of_two_pages();

        // One page only: the snapshot is left in flight, which is what a
        // restart mid-repair leaves behind.
        let mut progress = SnapshotProgress::whole_database();
        let stopped = {
            let b = Engine::open(&path).unwrap();
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert!(!progress.is_complete(), "the fixture must leave the snapshot unfinished");
            assert!(b.held_len().unwrap() > 0, "an unfinished snapshot holds entries as state");
            b.version_vector().unwrap()
        };

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(
            reopened.version_vector().unwrap(),
            stopped,
            "a restart must not raise the position over documents held as state"
        );
        assert!(
            reopened.version_vector().unwrap().get(a.origin())
                < a.version_vector().unwrap().get(a.origin()),
            "the receiver must still be behind the sender it has not finished copying"
        );
    }

    #[test]
    fn a_completed_snapshot_releases_the_marks_its_grant_covers() {
        // NOT "every mark it made". The grant is the FIRST page's vector, so a
        // document written on the sender after that vector was read and still
        // ahead of the cursor arrives at a stamp above it and keeps its mark
        // through a snapshot that completed perfectly --
        // `a_document_written_during_a_snapshot_keeps_its_mark` below is that
        // case. This fixture has no writer running against the sender, so
        // every stamp is at or below the grant and the table does empty; the
        // name used to claim the general guarantee and the fixture could not
        // have contradicted it.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let granted = {
            let b = Engine::open(&path).unwrap();
            transfer(&b, &a);
            assert_eq!(b.held_len().unwrap(), 0, "a completed snapshot leaves nothing held");
            b.version_vector().unwrap()
        };

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(
            reopened.version_vector().unwrap(),
            granted,
            "a restart must not undo coverage a snapshot granted"
        );
    }

    #[test]
    fn the_held_marks_gauge_rises_with_a_snapshot_page_and_falls_with_its_release() {
        // `Engine::held_marks` is what `kimmy_sync_held_marks` reads: the count
        // redb keeps in the table's root, which has to agree with the rows it
        // counts at every step for the gauge to mean anything.
        let (a, _da) = sender_of_two_pages();
        let (b, _db) = engine();
        assert_eq!(b.held_marks().unwrap(), 0, "a fresh member holds nothing");

        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        let held = b.held_marks().unwrap();
        assert!(held > 0, "one page of an unfinished snapshot holds its entries as state");
        assert_eq!(held, b.held_len().unwrap() as u64, "the gauge counts the marks, no more");

        transfer_under(&b, &a, &mut progress);
        assert_eq!(b.held_marks().unwrap(), 0, "completing the snapshot releases what it held");
    }

    #[test]
    fn a_document_written_during_a_snapshot_keeps_its_mark() {
        // The limit of what a grant releases, and the case the fixture above
        // cannot produce. The coverage a whole-database snapshot grants is the
        // vector served with its FIRST page; `snapshot_page` re-reads live
        // state per page, so a document written after that vector was read and
        // still ahead of the cursor is carried at a stamp ABOVE the grant.
        //
        // Its mark is correctly NOT released: the receiver holds that document
        // as state and the grant says nothing about it. What was wrong was the
        // claim that a completed snapshot empties the table.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();
        let ca = a.get_collection("shop", "orders").unwrap();

        let b = Engine::open(&path).unwrap();
        let mut progress = SnapshotProgress::whole_database();

        // Page one fixes the grant.
        let first = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();

        // The sender writes while the snapshot is still running, at a stamp
        // above the grant, and beyond the cursor so the next page carries it.
        a.insert(&ca, doc! { "_id": 99_999 }).unwrap();

        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }

        assert!(
            b.held_len().unwrap() > 0,
            "a document written above the grant keeps its mark through a completed snapshot"
        );
        // And the node is honest about it rather than broken by it: it holds
        // the document, and does not claim a position it cannot serve from.
        assert!(b.get(&ca, &DocId::Int64(99_999)).unwrap().is_some());
        assert!(
            b.version_vector().unwrap().get(a.origin())
                < a.version_vector().unwrap().get(a.origin()),
            "the grant does not reach the write that came after it"
        );
    }

    #[test]
    fn finishing_an_interrupted_snapshot_releases_what_the_restart_kept() {
        // The two halves together: the marks survive the restart, and the
        // completion that follows clears them. Without this the confinement
        // would be a one-way door.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let mut progress = SnapshotProgress::whole_database();
        {
            let b = Engine::open(&path).unwrap();
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert!(b.held_len().unwrap() > 0);
        }

        // The resume carries the same progress, which is what persisting it
        // buys a real node; here it is simply still in hand.
        let b = Engine::open(&path).unwrap();
        transfer_under(&b, &a, &mut progress);
        assert_eq!(b.held_len().unwrap(), 0, "completion must release what the restart kept");
        assert_eq!(
            b.version_vector().unwrap().get(a.origin()),
            a.version_vector().unwrap().get(a.origin()),
            "and the receiver is caught up once it is"
        );
    }

    #[test]
    fn re_delivering_documents_a_snapshot_already_applied_releases_them_in_a_window() {
        // OVERTURNED BY ADR-169. This test used to assert the opposite, with
        // this justification: "If the entries path then re-delivers the same
        // stamps, last-writer-wins supersedes every one of them -- the document
        // is already at that stamp -- so nothing is appended, the servable
        // vector does not move, and the marks stay. That is correct: this node
        // still cannot serve a contiguous window containing them." Its own
        // next assertion contradicted it: the same contiguous window from the
        // beginning caught the node up, and the marks it kept were "stale
        // rather than wrong". Servable means "can serve a contiguous window
        // containing this"; an entry already in the oplog that arrived in a
        // window contiguous from this node's position has that property, and
        // the append event was only ever the proof of it. So the marks go.
        //
        // What must still not happen is the ADR-054 failure, re-requesting for
        // ever, and the caught-up half below is kept as the evidence.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let mut progress = SnapshotProgress::whole_database();
        let b = Engine::open(&path).unwrap();
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(b.held_len().unwrap() > 0, "the fixture must leave something held");

        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        b.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .unwrap();

        assert_eq!(
            b.held_len().unwrap(),
            0,
            "arrived in a window contiguous from this node's position: released (ADR-169)"
        );
        assert_eq!(
            b.version_vector().unwrap().get(a.origin()),
            a.version_vector().unwrap().get(a.origin()),
            "a contiguous window from the beginning does catch the node up"
        );
    }

    #[test]
    fn a_stale_mark_can_never_lower_a_vector_that_already_covers_it() {
        // The bound on how much damage a mark can do: the open-time rebuild
        // MERGES into the stored vector and never lowers it, so a mark can only
        // withhold a raise. A stamp the stored vector already covers stays
        // covered however it got there.
        //
        // That is a bound, not a licence. Withholding a raise is exactly what
        // bites in the case the rebuild exists for -- a stored vector lost or
        // disagreeing with the oplog -- which is why `release_held_under` runs
        // on every grant rather than leaving marks to be tidied later.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let covered = {
            let b = Engine::open(&path).unwrap();
            transfer(&b, &a);
            b.version_vector().unwrap()
        };

        // Mark every entry as state after the fact -- a state no release path
        // can produce, which is the point: even then the vector must hold.
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let oplog = txn.open_table(crate::tables::OPLOG).unwrap();
                let mut held = txn.open_table(crate::tables::OPLOG_HELD).unwrap();
                for row in oplog.iter().unwrap() {
                    let (key, _) = row.unwrap();
                    held.insert(key.value(), ()).unwrap();
                }
            }
            txn.commit().unwrap();
        }

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.version_vector().unwrap(), covered);
    }

    #[test]
    fn a_database_with_no_held_table_opens_as_it_always_did() {
        // An older build, or a restore: the backup does not carry this table,
        // and neither does a database written before it existed. Opening must
        // fall back to counting every entry -- the behaviour ADR-160 narrows,
        // and the safe direction of the two.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let expected = {
            let e = Engine::open(&path).unwrap();
            let c = e.create_collection("db", "c").unwrap();
            e.insert(&c, doc! { "_id": 1 }).unwrap();
            e.version_vector().unwrap()
        };

        // Remove the table entirely, as a database that never had one. Such a
        // database has no record that its vector was verified either -- an
        // older build never wrote one, and a backup never carries it -- so
        // that goes too, or the open would rightly trust it and not walk.
        {
            let db = redb::Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            txn.delete_table(crate::tables::OPLOG_HELD).unwrap();
            txn.delete_table(crate::tables::VECTOR_VERIFIED).unwrap();
            {
                let mut versions = txn.open_table(crate::tables::OPLOG_VERSIONS).unwrap();
                versions.retain(|_, _| false).unwrap();
            }
            txn.commit().unwrap();
        }

        let reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.version_vector().unwrap(), expected);
    }

    #[test]
    fn retention_collects_a_mark_with_the_entry_it_names() {
        // The third release path, untested until now. A mark on an entry the
        // oplog no longer holds could never be collected afterwards -- the
        // removal is gated on the oplog row being there -- so it would be a
        // permanent orphan.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let b = Engine::open(&path).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(b.held_len().unwrap() > 0, "the fixture must leave marks to collect");

        let before = b.held_len().unwrap();
        b.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

        assert!(b.held_len().unwrap() < before, "retention must take marks with the entries");
        assert_eq!(
            b.held_orphans().unwrap(),
            0,
            "and must never leave one naming an entry it removed: nothing could collect it after"
        );
    }

    #[test]
    fn a_rewind_discards_marks_with_the_entries_and_does_not_raise_over_the_rest() {
        // Rewind is the only remover of oplog rows outside retention, and the
        // marks it strands could never be collected. Its lowering of the vectors
        // (`lower_vectors_in`, ADR-243) never raises, so it cannot claim
        // a held entry either: the next test holds it to that.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let b = Engine::open(&path).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        let held = b.held_len().unwrap();
        assert!(held > 0);

        // A snapshot document is a document whose earlier value was never in
        // this node's oplog, so a rewind below it is REFUSED outright rather
        // than discarding it -- which narrows how a held entry can be
        // discarded at all, and is worth knowing.
        let refused = b.rewind_to(Hlc::ZERO);
        assert!(
            refused.is_err(),
            "a rewind below a document that exists only as snapshot state cannot be honoured"
        );

        // What CAN discard one: a document this node already held at an
        // earlier stamp, replaced by a snapshot document, rewound to between
        // the two. The earlier value is in the oplog, so the rewind is
        // allowed, and the mark on the discarded entry must go with it.
        let cb = b.get_collection("shop", "orders").unwrap();
        let own = b.insert(&cb, doc! { "_id": 424_242 }).unwrap();
        let mid = b.version_vector().unwrap().get(b.origin());
        let page = SnapshotPage {
            collections: Vec::new(),
            documents: vec![SnapshotDoc {
                collection: cb.id,
                id: DocId::Int64(424_242),
                stamp: Stamp::new(
                    a.version_vector().unwrap().get(a.origin()),
                    a.node_id(),
                    a.epoch(),
                ),
                body: Some(bson::serialize_to_vec(&doc! { "_id": 424_242, "v": 2 }).unwrap()),
                meta: None,
            }],
            next: None,
            versions: VersionVector::new(),
            dropped: None,
            dropped_collections: Vec::new(),
            deleted_documents: Vec::new(),
            dropped_indexes: Vec::new(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        };
        let _ = own;
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();

        b.rewind_to(mid).unwrap();
        assert_eq!(
            b.held_orphans().unwrap(),
            0,
            "a mark on a discarded entry can never be collected, so it must go with it"
        );
    }

    #[test]
    fn a_rewind_that_keeps_a_held_entry_does_not_claim_it() {
        // The half the test above cannot show, because it discards everything:
        // a rewind whose cut-off leaves held entries standing must still not
        // raise the position over them.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let b = Engine::open(&path).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(b.held_len().unwrap() > 0);

        // Far in the future: nothing is discarded, so every mark stands.
        let far = a.version_vector().unwrap().get(a.origin());
        b.rewind_to(far).unwrap();

        assert!(b.held_len().unwrap() > 0, "nothing was discarded, so nothing was collected");
        assert_eq!(
            b.version_vector().unwrap().get(a.origin()),
            Hlc::ZERO,
            "the rewind must not raise the vector over held entries, as the open-time rebuild \
             does not"
        );
    }

    #[test]
    fn an_interrupted_snapshot_is_recorded_and_resumes_at_its_last_page() {
        // Before ADR-161 the progress lived only in a map on the cluster
        // transport, so a member restarted part-way through a large snapshot
        // began again at page one and re-transferred everything it had
        // already applied.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let stopped = {
            let b = Engine::open(&path).unwrap();
            let mut progress = SnapshotProgress::whole_database();
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert!(!progress.is_complete());
            progress
        };

        // The process is gone; only what was written survives.
        let b = Engine::open(&path).unwrap();
        let recorded = b.snapshots_to_resume().unwrap();
        assert_eq!(recorded.len(), 1, "the pull must be recorded against its peer");
        let (peer, mut resumed) = recorded.into_iter().next().unwrap();
        assert_eq!(peer, a.node_id());
        assert_eq!(resumed, stopped, "and it must be exactly where the page left it");

        // And it finishes from there rather than from page one.
        let more = transfer_under(&b, &a, &mut resumed);
        assert!(resumed.is_complete());
        assert_eq!(
            resumed.documents(),
            (SNAPSHOT_PAGE + 4),
            "the resumed pull accounts for every document, counted once"
        );
        assert!(more < SNAPSHOT_PAGE, "a resume that re-sent page one would have carried it again");
    }

    #[test]
    fn a_completed_snapshot_leaves_no_record_to_resume() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let b = Engine::open(&path).unwrap();
        transfer(&b, &a);
        assert!(
            b.snapshots_to_resume().unwrap().is_empty(),
            "a finished snapshot has nothing to resume, and a record of one would restart it"
        );
    }

    /// A whole-database pull, one page in and not complete, plus a scoped
    /// repair against the same peer run to completion. The pairing is not
    /// contrived: a node below a peer's retention horizon is exactly the node
    /// whose divergence check is firing repairs at that same peer.
    fn a_whole_database_pull_and_a_scoped_repair_at_one_peer()
    -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir, SnapshotProgress) {
        let (a, da) = engine();
        let (b, db) = engine();
        let big = a.create_collection("shop", "big").unwrap();
        for i in 0..(SNAPSHOT_PAGE * 2) as i64 {
            a.insert(&big, doc! { "_id": i }).unwrap();
        }
        let mut whole = SnapshotProgress::whole_database();
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut whole, &first).unwrap();
        assert!(!whole.is_complete(), "the whole-database pull must still be under way");
        assert_eq!(
            b.snapshots_to_resume().unwrap().len(),
            1,
            "and must have recorded a cursor, or there is nothing for the repair to take"
        );
        (a, da, b, db, whole)
    }

    #[test]
    fn a_scoped_repair_completing_leaves_a_whole_database_cursor_alone() {
        // The row is one per peer, because `PeerStalls` holds one pull per
        // peer and `resume_snapshots` inserts by peer. What it must not do is
        // let either pull silently take the other's place: the in-memory half
        // already guarded this -- `snapshot_forgotten` removes a pull only
        // when the scope matches -- and the persisted half did not.
        let (a, _da, b, _db, _whole) = a_whole_database_pull_and_a_scoped_repair_at_one_peer();

        let small = a.create_collection("shop", "small").unwrap();
        a.insert(&small, doc! { "_id": 1 }).unwrap();
        let mut scoped = SnapshotProgress::of_collection(small.id);
        let mut pages_applied = 0;
        while !scoped.is_complete() {
            let page = a.snapshot_page(scoped.after().cloned(), scoped.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                b.apply_snapshot_page(a.node_id(), &mut scoped, &page).unwrap(),
            );
        }

        let recorded = b.snapshots_to_resume().unwrap();
        assert_eq!(
            recorded.len(),
            1,
            "a repair of one collection must not clear a whole-database pull's cursor; the next \
             start would begin again at page one, which is what ADR-161 exists to prevent"
        );
        assert_eq!(
            recorded[0].1.scope(),
            None,
            "and the surviving cursor is the whole-database one"
        );
        assert_eq!(recorded[0].1.pages(), 1, "standing where the page left it");
    }

    #[test]
    fn a_scoped_repair_does_not_displace_a_whole_database_cursor_by_persisting_over_it() {
        // The other half. Forgetting is not the only way to take the row: a
        // scoped repair that does not complete in one page persists a cursor
        // of its own, and the row holds one.
        let (a, _da, b, _db, _whole) = a_whole_database_pull_and_a_scoped_repair_at_one_peer();

        let small = a.create_collection("shop", "small").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 5) as i64 {
            a.insert(&small, doc! { "_id": i }).unwrap();
        }
        let mut scoped = SnapshotProgress::of_collection(small.id);
        let page = a.snapshot_page(None, Some(small.id)).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut scoped, &page).unwrap();
        assert!(!scoped.is_complete(), "the repair must be mid-pull, or it persists nothing");

        let recorded = b.snapshots_to_resume().unwrap();
        assert_eq!(recorded.len(), 1, "still one row");
        assert_eq!(
            recorded[0].1.scope(),
            None,
            "and it is still the whole-database pull's: the one worth thousands of pages \
             outranks the one worth a few"
        );
    }

    #[test]
    fn a_whole_database_pull_still_clears_its_own_cursor() {
        // The control. Guarding the row by scope must not stop a pull
        // clearing what it owns -- a version that never forgot anything would
        // pass both tests above and leave every completed snapshot behind as a
        // cursor that resumes forever.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let big = a.create_collection("shop", "big").unwrap();
        for i in 0..(SNAPSHOT_PAGE * 2) as i64 {
            a.insert(&big, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        assert!(
            b.snapshots_to_resume().unwrap().is_empty(),
            "a completed whole-database pull leaves nothing to resume"
        );
    }

    #[test]
    fn a_page_that_wrote_nothing_records_no_cursor() {
        // The bound, asserted: the cursor is persisted in the page's own
        // transaction and only when the page wrote something, so a page this
        // node already holds still costs no fsync (ADR-152's rule). A restart
        // therefore resumes at the last page that WROTE something.
        //
        // This fixture carries no tombstones, and that is a limit of it rather
        // than of the rule -- see
        // `a_page_that_only_applies_a_drop_records_no_cursor_either` for the
        // case it cannot reach, which is why ADR-161's claim that such pages
        // are "cheap to redo" no longer holds.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = sender_of_two_pages();

        let b = Engine::open(&path).unwrap();
        let mut progress = SnapshotProgress::whole_database();
        let first = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        let after_first = b.snapshots_to_resume().unwrap();
        assert_eq!(after_first.len(), 1);

        // The same page again: every document supersedes, nothing is written.
        let mut replay = SnapshotProgress::whole_database();
        let applied = b.apply_snapshot_page(a.node_id(), &mut replay, &first).unwrap();
        assert_eq!(applied.applied, 0, "the fixture must be a page that writes nothing");
        assert_eq!(
            b.snapshots_to_resume().unwrap(),
            after_first,
            "a page that wrote nothing must leave the record where it was"
        );
    }

    #[test]
    fn a_page_that_only_applies_a_drop_records_no_cursor_either() {
        // The case the fixture above cannot produce, and the one that
        // falsified ADR-161's stated bound. `wrote` is computed from the
        // DOCUMENT transaction alone; a page's drops commit in their own
        // transactions before it opens. So a page that purges a whole
        // collection is a "page that wrote nothing" by that rule.
        //
        // The resume stays correct -- re-applying the tombstone is idempotent
        // and the dropped collection's re-sent documents are turned away by
        // `is_history` -- so what this pins is the cost claim, not the
        // behaviour. Asserting it here rather than editing the sentence in the
        // record: the sentence was guarded by a test whose fixture carried no
        // drops, which is why it could go false unnoticed.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let doomed = a.create_collection("shop", "doomed").unwrap();
        for i in 0..50i64 {
            a.insert(&doomed, doc! { "_id": i }).unwrap();
        }
        // Enough to span two pages, so the first page does NOT complete the
        // snapshot. A single-page fixture proves nothing here: it completes,
        // takes the `forget` path, and records no cursor whatever the drops
        // did.
        let keep = a.create_collection("shop", "keep").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 5) as i64 {
            a.insert(&keep, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        assert!(b.get_collection("shop", "doomed").is_ok(), "the receiver must hold it to lose it");
        a.drop_collection("shop", "doomed").unwrap();

        // A fresh pull: the page now carries the tombstone, and every document
        // on it is one the receiver already holds.
        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(None, None).unwrap();
        assert!(page.next.is_some(), "the fixture must be a page that does not complete the pull");
        let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert_eq!(applied.applied, 0, "the fixture must be a page that writes no documents");
        assert!(
            b.get_collection("shop", "doomed").is_err(),
            "and yet it must have purged a fifty-document collection, or it is not the case"
        );
        assert!(
            b.snapshots_to_resume().unwrap().is_empty(),
            "a page that did that much work still records no cursor -- which is the bound being \
             true to the letter and false about the cost"
        );
    }

    #[test]
    fn a_whole_database_snapshot_takes_a_collection_the_sender_dropped() {
        // The defect ADR-162 closes, and the only open High of the 0.28.0
        // batch. A whole-database page said what the sender HAS and nothing
        // about what it deleted, so a collection the receiver held and the
        // sender had dropped survived the transfer -- and because completing
        // one grants the receiver coverage of the sender's history, the
        // `DropCollection` entry was never served to it afterwards either. The
        // collection stayed live, served and writable, on one member only.
        let (a, _da) = engine();
        let (b, _db) = engine();

        // The receiver takes the collection from the sender first, so it holds
        // the same incarnation the sender is about to drop -- which is the
        // state a real member is in, and the one a tombstone has to be judged
        // against.
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        assert!(b.get_collection("shop", "orders").is_ok(), "the fixture must start with it held");

        // The sender drops it, then the receiver pulls again -- the case a
        // member below a peer's retention horizon is in.
        a.drop_collection("shop", "orders").unwrap();
        transfer(&b, &a);

        assert!(
            b.get_collection("shop", "orders").is_err(),
            "a whole-database snapshot must deny what the sender deleted, not only \
             affirm what it kept"
        );
    }

    #[test]
    fn a_whole_database_snapshot_does_not_destroy_a_newer_incarnation() {
        // The other half, and the reason the denials go through
        // `restore_collection_drop` rather than being applied as they arrive:
        // a tombstone alone cannot stand for "the collection is gone". A
        // collection recreated after a drop keeps the tombstone that floored
        // it, and a receiver holding the NEWER life must not be told to
        // destroy it by a sender still carrying the older one's headstone.
        let (a, _da) = engine();
        let (b, _db) = engine();

        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.drop_collection("shop", "orders").unwrap();
        // Recreated on the sender: it now holds both a live incarnation and
        // the tombstone of the life before it.
        // The drop's purge finished: this test is about what comes after it.
        a.finish_purges_now().unwrap();
        let again = a.create_collection("shop", "orders").unwrap();
        a.insert(&again, doc! { "_id": 2 }).unwrap();
        // And the RECEIVER already holds that same newer life, which is the
        // state this test is named for. Taking it from the sender first is the
        // only way to hold it: an empty receiver would gain the collection
        // from the page under test, and `restore_collection` would take the
        // create path -- which is a different case, and the one this fixture
        // used to exercise while claiming to exercise this one.
        transfer(&b, &a);
        assert_eq!(
            b.get_collection("shop", "orders").unwrap().created,
            again.created,
            "the fixture must start with the receiver holding the newer life"
        );
        assert!(
            a.collections_dropped().unwrap().iter().any(|(id, _)| *id == again.id),
            "the fixture must leave the sender holding the older life's tombstone"
        );

        transfer(&b, &a);

        assert!(
            b.get_collection("shop", "orders").is_ok(),
            "the drop is aimed at a life that has already ended and must be ignored"
        );
        assert!(
            b.get(&b.get_collection("shop", "orders").unwrap(), &DocId::Int64(2))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_page_with_no_drops_denies_nothing_and_breaks_nothing() {
        // A page whose list of dropped collections is empty denies nothing, and
        // the receiver keeps what it holds.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        assert!(b.get_collection("shop", "orders").is_ok());
        a.drop_collection("shop", "orders").unwrap();

        let mut progress = SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let mut page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            page.dropped_collections.clear();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }

        assert!(
            b.get_collection("shop", "orders").is_ok(),
            "a page with no drops denies nothing, so the receiver keeps what it has"
        );
    }

    #[test]
    fn a_receiver_holding_the_previous_life_gets_the_one_the_sender_recreated() {
        // The case the order of denials and definitions decides, and the one
        // that makes them inseparable.
        //
        // The sender dropped and recreated the collection, so its page carries
        // a definition of the NEW life and a tombstone for the OLD one. The
        // receiver holds the old life. Restore definitions first and
        // `restore_collection` finds the name present and does nothing -- it
        // does not compare incarnations, which is ADR-155's second residual --
        // and the tombstone then takes the life it found: the receiver ends
        // with NO collection, permanently, because a completed whole-database
        // snapshot grants coverage and the `CreateCollection` entry is never
        // served to it either.
        //
        // Denials first, and it converges: the old life goes, the name is then
        // absent, and the new life is created above the tombstone just written.
        let (a, _da) = engine();
        let (b, _db) = engine();

        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        let life1 = b.get_collection("shop", "orders").unwrap().created;

        a.drop_collection("shop", "orders").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        a.finish_purges_now().unwrap();
        let life2 = a.create_collection("shop", "orders").unwrap();
        a.insert(&life2, doc! { "_id": 2 }).unwrap();
        assert_ne!(life1, life2.created, "the fixture must be two distinct lives");

        transfer(&b, &a);

        let held = b
            .get_collection("shop", "orders")
            .expect("the receiver must end holding the recreated collection, not nothing");
        assert_eq!(held.created, life2.created, "and it must be the life the sender has");
        assert!(
            b.get(&held, &DocId::Int64(1)).unwrap().is_none(),
            "the previous life's document stays buried"
        );
        assert!(
            b.get(&held, &DocId::Int64(2)).unwrap().is_some(),
            "and the new life's document lands"
        );
    }

    #[test]
    fn a_scoped_page_carries_no_whole_database_tombstone_list() {
        // The sender-side gate. A scoped pull is about one collection and says
        // so in `dropped`; carrying the sender's whole tombstone table would
        // hand a repair authority over collections it was never asked about.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        let other = a.create_collection("shop", "other").unwrap();
        a.insert(&other, doc! { "_id": 1 }).unwrap();
        a.drop_collection("shop", "other").unwrap();
        assert!(!a.collections_dropped().unwrap().is_empty(), "the sender must hold one to leak");

        let scoped = a.snapshot_page(None, Some(ca.id)).unwrap();
        assert!(
            scoped.dropped_collections.is_empty(),
            "a scoped page must deny nothing beyond its own collection: {:?}",
            scoped.dropped_collections
        );
    }

    #[test]
    fn a_scoped_pull_ignores_a_tombstone_list_it_is_handed() {
        // The receiver-side gate, which is the half that matters: the sender
        // is not the only thing that can put a list on a page. A hostile or
        // buggy peer must not be able to make a repair drop collections the
        // pull was never about.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);

        let victim = b.get_collection("shop", "orders").unwrap();
        let mut page = a.snapshot_page(None, Some(ca.id)).unwrap();
        // A denial of the very collection the receiver holds, at a stamp above
        // its incarnation -- which on the whole-database route would take it.
        page.dropped_collections = vec![(
            victim.id,
            Stamp::new(Hlc::new(crate::physical_now_ms() + 60_000, 0), a.node_id(), a.epoch()),
        )];

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(ca.id), &page)
            .unwrap();

        assert!(
            b.get_collection("shop", "orders").is_ok(),
            "a scoped pull must ignore a tombstone list, whoever put it on the page"
        );
    }

    #[test]
    fn a_whole_database_page_ignores_a_denial_its_senders_coverage_does_not_name() {
        // The same gate as the scoped route above, on the route that has
        // something far worse to lose. `a_scoped_pull_ignores_a_tombstone_list`
        // states the reason -- the sender is not the only thing that can put a
        // list on a page -- and the scoped route earns it structurally, by
        // taking the id from `progress.scope`. This route takes the id AND the
        // stamp from the wire, so the only thing standing between an arbitrary
        // pair and a purge is what the sender's own coverage vouches for.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        // A collection the sender has never heard of, so the page cannot be
        // read as a legitimate denial of anything it knows.
        let local = b.create_collection("shop", "local-only").unwrap();
        b.insert(&local, doc! { "_id": 1 }).unwrap();

        let victim = b.get_collection("shop", "orders").unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        assert!(
            page.collections
                .iter()
                .any(|state| CollectionId::derive(&state.db, &state.name) == victim.id),
            "the fixture must deny a collection the same page defines, which is the case that \
             shows the denial is not a stale echo of something the sender dropped"
        );
        // Above the sender's coverage, and inside the clock bound: a stamp past the bound is a stop of its
        // own (the page is refused until due), and this is the gate the coverage is.
        let denied_at = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        page.dropped_collections = vec![
            (victim.id, Stamp::new(denied_at, a.node_id(), a.epoch())),
            (local.id, Stamp::new(denied_at, a.node_id(), a.epoch())),
        ];

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();

        assert!(
            b.get_collection("shop", "orders").is_ok(),
            "a denial above the sender's own coverage must not take a collection"
        );
        assert!(
            b.get_collection("shop", "local-only").is_ok(),
            "least of all one the sender has never held"
        );
        // The half that makes it unrecoverable rather than merely wrong: a tombstone
        // above every stamp the cluster has yet minted is not cleared by one it
        // mints next, and `gc` expires on `stamp.hlc < cutoff`, so it is not
        // collected for as long as it stays ahead. Recording one would be permanent.
        assert!(
            b.collections_dropped().unwrap().is_empty(),
            "and it must not be recorded, or it outlives every recovery and rides every page \
             this node serves afterwards: {:?}",
            b.collections_dropped().unwrap()
        );
    }

    #[test]
    fn a_denial_the_senders_coverage_names_is_still_honoured() {
        // The gate must discriminate. A test that only proves denials are
        // refused is equally passed by refusing all of them -- which would
        // reinstate the defect ADR-162 exists to close, quietly.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let doomed = a.create_collection("shop", "doomed").unwrap();
        a.insert(&doomed, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);
        assert!(b.get_collection("shop", "doomed").is_ok(), "the receiver must hold it to lose it");

        a.drop_collection("shop", "doomed").unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        let (_, stamp) = page.dropped_collections[0];
        assert!(
            stamp.hlc <= page.versions.get(stamp.origin()),
            "a sender's own drop is absorbed in position, so its coverage names it: {stamp:?} vs \
             {:?}",
            page.versions.get(stamp.origin())
        );

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();

        assert!(
            b.get_collection("shop", "doomed").is_err(),
            "a denial within the sender's coverage still takes the collection"
        );
    }

    #[test]
    fn a_denial_the_gate_refuses_is_still_delivered_by_the_entries_path() {
        // Why the gate can be this strict without reopening ADR-162's hole.
        //
        // A node relaying a snapshot mid-pull holds tombstones it has not yet
        // absorbed coverage for, so its own page carries denials its `versions`
        // does not name and the gate refuses them. That is not a lost drop:
        // what made ADR-162's defect permanent was the COVERAGE GRANT, and a
        // sender that does not cover the drop does not grant coverage of it
        // either. The receiver stays behind on that stamp, so the
        // `DropCollection` entry is still owed to it -- and arrives the
        // ordinary way.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();

        let doomed = a.create_collection("shop", "doomed").unwrap();
        a.insert(&doomed, doc! { "_id": 1 }).unwrap();
        transfer(&c, &a);
        assert!(c.get_collection("shop", "doomed").is_ok(), "the victim must hold it to lose it");
        a.drop_collection("shop", "doomed").unwrap();

        // B takes a snapshot from A and stops part-way, so it holds A's
        // tombstone with none of A's coverage. More than one page is what
        // makes the stop real: a single-page snapshot completes and grants.
        let keep = a.create_collection("shop", "keep").unwrap();
        for i in 0..(SNAPSHOT_PAGE + 5) as i64 {
            a.insert(&keep, doc! { "_id": i }).unwrap();
        }
        let mut partial = SnapshotProgress::whole_database();
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut partial, &first).unwrap();
        assert!(!partial.is_complete(), "the relay must be mid-pull, or it has absorbed the grant");

        let relayed = b.snapshot_page(None, None).unwrap();
        let (_, stamp) = relayed.dropped_collections[0];
        assert!(
            stamp.hlc > relayed.versions.get(stamp.origin()),
            "the fixture must produce the refused case, or it proves nothing"
        );

        c.apply_snapshot_page(b.node_id(), &mut SnapshotProgress::whole_database(), &relayed)
            .unwrap();
        assert!(
            c.get_collection("shop", "doomed").is_ok(),
            "the gate refused the denial, as the fixture arranged"
        );

        // And now the entries path, which is what the gate is leaning on.
        let mine = c.version_vector().unwrap();
        let theirs = a.version_vector().unwrap();
        let start = mine.behind(&theirs).expect("the refused drop must still be owed to C");
        let entries =
            a.entries_for_peer(start, usize::MAX, crate::WalkScope::Background).unwrap().entries;
        c.apply_batch(&entries).unwrap();

        assert!(
            c.get_collection("shop", "doomed").is_err(),
            "a drop the gate refused is still delivered, because refusing it left the receiver \
             behind on the stamp that carries it"
        );
    }

    #[test]
    fn a_carried_tombstone_list_costs_one_writer_and_a_replay_costs_none() {
        // The receiver-side cost of ADR-162, pinned where it can be asserted
        // exactly rather than timed. Before the hoist this took the writer
        // once per tombstone on the first page -- N fsyncs, each taking the
        // writer from live traffic -- and on every page after it paid a full
        // `COLLECTIONS` walk per tombstone to conclude there was nothing to
        // do. ADR-152's rule is that a page a member already holds costs no
        // fsync, and ADR-161 restates it.
        // Asserted as "does not grow with the list" rather than against a
        // fixed number: what is wrong with the per-tombstone version is its
        // shape, and a magic constant here would also be satisfied by a
        // version that took one writer too many for an unrelated reason, while
        // breaking whenever something incidental changed.
        fn cost_of(tombstones: usize) -> (u64, u64) {
            let (a, _da) = engine();
            let (b, _db) = engine();
            for i in 0..tombstones {
                let name = format!("gone-{i}");
                let c = a.create_collection("shop", &name).unwrap();
                a.insert(&c, doc! { "_id": 1 }).unwrap();
                a.drop_collection("shop", &name).unwrap();
            }
            let keep = a.create_collection("shop", "keep").unwrap();
            a.insert(&keep, doc! { "_id": 1 }).unwrap();

            let page = a.snapshot_page(None, None).unwrap();
            // One drop fact per dropped collection: the shadow holds a `by_parent` mark rather
            // than a separate `DROP_FACTS` row.
            assert_eq!(
                page.dropped_collections.len(),
                tombstones,
                "the fixture must carry the whole list, or it measures nothing"
            );

            let before = b.writer_wait().count;
            b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
                .unwrap();
            let first = b.writer_wait().count - before;

            let before = b.writer_wait().count;
            b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page)
                .unwrap();
            let replay = b.writer_wait().count - before;
            (first, replay)
        }

        let (small_first, small_replay) = cost_of(4);
        let (large_first, large_replay) = cost_of(40);

        assert_eq!(
            small_first, large_first,
            "ten times the tombstones must cost the first page the same number of write \
             transactions; it took {small_first} for 4 and {large_first} for 40"
        );
        // Not zero: the page carries a document, and that transaction is
        // opened whatever the list does. What must be zero is the *list's*
        // share of it, which is what holding the two lengths equal says --
        // this is the page ADR-152 rules must not cost an fsync for what it
        // already holds.
        assert_eq!(
            small_replay, large_replay,
            "a replayed list must add nothing to the page's own cost, whatever its length; it \
             took {small_replay} for 4 and {large_replay} for 40"
        );
    }

    #[test]
    fn a_peer_within_the_window_is_still_served_incrementally() {
        // Snapshots are the fallback, not the default: they transfer everything.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();

        assert!(a.can_serve_from_oplog(Hlc::ZERO).unwrap(), "nothing has been collected yet");
    }

    // -- ADR-167: a document delete travels in a snapshot -------------------

    /// Whether `engine` stores a tombstone for `id` in `coll`, read straight
    /// off `docs` -- `get` answers `None` for a tombstone and for nothing at
    /// all alike.
    fn holds_tombstone(engine: &Engine, coll: &CollectionMeta, id: &DocId) -> bool {
        let txn = engine.db().begin_read().unwrap();
        let docs = txn.open_table(tables::DOCS).unwrap();
        let key = crate::docs::doc_key(id).unwrap();
        docs.get((coll.id.0, key.as_slice()))
            .unwrap()
            .is_some_and(|raw| !codec::decode_doc_record(raw.value()).unwrap().is_live())
    }

    /// The `OpKind::Delete` entries `engine` holds for `id`.
    fn deletes_in_oplog(engine: &Engine, id: &DocId) -> usize {
        engine
            .read_oplog_from(Hlc::ZERO, 100_000, crate::WalkScope::Background)
            .unwrap()
            .iter()
            .filter(|e| e.kind == OpKind::Delete && e.doc_id.as_ref() == Some(id))
            .count()
    }

    #[test]
    fn a_whole_database_snapshot_deletes_a_document_the_receiver_held() {
        // The defect, as filed: B held a document, fell below A's horizon,
        // and A deleted it meanwhile. The walk skipped A's tombstone, so B
        // kept the document live -- and, the snapshot granting B coverage of
        // A's history, no peer would ever send the `Delete` again.
        let (a, _da) = engine();
        let (b, _db) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("item")], true, None).unwrap();
        let ca = a.get_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "item": "kept" }).unwrap();
        a.insert(&ca, doc! { "_id": 2, "item": "gone" }).unwrap();
        transfer(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            2,
            "the fixture must hold the document first"
        );

        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        transfer(&b, &a);

        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_none(), "the delete must travel");
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some(), "and take nothing else");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 1);
        // Through the ordinary delete path, so the unique index let go of the
        // value: a stale index entry would refuse this insert.
        b.insert(&cb, doc! { "_id": 3, "item": "gone" })
            .expect("the deleted document's index entry must be gone too");
        // And with its `_id`, recovered from B's own copy, in an entry B serves
        // onward like any other.
        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 1);
    }

    #[test]
    fn a_scoped_repair_deletes_a_document_the_receiver_held() {
        // The same line served the scoped route, so a repair healed nothing
        // either.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        transfer(&b, &a);
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());

        transfer_under(&b, &a, &mut SnapshotProgress::of_collection(ca.id));

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_none(), "the repair must carry it");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 1);
        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 1);
    }

    #[test]
    fn a_carried_delete_does_not_take_a_newer_write() {
        // Last-writer-wins decides, exactly as for a document: B rewrote the
        // document after A deleted it, so B's write stands.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "v": 1 }).unwrap();
        transfer(&b, &a);
        assert!(a.delete(&ca, &DocId::Int64(1)).unwrap());
        std::thread::sleep(std::time::Duration::from_millis(5));
        let cb = b.get_collection("shop", "orders").unwrap();
        b.replace(&cb, &DocId::Int64(1), doc! { "_id": 1, "v": 2 }, false).unwrap();

        transfer(&b, &a);

        let held = b.get(&cb, &DocId::Int64(1)).unwrap().expect("the newer write must survive");
        assert_eq!(held.get_i32("v").unwrap(), 2);
    }

    #[test]
    fn a_carried_delete_past_the_clock_bound_stops_the_page() {
        // Re-pinned in 0.62.0 (ADR-163's addendum): a document's carried
        // delete is no longer gated by the sender's coverage, so a stamp off the
        // wire is held by the clock bound instead. A delete stamped at the end of
        // time stops the page, as a far-future document does: nothing is applied
        // and the document stands. It was
        // `a_carried_delete_its_senders_coverage_does_not_name_is_ignored`.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        transfer(&b, &a);

        let mut page = a.snapshot_page(None, None).unwrap();
        page.deleted_documents = vec![SnapshotTombstone {
            collection: ca.id,
            key: crate::docs::doc_key(&DocId::Int64(1)).unwrap(),
            stamp: Stamp::new(Hlc::new(u64::MAX, 0), a.node_id(), a.epoch()),
            meta: None,
            id: None,
        }];
        let mut progress = SnapshotProgress::whole_database();
        let applied = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert!(
            applied.clock_refused.is_some(),
            "the delete past the bound stops the page: {applied:?}"
        );
        assert!(!progress.is_complete(), "the snapshot does not move");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some(), "the document stands");
    }

    #[test]
    fn deletes_share_the_page_and_its_cursor_with_documents() {
        // Tombstones count toward SNAPSHOT_PAGE and end a page like documents,
        // so a collection with deletes interleaved among its documents still
        // crosses in bounded pages, and every row -- live or deleted -- arrives
        // exactly once.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let total = 2 * SNAPSHOT_PAGE as i64 + 10;
        for i in 0..total {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        for i in (0..total).step_by(2) {
            assert!(a.delete(&ca, &DocId::Int64(i)).unwrap());
        }

        let first = a.snapshot_page(None, None).unwrap();
        assert_eq!(first.documents.len() + first.deleted_documents.len(), SNAPSHOT_PAGE);
        assert!(!first.documents.is_empty() && !first.deleted_documents.is_empty(), "interleaved");
        assert!(first.next.is_some());

        let mut progress = SnapshotProgress::whole_database();
        let (mut live, mut deleted) = (Vec::new(), Vec::new());
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), None).unwrap();
            live.extend(page.documents.iter().map(|d| d.id.clone()));
            deleted.extend(page.deleted_documents.iter().map(|t| t.key.clone()));
            // 12 = 4 x 3, the most measured
            crate::test_pull::counted(
                &mut pages_applied,
                12,
                b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        let half = total as usize / 2;
        let live_unique = live.iter().collect::<std::collections::BTreeSet<_>>().len();
        let deleted_unique = deleted.iter().collect::<std::collections::BTreeSet<_>>().len();
        assert_eq!((live.len(), live_unique), (half, half), "each live row exactly once");
        assert_eq!((deleted.len(), deleted_unique), (half, half), "each delete exactly once");
        let cb = b.get_collection("shop", "orders").unwrap();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            total as u64 / 2,
            "every delete must arrive once"
        );
    }

    #[test]
    fn a_tombstone_is_never_sent_as_a_bodiless_document() {
        // A `SnapshotDoc` with no body reads as a delete of the id it carries,
        // and a tombstone has no id, so one sent in that shape would delete
        // whatever placeholder it names. Deletes go in a list of their own,
        // which every page carries.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());

        let page = a.snapshot_page(None, None).unwrap();
        assert!(page.documents.iter().all(|d| d.body.is_some()), "{:?}", page.documents);
        assert_eq!(page.deleted_documents.len(), 1);

        let mut without = bson::serialize_to_document(&page).unwrap();
        assert!(without.remove("deleted_documents").is_some(), "the field must be on the wire");
        assert!(
            bson::deserialize_from_document::<SnapshotPage>(without).is_err(),
            "a page without the list is malformed"
        );
    }

    #[test]
    fn a_pull_that_holds_nothing_records_a_tombstone_and_the_delete_entry_still_lands() {
        // What makes a tombstone recorded by key safe (ADR-228). Such a record was
        // built and cut (ADR-167): where the `Delete` entry was still owed it met a
        // tombstone at its own stamp when it came, was superseded before it was
        // appended, and never reached this node's oplog -- so a member pulling
        // entries from here kept the document. The equal-stamp rule appends it.
        // Both routes, and the shape the review reproduced: entries arriving
        // part-way through a multi-page pull.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let gone = DocId::Int64(0);
        assert!(a.delete(&ca, &gone).unwrap());
        let entries = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();

        // A scoped repair of a collection this node lacks.
        let (b, _db) = engine();
        transfer_under(&b, &a, &mut SnapshotProgress::of_collection(ca.id));
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &gone), "nothing held, the tombstone recorded");
        assert_eq!(deletes_in_oplog(&b, &gone), 0, "and no entry made up for it");
        b.apply_batch(&entries).unwrap();
        assert_eq!(deletes_in_oplog(&b, &gone), 1, "the entry lands when it comes");

        // A whole-database pull interrupted after its first page.
        let (c, _dc) = engine();
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some() && !first.deleted_documents.is_empty());
        c.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let cc = c.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&c, &cc, &gone));
        assert_eq!(deletes_in_oplog(&c, &gone), 0);
        c.apply_batch(&entries).unwrap();
        assert_eq!(deletes_in_oplog(&c, &gone), 1, "and on this route too");
    }

    #[test]
    fn a_page_of_tombstones_this_node_already_holds_commits_nothing() {
        // A page this node already holds must not cost an fsync -- deletes
        // included, not only superseded documents.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            assert!(a.delete(&ca, &DocId::Int64(i)).unwrap());
        }
        transfer(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(0)), "the fixture must hold them");

        let before = b.commits();
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some() && first.deleted_documents.len() == SNAPSHOT_PAGE);
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        assert_eq!(b.commits() - before, 0, "a re-pulled page of held tombstones must not commit");
    }

    #[test]
    fn a_carried_delete_below_a_restored_floor_is_history() {
        // `is_history` for a delete, and why it is not redundant with the
        // out-stamp check. The floor B restores is A's stamp, and since the
        // restore moves B's clock past it, no document B writes afterwards can sit
        // below it (it did, when nothing on this route moved the clock, and this
        // test reached the state by writing one). The state is built by hand now:
        // a live document below the floor, as a store that was written before the
        // floor was restored (or by a build before the clock rule) can hold, and a
        // delete of it from a peer, stamped above the document and below the floor.
        // The delete out-stamps the document; the collection's tombstone or its
        // floor turns it away, which is what the entries route does with it too.
        // (The floor alone is pinned by the test after this one.)
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let ahead = Stamp::new(
            Hlc::new(crate::physical_now_ms() + 60_000, 0),
            NodeId::from_bytes([9; 16]),
            Epoch::ZERO,
        );
        a.witness_processed(&ahead).unwrap();
        a.create_collection("shop", "orders").unwrap();
        a.drop_collection("shop", "orders").unwrap();
        a.create_collection("shop", "orders").unwrap();
        transfer(&b, &a);
        transfer(&c, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        let cc = c.get_collection("shop", "orders").unwrap();
        let floor = cb.incarnation_floor.expect("the fixture must restore a floor");

        let below = crate::physical_now_ms();
        let document = Stamp::new(Hlc::new(below, 0), c.node_id(), c.epoch());
        let delete = Stamp::new(Hlc::new(below + 1, 0), c.node_id(), c.epoch());
        assert!(delete.hlc < floor, "premise: both sit below the floor");
        {
            let txn = b.begin_write(crate::engine::WriterHolder::Write).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": 1i64 }).unwrap();
            let record = kimmy_core::DocRecord::live(document, body);
            crate::live_count::put_record(
                &txn,
                &mut docs,
                cb.id.0,
                &crate::docs::doc_key(&DocId::Int64(1)).unwrap(),
                &codec::encode_doc_record(&record),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        }
        assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some(), "premise: B holds it");

        // C's page, with the delete C made restamped to sit below the floor. C's
        // coverage names it: it is below C's own newest stamp.
        c.insert(&cc, doc! { "_id": 1 }).unwrap();
        assert!(c.delete(&cc, &DocId::Int64(1)).unwrap());
        let mut page = c.snapshot_page(None, None).unwrap();
        page.deleted_documents.first_mut().expect("C's page carries the delete").stamp = delete;

        b.apply_snapshot_page(c.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();
        assert!(
            b.get(&cb, &DocId::Int64(1)).unwrap().is_some(),
            "a delete below the standing life's floor is history, though it out-stamps"
        );
    }

    #[test]
    fn a_carried_delete_at_the_floor_is_history_though_it_outranks_the_tombstone() {
        // The floor half of `is_history` for a delete, with the tombstone half unable
        // to account for it (as the document test above does for a document): the
        // delete is stamped in the same millisecond as the drop by a node sorting
        // above the one that stamped it, so it sorts after the tombstone as a `Stamp`
        // and only the floor, an `Hlc` and not strict, turns it away. A document
        // below it that the delete out-stamps is held, as a store written before the
        // restore moved the clock can hold one.
        let (b, _db) = engine();
        let (low, high) = tied_nodes();
        let tie = Hlc::new(1, 0);
        let id = CollectionId::derive("shop", "orders");
        b.record_collection_drop(id, Stamp::new(tie, low, Epoch::ZERO)).unwrap();
        let cb = b.create_collection("shop", "orders").unwrap();
        assert_eq!(cb.incarnation_floor, Some(tie));
        let delete = Stamp::new(tie, high, Epoch::ZERO);
        assert!(delete > Stamp::new(tie, low, Epoch::ZERO), "the tombstone cannot turn it away");
        {
            let txn = b.begin_write(crate::engine::WriterHolder::Write).unwrap();
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            let body = bson::serialize_to_vec(&doc! { "_id": 1i64 }).unwrap();
            let record =
                kimmy_core::DocRecord::live(Stamp::new(Hlc::new(0, 5), low, Epoch::ZERO), body);
            crate::live_count::put_record(
                &txn,
                &mut docs,
                id.0,
                &crate::docs::doc_key(&DocId::Int64(1)).unwrap(),
                &codec::encode_doc_record(&record),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
        }
        let mut versions = VersionVector::new();
        versions.insert(kimmy_core::Origin::new(high, kimmy_core::Epoch::ZERO), tie);
        let page = SnapshotPage {
            collections: Vec::new(),
            documents: Vec::new(),
            next: None,
            versions,
            dropped: None,
            dropped_collections: Vec::new(),
            deleted_documents: vec![SnapshotTombstone {
                collection: id,
                key: crate::docs::doc_key(&DocId::Int64(1)).unwrap(),
                stamp: delete,
                meta: None,
                id: None,
            }],
            dropped_indexes: Vec::new(),
            tombstone_horizon: None,
            register: None,
            carried: Vec::new(),
            dropped_database: None,
            register_answer: None,
        };
        b.apply_snapshot_page(no_sender(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();
        assert!(
            b.get(&cb, &DocId::Int64(1)).unwrap().is_some(),
            "a delete at the floor is history, though it sorts above the tombstone"
        );
    }

    #[test]
    fn a_delete_applied_mid_pull_is_released_when_its_entry_arrives_in_position() {
        // ADR-167's held-delete residual, closed (ADR-169). A carried delete is
        // appended under `Position::Hold` and marked held. When the same
        // `Delete` then reaches B by entries its stamp equals the tombstone's,
        // so it is superseded -- and until ADR-169 that left the mark, and B
        // held the entry above the vector it advertises, withheld from every
        // member pulling entries from B. Arriving in position now releases the
        // mark and raises the vectors over it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        assert!(a.delete(&ca, &DocId::Int64(0)).unwrap());

        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some() && !first.deleted_documents.is_empty());
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        assert!(b.held_len().unwrap() > 0, "the fixture must hold the delete as state first");
        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        b.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .unwrap();

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.get(&cb, &DocId::Int64(0)).unwrap().is_none());
        let delete = b
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .find(|e| e.kind == OpKind::Delete && e.doc_id == Some(DocId::Int64(0)))
            .expect("B holds the Delete");
        assert!(
            delete.stamp.hlc <= b.version_vector().unwrap().get(a.origin()),
            "arrived in position: B now advertises it"
        );
        assert_eq!(b.held_len().unwrap(), 0, "and holds nothing as state");
        let deletes = b
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .iter()
            .filter(|e| e.kind == OpKind::Delete)
            .count();
        assert_eq!(deletes, 1, "released, not appended a second time");
    }

    #[test]
    fn a_held_snapshot_document_is_released_when_its_entry_arrives_in_position() {
        // ADR-160's own direction. Snapshot documents are appended under
        // `Hold`; a pull interrupted after its first page leaves them held,
        // above the servable vector, and ADR-160 says the entries path
        // releases them when it appends the same key in position. It did not:
        // the equal stamp superseded the entry first. It does now, and a
        // reopen -- the rebuild that skips held entries -- agrees.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let b = Engine::open(&path).unwrap();
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some());
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        assert!(held >= SNAPSHOT_PAGE, "the fixture must hold a page as state: {held}");
        let before_events = b.read_arrival_from(0, 100_000).unwrap().len();

        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        b.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .unwrap();

        assert_eq!(b.held_len().unwrap(), 0, "every held document arrived in position");
        let theirs = a.version_vector().unwrap().get(a.origin());
        assert_eq!(b.version_vector().unwrap().get(a.origin()), theirs);
        // Released, not re-appended: no document the page carried gains a second
        // arrival, so a resumed change stream replays nothing twice. What does
        // arrive is what the page did not carry -- the last document, and the
        // collection's creation, which a snapshot restores without logging.
        let carried: std::collections::BTreeSet<_> =
            first.documents.iter().map(|d| d.id.clone()).collect();
        let arrived = b.read_arrival_from(before_events as u64, 100_000).unwrap();
        assert!(
            arrived.iter().all(|e| e.doc_id.as_ref().is_none_or(|id| !carried.contains(id))),
            "a held document gained a second arrival: {arrived:?}"
        );
        assert!(!arrived.is_empty(), "the documents the page did not carry still arrive");

        drop(b);
        let b = Engine::open(&path).unwrap();
        assert_eq!(b.version_vector().unwrap().get(a.origin()), theirs, "a reopen agrees");
    }

    #[test]
    fn a_held_document_above_the_requesters_position_is_still_served_and_released() {
        // ADR-171 against ADR-169. A window served to a peer passes over what
        // the peer's witnessed vector covers. A held snapshot document is not
        // covered -- `Hold` raises neither vector -- so it sits above that
        // vector, is served, and is released as ADR-169 says. The fixture is
        // the busy sender: a whole-database grant is the first page's vector,
        // so the sender's entry at the grant is passed over, and a document
        // written behind the cursor sits above it, held.
        let (a, _da) = sender_of_two_pages();
        let ca = a.get_collection("shop", "orders").unwrap();
        let (b, _db) = engine();
        let mut progress = SnapshotProgress::whole_database();
        let first = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        a.insert(&ca, doc! { "_id": 99_999 }).unwrap();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert!(b.held_len().unwrap() > 0, "the fixture must hold a document above the grant");

        let held = b.witnessed_vector().unwrap();
        let from = held.behind(&a.version_vector().unwrap()).expect("B trails A by the late write");
        let whole = a.entries_for_peer(from, usize::MAX, crate::WalkScope::Background).unwrap();
        let window = a
            .entries_for_peer_holding(from, usize::MAX, Some(&held), crate::WalkScope::Background)
            .unwrap();
        assert!(
            window.entries.len() < whole.entries.len(),
            "the fixture must make the skip pass over something: {} of {}",
            window.entries.len(),
            whole.entries.len()
        );
        assert!(window.exhausted);
        b.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .unwrap();

        assert_eq!(b.held_len().unwrap(), 0, "the held document was served and released");
        assert!(b.get(&ca, &DocId::Int64(99_999)).unwrap().is_some());
        assert_eq!(
            b.version_vector().unwrap().get(a.origin()),
            a.version_vector().unwrap().get(a.origin())
        );
    }

    #[test]
    fn a_held_entry_at_or_below_the_members_witnessed_position_is_released_by_its_span() {
        // ADR-171's residual against ADR-169, and ADR-172's closure of it. R has
        // a hole on A's origin: its witnessed vector covers S, A's last write,
        // and S is not in R's oplog. A scoped repair brings S under `Hold`: a
        // mark, and neither vector raised, so R's servable vector stops below S.
        // A second origin, B, then holds R's threshold below S: the quiet-origin
        // shape a roll produces.
        //
        // Before ADR-171 that window re-served S and ADR-169 released the mark.
        // Under ADR-171 alone S is covered by R's witnessed vector and passed
        // over, which is what a request naming no spans still gets, from a
        // requester that predates ADR-172. The last half names R's span, and S
        // is served and released.
        let pause = || std::thread::sleep(std::time::Duration::from_millis(3));
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (r, _dr) = engine();

        let cb = b.create_collection("shop", "bees").unwrap();
        b.insert(&cb, doc! { "_id": "b1" }).unwrap();
        let from_b =
            b.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        a.apply_batch(&from_b.entries).unwrap();
        r.apply_peer_batch(&b.version_vector().unwrap(), &from_b.entries, from_b.scanned_to, true)
            .unwrap();
        pause();

        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": "a0" }).unwrap();
        pause();
        a.insert(&ca, doc! { "_id": "s" }).unwrap();
        let s = a.version_vector().unwrap().get(a.origin());
        let is_s = |e: &OplogEntry| e.stamp.node == a.node_id() && e.stamp.hlc == s;

        // R takes A's history with S missing from the window, and the window's
        // exhaustion covers it anyway: the hole.
        let history =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        let holed: Vec<OplogEntry> = history.entries.iter().filter(|e| !is_s(e)).cloned().collect();
        assert_eq!(holed.len() + 1, history.entries.len());
        r.apply_peer_batch(&a.version_vector().unwrap(), &holed, history.scanned_to, true).unwrap();
        let cr = r.get_collection("shop", "orders").unwrap();
        assert!(r.get(&cr, &DocId::String("s".into())).unwrap().is_none());
        assert!(r.witnessed_vector().unwrap().get(a.origin()) >= s, "the hole: S is covered");

        let mut progress = SnapshotProgress::of_collection(ca.id);
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                r.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert!(r.get(&cr, &DocId::String("s".into())).unwrap().is_some(), "the repair brought S");
        assert_eq!(r.held_len().unwrap(), 1, "and holds it as state");
        assert!(r.version_vector().unwrap().get(a.origin()) < s, "R advertises A below S");

        pause();
        b.insert(&cb, doc! { "_id": "b2" }).unwrap();
        a.apply_batch(
            &b.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background)
                .unwrap()
                .entries,
        )
        .unwrap();
        let theirs = a.version_vector().unwrap();
        let held = r.witnessed_vector().unwrap();
        let from = held.behind(&theirs).expect("R trails A on B's origin");
        assert!(from < s, "B's origin holds R's threshold below S");

        let window = a
            .entries_for_peer_holding(from, usize::MAX, Some(&held), crate::WalkScope::Background)
            .unwrap();
        assert!(!window.entries.iter().any(is_s), "S is passed over");
        r.apply_peer_batch(&theirs, &window.entries, window.scanned_to, true).unwrap();
        assert_eq!(r.held_len().unwrap(), 1, "without a span, the mark stays");
        assert!(
            r.version_vector().unwrap().get(a.origin()) < s,
            "and R still advertises A below S"
        );

        // R names what it holds as state below its position (ADR-172), and is
        // no longer behind A on anything.
        let held = r.witnessed_vector().unwrap();
        assert!(held.behind(&theirs).is_none());
        let spans = r.held_ranges_covered_by(&held).unwrap();
        assert_eq!(
            spans,
            vec![crate::sync::MarkedRange { origin: a.origin(), from: s, through: s }]
        );
        let marked = a
            .entries_for_peer_marked(
                s,
                usize::MAX,
                Some(&held),
                &spans,
                crate::WalkScope::Background,
            )
            .unwrap();
        assert!(
            marked.entries.len() == 1 && is_s(&marked.entries[0]),
            "S alone is served: {:?}",
            marked.entries
        );
        r.apply_peer_batch(&theirs, &marked.entries, marked.scanned_to, marked.exhausted).unwrap();
        assert_eq!(r.held_len().unwrap(), 0, "arriving in a window releases it");
        assert_eq!(r.version_vector().unwrap().get(a.origin()), s);
        assert!(r.held_ranges_covered_by(&r.witnessed_vector().unwrap()).unwrap().is_empty());
    }

    #[test]
    fn a_marked_span_serves_the_marked_range_and_not_the_origins_history_above_it() {
        // ADR-172's bound. R holds ten of A's writes as state, from the middle
        // of four windows' worth of A's history, and is behind A on nothing.
        // Serving from the lowest mark up to R's position would re-serve the
        // drain ADR-171 removed; the span serves the ten.
        let (a, _da) = engine();
        let (r, _dr) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        let busy = 4 * 1024 + 100;
        a.insert_many(&ca, (0..busy).map(|i| doc! { "_id": i as i64 }).collect()).unwrap();
        let history =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        let hole: std::collections::BTreeSet<DocId> = (2_000..2_010).map(DocId::Int64).collect();
        let holed: Vec<OplogEntry> = history
            .entries
            .iter()
            .filter(|e| e.doc_id.as_ref().is_none_or(|id| !hole.contains(id)))
            .cloned()
            .collect();
        assert_eq!(holed.len() + hole.len(), history.entries.len());
        r.apply_peer_batch(&a.version_vector().unwrap(), &holed, history.scanned_to, true).unwrap();
        let mut progress = SnapshotProgress::of_collection(ca.id);
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            // 36 = 4 x 9, the most measured
            crate::test_pull::counted(
                &mut pages_applied,
                36,
                r.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
            );
        }
        assert_eq!(r.held_len().unwrap(), hole.len(), "the repair holds the ten as state");

        let held = r.witnessed_vector().unwrap();
        assert!(held.behind(&a.version_vector().unwrap()).is_none(), "R is behind A on nothing");
        let spans = r.held_ranges_covered_by(&held).unwrap();
        assert_eq!(spans.len(), 1, "{spans:?}");
        let from_floor = a
            .entries_for_peer(spans[0].from, usize::MAX, crate::WalkScope::Background)
            .unwrap()
            .entries
            .len();
        let window = a
            .entries_for_peer_marked(
                spans[0].from,
                1024,
                Some(&held),
                &spans,
                crate::WalkScope::Background,
            )
            .unwrap();
        eprintln!(
            "span of {} marks: {} entries served; from the floor to R's position: {from_floor}",
            hole.len(),
            window.entries.len()
        );
        assert!(from_floor > 2_000, "the fixture must put a long history above the floor");
        assert_eq!(
            window.entries.len(),
            hole.len(),
            "the span's entries, not the {from_floor} from its floor to R's position"
        );
        assert!(window.exhausted, "one pull");
        r.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .unwrap();
        assert_eq!(r.held_len().unwrap(), 0, "every mark is released");

        // A request naming no spans is served exactly as ADR-171 serves it.
        assert_eq!(
            a.entries_for_peer_marked(
                spans[0].from,
                1024,
                Some(&held),
                &[],
                crate::WalkScope::Background
            )
            .unwrap(),
            a.entries_for_peer_holding(
                spans[0].from,
                1024,
                Some(&held),
                crate::WalkScope::Background
            )
            .unwrap()
        );
    }

    #[test]
    fn an_entry_re_delivered_out_of_position_keeps_its_mark() {
        // The release is for an entry arriving as HISTORY. The same page pulled
        // again is still state, in key order, and must leave the marks and the
        // vectors where they were.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        let servable = b.version_vector().unwrap();

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();

        assert_eq!(b.held_len().unwrap(), held, "re-pulled as state, still held");
        assert_eq!(b.version_vector().unwrap(), servable, "and no vector moved");
    }

    #[test]
    fn a_mark_whose_entry_is_gone_releases_nothing_over_it() {
        // `release_held_in_position` raises the vectors only over an entry the
        // oplog still holds. A mark can outlive its entry -- a rewind removes
        // oplog rows directly -- and raising over an entry this node does not
        // hold would claim a window it cannot serve. The window here ends at
        // the held entry, and is not exhausted, so no later append and no
        // coverage merge can raise the vector past it on the test's behalf.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        // The newest held document's entry: remove its oplog row, keep the mark.
        let held = first.documents.iter().map(|d| d.stamp).max().unwrap();
        {
            let db = b.db();
            let txn = db.begin_write().unwrap();
            let key = codec::oplog_key(&held);
            txn.open_table(tables::OPLOG).unwrap().remove(key.as_slice()).unwrap();
            txn.commit().unwrap();
        }
        let before = b.version_vector().unwrap().get(a.origin());
        assert!(before < held.hlc, "the fixture must not already cover the held entry");

        // Everything up to and including the held entry, in a window, not
        // exhausted, introduced at exactly that stamp.
        let entries: Vec<_> = a
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.stamp.hlc <= held.hlc)
            .collect();
        let mut theirs = VersionVector::new();
        theirs.observe(held);
        b.apply_peer_batch(&theirs, &entries, held.hlc, false).unwrap();

        let below_held: Hlc = entries
            .iter()
            .filter(|e| e.stamp != held && e.stamp.node == held.node)
            .map(|e| e.stamp.hlc)
            .max()
            .unwrap_or(Hlc::ZERO);
        let after = b.version_vector().unwrap().get(a.origin());
        assert!(
            after < held.hlc,
            "no vector raised over an entry the oplog does not hold: {after:?} vs {held:?} \
             (entries below it reach {below_held:?})"
        );
    }

    #[test]
    fn a_held_delete_whose_tombstone_retention_collected_is_released_through_the_append() {
        // The existing-key branch, reached (found by review). Retention at equal
        // ages, which the config allows, collects the held delete's tombstone
        // but keeps its entry as the oplog's newest; the re-delivered `Delete`
        // then WINS at its key rather than being superseded, meets its own
        // entry in the oplog, and must release it there. The first form of this
        // release reopened the oplog table already open on the transaction, and
        // redb's refusal failed the whole batch -- every later round too.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        assert!(a.delete(&ca, &DocId::Int64(0)).unwrap());
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        assert!(b.held_len().unwrap() > 0);
        let delete = a
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .find(|e| e.kind == OpKind::Delete)
            .unwrap();
        let later = crate::engine::physical_now_ms() + 10 * 86_400_000;
        let gc = b.collect_garbage_at(later, crate::gc::RetentionPolicy::new(1, 1)).unwrap();
        assert!(gc.tombstones_removed >= 1, "{gc:?}");
        assert!(
            b.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
                .unwrap()
                .iter()
                .any(|e| e.stamp == delete.stamp),
            "the held Delete is the newest entry and is kept"
        );
        assert_eq!(b.held_len().unwrap(), 1, "only the Delete's mark is left");
        assert!(b.version_vector().unwrap().get(a.origin()) < delete.stamp.hlc);

        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        assert_eq!(b.held_marks_released(), 0, "nothing released before the window");
        b.apply_peer_batch(&a.version_vector().unwrap(), &window.entries, window.scanned_to, true)
            .expect("the batch must not fail on the release");
        assert_eq!(b.held_len().unwrap(), 0, "released through append_oplog_at's existing key");
        assert!(b.version_vector().unwrap().get(a.origin()) >= delete.stamp.hlc);
        assert_eq!(b.held_marks_released(), 1, "and counted, once, from that branch");
    }

    #[test]
    fn a_held_mark_released_by_a_window_is_counted_once_on_commit() {
        // ADR-169's addendum, the superseded branch: every held snapshot
        // document arrives in a window contiguous from B's position, its record
        // is already at that stamp, and its mark is released. One count per
        // released entry -- and a second delivery of the same window finds no
        // mark and adds nothing.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some(), "the fixture must leave the pull unfinished");
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        assert!(held >= SNAPSHOT_PAGE, "the fixture must hold a page as state: {held}");
        assert_eq!(b.held_marks_released(), 0);

        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        let theirs = a.version_vector().unwrap();
        let outcome =
            b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, true).unwrap();
        assert_eq!(outcome.deferred, 0, "nothing in this window is the race");
        assert_eq!(b.held_len().unwrap(), 0, "every held document was released");
        assert_eq!(b.held_marks_released(), held as u64, "one count per released entry");

        b.apply_peer_batch(&theirs, &window.entries, window.scanned_to, true).unwrap();
        assert_eq!(b.held_marks_released(), held as u64, "a second delivery releases nothing");
    }

    #[test]
    fn a_window_that_defers_every_entry_counts_no_release() {
        // The race `beyond_advertised` has always counted (ADR-148), which the
        // release must not be confused with: a window introduced by a vector
        // below every entry it carries leaves them all, so nothing is taken,
        // nothing held is released, and the release counter does not move.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        assert!(held > 0, "the fixture must hold something a release could count");

        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        let outcome = b
            .apply_peer_batch(
                &kimmy_core::VersionVector::new(),
                &window.entries,
                window.scanned_to,
                false,
            )
            .unwrap();
        assert!(!window.entries.is_empty());
        assert_eq!(outcome.deferred, window.entries.len(), "every entry took the race path");
        assert_eq!(b.held_len().unwrap(), held, "and nothing was released");
        assert_eq!(b.held_marks_released(), 0, "so nothing is counted");
    }

    #[test]
    fn a_window_releases_nothing_above_the_vector_that_introduced_it() {
        // The contiguity premise against deferral (found by review to hold). An
        // entry above the vector a peer introduced its window with is deferred,
        // not taken, so no held entry above that vector is released and no
        // vector rises past it -- and that holds per stamp, whatever order the
        // window arrives in.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        let mut stamps: Vec<_> = first.documents.iter().map(|d| d.stamp.hlc).collect();
        stamps.sort();
        let mid = stamps[stamps.len() / 2];
        let above = stamps.iter().filter(|h| **h > mid).count();
        let mut theirs = kimmy_core::VersionVector::new();
        theirs.insert(a.origin(), mid);
        let window =
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap();
        let outcome = b
            .apply_peer_batch(&theirs, &window.entries, window.scanned_to, window.exhausted)
            .unwrap();
        assert!(outcome.deferred > 0);
        assert!(b.version_vector().unwrap().get(a.origin()) <= mid, "raised past a deferral");
        assert!(b.witnessed_vector().unwrap().get(a.origin()) <= mid);
        assert_eq!(b.held_len().unwrap(), above, "held {held}, released at or below mid only");

        let mut reversed = window.entries.clone();
        reversed.reverse();
        let (c, _dc) = engine();
        c.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        c.apply_peer_batch(&theirs, &reversed, window.scanned_to, false).unwrap();
        assert!(c.version_vector().unwrap().get(a.origin()) <= mid, "and in reverse order too");
    }

    #[test]
    fn an_entry_re_delivered_outside_a_window_keeps_its_mark() {
        // The contiguity premise, pinned (ADR-169). Only a window a peer served
        // from this node's own position vouches that an entry arrived as
        // history. The same entries applied with no window behind them -- a
        // bare `apply_batch`, a hand-applied `apply_remote` -- could be a gap
        // in stamp order, so they release nothing and raise no vector over a
        // held entry.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        let held = b.held_len().unwrap();
        assert!(held > 0);
        let held_stamp = first.documents[0].stamp;
        // Exactly the entries the page holds, and nothing that would append.
        let carried: Vec<_> = a
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .into_iter()
            .filter(|e| e.doc_id.is_some() && first.documents.iter().any(|d| d.stamp == e.stamp))
            .collect();
        let before = b.version_vector().unwrap().get(a.origin());
        assert!(before < held_stamp.hlc, "the fixture must not already cover the held entries");

        b.apply_batch(&carried).unwrap();
        assert_eq!(b.held_len().unwrap(), held, "no window, no release");
        assert_eq!(
            b.version_vector().unwrap().get(a.origin()),
            before,
            "and no vector raised over a held entry"
        );

        let cb = b.get_collection("shop", "orders").unwrap();
        let one = carried.iter().find(|e| e.stamp == held_stamp).expect("the held entry");
        b.apply_remote(&cb, one).unwrap();
        assert_eq!(b.held_len().unwrap(), held, "nor from a hand-applied entry");
    }

    #[test]
    fn a_receiver_that_never_held_the_document_carries_the_delete_on() {
        // B never held the document, so there is nothing for B to delete, but it records
        // the tombstone the page named (ADR-228). C, which did hold the document, then
        // catches up from B, and B's walk carries it.
        let (a, _da) = engine();
        let (b, _db) = engine();
        let (c, _dc) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        transfer(&c, &a);
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());

        transfer(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)), "B records the tombstone");

        transfer(&c, &b);
        let cc = c.get_collection("shop", "orders").unwrap();
        assert!(c.get(&cc, &DocId::Int64(2)).unwrap().is_none(), "and C loses the document");
        assert!(c.get(&cc, &DocId::Int64(1)).unwrap().is_some());
    }

    // -----------------------------------------------------------------------
    // A delete a member never held (ADR-228)
    // -----------------------------------------------------------------------

    /// `a` holding documents 1 and 2 with an index on `x`, then deleting 2; `b` having
    /// taken `a`'s snapshot, so it holds a bare tombstone for 2 and no `Delete` entry.
    /// Returns `a`'s entries, which are what owes `b` the entry.
    #[allow(clippy::type_complexity)]
    fn a_member_holding_a_bare_tombstone()
    -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir, CollectionMeta, Vec<OplogEntry>) {
        let (a, da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        a.insert(&ca, doc! { "_id": 1, "x": 1 }).unwrap();
        a.insert(&ca, doc! { "_id": 2, "x": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let entries = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        let (b, db) = engine();
        transfer(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)), "premise: the bare tombstone");
        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 0, "premise: and no entry");
        (a, da, b, db, cb, entries)
    }

    /// A delete a snapshot page carries is recorded through
    /// `put_bare_tombstone`, so the digest row knows no oplog entry stands
    /// behind it: `bare_max` holds its stamp, and the row equals a walk.
    #[test]
    fn a_carried_delete_raises_the_bare_maximum_of_the_digest_row() {
        let (a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();
        let row = b.digest_row(cb.id).unwrap().expect("a row");
        assert_eq!(
            row.bare_max.get(&delete.stamp.origin()),
            Some(&delete.stamp.hlc),
            "the bare tombstone is not in bare_max: {row:?}"
        );
        crate::live_count::test_support::assert_digests_exact(&b, "a carried delete");
        // The entry arriving later makes it a tombstone with an entry behind
        // it; bare_max, which never falls, still holds the stamp.
        b.apply_batch(&entries).unwrap();
        crate::live_count::test_support::assert_digests_exact(&b, "the entry that came for it");
        drop(a);
    }

    fn index_entries(engine: &Engine) -> usize {
        let txn = engine.db().begin_read().unwrap();
        txn.open_table(tables::INDEX_ENTRIES).unwrap().iter().unwrap().count()
    }

    fn arrivals(engine: &Engine) -> usize {
        let txn = engine.db().begin_read().unwrap();
        txn.open_table(tables::OPLOG_ARRIVAL).unwrap().iter().unwrap().count()
    }

    fn delete_events(
        rx: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<OplogEntry>>,
    ) -> usize {
        let mut n = 0;
        while let Ok(entry) = rx.try_recv() {
            if entry.kind == OpKind::Delete && entry.doc_id == Some(DocId::Int64(2)) {
                n += 1;
            }
        }
        n
    }

    #[test]
    fn the_bare_tombstone_writes_no_count_index_entry_or_event() {
        let (a, _da, b, _db, cb, _entries) = a_member_holding_a_bare_tombstone();
        assert_eq!(
            b.count(&cb, crate::WalkScope::Request).unwrap(),
            1,
            "the count is the live set"
        );
        assert_eq!(
            index_entries(&b),
            index_entries(&a),
            "no index maintenance for a key never held"
        );

        let (b2, _d) = engine();
        let mut rx = b2.subscribe();
        transfer(&b2, &a);
        assert_eq!(delete_events(&mut rx), 0, "nothing is published for the bare tombstone");
    }

    #[test]
    fn an_equal_stamp_delete_appends_the_entry_a_bare_tombstone_lacks_and_publishes_it_once() {
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let mut rx = b.subscribe();
        let live_before = b.count(&cb, crate::WalkScope::Request).unwrap();

        b.apply_batch(&entries).unwrap();

        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 1, "the entry is appended");
        assert_eq!(delete_events(&mut rx), 1, "and published once");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), live_before);
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)));

        let rows = arrivals(&b);
        b.apply_batch(&entries).unwrap();
        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 1, "a re-delivery appends nothing");
        assert_eq!(arrivals(&b), rows, "and adds no second arrival row");
        assert_eq!(delete_events(&mut rx), 0, "nor publishes");
    }

    #[test]
    fn the_append_for_an_owed_delete_is_not_made_below_retentions_record_for_the_origin() {
        let (a, _da, b, _db, _cb, entries) = a_member_holding_a_bare_tombstone();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();
        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        crate::engine::raise_version(&txn, tables::OPLOG_COLLECTED, &delete.stamp).unwrap();
        txn.commit().unwrap();

        b.apply_batch(&entries).unwrap();

        assert_eq!(
            deletes_in_oplog(&b, &DocId::Int64(2)),
            0,
            "retention took it; it is not rebuilt"
        );
        let _ = a;
    }

    #[test]
    fn a_delete_under_hold_is_never_appended_for_an_equal_stamp() {
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();
        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        let applied =
            b.apply_remote_in_txn(&txn, &cb, delete, crate::engine::Position::Hold).unwrap();
        assert!(matches!(applied, RemoteApplied::Superseded { .. }), "{applied:?}");
        txn.commit().unwrap();
        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 0);
        assert_eq!(b.held_len().unwrap(), 0, "and no mark is left");
    }

    #[test]
    fn an_owed_delete_applied_in_a_window_raises_the_vectors_and_leaves_no_held_mark() {
        // A scoped repair gives `b` the bare tombstone and grants no coverage, so its
        // vectors are below the delete. A stale mark on the delete's key (what a rewind
        // can leave, `append_oplog_at`) must go with the append, or `Engine::open` would
        // later read the entry as held state.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let entries = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap().clone();
        let (b, _db) = engine();
        transfer_under(&b, &a, &mut SnapshotProgress::of_collection(ca.id));
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)), "premise: the bare tombstone");
        assert!(b.version_vector().unwrap().get(a.origin()) < delete.stamp.hlc, "premise: below");
        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        txn.open_table(tables::OPLOG_HELD)
            .unwrap()
            .insert(codec::oplog_key(&delete.stamp).as_slice(), ())
            .unwrap();
        txn.commit().unwrap();
        assert_eq!(b.held_len().unwrap(), 1, "premise: a mark on the key");

        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        let applied = b
            .apply_remote_in_txn(&txn, &cb, &delete, crate::engine::Position::pushed(b.origin()))
            .unwrap();
        assert!(matches!(applied, RemoteApplied::Applied { .. }), "{applied:?}");
        txn.commit().unwrap();

        assert_eq!(deletes_in_oplog(&b, &DocId::Int64(2)), 1, "in the oplog once");
        assert_eq!(b.held_len().unwrap(), 0, "no mark remains");
        assert!(b.version_vector().unwrap().get(a.origin()) >= delete.stamp.hlc, "vectors rose");
        assert!(b.witnessed_vector().unwrap().get(a.origin()) >= delete.stamp.hlc);
    }

    #[test]
    fn an_equal_stamp_entry_with_a_body_is_not_appended_over_a_tombstone() {
        // The guard on the kind: a stamp is one write on an honest feed, but a buggy or
        // corrupt one can put an insert at a tombstone's stamp. Appended, it would be
        // served onward as an insert contradicting the state here.
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();
        let forged = OplogEntry {
            stamp: delete.stamp,
            kind: OpKind::Insert,
            collection: cb.id,
            doc_id: Some(DocId::Int64(2)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 2, "x": 2 }).unwrap()),
            meta: None,
        };

        b.apply_batch(std::slice::from_ref(&forged)).unwrap();

        let held_at_the_stamp = b
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .iter()
            .filter(|e| e.stamp == delete.stamp)
            .count();
        assert_eq!(
            held_at_the_stamp, 0,
            "a body-carrying entry at a tombstone's stamp was appended"
        );
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_none());
    }

    /// `a` with documents spanning more than one page, `b` holding all of them live and
    /// then, after `a` deletes document 0, the first page of `a`'s snapshot: `b` holds
    /// document 0's delete as a held entry mark (it held the document), which an entry
    /// applied outside a window must not release.
    fn a_member_holding_a_delete_as_state()
    -> (Engine, Engine, Vec<OplogEntry>, tempfile::TempDir, tempfile::TempDir) {
        let (a, da) = engine();
        let (b, db) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..=(SNAPSHOT_PAGE as i64) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        transfer(&b, &a);
        assert!(a.delete(&ca, &DocId::Int64(0)).unwrap());
        let first = a.snapshot_page(None, None).unwrap();
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &first)
            .unwrap();
        assert!(b.held_len().unwrap() > 0, "premise: a held mark");
        let entries = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        (a, b, entries, da, db)
    }

    #[test]
    fn a_plain_raise_apply_of_the_delete_does_not_release_its_held_mark() {
        // Only a window contiguous from this node's position vouches that an entry
        // arrived as history (ADR-169); an `apply_batch` has none behind it.
        let (_a, b, entries, _da, _db) = a_member_holding_a_delete_as_state();
        let held = b.held_len().unwrap();

        b.apply_batch(&entries).unwrap();

        assert_eq!(b.held_len().unwrap(), held, "Raise must not release");
    }

    #[test]
    fn a_hold_apply_of_the_delete_does_not_release_its_held_mark() {
        let (_a, b, entries, _da, _db) = a_member_holding_a_delete_as_state();
        let held = b.held_len().unwrap();
        let cb = b.get_collection("shop", "orders").unwrap();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();

        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        b.apply_remote_in_txn(&txn, &cb, delete, crate::engine::Position::Hold).unwrap();
        txn.commit().unwrap();

        assert_eq!(b.held_len().unwrap(), held, "Hold must not release");
    }

    #[test]
    fn a_bare_tombstone_moves_the_clock_to_its_stamp() {
        // The recorded stamp is covered by the sender, so safe to witness: a later local
        // write must not be minted below it.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let (b, _db) = engine();
        let mut page = a.snapshot_page(None, None).unwrap();
        let far = Stamp::new(
            Hlc::new(crate::engine::physical_now_ms() + 60_000, 0),
            a.node_id(),
            a.epoch(),
        );
        page.deleted_documents[0].stamp = far;
        page.versions.insert(far.origin(), far.hlc);

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)), "premise");
        assert!(b.clock_last() >= far.hlc, "the clock did not move over the recorded stamp");
    }

    /// An entry as a feed could carry it at `stamp`, for the guards on what is appended.
    fn forged_at(
        stamp: Stamp,
        kind: OpKind,
        coll: &CollectionMeta,
        body: Option<Vec<u8>>,
    ) -> OplogEntry {
        OplogEntry {
            stamp,
            kind,
            collection: coll.id,
            doc_id: Some(DocId::Int64(2)),
            body,
            meta: None,
        }
    }

    fn entries_at(engine: &Engine, stamp: Stamp) -> usize {
        engine
            .read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .iter()
            .filter(|e| e.stamp == stamp)
            .count()
    }

    #[test]
    fn a_delete_carrying_a_body_at_the_tombstones_stamp_is_not_appended() {
        // Each of the two terms of the guard (a delete has no body; the kind is a delete)
        // answers a malformed entry the other lets through.
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let stamp = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap().stamp;
        let body = Some(bson::serialize_to_vec(&doc! { "_id": 2 }).unwrap());

        b.apply_batch(&[forged_at(stamp, OpKind::Delete, &cb, body)]).unwrap();

        assert_eq!(entries_at(&b, stamp), 0);
    }

    #[test]
    fn an_insert_without_a_body_at_the_tombstones_stamp_is_not_appended() {
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let stamp = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap().stamp;

        b.apply_batch(&[forged_at(stamp, OpKind::Insert, &cb, None)]).unwrap();

        assert_eq!(entries_at(&b, stamp), 0);
    }

    #[test]
    fn a_delete_older_than_the_tombstone_is_superseded_and_kept() {
        // An older delete from another origin meets a newer tombstone and loses, as any
        // entry would. The tombstone stands; the log keeps the loser, marked, and no
        // consumer is handed it (ADR-275). At the tombstone's OWN stamp only the delete
        // itself is appended: the tests above.
        let (_a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let tombstone = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap().stamp;
        let older =
            Stamp::new(tombstone.hlc.predecessor(), NodeId::from_bytes([5; 16]), Epoch::ZERO);

        b.apply_batch(&[forged_at(older, OpKind::Delete, &cb, None)]).unwrap();

        assert_eq!(entries_at(&b, older), 1);
        assert_eq!(
            crate::docs::record_stamp(&b, &cb, &DocId::Int64(2)).unwrap(),
            Some(tombstone),
            "the tombstone stands"
        );
        let delivered =
            b.entries_for_delivery(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        assert!(!delivered.entries.iter().any(|e| e.stamp == older), "handed to no consumer");
    }

    #[test]
    fn an_owed_delete_moves_the_clock_to_its_stamp() {
        // The tombstone is written without witnessing (as a store carrying one from an
        // earlier run would hold it); the entry that arrives for it is covered and
        // witnessed, so a later local write is minted above it.
        let (b, _db) = engine();
        let cb = b.create_collection("shop", "orders").unwrap();
        let far = Stamp::new(
            Hlc::new(crate::engine::physical_now_ms() + 60_000, 0),
            NodeId::from_bytes([6; 16]),
            Epoch::ZERO,
        );
        let key = crate::docs::doc_key(&DocId::Int64(2)).unwrap();
        let txn = b.begin_write(crate::engine::WriterHolder::Replication).unwrap();
        let mut docs = txn.open_table(tables::DOCS).unwrap();
        crate::live_count::put_record(
            &txn,
            &mut docs,
            cb.id.0,
            &key,
            &codec::encode_doc_record(&kimmy_core::DocRecord::tombstone(far)),
        )
        .unwrap();
        drop(docs);
        txn.commit().unwrap();
        assert!(b.clock_last() < far.hlc, "premise: the clock has not seen it");

        b.apply_batch(&[forged_at(far, OpKind::Delete, &cb, None)]).unwrap();

        assert_eq!(entries_at(&b, far), 1, "premise: the entry was appended");
        assert!(b.clock_last() >= far.hlc, "the clock did not move over the appended entry");
    }

    #[test]
    fn only_an_equal_stamp_tombstone_delete_reads_the_oplog_to_apply() {
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let entries = a.read_oplog_from(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap();
        let (b, _db) = engine();
        let before = crate::engine::owed_reads::count();

        b.apply_batch(&entries).unwrap();
        assert_eq!(
            crate::engine::owed_reads::count(),
            before,
            "new writes and a new delete read nothing"
        );
        b.apply_batch(&entries).unwrap();
        assert_eq!(
            crate::engine::owed_reads::count(),
            before + 2,
            "a re-delivery reads twice: the equal-stamp delete, and the one insert older than the tombstone, which \
             asks whether the log holds it before it is kept as lost. The insert at its record's own stamp does not"
        );
    }

    #[test]
    fn a_live_write_below_a_bare_or_appended_tombstone_still_loses() {
        let (a, _da, b, _db, cb, entries) = a_member_holding_a_bare_tombstone();
        let delete = entries.iter().find(|e| e.kind == OpKind::Delete).unwrap();
        let older =
            Stamp::new(delete.stamp.hlc.predecessor(), delete.stamp.node, delete.stamp.epoch);
        let write = OplogEntry {
            stamp: older,
            kind: OpKind::Insert,
            collection: cb.id,
            doc_id: Some(DocId::Int64(2)),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 2, "x": 2 }).unwrap()),
            meta: None,
        };

        // By entries, against the bare tombstone and then against the appended one.
        b.apply_batch(std::slice::from_ref(&write)).unwrap();
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_none(), "bare");
        b.apply_batch(&entries).unwrap();
        b.apply_batch(std::slice::from_ref(&write)).unwrap();
        assert!(b.get(&cb, &DocId::Int64(2)).unwrap().is_none(), "appended");

        // By page: a sender still holding the live document at the lower stamp.
        let (c, _dc) = engine();
        transfer(&c, &a);
        let mut page = a.snapshot_page(None, None).unwrap();
        page.documents.push(SnapshotDoc {
            collection: cb.id,
            id: DocId::Int64(2),
            body: Some(bson::serialize_to_vec(&doc! { "_id": 2, "x": 2 }).unwrap()),
            meta: None,
            stamp: older,
        });
        let cc = c.get_collection("shop", "orders").unwrap();
        c.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();
        assert!(c.get(&cc, &DocId::Int64(2)).unwrap().is_none(), "by page");
    }

    /// Turned over in 0.62.0 (fault 14; ADR-163's addendum): a document's carried delete is taken whether or not the
    /// sender's coverage names its stamp. It was "is not recorded".
    #[test]
    fn a_carried_delete_the_senders_coverage_does_not_name_is_recorded() {
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let (b, _db) = engine();
        let mut page = a.snapshot_page(None, None).unwrap();
        let stamp = page.deleted_documents[0].stamp;
        page.versions.insert(stamp.origin(), stamp.hlc.predecessor());

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(
            holds_tombstone(&b, &cb, &DocId::Int64(2)),
            "the uncovered carried delete is recorded"
        );
    }

    #[test]
    fn a_carried_delete_is_recorded_only_over_nothing_or_an_older_tombstone() {
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for id in 1..=3 {
            a.insert(&ca, doc! { "_id": id }).unwrap();
        }
        // 1: the receiver holds it live, so the ordinary replicated delete takes it;
        // 2: it holds a newer tombstone, which stays; 3: it holds an older tombstone,
        // which the newer delete replaces. (Over nothing is the case every other test
        // here is built on.)
        let (b, _db) = engine();
        transfer(&b, &a);
        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(b.delete(&cb, &DocId::Int64(3)).unwrap());
        for id in [1, 2, 3] {
            assert!(a.delete(&ca, &DocId::Int64(id)).unwrap());
        }
        let newer_than_a = |engine: &Engine, id: i64| {
            let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
            let txn = engine.begin_write(crate::engine::WriterHolder::Replication).unwrap();
            let stamp = Stamp::new(
                Hlc::new(crate::engine::physical_now_ms() + 10_000, 0),
                NodeId::from_bytes([9; 16]),
                Epoch::ZERO,
            );
            let record = kimmy_core::DocRecord::tombstone(stamp);
            let mut docs = txn.open_table(tables::DOCS).unwrap();
            crate::live_count::put_record(
                &txn,
                &mut docs,
                cb.id.0,
                &key,
                &codec::encode_doc_record(&record),
            )
            .unwrap();
            drop(docs);
            txn.commit().unwrap();
            stamp
        };
        let held_two = newer_than_a(&b, 2);

        transfer(&b, &a);

        let stamp_of = |id: i64| {
            let txn = b.db().begin_read().unwrap();
            let docs = txn.open_table(tables::DOCS).unwrap();
            let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
            let raw = docs.get((cb.id.0, key.as_slice())).unwrap().unwrap();
            codec::decode_doc_record(raw.value()).unwrap()
        };
        assert_eq!(stamp_of(2).stamp, held_two, "a newer tombstone is kept");
        assert!(!stamp_of(3).is_live(), "and the older one is replaced by the newer delete");
        let page = a.snapshot_page(None, None).unwrap();
        let carried = page
            .deleted_documents
            .iter()
            .find(|t| t.key == crate::docs::doc_key(&DocId::Int64(3)).unwrap());
        assert_eq!(stamp_of(3).stamp, carried.unwrap().stamp);
    }

    #[test]
    fn a_page_that_only_records_bare_tombstones_commits_them() {
        // The tombstone has nothing to publish, so it is not among the page's applied
        // documents; a page whose only write it is must still commit, or the delete
        // is dropped with the transaction (a later page of a pull, a scoped repair).
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 2 }).unwrap();
        assert!(a.delete(&ca, &DocId::Int64(2)).unwrap());
        let (b, _db) = engine();
        let mut page = a.snapshot_page(None, None).unwrap();
        // The collection's definition first, as an earlier page of the pull gave it.
        b.apply_snapshot_page(
            a.node_id(),
            &mut SnapshotProgress::of_collection(ca.id),
            &SnapshotPage { deleted_documents: Vec::new(), documents: Vec::new(), ..page.clone() },
        )
        .unwrap();
        page.documents.clear();
        assert!(!page.deleted_documents.is_empty(), "premise");
        let before = b.commits();

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(ca.id), &page)
            .unwrap();

        let cb = b.get_collection("shop", "orders").unwrap();
        assert!(holds_tombstone(&b, &cb, &DocId::Int64(2)), "the tombstone survived the page");
        assert!(b.commits() > before);
    }

    #[test]
    fn a_bare_tombstone_for_a_key_that_never_existed_is_collected_too() {
        // An orphan: a key no document was ever stored under, which nothing will ever
        // match. It is an ordinary tombstone and goes at tombstone retention.
        let (a, _da, b, _db, cb, _entries) = a_member_holding_a_bare_tombstone();
        let orphan = DocId::Int64(777);
        let mut page = a.snapshot_page(None, None).unwrap();
        for t in &mut page.deleted_documents {
            t.key = crate::docs::doc_key(&orphan).unwrap();
        }
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page).unwrap();
        assert!(holds_tombstone(&b, &cb, &orphan), "premise: recorded");
        assert_eq!(b.count(&cb, crate::WalkScope::Request).unwrap(), 1, "the count is untouched");

        b.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(u64::MAX, 0),
        )
        .unwrap();

        assert!(!holds_tombstone(&b, &cb, &orphan));
    }

    #[test]
    fn a_bare_tombstone_is_collected_at_tombstone_retention_like_any_other() {
        let (_a, _da, b, _db, cb, _entries) = a_member_holding_a_bare_tombstone();
        b.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(u64::MAX, 0),
        )
        .unwrap();
        assert!(!holds_tombstone(&b, &cb, &DocId::Int64(2)));
    }

    // -----------------------------------------------------------------------
    // The history a snapshot gave a node as state and no entries for (ADR-224)
    // -----------------------------------------------------------------------

    /// `a` with `n` documents in `shop.orders`, its oplog aged out entirely so that
    /// whoever joins can only have it by snapshot.
    fn aged_origin(n: i64) -> (Engine, tempfile::TempDir) {
        let (a, dir) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..n {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        (a, dir)
    }

    #[test]
    fn a_whole_database_snapshot_records_the_hole_it_raises_the_servable_vector_over() {
        let (a, _da) = aged_origin(5);
        let (p, _dp) = engine();
        assert!(p.state_held().unwrap().is_empty(), "nothing before a snapshot");

        transfer(&p, &a);

        let held = p.state_held().unwrap();
        assert_eq!(held.get(a.origin()), a.version_vector().unwrap().get(a.origin()));
        // A requester that holds nothing of `a` is behind the hole: refused, and the
        // refusal is the hole's and not retention's, which collected nothing here.
        let nothing = kimmy_core::VersionVector::new();
        assert_eq!(p.serve_verdict(&nothing).unwrap(), ServeVerdict::StateHeld);
        assert!(!p.can_serve_peer_holding(&nothing).unwrap());
        // One that holds all of it is served, and so is one past it.
        let all = a.version_vector().unwrap();
        assert_eq!(p.serve_verdict(&all).unwrap(), ServeVerdict::Serve);
        // And so is a requester with a pull of nothing to ask for (`held: None`) from
        // the top, while one asking from below it is refused (the scalar rule).
        let top = held.get(a.origin());
        assert_eq!(p.serve_verdict_from(top).unwrap(), ServeVerdict::Serve);
        assert_eq!(p.serve_verdict_from(Hlc::ZERO).unwrap(), ServeVerdict::StateHeld);
    }

    #[test]
    fn a_node_that_never_took_a_snapshot_has_no_hole_and_serves_as_before() {
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1 }).unwrap();
        assert!(a.state_held().unwrap().is_empty());
        assert_eq!(
            a.serve_verdict(&kimmy_core::VersionVector::new()).unwrap(),
            ServeVerdict::Serve,
            "an origin serves everything it has"
        );
    }

    #[test]
    fn a_hole_is_retention_when_both_apply_and_only_the_holes_when_retention_did_not() {
        // `p` collected its own oplog as well: a requester below both is told what
        // retention would have told it before the hole existed.
        let (a, _da) = aged_origin(3);
        let (p, _dp) = engine();
        transfer(&p, &a);
        let cp = p.get_collection("shop", "orders").unwrap();
        p.insert(&cp, doc! { "_id": 100 }).unwrap();
        p.collect_garbage_at(
            crate::engine::physical_now_ms() + 2_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        let nothing = kimmy_core::VersionVector::new();
        assert_eq!(p.serve_verdict(&nothing).unwrap(), ServeVerdict::Collected);
    }

    #[test]
    fn the_hole_is_only_what_the_grant_raised_over() {
        // `b` already holds a prefix of `a`'s entries, in position. The snapshot grants
        // more; the hole's top is the grant, and a requester at or above it is served.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 0 }).unwrap();
        let (b, _db) = engine();
        let prefix = a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&prefix).unwrap();
        assert!(b.state_held().unwrap().is_empty(), "entries are not a snapshot");
        for i in 1..6i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();

        transfer(&b, &a);

        let top = a.version_vector().unwrap();
        assert_eq!(b.state_held().unwrap().get(a.origin()), top.get(a.origin()));
        assert_eq!(b.serve_verdict(&top).unwrap(), ServeVerdict::Serve);
        // Conservative, said plainly: one maximum per origin, so a requester that
        // holds `b`'s own prefix of the origin is refused as well.
        let at_prefix = b.version_vector().unwrap();
        let mut inside = kimmy_core::VersionVector::new();
        inside.insert(a.origin(), prefix.last().unwrap().stamp.hlc);
        assert_eq!(b.serve_verdict(&inside).unwrap(), ServeVerdict::StateHeld);
        let _ = at_prefix;
    }

    #[test]
    fn a_snapshot_that_did_not_complete_records_no_hole() {
        // The grant rides the last page's transaction. Pages before it have granted
        // nothing, so there is nothing to have raised the servable vector over.
        let (a, _da) = aged_origin(SNAPSHOT_PAGE as i64 + 10);
        let (b, _db) = engine();
        let mut progress = SnapshotProgress::whole_database();
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some(), "the fixture needs a second page");
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        assert!(!progress.is_complete());
        assert!(b.state_held().unwrap().is_empty(), "no grant yet, no hole");
        assert_eq!(
            b.serve_verdict(&kimmy_core::VersionVector::new()).unwrap(),
            ServeVerdict::Serve,
            "and nothing is refused on a snapshot's account"
        );
    }

    #[test]
    fn a_scoped_repair_records_no_hole() {
        // A repair of one collection grants no coverage (ADR-152), so the servable
        // vector is not raised and there is nothing to record.
        let (a, _da) = aged_origin(5);
        let (b, _db) = engine();
        let id = a.get_collection("shop", "orders").unwrap().id;
        let mut progress = SnapshotProgress::of_collection(id);
        transfer_under(&b, &a, &mut progress);
        assert!(b.state_held().unwrap().is_empty());
    }

    #[test]
    fn the_hole_survives_a_restart() {
        let (a, _da) = aged_origin(5);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let before = {
            let b = Engine::open(&path).unwrap();
            transfer(&b, &a);
            b.state_held().unwrap()
        };
        assert!(!before.is_empty());
        let reopened = Engine::open(&path).unwrap();
        assert_eq!(reopened.state_held().unwrap(), before);
        assert_eq!(
            reopened.serve_verdict(&kimmy_core::VersionVector::new()).unwrap(),
            ServeVerdict::StateHeld
        );
    }

    #[test]
    fn a_backup_restored_keeps_the_hole_because_it_cannot_be_derived_again() {
        // `OPLOG_COLLECTED` is re-derived at open and so is not backed up. The hole is
        // not: nothing in the restored store says which stamps it holds no entries for.
        // It rides in META, which a backup carries.
        let (a, _da) = aged_origin(5);
        let (b, _db) = engine();
        transfer(&b, &a);
        let held = b.state_held().unwrap();
        assert!(!held.is_empty());

        let mut buf = Vec::new();
        b.backup_to(&mut buf, crate::WalkScope::Request).unwrap();
        let dest = tempfile::tempdir().unwrap();
        let path = dest.path().join("restored.redb");
        crate::backup::restore(&path, &mut buf.as_slice()).unwrap();

        let restored = Engine::open(&path).unwrap();
        assert_eq!(restored.state_held().unwrap(), held, "the hole came back with the backup");
        assert_eq!(
            restored.serve_verdict(&kimmy_core::VersionVector::new()).unwrap(),
            ServeVerdict::StateHeld,
            "and the restored member refuses the same requester"
        );
    }

    #[test]
    fn a_snapshot_over_what_entries_already_gave_records_no_hole() {
        // The servable vector was already at the grant: nothing was raised over.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..4i64 {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        let (b, _db) = engine();
        let all = a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&all).unwrap();
        assert!(b.version_vector().unwrap().covers(&a.version_vector().unwrap()), "premise");

        transfer(&b, &a);

        assert!(b.state_held().unwrap().is_empty(), "{:?}", b.state_held().unwrap());
    }

    #[test]
    fn a_second_snapshot_records_only_what_it_raised_over() {
        // The hole only moves up, and a grant that raises nothing records nothing.
        let (a, _da) = aged_origin(3);
        let (b, _db) = engine();
        transfer(&b, &a);
        let first = b.state_held().unwrap();
        transfer(&b, &a);
        assert_eq!(b.state_held().unwrap(), first, "the same grant raises nothing");
    }

    #[test]
    fn a_collected_local_observation_above_figure_does_not_refuse_a_peer_holding_the_figure() {
        // Applying a replacing `$out` swap mints a member-local `CollectionReplaced`
        // observation under this member's origin at `t_obs > t_fig`. Retention collecting
        // that observation raises `OPLOG_COLLECTED` to `t_obs` while `OPLOG_FIGURE` stays
        // at `t_fig`. A joiner whose snapshot grant reaches `t_fig` must get `Serve`, not
        // `Collected` (which otherwise loops `BeyondHorizon` -> full snapshot forever).
        let (a, _da) = engine();
        let target = a.create_collection("shop", "orders").unwrap();
        a.insert(&target, doc! { "_id": 1, "k": 1 }).unwrap();
        let before_swap = a.version_vector().unwrap();
        let deadline = Hlc { wall_ms: crate::physical_now_ms() + 60_000, counter: 0 };
        let pending = a
            .begin_out_stage("shop", "orders", kimmy_core::MergePolicy::Document, deadline, true)
            .unwrap();
        a.insert(pending.stage_meta(), doc! { "_id": 2, "k": 2 }).unwrap();
        a.bind_out_stage(pending).unwrap();

        let fig = a.figure_vector().unwrap().get(a.origin());
        let ver = a.version_vector().unwrap().get(a.origin());
        assert!(fig > Hlc::ZERO, "premise: replicated swap entries moved the figure");
        assert!(
            fig < ver,
            "premise: member-local CollectionReplaced raised OPLOG_VERSIONS ({ver}) above OPLOG_FIGURE ({fig})"
        );

        // Also prepare a replica `r` that wrote nothing under its own origin, only applied
        // `a`'s replicated swap and minted its own member-local `CollectionReplaced` (`figure == ZERO`).
        let (r, _dr) = engine();
        let window = a.entries_for_peer(Hlc::ZERO, 1_000, crate::WalkScope::Request).unwrap();
        let mut outcome = crate::SyncOutcome::default();
        r.apply_peer_window_into(
            &a.figure_vector().unwrap(),
            Some(&VersionVector::new()),
            &window.entries,
            crate::PeerWindow {
                scanned_to: window.scanned_to,
                exhausted: window.exhausted,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
        assert_eq!(
            r.figure_vector().unwrap().get(r.origin()),
            Hlc::ZERO,
            "premise: replica has no real writes of its own"
        );
        assert!(
            r.version_vector().unwrap().get(r.origin()) > Hlc::ZERO,
            "premise: replica minted its own member-local CollectionReplaced"
        );

        // A second peer writes after the swap and replicates to `a` and `r`, moving the
        // oplog's global tail past `a`'s and `r`'s local observations (just as another
        // member's write does in a cluster), so retention collects both observations.
        let (p, _dp) = engine();
        let p_coll = p.create_collection("shop", "other").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        p.insert(&p_coll, doc! { "_id": 1 }).unwrap();
        let p_window = p.entries_for_peer(Hlc::ZERO, 1_000, crate::WalkScope::Request).unwrap();
        let p_ver = p.figure_vector().unwrap();
        for member in [&a, &r] {
            let mut out = crate::SyncOutcome::default();
            member
                .apply_peer_window_into(
                    &p_ver,
                    Some(&member.witnessed_vector().unwrap()),
                    &p_window.entries,
                    crate::PeerWindow {
                        scanned_to: p_window.scanned_to,
                        exhausted: p_window.exhausted,
                        passed_through: None,
                        asked_partial: false,
                    },
                    &mut out,
                )
                .unwrap();
        }

        // Collect all oplog entries before the tail (including both local observations).
        let future_ms = crate::physical_now_ms() + 1_000_000_000;
        let policy = crate::RetentionPolicy::new(0, u64::MAX);
        a.collect_garbage_at(future_ms, policy).unwrap();
        r.collect_garbage_at(future_ms, policy).unwrap();
        assert_eq!(
            a.oplog_collected().unwrap().get(a.origin()),
            ver,
            "premise: retention collected up through the local observation on `a`"
        );
        assert_eq!(
            r.oplog_collected().unwrap().get(r.origin()),
            r.version_vector().unwrap().get(r.origin()),
            "premise: retention collected up through the local observation on `r`"
        );

        // Control: a peer genuinely missing replicated entries below `t_fig` is still refused.
        assert_eq!(
            a.serve_verdict(&VersionVector::new()).unwrap(),
            ServeVerdict::Collected,
            "empty peer must still get Collected"
        );
        assert_eq!(
            a.serve_verdict(&before_swap).unwrap(),
            ServeVerdict::Collected,
            "peer behind the collected swap bind must still get Collected"
        );

        // Fresh joiner `b` completes ONE snapshot from `a` and gets `a.figure_vector()` (`t_fig`).
        let (b, _db) = engine();
        transfer(&b, &a);
        assert_eq!(
            b.witnessed_vector().unwrap().get(a.origin()),
            fig,
            "premise: snapshot granted the figure, not the observation"
        );
        assert_eq!(
            a.serve_verdict(&b.witnessed_vector().unwrap()).unwrap(),
            ServeVerdict::Serve,
            "peer holding `a`'s figure must get Serve even after `a` collected the observation"
        );

        // Fresh joiner `c` completes ONE snapshot from replica `r` (`figure[r.origin()] == ZERO`).
        let (c, _dc) = engine();
        transfer(&c, &r);
        assert_eq!(
            c.witnessed_vector().unwrap().get(r.origin()),
            Hlc::ZERO,
            "premise: snapshot granted no position for `r`'s observation-only origin"
        );
        assert_eq!(
            r.serve_verdict(&c.witnessed_vector().unwrap()).unwrap(),
            ServeVerdict::Serve,
            "peer holding `r`'s figure must get Serve even after `r` collected its observation"
        );

        // `witnessed_figure` excludes local observations while remaining at or above `figure_vector`.
        assert_eq!(
            a.witnessed_figure().unwrap(),
            a.figure_vector().unwrap(),
            "`a`'s witnessed_figure must stand on the figure, not the local observation"
        );
        assert_eq!(
            r.witnessed_figure().unwrap().get(r.origin()),
            Hlc::ZERO,
            "`r`'s observation-only origin must be omitted from witnessed_figure"
        );

        // Register detector compares applied state cleanly at equal cut right after 1 snapshot.
        let ask = b
            .register_detector_ask(
                &a.witnessed_figure().unwrap(),
                a.tombstone_horizon().unwrap(),
                &crate::register_detector::PassedMarks::default(),
            )
            .unwrap();
        assert!(
            ask.witnessed_equals_cut,
            "joiner and sender must be at equal cut after 1 snapshot"
        );
        let reply = a
            .register_detector_reply_with_state(
                &ask.cut,
                ask.drop_bound,
                &ask.hashes,
                &[],
                ask.witnessed_equals_cut,
                ask.state_by_db.as_ref(),
            )
            .unwrap();
        match reply.state {
            crate::register_detector::RegisterStateReply::Compared(cmp) => {
                assert!(cmp.compared >= 1, "expected shop db state compared: {cmp:?}");
                assert!(cmp.differs.is_empty(), "expected no state diff: {cmp:?}");
            }
            other => panic!("expected Compared, got {other:?}"),
        }

        // Boundary: if `OPLOG_WITNESSED` advances strictly above `OPLOG_VERSIONS` while a figure
        // row still exists (e.g. a non-appended real write witnessed above an observation),
        // `witnessed_figure` must preserve that higher witnessed position instead of clamping it
        // down to the figure.
        let above = Hlc::new(ver.wall_ms + 1, 0);
        {
            let txn = a.begin_write(crate::engine::WriterHolder::Write).unwrap();
            crate::engine::raise_origin_version(
                &txn,
                crate::tables::OPLOG_WITNESSED,
                a.origin(),
                above,
            )
            .unwrap();
            txn.commit().unwrap();
        }
        assert_eq!(
            a.witnessed_figure().unwrap().get(a.origin()),
            above,
            "witnessed_figure must preserve witnessed positions strictly above OPLOG_VERSIONS"
        );
    }

    #[test]
    fn a_real_write_after_gc_of_a_local_observation_is_served_incrementally_without_beyond_horizon()
    {
        // After a replacing `$out` swap and oplog GC of the member-local `CollectionReplaced`
        // observation (`OPLOG_COLLECTED[o] == t_obs > t_fig`), the next real write `t_new > t_obs`
        // moves `figure_vector[o]` to `t_new`. A healthy peer at `t_fig` (or `Hlc::ZERO` on an
        // observation-only replica) must still get `ServeVerdict::Serve`, not `Collected`, while
        // a later GC of `t_new` must still return `Collected` and local change-stream resumes
        // below `t_obs` must still see `t_obs` collected via `OPLOG_COLLECTED`.
        let (a, _da) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1, "v": "old" }).unwrap();
        let deadline = Hlc { wall_ms: crate::physical_now_ms() + 60_000, counter: 0 };
        let pending = a
            .begin_out_stage("shop", "orders", kimmy_core::MergePolicy::Document, deadline, true)
            .unwrap();
        a.insert(pending.stage_meta(), doc! { "_id": 2, "v": "new" }).unwrap();
        a.bind_out_stage(pending).unwrap();

        let fig_a = a.figure_vector().unwrap().get(a.origin());
        let ver_a = a.version_vector().unwrap().get(a.origin());
        assert!(
            fig_a > Hlc::ZERO && fig_a < ver_a,
            "premise: a has local observation above figure"
        );

        // Replica `r` applies `a`'s swap (writing nothing of its own, only minting its own
        // member-local `CollectionReplaced` so `figure[r] == Hlc::ZERO < ver[r]`).
        let (r, _dr) = engine();
        let pull_from = |to: &Engine, from: &Engine| {
            let mine = to.witnessed_figure().unwrap();
            let theirs = from.figure_vector().unwrap();
            let from_hlc = mine.behind(&theirs).unwrap_or(Hlc::ZERO);
            let window = from
                .entries_for_peer_holding(from_hlc, 1_000, Some(&mine), crate::WalkScope::Request)
                .unwrap();
            let mut out = crate::SyncOutcome::default();
            to.apply_peer_window_into(
                &theirs,
                Some(&mine),
                &window.entries,
                crate::PeerWindow {
                    scanned_to: window.scanned_to,
                    exhausted: window.exhausted,
                    passed_through: None,
                    asked_partial: false,
                },
                &mut out,
            )
            .unwrap();
            out
        };
        pull_from(&r, &a);
        assert_eq!(r.figure_vector().unwrap().get(r.origin()), Hlc::ZERO, "premise: r figure 0");
        assert!(r.version_vector().unwrap().get(r.origin()) > Hlc::ZERO, "premise: r has obs");

        // Save a local single-stamp resume token at `fig_a` on `a` before GC collects `ver_a`.
        let token_before_obs = kimmy_core::ResumeToken::from_stamp(Stamp::new(
            fig_a,
            a.origin().node,
            a.origin().epoch,
        ));

        // Peer `p` writes a tail entry replicated to both `a` and `r`, then GC collects both
        // local observations (`ver_a` on `a` and `ver_r` on `r`).
        let (p, _dp) = engine();
        let p_other = p.create_collection("shop", "other").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        p.insert(&p_other, doc! { "_id": 1 }).unwrap();
        pull_from(&a, &p);
        pull_from(&r, &p);

        let future_ms = crate::physical_now_ms() + 1_000_000_000;
        let policy = crate::RetentionPolicy::new(0, u64::MAX);
        a.collect_garbage_at(future_ms, policy).unwrap();
        r.collect_garbage_at(future_ms, policy).unwrap();
        assert_eq!(a.oplog_collected().unwrap().get(a.origin()), ver_a);
        assert_eq!(
            r.oplog_collected().unwrap().get(r.origin()),
            r.version_vector().unwrap().get(r.origin())
        );

        // (e) Local change stream resume at `fig_a` on `a` still sees `ver_a` collected via
        // `OPLOG_COLLECTED` and refuses as expired.
        let orders_id = kimmy_core::CollectionId::derive("shop", "orders");
        assert!(
            a.watch(
                crate::WatchScope::Collection(orders_id),
                crate::WatchOptions { resume_after: Some(token_before_obs), ..Default::default() },
            )
            .is_err(),
            "local change stream resume before collected observation must still be refused"
        );

        // (a) `t_fig > 0`: `a` writes a new real document `t_new > ver_a`.
        // Healthy caught-up peer `r` (at `fig_a`) must get `Serve` and pull 1 doc incrementally.
        let orders_on_a = a.resolve("shop", "orders").unwrap();
        a.insert(&orders_on_a.meta, doc! { "_id": 3, "v": "after-gc" }).unwrap();
        let r_held = r.witnessed_figure().unwrap();
        assert_eq!(r_held.get(a.origin()), fig_a, "premise: r holds a's figure");
        assert_eq!(
            a.serve_verdict(&r_held).unwrap(),
            ServeVerdict::Serve,
            "next real write on `a` after GC of observation must serve healthy peer at `t_fig`"
        );
        assert_eq!(
            crate::sync::lag_beyond_horizon_ms(
                &r_held,
                &a.witnessed_figure().unwrap(),
                &a.oplog_collected_figure().unwrap(),
            ),
            0,
            "next real write on `a` after GC of observation must report zero beyond-horizon lag"
        );
        let pulled = pull_from(&r, &a);
        assert_eq!(pulled.applied, 1, "r pulls the 1 new doc incrementally without snapshot");

        // (b) `t_fig == 0`: observation-only replica `r` writes its FIRST real document.
        // Healthy peer `a` (at `Hlc::ZERO` for `r.origin()`) must get `Serve`.
        let other_on_r = r.get_collection("shop", "other").unwrap();
        r.insert(&other_on_r, doc! { "_id": 2, "v": "r-first-real" }).unwrap();
        let a_held_before_r_write = a.witnessed_figure().unwrap();
        assert_eq!(a_held_before_r_write.get(r.origin()), Hlc::ZERO, "premise: a at ZERO for r");
        assert_eq!(
            r.serve_verdict(&a_held_before_r_write).unwrap(),
            ServeVerdict::Serve,
            "first real write on observation-only replica `r` must serve peer at ZERO"
        );
        assert_eq!(
            crate::sync::lag_beyond_horizon_ms(
                &a_held_before_r_write,
                &r.witnessed_figure().unwrap(),
                &r.oplog_collected_figure().unwrap(),
            ),
            0,
            "first real write on observation-only replica must report zero beyond-horizon lag"
        );

        // (c) Control: if `r` later collects that real write, `a_held_before_r_write` MUST get
        // `ServeVerdict::Collected` (never silently serve a gap).
        std::thread::sleep(std::time::Duration::from_millis(5));
        p.insert(&p_other, doc! { "_id": 99 }).unwrap();
        pull_from(&r, &p);
        r.collect_garbage_at(future_ms + 1_000_000, policy).unwrap();
        assert_eq!(
            r.serve_verdict(&a_held_before_r_write).unwrap(),
            ServeVerdict::Collected,
            "after GC collects the real write on `r`, peer lacking it must get Collected"
        );

        // (d) Upgrade seeding: a store upgraded from an earlier build (with `OPLOG_COLLECTED`
        // standing on a collected local observation and no `oplog_collected_figure:` META rows)
        // seeds `oplog_collected_figure:` from `min(OPLOG_COLLECTED, figure)` on open, so a
        // subsequent real write still serves healthy peers at `t_fig` incrementally.
        let upg_dir = tempfile::tempdir().unwrap();
        let upg_path = upg_dir.path().join("kimmy.redb");
        let (upg_origin, upg_fig, upg_held) = {
            let u = Engine::open(&upg_path).unwrap();
            let u_orders = u.create_collection("shop", "orders").unwrap();
            u.insert(&u_orders, doc! { "_id": 1 }).unwrap();
            let u_pending = u
                .begin_out_stage(
                    "shop",
                    "orders",
                    kimmy_core::MergePolicy::Document,
                    deadline,
                    true,
                )
                .unwrap();
            u.insert(u_pending.stage_meta(), doc! { "_id": 2 }).unwrap();
            u.bind_out_stage(u_pending).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(5));
            p.insert(&p_other, doc! { "_id": 100 }).unwrap();
            pull_from(&u, &p);
            let fig = u.figure_vector().unwrap().get(u.origin());
            let held = u.figure_vector().unwrap();
            u.collect_garbage_at(future_ms + 2_000_000, policy).unwrap();
            assert!(
                u.oplog_collected().unwrap().get(u.origin()) > fig,
                "premise: collected observation above figure before upgrade"
            );
            // Strip `oplog_collected_figure:` rows to simulate a v0.65.1 store before upgrade.
            let txn = u.begin_write(crate::engine::WriterHolder::Write).unwrap();
            {
                let mut meta = txn.open_table(crate::tables::META).unwrap();
                let keys: Vec<String> = meta
                    .range(
                        crate::tables::META_OPLOG_COLLECTED_FIGURE_PREFIX
                            ..crate::tables::META_OPLOG_COLLECTED_FIGURE_END,
                    )
                    .unwrap()
                    .map(|row| row.unwrap().0.value().to_string())
                    .collect();
                for k in keys {
                    meta.remove(k.as_str()).unwrap();
                }
            }
            txn.commit().unwrap();
            (u.origin(), fig, held)
        };
        let reopened = Engine::open(&upg_path).unwrap();
        assert_eq!(
            reopened.oplog_collected_figure().unwrap().get(upg_origin),
            upg_fig,
            "open must seed oplog_collected_figure from min(OPLOG_COLLECTED, figure)"
        );
        let reopened_orders = reopened.resolve("shop", "orders").unwrap();
        reopened.insert(&reopened_orders.meta, doc! { "_id": 3 }).unwrap();
        assert_eq!(
            reopened.serve_verdict(&upg_held).unwrap(),
            ServeVerdict::Serve,
            "upgraded store's next real write must still serve peer at `t_fig`"
        );
    }

    // -----------------------------------------------------------------------
    // The indexes a snapshot says the sender dropped (ADR-225)
    // -----------------------------------------------------------------------

    /// `a` with `shop.orders` and an index `by_x`, and `b` holding both by entries.
    fn both_hold_an_index() -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir) {
        let (a, da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "x": 1 }).unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        let (b, db) = engine();
        let entries =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().index("by_x").is_some(), "premise");
        (a, da, b, db)
    }

    /// Age `a`'s oplog out entirely, keeping its tombstones: `b` can only have the
    /// drop by snapshot.
    fn age_out(a: &Engine) {
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    }

    #[test]
    fn a_snapshot_carries_an_index_drop_and_the_member_taking_it_loses_the_index() {
        let (a, _da, b, _db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        assert!(a.drop_index("shop", "orders", "by_x").unwrap());
        let dropped_at = a.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap();
        age_out(&a);

        transfer(&b, &a);

        let held = b.get_collection("shop", "orders").unwrap();
        assert!(held.index("by_x").is_none(), "the drop travelled: {:?}", held.indexes);
        assert_eq!(
            b.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap(),
            dropped_at,
            "and is recorded at the sender's stamp"
        );
    }

    /// Close `engine` and open its store again: what the page left is what was
    /// committed, not what a live handle still holds.
    fn reopened(engine: Engine, dir: &tempfile::TempDir) -> Engine {
        drop(engine);
        Engine::open(&dir.path().join("kimmy.redb")).unwrap()
    }

    #[test]
    fn a_page_whose_only_write_is_an_index_drop_commits_it() {
        // The page carries no document and no grant (a scoped repair), so the transaction
        // for its documents commits nothing. The drop is made by the DDL path in
        // transactions of its own and is durable all the same.
        let (a, _da, b, db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        assert!(a.drop_index("shop", "orders", "by_x").unwrap());
        age_out(&a);
        let mut page = a.snapshot_page(None, Some(id)).unwrap();
        page.documents.clear();
        page.deleted_documents.clear();

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();

        let b = reopened(b, &db);
        assert!(b.get_collection("shop", "orders").unwrap().index("by_x").is_none());
        assert!(
            b.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap().is_some()
        );
    }

    #[test]
    fn a_page_whose_only_write_is_a_vector_change_commits_it() {
        // As above, for a dated configuration, including the change of a client-supplied
        // width (ADR-227), and for the stamp of one turned off.
        let (a, _da, b, db) = both_hold_a_configuration();
        let id = a.get_collection("shop", "orders").unwrap().id;
        assert!(a.disable_vectors("shop", "orders", false).unwrap());
        a.configure_vectors("shop", "orders", vector_config_of(16)).unwrap();
        age_the_oplog_out(&a);
        let want = a.get_collection("shop", "orders").unwrap();
        let mut page = a.snapshot_page(None, Some(id)).unwrap();
        page.documents.clear();
        page.deleted_documents.clear();

        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();

        let b = reopened(b, &db);
        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.vector, want.vector);
        assert_eq!(held.vector_changed, want.vector_changed);
    }

    #[test]
    fn a_page_whose_only_outcome_is_a_refusal_commits_the_hint_and_nothing_else() {
        // `ddl_refused` is the page's answer to its caller, which adds it to a process
        // counter (`kimmy_sync_ddl_refused_total`). The page itself has nothing to
        // commit; the one commit is the refusal hint, in a transaction of its own
        // (B3 half 2), which the definition digest explains a difference by.
        let (a, _da, b, _db) = both_hold_a_configuration();
        let id = a.get_collection("shop", "orders").unwrap().id;
        let mut page = a.snapshot_page(None, Some(id)).unwrap();
        page.documents.clear();
        page.deleted_documents.clear();
        let held = b.get_collection("shop", "orders").unwrap();
        let newer =
            Stamp::new(held.vector_changed.unwrap().hlc.successor(), a.node_id(), a.epoch());
        for state in &mut page.collections {
            if state.name == "orders" {
                state.vector = Some(kimmy_core::VectorConfig { fields: vec![], ..vector_config() });
                state.vector_changed = Some(newer);
            }
        }
        page.versions.insert(newer.origin(), newer.hlc);
        let before = b.commits();

        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();

        assert_eq!(outcome.ddl_refused, 1);
        assert_eq!(b.commits(), before + 1, "the hint is the only commit");
        let hints = b.refusal_hints(id).unwrap();
        assert_eq!(hints.len(), 1, "and it is the refusal's hint");
        assert_eq!(hints[0].stamp, newer);

        // The same page met again (a permanent refusal is re-met on every repair or
        // catch-up round): the hint is the same, so nothing is committed.
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::of_collection(id), &page)
            .unwrap();
        assert_eq!(outcome.ddl_refused, 1);
        assert_eq!(b.commits(), before + 1, "an identical repeat commits nothing");
    }

    #[test]
    fn a_member_that_took_the_drop_serves_it_onward() {
        let (a, _da, b, _db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        a.drop_index("shop", "orders", "by_x").unwrap();
        age_out(&a);
        transfer(&b, &a);

        let page = b.snapshot_page(None, None).unwrap();
        assert!(
            page.dropped_indexes
                .iter()
                .any(|(c, i, _)| *c == id && *i == kimmy_core::IndexMeta::derive_id("by_x")),
            "{:?}",
            page.dropped_indexes
        );
    }

    #[test]
    fn an_index_dropped_and_recreated_arrives_as_the_new_definition_and_the_old_drop() {
        // Drops first, then definitions: the old index goes, the recreated one (created
        // after the drop) stands.
        let (a, _da, b, _db) = both_hold_an_index();
        let old = b.get_collection("shop", "orders").unwrap().index("by_x").unwrap().created;
        a.drop_index("shop", "orders", "by_x").unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        let new = a.get_collection("shop", "orders").unwrap().index("by_x").unwrap().created;
        assert!(new > old, "premise");
        age_out(&a);

        transfer(&b, &a);

        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_x").map(|i| i.created), Some(new), "the new life stands");
    }

    #[test]
    fn an_index_created_after_the_drop_is_left_alone_and_the_drop_is_still_recorded() {
        // `b` holds the recreated index already; the page's drop is older than it.
        let (a, _da, b, _db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        a.drop_index("shop", "orders", "by_x").unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        let created = b.get_collection("shop", "orders").unwrap().index("by_x").unwrap().created;
        age_out(&a);

        transfer(&b, &a);

        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_x").map(|i| i.created), Some(created));
        assert!(
            b.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap().is_some()
        );
    }

    #[test]
    fn a_drop_the_senders_coverage_does_not_name_is_ignored() {
        let (a, _da, b, _db) = both_hold_an_index();
        a.drop_index("shop", "orders", "by_x").unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        for (_, _, stamp) in &mut page.dropped_indexes {
            stamp.hlc = Hlc::new(stamp.hlc.wall_ms + 1_000_000, 0);
        }
        assert!(!page.dropped_indexes.is_empty(), "premise");
        let mut progress = SnapshotProgress::whole_database();

        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_x").is_some(),
            "a stamp ahead of the sender's own coverage destroys nothing"
        );
    }

    #[test]
    fn a_member_that_does_not_hold_the_collection_records_the_drop_and_an_older_create_is_history()
    {
        let (a, _da, _b, _db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        let create = a
            .entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .find(|e| e.kind == OpKind::CreateIndex)
            .unwrap();
        a.drop_index("shop", "orders", "by_x").unwrap();
        age_out(&a);
        let (c, _dc) = engine();

        transfer(&c, &a);

        assert!(
            c.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap().is_some()
        );
        c.apply_batch(std::slice::from_ref(&create)).unwrap();
        assert!(
            c.get_collection("shop", "orders").unwrap().index("by_x").is_none(),
            "the create the drop followed is history here"
        );
    }

    #[test]
    fn a_scoped_snapshot_carries_and_honours_its_own_collections_drops_only() {
        let (a, _da, b, _db) = both_hold_an_index();
        let other = a.create_collection("shop", "other").unwrap();
        a.insert(&other, doc! { "_id": 1, "y": 1 }).unwrap();
        a.create_index("shop", "other", vec![field("y")], false, Some("by_y".into())).unwrap();
        let entries =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        a.drop_index("shop", "orders", "by_x").unwrap();
        a.drop_index("shop", "other", "by_y").unwrap();
        let orders = a.get_collection("shop", "orders").unwrap().id;

        let page = a.snapshot_page(None, Some(orders)).unwrap();
        assert!(page.dropped_indexes.iter().all(|(c, _, _)| *c == orders), "{page:?}");
        assert_eq!(page.dropped_indexes.len(), 1);

        // A page that carried the other collection's drop as well is not trusted.
        let mut wide = page.clone();
        wide.dropped_indexes = a.indexes_dropped(None).unwrap();
        let mut progress = SnapshotProgress::of_collection(orders);
        b.apply_snapshot_page(a.node_id(), &mut progress, &wide).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().index("by_x").is_none());
        assert!(
            b.get_collection("shop", "other").unwrap().index("by_y").is_some(),
            "a repair of one collection takes no other collection's drop"
        );
    }

    #[test]
    fn a_drop_that_lands_between_two_pages_is_applied_by_the_second() {
        // The index is on the sender when the first page is cut, so the page lists it
        // and the receiver restores it; it is dropped before the second, which carries
        // the tombstone (every page does) with a stamp the second page's coverage names.
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE as i64 + 20) {
            a.insert(&ca, doc! { "_id": i, "x": i }).unwrap();
        }
        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        age_out(&a);
        let (b, _db) = engine();
        let mut progress = SnapshotProgress::whole_database();

        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some() && first.dropped_indexes.is_empty(), "premise");
        b.apply_snapshot_page(a.node_id(), &mut progress, &first).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().index("by_x").is_some(), "restored");

        a.drop_index("shop", "orders", "by_x").unwrap();
        let second = a.snapshot_page(first.next.clone(), None).unwrap();
        assert_eq!(second.dropped_indexes.len(), 1, "the second page carries the drop");
        b.apply_snapshot_page(a.node_id(), &mut progress, &second).unwrap();

        assert!(progress.is_complete());
        assert!(
            b.get_collection("shop", "orders").unwrap().index("by_x").is_none(),
            "the drop that landed mid-transfer is applied"
        );
    }

    #[test]
    fn an_index_recreated_after_the_pages_drop_is_created_by_the_entry_that_follows() {
        // The first page carries the drop and no definition (the sender had none then).
        // The sender recreates the index before the snapshot completes: its definition is
        // not on any page, and the entry is above the grant, so it arrives by entries and
        // is newer than the tombstone this snapshot recorded.
        let (a, _da, b, _db) = both_hold_an_index();
        a.drop_index("shop", "orders", "by_x").unwrap();
        age_out(&a);
        let (c, _dc) = engine();
        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(None, None).unwrap();
        assert!(!page.dropped_indexes.is_empty(), "premise");
        c.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(c.get_collection("shop", "orders").unwrap().index("by_x").is_none());

        a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        let recreate = a
            .entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .rfind(|e| e.kind == OpKind::CreateIndex)
            .unwrap();
        c.apply_batch(std::slice::from_ref(&recreate)).unwrap();

        assert!(
            c.get_collection("shop", "orders").unwrap().index("by_x").is_some(),
            "a create newer than the recorded drop stands"
        );
        let _ = b;
    }

    #[test]
    fn a_dropped_and_recreated_index_stands_whichever_order_the_page_is_applied_in() {
        // The outcome, pinned for both orders and both kinds of recreation, so that it
        // does not depend on the order the page's drops and definitions are applied in:
        // the recreated index merges its stamp forward (`create_index_inner`) and a drop
        // older than the index standing spares it (`drop_index_inner`).
        for changed in [false, true] {
            for drops_first in [true, false] {
                let (a, _da, b, _db) = both_hold_an_index();
                a.drop_index("shop", "orders", "by_x").unwrap();
                let on = if changed { "y" } else { "x" };
                a.create_index("shop", "orders", vec![field(on)], false, Some("by_x".into()))
                    .unwrap();
                let wanted = a.get_collection("shop", "orders").unwrap().index("by_x").cloned();
                let page = a.snapshot_page(None, None).unwrap();

                let definitions = |b: &Engine| {
                    for state in &page.collections {
                        b.restore_collection(state, &page.versions, None, None, None, false)
                            .unwrap();
                    }
                };
                if drops_first {
                    b.apply_carried_index_drops(&page, None).unwrap();
                    definitions(&b);
                } else {
                    definitions(&b);
                    b.apply_carried_index_drops(&page, None).unwrap();
                }

                let held = b.get_collection("shop", "orders").unwrap();
                let held = held.index("by_x").cloned();
                assert_eq!(
                    held.as_ref().map(|i| (&i.fields, i.created)),
                    wanted.as_ref().map(|i| (&i.fields, i.created)),
                    "changed={changed} drops_first={drops_first}: the recreated index stands"
                );
            }
        }
    }

    #[test]
    fn an_index_with_no_creation_stamp_reads_as_older_than_a_pages_drop() {
        // ADR-132: an index that carries no stamp cannot arbitrate, and the drop applies.
        let (a, _da, b, _db) = both_hold_an_index();
        let mut meta = b.get_collection("shop", "orders").unwrap();
        for index in &mut meta.indexes {
            index.created = None;
        }
        let txn = b.begin_write(crate::engine::WriterHolder::Ddl).unwrap();
        Engine::put_collection_meta(&txn, &meta).unwrap();
        txn.commit().unwrap();
        a.drop_index("shop", "orders", "by_x").unwrap();
        age_out(&a);

        transfer(&b, &a);

        assert!(b.get_collection("shop", "orders").unwrap().index("by_x").is_none());
    }

    #[test]
    fn a_collection_dropped_while_its_index_is_dropped_by_a_page_still_records_the_drop() {
        // The collection goes between the page's reading of it and the writer taking the
        // drop. The index went with it, and the drop is recorded all the same, for the
        // reason the replicated `DropIndex` arm records its own: a replay of the create,
        // after the collection has itself been recreated, must find it.
        use crate::sync::race_hooks;
        let (a, _da, b, _db) = both_hold_an_index();
        let id = a.get_collection("shop", "orders").unwrap().id;
        a.drop_index("shop", "orders", "by_x").unwrap();
        let page = a.snapshot_page(None, None).unwrap();
        let b = std::sync::Arc::new(b);
        let dropping = std::sync::Arc::clone(&b);

        let (applied, dropped) = race_hooks::race(
            race_hooks::Race::IndexDrop,
            move || dropping.drop_collection("shop", "orders"),
            || b.apply_carried_index_drops(&page, None),
        );

        applied.expect("the page applies though the collection went");
        assert!(dropped.unwrap());
        assert!(b.get_collection("shop", "orders").is_err());
        assert!(
            b.index_dropped_at(id, kimmy_core::IndexMeta::derive_id("by_x")).unwrap().is_some(),
            "and the drop is recorded"
        );
        race_hooks::assert_absorbed(race_hooks::Race::IndexDrop);
    }

    #[test]
    fn a_drop_already_held_is_not_applied_again_on_the_next_page() {
        // The list rides every page; the second costs no writer and changes nothing.
        let (a, _da, b, _db) = both_hold_an_index();
        a.drop_index("shop", "orders", "by_x").unwrap();
        age_out(&a);
        transfer(&b, &a);
        let commits = b.commits();

        transfer(&b, &a);

        assert_eq!(b.commits(), commits, "a snapshot this member already holds commits nothing");
    }

    #[test]
    fn two_index_names_that_derive_one_id_are_one_index_to_a_page_drop() {
        // A decision, not an accident (see `apply_carried_index_drops`): a page names
        // an index by its derived id, so a standing index of another name that
        // derives the same id, created before the drop, is dropped with it.
        let mut seen = std::collections::HashMap::new();
        let (first, second) = (0u64..)
            .find_map(|i| {
                let name = format!("ix{i}");
                let id = kimmy_core::IndexMeta::derive_id(&name);
                seen.insert(id, name.clone()).map(|earlier| (earlier, name))
            })
            .unwrap();
        let (b, _db) = engine();
        let cb = b.create_collection("shop", "orders").unwrap();
        b.insert(&cb, doc! { "_id": 1, "x": 1 }).unwrap();
        b.create_index("shop", "orders", vec![field("x")], false, Some(second.clone())).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let (a, _da) = engine();
        let ca = a.create_collection("shop", "orders").unwrap();
        a.insert(&ca, doc! { "_id": 1, "x": 1 }).unwrap();
        a.create_index("shop", "orders", vec![field("x")], false, Some(first.clone())).unwrap();
        a.drop_index("shop", "orders", &first).unwrap();
        age_out(&a);

        transfer(&b, &a);

        assert!(
            b.get_collection("shop", "orders").unwrap().index(&second).is_none(),
            "{first} and {second} are one id"
        );
    }

    // -----------------------------------------------------------------------
    // The vector configuration a snapshot says was turned off (ADR-226)
    // -----------------------------------------------------------------------

    /// Age `a`'s oplog out entirely: whoever joins can only have its state by snapshot.
    fn age_the_oplog_out(a: &Engine) {
        a.collect_garbage_at(
            crate::engine::physical_now_ms() + 1_000_000_000,
            crate::gc::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
    }

    fn vector_config() -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig {
            fields: vec!["body".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 8,
            metric: kimmy_core::Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    /// `a` with `shop.orders` configured for vectors, and `b` holding the same by entries.
    fn both_hold_a_configuration() -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir) {
        let (a, da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        let (b, db) = engine();
        let entries =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        assert!(b.get_collection("shop", "orders").unwrap().vector.is_some(), "premise");
        (a, da, b, db)
    }

    fn vector_state(engine: &Engine) -> (bool, Option<Stamp>) {
        let meta = engine.get_collection("shop", "orders").unwrap();
        (meta.vector.is_some(), meta.vector_changed)
    }

    #[test]
    fn a_page_carries_the_stamp_of_the_latest_vector_change() {
        let (a, _da, _b, _db) = both_hold_a_configuration();
        let on = a.get_collection("shop", "orders").unwrap().vector_changed;
        assert!(on.is_some(), "a configuration is stamped");
        assert!(a.disable_vectors("shop", "orders", false).unwrap());
        let off = a.get_collection("shop", "orders").unwrap().vector_changed;
        assert!(off > on, "and so is turning it off, later");

        let page = a.snapshot_page(None, None).unwrap();
        let state = page.collections.iter().find(|c| c.name == "orders").unwrap();
        assert!(state.vector.is_none() && state.vector_changed == off, "{state:?}");
        assert!(
            page.versions.get(off.unwrap().origin()) >= off.unwrap().hlc,
            "and the sender's own coverage names it"
        );
    }

    #[test]
    fn a_snapshot_turns_off_a_vector_configuration_the_sender_turned_off() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let off = a.get_collection("shop", "orders").unwrap().vector_changed;
        age_the_oplog_out(&a);

        transfer(&b, &a);

        assert_eq!(vector_state(&b), (false, off), "off, at the sender's stamp");
    }

    #[test]
    fn a_member_that_took_the_off_serves_it_onward() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let off = a.get_collection("shop", "orders").unwrap().vector_changed;
        age_the_oplog_out(&a);
        transfer(&b, &a);

        let page = b.snapshot_page(None, None).unwrap();
        let state = page.collections.iter().find(|c| c.name == "orders").unwrap();
        assert!(state.vector.is_none() && state.vector_changed == off, "{state:?}");
    }

    #[test]
    fn a_stamped_local_configuration_newer_than_the_pages_off_stays() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        // `b` turns it on again after `a` turned it off.
        std::thread::sleep(std::time::Duration::from_millis(5));
        b.configure_vectors("shop", "orders", vector_config()).unwrap();
        let mine = vector_state(&b);
        age_the_oplog_out(&a);

        transfer(&b, &a);

        assert_eq!(vector_state(&b), mine, "a later local change is not undone by an older off");
        assert!(mine.0);
    }

    #[test]
    fn a_stamp_the_senders_coverage_does_not_name_is_ignored() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            if let Some(stamp) = &mut state.vector_changed {
                stamp.hlc = Hlc::new(stamp.hlc.wall_ms + 1_000_000, 0);
            }
        }
        let mine = vector_state(&b);
        let mut progress = SnapshotProgress::whole_database();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert_eq!(vector_state(&b), mine, "ahead of the sender's own coverage: ignored");
    }

    #[test]
    fn applying_a_stamp_moves_the_local_clock_past_it() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        let ahead = Hlc::new(crate::engine::physical_now_ms() + 60_000, 0);
        for state in &mut page.collections {
            if let Some(stamp) = &mut state.vector_changed {
                stamp.hlc = ahead;
            }
        }
        page.versions.insert(a.origin(), ahead);
        let mut progress = SnapshotProgress::whole_database();
        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        assert!(!vector_state(&b).0, "premise: applied");

        b.configure_vectors("shop", "orders", vector_config()).unwrap();

        let (_, stamp) = vector_state(&b);
        assert!(stamp.unwrap().hlc > ahead, "a later local change is stamped above it: {stamp:?}");
    }

    #[test]
    fn a_vector_entry_is_last_writer_wins_on_its_stamp() {
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        a.configure_vectors("shop", "orders", vector_config()).unwrap();
        a.disable_vectors("shop", "orders", false).unwrap();
        let entries: Vec<_> = a
            .entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind == OpKind::ConfigureVectors)
            .collect();
        assert_eq!(entries.len(), 2, "premise: on, then off");

        // Delivered in the wrong order: the later off first, then the earlier on.
        let (b, _db) = engine();
        let creates =
            a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request).unwrap().entries;
        let until = creates.iter().position(|e| e.kind == OpKind::ConfigureVectors).unwrap();
        b.apply_batch(&creates[..until]).unwrap();
        b.apply_batch(&entries[1..]).unwrap();
        b.apply_batch(&entries[..1]).unwrap();

        let held = b.get_collection("shop", "orders").unwrap();
        assert!(held.vector.is_none(), "the earlier configuration does not undo the later off");
        assert_eq!(held.vector_changed, Some(entries[1].stamp));
    }

    #[test]
    fn the_same_vector_entry_delivered_again_leaves_the_state_as_it_was() {
        // At or below the standing stamp is the same change again (or an older one):
        // not applied. The state, the stamp and the shadow are as they were.
        let (a, _da, b, _db) = both_hold_a_configuration();
        let entries: Vec<_> = a
            .entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Request)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind == OpKind::ConfigureVectors)
            .collect();
        let before = (vector_state(&b), b.get_collection("shop", "orders.__vectors").is_ok());

        b.apply_batch(&entries).unwrap();

        assert_eq!(
            (vector_state(&b), b.get_collection("shop", "orders.__vectors").is_ok()),
            before
        );
    }

    #[test]
    fn a_page_turning_a_configuration_off_keeps_the_stored_vectors() {
        // As for an entry from elsewhere: discarding the stored vectors is not a page's
        // to decide.
        let (a, _da, b, _db) = both_hold_a_configuration();
        assert!(b.get_collection("shop", "orders.__vectors").is_ok(), "premise: the shadow");
        a.disable_vectors("shop", "orders", false).unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        // Only the parent's definition: the shadow collection stays as `b` holds it.
        page.collections.retain(|c| c.name == "orders");
        let mut progress = SnapshotProgress::whole_database();

        b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert!(!vector_state(&b).0, "off");
        assert!(b.get_collection("shop", "orders.__vectors").is_ok(), "and the vectors are kept");
    }

    /// Two origins' changes at one `Hlc`: ON from the lower node id, OFF from the higher.
    /// The whole `Stamp` orders them (the node breaks the tie), so the OFF wins.
    fn on_and_off_at_one_hlc() -> (Stamp, Stamp) {
        let hlc = Hlc::new(crate::engine::physical_now_ms() + 60_000, 0);
        let x = NodeId::from_bytes([1; 16]);
        let y = NodeId::from_bytes([2; 16]);
        (Stamp::new(hlc, x, Epoch::ZERO), Stamp::new(hlc, y, Epoch::ZERO))
    }

    #[test]
    fn two_origins_at_one_hlc_converge_whatever_the_order_by_entries() {
        let (on_at, off_at) = on_and_off_at_one_hlc();
        for order in [[true, false], [false, true]] {
            let (m, _dm) = engine();
            let orders = m.create_collection("shop", "orders").unwrap();
            let change = |on: bool| {
                let stamp = if on { on_at } else { off_at };
                crate::engine::ddl_entry(
                    stamp,
                    OpKind::ConfigureVectors,
                    orders.id,
                    &kimmy_core::VectorSet {
                        db: "shop".into(),
                        collection: "orders".into(),
                        config: on.then(vector_config),
                    },
                )
                .unwrap()
            };
            for on in order {
                m.apply_batch(std::slice::from_ref(&change(on))).unwrap();
            }
            assert_eq!(
                vector_state(&m),
                (false, Some(off_at)),
                "order {order:?}: the higher node wins the tie, whichever came first"
            );
        }
    }

    #[test]
    fn two_origins_at_one_hlc_converge_whatever_the_order_by_page() {
        let (on_at, off_at) = on_and_off_at_one_hlc();
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let template = a.snapshot_page(None, None).unwrap();
        let page_of = |on: bool| {
            let mut page = template.clone();
            page.collections.retain(|c| c.name == "orders");
            let stamp = if on { on_at } else { off_at };
            for state in &mut page.collections {
                state.vector = on.then(vector_config);
                state.vector_changed = Some(stamp);
            }
            page.versions.insert(on_at.origin(), on_at.hlc);
            page.versions.insert(off_at.origin(), off_at.hlc);
            page
        };
        for order in [[true, false], [false, true]] {
            let (m, _dm) = engine();
            m.create_collection("shop", "orders").unwrap();
            for on in order {
                let mut progress = SnapshotProgress::whole_database();
                m.apply_snapshot_page(a.node_id(), &mut progress, &page_of(on)).unwrap();
            }
            assert_eq!(
                vector_state(&m),
                (false, Some(off_at)),
                "order {order:?}: the higher node wins the tie, whichever page came first"
            );
        }
    }

    #[test]
    fn a_restart_mints_no_vector_change_below_one_a_completed_snapshot_applied() {
        // The page's stamp is far ahead of the wall clock and has no entry in the oplog:
        // only the version vector, raised by the snapshot's grant, names it. A clock
        // resumed from the oplog tail alone would mint the next change below it.
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let ahead = Hlc::new(crate::engine::physical_now_ms() + 60_000, 0);
        let mut page = a.snapshot_page(None, None).unwrap();
        for state in &mut page.collections {
            if let Some(stamp) = &mut state.vector_changed {
                stamp.hlc = ahead;
            }
        }
        page.versions.insert(a.origin(), ahead);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        drop(b);
        {
            let c = Engine::open(&path).unwrap();
            c.create_collection("shop", "orders").unwrap();
            let mut progress = SnapshotProgress::whole_database();
            c.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert!(!vector_state(&c).0, "premise: applied");
        }

        let reopened = Engine::open(&path).unwrap();
        reopened.configure_vectors("shop", "orders", vector_config()).unwrap();

        let (_, stamp) = vector_state(&reopened);
        assert!(stamp.unwrap().hlc > ahead, "stamped above the page's after a restart: {stamp:?}");
    }

    #[test]
    fn a_restart_resumes_the_clock_from_the_version_vectors_as_well_as_the_oplog() {
        // A completed snapshot raises the vectors over what its sender covered, and the
        // stamps it covers need not be in the oplog. The clock had folded them in; a
        // restart must not lose them.
        let (a, _da) = aged_origin(3);
        let ahead = Hlc::new(crate::engine::physical_now_ms() + 60_000, 0);
        let mut page = a.snapshot_page(None, None).unwrap();
        page.versions.insert(a.origin(), ahead);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let c = Engine::open(&path).unwrap();
            let mut progress = SnapshotProgress::whole_database();
            c.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert!(progress.is_complete(), "premise");
        }

        let reopened = Engine::open(&path).unwrap();

        assert!(reopened.clock_last() >= ahead, "{:?} < {ahead:?}", reopened.clock_last());
    }

    #[test]
    fn a_restart_after_a_partial_snapshot_still_mints_above_the_standing_stamp() {
        // Only the first page has landed: no grant yet, so no vector names the stamp the
        // definition carried, and the oplog tail is below it. The local change is
        // stamped above the one it replaces all the same, whatever the clock says.
        let (a, _da, _b, _db) = both_hold_a_configuration();
        let ca = a.get_collection("shop", "orders").unwrap();
        for i in 0..(SNAPSHOT_PAGE as i64 + 20) {
            a.insert(&ca, doc! { "_id": i }).unwrap();
        }
        a.disable_vectors("shop", "orders", false).unwrap();
        let ahead = Hlc::new(crate::engine::physical_now_ms() + 60_000, 0);
        let mut page = a.snapshot_page(None, None).unwrap();
        assert!(page.next.is_some(), "premise: more than one page");
        for state in &mut page.collections {
            if let Some(stamp) = &mut state.vector_changed {
                stamp.hlc = ahead;
            }
        }
        page.versions.insert(a.origin(), ahead);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let c = Engine::open(&path).unwrap();
            c.create_collection("shop", "orders").unwrap();
            c.configure_vectors("shop", "orders", vector_config()).unwrap();
            let mut progress = SnapshotProgress::whole_database();
            c.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            let (on, stamp) = vector_state(&c);
            assert!(!on && stamp.unwrap().hlc == ahead, "premise: the first page applied");
        }

        let reopened = Engine::open(&path).unwrap();
        reopened.configure_vectors("shop", "orders", vector_config()).unwrap();

        let (_, stamp) = vector_state(&reopened);
        assert!(stamp.unwrap().hlc > ahead, "a change never moves the stamp backwards: {stamp:?}");
    }

    #[test]
    fn a_disable_of_a_configuration_already_off_is_stamped_and_logged() {
        // So its stamp is in the servable vector and a page carrying it passes the
        // receiver's coverage gate; a retried disable now writes.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let before = a.commits();
        let mut rx = a.subscribe();

        assert!(!a.disable_vectors("shop", "orders", false).unwrap(), "nothing was on");

        assert_eq!(a.commits() - before, 1, "one commit");
        let entry = rx.try_recv().expect("and its entry");
        assert_eq!(entry.kind, OpKind::ConfigureVectors);
        let stamp = a.get_collection("shop", "orders").unwrap().vector_changed;
        assert_eq!(stamp, Some(entry.stamp));
        assert!(a.version_vector().unwrap().get(entry.stamp.origin()) >= entry.stamp.hlc);
    }

    #[test]
    fn a_page_off_from_a_disable_that_changed_nothing_still_turns_a_configuration_off() {
        // The sender never had it on; its disable is the dated fact that says off.
        let (a, _da) = engine();
        a.create_collection("shop", "orders").unwrap();
        let (b, _db) = engine();
        b.create_collection("shop", "orders").unwrap();
        b.configure_vectors("shop", "orders", vector_config()).unwrap();
        // The two engines' stamps come from physical time and a tie is broken by node
        // id, so the disable is made later than the configuration by witnessing it.
        let on = vector_state(&b).1.expect("a configuration is stamped");
        a.witness(&on);
        a.disable_vectors("shop", "orders", false).unwrap();
        let off = vector_state(&a).1.expect("so is a disable that changed nothing");
        assert!(off > on, "premise: the disable is the later fact: {off:?} vs {on:?}");
        age_the_oplog_out(&a);

        transfer(&b, &a);

        assert!(!vector_state(&b).0);
    }

    /// `vector_config()` at another width.
    fn vector_config_of(dim: usize) -> kimmy_core::VectorConfig {
        kimmy_core::VectorConfig { dim, ..vector_config() }
    }

    /// `a` turned it off and on again at width 16; `b` still holds width 8 with a stored
    /// vector of that width. The oplog is aged out, so `b` can only take the page.
    fn a_width_changed_through_an_off() -> (Engine, tempfile::TempDir, Engine, tempfile::TempDir) {
        let (a, da, b, db) = both_hold_a_configuration();
        let shadow = b.get_collection("shop", "orders.__vectors").unwrap();
        b.put_vectors(
            &shadow,
            &kimmy_core::DocId::Int64(1),
            &[kimmy_core::VectorRecord {
                source: kimmy_core::DocId::Int64(1),
                chunk: 0,
                source_hlc: Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![0.5; 8],
                text: "eight".into(),
                config: None,
                text_fp: None,
            }],
        )
        .unwrap();
        assert!(a.disable_vectors("shop", "orders", false).unwrap());
        a.configure_vectors("shop", "orders", vector_config_of(16)).unwrap();
        age_the_oplog_out(&a);
        (a, da, b, db)
    }

    fn stored_widths(engine: &Engine) -> Vec<usize> {
        let shadow = engine.get_collection("shop", "orders.__vectors").unwrap();
        engine
            .get_vectors(&shadow, &kimmy_core::DocId::Int64(1))
            .unwrap()
            .iter()
            .map(|r| r.vector.len())
            .collect()
    }

    #[test]
    fn a_snapshot_takes_a_width_the_sender_changed_through_an_off() {
        // The sender cannot change a client-supplied width in place, so it turned the
        // configuration off between the two. A member that did not see the off refused
        // the page's width for ever.
        let (a, _da, b, _db) = a_width_changed_through_an_off();
        let want = a.get_collection("shop", "orders").unwrap();
        assert_eq!(want.vector.as_ref().map(|v| v.dim), Some(16), "premise");

        let mut progress = SnapshotProgress::whole_database();
        let page = a.snapshot_page(None, None).unwrap();
        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        let held = b.get_collection("shop", "orders").unwrap();
        assert_eq!(held.vector, want.vector, "the page's configuration");
        assert_eq!(held.vector_changed, want.vector_changed, "at the sender's stamp");
        assert_eq!(outcome.ddl_refused, 0, "applied, not refused");
        assert_eq!(stored_widths(&b), vec![8], "the stored vectors are kept, as for an off");
    }

    #[test]
    fn a_page_losing_on_its_stamp_changes_nothing_whatever_its_width() {
        // Judged below the last-writer-wins guard: a page that loses must not turn
        // anything off, and must not change the width on its way to losing.
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        a.configure_vectors("shop", "orders", vector_config_of(16)).unwrap();
        age_the_oplog_out(&a);
        std::thread::sleep(std::time::Duration::from_millis(5));
        b.configure_vectors("shop", "orders", vector_config()).unwrap();
        let before = b.get_collection("shop", "orders").unwrap();
        assert!(before.vector_changed > a.get_collection("shop", "orders").unwrap().vector_changed);

        transfer(&b, &a);

        assert_eq!(b.get_collection("shop", "orders").unwrap(), before);
    }

    #[test]
    fn a_page_naming_a_width_change_its_coverage_does_not_name_changes_nothing() {
        // The exemption sits after the coverage gate (ADR-163): a stamp the sender's own
        // vector does not name is ignored whole, and nothing is turned off on the way.
        let (a, _da, b, _db) = a_width_changed_through_an_off();
        let before = b.get_collection("shop", "orders").unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        let stamp = page.collections.iter().find_map(|c| c.vector_changed).unwrap();
        page.versions.insert(stamp.origin(), stamp.hlc.predecessor());
        let mut progress = SnapshotProgress::whole_database();

        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert_eq!(b.get_collection("shop", "orders").unwrap(), before);
        assert_eq!(outcome.ddl_refused, 0, "ignored, not refused");
    }

    #[test]
    fn a_vector_configuration_this_node_cannot_hold_is_skipped_and_the_page_lands() {
        // Any refusal the entries path settles, the page settles: raised, it failed the
        // page every round and left the member catching up with the marker set.
        let (a, _da, b, _db) = both_hold_a_configuration();
        let mut page = a.snapshot_page(None, None).unwrap();
        let held = b.get_collection("shop", "orders").unwrap();
        let newer = Stamp::new(
            held.vector_changed.unwrap().hlc.successor(),
            held.vector_changed.unwrap().node,
            held.vector_changed.unwrap().epoch,
        );
        for state in &mut page.collections {
            if state.name == "orders" {
                state.vector = Some(kimmy_core::VectorConfig { fields: vec![], ..vector_config() });
                state.vector_changed = Some(newer);
            }
        }
        page.versions.insert(newer.origin(), newer.hlc);
        let mut progress = SnapshotProgress::whole_database();

        let outcome = b.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();

        assert_eq!(outcome.ddl_refused, 1);
        assert_eq!(b.get_collection("shop", "orders").unwrap().vector, held.vector);
    }

    #[test]
    fn a_refused_page_records_no_stamp_so_a_later_valid_page_applies() {
        // The refusal is not the change: a stamp recorded for it would make the
        // last-writer-wins guard turn away the same or a later configuration, and the
        // member would stay diverged with only the counter to show it.
        let (a, _da, b, _db) = both_hold_a_configuration();
        let held = b.get_collection("shop", "orders").unwrap();
        let first = held.vector_changed.unwrap();
        let second = Stamp::new(first.hlc.successor(), first.node, first.epoch);
        let third = Stamp::new(second.hlc.successor(), first.node, first.epoch);
        let page_at = |stamp: Stamp, config: kimmy_core::VectorConfig| {
            let mut page = a.snapshot_page(None, None).unwrap();
            page.collections.retain(|state| state.name == "orders");
            for state in &mut page.collections {
                state.vector = Some(config.clone());
                state.vector_changed = Some(stamp);
            }
            page.versions.insert(stamp.origin(), stamp.hlc);
            page
        };

        let refused =
            page_at(second, kimmy_core::VectorConfig { fields: vec![], ..vector_config() });
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &refused)
            .unwrap();
        assert_eq!(outcome.ddl_refused, 1, "premise: refused");
        assert_eq!(vector_state(&b), (true, Some(first)), "and no stamp recorded for it");

        // The same stamp with a valid configuration, then a newer one: both apply.
        let valid = page_at(second, vector_config_of(8));
        b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &valid)
            .unwrap();
        assert_eq!(vector_state(&b), (true, Some(second)));
        let newer = page_at(third, vector_config_of(16));
        let outcome = b
            .apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &newer)
            .unwrap();
        assert_eq!(outcome.ddl_refused, 0);
        assert_eq!(vector_state(&b), (true, Some(third)));
        assert_eq!(b.get_collection("shop", "orders").unwrap().vector.unwrap().dim, 16);
    }

    #[test]
    fn a_collection_dropped_while_the_page_applies_does_not_fail_it() {
        let (a, _da, b, _db) = both_hold_a_configuration();
        a.disable_vectors("shop", "orders", false).unwrap();
        let mut page = a.snapshot_page(None, None).unwrap();
        page.collections.retain(|state| state.name == "orders");
        let b = std::sync::Arc::new(b);
        let dropping = std::sync::Arc::clone(&b);

        let (applied, dropped) = crate::sync::race_hooks::race(
            crate::sync::race_hooks::Race::RestoreDefinitions,
            move || dropping.drop_collection("shop", "orders"),
            || b.apply_snapshot_page(a.node_id(), &mut SnapshotProgress::whole_database(), &page),
        );

        dropped.expect("the drop applies");
        applied.expect("and the page, which has nowhere to put its definition, still lands");
    }
}

/// ADR-180: a snapshot restore appends the entry behind each index definition
/// it restores, at the origin's stamp, so that the member can serve onward
/// what it holds.
#[cfg(test)]
mod relog {
    use super::*;
    use bson::{Bson, doc};

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        (Engine::open(&dir.path().join("kimmy.redb")).unwrap(), dir)
    }

    fn field(path: &str) -> crate::meta::IndexField {
        crate::meta::IndexField { path: path.into(), descending: false }
    }

    /// A page as the transport carries it: through BSON. A rebuilt entry is
    /// only as exact as the definition that reaches the receiver, and the
    /// in-process transfer never serialises.
    fn over_the_wire(page: SnapshotPage) -> SnapshotPage {
        bson::deserialize_from_slice(&bson::serialize_to_vec(&page).unwrap()).unwrap()
    }

    /// A whole-database snapshot of `from` into `into`, page by page.
    fn transfer(into: &Engine, from: &Engine) -> Result<()> {
        let mut progress = SnapshotProgress::whole_database();
        let mut waited = false;
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope())?;
            let outcome = crate::test_pull::counted(
                &mut pages_applied,
                8,
                into.apply_snapshot_page(from.node_id(), &mut progress, &over_the_wire(page))?,
            );
            assert!(
                outcome.clock_refused.is_none(),
                "a page refused until due by the clock bound never completes: {outcome:?}"
            );
            // As `transfer_under`: the purger runs between rounds, once.
            if outcome.purge_pending.is_some() {
                assert!(!waited, "a page waited on a purge the purger had finished: {outcome:?}");
                waited = true;
                into.finish_purges_now()?;
                continue;
            }
            waited = false;
        }
        Ok(())
    }

    /// Every `CreateIndex` entry `engine` holds, as the bytes it stores.
    fn index_entries(engine: &Engine) -> Vec<(Stamp, Vec<u8>)> {
        engine
            .entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .filter(|e| e.kind == OpKind::CreateIndex)
            .map(|e| (e.stamp, codec::encode_oplog_entry(&e)))
            .collect()
    }

    fn logged(entry: &OplogEntry) -> kimmy_core::IndexCreate {
        bson::deserialize_from_slice(entry.body.as_ref().unwrap()).unwrap()
    }

    /// `A` holds `shop.orders` with an index `by_x` it created, and returns
    /// the entry it logged for it. Made so that an entry logged as observed
    /// would differ from any rebuild: the collection already holds an array
    /// when the index is created, so the origin's own build is multikey —
    /// while a fresh receiver restores definitions before documents, and its
    /// build is not. The partial filter holds an `Int64` small enough that the
    /// metadata encoding read it back as an `Int32` before ADR-182, and keeps
    /// it now.
    fn origin_with_an_index(a: &Engine) -> OplogEntry {
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1, "x": [1, 2], "tier": "gold", "age": 30_i64 }).unwrap();
        let sent = doc! { "tier": "gold", "age": { "$gte": 5_i64 } };
        let created = a
            .create_index_with(
                "shop",
                "orders",
                vec![field("x")],
                false,
                crate::meta::Enforcement::Local,
                Some("by_x".into()),
                None,
                Some(sent.clone()),
            )
            .unwrap();
        a.insert(&orders, doc! { "_id": 2, "x": 2, "tier": "gold", "age": 40_i64 }).unwrap();

        // What the fixture has to be able to see. Were the multikey premise to
        // stop holding, the entry would equal a rebuild whether or not the
        // origin normalised it, and the tests below would pass without testing
        // that. The filter is stored as sent (ADR-182), so an entry and a
        // rebuild agree on it by construction.
        assert!(created.multikey, "premise: the origin's build of the index is multikey");
        let standing = a.get_collection("shop", "orders").unwrap();
        assert_eq!(
            standing.index("by_x").unwrap().partial_filter.as_ref(),
            Some(&sent),
            "the filter every member stores is the one the client sent"
        );
        let stamp = created.created.expect("a local create stamps the definition");
        let entry = a.oplog_entry(&stamp).unwrap().expect("the origin logged the create");
        assert!(!logged(&entry).index.multikey, "the origin's entry is not multikey");
        entry
    }

    #[test]
    fn the_metadata_encoding_keeps_a_filter_as_it_was_sent() {
        // What makes a rebuilt entry exact: the origin logs a definition as
        // it is stored, and a rebuild logs one a page carried. Since ADR-182
        // storing is the identity on a filter, so that holds trivially and
        // for every type -- including the two the relaxed encoding changed, a
        // small `Int64` and a generic `Binary`, which ADR-180 worked around by
        // logging the stored form.
        let filter = doc! {
            "int32": 5_i32, "int64-small": 5_i64, "int64-large": 5_000_000_000_i64,
            "double": 1.0_f64, "string": "s", "bool": true, "null": Bson::Null,
            "date": bson::DateTime::from_millis(1_700_000_000_000),
            "oid": bson::oid::ObjectId::parse_str("65a1b2c3d4e5f60718293a4b").unwrap(),
            "binary": bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1, 2] },
            "uuid": bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: vec![0; 16] },
            "array": [1_i64, 2], "nested": { "z": 1_i64, "a": 2 },
            "timestamp": Bson::Timestamp(bson::Timestamp { time: 5, increment: 1 }),
            "regex": Bson::RegularExpression(bson::Regex {
                pattern: "^a".try_into().unwrap(),
                options: "i".try_into().unwrap(),
            }),
            "code": Bson::JavaScriptCode("x".into()), "symbol": Bson::Symbol("s".into()),
            "max": Bson::MaxKey, "min": Bson::MinKey, "undefined": Bson::Undefined,
        };
        let definition = |f: &bson::Document| IndexMeta {
            id: IndexMeta::derive_id("f"),
            name: "f".into(),
            fields: vec![field("f")],
            unique: false,
            enforcement: Default::default(),
            multikey: false,
            expire_after_secs: None,
            partial_filter: Some(f.clone()),
            created: None,
        };
        let store = |f: &bson::Document| {
            crate::index::as_stored(definition(f)).unwrap().partial_filter.unwrap()
        };
        let once = store(&filter);
        assert_eq!(once, filter, "the encoding keeps every type of the filter as sent");

        // And `as_stored` is what the store does: the filter an index is
        // created with reads back from the metadata as `as_stored` says. The
        // regex is split out of this step. `as_stored` is an encoding and keeps
        // it as sent (asserted above), but creating an index parses the filter,
        // and a regular expression as a field's value is a pattern in a filter
        // (ADR-267), which the partial-filter language does not have, so a
        // create with it is refused. What this step protects (ADR-182: storing is
        // the identity) holds for every other type.
        let create = |f: &bson::Document| {
            let (e, _d) = engine();
            e.create_collection("shop", "orders").unwrap();
            let created = e.create_index_with(
                "shop",
                "orders",
                vec![field("f")],
                false,
                crate::meta::Enforcement::Local,
                Some("f".into()),
                None,
                Some(f.clone()),
            );
            (e, created, _d)
        };
        let mut without_regex = filter.clone();
        without_regex.remove("regex");
        let kept = store(&without_regex);
        let (e, created, _d) = create(&without_regex);
        created.unwrap();
        let held = e.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("f").unwrap().partial_filter.as_ref(), Some(&kept));
        let (_e, refused, _d) = create(&filter);
        let err = refused.expect_err("a regular expression is not a partial-filter value");
        assert!(
            matches!(&err, crate::error::StorageError::Core(kimmy_core::Error::InvalidQuery(m))
                if m.contains("regular expression")),
            "{err:?}"
        );
    }

    #[test]
    fn a_restored_definition_is_logged_at_the_origins_stamp_in_the_origins_bytes() {
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);

        transfer(&p, &a).unwrap();

        assert_eq!(
            index_entries(&p),
            vec![(origin.stamp, codec::encode_oplog_entry(&origin))],
            "P holds the origin's entry, byte for byte, and nothing else"
        );
        assert_eq!(p.ddl_relogged(), 1, "counted once");
    }

    #[test]
    fn a_member_whose_documents_make_the_index_multikey_rebuilds_the_same_bytes() {
        // The other side of `multikey`. The origin created the index over no
        // array; this member already holds one, so its own build of the
        // restored definition is multikey, and an entry logged as observed
        // would say so under the origin's stamp.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1, "x": 1 }).unwrap();
        p.apply_batch(
            &a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries,
        )
        .unwrap();
        let held = p.get_collection("shop", "orders").unwrap();
        p.insert(&held, doc! { "_id": 2, "x": [3, 4] }).unwrap();
        let created =
            a.create_index("shop", "orders", vec![field("x")], false, Some("by_x".into())).unwrap();
        assert!(!created.multikey, "premise: the origin's build is not multikey");
        let origin = a.oplog_entry(&created.created.unwrap()).unwrap().unwrap();

        transfer(&p, &a).unwrap();

        let rebuilt = p.get_collection("shop", "orders").unwrap();
        assert!(rebuilt.index("by_x").unwrap().multikey, "premise: this member's build is");
        assert_eq!(index_entries(&p), vec![(origin.stamp, codec::encode_oplog_entry(&origin))]);
    }

    /// The `_id`s `index` holds on `engine`, over its whole range.
    fn members(engine: &Engine, index: &str) -> Vec<Bson> {
        let coll = engine.get_collection("shop", "orders").unwrap();
        let id = coll.index(index).unwrap().id;
        let keys = crate::index::scan_range(
            engine,
            crate::WalkScope::Request,
            coll.id,
            id,
            &[],
            None,
            crate::index::Unkeyed::Include,
        )
        .unwrap();
        let mut ids: Vec<Bson> = keys
            .into_iter()
            .filter_map(|key| engine.get_by_encoded_key(&coll, &key).unwrap())
            .map(|doc| doc.get("_id").unwrap().clone())
            .collect();
        ids.sort_by(kimmy_core::canonical_cmp);
        ids
    }

    #[test]
    fn every_member_indexes_what_a_binary_filter_selects() {
        // A generic `Binary` in a partial filter used to be stored as an
        // array, which selects different documents: the index held the
        // document whose `k` is `[[1, 2]]` and not the one whose `k` is the
        // binary (ADR-182). ADR-180 made every member build from that stored
        // form, so they agreed on the wrong membership. The filter is now
        // stored as sent, and every member -- the origin, a peer applying its
        // entry, and a member restoring from its snapshot -- holds the binary
        // document and not the array one.
        let binary = Bson::Binary(bson::Binary {
            subtype: bson::spec::BinarySubtype::Generic,
            bytes: vec![1, 2],
        });
        let (a, _da) = engine();
        let (r, _dr) = engine();
        let (p, _dp) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1, "k": binary.clone(), "x": 1 }).unwrap();
        a.insert(&orders, doc! { "_id": 2, "k": [[1, 2]], "x": 1 }).unwrap();
        r.apply_batch(
            &a.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries,
        )
        .unwrap();

        let sent = doc! { "k": binary };
        let created = a
            .create_index_with(
                "shop",
                "orders",
                vec![field("x")],
                false,
                crate::meta::Enforcement::Local,
                Some("by_x".into()),
                None,
                Some(sent.clone()),
            )
            .unwrap();
        let stored = a.get_collection("shop", "orders").unwrap();
        assert_eq!(stored.index("by_x").unwrap().partial_filter, Some(sent.clone()));
        assert_eq!(created.partial_filter, Some(sent), "the create answers with what is stored");

        let entry = a.oplog_entry(&created.created.unwrap()).unwrap().unwrap();
        r.apply_batch(std::slice::from_ref(&entry)).unwrap();
        transfer(&p, &a).unwrap();

        let binary_only = vec![Bson::Int32(1)];
        assert_eq!(members(&a, "by_x"), binary_only, "the origin");
        assert_eq!(members(&r, "by_x"), binary_only, "a peer that applied the entry");
        assert_eq!(members(&p, "by_x"), binary_only, "a member that restored it from a snapshot");
    }

    #[test]
    fn a_second_hop_relogs_the_origins_stamp_and_not_the_senders() {
        // One hop cannot tell "at the origin's stamp" from "at the sender's":
        // at one hop they are the same member. At two they are not.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let (q, _dq) = engine();
        let origin = origin_with_an_index(&a);

        transfer(&p, &a).unwrap();
        transfer(&q, &p).unwrap();

        assert_ne!(p.node_id(), a.node_id(), "premise: Q's sender is not the origin");
        assert_eq!(
            index_entries(&q),
            vec![(origin.stamp, codec::encode_oplog_entry(&origin))],
            "Q holds A's entry, at A's stamp, in A's bytes: minted by nobody"
        );
        assert_eq!(index_entries(&p), index_entries(&q), "and the same one P holds");
        assert_eq!(q.ddl_relogged(), 1);
    }

    #[test]
    fn a_relogged_entry_moves_no_coverage_until_the_snapshot_grants_it() {
        // State, not history, until the snapshot completes: part-way through,
        // this member holds the entry but not the origin's history around it,
        // and a window served across it would be the hole ADR-148 closes.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);
        let orders = a.get_collection("shop", "orders").unwrap();
        for i in 10..10 + SNAPSHOT_PAGE as i64 {
            a.insert(&orders, doc! { "_id": i, "x": i }).unwrap();
        }

        let mut progress = SnapshotProgress::whole_database();
        let first = a.snapshot_page(None, None).unwrap();
        assert!(first.next.is_some(), "premise: the snapshot takes more than one page");
        p.apply_snapshot_page(a.node_id(), &mut progress, &over_the_wire(first)).unwrap();
        assert!(
            p.oplog_entry(&origin.stamp).unwrap().is_some(),
            "the entry is appended with the definition, on the first page"
        );
        assert_eq!(p.version_vector().unwrap().get(a.origin()), Hlc::ZERO, "and covers nothing");

        let mut pages_applied = 0;
        while !progress.is_complete() {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                p.apply_snapshot_page(a.node_id(), &mut progress, &over_the_wire(page)).unwrap(),
            );
        }
        assert!(p.version_vector().unwrap().get(a.origin()) >= origin.stamp.hlc, "until granted");
        assert_eq!(p.held_len().unwrap(), 0, "and the grant releases its mark");
    }

    #[test]
    fn the_entry_commits_with_the_definition_or_not_at_all() {
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);

        crate::engine::relog_hooks::fail_next();
        assert!(transfer(&p, &a).is_err(), "premise: the injected failure was reached");

        let held = p.get_collection("shop", "orders").expect("the collection is its own commit");
        assert!(
            held.index("by_x").is_none(),
            "a definition committed without its entry is the defect, for as long as it lasts"
        );
        assert!(p.oplog_entry(&origin.stamp).unwrap().is_none());
        assert_eq!(p.ddl_relogged(), 0);

        transfer(&p, &a).unwrap();
        assert!(p.get_collection("shop", "orders").unwrap().index("by_x").is_some());
        assert_eq!(index_entries(&p), vec![(origin.stamp, codec::encode_oplog_entry(&origin))]);
        assert_eq!(p.ddl_relogged(), 1);
    }

    #[test]
    fn a_restore_appends_nothing_a_member_already_holds() {
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);

        // Twice from the origin: the second finds the definition and the
        // entry both here.
        transfer(&p, &a).unwrap();
        transfer(&p, &a).unwrap();
        assert_eq!(p.ddl_relogged(), 1, "the second restore appended nothing");

        // And the origin re-serving the entry in a window after the restore
        // does not give it a second copy.
        p.apply_batch(std::slice::from_ref(&origin)).unwrap();
        assert_eq!(index_entries(&p), vec![(origin.stamp, codec::encode_oplog_entry(&origin))]);
    }

    #[test]
    fn a_member_holding_the_origins_entry_keeps_its_bytes_through_a_restore() {
        // What an origin logged before ADR-180, for an index created over
        // documents that already held arrays: the multikey it observed. A
        // rebuild cannot produce it, so a restore that wrote over it would
        // replace the origin's entry with a reconstruction under the
        // origin's stamp.
        let (a, _da) = engine();
        let (m, _dm) = engine();
        let current = origin_with_an_index(&a);
        let mut before = logged(&current);
        before.index.multikey = true;
        let older = crate::engine::ddl_entry(
            current.stamp,
            OpKind::CreateIndex,
            current.collection,
            &before,
        )
        .unwrap();

        // M took it from the origin through the entries path.
        let orders = m.create_collection("shop", "orders").unwrap();
        m.insert(&orders, doc! { "_id": 1, "x": 1, "tier": "gold", "age": 30_i64 }).unwrap();
        m.apply_batch(std::slice::from_ref(&older)).unwrap();
        let held = m.oplog_entry(&older.stamp).unwrap().expect("M holds the entry");
        // The fixture must hold what the guard is for. If it ever stops --
        // regenerated from a build that normalises -- the rewrite changes
        // nothing and this test stops being able to see the guard.
        assert!(logged(&held).index.multikey, "premise: M holds an entry logged with multikey");
        assert_ne!(
            codec::encode_oplog_entry(&held),
            codec::encode_oplog_entry(&current),
            "premise: and a rebuild would differ from it"
        );

        transfer(&m, &a).unwrap();

        assert_eq!(
            codec::encode_oplog_entry(&m.oplog_entry(&older.stamp).unwrap().unwrap()),
            codec::encode_oplog_entry(&held),
            "the entry M already held is untouched"
        );
        assert_eq!(m.ddl_relogged(), 0);
    }

    /// [`transfer`], from a sender whose build recorded no creation stamp on
    /// an index definition.
    fn transfer_without_stamps(into: &Engine, from: &Engine) {
        let mut progress = SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        while !progress.is_complete() {
            let mut page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            for state in &mut page.collections {
                for index in &mut state.indexes {
                    index.created = None;
                }
            }
            crate::test_pull::counted(
                &mut pages_applied,
                8,
                into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
            );
        }
    }

    #[test]
    fn a_definition_restored_without_a_stamp_appends_nothing() {
        // There is no stamp to append an entry at, and one invented here
        // would be minting.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        origin_with_an_index(&a);

        transfer_without_stamps(&p, &a);

        assert!(p.get_collection("shop", "orders").unwrap().index("by_x").is_some());
        assert!(index_entries(&p).is_empty());
        assert_eq!(p.ddl_relogged(), 0);
    }

    #[test]
    fn a_definition_held_without_a_stamp_takes_the_pages_stamp_and_its_entry() {
        // The settle that adopts a stamp commits it with the entry at it.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);
        transfer_without_stamps(&p, &a);
        let held = p.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_x").unwrap().created, None, "premise: held with no stamp");

        transfer(&p, &a).unwrap();

        let held = p.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_x").unwrap().created, Some(origin.stamp));
        assert_eq!(index_entries(&p), vec![(origin.stamp, codec::encode_oplog_entry(&origin))]);
        assert_eq!(p.ddl_relogged(), 1);
    }

    #[test]
    fn a_definition_already_held_gets_its_entry_from_a_restore_when_the_oplog_lacks_it() {
        // A definition standing here under the page's stamp, with no entry
        // behind it -- retention collected it, or a restore made before
        // ADR-180 never wrote one. The entries path appends a creation of a
        // definition it already holds, and so does a restore.
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let origin = origin_with_an_index(&a);
        transfer(&p, &a).unwrap();
        p.collect_garbage_at(
            crate::physical_now_ms() + 1_000_000_000,
            crate::RetentionPolicy::new(0, u64::MAX),
        )
        .unwrap();
        let held = p.get_collection("shop", "orders").unwrap();
        assert_eq!(held.index("by_x").unwrap().created, Some(origin.stamp), "premise: held");
        assert!(index_entries(&p).is_empty(), "premise: with no entry behind it");

        transfer(&p, &a).unwrap();

        assert_eq!(index_entries(&p), vec![(origin.stamp, codec::encode_oplog_entry(&origin))]);
        assert_eq!(p.ddl_relogged(), 2, "the first restore's entry, and this one");
    }

    #[test]
    fn a_local_create_logs_the_definition_and_not_what_it_observed() {
        // The origin half of ADR-180's rule. An index created over documents
        // that already hold arrays is multikey here from its first commit,
        // and its entry says `false` all the same.
        let (a, _da) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        a.insert(&orders, doc! { "_id": 1, "tags": ["a", "b"] }).unwrap();
        let created = a.create_index("shop", "orders", vec![field("tags")], false, None).unwrap();

        assert!(created.multikey, "the definition returned and stored is what was observed");
        let entry = a.oplog_entry(&created.created.unwrap()).unwrap().unwrap();
        assert!(!logged(&entry).index.multikey, "the entry carries the definition alone");
    }

    #[test]
    fn a_receiver_sets_multikey_from_its_own_documents_whatever_the_entry_says() {
        // Why logging `false` loses nothing: no receiver reads the field. The
        // same entry, logged either way, makes one member multikey and leaves
        // another not, by what each holds.
        let (a, _da) = engine();
        let orders = a.create_collection("shop", "orders").unwrap();
        let created = a.create_index("shop", "orders", vec![field("tags")], false, None).unwrap();
        let entry = a.oplog_entry(&created.created.unwrap()).unwrap().unwrap();
        let _ = orders;

        for says in [false, true] {
            let mut body = logged(&entry);
            body.index.multikey = says;
            let sent =
                crate::engine::ddl_entry(entry.stamp, OpKind::CreateIndex, entry.collection, &body)
                    .unwrap();

            let (arrays, _d1) = engine();
            let held = arrays.create_collection("shop", "orders").unwrap();
            arrays.insert(&held, doc! { "_id": 1, "tags": ["a", "b"] }).unwrap();
            arrays.apply_batch(std::slice::from_ref(&sent)).unwrap();

            let (scalars, _d2) = engine();
            let held = scalars.create_collection("shop", "orders").unwrap();
            scalars.insert(&held, doc! { "_id": 1, "tags": "a" }).unwrap();
            scalars.apply_batch(std::slice::from_ref(&sent)).unwrap();

            let multikey = |e: &Engine| {
                e.get_collection("shop", "orders").unwrap().index("tags_1").unwrap().multikey
            };
            assert!(multikey(&arrays), "an entry saying {says}: arrays here make it multikey");
            assert!(!multikey(&scalars), "an entry saying {says}: none here leaves it not");
        }
    }
}
