//! Document reads and writes.
//!
//! Every mutation does three things in one redb transaction: write the
//! [`DocRecord`], append the [`OplogEntry`] describing it, and (from M1's index
//! work onward) update index entries. Doing them together is what lets the rest
//! of the system trust the log — there is no window in which a document is
//! changed but unlogged, or logged but not applied.
//!
//! Events reach live subscribers only *after* the commit succeeds, so a
//! subscriber can never observe a change that was rolled back.

use bson::{Bson, Document};
use kimmy_core::{
    CollectionId, DocId, DocRecord, Error as CoreError, MergePolicy, OpKind, OplogEntry,
    ResumeToken, Stamp, keyenc,
};
use redb::{ReadableDatabase, ReadableTable};
use tracing::warn;

use crate::codec::{self, FreshInsert};
use crate::combiner::Combined;
use crate::engine::{
    BulkWriteTables, Engine, Position, WriteTxn, WriterHolder, append_oplog, doc_range_after,
};
use crate::error::{Result, StorageError};
use crate::field_write;
use crate::index;
use crate::meta::CollectionMeta;
use crate::replicated_tables::ReplicatedTables;
use crate::state_memory::Before;
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// What an expiry delete found: the document deleted, kept because the guard declined it, or the
/// collection no longer standing, which ends the pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExpiryDelete {
    Deleted,
    Kept,
    CollectionGone,
}

/// Outcome of [`Engine::delete_undecodable`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UndecodableDelete {
    /// Tombstoned an undecodable live record.
    Removed,
    /// No standing collection or live record existed under `id`.
    NotFound,
    /// A live record existed and decoded cleanly; nothing was written.
    Decodable,
}

/// What the one delete body answers: the version the delete produced, a quiet decline, or a
/// collection that does not stand (asked for only by the expiry pass).
enum Deleted {
    Version(kimmy_core::DocVersion),
    Kept,
    CollectionGone,
}

/// Outcome of a write, so callers can report counts without a second read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct WriteOutcome {
    pub matched: bool,
    /// Whether an existing document was written over. `false` when the new
    /// body is byte for byte the stored one, which is not written at all
    /// (ADR-208), and for an upsert, which is `upserted` instead.
    pub modified: bool,
    pub upserted: bool,
    /// The stamp the write produced, when it wrote anything.
    ///
    /// What a caller hands back as `if_stamp` to make its next write
    /// conditional on nothing having happened in between.
    pub stamp: Option<Stamp>,
    /// The version identity the write produced: [`Self::stamp`] under the `document` policy, the
    /// stamp and the hash of the merged state (an etag) under `field`. `None` when nothing was
    /// written.
    pub version: Option<kimmy_core::DocVersion>,
}

/// A bulk insert's failure, and which document caused it.
///
/// A batch is all-or-nothing, so nothing survives to point at: without the
/// position the caller would know only that one of their documents was bad.
#[derive(Debug)]
pub struct BulkInsertError {
    /// Position in the submitted batch, absent when the transaction itself
    /// failed rather than any one document.
    pub index: Option<usize>,
    pub source: StorageError,
}

impl BulkInsertError {
    /// A failure of the transaction rather than of a document.
    pub(crate) fn transaction(e: impl Into<StorageError>) -> Self {
        Self { index: None, source: e.into() }
    }
}

impl std::fmt::Display for BulkInsertError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.index {
            Some(i) => write!(f, "document at index {i}: {}", self.source),
            None => write!(f, "{}", self.source),
        }
    }
}

impl std::error::Error for BulkInsertError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Outcome of [`Engine::read_versioned_covering_raw`].
pub enum RawDocReadOutcome {
    /// Document found and passed to the caller's callback.
    Found,
    /// Document is absent or tombstoned.
    NotFound,
    /// Vector shadow collection: caller should check settlement and read via the
    /// general path.
    Fallback(Box<crate::Resolved>),
}

/// The conventional primary-key field name.
pub const ID_FIELD: &str = "_id";

/// The writes of one [`Engine::write_batch`], and the entries they produced.
///
/// Constructible only by `write_batch`, which is what keeps the writer
/// inside the crate: a caller can compose replaces and deletes into one
/// commit but never hold, commit or abort the transaction itself. Each write
/// mints its own stamp under the writer (ADR-148) and its entry is kept here,
/// in the order written, for the engine to publish after the one commit.
///
/// A write that fails poisons the scope. The in-transaction forms write the
/// document before its index entries and its oplog entry, so a failure part
/// way through leaves the transaction holding a document nothing indexes
/// and nothing logs; every caller inside this crate aborts on that, but a
/// closure outside it may ignore the error and carry on. So the first
/// failure is remembered here: every later write on the scope refuses
/// without writing, and `write_batch` aborts the scope whatever the closure
/// answers. A torn commit is not something a caller can opt into.
///
/// A scope also carries what must happen only *after* its commit. A vector
/// write through [`Self::put_vectors`] or [`Self::delete_vectors`] names
/// the shadow collection it changed, and `write_batch` bumps that
/// collection's vector generation once the commit has landed — never inside
/// the scope, where a bump would let an index build read the new generation
/// against data the commit had not yet made visible, and be served as fresh
/// for it.
pub struct WriteScope<'a> {
    pub(crate) engine: &'a Engine,
    txn: WriteTxn<'a>,
    entries: Vec<OplogEntry>,
    /// Whether anything has landed in the transaction: a write that produced
    /// an entry, or a consumer position, which produces none. A scope that
    /// wrote nothing is aborted, not committed.
    wrote: bool,
    /// Shadow collections whose chunk ids this scope moved, each once, counted
    /// in the commit itself (`crate::vectors::bump_vector_renames`).
    vector_renames: Vec<CollectionId>,
    /// The first write that failed, as its error read; `Some` means the
    /// transaction may hold a partial write and can never commit.
    poisoned: Option<String>,
}

impl WriteScope<'_> {
    /// Whether a chunk set whose oldest source cell is `oldest` was made from what the bound of `shadow`'s parent has
    /// ended, as this scope's transaction has it (`vector_source`).
    pub(crate) fn chunks_made_from_history(
        &self,
        shadow: &CollectionMeta,
        oldest: Option<kimmy_core::Hlc>,
    ) -> Result<bool> {
        let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
            return Ok(false);
        };
        if oldest.is_none() {
            return Ok(false);
        }
        let collections = self.txn.open_table(tables::COLLECTIONS)?;
        let bound = crate::vector_source::bound_in(&self.txn, &collections, &shadow.db, base)?;
        Ok(crate::vector_source::source_is_history(oldest, bound))
    }

    /// The collection a vector collection holds the vectors of, as this scope's transaction has it. `None` where `shadow`
    /// is no vector collection's name or its collection is not here.
    pub(crate) fn parent_of_the_shadow(
        &self,
        shadow: &CollectionMeta,
    ) -> Result<Option<CollectionMeta>> {
        let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
            return Ok(None);
        };
        let collections = self.txn.open_table(tables::COLLECTIONS)?;
        let Some(row) = collections.get((shadow.db.as_str(), base))? else {
            return Ok(None);
        };
        Ok(Some(crate::codec::from_row::<CollectionMeta>(row.value())?))
    }

    /// [`Engine::replace`], into this scope's transaction.
    pub fn replace(
        &mut self,
        coll: &CollectionMeta,
        id: &DocId,
        doc: Document,
        upsert: bool,
    ) -> Result<WriteOutcome> {
        self.refuse_if_poisoned()?;
        let (outcome, entry) = self
            .engine
            .replace_in_txn(&self.txn, coll, id, doc, upsert, Condition::default())
            .map_err(|e| self.poison(e))?;
        self.wrote |= entry.is_some();
        self.entries.extend(entry);
        Ok(outcome)
    }

    /// [`Engine::insert`], into this scope's transaction.
    pub fn insert(&mut self, coll: &CollectionMeta, doc: Document) -> Result<DocId> {
        self.refuse_if_poisoned()?;
        let (id, entry) =
            self.engine.insert_in_txn(&self.txn, coll, doc).map_err(|e| self.poison(e))?;
        self.wrote = true;
        self.entries.push(entry);
        Ok(id)
    }

    /// The stamp minted by the most recent write in this scope, if any.
    pub fn last_entry_stamp(&self) -> Option<Stamp> {
        self.entries.last().map(|entry| entry.stamp)
    }

    /// [`Engine::get`], read in this scope's transaction: under the writer,
    /// so nothing can change the document between this read and a write of
    /// it in the same scope, and seeing what the scope has already written.
    pub fn get(&self, coll: &CollectionMeta, id: &DocId) -> Result<Option<Document>> {
        let key = doc_key(id)?;
        let docs = self.txn.open_table(tables::DOCS)?;
        match docs.get((coll.id.0, key.as_slice()))? {
            Some(raw) => Ok(codec::decode_doc_record(raw.value())?.document()?),
            None => Ok(None),
        }
    }

    /// [`Engine::for_each_doc`], read in this scope's transaction, as
    /// [`Self::get`] is. Return `false` from `f` to stop.
    pub fn for_each_doc<F>(&self, coll: &CollectionMeta, f: F) -> Result<()>
    where
        F: FnMut(DocId, Document) -> Result<bool>,
    {
        self.for_each_doc_after(coll, None, f)
    }

    /// [`Engine::for_each_doc_after`], read in this scope's transaction, as
    /// [`Self::get`] is: the documents after the encoded key `after`. Return
    /// `false` from `f` to stop.
    pub(crate) fn for_each_doc_after<F>(
        &self,
        coll: &CollectionMeta,
        after: Option<&[u8]>,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(DocId, Document) -> Result<bool>,
    {
        let docs = self.txn.open_table(tables::DOCS)?;
        for entry in docs.range(doc_range_after(coll.id, after))? {
            let (_, value) = entry?;
            let record = codec::decode_doc_record(value.value())?;
            if record.deleted {
                continue;
            }
            let doc = kimmy_core::document_of_body(&record.body)?;
            let id = extract_id(&doc)?;
            if !f(id, doc)? {
                break;
            }
        }
        Ok(())
    }

    /// [`Engine::delete`], into this scope's transaction.
    pub fn delete(&mut self, coll: &CollectionMeta, id: &DocId) -> Result<bool> {
        self.refuse_if_poisoned()?;
        let entry = self
            .engine
            .delete_in_txn(&self.txn, coll, id, None, |_, _| Ok(true))
            .map_err(|e| self.poison(e))?;
        let removed = entry.is_some();
        self.wrote |= removed;
        self.entries.extend(entry);
        Ok(removed)
    }

    /// [`Engine::put_consumer_position`], into this scope's transaction.
    ///
    /// The third kind of write a scope takes, and the one with nothing to
    /// publish: a consumer's position is a row in the metadata table, not a
    /// document, so it mints no stamp and yields no entry — ADR-148 is not
    /// engaged — but it is a write all the same, and a scope holding only a
    /// position commits. What it buys is the embedding worker's checkpoint
    /// riding in the same commit as the batch it covers (ADR-125), rather
    /// than in one of its own. Under the same poison rule as `replace` and
    /// `delete`: a failed write here is refused every write after it, and
    /// the scope aborts.
    pub fn put_consumer_position(&mut self, consumer: &str, token: ResumeToken) -> Result<()> {
        self.refuse_if_poisoned()?;
        self.engine
            .put_consumer_position_in_txn(&self.txn, consumer, token)
            .map_err(|e| self.poison(e))?;
        self.wrote = true;
        Ok(())
    }

    /// [`Engine::mark_if_left_without_a_vector_in_txn`], in this scope's transaction. A mark written is a write: a
    /// scope that wrote nothing else commits for it.
    pub(crate) fn mark_if_left_without_a_vector(
        &mut self,
        parent: &CollectionMeta,
        source: &DocId,
    ) -> Result<()> {
        self.refuse_if_poisoned()?;
        let marked = self
            .engine
            .mark_if_left_without_a_vector_in_txn(&self.txn, parent, source)
            .map_err(|e| self.poison(e))?;
        self.wrote |= marked;
        Ok(())
    }

    /// This scope's transaction, for the reads and removals the rules of one set of vectors make under the writer.
    pub(crate) fn txn(&self) -> &WriteTxn<'_> {
        &self.txn
    }

    /// Note that this scope wrote into its transaction without an entry (a row removed by the rules of one set), so
    /// that it commits.
    pub(crate) fn note_written(&mut self) {
        self.wrote = true;
    }

    /// Note that this scope changed a shadow collection's vectors, so
    /// [`WriteTxn::commit`] bumps its generation immediately after `redb`
    /// commits (before releasing `writer_gate`).
    pub(crate) fn touch_vector_generation(&mut self, shadow: CollectionId) {
        self.txn.note_vector_generation(shadow);
    }

    /// Note that this scope moved a shadow collection's chunks to other ids,
    /// so `write_batch` counts it in the commit ([`Engine::vector_renames`]).
    pub(crate) fn note_vector_renames(&mut self, shadow: CollectionId) {
        if !self.vector_renames.contains(&shadow) {
            self.vector_renames.push(shadow);
        }
    }

    /// Remember the first failure and hand it back unchanged: the caller
    /// sees the error it caused, and the scope sees that it can never
    /// commit.
    fn poison(&mut self, e: StorageError) -> StorageError {
        self.poisoned.get_or_insert_with(|| e.to_string());
        e
    }

    fn refuse_if_poisoned(&self) -> Result<()> {
        match &self.poisoned {
            Some(first) => Err(Self::poisoned_error(first)),
            None => Ok(()),
        }
    }

    /// The error a poisoned scope answers with, on every write after the
    /// failure and from `write_batch` itself. A `Transaction` error, because
    /// that is what it is: the transaction cannot be committed.
    fn poisoned_error(first: &str) -> StorageError {
        StorageError::Transaction(format!(
            "a write inside this scope failed and the scope cannot commit: {first}"
        ))
    }
}

/// What a read walk hands its visitor besides the document: the document's version identity and,
/// when the read asked which writes the copy has seen (`covers`), the answer per write asked, in
/// order. Both are computed from the record bytes the document was decoded from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Seen {
    pub version: kimmy_core::DocVersion,
    pub covers: Vec<bool>,
}

impl From<kimmy_core::DocVersion> for Seen {
    fn from(version: kimmy_core::DocVersion) -> Self {
        Self { version, covers: Vec::new() }
    }
}

impl From<Stamp> for Seen {
    fn from(stamp: Stamp) -> Self {
        Self::from(kimmy_core::DocVersion::Stamp(stamp))
    }
}

/// The version a conditional write is held to: the stamp of the live document and, for a `field`
/// document, the hash of its merged state. The default is no condition.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Condition {
    pub stamp: Option<Stamp>,
    pub state: Option<kimmy_core::StateHash>,
}

/// How a local `Field` insert encodes its merge state in [`Engine::write_insert`].
pub(crate) enum InsertMode<'a> {
    /// Standard insert (fresh fast path or tombstone resurrection).
    Plain,
    /// Upsert creation with typed effects (`$inc`, `$setOnInsert`, etc.).
    Upsert(&'a kimmy_core::effects::UpsertEffects),
    /// The same, made already but for its stamp.
    Created(field_write::Creation),
    /// Fresh insert already validated in Phase 1 (`WriteCombiner`, ADR-295).
    PreparedFresh(kimmy_core::merge_state::PreparedFreshInsert<'a>),
    /// Fresh insert pre-serialized off-lock as a patchable compact template (ADR-299).
    PreparedTemplate(kimmy_core::merge_state::PreparedFreshTemplate),
}

/// An insert that has passed every check and is not yet written: its id, its
/// key, its encoded body, and any prior tombstone merge state read during the
/// existence check.
pub(crate) struct CheckedInsert {
    pub(crate) id: DocId,
    pub(crate) key: Vec<u8>,
    pub(crate) body: Vec<u8>,
    pub(crate) prior_meta: Option<Vec<u8>>,
}

/// Pre-encoded Phase 2 output of one validated insert, ready for sorted `DOCS` and `OPLOG`
/// bulk-splicing (ADR-299).
pub(crate) struct StagedBatchInsert {
    pub(crate) id: DocId,
    pub(crate) version: kimmy_core::DocVersion,
    pub(crate) doc_write: crate::live_count::BatchDocWrite,
    pub(crate) entry: OplogEntry,
    /// The hash of the entry's merge state if that is a fresh insert's and need not be stored.
    pub(crate) fresh: Option<[u8; 16]>,
    pub(crate) loss_entries: Vec<OplogEntry>,
}

impl Engine {
    /// This member's writer identity in a field document's merge state: its node and the epoch
    /// it opened with, the same pair its stamps carry.
    pub(crate) fn field_writer_id(&self) -> kimmy_core::merge_state::WriterId {
        kimmy_core::merge_state::WriterId { node: self.node_id(), epoch: self.epoch() }
    }

    /// The writer of `coll`'s documents with the collection's own join retention `R`, which it carries from
    /// its creation (never this member's local setting). Every creation of a `field` collection carries one
    /// (`Engine::require_join_retention`), so a collection that holds none is corrupt and is refused as such.
    pub(crate) fn field_writer(
        &self,
        coll: &CollectionMeta,
    ) -> Result<crate::field_write::FieldWriter> {
        let retention_ms = coll.join_retention_ms.ok_or_else(|| {
            StorageError::Corrupt(format!(
                "the field collection {}.{} holds no join retention",
                coll.db, coll.name
            ))
        })?;
        let loss = coll.loss_limits.ok_or_else(|| {
            StorageError::Corrupt(format!(
                "the field collection {}.{} holds no loss limits",
                coll.db, coll.name
            ))
        })?;
        Ok(crate::field_write::FieldWriter {
            writer: self.field_writer_id(),
            retention_ms,
            loss,
            held_to: self.held_to(),
            drops_spent_lives: self.drops_spent_lives(),
        })
    }

    /// Drop the spent lives of `field` documents from now on, or keep them (ADR-321): a write then drops them from the
    /// state it leaves, and a join from the state it makes. The daemon says so while every member it knows of says that
    /// it can. A member that drops them beside one that does not loses nothing, but the two hold different states of a
    /// document that was deleted and made again, and each check of the replicas finds them so. Kept until this is
    /// called.
    pub fn drop_spent_lives(&self, on: bool) {
        self.spent_lives_dropped.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether spent lives are dropped ([`Self::drop_spent_lives`]).
    pub fn drops_spent_lives(&self) -> bool {
        self.spent_lives_dropped.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Write down whether spent lives are dropped, where the store does not say so already: a member then starts with
    /// the answer it had when it stopped, and not beside the others with another one. It takes the writer, so it is
    /// called from outside a contact.
    pub fn persist_drops_spent_lives(&self) -> Result<()> {
        let on = self.drops_spent_lives();
        self.persist_agreed(tables::META_SPENT_LIVES_DROPPED, on, &self.spent_lives_written)
    }

    /// Load that answer at the end of an open.
    pub(crate) fn load_drops_spent_lives(&self) -> Result<()> {
        if self.load_agreed(tables::META_SPENT_LIVES_DROPPED, &self.spent_lives_written)? {
            self.drop_spent_lives(true);
        }
        Ok(())
    }

    /// Write the version that an expiry ended from now on, or do not (ADR-335). The daemon says so while every member it
    /// knows of says that it can read it. Kept until this is called.
    ///
    /// The merge relies on it: once an expiry names its version, no member of 0.76.0, which would drop what the expiry did
    /// not see, is there.
    pub fn name_expired_versions(&self, on: bool) {
        self.expired_versions_named.store(on, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether this member writes the version that an expiry ended ([`Self::name_expired_versions`]).
    pub fn names_expired_versions(&self) -> bool {
        self.expired_versions_named.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// [`Self::persist_drops_spent_lives`] for that answer.
    pub fn persist_names_expired_versions(&self) -> Result<()> {
        let on = self.names_expired_versions();
        self.persist_agreed(tables::META_EXPIRED_VERSIONS, on, &self.expired_versions_written)
    }

    pub(crate) fn load_names_expired_versions(&self) -> Result<()> {
        if self.load_agreed(tables::META_EXPIRED_VERSIONS, &self.expired_versions_written)? {
            self.name_expired_versions(true);
        }
        Ok(())
    }

    /// Keep what the members agreed on in the row `key`: this store's own epoch where it is on, no row where it is off.
    /// `written` says what the row says already.
    fn persist_agreed(
        &self,
        key: &str,
        on: bool,
        written: &std::sync::atomic::AtomicBool,
    ) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        if written.load(Relaxed) == on {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Ddl)?;
        {
            let mut meta = txn.open_table(tables::META)?;
            if on {
                meta.insert(key, self.epoch().0.as_slice())?;
            } else {
                meta.remove(key)?;
            }
        }
        txn.commit()?;
        written.store(on, Relaxed);
        Ok(())
    }

    /// Read that row: in force only when it names this store's own epoch.
    fn load_agreed(&self, key: &str, written: &std::sync::atomic::AtomicBool) -> Result<bool> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(tables::META)?;
        let held = meta.get(key)?.map(|v| v.value().to_vec());
        let on = held.as_deref() == Some(self.epoch().0.as_slice());
        if on {
            written.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(on)
    }

    // -----------------------------------------------------------------------
    // Reads
    // -----------------------------------------------------------------------

    pub fn get(&self, coll: &CollectionMeta, id: &DocId) -> Result<Option<Document>> {
        Self::get_in(&self.db().begin_read()?, coll, id)
    }

    /// The bytes of the record that [`Self::get`] would decode, without decoding it: what one who
    /// must bound the memory of many such reads asks first. `None` where there is no record.
    pub fn stored_len(&self, coll: &CollectionMeta, id: &DocId) -> Result<Option<usize>> {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        Ok(docs.get((coll.id.0, key.as_slice()))?.map(|raw| raw.value().len()))
    }

    /// What `f` makes of the body of a live document as it is stored, `None` where there is none:
    /// for one who needs a field or two of a long record, which decoded takes many times its bytes.
    pub fn with_body<T>(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        f: impl FnOnce(Option<&[u8]>) -> T,
    ) -> Result<T> {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let raw = docs.get((coll.id.0, key.as_slice()))?;
        let body = match &raw {
            Some(raw) => codec::doc_record_live_body(raw.value())?,
            None => None,
        };
        Ok(f(body))
    }

    /// [`Self::get`] in a read transaction the caller holds.
    pub(crate) fn get_in(
        txn: &redb::ReadTransaction,
        coll: &CollectionMeta,
        id: &DocId,
    ) -> Result<Option<Document>> {
        let key = doc_key(id)?;
        let docs = txn.open_table(tables::DOCS)?;
        match docs.get((coll.id.0, key.as_slice()))? {
            Some(raw) => {
                let record = codec::decode_doc_record(raw.value())?;
                // A tombstone is present on disk but absent to a reader.
                Ok(record.document()?)
            }
            None => Ok(None),
        }
    }

    /// Visit every live document in the collection, in `_id` order.
    ///
    /// Callback-based rather than iterator-returning because redb's range
    /// borrows its transaction; this keeps the transaction's lifetime contained
    /// and lets a caller stop early without materializing the whole collection.
    /// Return `false` from `f` to stop.
    ///
    /// `scope` says when the walk ends at the node's stop ([`WalkScope`]).
    pub fn for_each_doc<F>(&self, coll: &CollectionMeta, scope: WalkScope, f: F) -> Result<()>
    where
        F: FnMut(DocId, Document) -> Result<bool>,
    {
        self.for_each_doc_after(coll, None, scope, f)
    }

    /// [`Engine::for_each_doc`], resuming strictly after an encoded key.
    ///
    /// The bound goes to redb rather than being filtered afterwards, which is
    /// what makes paging cost the size of the *page* instead of the size of
    /// everything before it. `keyenc` is order-preserving, so "after these
    /// bytes" and "after this `_id`" are the same statement.
    pub fn for_each_doc_after<F>(
        &self,
        coll: &CollectionMeta,
        after: Option<&[u8]>,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(DocId, Document) -> Result<bool>,
    {
        self.for_each_record_after(coll, after, scope, |id, _, doc| f(id, doc))
    }

    /// [`Engine::for_each_doc_after`] from each encoded key of `afters` in
    /// turn, **in one read transaction**, so the places read are read at one
    /// moment: one document's vector chunks, under its run and under the ids
    /// an older build wrote for it (ADR-239), which a commit between two reads
    /// could move from one to the other unseen. `f` is told which place, and
    /// answers `false` to end that one.
    pub(crate) fn for_each_doc_after_each<F>(
        &self,
        coll: &CollectionMeta,
        afters: &[Vec<u8>],
        scope: WalkScope,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(usize, DocId, Document) -> Result<bool>,
    {
        self.for_each_doc_after_each_in(&self.db().begin_read()?, coll, afters, scope, f)
    }

    /// [`Engine::for_each_doc_after_each`] in `txn`.
    pub(crate) fn for_each_doc_after_each_in<F>(
        &self,
        txn: &redb::ReadTransaction,
        coll: &CollectionMeta,
        afters: &[Vec<u8>],
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(usize, DocId, Document) -> Result<bool>,
    {
        let docs = open_walk_table(txn, tables::DOCS, self.walk(scope))?;
        for (place, after) in afters.iter().enumerate() {
            for entry in docs.range(doc_range_after(coll.id, Some(after)))? {
                let (_, value) = entry?;
                let record = codec::decode_doc_record(value.value())?;
                if record.deleted {
                    continue;
                }
                let doc = kimmy_core::document_of_body(&record.body)?;
                let id = extract_id(&doc)?;
                if !f(place, id, doc)? {
                    break;
                }
            }
        }
        Ok(())
    }

    /// [`Engine::for_each_doc_after`], with each document's stamp.
    ///
    /// The one scan behind both: a read that wants versions — `find` with
    /// `stamps: true` — walks exactly the documents a plain read does.
    pub fn for_each_record_after<F>(
        &self,
        coll: &CollectionMeta,
        after: Option<&[u8]>,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(DocId, Stamp, Document) -> Result<bool>,
    {
        self.for_each_version_after(coll, after, scope, &[], |id, seen, doc| {
            f(id, seen.version.stamp(), doc)
        })
    }

    /// [`Engine::for_each_record_after`] handing `f` each document's version identity and, for the
    /// writes in `asked`, whether the copy has seen each, taken from the same record bytes as the
    /// document.
    pub fn for_each_version_after<F>(
        &self,
        coll: &CollectionMeta,
        after: Option<&[u8]>,
        scope: WalkScope,
        asked: &[Stamp],
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(DocId, Seen, Document) -> Result<bool>,
    {
        let txn = self.db().begin_read()?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        for entry in docs.range(doc_range_after(coll.id, after))? {
            let (_, value) = entry?;
            let record = codec::decode_doc_record(value.value())?;
            if record.deleted {
                continue;
            }
            let doc = kimmy_core::document_of_body(&record.body)?;
            let id = extract_id(&doc)?;
            if !f(id, codec::doc_record_seen(&record, value.value(), asked)?, doc)? {
                break;
            }
        }
        Ok(())
    }

    /// Every live document in `coll` with its stored key, handing `f` `None`
    /// for one that cannot be decoded instead of failing the walk. The key is
    /// what names a record that cannot be decoded.
    ///
    /// For a reader that must report on every record, one bad record
    /// included, such as the scrape counting webhook subscriptions (ADR-187).
    /// A failure to read the table itself is still an error: that is storage
    /// being unreadable, not one record.
    pub fn for_each_doc_or_undecodable<F>(
        &self,
        coll: &CollectionMeta,
        scope: WalkScope,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], Option<Document>) -> Result<bool>,
    {
        self.for_each_doc_or_undecodable_in(&self.db().begin_read()?, coll, scope, f)
    }

    /// The body of every live document in `coll` as it is stored, undecoded, in the order of the
    /// keys: for a walk over long records that needs little of each. Return `false` from `f` to
    /// stop.
    pub fn for_each_body<F>(&self, coll: &CollectionMeta, scope: WalkScope, mut f: F) -> Result<()>
    where
        F: FnMut(&[u8]) -> Result<bool>,
    {
        let txn = self.db().begin_read()?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        for entry in docs.range(doc_range_after(coll.id, None))? {
            let (_, value) = entry?;
            let Some(body) = codec::doc_record_live_body(value.value())? else { continue };
            if !f(body)? {
                break;
            }
        }
        Ok(())
    }

    /// [`Engine::for_each_body`] that stops for no record: `f` is given the key of every live
    /// record with its body, and `None` for one whose record cannot be read.
    pub fn for_each_body_or_unreadable<F>(
        &self,
        coll: &CollectionMeta,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], Option<&[u8]>) -> Result<bool>,
    {
        let txn = self.db().begin_read()?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        for entry in docs.range(doc_range_after(coll.id, None))? {
            let (key, value) = entry?;
            let body = match codec::doc_record_live_body(value.value()) {
                Ok(None) => continue,
                Ok(Some(body)) => Some(body),
                // not a row: a record this walk has read, reported as unreadable.
                Err(_) => None,
            };
            if !f(key.value().1, body)? {
                break;
            }
        }
        Ok(())
    }

    /// [`Engine::for_each_doc_or_undecodable`] in `txn`.
    pub(crate) fn for_each_doc_or_undecodable_in<F>(
        &self,
        txn: &redb::ReadTransaction,
        coll: &CollectionMeta,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], Option<Document>) -> Result<bool>,
    {
        let docs = open_walk_table(txn, tables::DOCS, self.walk(scope))?;
        for entry in docs.range(doc_range_after(coll.id, None))? {
            let (key, value) = entry?;
            // not a row: a record this walk has read, reported as undecodable.
            let decoded = codec::decode_doc_record(value.value()).ok().and_then(|record| {
                if record.deleted {
                    return Some(None);
                }
                // not a row: the record's body, reported as undecodable.
                let doc = kimmy_core::document_of_body(&record.body).ok()?;
                // not a row: the body's `_id`, reported as undecodable.
                extract_id(&doc).ok()?;
                Some(Some(doc))
            });
            let doc = match decoded {
                Some(None) => continue,
                Some(Some(doc)) => Some(doc),
                None => None,
            };
            if !f(key.value().1, doc)? {
                break;
            }
        }
        Ok(())
    }

    /// One live document with its stamp, or `None` if absent or tombstoned.
    pub fn get_stamped(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
    ) -> Result<Option<(Stamp, Document)>> {
        self.get_record_by_encoded_key(coll, &doc_key(id)?)
    }

    /// One live document with its version identity: its stamp under the `document` policy, its
    /// stamp and the hash of its merged state (an etag) under `field`. `None` if it is absent or
    /// tombstoned.
    pub fn get_versioned(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
    ) -> Result<Option<(kimmy_core::DocVersion, Document)>> {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else {
            return Ok(None);
        };
        let record = codec::decode_doc_record_with_meta(raw.value())?;
        let Some(doc) = record.document()? else {
            return Ok(None);
        };
        let version = match (coll.merge_policy, state_hash_of(Some(&record))) {
            (MergePolicy::Field, Some(hash)) => kimmy_core::DocVersion::Etag(record.stamp, hash),
            (MergePolicy::Field, None) => {
                return Err(StorageError::Corrupt(
                    "a record of a field collection carries no merge state".into(),
                ));
            }
            (MergePolicy::Document, _) => kimmy_core::DocVersion::Stamp(record.stamp),
        };
        Ok(Some((version, doc)))
    }

    /// [`Engine::get_versioned`], and for each of `asked` whether the stored document covers that
    /// write: under `field`, whether the document's version vector has seen it (`vv[origin] >=
    /// hlc`); under `document`, whether the stored stamp is at or above it. Read from the one
    /// record, so the answer and the body are of the same state. A write that is covered is in
    /// the body shown, and stays covered.
    pub fn get_versioned_covering(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        asked: &[Stamp],
    ) -> Result<Option<(kimmy_core::DocVersion, Document, Vec<bool>)>> {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else {
            return Ok(None);
        };
        let record = codec::decode_doc_record_with_meta(raw.value())?;
        let Some(doc) = record.document()? else {
            return Ok(None);
        };
        let (version, covers) = match (coll.merge_policy, record.meta.as_deref()) {
            (MergePolicy::Field, Some(meta)) => {
                let hash = kimmy_core::merge_state::MergeState::loss_free_hash_of(meta)
                    .map_err(|e| StorageError::Corrupt(format!("the merge state: {e:?}")))?;
                let covers = if asked.is_empty() {
                    Vec::new()
                } else {
                    let vv = kimmy_core::merge_state::MergeState::vv_of(meta)
                        .map_err(|e| StorageError::Corrupt(format!("the merge state: {e:?}")))?;
                    asked
                        .iter()
                        .map(|s| {
                            let writer =
                                kimmy_core::merge_state::WriterId { node: s.node, epoch: s.epoch };
                            vv.get(&writer).is_some_and(|seen| *seen >= s.hlc)
                        })
                        .collect()
                };
                (kimmy_core::DocVersion::Etag(record.stamp, hash), covers)
            }
            (MergePolicy::Field, None) => {
                return Err(StorageError::Corrupt(
                    "a record of a field collection carries no merge state".into(),
                ));
            }
            (MergePolicy::Document, _) => (
                kimmy_core::DocVersion::Stamp(record.stamp),
                if asked.is_empty() {
                    Vec::new()
                } else {
                    asked.iter().map(|s| record.stamp >= *s).collect()
                },
            ),
        };
        Ok(Some((version, doc, covers)))
    }

    /// Single-snapshot zero-copy point read by `_id` (ADR-296).
    ///
    /// Resolves `(db, coll)` and reads `DOCS` inside **one** redb `ReadTransaction`,
    /// borrowing the raw BSON body directly from the storage page without decoding
    /// a `bson::Document` or (when `asked` is empty) the `MergeState`.
    ///
    /// Returns [`RawDocReadOutcome::Fallback`] with the already-resolved collection
    /// for vector shadow collections so the caller can run the shadow settlement
    /// check (`vector_shadow_is_unsettled`) cleanly.
    pub fn read_versioned_covering_raw<F>(
        &self,
        db: &str,
        coll: &str,
        id: &DocId,
        asked: &[Stamp],
        visit: F,
    ) -> Result<RawDocReadOutcome>
    where
        F: FnOnce(kimmy_core::DocVersion, &[u8], Vec<bool>) -> Result<()>,
    {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let resolved = self.resolve_in(&txn, db, coll)?;
        if kimmy_core::vector_meta::is_shadow(&resolved.meta.name) {
            return Ok(RawDocReadOutcome::Fallback(Box::new(resolved)));
        }
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((resolved.meta.id.0, key.as_slice()))? else {
            return Ok(RawDocReadOutcome::NotFound);
        };
        let Some(parts) = codec::doc_record_raw_parts(raw.value())? else {
            return Ok(RawDocReadOutcome::NotFound);
        };
        let (version, covers) = match (resolved.meta.merge_policy, parts.state.hash()?) {
            (MergePolicy::Field, Some(hash)) => (
                kimmy_core::DocVersion::Etag(parts.stamp, hash),
                parts.state.covers(&parts.stamp, asked)?,
            ),
            (MergePolicy::Field, None) => {
                return Err(StorageError::Corrupt(
                    "a record of a field collection carries no merge state".into(),
                ));
            }
            (MergePolicy::Document, _) => (
                kimmy_core::DocVersion::Stamp(parts.stamp),
                if asked.is_empty() {
                    Vec::new()
                } else {
                    asked.iter().map(|s| parts.stamp >= *s).collect()
                },
            ),
        };
        visit(version, parts.body, covers)?;
        Ok(RawDocReadOutcome::Found)
    }

    /// The stamp of a live document, or `None` if it is absent or tombstoned.
    ///
    /// Exposed so that derived data can be tagged with the version of the
    /// document it was derived *from* — client-supplied vectors carry the
    /// source document's HLC, which is what makes staleness a comparison
    /// rather than a state machine. A tombstone reads as absent here for the
    /// same reason it does to any other reader.
    pub fn document_stamp(&self, coll: &CollectionMeta, id: &DocId) -> Result<Option<Stamp>> {
        let key = doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        match docs.get((coll.id.0, key.as_slice()))? {
            Some(raw) => {
                let record = codec::decode_doc_record(raw.value())?;
                Ok(record.is_live().then_some(record.stamp))
            }
            None => Ok(None),
        }
    }

    /// Whether each document in `ids` is currently live (present and not
    /// tombstoned), answered in a single read transaction from record headers
    /// without copying or decoding document bodies.
    pub fn are_documents_live(&self, coll: &CollectionMeta, ids: &[&DocId]) -> Result<Vec<bool>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let mut live = Vec::with_capacity(ids.len());
        for id in ids {
            let key = doc_key(id)?;
            let is_live = match docs.get((coll.id.0, key.as_slice()))? {
                Some(raw) => codec::doc_record_is_live(raw.value())?,
                None => false,
            };
            live.push(is_live);
        }
        Ok(live)
    }

    pub fn count(&self, coll: &CollectionMeta, scope: WalkScope) -> Result<u64> {
        let mut n = 0;
        self.for_each_doc(coll, scope, |_, _| {
            n += 1;
            Ok(true)
        })?;
        Ok(n)
    }

    /// The live document count of `coll`, answered in O(1) from the kept
    /// `LIVE_COUNTS` table (ADR-174).
    ///
    /// Falls back to a walking [`Self::count`] under
    /// `--cfg kimmy_bench_no_live_counts`.
    pub fn live_count(&self, coll: &CollectionMeta) -> Result<u64> {
        #[cfg(kimmy_bench_no_live_counts)]
        {
            return self.count(coll, WalkScope::Request);
        }
        #[cfg(not(kimmy_bench_no_live_counts))]
        {
            let txn = self.db().begin_read()?;
            crate::live_count::live_count(&txn, coll.id)
        }
    }

    /// The stored bytes (key and value lengths across `DOCS`, deleted records included) of one physical collection, inside the
    /// caller's read transaction. Reads no record's content, so a record that does not decode is counted and never fails the walk.
    ///
    /// Stop-aware via `open_walk_table`. Only the measure of the unbound stages asks it (ADR-272, decision 15): in each
    /// retention pass, never on a scrape or a describe.
    pub(crate) fn collection_doc_bytes_in(
        &self,
        txn: &redb::ReadTransaction,
        id: CollectionId,
        scope: WalkScope,
    ) -> Result<u64> {
        let docs = open_walk_table(txn, tables::DOCS, self.walk(scope))?;
        let mut bytes = 0u64;
        for entry in docs.range(doc_range_after(id, None))? {
            let (key, value) = entry?;
            let key_bytes = std::mem::size_of::<u64>() + key.value().1.len();
            bytes = bytes.saturating_add((key_bytes + value.value().len()) as u64);
        }
        Ok(bytes)
    }

    // -----------------------------------------------------------------------
    // Writes
    // -----------------------------------------------------------------------

    /// Insert a document, failing if its `_id` already exists.
    ///
    /// Generates an ObjectId when `_id` is absent, and returns the id either
    /// way so the caller need not re-read.
    pub fn insert(&self, coll: &CollectionMeta, doc: Document) -> Result<DocId> {
        self.insert_stamped(coll, doc).map(|(id, _)| id)
    }

    /// [`Engine::insert`], also returning the stamp the write produced — the
    /// version a caller needs for a conditional write that follows.
    pub fn insert_stamped(&self, coll: &CollectionMeta, doc: Document) -> Result<(DocId, Stamp)> {
        self.insert_versioned(coll, doc).map(|(id, version)| (id, version.stamp()))
    }

    /// [`Engine::insert_stamped`] answering with the version identity the insert produced.
    pub fn insert_versioned(
        &self,
        coll: &CollectionMeta,
        doc: Document,
    ) -> Result<(DocId, kimmy_core::DocVersion)> {
        if self.combiner_enabled() {
            return self.submit_combined_insert(coll, doc);
        }
        let txn = self.begin_write(WriterHolder::Write)?;
        let result = (|| {
            let mut tables = BulkWriteTables::open_for_write(&txn)?;
            let (doc, checked) = self.check_insert(&txn, &mut tables, coll, doc, None)?;
            let out =
                self.write_insert(&txn, &mut tables, coll, &doc, checked, InsertMode::Plain)?;
            tables.finish(&txn)?;
            Ok(out)
        })();
        let (id, entry, version) = match result {
            Ok(out) => out,
            Err(e) => {
                txn.abort()?;
                return Err(e);
            }
        };
        txn.commit()?;
        self.publish(vec![entry]);
        Ok((id, version))
    }

    /// Async counterpart to [`Self::insert_versioned`] (ADR-299): when the [`WriteCombiner`] is
    /// active, followers await completion on a `tokio::sync::Notify` without consuming a blocking
    /// OS thread.
    pub async fn insert_versioned_async(
        &self,
        coll: &CollectionMeta,
        doc: Document,
    ) -> Result<(DocId, kimmy_core::DocVersion)> {
        if self.combiner_enabled() {
            return self.submit_combined_insert_async(coll, doc).await;
        }
        crate::engine::blocking(|| self.insert_versioned(coll, doc))
    }

    /// Insert many documents in a single transaction, or none of them.
    ///
    /// The whole point is the commit: one durable commit for the batch instead
    /// of one per document, which is the only win available here — throughput
    /// is flat across concurrent writers because redb has a single writer, so
    /// per-commit overhead is the cost worth amortizing.
    ///
    /// Atomicity falls out of that mechanism rather than being designed for,
    /// but it is promised: any failure aborts the batch entirely, including
    /// every oplog entry, so the version vector does not move for a batch that
    /// did not land. The error carries the offending document's position,
    /// because with nothing written that is the only thing telling the caller
    /// what to fix.
    pub fn insert_many(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<DocId>, BulkInsertError> {
        self.insert_many_stamped(coll, docs).map(|v| v.into_iter().map(|(id, _)| id).collect())
    }

    /// [`Engine::insert_many`], also returning each document's stamp — every
    /// document in the batch gets its own, so a caller that wants to follow
    /// up one of them with a conditional write has the version to name.
    pub fn insert_many_stamped(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<(DocId, Stamp)>, BulkInsertError> {
        Ok(self
            .insert_many_versioned(coll, docs)?
            .into_iter()
            .map(|(id, version)| (id, version.stamp()))
            .collect())
    }

    /// [`Engine::insert_many_stamped`] answering each document's version identity: its stamp, and
    /// under `field` the etag.
    pub fn insert_many_versioned(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<(DocId, kimmy_core::DocVersion)>, BulkInsertError> {
        // Nothing to do, and nothing to log: an empty batch must not open a
        // transaction, or it would append an oplog entry for a write that
        // never happened.
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        if self.combiner_enabled() {
            return self.submit_combined_insert_many(coll, docs);
        }

        let txn = self.begin_write(WriterHolder::Bulk).map_err(BulkInsertError::transaction)?;

        let result: std::result::Result<_, BulkInsertError> = (|| {
            let mut tables =
                BulkWriteTables::open_for_write(&txn).map_err(BulkInsertError::transaction)?;

            // First every document is checked, in order, against the stored state
            // and against the ones before it in the batch, and filed in the
            // indexes: all that can refuse it. Nothing is minted until the whole
            // batch is certain, so a batch that fails at a later document leaves
            // the clock where it was, as a lone refused insert does.
            let mut seen = std::collections::HashSet::with_capacity(docs.len());
            let mut pending = Vec::with_capacity(docs.len());
            for (index, doc) in docs.into_iter().enumerate() {
                // Each document is checked against this transaction's own
                // uncommitted writes, so two documents colliding *within* the batch
                // are caught by exactly the checks that catch a collision with
                // stored state — redb reads see the writes of their own txn, and
                // the ids seen so far stand in for the records not yet written.
                let checked = self
                    .check_insert(&txn, &mut tables, coll, doc, Some(&mut seen))
                    .map_err(|source| BulkInsertError { index: Some(index), source })?;
                pending.push(checked);
            }

            // Then each is staged in submission order (minting stamps strictly in order) and
            // flushed table-by-table in sorted key order via `CursorMut::insert_before`.
            let mut ids = Vec::with_capacity(pending.len());
            let mut doc_writes = Vec::with_capacity(pending.len());
            let mut oplog_entries = Vec::with_capacity(pending.len());
            let mut fresh = Vec::with_capacity(pending.len());
            let mut any_loss_entries = false;
            for (index, (doc, checked)) in pending.into_iter().enumerate() {
                let staged = self
                    .stage_insert_for_batch(
                        &txn,
                        &tables,
                        coll,
                        &doc,
                        checked,
                        InsertMode::Plain,
                        oplog_entries.len(),
                    )
                    .map_err(|source| BulkInsertError { index: Some(index), source })?;
                ids.push((staged.id, staged.version));
                doc_writes.push(staged.doc_write);
                oplog_entries.push(staged.entry);
                fresh.push(staged.fresh);
                if !staged.loss_entries.is_empty() {
                    any_loss_entries = true;
                    oplog_entries.extend(staged.loss_entries);
                    fresh.resize(oplog_entries.len(), None);
                }
            }
            tables
                .store_wave(&txn, &mut doc_writes, &oplog_entries, &fresh)
                .map_err(BulkInsertError::transaction)?;
            if any_loss_entries {
                oplog_entries.retain(|e| e.kind != OpKind::LossRecord);
            }

            tables.finish(&txn).map_err(BulkInsertError::transaction)?;
            Ok((ids, oplog_entries))
        })();

        let (ids, entries) = match result {
            Ok(out) => out,
            Err(e) => {
                txn.abort().map_err(BulkInsertError::transaction)?;
                return Err(e);
            }
        };

        txn.commit().map_err(BulkInsertError::transaction)?;
        self.publish(entries);

        Ok(ids)
    }

    /// Async counterpart to [`Self::insert_many_versioned`] (ADR-299): when the [`WriteCombiner`]
    /// is active, followers await completion on a `tokio::sync::Notify` without consuming a
    /// blocking OS thread.
    pub async fn insert_many_versioned_async(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
    ) -> std::result::Result<Vec<(DocId, kimmy_core::DocVersion)>, BulkInsertError> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        if self.combiner_enabled() {
            return self.submit_combined_insert_many_async(coll, docs).await;
        }
        crate::engine::blocking(|| self.insert_many_versioned(coll, docs))
    }

    /// The whole of an insert except the transaction's lifecycle.
    ///
    /// The caller owns the transaction, so this returns its failure rather than
    /// aborting: a batch has to abort once for the batch, not once per
    /// document.
    pub(crate) fn insert_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        doc: Document,
    ) -> Result<(DocId, OplogEntry)> {
        self.insert_created_in_txn(txn, coll, doc, None, None)
    }

    /// [`Self::insert_in_txn`] for the document an upsert creates: for a field collection the
    /// creation is written through the writer's typed creation entry (`creation`), so its
    /// increments are counters; a document collection ignores it. `made` is that creation if it was made before, and
    /// the writer that it was made as: it is written if there is nothing below it, and made here if not.
    pub(crate) fn insert_created_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        doc: Document,
        creation: Option<&kimmy_core::effects::UpsertEffects>,
        made: Option<(field_write::FieldWriter, field_write::Creation)>,
    ) -> Result<(DocId, OplogEntry)> {
        let mut tables = BulkWriteTables::open_for_write(txn)?;
        let (doc, checked) = self.check_unfiled(&tables, coll, doc, None)?;
        // What the merge state can refuse is refused before the indexes are touched, so a refusal
        // leaves nothing behind in the transaction (ADR-301).
        let mut created = None;
        if coll.merge_policy == MergePolicy::Field {
            let writer = self.field_writer(coll)?;
            let prior_meta = checked.prior_meta.as_deref();
            let made = made.filter(|(by, _)| *by == writer && prior_meta.is_none());
            match creation {
                Some(_) if made.is_some() => created = made.map(|(_, made)| made),
                Some(effects) => {
                    let before = Before { state: prior_meta.unwrap_or_default(), ..Before::NONE };
                    self.make_room(writer.admit_memory(before, &doc, checked.body.len())?)?;
                    let prior = prior_meta.map(|m| field_write::load(Some(m))).transpose()?;
                    created = field_write::dry_upsert(writer, prior, effects, &doc)?;
                }
                None => {
                    self.validate_insert(writer, prior_meta, &doc, checked.body.len())?;
                }
            }
        }
        tables.maintain_indexes_for_insert(self, txn, coll, &doc, &checked.key)?;
        let mode = match (created, creation) {
            (Some(created), _) => InsertMode::Created(created),
            (None, Some(effects)) => InsertMode::Upsert(effects),
            (None, None) => InsertMode::Plain,
        };
        let (id, entry, _) = self.write_insert(txn, &mut tables, coll, &doc, checked, mode)?;
        tables.finish(txn)?;
        Ok((id, entry))
    }

    /// The half of an insert that can refuse it: the id, the stored state, the
    /// ids earlier in the same batch (`seen`, when there is one) and the
    /// indexes, filed in the transaction. Nothing is minted, written to the
    /// document table or logged, so a refusal leaves the clock alone and an
    /// abort discards the index entries with the rest.
    fn check_insert<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        doc: Document,
        seen: Option<&mut std::collections::HashSet<Vec<u8>>>,
    ) -> Result<(Document, CheckedInsert)> {
        let (doc, checked) = self.check_unfiled(tables, coll, doc, seen)?;
        let prior_meta = checked.prior_meta.as_deref();
        if coll.merge_policy == MergePolicy::Field {
            let writer = self.field_writer(coll)?;
            let (state, body) = (prior_meta.unwrap_or_default(), checked.body.len());
            let memory = writer.admit_memory(Before { state, ..Before::NONE }, &doc, body)?;
            // An insert over nothing builds no state.
            if !state.is_empty() {
                self.make_room(memory)?;
            }
            // What is written builds the state again, so only a document that could be over the limit is measured here.
            if !field_write::always_admitted(state.len(), body) {
                field_write::validate_insert(writer, prior_meta, &doc, body)?;
            }
        }
        // Same transaction as the document write, so the index cannot describe
        // a state that never existed. A unique violation returns here, before
        // anything is minted, and the caller aborts, which discards the index
        // entries with the rest.
        tables.maintain_indexes_for_insert(self, txn, coll, &doc, &checked.key)?;
        Ok((doc, checked))
    }

    /// `doc` as it is inserted: with an `_id`, which is given one if it has none, and that first.
    pub(crate) fn identified(&self, doc: Document) -> Result<(DocId, Document)> {
        // The value the client wrote is kept as written, so an `Int32` id
        // stays an `Int32` rather than passing through `DocId` and back.
        let (id, id_value) = match doc.get(ID_FIELD) {
            Some(value) => (DocId::try_from_bson(value)?, value.clone()),
            None => {
                let id = DocId::generate();
                let value = id.to_bson();
                (id, value)
            }
        };
        // Over the cap is refused before anything is looked up or minted (ADR-250).
        if self.caps_apply() {
            kimmy_core::limits::check_id(&id)?;
        }
        Ok((id, with_id_first(doc, id_value)))
    }

    /// [`Self::check_insert`] up to the indexes: it changes nothing.
    fn check_unfiled(
        &self,
        tables: &BulkWriteTables<'_>,
        coll: &CollectionMeta,
        doc: Document,
        seen: Option<&mut std::collections::HashSet<Vec<u8>>>,
    ) -> Result<(Document, CheckedInsert)> {
        let (id, doc) = self.identified(doc)?;
        let key = doc_key(&id)?;
        let body = bson::serialize_to_vec(&doc)?;
        if self.caps_apply() {
            kimmy_core::limits::check_document(&body)?;
        }
        // The collection's validator, on the document as it will be stored (ADR-257).
        self.check_validation(coll, None, &doc)?;

        // A tombstone may still occupy the key; overwriting it is a
        // legitimate resurrection, but a live document is a conflict. For a
        // field collection, capture the tombstone's merge state here so
        // `write_insert` does not need a second `DOCS` lookup.
        let (occupied, prior_meta) = match tables.docs.get((coll.id.0, key.as_slice()))? {
            Some(raw) => {
                let bytes = raw.value();
                if codec::doc_record_is_live(bytes)? {
                    (true, None)
                } else if coll.merge_policy == MergePolicy::Field {
                    let meta =
                        codec::decode_doc_record_with_meta(bytes)?.meta.ok_or_else(|| {
                            StorageError::Corrupt(
                                "a record of a field collection carries no merge state".into(),
                            )
                        })?;
                    (false, Some(meta))
                } else {
                    (false, None)
                }
            }
            None => (false, None),
        };
        if occupied || seen.is_some_and(|seen| !seen.insert(key.clone())) {
            // Named by the value sent, not by the key's `Display`, which says
            // only `bin(16 bytes)` for a binary.
            let named = doc.get(ID_FIELD).map_or_else(|| id.to_string(), ToString::to_string);
            return Err(CoreError::DuplicateKey(named).into());
        }
        Ok((doc, CheckedInsert { id, key, body, prior_meta }))
    }

    /// Phase 2 per-document staging for batched inserts (`WriteCombiner` and `insert_many_versioned`,
    /// ADR-299): mints the stamp in exact apply order, builds zero-clone encoded record bytes and
    /// oplog entry, and defers `DOCS` / `OPLOG` mutations for sorted `CursorMut` bulk-splicing.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn stage_insert_for_batch(
        &self,
        txn: &WriteTxn<'_>,
        tables: &BulkWriteTables<'_>,
        coll: &CollectionMeta,
        doc: &Document,
        checked: CheckedInsert,
        mode: InsertMode<'_>,
        place: usize,
    ) -> Result<StagedBatchInsert> {
        let CheckedInsert { id, key, body, prior_meta } = checked;
        let has_prior = prior_meta.is_some();
        let (field, body) = if coll.merge_policy == MergePolicy::Field {
            let writer = self.field_writer(coll)?;
            let image = match (mode, prior_meta) {
                (InsertMode::PreparedTemplate(template), None)
                    if template.writer() == writer.writer =>
                {
                    field_write::stamp_prepared_template(writer, template, body, &mut || {
                        self.next_stamp()
                    })?
                }
                (InsertMode::PreparedTemplate(_), None) => {
                    field_write::insert_fresh(writer, doc, body, &mut || self.next_stamp())?
                }
                (InsertMode::PreparedFresh(prepared), None) => {
                    field_write::encode_prepared_fresh(writer, prepared, body, &mut || {
                        self.next_stamp()
                    })?
                }
                (InsertMode::Plain, None) => {
                    field_write::insert_fresh(writer, doc, body, &mut || self.next_stamp())?
                }
                (InsertMode::Upsert(creation), prior_meta) => {
                    let prior = match prior_meta {
                        Some(m) => Some(field_write::load(Some(&m))?),
                        None => None,
                    };
                    field_write::upsert(writer, prior, creation, doc, &mut || self.next_stamp())?
                }
                (InsertMode::Created(created), _) => {
                    Some(created.finish(writer, &mut || self.next_stamp())?)
                }
                (
                    InsertMode::Plain
                    | InsertMode::PreparedFresh(_)
                    | InsertMode::PreparedTemplate(_),
                    Some(prior_meta),
                ) => {
                    let prior = Some(field_write::load(Some(&prior_meta))?);
                    field_write::insert(writer, prior, doc, &mut || self.next_stamp())?
                }
            }
            .ok_or_else(|| StorageError::Corrupt("an insert over a live field document".into()))?;
            (Some(image), Vec::new())
        } else {
            (None, body)
        };
        let stamp = match &field {
            Some(image) => image.stamp.expect("an insert mints a stamp"),
            None => self.next_stamp(),
        };
        let (body, meta, hash, entered) = match field {
            Some(image) => {
                if tables.loss_pending_empty || !crate::loss_pending::any(txn, coll.id.0, &key)? {
                    (image.body, Some(image.meta), image.hash, Vec::new())
                } else {
                    let (meta, entered) = self.fold_parked_records(txn, coll, &key, image.meta)?;
                    (image.body, Some(meta), None, entered)
                }
            }
            None => (body, None, None, Vec::new()),
        };
        let (single_origin, state_hash) = match (coll.merge_policy, hash) {
            (MergePolicy::Document, _) => (true, None),
            (MergePolicy::Field, Some(h)) if !has_prior && entered.is_empty() => (true, Some(h)),
            _ => (false, None),
        };
        // A state that is not stored: the fresh insert's own (ADR-308).
        let fresh = state_hash.and_then(|hash| {
            codec::fresh_hash_of_insert(&stamp, doc, &body, meta.as_deref(), &hash)
        });
        let encoded = match &fresh {
            Some(hash) => codec::encode_fresh_doc_record(&stamp, &body, hash),
            None => codec::encode_doc_record_parts(&stamp, false, &body, meta.as_deref()),
        };
        let doc_write = crate::live_count::BatchDocWrite {
            collection: coll.id.0,
            key,
            record: encoded,
            stamp,
            state_hash,
            single_origin,
            has_prior,
            entry: place,
        };
        let entry = OplogEntry {
            stamp,
            kind: OpKind::Insert,
            collection: coll.id,
            doc_id: Some(id.clone()),
            body: Some(body),
            meta,
        };
        let loss_entries = if !entered.is_empty() {
            self.append_own_loss_entries_with(txn, coll, &id, entered, |_| Ok(()))?
        } else {
            Vec::new()
        };
        let version = match (coll.merge_policy, hash) {
            (MergePolicy::Field, Some(h)) => kimmy_core::DocVersion::Etag(stamp, h),
            _ => version_of_entry(&entry),
        };
        Ok(StagedBatchInsert { id, version, doc_write, entry, fresh, loss_entries })
    }

    /// The half of an insert that writes: the stamp, the record and the oplog
    /// entry, for a document [`Self::check_insert`] has passed.
    pub(crate) fn write_insert<'txn>(
        &self,
        txn: &'txn WriteTxn<'_>,
        tables: &mut BulkWriteTables<'txn>,
        coll: &CollectionMeta,
        doc: &Document,
        checked: CheckedInsert,
        mode: InsertMode<'_>,
    ) -> Result<(DocId, OplogEntry, kimmy_core::DocVersion)> {
        let CheckedInsert { id, key, body, prior_meta } = checked;
        let has_prior = prior_meta.is_some();
        // A field collection keeps the document's merge state with it: a fresh
        // insert uses the 1-pass compact encoder without allocating a
        // `MergeState` or re-serializing BSON; a resurrection over a tombstone
        // or a typed upsert creation goes through the full writer.
        let (field, body) = if coll.merge_policy == MergePolicy::Field {
            let writer = self.field_writer(coll)?;
            let image = match (mode, prior_meta) {
                (InsertMode::PreparedTemplate(template), None)
                    if template.writer() == writer.writer =>
                {
                    field_write::stamp_prepared_template(writer, template, body, &mut || {
                        self.next_stamp()
                    })?
                }
                (InsertMode::PreparedTemplate(_), None) => {
                    field_write::insert_fresh(writer, doc, body, &mut || self.next_stamp())?
                }
                (InsertMode::PreparedFresh(prepared), None) => {
                    field_write::encode_prepared_fresh(writer, prepared, body, &mut || {
                        self.next_stamp()
                    })?
                }
                (InsertMode::Plain, None) => {
                    field_write::insert_fresh(writer, doc, body, &mut || self.next_stamp())?
                }
                (InsertMode::Upsert(creation), prior_meta) => {
                    let prior = match prior_meta {
                        Some(m) => Some(field_write::load(Some(&m))?),
                        None => None,
                    };
                    field_write::upsert(writer, prior, creation, doc, &mut || self.next_stamp())?
                }
                (InsertMode::Created(created), _) => {
                    Some(created.finish(writer, &mut || self.next_stamp())?)
                }
                (
                    InsertMode::Plain
                    | InsertMode::PreparedFresh(_)
                    | InsertMode::PreparedTemplate(_),
                    Some(prior_meta),
                ) => {
                    let prior = Some(field_write::load(Some(&prior_meta))?);
                    field_write::insert(writer, prior, doc, &mut || self.next_stamp())?
                }
            }
            .ok_or_else(|| StorageError::Corrupt("an insert over a live field document".into()))?;
            (Some(image), Vec::new())
        } else {
            (None, body)
        };
        // Minted once the write is certain to be made, under the writer
        // (ADR-148): a refused insert is not an event, so it does not tick
        // the clock.
        let stamp = match &field {
            Some(image) => image.stamp.expect("an insert mints a stamp"),
            None => self.next_stamp(),
        };
        let (body, meta, hash, entered) = match field {
            Some(image) => {
                if tables.loss_pending_empty || !crate::loss_pending::any(txn, coll.id.0, &key)? {
                    (image.body, Some(image.meta), image.hash, Vec::new())
                } else {
                    let (meta, entered) = self.fold_parked_records(txn, coll, &key, image.meta)?;
                    (image.body, Some(meta), None, entered)
                }
            }
            None => (body, None, None, Vec::new()),
        };
        // A state that is not stored: the fresh insert's own (ADR-308).
        let fresh = hash.filter(|_| !has_prior && entered.is_empty()).and_then(|hash| {
            codec::fresh_hash_of_insert(&stamp, doc, &body, meta.as_deref(), &hash)
        });
        {
            let encoded = match &fresh {
                Some(hash) => codec::encode_fresh_doc_record(&stamp, &body, hash),
                None => codec::encode_doc_record_parts(&stamp, false, &body, meta.as_deref()),
            };
            match (coll.merge_policy, hash) {
                (MergePolicy::Document, _) => {
                    let view = codec::RecordView::plain(stamp, true);
                    crate::live_count::put_record_with_view(
                        txn,
                        &mut tables.docs,
                        coll.id.0,
                        &key,
                        &encoded,
                        &view,
                    )?;
                }
                (MergePolicy::Field, Some(h)) if !has_prior && entered.is_empty() => {
                    let view = codec::RecordView {
                        stamp,
                        live: true,
                        state: Some(h),
                        origins: vec![(stamp.origin(), stamp.hlc)],
                    };
                    crate::live_count::put_record_with_view(
                        txn,
                        &mut tables.docs,
                        coll.id.0,
                        &key,
                        &encoded,
                        &view,
                    )?;
                }
                _ => {
                    crate::live_count::put_record(
                        txn,
                        &mut tables.docs,
                        coll.id.0,
                        &key,
                        &encoded,
                    )?;
                }
            }
        }

        let entry = OplogEntry {
            stamp,
            kind: OpKind::Insert,
            collection: coll.id,
            doc_id: Some(id.clone()),
            body: Some(body),
            meta,
        };
        tables.append_local_row(txn, &entry, fresh.as_ref())?;
        // After the entry of the write that stored the state: a stream reads the change before the news of the loss.
        if !entered.is_empty() {
            self.append_own_loss_entries_with(txn, coll, &id, entered, |entry| {
                tables.append_local_oplog(txn, entry)
            })?;
        }
        let version = match (coll.merge_policy, hash) {
            (MergePolicy::Field, Some(h)) => kimmy_core::DocVersion::Etag(stamp, h),
            _ => version_of_entry(&entry),
        };

        Ok((id, entry, version))
    }

    /// Replace a document wholesale.
    ///
    /// With `upsert`, a missing document is created instead of reported as
    /// unmatched.
    pub fn replace(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        doc: Document,
        upsert: bool,
    ) -> Result<WriteOutcome> {
        self.replace_if(coll, id, doc, upsert, None)
    }

    /// [`Engine::replace`], conditional on the document's current version.
    ///
    /// With `expected`, the write happens only if the live document carries
    /// exactly that stamp; otherwise — a different version, or no live
    /// document at all — nothing is written and [`StorageError::Stale`]
    /// carries what is there now. The comparison runs inside the write
    /// transaction, so there is no window between the check and the write.
    pub fn replace_if(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        doc: Document,
        upsert: bool,
        expected: Option<Stamp>,
    ) -> Result<WriteOutcome> {
        self.replace_if_state(coll, id, doc, upsert, expected, None)
    }

    /// [`Engine::replace_if`] with the version of a `field` document, which is a stamp and the
    /// hash of the merged state (an etag): the write happens only if both match what is stored.
    /// A state hash against a `document` collection never matches.
    pub fn replace_if_state(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        doc: Document,
        upsert: bool,
        expected: Option<Stamp>,
        expected_state: Option<kimmy_core::StateHash>,
    ) -> Result<WriteOutcome> {
        // The client's admission point for a replace and an upsert (ADR-250).
        if self.caps_apply() {
            kimmy_core::limits::check_id(id)?;
        }
        let condition = Condition { stamp: expected, state: expected_state };
        if self.combiner_enabled() {
            // One commit for the clients' writes waiting for the writer (ADR-301). The copy of
            // the document is made here, on the caller's own thread, for the leader to consume.
            let (meta, key, next) = (coll.clone(), id.clone(), doc.clone());
            let done = self.submit_combined_mutation(move |engine, txn| {
                let (outcome, entry) =
                    engine.replace_in_txn(txn, &meta, &key, next, upsert, condition)?;
                Ok(Combined::done(outcome, entry))
            });
            if let Some(result) = done {
                return result;
            }
        }
        let txn = self.begin_write(WriterHolder::Write)?;
        match self.replace_in_txn(&txn, coll, id, doc, upsert, condition) {
            Ok((outcome, Some(entry))) => {
                txn.commit()?;
                self.publish(vec![entry]);
                Ok(outcome)
            }
            // Unmatched and not an upsert, or a body identical to the stored
            // one (ADR-208): nothing was written, so nothing is committed —
            // a miss or a no-op must not cost an fsync.
            Ok((outcome, None)) => {
                txn.abort()?;
                Ok(outcome)
            }
            Err(e) => {
                txn.abort()?;
                Err(e)
            }
        }
    }

    /// The whole of a replace except the transaction's lifecycle, the way
    /// [`Self::insert_in_txn`] is for an insert.
    ///
    /// The caller owns the transaction and holds the writer, so the stamp is
    /// minted here, under it (ADR-148): a stamp minted while another
    /// transaction holds the writer sorts below what that transaction
    /// commits first, and a peer reading this node in that interval
    /// witnesses past it unserved.
    ///
    /// Answers with the outcome and the entry to publish once the caller has
    /// committed. An unmatched replace without `upsert` writes nothing and
    /// yields no entry, and neither does a replace whose body is byte for
    /// byte the stored one, which mints no stamp either (ADR-208), the
    /// version check having passed first; a version that does not match
    /// `expected` is
    /// [`StorageError::Stale`], and the caller aborts. Nothing is aborted
    /// here: a scope holding many writes aborts once for the scope
    /// (ADR-149), not once per write.
    pub(crate) fn replace_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        doc: Document,
        upsert: bool,
        condition: Condition,
    ) -> Result<(WriteOutcome, Option<OplogEntry>)> {
        let Condition { stamp: expected, state: expected_state } = condition;
        let key = doc_key(id)?;

        let field = coll.merge_policy == MergePolicy::Field;
        let (existed, stamp, body, meta, entered) = {
            let mut docs = txn.open_table(tables::DOCS)?;
            // The id is part of the document's identity, not its content: a
            // replace must not be able to move a document to a different
            // key. Its stored type is kept (see `replace_id_value`), so the
            // key is the same and `$type` does not change under the caller.
            // A field collection's record is read with its merge state: the write goes through
            // the state, and a body-only read here would lose it.
            let existing = match docs.get((coll.id.0, key.as_slice()))? {
                Some(raw) if field => Some(codec::decode_doc_record_with_meta(raw.value())?),
                Some(raw) => Some(codec::decode_doc_record(raw.value())?),
                None => None,
            };
            let stored_doc = match &existing {
                Some(record) => record.document()?,
                None => None,
            };
            let stored_id = stored_doc.as_ref().and_then(|d| d.get(ID_FIELD));
            let id_value = replace_id_value(id, stored_id, doc.get(ID_FIELD));
            let doc = with_id_first(doc, id_value);
            let mut body = bson::serialize_to_vec(&doc)?;
            let mut doc = doc;
            // The previous image is needed to remove the index entries it
            // contributed — they are derived from the old value, not the new.
            let (current, previous, mut unchanged) = match &existing {
                Some(record) => {
                    let unchanged = !field && record.is_live() && record.body == body;
                    (record.is_live().then_some(record.stamp), stored_doc, unchanged)
                }
                None => (None, None, false),
            };
            let existed = previous.is_some();
            if expected.is_some() && current != expected {
                return Err(StorageError::Stale { current });
            }
            if let Some(want) = expected_state
                && state_hash_of(existing.as_ref()) != Some(want)
            {
                return Err(StorageError::Stale { current });
            }
            if !existed && !upsert {
                let unmatched = WriteOutcome {
                    matched: false,
                    modified: false,
                    upserted: false,
                    stamp: None,
                    version: None,
                };
                return Ok((unmatched, None));
            }
            // The state the write starts from: the live document's, or what a tombstone still holds.
            let prior_meta = existing.as_ref().and_then(|record| record.meta.as_deref());
            // A dry run says what the write would store before anything is minted: the stored image
            // of a field document is what its merge state renders, which is not always the document
            // sent (a replace keeps the order of the fields that stay).
            let mut made = None;
            if field && existed {
                let writer = self.field_writer(coll)?;
                // The stored document sent again changes nothing, so it is held to no cap (see below).
                if existing.as_ref().is_some_and(|record| record.body != body) {
                    writer.admit_paths(&doc)?;
                }
                let state = prior_meta.unwrap_or_default();
                let stored = existing.as_ref().map_or(0, |record| record.body.len());
                let before = Before { state, document: previous.as_ref(), body: stored };
                self.make_room(writer.admit_memory(before, &doc, body.len())?)?;
                let how = field_write::Change::Replace(&doc);
                match field_write::dry_run(writer, prior_meta, how, &body)? {
                    None => unchanged = true,
                    Some(dry) => {
                        if dry.body != body {
                            body.clone_from(&dry.body);
                            doc = kimmy_core::document_of_body(&body)?;
                        }
                        made = Some(dry);
                    }
                }
            }
            if unchanged {
                // Byte for byte what is stored: no stamp, no record, no
                // index maintenance, no oplog entry (ADR-208).
                let unchanged = WriteOutcome {
                    matched: true,
                    modified: false,
                    upserted: false,
                    stamp: None,
                    version: None,
                };
                return Ok((unchanged, None));
            }
            // Only a write that will be made is held to the cap, so sending a stored
            // document again unchanged is never refused (ADR-250). The `_id` is
            // checked where a client names it, in `replace_if`: this function also
            // writes a document's vector chunks, whose ids are longer than the id
            // they derive from.
            if self.caps_apply() {
                kimmy_core::limits::check_document(&body)?;
            }
            // The validator, on the image to be stored, against the stored document
            // when there is one (ADR-257): an upsert that creates it is an insert.
            self.check_validation(coll, previous.as_ref(), &doc)?;
            // The merge state of a document that is created, or created again over a
            // tombstone, can refuse a value too (a stored one went through the dry run
            // above). Asked before the indexes are touched, so a refusal leaves nothing
            // behind in the transaction (ADR-301).
            if field && !existed {
                let writer = self.field_writer(coll)?;
                self.validate_insert(writer, prior_meta, &doc, body.len())?;
            }
            // Same transaction as the document write, so the index cannot
            // describe a state that never existed. A unique violation returns
            // here, before anything is minted, and the caller aborts, which
            // discards the index entries with the rest.
            let newly_multikey =
                index::maintain(self, txn, coll, previous.as_ref(), Some(&doc), &key)?;
            index::mark_multikey(txn, &coll.db, &coll.name, &newly_multikey)?;

            // Minted only once there is something to write, and still under
            // the writer (ADR-148).
            let (stamp, meta, entered) = if field {
                let writer = self.field_writer(coll)?;
                let mut mint = || self.next_stamp();
                let (stamp, meta) = match made {
                    Some(dry) => {
                        let how = field_write::Change::Replace(&doc);
                        dry.finish(writer, prior_meta, how, &mut mint)?
                    }
                    None => {
                        let prior = prior_meta.map(|m| field_write::load(Some(m))).transpose()?;
                        let image = field_write::insert(writer, prior, &doc, &mut mint)?
                            .ok_or_else(|| {
                                StorageError::Corrupt("a write the dry run made was refused".into())
                            })?;
                        if image.body != body {
                            return Err(StorageError::Corrupt(
                                "the stored image differs from the image of the dry run".into(),
                            ));
                        }
                        (image.stamp.expect("a write that changes mints a stamp"), image.meta)
                    }
                };
                let (meta, entered) = self.fold_parked_records(txn, coll, &key, meta)?;
                (stamp, Some(meta), entered)
            } else {
                (self.next_stamp(), None, Vec::new())
            };
            let mut record = DocRecord::live(stamp, body.clone());
            record.meta = meta.clone();
            crate::live_count::put_record(
                txn,
                &mut docs,
                coll.id.0,
                &key,
                &codec::encode_doc_record(&record),
            )?;
            drop(docs);
            (existed, stamp, body, meta, entered)
        };

        let entry = OplogEntry {
            stamp,
            // An upsert that created the document is an insert as far as a
            // change-stream subscriber is concerned.
            kind: if existed { OpKind::Replace } else { OpKind::Insert },
            collection: coll.id,
            doc_id: Some(id.clone()),
            body: Some(body),
            meta,
        };
        append_oplog(txn, &entry)?;
        // After the entry of the write that stored the state: a stream reads the change before the news of the loss.
        self.append_own_loss_entries(txn, coll, id, entered)?;

        let outcome = WriteOutcome {
            matched: existed,
            modified: existed,
            upserted: !existed,
            stamp: Some(stamp),
            version: Some(version_of_entry(&entry)),
        };
        Ok((outcome, Some(entry)))
    }

    /// Delete a document, leaving a tombstone.
    ///
    /// The tombstone is what lets this delete beat a concurrent insert that
    /// arrives from a peer later; removing the key outright would make that
    /// insert look brand new and silently undo the delete.
    pub fn delete(&self, coll: &CollectionMeta, id: &DocId) -> Result<bool> {
        Ok(self.delete_if_state(coll, id, None, None)?.is_some())
    }

    /// Delete a document whose body does not decode. [`Engine::delete`] cannot: it decodes the
    /// document to take it out of the indexes. So this is only for a collection that has none and
    /// keeps no merge state (checked from `COLLECTIONS` inside the write transaction). The
    /// tombstone and the oplog entry are those of any delete. A record whose storage envelope
    /// cannot be read at all is an error, as before.
    pub fn delete_undecodable(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
    ) -> Result<UndecodableDelete> {
        let key = doc_key(id)?;
        let txn = self.begin_write(WriterHolder::Write)?;
        let standing: Option<CollectionMeta> = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            collections
                .get((coll.db.as_str(), coll.name.as_str()))?
                .map(|raw| codec::from_row::<CollectionMeta>(raw.value()))
                .transpose()?
                .filter(|s| s.id == coll.id && s.created == coll.created)
        };
        let Some(standing) = standing else {
            txn.abort()?;
            return Ok(UndecodableDelete::NotFound);
        };
        if standing.merge_policy == MergePolicy::Field || !standing.indexes.is_empty() {
            txn.abort()?;
            return Err(StorageError::Corrupt(
                "a document that does not decode cannot be taken out of this collection".into(),
            ));
        }
        let outcome = {
            let mut docs = txn.open_table(tables::DOCS)?;
            let record = docs
                .get((standing.id.0, key.as_slice()))?
                .map(|raw| codec::decode_doc_record(raw.value()))
                .transpose()?;
            match record {
                None => Ok(None),
                Some(record) if !record.is_live() => Ok(None),
                Some(record) if kimmy_core::document_of_body(&record.body).is_ok() => {
                    Err(UndecodableDelete::Decodable)
                }
                Some(_) => {
                    let stamp = self.next_stamp();
                    crate::live_count::put_record(
                        &txn,
                        &mut docs,
                        standing.id.0,
                        &key,
                        &codec::encode_doc_record(&DocRecord::tombstone_of(stamp, id)),
                    )?;
                    Ok(Some(OplogEntry {
                        stamp,
                        kind: OpKind::Delete,
                        collection: standing.id,
                        doc_id: Some(id.clone()),
                        body: None,
                        meta: None,
                    }))
                }
            }
        };
        let entry = match outcome {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                txn.abort()?;
                return Ok(UndecodableDelete::NotFound);
            }
            Err(status) => {
                txn.abort()?;
                return Ok(status);
            }
        };
        append_oplog(&txn, &entry)?;
        txn.commit()?;
        self.publish(vec![entry]);
        Ok(UndecodableDelete::Removed)
    }

    /// [`Engine::delete`], conditional on the document's current version,
    /// answering with the tombstone's stamp.
    ///
    /// The same contract as [`Engine::replace_if`]: a different version, or
    /// no live document, writes nothing and returns [`StorageError::Stale`].
    /// Without a condition a missing document is not an error and the answer
    /// is `None`. The stamp is the version the delete produced — what a
    /// caller reports as `stamp`, the way every other write does (ADR-084);
    /// the filter route already had it from `modify_where`, and this is the
    /// by-id route's way to the same fact.
    pub fn delete_if(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        expected: Option<Stamp>,
    ) -> Result<Option<Stamp>> {
        Ok(self.delete_if_state(coll, id, expected, None)?.map(|v| v.stamp()))
    }

    /// [`Engine::delete_if`] with the version of a `field` document: a stamp and the hash of the
    /// merged state, both of which must match what is stored.
    pub fn delete_if_state(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        expected: Option<Stamp>,
        expected_state: Option<kimmy_core::StateHash>,
    ) -> Result<Option<kimmy_core::DocVersion>> {
        // A state hash is the second half of a condition, and means nothing without the first.
        let expected_state = expected.and(expected_state);
        let guard = move |current: Stamp, _: &Document| match expected {
            Some(expected) if current != expected => {
                Err(StorageError::Stale { current: Some(current) })
            }
            _ => Ok(true),
        };
        // The absent case is decided here rather than in the guard, which
        // only ever sees a live document.
        let answer = move |version: Option<kimmy_core::DocVersion>| match version {
            None if expected.is_some() => Err(StorageError::Stale { current: None }),
            version => Ok(version),
        };
        if self.combiner_enabled() {
            // One commit for the clients' writes waiting for the writer (ADR-301).
            let (meta, key) = (coll.clone(), id.clone());
            let done = self.submit_combined_mutation(move |engine, txn| {
                let entry = engine.delete_in_txn(txn, &meta, &key, expected_state, guard)?;
                Ok(Combined::done(answer(entry.as_ref().map(version_of_entry))?, entry))
            });
            if let Some(result) = done {
                return result;
            }
        }
        answer(self.delete_where(WriterHolder::Write, coll, id, expected_state, guard)?)
    }

    /// [`Engine::delete`], but only if `guard` still approves the document it
    /// is about to remove.
    ///
    /// The guard runs **inside the write transaction**, on the image about to
    /// be tombstoned. That placement is the whole point: TTL expiry scans an
    /// index in one transaction and deletes in another, so a document whose
    /// date is bumped in between — a session heartbeat, which is the canonical
    /// reason to have a TTL at all — would otherwise be deleted while live.
    /// Re-reading here means what the guard approves is exactly what the
    /// commit removes.
    ///
    /// The collection standing is checked in the same transaction, first
    /// ([`Self::delete_checked`]): a delete is never minted into a collection a drop or a flip has
    /// buried, or into one created under its name since the pass scanned.
    pub(crate) fn delete_guarded(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        guard: impl Fn(&Document) -> bool,
    ) -> Result<ExpiryDelete> {
        // The expiry pass's own hold, not a client's: a TTL delete costs the
        // same transaction as a client's delete, and an operator asking what
        // held the writer needs the two apart (ADR-159).
        Ok(
            match self.delete_checked(WriterHolder::Expiry, coll, id, None, true, |_, doc| {
                Ok(guard(doc))
            })? {
                Deleted::Version(_) => ExpiryDelete::Deleted,
                Deleted::Kept => ExpiryDelete::Kept,
                Deleted::CollectionGone => ExpiryDelete::CollectionGone,
            },
        )
    }

    /// One delete body, shared by `delete`, `delete_if` and `delete_guarded`:
    /// a check added to one must not be added *beside* the others, for the
    /// same reason `insert` and `insert_many` share `insert_in_txn`.
    ///
    /// `guard` sees the live document's stamp and image inside the write
    /// transaction. `Ok(false)` declines quietly — nothing is written and no
    /// oplog entry is minted, so a refused expiry is invisible to replication
    /// and to change streams. An error aborts the same way and is returned.
    ///
    /// Answers with the tombstone's stamp when a document was removed, and
    /// `None` when there was nothing to remove or the guard declined.
    ///
    /// `holder` is the one thing the three callers do not share: the same
    /// delete is a client's write or the expiry pass's, and the hold
    /// histogram has to be told which (ADR-159).
    fn delete_where(
        &self,
        holder: WriterHolder,
        coll: &CollectionMeta,
        id: &DocId,
        expected_state: Option<kimmy_core::StateHash>,
        guard: impl Fn(Stamp, &Document) -> Result<bool>,
    ) -> Result<Option<kimmy_core::DocVersion>> {
        Ok(match self.delete_checked(holder, coll, id, expected_state, false, guard)? {
            Deleted::Version(version) => Some(version),
            Deleted::Kept | Deleted::CollectionGone => None,
        })
    }

    /// The transaction around [`Self::delete_in_txn`], and the only one: the guard, the commit and
    /// the publishing are written here once.
    ///
    /// With `must_stand`, the delete first checks, inside the write transaction that would mint it,
    /// that `coll` is still the collection that stands under its name: not buried by a drop or
    /// bound out by a replacing `$out`'s flip, and not a collection created since under the same
    /// derived id. The expiry pass reads its candidates in one transaction and deletes in others, so
    /// what it scanned may be gone by the time it deletes; checked under the writer, a delete is
    /// never minted into a collection that does not stand, and the pass learns to stop.
    fn delete_checked(
        &self,
        holder: WriterHolder,
        coll: &CollectionMeta,
        id: &DocId,
        expected_state: Option<kimmy_core::StateHash>,
        must_stand: bool,
        guard: impl Fn(Stamp, &Document) -> Result<bool>,
    ) -> Result<Deleted> {
        let txn = self.begin_write(holder)?;
        if must_stand && !self.collection_stands(&txn, coll)? {
            txn.abort()?;
            return Ok(Deleted::CollectionGone);
        }
        let expiry = holder == WriterHolder::Expiry && self.names_expired_versions();
        match self.delete_in_txn_as(&txn, coll, id, expected_state, expiry, guard) {
            Ok(Some(entry)) => {
                txn.commit()?;
                let version = version_of_entry(&entry);
                self.publish(vec![entry]);
                Ok(Deleted::Version(version))
            }
            // Nothing to remove, or the guard declined: nothing was written,
            // so nothing is committed — a refused expiry must not cost an
            // fsync.
            Ok(None) => {
                txn.abort()?;
                Ok(Deleted::Kept)
            }
            Err(e) => {
                txn.abort()?;
                Err(e)
            }
        }
    }

    /// Whether `coll` is the collection that stands under its name, read in the caller's write
    /// transaction.
    fn collection_stands(&self, txn: &WriteTxn<'_>, coll: &CollectionMeta) -> Result<bool> {
        #[cfg(test)]
        crate::expiry::hooks::liveness_read(self.writer_held_by_expiry());
        let collections = txn.open_table(tables::COLLECTIONS)?;
        Ok(match collections.get((coll.db.as_str(), coll.name.as_str()))? {
            Some(raw) => {
                let standing: CollectionMeta = crate::codec::from_row(raw.value())?;
                // The id alone does not name an incarnation: a plain collection's id is
                // derived from its name, so a drop, purge and recreation within one pass
                // hands the same id to a new collection whose documents are not this
                // pass's. The creation stamp tells them apart.
                standing.id == coll.id && standing.created == coll.created
            }
            None => false,
        })
    }

    /// The whole of a delete except the transaction's lifecycle, the way
    /// [`Self::insert_in_txn`] is for an insert; `guard` is
    /// [`Self::delete_where`]'s, and runs on the image about to be
    /// tombstoned.
    ///
    /// The stamp is minted here, under the writer the caller holds
    /// (ADR-148). Answers with the tombstone's entry, to publish once the
    /// caller has committed, or `None` when there was nothing to remove or
    /// the guard declined — nothing was written then, and no entry is
    /// minted. Nothing is aborted here, for the reason
    /// [`Self::replace_in_txn`] gives.
    pub(crate) fn delete_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        expected_state: Option<kimmy_core::StateHash>,
        guard: impl Fn(Stamp, &Document) -> Result<bool>,
    ) -> Result<Option<OplogEntry>> {
        self.delete_in_txn_as(txn, coll, id, expected_state, false, guard)
    }

    /// [`Self::delete_in_txn`], or an `expiry`, which names the version that it ends (ADR-335): a newer one that is on its way
    /// here stands above it.
    fn delete_in_txn_as(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        expected_state: Option<kimmy_core::StateHash>,
        expiry: bool,
        guard: impl Fn(Stamp, &Document) -> Result<bool>,
    ) -> Result<Option<OplogEntry>> {
        let key = doc_key(id)?;

        let field = coll.merge_policy == MergePolicy::Field;
        let (previous, stamp, meta) = {
            let mut docs = txn.open_table(tables::DOCS)?;
            let (current, previous, state) = match docs.get((coll.id.0, key.as_slice()))? {
                Some(raw) => {
                    let record = if field {
                        codec::decode_doc_record_with_meta(raw.value())?
                    } else {
                        codec::decode_doc_record(raw.value())?
                    };
                    if record.is_live()
                        && let Some(want) = expected_state
                        && state_hash_of(Some(&record)) != Some(want)
                    {
                        return Err(StorageError::Stale { current: Some(record.stamp) });
                    }
                    let state = if field && record.is_live() {
                        let meta = record.meta.as_deref();
                        let load =
                            if expiry { field_write::load } else { field_write::load_to_delete };
                        Some(load(meta)?)
                    } else {
                        None
                    };
                    (Some(record.stamp), record.document()?, state)
                }
                None => (None, None, None),
            };
            let (Some(current), Some(image)) = (current, previous.as_ref()) else {
                return Ok(None);
            };
            if !guard(current, image)? {
                return Ok(None);
            }
            // Minted once the delete is certain to be made, under the writer
            // (ADR-148): a delete that finds nothing, or that the guard
            // declines, is not an event and does not tick the clock.
            let (stamp, meta) = match state {
                Some(state) => {
                    let end = if expiry { field_write::expire } else { field_write::delete };
                    let image = end(self.field_writer(coll)?, state, &mut || self.next_stamp())?
                        .ok_or_else(|| {
                            StorageError::Corrupt(
                                "a live field document has no life to delete".into(),
                            )
                        })?;
                    (image.stamp.expect("a delete mints a stamp"), Some(image.meta))
                }
                None => {
                    let stamp = self.next_stamp();
                    (stamp, expiry.then(|| kimmy_core::Place::meta(stamp, current)))
                }
            };
            // A tombstone keeps the `_id` and nothing else of the document.
            let mut tombstone = DocRecord::tombstone_of(stamp, id);
            tombstone.meta = meta.clone();
            crate::live_count::put_record(
                txn,
                &mut docs,
                coll.id.0,
                &key,
                &codec::encode_doc_record(&tombstone),
            )?;
            (previous, stamp, meta)
        };

        // A tombstoned document must leave no index entries behind, or a scan
        // would surface a candidate whose document no longer exists. A delete
        // writes no new image, so it can never flip the multikey flag.
        index::maintain(self, txn, coll, previous.as_ref(), None, &key)?;

        let entry = OplogEntry {
            stamp,
            kind: OpKind::Delete,
            collection: coll.id,
            doc_id: Some(id.clone()),
            body: None,
            meta,
        };
        append_oplog(txn, &entry)?;
        // No marker ends the vectors of what expired: a marker names lives, and these can come back.
        if expiry && field && coll.vector.is_some() {
            self.end_the_set_of_lives_ended_without_a_delete_in(txn, coll, id)?;
        }

        Ok(Some(entry))
    }

    // -----------------------------------------------------------------------
    // A scoped write
    // -----------------------------------------------------------------------

    /// Compose several writes into one commit, from outside this crate.
    ///
    /// A loop that wraps a public one-commit-per-call method is the shape
    /// ADR-119 and ADR-125 each fixed once — the replica's apply and the
    /// worker's position — and the vector write and the embedding worker's
    /// store are the third and fourth. This is the general form (ADR-149):
    /// the closure gets a [`WriteScope`] whose writes go into one
    /// transaction the engine holds for the length of the closure, and the
    /// writer never leaves the crate. On `Ok` the scope commits once — the
    /// commit is counted and honours the durability class, as every commit
    /// does — and every entry the writes produced is published after it, in
    /// the order written, so nothing reaches a change stream before it is
    /// durable. On `Err` the scope is aborted, nothing is published, and the
    /// error is returned. A scope that wrote nothing is aborted too: no
    /// fsync, no count, and nothing to publish, which is the rule
    /// [`Self::insert_many`] states for an empty batch. "Nothing" is
    /// measured by writes, not by entries: a consumer position
    /// ([`WriteScope::put_consumer_position`]) produces no entry, and a
    /// scope holding only one still commits.
    ///
    /// After the commit, and only then, the vector generation of every
    /// shadow collection the scope changed through
    /// [`WriteScope::put_vectors`] or [`WriteScope::delete_vectors`] is
    /// bumped once — the rule `bump_vector_generation` states, kept here so
    /// that no caller, inside the crate or out, has to.
    ///
    /// Every stamp is minted inside the closure, under the writer, so
    /// ADR-148's contiguity holds for a scope exactly as it does for a bulk
    /// insert.
    ///
    /// A write that fails inside the scope poisons it: the transaction may
    /// hold a document without its index entries or its oplog entry, so
    /// every later write on the scope is refused, and the scope is aborted
    /// with a `Transaction` error even when the closure swallows the
    /// failure and returns `Ok`. A closure cannot commit a torn write by
    /// ignoring an error.
    ///
    /// What a closure must not do while it holds the writer. It must not
    /// call any other write on this engine — an insert, a replace outside
    /// the scope, a schema change, anything that reaches `begin_write` —
    /// because redb has one writer and this thread already holds it, so the
    /// call would wait for itself forever. And nothing slow or network-bound
    /// belongs inside: every other writer on the node waits behind the
    /// scope for as long as the closure runs, so the closure should hold
    /// its inputs ready and do nothing but write them. Reads are fine.
    ///
    /// `holder` names what the scope is for, since every writer on the node
    /// waits behind it and the hold histogram has to say which of them did
    /// (ADR-159).
    pub fn write_batch<T>(
        &self,
        holder: WriterHolder,
        f: impl FnOnce(&mut WriteScope<'_>) -> Result<T>,
    ) -> Result<T> {
        let txn = self.begin_write(holder)?;
        let mut scope = WriteScope {
            engine: self,
            txn,
            entries: Vec::new(),
            wrote: false,
            vector_renames: Vec::new(),
            poisoned: None,
        };
        let value = match f(&mut scope) {
            Ok(value) => value,
            Err(e) => {
                scope.txn.abort()?;
                return Err(e);
            }
        };
        let WriteScope { txn, entries, wrote, vector_renames, poisoned, .. } = scope;
        if let Some(first) = poisoned {
            // The closure answered `Ok` over a failed write. What the
            // transaction holds is not a state that ever existed, and it
            // is not committed on anyone's say-so.
            txn.abort()?;
            return Err(WriteScope::poisoned_error(&first));
        }
        if !wrote {
            txn.abort()?;
            return Ok(value);
        }
        if let Err(e) = crate::vectors::bump_vector_renames(&txn, &vector_renames) {
            txn.abort()?;
            return Err(e);
        }
        txn.commit()?;
        self.publish(entries);
        Ok(value)
    }

    // -----------------------------------------------------------------------
    // Replication
    // -----------------------------------------------------------------------

    /// Apply an oplog entry received from a peer.
    ///
    /// Returns whether the entry won its conflict and was applied. The decision
    /// routes through [`DocRecord::merge`], the single definition of
    /// last-writer-wins, so replication cannot drift from local writes.
    ///
    /// The entry keeps its originating stamp, so it lands in the oplog at its
    /// original position — which may be *behind* the local tail. Change-stream
    /// subscribers that have already read past that point will not see it; the
    /// cluster work in M4 addresses that.
    ///
    /// One entry, one transaction. A sync batch does not come through here:
    /// it applies a whole run of entries into one transaction with
    /// [`Self::apply_remote_in_txn`] and commits once (ADR-119). This is the
    /// single-entry form for snapshot restore and for tests that manufacture
    /// a replicated write by hand.
    ///
    /// No window stands behind it, so it keeps the parked stop (ADR-148, amended): an entry that stands behind an event this member
    /// holds parked is left, answering `false` with nothing written and nothing witnessed.
    pub fn apply_remote(&self, coll: &CollectionMeta, entry: &OplogEntry) -> Result<bool> {
        // First, ahead of all the entry would do, the clock's own move for an entry with no document included.
        if crate::register::parked_below(&self.db().begin_read()?, &entry.stamp)? {
            return Ok(false);
        }
        if entry.doc_id.is_none() {
            // Collection-level operations carry no document to merge, and
            // nothing to write: decided before the writer is taken. The stamp
            // is bounded first (U1): a witnessed stamp moves the clock.
            self.refuse_replicated_stamp(coll, entry, None)?; // U1: the single-entry form, before its witness
            self.witness(&entry.stamp);
            return Ok(false);
        }
        let txn = self.begin_write(WriterHolder::Replication)?;
        let (id, violations, unkeyed) =
            match self.apply_remote_in_txn(&txn, coll, entry, Position::Raise)? {
                RemoteApplied::Applied { id, violations, unkeyed, .. } => (id, violations, unkeyed),
                RemoteApplied::Written { .. } => {
                    // The document did not move but something was written (the state stored for it, an entry
                    // owed to the oplog, a held mark released): committed, nothing to publish, and not an
                    // entry that won (the document is as it was).
                    txn.commit()?;
                    return Ok(false);
                }
                RemoteApplied::Refused { .. } => {
                    // A refused vector row, named in this transaction's removal record: committed, so the name is
                    // kept, and nothing to publish.
                    txn.commit()?;
                    return Ok(false);
                }
                RemoteApplied::Superseded { released } => {
                    // Nothing was written, so nothing is committed — a superseded
                    // entry must not cost an fsync. (A held mark released is a write.)
                    if released {
                        txn.commit()?;
                    } else {
                        txn.abort()?;
                    }
                    return Ok(false);
                }
            };
        txn.commit()?;
        let published = self.report_remote_write(
            WriterHolder::Replication,
            coll,
            entry,
            &id,
            &violations,
            &unkeyed,
        )?;
        self.publish(published);
        Ok(true)
    }

    /// The body of [`Self::apply_remote`], inside a transaction the caller
    /// owns.
    ///
    /// Writes the document, its index entries and its oplog entry into `txn`
    /// when the entry wins, and writes **nothing** when it loses — an equal
    /// stamp means this exact write is already here, and peers resend
    /// overlapping ranges by design — so the caller can keep applying further
    /// entries into the same transaction either way. The local clock is
    /// advanced past the stamp in both cases, so a subsequent local write is
    /// ordered after it.
    ///
    /// What cannot happen here is anything that needs the write to be
    /// durable: publishing to change streams, and recording a unique
    /// violation, which mints a local entry in a transaction of its own.
    /// Those come back in the result for [`Self::report_remote_write`] to do
    /// once the caller has committed. The split exists so that a sync batch
    /// can be one commit rather than one per entry (ADR-119); on a
    /// three-member cluster the per-entry form replicated at 8–13 documents
    /// a second under `durable`, one fsync each.
    ///
    /// `position` says whether the appended entry moves this node's version
    /// vectors: it does for a window served from this node's own position,
    /// and must not for a snapshot document, whose coverage is granted once
    /// when the snapshot completes (ADR-152; see [`Position`]).
    pub(crate) fn apply_remote_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        position: Position,
    ) -> Result<RemoteApplied> {
        ReplicatedTables::within(txn, |tables| {
            self.apply_remote_over(tables, coll, entry, FreshInsert::of(entry), position)
        })
    }

    /// [`Self::apply_remote_in_txn`] over the tables of a run, which stay open for its next entry (ADR-302). `fresh` is
    /// what [`FreshInsert::of`] said of the entry.
    pub(crate) fn apply_remote_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        fresh: Option<FreshInsert>,
        position: Position,
    ) -> Result<RemoteApplied> {
        let txn = tables.txn();
        // U1: the one place every replicated entry and state passes, whatever brought it (a pull, a push, a replay, a
        // snapshot page), whatever its kind and whatever the collection's merge policy, and in whatever position. Before
        // anything is written and before anything is witnessed: the logical clock has no clamp, so a witnessed far-future
        // stamp would be every later stamp this member mints, and every other member would refuse them until due. A field
        // entry is also bounded by the state it carries; every other entry, a `document` entry and a loss record included,
        // by its stamp.
        self.refuse_replicated_stamp(coll, entry, fresh.as_ref())?; // U1: the choke point, before the first witness
        // A swap's loss record names a document and merges into none: it has its own arm of the batch step, and no
        // route of the document apply may carry it (ADR-272, decision 13). One that does is refused, not applied as a
        // write of the document it names.
        if entry.kind.is_out_loss_record() {
            return Err(StorageError::Corrupt(
                "a swap's loss record reached the document apply path".into(),
            ));
        }
        let Some(id) = entry.doc_id.clone() else {
            // Collection-level operations carry no document to merge.
            self.witness(&entry.stamp);
            return Ok(RemoteApplied::Superseded { released: false });
        };
        if entry.kind.is_loss_record() {
            return self.relay_loss_record(tables, coll, entry, position);
        }
        if coll.merge_policy == MergePolicy::Field {
            // A snapshot document of a field collection is state without an entry: it joins, and
            // no oplog entry or held mark is written for it (it is not history). One that carries
            // no merge state has nothing to join: a malformed page, refused by name rather than
            // dropped.
            if position == Position::Hold && entry.meta.is_none() {
                return Err(StorageError::Corrupt(
                    "a snapshot document of a collection with merge policy field carries no merge state"
                        .into(),
                ));
            }
            let key = doc_key(&id)?;
            return self.apply_field_over(tables, coll, entry, fresh, key, Some(id), position);
        }

        let key = doc_key(&id)?;
        let incoming = match &entry.body {
            Some(body) => DocRecord::live(entry.stamp, body.clone()),
            None => DocRecord::tombstone_carrying(entry.stamp, &id, entry.meta.as_deref()),
        };

        // **One set of a document's vectors (`vector_set`).** A row of a vector collection is asked against the set this
        // member holds of its document, here, in the transaction and before the row stamps are compared, by whatever
        // brought it (an entry, a page's row, a converge's): the entry door's own test reads committed state and would
        // not see the earlier rows of the run. A lower set is refused, and a higher one has taken every record of the
        // document with it, and is stored whatever its key holds.
        //
        // **Rule (c): an empty set whose set id is at or below the cutoff of this member's collector, and that ends
        // nothing here, is not stored.** The order and the removal it makes (P5) are asked first. An empty set past the
        // cutoff that removed a held set is the end of that set and is STORED: it is what every
        // member that never collected holds, and a set lower than it that arrives later is then refused as lower; the
        // collector removes it on a later pass, by its set id. One that ends nothing is a late copy that would stand for
        // ever, and is refused and named.
        let (
            set_forced,
            set_refused,
            ended_lives_refused,
            set_removed,
            vector_row,
            past_the_cutoff,
        ) = match Self::vector_record_of(coll, entry) {
            Some(record) => {
                // **AS-1: a record that names a life this member has not heard of is held aside** (`vector_aside`),
                // before the order is asked: it is compared with nothing and removes nothing. Its entry is kept as a
                // refused row's is, so this member serves it onward and its vectors cover it.
                //
                // What judges a row of vectors reads and writes the documents and the indexes from the transaction, so
                // it runs with no table of the run open.
                tables.close()?;
                let judged = self.judge_aside_in(txn, coll, &id, &record)?;
                if judged.aside {
                    let kept = crate::engine::keep_unapplied(tables, entry, position)?;
                    self.witness(&entry.stamp);
                    tables.close()?;
                    let refused = self.hold_aside_in(txn, coll, entry, &record)?;
                    return Ok(if refused {
                        RemoteApplied::Refused { released: kept.released }
                    } else {
                        RemoteApplied::Written { released: kept.released }
                    });
                }
                let (door, removed) = self.ask_the_set_door(
                    txn,
                    coll,
                    &record,
                    &key,
                    entry.stamp.hlc,
                    judged.life_state,
                )?;
                match door {
                    crate::vector_set::Door::Open { forced } => {
                        let past = record.is_empty_set()
                            && !removed
                            && crate::empty_cutoff::read_in_txn(txn)?
                                .is_some_and(|cutoff| record.set <= cutoff);
                        (forced, false, false, removed, Some(record), past)
                    }
                    crate::vector_set::Door::Shut => {
                        (false, true, false, removed, Some(record), false)
                    }
                    crate::vector_set::Door::EndedLives => {
                        (false, false, true, removed, Some(record), false)
                    }
                    // AS-6: lower than the set held, and of a life it does not name: held aside, as AS-1 holds one.
                    crate::vector_set::Door::Aside => {
                        let kept = crate::engine::keep_unapplied(tables, entry, position)?;
                        self.witness(&entry.stamp);
                        tables.close()?;
                        let refused = self.hold_aside_in(txn, coll, entry, &record)?;
                        return Ok(if refused {
                            RemoteApplied::Refused { released: kept.released }
                        } else {
                            RemoteApplied::Written { released: kept.released }
                        });
                    }
                }
            }
            None => (false, false, false, false, None, false),
        };

        let (violations, filings, moved) = {
            let existing = match tables.docs()?.get((coll.id.0, key.as_slice()))? {
                // (a live record has no `meta`, and a tombstone's is where it stands)
                Some(raw) => Some(codec::decode_doc_record_with_meta(raw.value())?),
                None => None,
            };

            // The incoming entry must win *strictly*. An equal stamp means we
            // have already applied this exact write — peers resend overlapping
            // ranges routinely — and treating that as a win would re-publish a
            // duplicate change-stream event.
            let wins = if set_refused || ended_lives_refused || past_the_cutoff {
                false
            } else if set_forced {
                true
            } else {
                match &existing {
                    Some(current) => incoming.wins_over(current),
                    None => true,
                }
            };

            if !wins {
                // The same write, arriving again: a `Delete` whose stamp is the
                // one the tombstone here already carries. Usually the entry is
                // in the oplog too and there is nothing to do. But a tombstone
                // can stand without it: a snapshot records one for a document
                // this node never held (ADR-228), and that tombstone has no
                // `_id` to mint an entry from. The entry has come; without it
                // this node's oplog never holds the delete and a member pulling
                // entries from here keeps the document. One point read, and only
                // on this path (ADR-228).
                //
                // Never under `Hold`: that is a snapshot document, which is
                // state and not history.
                // The entry must itself be a delete (no body). A stamp is unique to one
                // write on an honest feed, but an entry carrying a body at a tombstone's
                // stamp (a buggy or corrupt feed) would otherwise be appended and served
                // onward as an insert contradicting the state here.
                let owed = position != Position::Hold
                    && entry.kind == OpKind::Delete
                    && entry.body.is_none()
                    && existing.as_ref().is_some_and(|c| !c.is_live() && c.stamp == entry.stamp);
                // The tombstone here is this delete applied, so the question is an applied write's: an entry the log
                // holds as never applied is owed too, and moves.
                if owed && crate::engine::applied_entry_is_owed(tables, &entry.stamp)? {
                    // No document, index or count write: the tombstone stands.
                    // The entry joins this member's oplog.
                    let released =
                        crate::engine::append_row(tables, entry, position, true)?.released;
                    self.witness(&entry.stamp);
                    if kimmy_core::vector_meta::is_shadow(&coll.name) {
                        txn.note_vector_generation(coll.id);
                    }
                    return Ok(RemoteApplied::Applied {
                        id,
                        violations: Vec::new(),
                        unkeyed: Vec::new(),
                        released,
                    });
                }
                // Superseded. No document, index or count write, and nothing published. One that lost to a newer
                // stamp is kept by the log all the same, marked as never applied, because this member's vectors come
                // to cover it. An entry the log already holds keeps what it is; one it holds as state (ADR-160) has
                // now arrived as history in a window contiguous from this node's position, so its held mark goes and
                // the vectors cover it (ADR-169).
                //
                // At the standing record's own stamp nothing is kept as lost: it is the same write again, or one
                // that contradicts what stands, which must not be served onward. The one the log is owed there is
                // the delete above.
                let again = existing.as_ref().is_some_and(|c| c.stamp == entry.stamp);
                // Distinguish an entry already held in the oplog (brought again, already named on
                // first arrival) from one never owed to the log because retention already passed
                // its origin's stamp (must still be named in `VECTOR_REMOVALS`!).
                let already_in_oplog =
                    position != Position::Hold && crate::engine::holds_entry(tables, &entry.stamp)?;
                let kept = if again {
                    let released =
                        crate::engine::release_as_it_arrives(tables, &entry.stamp, position)?;
                    crate::engine::Kept { appended: false, released }
                } else {
                    crate::engine::keep_unapplied(tables, entry, position)?
                };
                self.witness(&entry.stamp);
                let applied = RemoteApplied::not_applied(kept);
                // **A row of a vector collection that is not stored says why** (O6): named in the record of this
                // transaction and the document, or not named with its reason. At the entry door the first name is
                // enough: a row already in the oplog is brought again, while one never owed to the log (below its
                // origin's collected horizon) is still named; at a page or a converge every refusal is named.
                if let Some(record) = &vector_row {
                    let refusal = if again {
                        crate::vector_removal::Refusal::Unnamed(
                            crate::vector_removal::Unnamed::TheSameWrite,
                        )
                    } else if already_in_oplog {
                        crate::vector_removal::Refusal::Unnamed(
                            crate::vector_removal::Unnamed::BroughtAgain,
                        )
                    } else if past_the_cutoff {
                        crate::vector_removal::Refusal::Named(
                            kimmy_core::RefusalCause::EmptySetPastTheCutoff,
                        )
                    } else if ended_lives_refused {
                        crate::vector_removal::Refusal::Named(
                            kimmy_core::RefusalCause::MadeFromEndedLives,
                        )
                    } else if set_refused {
                        crate::vector_removal::Refusal::Named(
                            kimmy_core::RefusalCause::LowerThanTheSetHeld,
                        )
                    } else {
                        crate::vector_removal::Refusal::Named(
                            kimmy_core::RefusalCause::LosesByRowStamp,
                        )
                    };
                    match refusal {
                        crate::vector_removal::Refusal::Unnamed(why) => why.say(),
                        crate::vector_removal::Refusal::Named(cause) => {
                            txn.vector_removals().lock().note_refused(
                                coll,
                                &record.source,
                                kimmy_core::RefusedRow {
                                    id: id.clone(),
                                    stamp: entry.stamp,
                                    rank: record.set_head().into(),
                                    oldest: record.source_oldest,
                                    cause,
                                    empty_set: record.is_empty_set().then(|| record.clone()),
                                },
                            )?;
                            // A held set removed first is a write all the same, and the name commits with it.
                            return Ok(if set_removed {
                                applied.written_all_the_same()
                            } else {
                                RemoteApplied::Refused { released: kept.released }
                            });
                        }
                    }
                }
                // A set the arrival removed first (a held set that is history) is a write: an answer of "nothing was
                // written" would roll it back with the page it came in.
                return Ok(if set_removed { applied.written_all_the_same() } else { applied });
            }

            // The previous image is needed to remove the index entries it
            // produced, exactly as on the local replace path.
            let previous = match &existing {
                Some(current) => current.document()?,
                None => None,
            };

            let winner = match existing {
                Some(current) if !set_forced => current.merge(incoming.clone()),
                _ => incoming.clone(),
            };
            debug_assert_eq!(winner.stamp, incoming.stamp, "merge disagreed with wins_over");

            crate::live_count::put_record(
                txn,
                tables.docs()?,
                coll.id.0,
                &key,
                &codec::encode_doc_record(&winner),
            )?;

            // A row of a vector collection that another member wrote, a put or a removal, whatever brought it, can
            // leave the vectors of a document here stale with no write of the document, and no entry wakes the
            // embedding worker for a vector's row. The document it names is noted, and its set is judged once, before
            // this transaction commits. The row's id names it; where the id cannot (a chunk id of a Decimal128 that is
            // not canonical), the record the row replaced does.
            if let Some(base) = kimmy_core::vector_meta::base_name(&coll.name) {
                let named = kimmy_core::VectorRecord::parse_id(&id)
                    .and_then(|(source, _)| source.document())
                    .or_else(|| {
                        let held = previous.clone()?;
                        bson::deserialize_from_document::<kimmy_core::VectorRecord>(held)
                            .ok()
                            .map(|record| record.source)
                    });
                if let Some(source) = named {
                    txn.note_a_replicated_vector_row(&coll.db, base, source);
                }
                if winner.is_live()
                    && let Some(record) = vector_row.as_ref().filter(|r| !r.is_empty_set())
                {
                    txn.note_a_replicated_vector_chunk(&coll.db, base, record.source.clone());
                }
            }

            // Secondary indexes are maintained here for the same reason they
            // are on the local path: an index that does not see a replicated
            // write leaves an index-backed query unable to find a document that
            // demonstrably exists. Same transaction, so the two cannot disagree.
            //
            // The index definitions are read through the transaction, not from
            // `coll`, which is why a run of entries can share one: a multikey
            // flag an earlier entry set is seen by the next one even though
            // `coll` was resolved from the last committed state. A replicated
            // array write makes this node's index multikey exactly as a local
            // one would — the planner here answers queries over the merged data,
            // wherever it was written.
            let next = winner.document()?;
            let (violations, filings) =
                tables.maintain_indexes(self, coll, previous.as_ref(), next.as_ref(), &key)?;
            // A chunk a peer removed from a shadow may be half of a move of
            // chunk ids (a document that shrank, a removal a peer applied),
            // which keeps the count: counted here, in this transaction, as a move made on this
            // member is, so a graph this member saved before it is not adopted
            // as fresh after a restart (ADR-239). Any key the shadow loses
            // comes by a removal, and an insert changes the count, so the
            // removals are enough.
            if previous.is_some()
                && next.is_none()
                && kimmy_core::vector_meta::is_shadow(&coll.name)
            {
                crate::vectors::bump_vector_renames(txn, &[coll.id])?;
            }
            (violations, filings, previous != next)
        };

        // **Whether this member's own witnessed vector covered the entry before this transaction raised it** (unit ST,
        // plan 1.2, NR-27): a token this member issued covers the entry then, and a stream resumed from it skips the
        // entry wherever it arrives, so its new arrival tells that stream nothing. Read before the append below, which
        // raises the vector to the entry's own stamp.
        let covered = moved && txn.witnessed_before_of(entry.stamp.origin())? >= entry.stamp.hlc;
        // Told by its entry only where the append gives it a new arrival (plan 1.3): a key the log already
        // holds keeps its place, which a reader may have passed (a page's second removal under one stamp, an entry held
        // as state), and its change is told by the mark. Every position appends here, `Hold` included.
        let crate::engine::Appended { new_arrival, released } =
            crate::engine::append_row(tables, entry, position, true)?;
        if moved && (!new_arrival || covered) {
            txn.note_state_applied(&coll.db, &coll.name);
        }

        // Advance the local clock past what we just accepted, so a subsequent
        // local write is ordered after it.
        self.witness(&entry.stamp);

        // This member's own report of the documents it filed unkeyed, after
        // the write's entry so a stream reads the document before the news of
        // it, and in the same transaction: the report and the filing commit
        // together or not at all, and cost no commit of their own.
        let unkeyed = self.append_unkeyed_over(tables, unkeyed_details(coll.id, &id, &filings))?;

        Self::note_append_only_replicated_mutation(txn, coll, entry, position);
        if kimmy_core::vector_meta::is_shadow(&coll.name) {
            txn.note_vector_generation(coll.id);
        }

        Ok(RemoteApplied::Applied { id, violations, unkeyed, released })
    }

    fn note_append_only_replicated_mutation(
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        position: Position,
    ) {
        if position != Position::Hold
            && coll.append_only
            && matches!(entry.kind, OpKind::Update | OpKind::Replace)
        {
            tracing::warn!(
                db = %coll.db,
                collection = %coll.name,
                op = ?entry.kind,
                stamp = ?entry.stamp,
                "applied replicated mutation to append-only collection"
            );
            txn.note_append_only_replicated_mutation();
        }
    }

    /// The apply of one entry of a `field` collection (Step 3): the state the entry carries is
    /// JOINED into the stored one, not decided by the stamp. An entry below the member's newest
    /// stamp can carry a field the member lacks, so a stamp test would lose it.
    ///
    /// * The join changed the document: the record, the indexes and the counts move and the
    ///   entry is appended and published.
    /// * The join changed only the state behind the document (the version vector, a dead life):
    ///   the record is rewritten and the entry appended, and nothing is published (a meta-only
    ///   join is not an event).
    /// * The join changed nothing (the entry is covered): nothing is rewritten.
    ///
    /// **Always keep.** In every case the entry joins this member's oplog when it is not there and
    /// not below retention's horizon for its origin, so a member that took it serves it onward
    /// whatever else it holds: a member that pulls only from this one reads the same state, and
    /// the members of a cluster hold the same set of entries (the rewind folds over it).
    /// The state of a field row a local write is about to store, with what was parked for its document folded in:
    /// the write that gives a document a row is one of the writes that fold (one range read when nothing is
    /// parked, which is every write but the first after a loss entry arrived ahead of its document).
    ///
    /// `emit` names the document when each folded record that enters the state also gets an entry of this member's own
    /// (V6M2) here, before anything else is appended; the rewind, which produces no loss entry, passes `None`. A local
    /// write uses [`Self::fold_parked_records`] instead and mints after its own entry, so a stream reads the change
    /// before the news of the loss.
    pub(crate) fn with_parked_records(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        key: &[u8],
        meta: Vec<u8>,
        emit: Option<&DocId>,
    ) -> Result<Vec<u8>> {
        let (meta, entered) = self.fold_parked_records(txn, coll, key, meta)?;
        if let Some(id) = emit {
            self.append_own_loss_entries(txn, coll, id, entered)?;
        }
        Ok(meta)
    }

    /// [`Self::with_parked_records`] without the minting: the state with what was parked folded in, and the records that
    /// entered it, for the caller to mint after the entry of the write that stores the state.
    pub(crate) fn fold_parked_records(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        key: &[u8],
        meta: Vec<u8>,
    ) -> Result<(Vec<u8>, ParkedEntered)> {
        if !crate::loss_pending::any(txn, coll.id.0, key)? {
            return Ok((meta, Vec::new()));
        }
        let mut state = field_write::load(Some(&meta))?;
        let options = self.field_writer(coll)?.options();
        let floor = Self::floor_of(txn, coll)?;
        let mut refused = crate::loss_pending::Refusals::default();
        txn.note_mutation();
        let entered = crate::loss_pending::fold_into(
            txn,
            coll.id.0,
            key,
            &mut state,
            &options,
            floor.map(crate::ended_marks::Floor::cut),
            self.clock_bound_now_ms(),
            &mut refused,
        )?;
        self.count_loss_refusals(&refused);
        Ok((state.encode_compact(), entered))
    }

    /// V6M2: a member appends an entry of its own, and only one, for each loss record that **enters its state**,
    /// by whatever route (a join, a received loss entry, the fold of what was parked), so the member that delivers
    /// to a subscription has the record in its own oplog whichever member detected it. Minted under the writer in
    /// the transaction that stores the row (a crash cannot leave a record without its entry), in this member's
    /// origin space, above everything it has seen. **Behind the emission window:** a record whose loser is older
    /// than `R` by this member's clock is in the state and gets no entry (a loss more than the retention time after
    /// the losing write is never reported, and the state's horizon, which is a function of the state and not of the
    /// clock, does not enforce that for a quiet document). A record enters a state once, so the entry is
    /// appended once per record.
    pub(crate) fn append_own_loss_entries(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        records: Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>,
    ) -> Result<Vec<OplogEntry>> {
        self.append_own_loss_entries_with(txn, coll, id, records, |entry| append_oplog(txn, entry))
    }

    /// [`Self::append_own_loss_entries`] over the tables of a run.
    fn append_own_loss_entries_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        id: &DocId,
        records: Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>,
    ) -> Result<Vec<OplogEntry>> {
        self.append_own_loss_entries_with(tables.txn(), coll, id, records, |entry| {
            crate::engine::append_row(tables, entry, Position::Raise, true).map(|_| ())
        })
    }

    fn append_own_loss_entries_with(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        records: Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>,
        mut append: impl FnMut(&OplogEntry) -> Result<()>,
    ) -> Result<Vec<OplogEntry>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let retention = self.field_writer(coll)?.options().retention;
        let now_ms = self.clock_bound_now_ms();
        let mut entries = Vec::new();
        for (record, value) in records {
            if !within_the_emission_window(record.stamp.hlc, retention, now_ms) {
                continue;
            }
            txn.note_loss_minted(record.kind);
            let entry = OplogEntry {
                stamp: self.next_stamp(),
                kind: OpKind::LossRecord,
                collection: coll.id,
                doc_id: Some(id.clone()),
                body: Some(kimmy_core::merge_state::MergeState::encode_loss_record(
                    &record, &value,
                )),
                meta: None,
            };
            append(&entry)?;
            entries.push(entry);
        }
        Ok(entries)
    }

    /// A loss-record entry that reaches this member: **kept in the oplog, then applied to the state of its document
    /// if that has a life or a delete, and parked if it has not** (see [`crate::loss_pending`]). What the
    /// member's servable vector covers for an origin its oplog holds, and the entry's stamp is in the
    /// appender's origin space, so the entry is appended exactly as a field entry that moved no document is
    /// (always keep: unless it is already there or at or below what retention collected) and witnessed. The
    /// record goes through [`kimmy_core::merge_state::MergeState::receive_loss`] into the stored state of a document that has a life or a
    /// delete (the floor first), and no document, index, count or event is touched; for a missing or bare row it
    /// is parked. A snapshot never carries one (`Position::Hold` is refused). Refused by name, nothing written, when
    /// the body is not a record or the entry's stamp is past the clock bound (until due, as any entry of a
    /// `field` collection is); ignored when its collection is not a `field` collection.
    fn relay_loss_record(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        position: Position,
    ) -> Result<RemoteApplied> {
        if coll.merge_policy != MergePolicy::Field {
            warn!(
                collection = %coll.id.0,
                "a loss record for a collection that is not a field collection is ignored"
            );
            let kept = crate::engine::keep_unapplied(tables, entry, position)?;
            self.witness(&entry.stamp);
            return Ok(RemoteApplied::not_applied(kept));
        }
        if position == Position::Hold {
            return Err(StorageError::Corrupt(
                "a snapshot page carries a loss record, which is history and never state".into(),
            ));
        }
        self.refuse_if_past_the_bound(&entry.stamp, None)?;
        let body = entry
            .body
            .as_deref()
            .ok_or_else(|| StorageError::Corrupt("a loss record carries no body".into()))?;
        let (record, value) = kimmy_core::merge_state::MergeState::decode_loss_record(body)
            .map_err(|e| StorageError::Corrupt(format!("the body of a loss record: {e:?}")))?;
        let kept = self.field_entry_kept(tables, entry, position, false)?;
        let txn = tables.txn();
        let id = entry
            .doc_id
            .as_ref()
            .ok_or_else(|| StorageError::Corrupt("a loss record names no document".into()))?;
        let key = doc_key(id)?;
        let options = self.field_writer(coll)?.options();
        let now_ms = self.clock_bound_now_ms();
        // Applied to the state of a row that has a life or a delete; parked for any other (no row, or one of
        // records alone), so that no row is ever built from records.
        let held = match tables.docs()?.get((coll.id.0, key.as_slice()))? {
            Some(raw) => Some(codec::decode_doc_record_with_meta(raw.value())?),
            None => None,
        };
        let state = match held.as_ref().and_then(|record| record.meta.as_deref()) {
            Some(meta) => Some(field_write::load(Some(meta))?).filter(|state| !state.is_bare()),
            None => None,
        };
        let (Some(held), Some(mut state)) = (held, state) else {
            crate::loss_pending::park(
                txn,
                coll.id.0,
                &key,
                &codec::oplog_key(&entry.stamp),
                body,
                options.retention,
                now_ms,
            )?;
            tables.note_loss_parked();
            return Ok(kept);
        };
        let floor = tables.floor_of(coll)?;
        let mut refused = crate::loss_pending::Refusals::default();
        let (outcome, evicted) = state.receive_loss_floored(
            record.clone(),
            value.clone(),
            floor.map(crate::ended_marks::Floor::cut),
            &options,
        );
        refused.note_receive(outcome, evicted);
        self.count_loss_refusals(&refused);
        if outcome != kimmy_core::merge_state::LossReceive::Added {
            return Ok(kept);
        }
        self.append_own_loss_entries_over(tables, coll, id, vec![(record, value)])?;
        let mut stored = if held.deleted {
            // The tombstone keeps the body it had: the `_id` and nothing else.
            let mut tombstone = DocRecord::tombstone(held.stamp);
            tombstone.body = held.body.clone();
            tombstone
        } else {
            DocRecord::live(held.stamp, held.body.clone())
        };
        stored.meta = Some(state.encode_compact());
        crate::live_count::put_record(
            txn,
            tables.docs()?,
            coll.id.0,
            &key,
            &codec::encode_doc_record(&stored),
        )?;
        Ok(match kept {
            RemoteApplied::Written { released } | RemoteApplied::Superseded { released } => {
                RemoteApplied::Written { released }
            }
            applied => applied,
        })
    }

    /// A loss-record entry for a collection that is GONE here, stamped above its floor, whose name's row says `field`:
    /// no collection is made (a record alone is no fact that makes one, and a row is never built from records), the entry is
    /// appended, so this member serves it onward, and its record is PARKED by collection id and document key with the row's `R`
    /// (`retention_ms`), exactly as `relay_loss_record` parks one for a document that has no row. The write that makes the collection again
    /// finds it there, in either order.
    pub(crate) fn park_a_loss_record_of_a_gone_collection(
        &self,
        txn: &WriteTxn<'_>,
        entry: &OplogEntry,
        position: Position,
        retention_ms: u64,
    ) -> Result<RemoteApplied> {
        if position == Position::Hold {
            return Err(StorageError::Corrupt(
                "a snapshot page carries a loss record, which is history and never state".into(),
            ));
        }
        let body = entry
            .body
            .as_deref()
            .ok_or_else(|| StorageError::Corrupt("a loss record carries no body".into()))?;
        kimmy_core::merge_state::MergeState::decode_loss_record(body)
            .map_err(|e| StorageError::Corrupt(format!("the body of a loss record: {e:?}")))?;
        let id = entry
            .doc_id
            .as_ref()
            .ok_or_else(|| StorageError::Corrupt("a loss record names no document".into()))?;
        let key = doc_key(id)?;
        let appended = ReplicatedTables::within(txn, |tables| {
            self.field_entry_kept(tables, entry, position, false)
        })?;
        let parked_at = self.clock_bound_now_ms();
        crate::loss_pending::park(
            txn,
            entry.collection.0,
            &key,
            &codec::oplog_key(&entry.stamp),
            body,
            retention_ms,
            parked_at,
        )?;
        Ok(appended)
    }

    /// U1: refuse, by name and until due, an entry or state of a `field` collection whose clock is
    /// more than `max_clock_skew_secs` ahead of this member's physical clock. Nothing has been written
    /// when this returns the error, and the entry is not witnessed: it applies once it is due.
    /// U1 for a replicated document entry before the collection it is addressed to is consulted (ADR-272, decision 14, ruling (c)): the
    /// bound `refuse_replicated_stamp` applies once the collection is held, with the state a `field` entry carries (the collection's
    /// merge policy is not known here, and an entry of a `document` collection carries none), and a loss record by its stamp. Read by
    /// `apply_one` before the entry is judged history, whose answers return `Taken` and are witnessed into the batch's vector.
    pub(crate) fn refuse_entry_past_the_bound(
        &self,
        entry: &OplogEntry,
        fresh: Option<&FreshInsert>,
    ) -> Result<()> {
        if entry.kind.is_loss_record() {
            self.refuse_if_past_the_bound(&entry.stamp, None)
        } else {
            self.refuse_if_far_future(entry, fresh)
        }
    }

    /// `fresh` is what [`FreshInsert::of`] said of the entry, if it was asked: such a state has seen the entry's own write
    /// and no other, so it need not be read for that.
    fn refuse_if_far_future(&self, entry: &OplogEntry, fresh: Option<&FreshInsert>) -> Result<()> {
        let vv_max_wall_ms = match (fresh, entry.meta.as_deref()) {
            (Some(_), _) => Some(entry.stamp.hlc.wall_ms),
            (None, Some(meta)) => field_write::vv_max_wall_ms(meta)?,
            (None, None) => None,
        };
        self.refuse_if_past_the_bound(&entry.stamp, vv_max_wall_ms)
    }

    /// U1 for a replicated entry addressed to `coll`, whatever its kind and whatever the collection's merge policy: a
    /// `field` entry is bounded by the state it carries as well as by its stamp, every other entry (a `document` entry, a
    /// loss record, an entry with no document) by its stamp. Called before the entry is witnessed or anything is written.
    pub(crate) fn refuse_replicated_stamp(
        &self,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        fresh: Option<&FreshInsert>,
    ) -> Result<()> {
        if coll.merge_policy == MergePolicy::Field && !entry.kind.is_loss_record() {
            self.refuse_if_far_future(entry, fresh)
        } else {
            self.refuse_if_past_the_bound(&entry.stamp, None)
        }
    }

    pub(crate) fn refuse_if_past_the_bound(
        &self,
        stamp: &Stamp,
        vv_max_wall_ms: Option<u64>,
    ) -> Result<()> {
        match self.clock_bound().check(self.clock_bound_now_ms(), stamp, vv_max_wall_ms) {
            Some(stop) => Err(StorageError::ClockRefused(Box::new(stop))),
            None => Ok(()),
        }
    }

    /// Apply the delete a snapshot page carries for a document of a `field` collection: `entry` carries
    /// the state its tombstone keeps, which is joined into what is held under `key` as the state of a page
    /// document is, and no entry and no held mark is written (it is state, not history). It is bounded
    /// like any entry of a field collection (U1), before anything is written.
    ///
    /// `id` is the held document's own `_id` when a live document is held under `key` (the one case
    /// that needs it: the delete moves its indexes), and `None` where a tombstone or nothing is held,
    /// because a tombstone has no `_id` to give.
    pub(crate) fn apply_carried_field_delete(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        key: &[u8],
        id: Option<DocId>,
    ) -> Result<RemoteApplied> {
        self.refuse_if_far_future(entry, None)?;
        ReplicatedTables::within(txn, |tables| {
            self.apply_field_over(tables, coll, entry, None, key.to_vec(), id, Position::Hold)
        })
    }

    /// The floor a state taken into `coll` is held to: the later of the collection's incarnation floor and
    /// the drop tombstones this member holds for it, the collection's and its database's, read in the
    /// transaction that applies the state. The floor alone is set when a sweep of a late drop is done (or
    /// when the collection is created over a tombstone), so a state that arrives while the sweep is still
    /// under way would otherwise be taken in with the cells of the life the drop ended. A tombstone is
    /// not strict, as the floor is not: a tie goes to the drop (ADR-236).
    ///
    /// **Read from the derived answers, presence first** ([`crate::ended_marks::floor_for`]): for an id the register has put a mark
    /// under, the id is ended by the register and the old tombstone, which never converges by pages for such an id, is not read.
    pub(crate) fn floor_of(
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
    ) -> Result<Option<crate::ended_marks::Floor>> {
        crate::ended_marks::floor_for(txn, coll)
    }

    /// Apply an entry or a state of a `field` collection. Where this member made an expiry of the document and `entry` shows that
    /// others may lack a part of what woke again, it tells them in an entry of its own, after the one that brought it (ADR-335):
    /// the state as it holds it, taken here as it is taken there.
    #[allow(clippy::too_many_arguments)]
    fn apply_field_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        fresh: Option<FreshInsert>,
        key: Vec<u8>,
        id: Option<DocId>,
        position: Position,
    ) -> Result<RemoteApplied> {
        let mut to_tell = None;
        let doc_id = entry.doc_id.clone();
        let applied = self.join_field_over(
            tables,
            coll,
            entry,
            fresh,
            key.clone(),
            id,
            position,
            &mut to_tell,
        )?;
        let (Some(state), Some(id)) = (to_tell, doc_id) else { return Ok(applied) };
        let stamp = self.next_stamp();
        let own =
            field_write::told(self.field_writer(coll)?, state, stamp)?.map(|image| OplogEntry {
                stamp,
                kind: if image.alive { OpKind::Replace } else { OpKind::Delete },
                collection: coll.id,
                doc_id: Some(id.clone()),
                body: image.alive.then_some(image.body),
                meta: Some(image.meta),
            });
        let Some(own) = own else { return Ok(applied) };
        let at = Position::Raise;
        self.join_field_over(tables, coll, &own, None, key, Some(id), at, &mut None)?;
        Ok(match applied {
            // (a page that says so of all it brings is not committed)
            RemoteApplied::Superseded { released } => RemoteApplied::Written { released },
            applied => applied,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn join_field_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        fresh: Option<FreshInsert>,
        key: Vec<u8>,
        id: Option<DocId>,
        position: Position,
        to_tell: &mut Option<kimmy_core::merge_state::MergeState>,
    ) -> Result<RemoteApplied> {
        let txn = tables.txn();
        let id = match (fresh, id) {
            (Some(fresh), Some(id)) => {
                if self.is_new_here(tables, coll, entry, &key, position)? {
                    return self
                        .apply_new_document_over(tables, coll, entry, fresh, &key, id, position);
                }
                Some(id)
            }
            (_, id) => id,
        };
        let mut other = field_write::load(entry.meta.as_deref())?;
        // The floor of the life this collection stands in: a state is cumulative, so one stamped above
        // the floor can still carry the cells of the life before it, and those are history whatever
        // the stamp of the state says. The one place every field entry and state passes, whatever
        // brought it, so the pre-checks that judge it whole by its newest stamp stay as they are.
        // A state with nothing left is no state: it is superseded, counted once, as the entry the
        // whole-stamp check turns away is, and records no hole.
        // The state this member holds is held to it too, before the join: a life of the life before the
        // drop that is still held must not take part in the concurrent-first-insert rule against a life
        // with a write after the drop, or it would win it and the write would be lost.
        let floor = tables.floor_of(coll)?;
        if floor.is_some_and(|floor| other.drop_at_or_below(floor.cut())) && other.is_bare() {
            return self.field_entry_kept(tables, entry, position, false);
        }
        // What was parked for this document, for want of a row, is folded in by the write that gives it one
        // (and by every later write, which finds nothing parked): into the incoming state, so the join below
        // carries it and the row is written when it moves the state.
        if !other.is_bare() && tables.has_parked_losses(coll.id, &key)? {
            let options = self.field_writer(coll)?.options();
            let mut refused = crate::loss_pending::Refusals::default();
            crate::loss_pending::fold_into(
                txn,
                coll.id.0,
                &key,
                &mut other,
                &options,
                floor.map(crate::ended_marks::Floor::cut),
                self.clock_bound_now_ms(),
                &mut refused,
            )?;
            self.count_loss_refusals(&refused);
        }
        // A state applied as state has no entry behind it: what it holds of every writer is a hole in
        // what this member can serve, recorded in the transaction that applies it (a page that is rolled
        // back leaves none). Conservative: a peer behind it is sent to a snapshot even if this member
        // happens to hold some of those entries. Before the join and its early returns, because a state
        // that moves nothing here is still held.
        if position == Position::Hold {
            for (origin, hlc) in field_write::state_holes(&other.vv, self.origin()) {
                Self::record_state_held_at_in_txn(txn, origin, hlc)?;
            }
            // And per document: every write the state has seen is held only as that state, so a rewind of the
            // document must not take it for complete (`missing.rs`).
            crate::missing::raise_in_txn(
                txn,
                coll.id.0,
                &key,
                other.vv.iter().map(|(writer, hlc)| {
                    (kimmy_core::Origin::new(writer.node, writer.epoch), *hlc)
                }),
            )?;
        }
        let (joined, previous, kept_id, ends_a_life) = {
            let existing = match tables.docs()?.get((coll.id.0, key.as_slice()))? {
                Some(raw) => Some(codec::decode_doc_record_with_meta(raw.value())?),
                None => None,
            };
            let mut prior = match &existing {
                Some(record) => Some(field_write::load(record.meta.as_deref())?),
                None => None,
            };
            // What thinning the held state drops is written back even where the join moves nothing.
            let prior_thinned = match (prior.as_mut(), floor) {
                (Some(prior), Some(floor)) => prior.drop_at_or_below(floor.cut()),
                _ => false,
            };
            // AS-7: the lives the state held dead, those that stood, and its deletes, before the join, where the document
            // has vectors, to tell a life the join ends with no delete (an insert lost to a newer first insert) or with an
            // expiry. A life a delete ends is marked dead too, and the cleanup after the delete owes its set a marker: a join
            // that brings a delete is left to it.
            let before = coll.vector.is_some().then(|| match prior.as_ref() {
                Some(state) => (
                    state.dead.clone(),
                    state.alive_lives().collect::<Vec<_>>(),
                    state.full_deletes().copied().collect::<Vec<_>>(),
                ),
                None => Default::default(),
            });
            let writer = self.field_writer(coll)?;
            // (a state that a page or a repair brings too: the entries it covers never come here)
            if let Some(held) = &prior {
                let mut state_of = |at: &kimmy_core::merge_state::MStamp| {
                    let entry = tables.entry(&crate::vector_source::life_stamp(*at))?;
                    let Some(entry) = entry else { return Ok(None) };
                    let mut state = field_write::load(entry.meta.as_deref())?;
                    if let Some(floor) = floor {
                        state.drop_at_or_below(floor.cut());
                    }
                    Ok::<_, StorageError>(Some(state))
                };
                let options = writer.options();
                let gave;
                (other, gave) = other.with_what_was_left_out(held, &options, &mut state_of)?;
                *to_tell =
                    held.to_tell_after(&other, &gave, self.field_writer_id(), &options, state_of)?;
            }
            let stored = existing.as_ref().and_then(|record| record.meta.as_deref());
            let joined = field_write::join(writer, stored, prior, other)?;
            self.count_loss_refusals(&crate::loss_pending::Refusals::of_join(&joined.loss_counts));
            if !joined.changed && !prior_thinned && existing.is_some() {
                return self.field_entry_kept(tables, entry, position, false);
            }
            // The record carries the newest write merged in.
            let record_stamp = match &existing {
                Some(current) if !entry.stamp.wins_over(&current.stamp) => current.stamp,
                _ => entry.stamp,
            };
            let previous = match &existing {
                Some(record) => record.document()?,
                None => None,
            };
            // The `_id` of a tombstone: the entry's, or the one the row held (a live document's, a tombstone's).
            let kept_id =
                id.clone().or_else(|| existing.as_ref().and_then(|r| r.id_for_tombstone()));
            let mut record = if joined.alive {
                DocRecord::live(record_stamp, joined.body.clone())
            } else {
                match &kept_id {
                    Some(id) => DocRecord::field_tombstone(record_stamp, id),
                    None => DocRecord::tombstone(record_stamp),
                }
            };
            record.meta = Some(joined.meta.clone());
            crate::live_count::put_record(
                txn,
                tables.docs()?,
                coll.id.0,
                &key,
                &codec::encode_doc_record(&record),
            )?;
            let ends_a_life = match &before {
                Some((dead, stood, deletes)) if joined.changed => {
                    let after = field_write::load_to_delete(Some(&joined.meta))?;
                    let stands: Vec<_> = after.alive_lives().collect();
                    (after.dead.iter().any(|life| !dead.contains(life))
                        || after.has_expiry() && stood.iter().any(|life| !stands.contains(life)))
                        && after.full_deletes().all(|delete| deletes.contains(delete))
                }
                _ => false,
            };
            (joined, previous, kept_id, ends_a_life)
        };
        if ends_a_life && let Some(source) = &kept_id {
            tables.close()?;
            self.end_the_set_of_lives_ended_without_a_delete_in(txn, coll, source)?;
        }
        // A record the join put into the state, by a writer's entry, a snapshot page or a repair (and the fold above,
        // which went through the incoming state): an entry of this member's own for it. A snapshot document is state
        // and not history, but the member's own loss entry is its own, so it is appended whatever the position.
        // Minted AFTER the entry that brought it is appended (below), so a stream reads the change before the news of the loss and a
        // token resumed at the change replays the loss; a state applied as state has no entry to follow, so it is minted after the row.
        let to_mint = if joined.fresh.is_empty() {
            None
        } else {
            let named = kept_id.clone().ok_or_else(|| {
                StorageError::Corrupt(
                    "a loss record entered a state with no _id to name its document by".into(),
                )
            })?;
            Some((named, joined.fresh.clone()))
        };
        let next: Option<Document> =
            if joined.alive { Some(kimmy_core::document_of_body(&joined.body)?) } else { None };
        if previous == next {
            // Whether the entry takes a new place in this member's log here, asked before it can be appended.
            let new_arrival = position != Position::Hold
                && crate::engine::applied_entry_is_owed(tables, &entry.stamp)?;
            // The merged state moved and the document did not: the row is written (above), so the outcome
            // says so, and a page that commits only on a write commits it.
            let kept = self.field_entry_kept(tables, entry, position, true)?;
            Self::note_append_only_replicated_mutation(txn, coll, entry, position);
            if let Some((named, fresh)) = to_mint {
                self.append_own_loss_entries_over(tables, coll, &named, fresh)?;
            }
            // The row can carry a newer stamp over the same document, so its vector is of an earlier version. Where
            // nothing new in the log names the document, nothing wakes the embedding worker for it (a loss entry
            // describes no change to embed), and the store says so.
            if !new_arrival
                && next.is_some()
                && let Some(id) = &kept_id
            {
                tables.close()?;
                self.mark_if_left_without_a_vector_in_txn(txn, coll, id)?;
            }
            return Ok(kept);
        }
        let id = id.ok_or_else(|| {
            StorageError::Corrupt("a field document moved with no _id to name it by".into())
        })?;
        let moved = Moved { previous, next, key: &key, fresh: None, to_mint };
        self.field_document_moved(tables, coll, entry, id, moved, position)
    }

    /// Whether a fresh insert's entry finds nothing here that its state could meet: no record under the key, no loss
    /// parked for it, and a floor, if there is one, below the insert. The join of such a state into nothing is that state
    /// ([`Self::apply_new_document_over`]). A snapshot document is left to the join: it records holes besides.
    fn is_new_here(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        key: &[u8],
        position: Position,
    ) -> Result<bool> {
        #[cfg(test)]
        if joins_every_entry() {
            return Ok(false);
        }
        Ok(position != Position::Hold
            && tables.floor_of(coll)?.is_none_or(|floor| floor.cut() < entry.stamp.hlc)
            && !tables.has_parked_losses(coll.id, key)?
            && tables.docs()?.get((coll.id.0, key))?.is_none())
    }

    /// Apply a fresh insert's entry where [`Self::is_new_here`]: what the join would store is what came, the state as the
    /// hash it is stored by and the body as it is, so neither is built (ADR-312).
    #[allow(clippy::too_many_arguments)]
    fn apply_new_document_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        fresh: FreshInsert,
        key: &[u8],
        id: DocId,
        position: Position,
    ) -> Result<RemoteApplied> {
        #[cfg(test)]
        NEW_DOCUMENTS.with(|n| n.set(n.get() + 1));
        // Refused as the join refuses it, where the collection's definition is damaged.
        self.field_writer(coll)?;
        let txn = tables.txn();
        let FreshInsert { hash, document } = fresh;
        let body = entry.body.as_deref().unwrap_or_default();
        crate::live_count::put_record_with_view(
            txn,
            tables.docs()?,
            coll.id.0,
            key,
            &codec::encode_fresh_doc_record(&entry.stamp, body, &hash),
            &codec::RecordView {
                stamp: entry.stamp,
                live: true,
                state: Some(hash),
                origins: vec![(entry.stamp.origin(), entry.stamp.hlc)],
            },
        )?;
        let moved =
            Moved { previous: None, next: Some(document), key, fresh: Some(hash), to_mint: None };
        self.field_document_moved(tables, coll, entry, id, moved, position)
    }

    /// The rest of a `field` entry's apply once the record is written and the document has changed: the indexes, the log,
    /// the loss entries and what is told of it.
    fn field_document_moved(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        id: DocId,
        moved: Moved<'_>,
        position: Position,
    ) -> Result<RemoteApplied> {
        let txn = tables.txn();
        let Moved { previous, next, key, fresh, to_mint } = moved;
        let (violations, filings) =
            tables.maintain_indexes(self, coll, previous.as_ref(), next.as_ref(), key)?;
        // An entry the log already holds keeps its place, which a reader may have passed. A snapshot document is state,
        // not history: no entry, no held mark.
        //
        // **A new entry that gives back a write this member's witnessed vector had covered** (a repair by replay): the
        // vector as it stood BEFORE the append raises it. A stream is handed the new entry and told by it, and a
        // token this member issued covers the write, so a receiver that keeps a token skips the entry wherever it
        // arrives: only a webhook is told, by the mark's `webhook` time.
        let (new_arrival, replayed, released) = if position == Position::Hold {
            (false, false, false)
        } else {
            let covered = txn.witnessed_before_of(entry.stamp.origin())? >= entry.stamp.hlc;
            let appended = match &fresh {
                Some(hash) => {
                    crate::engine::append_row_of(tables, entry, Some(hash), position, true)?
                }
                None => crate::engine::append_row(tables, entry, position, true)?,
            };
            (appended.new_arrival, appended.new_arrival && covered, appended.released)
        };
        self.witness(&entry.stamp);
        if let Some((named, fresh)) = to_mint {
            self.append_own_loss_entries_over(tables, coll, &named, fresh)?;
        }
        let unkeyed = self.append_unkeyed_over(tables, unkeyed_details(coll.id, &id, &filings))?;
        // **What a read returns changed, and no new arrival names the document** (a page's state, a carried delete, an
        // entry this member held delivered again): no stream is handed it, so the collection's mark is raised at the
        // commit (plan 1.2).
        if !new_arrival {
            txn.note_state_applied(&coll.db, &coll.name);
        } else if replayed {
            txn.note_for_webhooks(&coll.db, &coll.name);
        }
        // As above: a document this write moved, with nothing new in the log to wake the embedding worker for it.
        if !new_arrival && next.is_some() {
            tables.close()?;
            self.mark_if_left_without_a_vector_in_txn(txn, coll, &id)?;
        }
        Self::note_append_only_replicated_mutation(txn, coll, entry, position);
        if kimmy_core::vector_meta::is_shadow(&coll.name) {
            txn.note_vector_generation(coll.id);
        }
        Ok(RemoteApplied::Applied { id, violations, unkeyed, released })
    }

    /// An entry of a `field` collection that moved no document: appended when it is owed (always
    /// keep), its held mark released when it arrives in position, witnessed, and not published.
    ///
    /// `row_written` says the stored state was written into `txn` all the same (the merged state moved and the
    /// document did not). The answer is [`RemoteApplied::Written`] whenever anything was written into `txn`
    /// (that row, an appended entry, a released mark): a caller that commits only when something was written
    /// must commit it. [`RemoteApplied::Superseded`] is left for an entry that wrote nothing.
    fn field_entry_kept(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        entry: &OplogEntry,
        position: Position,
        row_written: bool,
    ) -> Result<RemoteApplied> {
        let (released, appended) = if position == Position::Hold {
            (false, false)
        } else if crate::engine::applied_entry_is_owed(tables, &entry.stamp)? {
            (crate::engine::append_row(tables, entry, position, true)?.released, true)
        } else {
            (crate::engine::release_as_it_arrives(tables, &entry.stamp, position)?, false)
        };
        self.witness(&entry.stamp);
        let wrote = row_written || appended || released;
        Ok(if wrote {
            RemoteApplied::Written { released }
        } else {
            RemoteApplied::Superseded { released }
        })
    }

    /// The part of a replicated write that must follow its commit: count and
    /// record its unique violations, return what to publish, in order —
    /// the entry, then one `UniqueViolation` entry per constraint it broke —
    /// and, for a write into a shadow collection, move the vector generation.
    ///
    /// After the commit and not before, because recording a violation mints a
    /// local entry in its own transaction (see [`Self::log_unique_violation`]
    /// for why it is separate), and redb has one writer. The caller publishes
    /// the result, which keeps the rule that nothing reaches a subscriber
    /// before it is durable.
    ///
    /// The generation bump lives here for the same reason. A chunk that
    /// arrives by replication is a vector write exactly as `put_vectors` is,
    /// and the index cache reads the generation to notice one; on a member
    /// that does not own the collection's embedding every chunk arrives this
    /// way, so without the bump a graph built there was served as fresh
    /// indefinitely. It follows the commit as `put_vectors` bumps after its
    /// own writes commit: a bump inside the transaction opens a window in
    /// which a build reads the new generation from the counter but the data
    /// from a read transaction that predates the commit, and that graph
    /// would then be served as fresh at a generation it does not describe.
    /// Only an applied entry reaches here, so a superseded re-delivery does
    /// not bump; a replicated tombstone (body `None`) does, since removing a
    /// chunk changes the answer as much as adding one — the same rule as
    /// `delete_vectors`. The bump is a counter, not a write: it mints no stamp
    /// and nothing under ADR-148 applies to it.
    pub(crate) fn report_remote_write(
        &self,
        holder: WriterHolder,
        coll: &CollectionMeta,
        entry: &OplogEntry,
        id: &DocId,
        violations: &[index::UniqueViolation],
        unkeyed: &[OplogEntry],
    ) -> Result<Vec<OplogEntry>> {
        // Note: `vector_generation` for shadow collections was already bumped
        // inside `WriteTxn::commit()` immediately after redb committed (before
        // releasing `writer_gate`).
        let mut published = Vec::with_capacity(1 + violations.len());
        published.push(entry.clone());
        for violation in violations {
            self.count_unique_violation();
            warn!(
                index = %violation.index,
                holders = violation.holders.len(),
                collection = %coll.name,
                "a merged write broke a unique constraint"
            );
            published.push(self.log_unique_violation(holder, coll, id, violation)?);
        }
        published.extend(unkeyed.iter().cloned());
        Ok(published)
    }

    /// The part of a replicated unique index's build that must follow its
    /// commit: count and record each key the existing documents already
    /// shared, and publish the `UniqueViolation` entries minted for them.
    ///
    /// The backfill equivalent of [`Self::report_remote_write`], and the
    /// entries it mints are read by the same route: `live_unique_violations`
    /// groups a record by index and id set and re-checks its members against
    /// the documents as they are now, so a record here names every holder of
    /// the key, exactly as a merged write's does. What that route keeps as
    /// recorded is `merged`, the document whose arrival revealed the
    /// collision. A backfill has no arrival; the holder the scan met last is
    /// named, because it is the one whose presence turned a key with one
    /// holder into a collision — the same role the merged write plays.
    ///
    /// The count and the log are per key, as for a merged write, so a build
    /// over three documents sharing one value is one violation, not three.
    ///
    /// The shape is `commit_run`'s in `sync.rs`, for the hole it documents:
    /// the index is already committed when this runs, so a re-delivery of the
    /// create meets the same-definition short-circuit and never reaches the
    /// backfill again. A failure recording violation *k* that returned at
    /// once would discard the entries already minted for 1..k-1 unpublished
    /// and never record k+1..n — collisions lost for good, since nothing
    /// will find them a second time. So every violation is reported
    /// regardless, everything that was minted is published, and the first
    /// error is returned afterwards. The failure is not injectable from a
    /// test — recording fails only when the store itself does — which is
    /// why this says so rather than proving it.
    pub(crate) fn report_index_backfill_violations(
        &self,
        coll: &CollectionMeta,
        violations: &[index::UniqueViolation],
    ) -> Result<()> {
        let mut published = Vec::with_capacity(violations.len());
        let mut failed = None;
        for violation in violations {
            let Some(last) = violation.holders.last() else { continue };
            let revealed_by = match self.document_at_key(coll, last) {
                Ok(Some(id)) => id,
                Ok(None) => continue,
                Err(e) => {
                    failed.get_or_insert(e);
                    continue;
                }
            };
            self.count_unique_violation();
            warn!(
                index = %violation.index,
                holders = violation.holders.len(),
                collection = %coll.name,
                "a replicated unique index was built over documents that already share a key"
            );
            match self.log_unique_violation(WriterHolder::IndexBuild, coll, &revealed_by, violation)
            {
                Ok(entry) => published.push(entry),
                Err(e) => {
                    failed.get_or_insert(e);
                }
            }
        }
        self.publish(published);
        match failed {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

/// The `unkeyedDocument` details for one applied document: one per index it
/// was moved into the unkeyed run of.
pub(crate) fn unkeyed_details(
    collection: CollectionId,
    id: &DocId,
    filings: &[index::UnkeyedFiling],
) -> Vec<(CollectionId, kimmy_core::UnkeyedDocumentDetail)> {
    filings
        .iter()
        .map(|filing| {
            let detail = kimmy_core::UnkeyedDocumentDetail {
                index: filing.index.clone(),
                id: id.clone(),
                reason: filing.cause.as_str().to_string(),
            };
            (collection, detail)
        })
        .collect()
}

/// What a `field` entry did to its document, for [`Engine::field_document_moved`].
struct Moved<'k> {
    previous: Option<Document>,
    next: Option<Document>,
    key: &'k [u8],
    /// The hash of the entry's merge state where it is known to be a fresh insert's.
    fresh: Option<[u8; 16]>,
    /// The document's `_id` and the loss records the join put into its state.
    to_mint: Option<(
        DocId,
        Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>,
    )>,
}

#[cfg(test)]
thread_local! {
    static JOINS_EVERY_ENTRY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static NEW_DOCUMENTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// How many entries this thread has applied without a join.
#[cfg(test)]
pub(crate) fn applied_without_a_join() -> usize {
    NEW_DOCUMENTS.with(std::cell::Cell::get)
}

/// Whether this thread applies every `field` entry by the join, a new document's too: the reference its shortcut is
/// held to.
#[cfg(test)]
fn joins_every_entry() -> bool {
    JOINS_EVERY_ENTRY.with(std::cell::Cell::get)
}

/// Run `body` with [`joins_every_entry`].
#[cfg(test)]
pub(crate) fn joining_every_entry<T>(body: impl FnOnce() -> T) -> T {
    struct Back(bool);
    impl Drop for Back {
        fn drop(&mut self) {
            JOINS_EVERY_ENTRY.with(|on| on.set(self.0));
        }
    }
    let _back = Back(JOINS_EVERY_ENTRY.with(|on| on.replace(true)));
    body()
}

/// What [`Engine::apply_remote_in_txn`] decided, and what it left for after
/// the commit.
#[derive(Debug)]
pub(crate) enum RemoteApplied {
    /// The entry won its conflict and was written into the transaction.
    Applied {
        /// The document it wrote — carried here so the post-commit report
        /// does not have to re-derive from the entry what the write already
        /// knew.
        id: DocId,
        /// Unique constraints the merged write broke. Neither counted nor
        /// recorded yet: [`Engine::report_remote_write`] does both once the
        /// write is durable.
        violations: Vec<index::UniqueViolation>,
        /// The `unkeyedDocument` entries the write appended, one per index it
        /// moved the document into the unkeyed run of. Durable with the write;
        /// [`Engine::report_remote_write`] publishes them once it commits.
        unkeyed: Vec<OplogEntry>,
        /// Whether its append met the entry already in the oplog and released
        /// a held mark there (ADR-169), for the caller to count on commit.
        released: bool,
    },
    /// The entry lost, or named no document, and the log did not take it: it
    /// held it already, or it is not one the log keeps. The transaction is
    /// exactly as it was, save for a held mark released on arrival in a window
    /// (ADR-169), which `released` reports for the caller to count on commit.
    Superseded { released: bool },
    /// No document moved, and **something was written into the transaction all the same**: the log took an entry
    /// that was not applied, marked so ([`crate::engine::keep_unapplied`]); or, for a `field` entry, the
    /// state stored for its document moved (a version vector component, a dead life, a counter slot, a loss
    /// record), or the entry was appended because it is owed (always keep), or a held mark was released.
    /// Nothing is to be published and there is no `Pending`. A caller that commits only when something was
    /// written must commit it, or the write is rolled back with the transaction. `released` is as for
    /// [`Self::Superseded`].
    Written { released: bool },
    /// A row of a vector collection was refused and **named** in the removal record of this transaction (O6): the
    /// transaction must commit, or the name is rolled back with it. It is not progress: no document moved and no state
    /// moved, and a repair that only refuses rows has made none.
    Refused { released: bool },
}

impl RemoteApplied {
    /// An answer of "superseded" for an arrival that nevertheless wrote into the transaction.
    fn written_all_the_same(self) -> Self {
        match self {
            Self::Superseded { released } => Self::Written { released },
            other => other,
        }
    }

    /// What became of an entry taken and not applied.
    fn not_applied(kept: crate::engine::Kept) -> Self {
        if kept.appended {
            Self::Written { released: kept.released }
        } else {
            Self::Superseded { released: kept.released }
        }
    }
}

/// A group's identity for deduplication: its ids, order-free.
fn id_set(ids: &[DocId]) -> Vec<DocId> {
    let mut key = ids.to_vec();
    key.sort();
    key
}

impl Engine {
    /// Unique violations still standing on a collection (ADR-087).
    ///
    /// Every `UniqueViolation` entry in the retained oplog for this
    /// collection, re-evaluated against the documents **as they are now**:
    /// a named document that is gone, or whose current keys under the index
    /// meet none of the others', has resolved its part of the collision and
    /// is left out of the group; a group with fewer than two members left is
    /// not reported; an index that no longer exists (or is no longer unique)
    /// has no constraint left to break. Deduplicated by index and id set —
    /// once on the recorded set, because a collision is recorded once per
    /// node that merged it and a resend must not read as two, and again on
    /// the surviving set, because two records can shrink to the same group.
    /// Costs one pass over the retained oplog and one read plus one key
    /// computation per named document, which retention bounds; a route, not
    /// a hot path.
    pub fn live_unique_violations(
        &self,
        coll: &CollectionMeta,
        index: Option<&str>,
        scope: WalkScope,
    ) -> Result<Vec<kimmy_core::UniqueViolationDetail>> {
        // A record is reported only while the index it names exists and is
        // unique (`standing_members`), so with no such index — none on the
        // collection, or not the one asked about — nothing can be standing, and
        // the pass would read the whole oplog to say so.
        let asked = |name: &str| index.is_none_or(|wanted| wanted == name);
        if !coll.indexes.iter().any(|i| i.unique && asked(&i.name)) {
            return Ok(Vec::new());
        }
        // Ready, the answer comes from the table (ADR-200): this collection's
        // own violation records, and not one pass over the whole oplog through
        // redb's page cache. Not ready (a backfill still running, or the table
        // never built), the oplog walk below, which is also what the table's
        // tests compare it against.
        if self.violations_table_ready() && !crate::violations_table::test_forces_oplog() {
            self.violations().note_call(true);
            return self.live_unique_violations_from_table(coll, index, scope);
        }
        self.violations().note_call(false);
        self.live_unique_violations_from_oplog(coll, index, scope)
    }

    /// Re-evaluate each recorded collision against the documents as they are
    /// now, keeping the ones still standing: the part of the route that does not
    /// depend on where the records were found.
    fn standing_from(
        &self,
        coll: &CollectionMeta,
        index: Option<&str>,
        details: Vec<kimmy_core::UniqueViolationDetail>,
        seen: &mut std::collections::BTreeSet<(String, Vec<DocId>)>,
        reported: &mut std::collections::BTreeSet<(String, Vec<DocId>)>,
        out: &mut Vec<kimmy_core::UniqueViolationDetail>,
    ) -> Result<()> {
        let asked = |name: &str| index.is_none_or(|wanted| wanted == name);
        // Outside any read transaction: re-evaluating a record reads the
        // documents it names, each in a transaction of its own.
        for detail in details {
            if detail.ids.is_empty() || !asked(&detail.index) {
                continue;
            }
            if !seen.insert((detail.index.clone(), id_set(&detail.ids))) {
                continue;
            }
            if let Some(standing) = self.standing_members(coll, &detail)?
                && reported.insert((standing.index.clone(), id_set(&standing.ids)))
            {
                out.push(standing);
            }
        }
        Ok(())
    }

    /// [`Self::live_unique_violations`] from the violations table: one range
    /// over `(collection, stamp)` keys, a point read of each entry's value, its
    /// header checked (kind and collection) before anything is decoded, and a
    /// row whose entry is gone or is not this collection's violation skipped.
    fn live_unique_violations_from_table(
        &self,
        coll: &CollectionMeta,
        index: Option<&str>,
        scope: WalkScope,
    ) -> Result<Vec<kimmy_core::UniqueViolationDetail>> {
        use std::ops::Bound;
        // Violation records per read transaction: they are rare, so a page is
        // short, and the transaction never sits on a long range.
        const PAGE: usize = 1_024;
        let mut out = Vec::new();
        let mut seen: std::collections::BTreeSet<(String, Vec<DocId>)> = Default::default();
        let mut reported: std::collections::BTreeSet<(String, Vec<DocId>)> = Default::default();
        let first = crate::violations_table::row_key(coll.id, &[0u8; codec::STAMP_LEN]);
        let last_possible = crate::violations_table::row_key(coll.id, &[0xFFu8; codec::STAMP_LEN]);
        let mut after: Option<Vec<u8>> = None;
        loop {
            let mut details = Vec::new();
            let mut rows = 0usize;
            let mut last = None;
            {
                let txn = self.db().begin_read()?;
                let oplog = open_walk_table(&txn, tables::OPLOG, self.walk(scope))?;
                let table = open_walk_table(&txn, tables::UNIQUE_VIOLATIONS, self.walk(scope))?;
                let lower = match &after {
                    Some(after) => Bound::Excluded(after.as_slice()),
                    None => Bound::Included(first.as_slice()),
                };
                let range = (lower, Bound::Included(last_possible.as_slice()));
                for row in table.range(range)? {
                    let (row_key, _) = row?;
                    rows += 1;
                    last = Some(row_key.value().to_vec());
                    let Some(stamp) = crate::violations_table::stamp_of(row_key.value()) else {
                        continue;
                    };
                    // Collected since, by a build that does not remove the
                    // row: the entry is gone and there is nothing to report.
                    let Some(value) = oplog.get(stamp)? else {
                        if rows >= PAGE {
                            break;
                        }
                        continue;
                    };
                    // The header first: a row whose entry is not this
                    // collection's violation is skipped, never decoded.
                    let named = matches!(
                        codec::decode_oplog_kind_and_collection(value.value()),
                        Ok((OpKind::UniqueViolation, id)) if id == coll.id
                    );
                    if named {
                        let entry = codec::decode_oplog_entry(stamp, value.value())?;
                        if let Some(body) = &entry.body {
                            details.push(bson::deserialize_from_slice(body)?);
                        }
                    }
                    if rows >= PAGE {
                        break;
                    }
                }
            }
            self.standing_from(coll, index, details, &mut seen, &mut reported, &mut out)?;
            match last {
                Some(last) if rows >= PAGE => after = Some(last),
                _ => break,
            }
        }
        Ok(out)
    }

    /// [`Self::live_unique_violations`] by the oplog walk: every retained
    /// `UniqueViolation` entry for this collection, found by reading the whole
    /// oplog's headers a page at a time. The fallback while the table is not
    /// ready, and the reference the table is tested against.
    pub(crate) fn live_unique_violations_from_oplog(
        &self,
        coll: &CollectionMeta,
        index: Option<&str>,
        scope: WalkScope,
    ) -> Result<Vec<kimmy_core::UniqueViolationDetail>> {
        // Rows examined per read transaction. Only the entries this pass wants
        // are decoded, so a page costs its matches, not its rows.
        const PAGE: usize = 16_384;
        let mut out = Vec::new();
        let mut seen: std::collections::BTreeSet<(String, Vec<DocId>)> = Default::default();
        let mut reported: std::collections::BTreeSet<(String, Vec<DocId>)> = Default::default();
        let mut from = kimmy_core::Hlc::ZERO;
        let mut last_seen: Option<Stamp> = None;
        loop {
            let mut details = Vec::new();
            let mut examined = 0usize;
            let mut last = None;
            {
                let txn = self.db().begin_read()?;
                let oplog = open_walk_table(&txn, tables::OPLOG, self.walk(scope))?;
                let lower = codec::oplog_key_lower_bound(from);
                for row in oplog.range(lower.as_slice()..)? {
                    let (key, value) = row?;
                    let stamp = codec::decode_oplog_key(key.value())?;
                    examined += 1;
                    last = Some(stamp);
                    // The range is inclusive at `from`, so the first rows of a
                    // page can repeat the previous page's tail.
                    if last_seen.is_none_or(|s| stamp > s) {
                        // The kind and collection sit in the entry's fixed
                        // header: every other collection's writes, and every
                        // document write of this one, are judged on it without
                        // decoding the body, which is what the pass reads
                        // almost all of the time.
                        let (kind, collection) =
                            codec::decode_oplog_kind_and_collection(value.value())?;
                        if kind == OpKind::UniqueViolation && collection == coll.id {
                            let entry = codec::decode_oplog_entry(key.value(), value.value())?;
                            if let Some(body) = &entry.body {
                                let detail: kimmy_core::UniqueViolationDetail =
                                    bson::deserialize_from_slice(body)?;
                                details.push(detail);
                            }
                        }
                    }
                    if examined >= PAGE {
                        break;
                    }
                }
            }
            self.standing_from(coll, index, details, &mut seen, &mut reported, &mut out)?;
            let Some(last) = last else { break };
            if examined < PAGE {
                break;
            }
            from = last.hlc;
            last_seen = Some(last);
        }
        Ok(out)
    }

    /// The members of a recorded collision that still collide.
    ///
    /// The record names the documents that shared a key when the merge
    /// happened; this asks whether they still do. Each named document that
    /// still exists has its keys recomputed under the index as it is defined
    /// now — the same function the write path uses, over a document this
    /// pass had to read anyway to know it exists — and a member stays only if
    /// some other member holds one of its keys. Deleting a member and
    /// rewriting its value are one case here: a document with no key in
    /// common with the rest has left the group. `merged` is kept as recorded,
    /// because it names the arrival that revealed the collision, which no
    /// later write changes.
    ///
    /// `None` when fewer than two members remain, or when the index the record
    /// names is gone or no longer unique.
    fn standing_members(
        &self,
        coll: &CollectionMeta,
        detail: &kimmy_core::UniqueViolationDetail,
    ) -> Result<Option<kimmy_core::UniqueViolationDetail>> {
        let Some(index) = coll.indexes.iter().find(|i| i.unique && i.name == detail.index) else {
            return Ok(None);
        };
        let mut keyed: Vec<(&DocId, Vec<Vec<u8>>)> = Vec::with_capacity(detail.ids.len());
        for id in &detail.ids {
            if let Some(doc) = self.get(coll, id)? {
                // A document the index cannot key holds no key, so it can
                // share none: it has left the group, whatever it shared before.
                // One its partial filter does not select is `Keyed` with no
                // keys, a decimal at a filtered path included (ADR-238).
                let keys = match index::document_keys(index, &doc)? {
                    index::DocumentKeys::Keyed { keys, .. } => keys,
                    index::DocumentKeys::Unkeyed { .. } => Vec::new(),
                };
                keyed.push((id, keys));
            }
        }
        let ids: Vec<DocId> = keyed
            .iter()
            .enumerate()
            .filter(|(i, (_, keys))| {
                keyed
                    .iter()
                    .enumerate()
                    .any(|(j, (_, theirs))| j != *i && keys.iter().any(|key| theirs.contains(key)))
            })
            .map(|(_, (id, _))| (*id).clone())
            .collect();
        if ids.len() < 2 {
            return Ok(None);
        }
        Ok(Some(kimmy_core::UniqueViolationDetail::new(
            detail.index.clone(),
            detail.merged.clone(),
            ids,
        )))
    }

    /// Append the oplog entry that carries a violation to change streams.
    ///
    /// Locally stamped, because this is *this node's* observation rather than a
    /// replicated fact — every node detects the same collision independently
    /// when it merges, so a shared stamp would be wrong and shipping the entry
    /// to peers would double-report.
    ///
    /// A separate transaction from the merge itself, deliberately. The merge
    /// must not fail because reporting failed: a converged write with an
    /// unreported violation is bad, but a *rejected* replicated write is worse,
    /// because the nodes then never agree. It is attributed to whatever
    /// revealed the collision, not to a holder of its own: the report is part
    /// of that work's cost, and a label nobody could act on would be one more
    /// row on the page (ADR-159).
    fn log_unique_violation(
        &self,
        holder: WriterHolder,
        coll: &CollectionMeta,
        merged: &DocId,
        violation: &index::UniqueViolation,
    ) -> Result<OplogEntry> {
        let mut ids = Vec::with_capacity(violation.holders.len());
        for key in &violation.holders {
            // The holder list is encoded document keys, which do not decode
            // back to ids; read each document to recover its `_id`.
            match self.document_at_key(coll, key)? {
                Some(id) => ids.push(id),
                None => continue,
            }
        }

        let detail =
            kimmy_core::UniqueViolationDetail::new(violation.index.clone(), merged.clone(), ids);

        let txn = self.begin_write(holder)?;
        let entry = OplogEntry {
            // Under the writer, as every stamp is (ADR-148).
            stamp: self.next_stamp(),
            kind: OpKind::UniqueViolation,
            collection: coll.id,
            doc_id: None,
            body: Some(bson::serialize_to_vec(&detail)?),
            meta: None,
        };
        append_oplog(&txn, &entry)?;
        txn.commit()?;
        Ok(entry)
    }

    /// Append, into the caller's transaction, the oplog entries that carry
    /// documents filed unkeyed to change streams, and return them for the
    /// caller to publish once it commits.
    ///
    /// Local like a violation's entry: this member's own observation,
    /// stamped under the writer, never shipped to a peer. Unlike a
    /// violation's it goes in the transaction that filed the document, which
    /// is the only place the transition into the unkeyed run is known, so a
    /// crash cannot leave a document filed and never reported, and a
    /// run of replicated writes does not pay a commit for it. Nothing is
    /// counted here: the filing was counted when it was made.
    pub(crate) fn append_unkeyed(
        &self,
        txn: &WriteTxn<'_>,
        details: Vec<(CollectionId, kimmy_core::UnkeyedDocumentDetail)>,
    ) -> Result<Vec<OplogEntry>> {
        ReplicatedTables::within(txn, |tables| self.append_unkeyed_over(tables, details))
    }

    /// [`Self::append_unkeyed`] over the tables of a run.
    fn append_unkeyed_over(
        &self,
        tables: &mut ReplicatedTables<'_, '_>,
        details: Vec<(CollectionId, kimmy_core::UnkeyedDocumentDetail)>,
    ) -> Result<Vec<OplogEntry>> {
        let mut entries = Vec::with_capacity(details.len());
        for (collection, detail) in details {
            let entry = OplogEntry {
                stamp: self.next_stamp(),
                kind: OpKind::UnkeyedDocument,
                collection,
                doc_id: None,
                body: Some(bson::serialize_to_vec(&detail)?),
                meta: None,
            };
            crate::engine::append_row(tables, &entry, Position::Raise, true)?;
            entries.push(entry);
        }
        Ok(entries)
    }

    /// The `_id` of the document stored under an encoded key.
    fn document_at_key(&self, coll: &CollectionMeta, key: &[u8]) -> Result<Option<DocId>> {
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((coll.id.0, key))? else {
            return Ok(None);
        };
        let record = codec::decode_doc_record(raw.value())?;
        match record.document()? {
            Some(doc) => Ok(Some(extract_id(&doc)?)),
            None => Ok(None),
        }
    }
}

/// The `_id` value a replace stores for the document keyed `id`.
///
/// The key encoding ranks every integer type equal, so any integer type finds
/// the document; what differs is the type the caller sees. The rule, in order:
/// the stored `_id` when it is that same id, so a replace never re-types an
/// existing document; else the body's own `_id` when it is that same id, as an
/// insert keeps it; else, for an integer id, the narrowest type that holds it
/// (an int32 when it fits), the type a JSON insert of the same number stores.
/// Other id types have one representation.
fn replace_id_value<'a>(id: &DocId, stored: Option<&'a Bson>, body: Option<&'a Bson>) -> Bson {
    let same = |value: Option<&'a Bson>| {
        value.filter(|v| DocId::try_from_bson(v).is_ok_and(|other| &other == id))
    };
    if let Some(value) = same(stored).or_else(|| same(body)) {
        return value.clone();
    }
    match id {
        DocId::Int64(i) => match i32::try_from(*i) {
            Ok(narrow) => Bson::Int32(narrow),
            Err(_) => Bson::Int64(*i),
        },
        other => other.to_bson(),
    }
}

/// The document as it will be stored: `_id` first, carrying `id`, and every
/// other field in the order it arrived.
///
/// BSON keeps field order, and since ADR-120 so does everything between the
/// client and this table, so where `_id` lands is visible. MongoDB stores it
/// first whatever the client wrote, and both write paths here do the same.
/// Before this shared helper the insert path put a generated `_id` first but
/// left a client-supplied one where it was, and `replace_if` appended `_id`
/// to a body that lacked it — so a `PUT` of `{"zeta": 1, "alpha": 2}` read
/// back with `_id` last while the same body inserted read back with it first.
/// A body whose `_id` is already first is patched in place rather than
/// rebuilt; `Document::insert` on a present key keeps its position.
pub(crate) fn with_id_first(mut doc: Document, id: Bson) -> Document {
    if doc.keys().next().is_some_and(|key| key == ID_FIELD) {
        doc.insert(ID_FIELD, id);
        return doc;
    }
    let mut out = Document::new();
    out.insert(ID_FIELD, id);
    out.extend(doc.into_iter().filter(|(key, _)| key != ID_FIELD));
    out
}

/// The storage key for a document id.
pub(crate) fn doc_key(id: &DocId) -> Result<Vec<u8>> {
    Ok(keyenc::encode(&id.to_bson())?)
}

/// Pull the `_id` out of a stored document.
pub(crate) fn extract_id(doc: &Document) -> Result<DocId> {
    match doc.get(ID_FIELD) {
        Some(value) => Ok(DocId::try_from_bson(value)?),
        None => Err(StorageError::Corrupt("stored document has no _id".into())),
    }
}

/// Reconstruct the stamp a stored record carries, for tests and repair.
pub(crate) fn record_stamp(
    engine: &Engine,
    coll: &CollectionMeta,
    id: &DocId,
) -> Result<Option<Stamp>> {
    let key = doc_key(id)?;
    let txn = engine.db().begin_read()?;
    let docs = txn.open_table(tables::DOCS)?;
    match docs.get((coll.id.0, key.as_slice()))? {
        Some(raw) => Ok(Some(codec::decode_doc_record(raw.value())?.stamp)),
        None => Ok(None),
    }
}

/// The hash of the merged state a record carries without its loss records (`MergeState::loss_free_hash_of` of
/// its meta). `None` for a record with no meta, and for the tombstone of an expiry in a `document` collection, whose meta is
/// no state. Every etag and every conditional check hashes this, so a loss record that arrives moves neither.
pub(crate) fn state_hash_of(record: Option<&DocRecord>) -> Option<kimmy_core::StateHash> {
    let record = record.filter(|record| record.place().expired_version().is_none())?;
    let meta = record.meta.as_deref()?;
    kimmy_core::merge_state::MergeState::loss_free_hash_of(meta).ok()
}

/// The version identity an oplog entry's write produced: the stamp, and for a `field` entry the
/// hash of the merged state it carries.
pub(crate) fn version_of_entry(entry: &OplogEntry) -> kimmy_core::DocVersion {
    let meta = entry.meta.as_deref().filter(|_| entry.place().expired_version().is_none());
    match meta.map(kimmy_core::merge_state::MergeState::loss_free_hash_of) {
        Some(Ok(hash)) => kimmy_core::DocVersion::Etag(entry.stamp, hash),
        _ => kimmy_core::DocVersion::Stamp(entry.stamp),
    }
}

/// The loss records that entered a state, with their values.
pub(crate) type ParkedEntered =
    Vec<(kimmy_core::merge_state::LossKey, kimmy_core::merge_state::LossValue)>;

/// Whether a record whose loser was stamped at `loser` is inside the emission window at `now_ms`: `R` after the
/// loser's own wall time, by the member's clock.
pub(crate) fn within_the_emission_window(
    loser: kimmy_core::Hlc,
    retention_ms: u64,
    now_ms: u64,
) -> bool {
    loser.wall_ms.saturating_add(retention_ms) >= now_ms
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::Epoch;
    use kimmy_core::{Hlc, NodeId};

    use super::*;

    fn engine() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        (engine, coll, dir)
    }

    /// The cost of a write is the number of times it reaches the disk, and
    /// redb's single writer makes each of those a queue position for everybody
    /// else. M11 task 1 found the daemon spending two commits on an insert
    /// where the engine spent one — invisible to every latency measurement,
    /// because the second commit was somebody else's and only showed up as the
    /// *next* write waiting. These pin the engine's half of that.
    #[test]
    fn one_insert_is_one_commit() {
        let (engine, coll, _dir) = engine();

        let before = engine.commits();
        engine.insert(&coll, doc! {"n": 1}).unwrap();
        assert_eq!(engine.commits() - before, 1, "an insert must reach the disk exactly once");
    }

    #[test]
    fn a_batch_is_one_commit_however_many_documents_it_holds() {
        let (engine, coll, _dir) = engine();

        let before = engine.commits();
        let batch: Vec<_> = (0..100).map(|n| doc! {"n": n}).collect();
        engine.insert_many(&coll, batch).unwrap();
        assert_eq!(
            engine.commits() - before,
            1,
            "batching exists so that 100 documents cost one fsync, not 100"
        );
    }

    /// ADR-149's promise, in the shape of the ADR-119 test: a scope is one
    /// commit and one fsync however many writes it holds, and what it wrote
    /// reaches the change feed only after that commit, in the order written.
    /// A loop of replaces and deletes over the public single-call methods is
    /// one commit *each*, which is the defect this exists to end.
    #[test]
    fn a_scoped_write_is_one_commit_however_many_writes_it_holds() {
        let (engine, coll, _dir) = engine();
        // Two to replace over, two to delete; the other three are upserts.
        for n in 0..4 {
            engine.insert(&coll, doc! { "_id": n, "v": "before" }).unwrap();
        }
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let fsyncs = engine.fsyncs();
        let written: Vec<(DocId, OpKind)> = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                let mut written = Vec::new();
                for n in 0..2 {
                    let id = DocId::Int64(n);
                    let outcome = scope.replace(&coll, &id, doc! { "v": "after" }, false)?;
                    assert!(outcome.matched && outcome.modified && !outcome.upserted);
                    written.push((id, OpKind::Replace));
                }
                for n in 10..13 {
                    let id = DocId::Int64(n);
                    let outcome = scope.replace(&coll, &id, doc! { "v": "after" }, true)?;
                    assert!(!outcome.matched && outcome.upserted);
                    written.push((id, OpKind::Insert));
                }
                for n in 2..4 {
                    let id = DocId::Int64(n);
                    assert!(scope.delete(&coll, &id)?);
                    written.push((id, OpKind::Delete));
                }
                // Nothing has reached the disk or the feed while the scope
                // is open: a write inside it is not a commit of its own.
                assert_eq!(
                    engine.commits(),
                    commits,
                    "a write inside a scope committed on its own"
                );
                assert!(
                    rx.try_recv().is_err(),
                    "an entry was published before the scope committed"
                );
                Ok(written)
            })
            .unwrap();

        assert_eq!(
            engine.commits() - commits,
            1,
            "a scope exists so that seven writes cost one commit, not seven"
        );
        assert_eq!(engine.fsyncs() - fsyncs, 1, "and one fsync");

        let mut published = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            published.push((entry.doc_id.clone().unwrap(), entry.kind));
        }
        assert_eq!(published, written, "every entry, once, in the order written");

        for n in [0, 1, 10, 11, 12] {
            let found = engine.get(&coll, &DocId::Int64(n)).unwrap().expect("written");
            assert_eq!(found.get_str("v").unwrap(), "after");
        }
        for n in [2, 3] {
            assert!(engine.get(&coll, &DocId::Int64(n)).unwrap().is_none(), "{n} was deleted");
        }
    }

    /// The other half of one commit is none: a scope whose closure fails
    /// leaves no document, no entry and no event behind, however far it got.
    #[test]
    fn a_scoped_write_that_fails_leaves_nothing_behind() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1, "v": "before" }).unwrap();
        engine.insert(&coll, doc! { "_id": 2, "v": "before" }).unwrap();
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let tail = engine.read_arrival_from(0, 100).unwrap().len();
        let err = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                scope.replace(&coll, &DocId::Int64(1), doc! { "v": "after" }, false)?;
                scope.delete(&coll, &DocId::Int64(2))?;
                scope.replace(&coll, &DocId::Int64(3), doc! { "v": "after" }, true)?;
                Err::<(), _>(StorageError::Transaction("the caller changed its mind".into()))
            })
            .unwrap_err();
        assert!(
            matches!(err, StorageError::Transaction(_)),
            "the caller's error comes back: {err}"
        );

        assert_eq!(engine.commits(), commits, "a failed scope must not reach the disk");
        assert!(rx.try_recv().is_err(), "a failed scope must not publish");
        assert_eq!(
            engine.read_arrival_from(0, 100).unwrap().len(),
            tail,
            "the oplog must not move"
        );
        for n in [1, 2] {
            let found = engine.get(&coll, &DocId::Int64(n)).unwrap().expect("still here");
            assert_eq!(found.get_str("v").unwrap(), "before");
        }
        assert!(engine.get(&coll, &DocId::Int64(3)).unwrap().is_none(), "the upsert rolled back");
    }

    /// A scope that wrote nothing is not a commit — the rule `insert_many`
    /// states for an empty batch — and a write that matched nothing is a
    /// write that wrote nothing.
    #[test]
    fn an_empty_scope_does_not_commit() {
        let (engine, coll, _dir) = engine();
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let outcome = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                let outcome = scope.replace(&coll, &DocId::Int64(7), doc! { "v": 1 }, false)?;
                assert!(!scope.delete(&coll, &DocId::Int64(8))?, "nothing to delete");
                Ok(outcome)
            })
            .unwrap();
        assert!(!outcome.matched && outcome.stamp.is_none(), "an unmatched replace wrote nothing");

        assert_eq!(engine.commits(), commits, "an empty scope must not cost an fsync");
        assert!(rx.try_recv().is_err(), "an empty scope has nothing to publish");
        assert!(engine.get(&coll, &DocId::Int64(7)).unwrap().is_none());
    }

    /// The closure decides what its scope returns, and the closure is
    /// outside this crate. A write that fails part way — the document
    /// written, the unique probe refused before the index and the oplog
    /// entry — must not reach the disk because the closure shrugged and
    /// returned `Ok`: two live documents under one unique key, one of them
    /// unlogged and so never replicated, is a state that never existed.
    #[test]
    fn a_swallowed_error_inside_a_scope_commits_nothing() {
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": "a", "email": "same@x" }).unwrap();
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        // The closure shrugs at both answers and reports success; what each
        // write answered is checked afterwards, so that the assertion that
        // matters — nothing committed — is the one a missing poison fails.
        let mut answers = Vec::new();
        let err = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                let b = scope.replace(
                    &coll,
                    &DocId::String("b".into()),
                    doc! { "email": "same@x" },
                    true,
                );
                let c = scope.replace(
                    &coll,
                    &DocId::String("c".into()),
                    doc! { "email": "other@x" },
                    true,
                );
                answers.push(b);
                answers.push(c);
                Ok(())
            })
            .unwrap_err();
        assert!(matches!(err, StorageError::Transaction(_)), "the scope cannot commit: {err}");
        assert!(err.to_string().contains("unique"), "and says why: {err}");
        assert!(
            matches!(answers[0], Err(StorageError::Core(CoreError::UniqueViolation { .. }))),
            "the violation reached the closure: {:?}",
            answers[0]
        );
        assert!(
            matches!(answers[1], Err(StorageError::Transaction(_))),
            "a poisoned scope refuses every later write: {:?}",
            answers[1]
        );

        assert_eq!(engine.commits(), commits, "a poisoned scope must not reach the disk");
        assert!(rx.try_recv().is_err(), "a poisoned scope must not publish");
        assert!(engine.get(&coll, &DocId::String("b".into())).unwrap().is_none(), "b never landed");
        assert!(engine.get(&coll, &DocId::String("c".into())).unwrap().is_none(), "nor c");
        assert!(engine.get(&coll, &DocId::String("a".into())).unwrap().is_some(), "a is untouched");
    }

    #[test]
    fn a_refused_write_does_not_commit() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": "same", "n": 1}).unwrap();

        let before = engine.commits();
        engine.insert(&coll, doc! {"_id": "same", "n": 2}).unwrap_err();
        assert_eq!(
            engine.commits() - before,
            0,
            "an aborted transaction never reached the disk and must not be counted as if it had"
        );
    }

    #[test]
    fn insert_and_get_round_trip() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "name": "ada", "age": 36 }).unwrap();

        let found = engine.get(&coll, &id).unwrap().expect("document should exist");
        assert_eq!(found.get_str("name").unwrap(), "ada");
        assert_eq!(found.get_i32("age").unwrap(), 36);
    }

    #[test]
    fn insert_generates_an_id_and_stores_it_in_the_document() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "x": 1 }).unwrap();

        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert!(found.contains_key(ID_FIELD), "the stored document must carry its _id");
        assert_eq!(DocId::try_from_bson(found.get(ID_FIELD).unwrap()).unwrap(), id);
    }

    #[test]
    fn insert_honours_a_supplied_id() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": "custom", "x": 1 }).unwrap();
        assert_eq!(id, DocId::String("custom".into()));
        assert!(engine.get(&coll, &id).unwrap().is_some());
    }

    #[test]
    fn duplicate_ids_are_rejected() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1, "v": "first" }).unwrap();
        assert!(matches!(
            engine.insert(&coll, doc! { "_id": 1, "v": "second" }),
            Err(StorageError::Core(CoreError::DuplicateKey(_)))
        ));
        // The original must be untouched by the failed insert.
        let found = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(found.get_str("v").unwrap(), "first");
    }

    #[test]
    fn a_bulk_failure_names_the_document_when_it_can() {
        // The position is the only thing a caller can act on when nothing was
        // written, so it has to survive into the message rather than living
        // only in a field somebody might not read.
        let (engine, coll, _dir) = engine();
        let err = engine
            .insert_many(&coll, vec![doc! { "_id": 1 }, doc! { "_id": 1 }])
            .expect_err("a duplicate must fail the batch");

        let shown = err.to_string();
        assert!(shown.contains("index 1"), "the position must be in the message: {shown}");
        assert!(shown.contains("duplicate"), "and so must the cause: {shown}");
        assert!(std::error::Error::source(&err).is_some(), "the cause stays reachable");

        // A failure of the transaction rather than of a document has no
        // position, and must not invent one.
        let plain =
            BulkInsertError { index: None, source: CoreError::DuplicateKey("x".into()).into() };
        assert!(!plain.to_string().contains("index"), "{}", plain);
    }

    #[test]
    fn insert_many_stores_every_document_and_returns_their_ids() {
        let (engine, coll, _dir) = engine();
        let ids = engine
            .insert_many(
                &coll,
                vec![doc! { "_id": 1, "v": "a" }, doc! { "_id": 2, "v": "b" }, doc! { "v": "c" }],
            )
            .unwrap();

        assert_eq!(ids.len(), 3, "one id per submitted document, in order");
        for (id, expected) in ids.iter().zip(["a", "b", "c"]) {
            let found = engine.get(&coll, id).unwrap().expect("document should exist");
            assert_eq!(found.get_str("v").unwrap(), expected);
        }
        // The third had no `_id`, so one was generated and stored.
        assert!(engine.get(&coll, &ids[2]).unwrap().unwrap().contains_key(ID_FIELD));
    }

    #[test]
    fn insert_many_of_nothing_writes_nothing_and_does_not_move_the_clock() {
        let (engine, coll, _dir) = engine();
        let before = engine.version_vector().unwrap();

        assert!(engine.insert_many(&coll, vec![]).unwrap().is_empty());

        // An empty batch that opened a transaction would append an oplog entry
        // for a write that never happened.
        assert_eq!(engine.version_vector().unwrap(), before);
    }

    #[test]
    fn insert_many_appends_one_oplog_entry_per_document_with_increasing_stamps() {
        let (engine, coll, _dir) = engine();
        engine
            .insert_many(&coll, vec![doc! { "_id": 1 }, doc! { "_id": 2 }, doc! { "_id": 3 }])
            .unwrap();

        let entries =
            engine.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries;
        let inserts: Vec<_> = entries.iter().filter(|e| e.kind == OpKind::Insert).collect();
        assert_eq!(inserts.len(), 3, "the batch is three documents and three log entries");
        for pair in inserts.windows(2) {
            assert!(
                pair[0].stamp.hlc < pair[1].stamp.hlc,
                "each document in a batch takes its own stamp, in submission order"
            );
        }
    }

    #[test]
    fn insert_many_rejects_the_whole_batch_when_a_document_collides_with_a_stored_id() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 2, "v": "original" }).unwrap();
        let before = engine.version_vector().unwrap();

        let err = engine
            .insert_many(
                &coll,
                vec![doc! { "_id": 1 }, doc! { "_id": 2, "v": "collides" }, doc! { "_id": 3 }],
            )
            .expect_err("a duplicate _id must fail the batch");

        assert_eq!(err.index, Some(1), "the caller is told which document to fix");
        assert!(matches!(err.source, StorageError::Core(CoreError::DuplicateKey(_))));

        // All-or-nothing: neither the document before the failure nor the one
        // after it may survive, and the stored document is untouched.
        assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_none());
        assert!(engine.get(&coll, &DocId::Int64(3)).unwrap().is_none());
        assert_eq!(
            engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap().get_str("v").unwrap(),
            "original"
        );
        assert_eq!(
            engine.version_vector().unwrap(),
            before,
            "an aborted batch leaves no oplog entry, so the version vector must not move"
        );
    }

    #[test]
    fn insert_many_rejects_a_batch_whose_documents_collide_with_each_other() {
        // The collision is *within* the transaction, against a write that has
        // not committed. It is caught because a redb read sees its own txn's
        // writes — the property the batch path depends on.
        let (engine, coll, _dir) = engine();

        let err = engine
            .insert_many(
                &coll,
                vec![doc! { "_id": 7, "v": "first" }, doc! { "_id": 7, "v": "second" }],
            )
            .expect_err("two documents with one _id must fail the batch");

        assert_eq!(err.index, Some(1), "the second occurrence is the offending one");
        assert!(matches!(err.source, StorageError::Core(CoreError::DuplicateKey(_))));
        assert!(engine.get(&coll, &DocId::Int64(7)).unwrap().is_none(), "nothing landed");
    }

    #[test]
    fn insert_many_rejects_a_batch_that_breaks_a_unique_index_within_itself() {
        // Same intra-transaction property, one layer up: the unique probe in
        // index maintenance must see the entry written moments earlier in this
        // very transaction.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        let err = engine
            .insert_many(
                &coll,
                vec![
                    doc! { "_id": "a", "email": "same@x" },
                    doc! { "_id": "b", "email": "same@x" },
                ],
            )
            .expect_err("a unique collision inside the batch must fail it");

        assert_eq!(err.index, Some(1));
        assert!(matches!(err.source, StorageError::Core(CoreError::UniqueViolation { .. })));
        assert!(engine.get(&coll, &DocId::String("a".into())).unwrap().is_none());
        assert_eq!(engine.unique_violations(), 0, "a rejected local write is not a violation");
    }

    #[test]
    fn an_id_of_the_wrong_type_is_rejected() {
        let (engine, coll, _dir) = engine();
        assert!(engine.insert(&coll, doc! { "_id": { "nested": 1 }, "x": 1 }).is_err());
    }

    #[test]
    fn delete_leaves_the_document_invisible() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "x": 1 }).unwrap();

        assert!(engine.delete(&coll, &id).unwrap());
        assert!(engine.get(&coll, &id).unwrap().is_none());
        assert_eq!(engine.count(&coll, crate::WalkScope::Request).unwrap(), 0);
        // Deleting again reports nothing was there.
        assert!(!engine.delete(&coll, &id).unwrap());
    }

    #[test]
    fn delete_leaves_a_tombstone_rather_than_removing_the_key() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1 }).unwrap();
        engine.delete(&coll, &id).unwrap();

        // The record must still be on disk: without it, a concurrent insert
        // replicated from a peer would look brand new and undo the delete.
        let stamp = record_stamp(&engine, &coll, &id).unwrap();
        assert!(stamp.is_some(), "the tombstone must persist");
    }

    #[test]
    fn a_deleted_id_can_be_reinserted() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "v": "first" }).unwrap();
        engine.delete(&coll, &id).unwrap();

        engine.insert(&coll, doc! { "_id": 1, "v": "second" }).unwrap();
        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert_eq!(found.get_str("v").unwrap(), "second");
    }

    #[test]
    fn replace_overwrites_and_reports_a_match() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "a": 1, "b": 2 }).unwrap();

        let outcome = engine.replace(&coll, &id, doc! { "a": 9 }, false).unwrap();
        assert_eq!((outcome.matched, outcome.modified, outcome.upserted), (true, true, false));
        assert!(outcome.stamp.is_some(), "a write reports the stamp it produced");

        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert_eq!(found.get_i32("a").unwrap(), 9);
        assert!(!found.contains_key("b"), "replace is not a merge");
    }

    #[test]
    fn replace_without_upsert_does_not_create() {
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(404);
        let outcome = engine.replace(&coll, &id, doc! { "a": 1 }, false).unwrap();
        assert_eq!(
            outcome,
            WriteOutcome {
                matched: false,
                modified: false,
                upserted: false,
                stamp: None,
                version: None
            }
        );
        assert!(engine.get(&coll, &id).unwrap().is_none());
    }

    #[test]
    fn replace_with_upsert_creates() {
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(7);
        let outcome = engine.replace(&coll, &id, doc! { "a": 1 }, true).unwrap();
        assert!(outcome.upserted && !outcome.matched);

        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert_eq!(DocId::try_from_bson(found.get(ID_FIELD).unwrap()).unwrap(), id);
    }

    /// `_id` is stored first on every write path, so a replace and an insert
    /// of the same body read back the same. Before ADR-120 made field order
    /// visible, `replace_if` appended `_id` to a body that lacked it.
    #[test]
    fn every_write_path_stores_id_first() {
        let (engine, coll, _dir) = engine();
        let keys = |doc: &Document| doc.keys().cloned().collect::<Vec<_>>();

        let id = engine.insert(&coll, doc! { "zeta": 1, "alpha": 2 }).unwrap();
        assert_eq!(keys(&engine.get(&coll, &id).unwrap().unwrap()), ["_id", "zeta", "alpha"]);

        // A client-supplied `_id` moves to the front, as MongoDB moves it, and
        // its value is stored as written rather than through `DocId`.
        let id = engine.insert(&coll, doc! { "zeta": 1, "_id": 7_i32, "alpha": 2 }).unwrap();
        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert_eq!(keys(&found), ["_id", "zeta", "alpha"]);
        assert_eq!(found.get(ID_FIELD), Some(&Bson::Int32(7)));

        engine.replace(&coll, &id, doc! { "zeta": 3, "alpha": 4 }, false).unwrap();
        assert_eq!(keys(&engine.get(&coll, &id).unwrap().unwrap()), ["_id", "zeta", "alpha"]);

        let id = DocId::Int64(8);
        engine.replace(&coll, &id, doc! { "zeta": 1, "alpha": 2 }, true).unwrap();
        assert_eq!(keys(&engine.get(&coll, &id).unwrap().unwrap()), ["_id", "zeta", "alpha"]);
    }

    #[test]
    fn replace_cannot_move_a_document_to_a_different_id() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "v": "a" }).unwrap();

        // A hostile or careless client sends a different _id in the body.
        engine.replace(&coll, &id, doc! { "_id": 999, "v": "b" }, false).unwrap();

        let found = engine.get(&coll, &id).unwrap().unwrap();
        assert_eq!(DocId::try_from_bson(found.get(ID_FIELD).unwrap()).unwrap(), id);
        assert!(engine.get(&coll, &DocId::Int64(999)).unwrap().is_none());
    }

    #[test]
    fn scanning_yields_live_documents_in_id_order() {
        let (engine, coll, _dir) = engine();
        for i in [3, 1, 2] {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }
        engine.delete(&coll, &DocId::Int64(2)).unwrap();

        let mut seen = Vec::new();
        engine
            .for_each_doc(&coll, crate::WalkScope::Request, |id, _| {
                seen.push(id);
                Ok(true)
            })
            .unwrap();

        assert_eq!(seen, vec![DocId::Int64(1), DocId::Int64(3)]);
    }

    #[test]
    fn scanning_can_stop_early() {
        let (engine, coll, _dir) = engine();
        for i in 0..10 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }

        let mut seen = 0;
        engine
            .for_each_doc(&coll, crate::WalkScope::Request, |_, _| {
                seen += 1;
                Ok(seen < 3)
            })
            .unwrap();
        assert_eq!(seen, 3);
    }

    #[test]
    fn documents_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let id = {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "docs").unwrap();
            engine.insert(&coll, doc! { "v": "durable" }).unwrap()
        };

        let engine = Engine::open(&path).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        assert_eq!(engine.get(&coll, &id).unwrap().unwrap().get_str("v").unwrap(), "durable");
    }

    #[test]
    fn writes_publish_events_only_after_they_commit() {
        let (engine, coll, _dir) = engine();
        let mut rx = engine.subscribe();

        let id = engine.insert(&coll, doc! { "x": 1 }).unwrap();
        let event = rx.try_recv().expect("insert should publish");
        assert_eq!(event.kind, OpKind::Insert);
        assert_eq!(event.doc_id.as_ref(), Some(&id));

        engine.delete(&coll, &id).unwrap();
        assert_eq!(rx.try_recv().unwrap().kind, OpKind::Delete);

        // A rejected duplicate must publish nothing.
        engine.insert(&coll, doc! { "_id": 5 }).unwrap();
        rx.try_recv().unwrap();
        let _ = engine.insert(&coll, doc! { "_id": 5 });
        assert!(rx.try_recv().is_err(), "a failed write must not publish an event");
    }

    #[test]
    fn a_batch_publishes_one_event_per_document_and_an_aborted_one_publishes_none() {
        let (engine, coll, _dir) = engine();
        let mut rx = engine.subscribe();

        let ids = engine.insert_many(&coll, vec![doc! { "_id": 1 }, doc! { "_id": 2 }]).unwrap();
        for id in &ids {
            let event = rx.try_recv().expect("each document in a batch reaches subscribers");
            assert_eq!(event.kind, OpKind::Insert);
            assert_eq!(event.doc_id.as_ref(), Some(id));
        }
        assert!(rx.try_recv().is_err(), "and no more than one event per document");

        // A batch that never commits must be invisible to a subscriber, or a
        // stream would report a change that was rolled back.
        let _ = engine.insert_many(&coll, vec![doc! { "_id": 3 }, doc! { "_id": 1 }]);
        assert!(rx.try_recv().is_err(), "an aborted batch must publish nothing at all");
    }

    // -----------------------------------------------------------------------
    // Replication
    // -----------------------------------------------------------------------

    fn remote_entry(
        coll: &CollectionMeta,
        id: &DocId,
        ms: u64,
        node: u8,
        body: Option<Document>,
    ) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(Hlc::new(ms, 0), NodeId::from_bytes([node; 16]), Epoch::ZERO),
            kind: if body.is_some() { OpKind::Replace } else { OpKind::Delete },
            collection: coll.id,
            doc_id: Some(id.clone()),
            body: body.map(|d| bson::serialize_to_vec(&d).unwrap()),
            meta: None,
        }
    }

    #[test]
    fn a_newer_remote_write_wins() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "v": "local" }).unwrap();

        let local_stamp = record_stamp(&engine, &coll, &id).unwrap().unwrap();
        let entry = remote_entry(
            &coll,
            &id,
            local_stamp.hlc.wall_ms + 1000,
            9,
            Some(doc! { "_id": 1, "v": "remote" }),
        );

        assert!(engine.apply_remote(&coll, &entry).unwrap());
        assert_eq!(engine.get(&coll, &id).unwrap().unwrap().get_str("v").unwrap(), "remote");
    }

    #[test]
    fn an_older_remote_write_loses_and_changes_nothing() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "v": "local" }).unwrap();

        let entry = remote_entry(&coll, &id, 1, 9, Some(doc! { "_id": 1, "v": "stale" }));
        assert!(!engine.apply_remote(&coll, &entry).unwrap());
        assert_eq!(engine.get(&coll, &id).unwrap().unwrap().get_str("v").unwrap(), "local");
    }

    #[test]
    fn applying_the_same_remote_entry_twice_is_idempotent() {
        let (engine, coll, _dir) = engine();
        let mut rx = engine.subscribe();
        let id = DocId::Int64(1);
        let entry = remote_entry(&coll, &id, 5_000, 9, Some(doc! { "_id": 1, "v": "once" }));

        assert!(engine.apply_remote(&coll, &entry).unwrap());
        rx.try_recv().expect("the first application should publish");

        // Replay must not flip the document or re-report as applied: peers
        // resend overlapping ranges routinely.
        assert!(!engine.apply_remote(&coll, &entry).unwrap());
        assert_eq!(engine.get(&coll, &id).unwrap().unwrap().get_str("v").unwrap(), "once");

        // The consequence that actually reaches users: a redelivered entry
        // must not surface as a second change-stream event.
        assert!(rx.try_recv().is_err(), "a replayed entry must not publish a duplicate event");
    }

    #[test]
    fn a_remote_delete_tombstones_a_local_document() {
        let (engine, coll, _dir) = engine();
        let id = engine.insert(&coll, doc! { "_id": 1, "v": "local" }).unwrap();
        let local = record_stamp(&engine, &coll, &id).unwrap().unwrap();

        let entry = remote_entry(&coll, &id, local.hlc.wall_ms + 1000, 9, None);
        assert!(engine.apply_remote(&coll, &entry).unwrap());
        assert!(engine.get(&coll, &id).unwrap().is_none());
    }

    #[test]
    fn applying_a_remote_write_advances_the_local_clock() {
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(1);
        // Ahead of this member's clock, and inside the bound: a stamp past it is refused and never witnessed.
        let far_future = crate::physical_now_ms() + 120_000;
        let entry = remote_entry(&coll, &id, far_future, 9, Some(doc! { "_id": 1 }));
        engine.apply_remote(&coll, &entry).unwrap();

        // A subsequent local write must be ordered after what we accepted, or
        // it would lose to the write it logically follows.
        assert!(engine.next_stamp().hlc > entry.stamp.hlc);
    }

    #[test]
    fn concurrent_writes_converge_regardless_of_arrival_order() {
        // The same two conflicting writes applied in opposite orders on two
        // replicas must produce the same document.
        let dir_a = tempfile::tempdir().unwrap();
        let dir_b = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir_a.path().join("a.redb")).unwrap();
        let b = Engine::open(&dir_b.path().join("b.redb")).unwrap();
        let coll_a = a.create_collection("app", "docs").unwrap();
        let coll_b = b.create_collection("app", "docs").unwrap();

        let id = DocId::Int64(1);
        // Same HLC, different nodes: the node id decides the winner.
        let from_1 = remote_entry(&coll_a, &id, 1_000, 1, Some(doc! { "_id": 1, "v": "one" }));
        let from_2 = remote_entry(&coll_a, &id, 1_000, 2, Some(doc! { "_id": 1, "v": "two" }));

        a.apply_remote(&coll_a, &from_1).unwrap();
        a.apply_remote(&coll_a, &from_2).unwrap();
        b.apply_remote(&coll_b, &from_2).unwrap();
        b.apply_remote(&coll_b, &from_1).unwrap();

        let doc_a = a.get(&coll_a, &id).unwrap().unwrap();
        let doc_b = b.get(&coll_b, &id).unwrap().unwrap();
        assert_eq!(doc_a, doc_b, "replicas must converge");
        assert_eq!(doc_a.get_str("v").unwrap(), "two");
    }
    // -----------------------------------------------------------------------
    // Replicated writes and secondary indexes
    // -----------------------------------------------------------------------

    fn field(path: &str) -> crate::meta::IndexField {
        crate::meta::IndexField { path: path.into(), descending: false }
    }

    /// An engine with an empty collection named `db`.`c`.
    fn indexed_engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("db", "c").unwrap();
        (engine, dir)
    }

    fn remote_insert(coll: &CollectionMeta, id: &str, doc: Document, wall_ms: u64) -> OplogEntry {
        OplogEntry {
            stamp: Stamp::new(
                kimmy_core::Hlc::new(wall_ms, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: OpKind::Insert,
            collection: coll.id,
            doc_id: Some(DocId::String(id.into())),
            body: Some(bson::serialize_to_vec(&doc).unwrap()),
            meta: None,
        }
    }

    /// ADR-208's consequence for a standing replicated unique violation
    /// (ADR-020): a local write that leaves the local holder as it is runs
    /// no index maintenance, so it is not refused for the violation it did
    /// not cause, and answers `modified: 0` on both update paths. A write
    /// that runs maintenance anyway — an unchanged document handed to the
    /// index code — meets the other holder and is refused.
    #[test]
    fn a_no_op_on_a_document_in_a_replicated_violation_writes_and_refuses_nothing() {
        struct SetEmail;
        impl crate::ModifySpec for SetEmail {
            fn matches(&self, d: &Document) -> kimmy_core::Result<bool> {
                Ok(d.get_str("_id").is_ok_and(|i| i == "local"))
            }
            fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
                std::cmp::Ordering::Equal
            }
            fn apply(&self, d: &Document) -> std::result::Result<Option<Document>, String> {
                let mut next = d.clone();
                next.insert("email", "clash@x");
                Ok(Some(next))
            }
            fn upsert(&self) -> Option<std::result::Result<Document, String>> {
                None
            }
        }
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        let entry =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);
        assert!(engine.apply_remote(&coll, &entry).unwrap(), "the violation stands");
        let local = DocId::String("local".into());
        let record = raw_record(&engine, &coll, &local);
        let (commits, oplog) = (engine.commits(), engine.oplog_entries().unwrap());

        let out = engine.replace(&coll, &local, doc! { "email": "clash@x" }, false).unwrap();
        assert_eq!(
            out,
            WriteOutcome {
                matched: true,
                modified: false,
                upserted: false,
                stamp: None,
                version: None
            }
        );
        let out = engine.modify_where(&coll, &crate::Candidates::Scan, &SetEmail, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (1, 0, 0));
        let out = engine.find_and_modify(&coll, &crate::Candidates::Scan, &SetEmail).unwrap();
        assert!(out.matched && !out.modified, "{out:?}");

        assert_eq!(raw_record(&engine, &coll, &local), record);
        assert_eq!((engine.commits(), engine.oplog_entries().unwrap()), (commits, oplog));
    }

    #[test]
    fn a_replicated_document_is_visible_to_an_index() {
        // Without index maintenance on the remote path, an index-backed query
        // silently cannot find a document that demonstrably exists.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], false, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        let entry =
            remote_insert(&coll, "peer-1", doc! { "_id": "peer-1", "email": "a@x.com" }, 1_000);
        assert!(engine.apply_remote(&coll, &entry).unwrap());

        let index = &engine.get_collection("db", "c").unwrap().indexes[0];
        let key = keyenc::encode(&bson::Bson::String("a@x.com".into())).unwrap();
        let found = engine.index_candidates(&coll, index.id, &key, &key).unwrap();
        assert_eq!(found.len(), 1, "a replicated document must be indexed");
    }

    #[test]
    fn replacing_a_replicated_document_clears_its_old_index_entry() {
        // The previous image has to be removed, or the index accumulates
        // entries for values the document no longer holds.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], false, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        engine
            .apply_remote(
                &coll,
                &remote_insert(&coll, "p", doc! { "_id": "p", "email": "old@x" }, 1_000),
            )
            .unwrap();
        engine
            .apply_remote(
                &coll,
                &remote_insert(&coll, "p", doc! { "_id": "p", "email": "new@x" }, 2_000),
            )
            .unwrap();

        let index = &engine.get_collection("db", "c").unwrap().indexes[0];
        let stale = keyenc::encode(&bson::Bson::String("old@x".into())).unwrap();
        let found = engine.index_candidates(&coll, index.id, &stale, &stale).unwrap();
        assert!(found.is_empty(), "the superseded value must not stay indexed");
    }

    #[test]
    fn a_merged_write_may_break_a_unique_constraint_and_is_counted() {
        // The heart of ADR-020. Two documents with different _ids carry the
        // same unique value; last-writer-wins never runs on them because they
        // are different keys, so both survive and the constraint is violated.
        //
        // Refusing the remote write would mean the nodes never converge, which
        // is the availability this design exists to provide. So it is applied,
        // indexed, and reported.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        assert_eq!(engine.unique_violations(), 0);

        let entry =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);
        assert!(engine.apply_remote(&coll, &entry).unwrap(), "the write must be applied");

        assert_eq!(engine.unique_violations(), 1, "the violation must be counted");

        // Both documents exist. Nothing was discarded.
        assert!(engine.get(&coll, &DocId::String("local".into())).unwrap().is_some());
        assert!(engine.get(&coll, &DocId::String("remote".into())).unwrap().is_some());

        // And both are findable through the index, which is the point of adding
        // the entry anyway rather than skipping it.
        let index = &engine.get_collection("db", "c").unwrap().indexes[0];
        let key = keyenc::encode(&bson::Bson::String("clash@x".into())).unwrap();
        let found = engine.index_candidates(&coll, index.id, &key, &key).unwrap();
        assert_eq!(found.len(), 2, "both holders must be reachable through the index");
    }

    #[test]
    fn a_local_write_is_still_rejected_on_a_unique_violation() {
        // The asymmetry is deliberate: a local client is still there to be told.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        engine.insert(&coll, doc! { "_id": "a", "email": "same@x" }).unwrap();
        let err = engine.insert(&coll, doc! { "_id": "b", "email": "same@x" });

        assert!(matches!(err, Err(StorageError::Core(CoreError::UniqueViolation { .. }))));
        assert_eq!(engine.unique_violations(), 0, "a rejected local write is not a violation");
    }

    #[test]
    fn re_applying_a_remote_entry_does_not_double_count_a_violation() {
        // Peers resend overlapping ranges; the same collision must not inflate
        // the metric every time.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        let entry =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);

        engine.apply_remote(&coll, &entry).unwrap();
        engine.apply_remote(&coll, &entry).unwrap();

        assert_eq!(engine.unique_violations(), 1, "a resend must not be counted again");
    }

    #[test]
    fn a_standing_violation_is_re_evaluated_against_the_documents_as_they_are() {
        // ADR-087, amended: the record says who collided when the merge
        // happened; the report says who still does. A later state of a
        // member that keeps the value keeps the collision; one that changes
        // the value resolves it, exactly as a delete would.
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        let entry =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);
        engine.apply_remote(&coll, &entry).unwrap();

        let live = engine.live_unique_violations(&coll, None, crate::WalkScope::Request).unwrap();
        assert_eq!(live.len(), 1, "{live:?}");
        assert_eq!(live[0].ids.len(), 2);

        // The peer rewrote its document but kept the email: still colliding.
        let later = remote_insert(
            &coll,
            "remote",
            doc! { "_id": "remote", "email": "clash@x", "note": "still here" },
            9_500,
        );
        engine.apply_remote(&coll, &later).unwrap();
        let live = engine.live_unique_violations(&coll, None, crate::WalkScope::Request).unwrap();
        assert_eq!(live.len(), 1, "a rewrite that keeps the value keeps the collision");
        assert_eq!(live[0].ids.len(), 2);

        // Rewritten to a value of its own: the key is unique again, and the
        // record — still in the oplog, both documents still present — no
        // longer describes a standing violation.
        engine
            .replace(
                &coll,
                &DocId::String("remote".into()),
                doc! { "_id": "remote", "email": "remote@x" },
                false,
            )
            .unwrap();
        assert!(engine.get(&coll, &DocId::String("local".into())).unwrap().is_some());
        assert!(engine.get(&coll, &DocId::String("remote".into())).unwrap().is_some());
        assert!(
            engine
                .live_unique_violations(&coll, None, crate::WalkScope::Request)
                .unwrap()
                .is_empty(),
            "a rewrite of the colliding value resolves the violation"
        );
        // The metric counts detections, not standing violations: the peer's
        // second state was merged into an occupied key and detected again,
        // and neither detection is undone by the resolution. The two records
        // name the same ids, which is why the report showed one group.
        assert_eq!(engine.unique_violations(), 2, "the detection count is history, and stays");
    }

    #[tokio::test]
    async fn a_merged_violation_reaches_a_change_stream() {
        // ADR-020's commitment: the violation is an event a client can act on,
        // not just a log line. It has to be an oplog entry to be one, because
        // streams read from the oplog.
        use crate::watch::{ChangeEvent, WatchOptions, WatchScope};

        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();

        let mut stream =
            engine.watch(WatchScope::Collection(coll.id), WatchOptions::default()).unwrap();

        let entry =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);
        engine.apply_remote(&coll, &entry).unwrap();

        // The merged insert first, then the violation it revealed.
        let mut kinds = Vec::new();
        let mut detail = None;
        for _ in 0..2 {
            let event =
                tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
                    .await
                    .expect("timed out")
                    .expect("stream ended early");
            if let ChangeEvent::Change { entry, .. } = event {
                kinds.push(entry.kind);
                if entry.kind == OpKind::UniqueViolation {
                    detail = Some(
                        bson::deserialize_from_slice::<kimmy_core::UniqueViolationDetail>(
                            entry.body.as_ref().unwrap(),
                        )
                        .unwrap(),
                    );
                }
            }
        }

        assert!(kinds.contains(&OpKind::UniqueViolation), "expected a violation event: {kinds:?}");
        let detail = detail.expect("the violation must carry its detail");
        assert_eq!(detail.index, "email_1", "the event must name the index that broke");
        assert_eq!(detail.merged, DocId::String("remote".into()));
        assert_eq!(detail.ids.len(), 2, "both holders must be named: {:?}", detail.ids);
        assert!(detail.ids.contains(&DocId::String("local".into())));
        assert!(detail.ids.contains(&DocId::String("remote".into())));
    }

    #[tokio::test]
    async fn a_violation_is_delivered_to_a_stream_resumed_from_another_members_token() {
        // Each member reports a merge's violation under its own stamp, and
        // peers never serve one another's. So a token's vector can cover this
        // member's report without the issuing member having held it, and
        // passing over what the vector covers must not pass over it (ADR-173).
        use crate::watch::{ChangeEvent, WatchOptions, WatchScope};

        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();
        engine.insert(&coll, doc! { "_id": "local", "email": "clash@x" }).unwrap();
        // Something the issuing member had not sent, so the stream starts
        // before the merge.
        let unsent =
            remote_insert(&coll, "unsent", doc! { "_id": "unsent", "email": "u@x" }, 8_000);
        engine.apply_remote(&coll, &unsent).unwrap();
        let merged =
            remote_insert(&coll, "remote", doc! { "_id": "remote", "email": "clash@x" }, 9_000);
        engine.apply_remote(&coll, &merged).unwrap();

        let mut delivered = engine.witnessed_vector().unwrap();
        delivered.insert(unsent.stamp.origin(), kimmy_core::Hlc::ZERO);
        let token = kimmy_core::ResumeToken::issued(
            merged.stamp,
            kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO),
            delivered,
        );
        let mut stream = engine
            .watch(
                WatchScope::Collection(coll.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .unwrap();

        let mut kinds = Vec::new();
        while !kinds.contains(&OpKind::UniqueViolation) {
            let event =
                tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&engine))
                    .await
                    .unwrap_or_else(|_| panic!("no violation delivered; delivered {kinds:?}"))
                    .expect("stream ended early");
            if let ChangeEvent::Change { entry, .. } = event {
                kinds.push(entry.kind);
            }
        }
        assert!(!kinds.is_empty());
    }

    #[test]
    fn a_clean_merge_logs_no_violation_entry() {
        let (engine, _dir) = indexed_engine();
        engine.create_index("db", "c", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("db", "c").unwrap();

        engine
            .apply_remote(
                &coll,
                &remote_insert(&coll, "a", doc! { "_id": "a", "email": "x@y" }, 1_000),
            )
            .unwrap();

        let entries = engine.read_arrival_from(0, 100).unwrap();
        assert!(
            !entries.iter().any(|e| e.kind == OpKind::UniqueViolation),
            "a merge that broke nothing must not report a violation"
        );
    }

    // -----------------------------------------------------------------------
    // Conditional writes by id (ADR-084)
    // -----------------------------------------------------------------------

    fn stale_of(err: StorageError) -> Option<Stamp> {
        match err {
            StorageError::Stale { current } => current,
            other => panic!("expected Stale, got {other:?}"),
        }
    }

    #[test]
    fn a_conditional_replace_needs_the_current_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        let id = DocId::Int64(1);
        let (_, first) = engine.insert_stamped(&coll, doc! {"_id": 1i64, "n": 0}).unwrap();

        let out = engine.replace_if(&coll, &id, doc! {"n": 1}, false, Some(first)).unwrap();
        assert!(out.modified);
        let second = out.stamp.unwrap();
        assert_ne!(second, first);

        let mut rx = engine.subscribe();
        let _ = rx.try_recv();
        let before = engine.commits();
        let err = engine.replace_if(&coll, &id, doc! {"n": 2}, false, Some(first)).unwrap_err();
        assert_eq!(stale_of(err), Some(second), "the refusal names the current stamp");
        assert_eq!(engine.commits() - before, 0, "a refused replace commits nothing");
        assert!(rx.try_recv().is_err(), "a refused replace publishes nothing");
        assert_eq!(engine.get(&coll, &id).unwrap().unwrap().get_i32("n").unwrap(), 1);

        // Upsert does not rescue a stale condition: the caller said "at this
        // version", not "or create it".
        assert!(engine.delete(&coll, &id).unwrap());
        let err = engine.replace_if(&coll, &id, doc! {"n": 3}, true, Some(second)).unwrap_err();
        assert_eq!(stale_of(err), None);
        assert!(engine.get(&coll, &id).unwrap().is_none());
    }

    /// The stored record, header included: any write changes it.
    fn raw_record(engine: &Engine, coll: &CollectionMeta, id: &DocId) -> Vec<u8> {
        let txn = engine.db().begin_read().unwrap();
        let docs = txn.open_table(tables::DOCS).unwrap();
        let key = doc_key(id).unwrap();
        docs.get((coll.id.0, key.as_slice())).unwrap().unwrap().value().to_vec()
    }

    /// A write that is refused or finds nothing to do is not an event, so it
    /// does not tick the clock, log, commit or publish: a delete of a missing
    /// document, of a tombstone, one a guard declines and one a stale stamp
    /// refuses.
    #[test]
    fn a_delete_that_finds_nothing_or_is_declined_mints_nothing() {
        let (engine, coll, _dir) = engine();
        let (_, stamp) = engine.insert_stamped(&coll, doc! {"_id": 1_i64, "a": 1}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64}).unwrap();
        assert!(engine.delete(&coll, &DocId::Int64(2)).unwrap());
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());
        let mut rx = engine.subscribe();

        // Missing, and a tombstone: nothing to remove.
        assert!(!engine.delete(&coll, &DocId::Int64(99)).unwrap());
        assert!(!engine.delete(&coll, &DocId::Int64(2)).unwrap());
        assert_eq!(engine.delete_if(&coll, &DocId::Int64(99), None).unwrap(), None);
        // A guard that declines, which is a refused expiry.
        assert_eq!(
            engine.delete_guarded(&coll, &DocId::Int64(1), |_| false).unwrap(),
            ExpiryDelete::Kept
        );
        // A stale stamp, and a stamp for a document that is not there.
        let other = Stamp { hlc: stamp.hlc.successor(), node: stamp.node, epoch: stamp.epoch };
        assert!(engine.delete_if(&coll, &DocId::Int64(1), Some(other)).is_err());
        assert!(engine.delete_if(&coll, &DocId::Int64(99), Some(stamp)).is_err());

        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");
        assert!(rx.try_recv().is_err(), "nothing published");

        // And the delete that does remove one still mints, logs and publishes.
        assert!(engine.delete(&coll, &DocId::Int64(1)).unwrap());
        assert!(engine.clock_last() > clock);
        assert_eq!(engine.oplog_entries().unwrap(), oplog + 1);
        assert!(rx.try_recv().is_ok());
    }

    /// An insert refused for a stored id does not tick the clock either, alone
    /// or as the first document of a batch.
    #[test]
    fn an_insert_refused_for_a_duplicate_mints_nothing() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64}).unwrap();
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());

        assert!(engine.insert(&coll, doc! {"_id": 1_i64, "a": 2}).is_err());
        assert!(engine.insert_many(&coll, vec![doc! {"_id": 1_i64}, doc! {"_id": 3_i64}]).is_err());

        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");

        // A tombstone is not a conflict: the insert resurrects it and ticks.
        assert!(engine.delete(&coll, &DocId::Int64(1)).unwrap());
        let clock = engine.clock_last();
        engine.insert(&coll, doc! {"_id": 1_i64, "back": true}).unwrap();
        assert!(engine.clock_last() > clock);
    }

    /// A batch is all or nothing, so a document that fails after earlier ones
    /// in it passed leaves the clock where it was: nothing is minted until the
    /// whole batch is certain. The failure may be a stored id, an id repeated
    /// inside the batch, or a unique index, and it may be the last document.
    #[test]
    fn a_batch_that_fails_at_a_later_document_mints_nothing() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "docs",
                vec![crate::meta::IndexField::ascending("email")],
                true,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! {"_id": 1_i64, "email": "held@x.com"}).unwrap();
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());
        let mut rx = engine.subscribe();

        let batches: [(&str, Vec<Document>, usize); 3] = [
            (
                "a stored id",
                vec![
                    doc! {"_id": 10_i64, "email": "u10@x.com"},
                    doc! {"_id": 11_i64, "email": "u11@x.com"},
                    doc! {"_id": 1_i64, "email": "u1@x.com"},
                ],
                2,
            ),
            (
                "an id repeated in the batch",
                vec![
                    doc! {"_id": 20_i64, "email": "u20@x.com"},
                    doc! {"_id": 21_i64, "email": "u21@x.com"},
                    doc! {"_id": 20_i64, "email": "u20@x.com"},
                ],
                2,
            ),
            (
                "a unique value held by a stored document",
                vec![
                    doc! {"_id": 30_i64, "email": "a@x.com"},
                    doc! {"_id": 31_i64, "email": "held@x.com"},
                ],
                1,
            ),
        ];
        for (what, batch, at) in batches {
            let err = engine.insert_many(&coll, batch).expect_err(what);
            assert_eq!(err.index, Some(at), "{what}: the caller is told which document to fix");
            assert_eq!(engine.clock_last(), clock, "{what}: no stamp minted");
        }
        // A unique value repeated inside the batch.
        let err = engine
            .insert_many(
                &coll,
                vec![
                    doc! {"_id": 40_i64, "email": "b@x.com"},
                    doc! {"_id": 41_i64, "email": "b@x.com"},
                ],
            )
            .expect_err("a unique value repeated in a batch");
        assert!(matches!(err.source, StorageError::Core(CoreError::UniqueViolation { .. })));
        assert_eq!(err.index, Some(1));

        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");
        assert!(rx.try_recv().is_err(), "nothing published");
        for id in [10, 11, 20, 21, 30, 31, 40, 41] {
            assert!(engine.get(&coll, &DocId::Int64(id)).unwrap().is_none(), "{id} was kept");
        }

        // A batch that is certain still mints once per document, in order.
        let stamped = engine
            .insert_many_stamped(
                &coll,
                vec![
                    doc! {"_id": 50_i64, "email": "u50@x.com"},
                    doc! {"_id": 51_i64, "email": "u51@x.com"},
                ],
            )
            .unwrap();
        assert_eq!(stamped.len(), 2);
        assert!(clock < stamped[0].1.hlc && stamped[0].1.hlc < stamped[1].1.hlc);
        assert_eq!(engine.clock_last(), stamped[1].1.hlc);
    }

    /// A single write a unique index refuses does not tick the clock either: an
    /// insert, a replace and an upsert.
    #[test]
    fn a_write_a_unique_index_refuses_mints_nothing() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "docs",
                vec![crate::meta::IndexField::ascending("email")],
                true,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! {"_id": 1_i64, "email": "a@x.com"}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64, "email": "b@x.com"}).unwrap();
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());
        let mut rx = engine.subscribe();

        assert!(engine.insert(&coll, doc! {"_id": 3_i64, "email": "a@x.com"}).is_err());
        assert!(engine.replace(&coll, &DocId::Int64(2), doc! {"email": "a@x.com"}, false).is_err());
        assert!(engine.replace(&coll, &DocId::Int64(4), doc! {"email": "a@x.com"}, true).is_err());

        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");
        assert!(rx.try_recv().is_err(), "nothing published");

        // The write that is allowed still mints once.
        engine.replace(&coll, &DocId::Int64(2), doc! {"email": "c@x.com"}, false).unwrap();
        assert!(engine.clock_last() > clock);
    }

    #[test]
    fn a_replace_with_the_stored_body_writes_mints_logs_and_publishes_nothing() {
        // ADR-208: byte for byte the stored document is not a write.
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(1);
        let (_, stamp) = engine.insert_stamped(&coll, doc! {"_id": 1_i64, "a": 1, "b": 2}).unwrap();
        let record = raw_record(&engine, &coll, &id);
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());
        let mut rx = engine.subscribe();

        let out = engine.replace(&coll, &id, doc! {"a": 1, "b": 2}, false).unwrap();
        assert_eq!(
            out,
            WriteOutcome {
                matched: true,
                modified: false,
                upserted: false,
                stamp: None,
                version: None
            }
        );
        // Upsert changes nothing about an existing document.
        let out = engine.replace(&coll, &id, doc! {"a": 1, "b": 2}, true).unwrap();
        assert_eq!(
            out,
            WriteOutcome {
                matched: true,
                modified: false,
                upserted: false,
                stamp: None,
                version: None
            }
        );
        // At the current stamp it is the same no-op, and the stamp stays
        // valid for the next conditional write.
        let out = engine.replace_if(&coll, &id, doc! {"a": 1, "b": 2}, false, Some(stamp)).unwrap();
        assert_eq!((out.modified, out.stamp), (false, None));

        assert_eq!(raw_record(&engine, &coll, &id), record, "the record is untouched");
        assert_eq!(engine.commits(), commits, "nothing committed");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert!(rx.try_recv().is_err(), "nothing published");

        let out = engine.replace_if(&coll, &id, doc! {"a": 1, "b": 3}, false, Some(stamp)).unwrap();
        assert!(out.modified && out.stamp.is_some(), "{out:?}");
    }

    #[test]
    fn a_replace_that_changes_only_order_or_type_is_a_write() {
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(1);
        engine.insert(&coll, doc! {"_id": 1_i64, "a": 1_i32, "b": 2_i32}).unwrap();

        let out = engine.replace(&coll, &id, doc! {"b": 2_i32, "a": 1_i32}, false).unwrap();
        assert!(out.modified && out.stamp.is_some(), "another order is a change");
        let out = engine.replace(&coll, &id, doc! {"b": 2_i32, "a": 1_i64}, false).unwrap();
        assert!(out.modified && out.stamp.is_some(), "another type is a change");
        let out = engine.replace(&coll, &id, doc! {"b": 2_i32, "a": 1_i64}, false).unwrap();
        assert!(!out.modified && out.stamp.is_none(), "and then the same is not");
    }

    #[test]
    fn a_stale_replace_is_refused_even_when_its_body_is_the_stored_one() {
        let (engine, coll, _dir) = engine();
        let id = DocId::Int64(1);
        let (_, first) = engine.insert_stamped(&coll, doc! {"_id": 1_i64, "n": 0}).unwrap();
        let second = engine.replace(&coll, &id, doc! {"n": 1}, false).unwrap().stamp.unwrap();
        let err = engine.replace_if(&coll, &id, doc! {"n": 1}, false, Some(first)).unwrap_err();
        assert_eq!(stale_of(err), Some(second));
    }

    #[test]
    fn a_scope_whose_replaces_change_nothing_does_not_commit() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "v": "same"}).unwrap();
        let (commits, oplog) = (engine.commits(), engine.oplog_entries().unwrap());
        let out = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                scope.replace(&coll, &DocId::Int64(1), doc! {"v": "same"}, true)
            })
            .unwrap();
        assert!(out.matched && !out.modified);
        assert_eq!(engine.commits(), commits, "a scope that wrote nothing is aborted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog);
    }

    #[test]
    fn a_conditional_delete_needs_the_current_stamp() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        let id = DocId::Int64(1);
        let (_, first) = engine.insert_stamped(&coll, doc! {"_id": 1i64}).unwrap();
        let second = engine.replace(&coll, &id, doc! {"n": 1}, false).unwrap().stamp.unwrap();

        let before = engine.commits();
        let err = engine.delete_if(&coll, &id, Some(first)).unwrap_err();
        assert_eq!(stale_of(err), Some(second));
        assert_eq!(engine.commits() - before, 0);
        assert!(engine.get(&coll, &id).unwrap().is_some(), "a stale delete removes nothing");

        // The answer is the tombstone's version: newer than the one the
        // condition named, and what the by-id route reports as `stamp`.
        let tombstone = engine.delete_if(&coll, &id, Some(second)).unwrap().expect("deleted");
        assert!(tombstone > second, "a delete moves the stamp");
        assert!(engine.get(&coll, &id).unwrap().is_none());

        // Gone now: expecting any version of it is stale, while an
        // unconditional delete of a missing document is an ordinary `None`.
        assert_eq!(stale_of(engine.delete_if(&coll, &id, Some(second)).unwrap_err()), None);
        assert!(engine.delete_if(&coll, &id, None).unwrap().is_none());
    }

    /// Write `bytes` into the oplog at `stamp`, as nothing but storage itself
    /// would: for the tests that need a row no writer can produce.
    fn put_raw_oplog_row(engine: &Engine, stamp: &Stamp, bytes: &[u8]) {
        let db = engine.db();
        let txn = db.begin_write().unwrap();
        {
            let mut oplog = txn.open_table(tables::OPLOG).unwrap();
            oplog.insert(codec::oplog_key(stamp).as_slice(), bytes).unwrap();
        }
        txn.commit().unwrap();
    }

    /// An entry whose header reads but whose body is cut short: decoding the
    /// whole of it fails, and reading its kind and collection does not.
    fn truncated_insert(stamp: Stamp, collection: CollectionId) -> Vec<u8> {
        let entry = OplogEntry {
            stamp,
            kind: OpKind::Insert,
            collection,
            doc_id: Some(DocId::String("x".into())),
            body: Some(
                bson::serialize_to_vec(&doc! { "_id": "x", "pad": "y".repeat(64) }).unwrap(),
            ),
            meta: None,
        };
        let mut bytes = codec::encode_oplog_entry(&entry);
        bytes.truncate(bytes.len() - 8);
        assert!(
            codec::decode_oplog_entry(&codec::oplog_key(&entry.stamp), &bytes).is_err(),
            "the fixture must be undecodable"
        );
        bytes
    }

    /// The violations pass reads every retained entry, and almost none of them
    /// are what it wants. It judges them on their header: a body it does not
    /// want is never decoded, which this proves with a body that cannot be.
    #[test]
    fn the_violations_pass_decodes_only_the_entries_it_reports_on() {
        let (engine, _coll, _dir) = engine();
        engine.create_index("app", "docs", vec![field("email")], true, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let elsewhere = engine.create_collection("app", "other").unwrap();
        engine.insert(&coll, doc! { "_id": "a", "email": "a@x" }).unwrap();

        let stamp = Stamp::new(Hlc::new(u64::MAX >> 20, 0), NodeId::generate(), Epoch::ZERO);
        put_raw_oplog_row(&engine, &stamp, &truncated_insert(stamp, elsewhere.id));

        let live = engine.live_unique_violations(&coll, None, crate::WalkScope::Request).unwrap();
        assert!(live.is_empty(), "{live:?}");
    }

    /// With no unique index to stand on — none on the collection, or not the
    /// one asked about — the pass is not run. Proven with a row no pass can
    /// read: asking about a unique index fails on it, the others answer.
    #[test]
    fn a_question_no_unique_index_can_answer_is_answered_without_reading_the_oplog() {
        let (engine, plain, _dir) = engine();
        // The walk of the oplog is what reads the row; the table is asked
        // separately below.
        engine.violations().clear_ready_for_test();
        engine.create_collection("app", "unique").unwrap();
        engine.create_index("app", "unique", vec![field("email")], true, None).unwrap();
        let unique = engine.get_collection("app", "unique").unwrap();
        engine.create_index("app", "docs", vec![field("email")], false, None).unwrap();
        let plain = engine.get_collection("app", plain.name.as_str()).unwrap();

        let stamp = Stamp::new(Hlc::new(u64::MAX >> 20, 0), NodeId::generate(), Epoch::ZERO);
        put_raw_oplog_row(&engine, &stamp, &[0xFF; 64]);

        assert!(
            engine.live_unique_violations(&unique, None, crate::WalkScope::Request).is_err(),
            "the pass reads the row"
        );
        assert!(
            engine
                .live_unique_violations(&unique, Some("email_1"), crate::WalkScope::Request)
                .is_err(),
            "and does for the unique index by name"
        );
        assert!(
            engine
                .live_unique_violations(&unique, Some("no_such_index"), crate::WalkScope::Request)
                .unwrap()
                .is_empty()
        );
        assert!(
            engine
                .live_unique_violations(&plain, None, crate::WalkScope::Request)
                .unwrap()
                .is_empty()
        );
        assert!(
            engine
                .live_unique_violations(&plain, Some("email_1"), crate::WalkScope::Request)
                .unwrap()
                .is_empty()
        );
    }

    fn stored_id(engine: &Engine, coll: &CollectionMeta, id: &DocId) -> Bson {
        engine.get(coll, id).unwrap().unwrap().get(ID_FIELD).cloned().unwrap()
    }

    #[test]
    fn a_replace_keeps_the_type_of_the_stored_id() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 3_i32, "a": 1}).unwrap();
        engine.insert(&coll, doc! {"_id": 4_i64, "a": 1}).unwrap();
        let narrow = engine.replace(&coll, &DocId::Int64(3), doc! {"a": 1}, false).unwrap();
        let wide = engine.replace(&coll, &DocId::Int64(4), doc! {"a": 1}, false).unwrap();
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(3)), Bson::Int32(3));
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(4)), Bson::Int64(4));
        // Nothing changed, so nothing is written.
        assert!(!narrow.modified && !wide.modified, "{narrow:?} {wide:?}");
        assert!(narrow.stamp.is_none() && wide.stamp.is_none());
        // A body naming a different type does not re-type the stored id.
        engine.replace(&coll, &DocId::Int64(3), doc! {"_id": 3_i64, "a": 2}, false).unwrap();
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(3)), Bson::Int32(3));
    }

    #[test]
    fn an_upserting_replace_stores_an_integer_id_as_a_json_insert_would() {
        let (engine, coll, _dir) = engine();
        engine.replace(&coll, &DocId::Int64(7), doc! {"a": 1}, true).unwrap();
        engine.replace(&coll, &DocId::Int64(1 << 40), doc! {"a": 1}, true).unwrap();
        engine.replace(&coll, &DocId::Int64(8), doc! {"_id": 8_i64, "a": 1}, true).unwrap();
        // A body naming another id never moves the document off its key.
        engine.replace(&coll, &DocId::Int64(9), doc! {"_id": 999, "a": 1}, true).unwrap();
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(9)), Bson::Int32(9));
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(7)), Bson::Int32(7));
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(1 << 40)), Bson::Int64(1 << 40));
        // The body's own `_id` is kept as written, as an insert keeps it.
        assert_eq!(stored_id(&engine, &coll, &DocId::Int64(8)), Bson::Int64(8));
    }

    #[test]
    fn field_bulk_insert_fast_path_preserves_records_etags_indexes_counts_and_atomicity() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine
            .create_collection_with_policy("app", "field_bulk", MergePolicy::Field, None)
            .unwrap();
        engine
            .create_index(
                "app",
                "field_bulk",
                vec![crate::meta::IndexField { path: "code".into(), descending: false }],
                true,
                None,
            )
            .unwrap();
        engine
            .create_index(
                "app",
                "field_bulk",
                vec![crate::meta::IndexField { path: "tags".into(), descending: false }],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "field_bulk").unwrap();

        // Insert 100 docs in one bulk batch, including nested docs and arrays (making `tags` multikey).
        let batch: Vec<Document> = (0..100i64)
            .map(|i| {
                let tags = if i % 10 == 0 {
                    Bson::Array(vec![Bson::String(format!("t{i}")), Bson::String("shared".into())])
                } else {
                    Bson::String(format!("single-{i}"))
                };
                doc! {
                    "_id": format!("doc-{i:03}"),
                    "code": i,
                    "tags": tags,
                    "nested": { "z": i, "a": format!("v-{i}") },
                }
            })
            .collect();

        let versions = engine.insert_many_versioned(&coll, batch).unwrap();
        assert_eq!(versions.len(), 100);
        // Every returned DocVersion::Etag matches `get_versioned` on disk.
        for (id, version) in &versions {
            let (stored_ver, stored_doc) = engine.get_versioned(&coll, id).unwrap().unwrap();
            assert_eq!(stored_ver, *version, "etag mismatch for {id}");
            assert!(matches!(stored_ver, kimmy_core::DocVersion::Etag(..)));
            assert_eq!(
                stored_doc.keys().collect::<Vec<_>>(),
                vec!["_id", "code", "tags", "nested"]
            );
        }
        // Deferred multikey marking persisted once at batch end.
        let refreshed = engine.get_collection("app", "field_bulk").unwrap();
        let tags_idx = refreshed.indexes.iter().find(|i| i.name == "tags_1").unwrap();
        assert!(tags_idx.multikey, "tags_1 index must be marked multikey");
        let code_idx = refreshed.indexes.iter().find(|i| i.name == "code_1").unwrap();
        assert!(!code_idx.multikey, "code_1 index must remain non-multikey");
        // Counts, digests, and version vector match an exact walk.
        crate::live_count::test_support::assert_counts_exact(&engine, "100-doc field bulk insert");
        assert_eq!(engine.live_count(&coll).unwrap(), 100);
        let vv = engine.version_vector().unwrap();
        let last_stamp = versions.last().unwrap().1.stamp();
        assert_eq!(vv.get(last_stamp.origin()), last_stamp.hlc);

        // Delete one document and resurrect it alongside fresh inserts in one batch.
        assert!(engine.delete(&coll, &DocId::String("doc-005".into())).unwrap());
        let mixed = vec![
            doc! { "_id": "doc-005", "code": 500i64, "tags": "resurrected" },
            doc! { "_id": "doc-100", "code": 100i64, "tags": "fresh" },
        ];
        let mixed_versions = engine.insert_many_versioned(&coll, mixed).unwrap();
        assert_eq!(mixed_versions.len(), 2);
        for (id, version) in &mixed_versions {
            let (stored_ver, _) = engine.get_versioned(&coll, id).unwrap().unwrap();
            assert_eq!(stored_ver, *version);
        }
        crate::live_count::test_support::assert_counts_exact(&engine, "mixed resurrect + fresh");
        assert_eq!(engine.live_count(&coll).unwrap(), 101);

        // A failing batch (unique violation at index 1) aborts atomically and mints zero stamps.
        let vv_before = engine.version_vector().unwrap();
        let failing = vec![
            doc! { "_id": "doc-200", "code": 200i64, "tags": "ok" },
            doc! { "_id": "doc-201", "code": 0i64, "tags": "dup-code" },
        ];
        let err = engine.insert_many_versioned(&coll, failing).unwrap_err();
        assert_eq!(err.index, Some(1));
        assert!(matches!(err.source, StorageError::Core(CoreError::UniqueViolation { .. })));
        assert_eq!(engine.get(&coll, &DocId::String("doc-200".into())).unwrap(), None);
        assert_eq!(engine.version_vector().unwrap(), vv_before);
        crate::live_count::test_support::assert_counts_exact(&engine, "aborted field bulk insert");
    }
}
