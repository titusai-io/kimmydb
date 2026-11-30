//! What a vector is made from, and whether that is history (ADR-231).
//!
//! A vector's own stamp says when it was written, not what it was made from. A member that has not heard a collection's
//! drop goes on writing vectors of the old documents after it, each stamped above the drop, and a `field` document
//! thinned by a floor keeps its stamp while the text under it goes. So each chunk says the oldest cell of the document
//! state it was made from ([`kimmy_core::VectorRecord::source_oldest`]), and a chunk is history where that is at or
//! below the bound of the collection whose vectors its shadow holds. This is beside the test of the chunk's own stamp
//! against the shadow's floor and record, which stays as it is.

use bson::Document;
use kimmy_core::merge_state::{MergeState, Path};
use kimmy_core::{
    CollectionId, DocId, Epoch, Hlc, MergePolicy, NodeId, OplogEntry, Stamp, VectorRecord,
    database_drop_id,
};
use redb::{ReadableDatabase, ReadableTable};

use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::{Engine, codec, field_write, tables};

/// The oldest stamp among the cells of `state` that a vector made from it reads: the registers and counter slots whose
/// path is a prefix of, equal to, or an extension of one of `paths`, every one of them where no path is given, `_id`
/// apart. A cell above a field's path can supply its text, and one below makes the field a map; where in doubt this
/// counts, which costs one more embedding, where the other error serves removed text. No delete counts: no stored state
/// holds a dead life with a cell, so taking a delete out of one brings no text back. `None` where no cell is counted.
///
/// **It names how the embedding worker reads a field** (every value reachable at the path, following arrays, keeping
/// strings and arrays of strings). A change to that is a change to this.
pub fn oldest_counted_cell(state: &MergeState, paths: &[String]) -> Option<Hlc> {
    let fields: Vec<Vec<&str>> =
        paths.iter().map(|path| kimmy_core::path::segments(path)).collect();
    let counted = |path: &Path| {
        let cell = path.segments();
        if cell.len() == 1 && cell[0] == "_id" {
            return false;
        }
        // `zip` ends with the shorter: prefix, equal or extension are one test.
        fields.is_empty()
            || fields.iter().any(|field| cell.iter().zip(field).all(|(c, f)| c.as_str() == *f))
    };
    let registers = state
        .regs
        .iter()
        .filter(|((_, path), _)| counted(path))
        .map(|(_, register)| register.stamp.hlc);
    let slots = state
        .slots
        .iter()
        .filter(|((_, path, _, _), _)| counted(path))
        .map(|(_, slot)| slot.stamp.hlc);
    registers.chain(slots).min()
}

/// A stored document as a vector is made from it, all of it from one read.
#[derive(Clone, Debug, PartialEq)]
pub struct SourceRead {
    /// The record's stamp: the version a vector made now is of.
    pub stamp: Stamp,
    /// The document; `None` where the record is a tombstone.
    pub document: Option<Document>,
    /// What a vector made from this state carries as its `source_oldest`: under merge policy `document` the stamp's
    /// time, under `field` [`oldest_counted_cell`] over the paths asked for, and for a read that asks for none, a
    /// client's, the stamp of the document's life where no cell is counted.
    pub oldest: Option<Hlc>,
}

fn is_the_id(path: &Path) -> bool {
    let cell = path.segments();
    cell.len() == 1 && cell[0] == "_id"
}

/// What a vector made from `state`, a `field` record's, over `paths` carries as its `source_oldest`:
/// [`oldest_counted_cell`], and where that counts none and no path is asked for, the stamp of the document's **life**,
/// the oldest of `_id`'s registers. No path is a client's vector's read, and a client's vector of a live document is
/// never without one: a floor keeps a life that holds no other cell exactly where this is above it
/// ([`MergeState::drop_at_or_below`]), so it is what makes the vector of such a document history. A server-made vector
/// of no counted cell holds no text a floor takes, and stays without.
fn source_oldest(state: &MergeState, paths: &[String]) -> Option<Hlc> {
    oldest_counted_cell(state, paths).or_else(|| {
        state
            .regs
            .iter()
            .filter(|((_, path), _)| paths.is_empty() && is_the_id(path))
            .map(|(_, register)| register.stamp.hlc)
            .min()
    })
}

/// Whether something made from cells as old as `oldest` is history under `bound`: a time at or before it, the tie being
/// the drop's. Neither "no cell counted" nor "no bound" is ever history.
pub(crate) fn source_is_history(oldest: Option<Hlc>, bound: Option<Hlc>) -> bool {
    matches!((oldest, bound), (Some(oldest), Some(bound)) if oldest <= bound)
}

/// The bound of the collection `db.base`: the latest, by time, of its standing row's floor in force, the drop record
/// under its id, and its database's. It is read whether the collection stands or only a record of it is held.
pub(crate) fn bound_in(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    dropped: &impl ReadableTable<u64, &'static [u8]>,
    db: &str,
    base: &str,
) -> Result<Option<Hlc>> {
    let mut bound = match collections.get((db, base))? {
        Some(row) => serde_json::from_slice::<CollectionMeta>(row.value())?.floor_in_force(),
        None => None,
    };
    for id in [CollectionId::derive(db, base), database_drop_id(db)] {
        if let Some(raw) = dropped.get(id.0)? {
            bound = bound.max(Some(codec::decode_oplog_key(raw.value())?.hlc));
        }
    }
    Ok(bound)
}

/// Whether the record `body` of the shadow `shadow` is a vector chunk made from what its parent's bound has ended. A
/// body that does not read as a chunk is not judged here.
pub(crate) fn chunk_source_is_history(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    dropped: &impl ReadableTable<u64, &'static [u8]>,
    shadow: &CollectionMeta,
    body: &[u8],
) -> Result<bool> {
    let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
        return Ok(false);
    };
    let Ok(record) = bson::deserialize_from_slice::<VectorRecord>(body) else {
        return Ok(false);
    };
    Ok(source_is_history(record.source_oldest, bound_in(collections, dropped, &shadow.db, base)?))
}

/// The ids a drop of `db.name`, whose id is `id`, is **recorded** under (ADR-231): the collection's, and its vector
/// shadow's derived id where `name` is not itself a shadow's, **whether or not this member holds that shadow.** A later
/// shadow takes its floor from its parent's bound, and a vector row that names a shadow this member does not hold is
/// judged by the shadow's id alone: with nothing under it, a member that dropped a collection before it had pulled its
/// vector configuration took the dropped life's rows back from a member that had not heard.
///
/// What is **buried** is another list, the ids this member holds, and is not this one.
pub(crate) fn ids_a_drop_is_recorded_under(
    db: &str,
    name: &str,
    id: CollectionId,
) -> Vec<CollectionId> {
    let mut ids = vec![id];
    if !kimmy_core::vector_meta::is_shadow(name) {
        ids.push(CollectionId::derive(db, &kimmy_core::vector_meta::shadow_name(name)));
    }
    ids
}

/// Whether `entry` reads as a vector chunk's: its key parses as a chunk's id and, where it has a body, the body reads
/// as a chunk. **A delete has no body and is judged by its key alone,** so an ordinary document whose String `_id`
/// happens to read as a chunk's is taken for one when it is deleted: it is then left, as a chunk's delete is, until its
/// collection arrives. Nothing is lost by that.
pub(crate) fn is_a_chunk_entry(entry: &OplogEntry) -> bool {
    entry.kind.is_document()
        && entry.doc_id.as_ref().is_some_and(|id| VectorRecord::parse_id(id).is_some())
        && entry
            .body
            .as_deref()
            .is_none_or(|body| bson::deserialize_from_slice::<VectorRecord>(body).is_ok())
}

/// The documents the chunk records `chunks` are of, each once, in the order met. A record that does not read as a
/// chunk is of none.
pub(crate) fn sources_of(chunks: &[&Document]) -> Vec<DocId> {
    let mut seen = std::collections::HashSet::new();
    chunks
        .iter()
        .filter_map(|chunk| bson::deserialize_from_document::<VectorRecord>((*chunk).clone()).ok())
        .map(|chunk| chunk.source)
        .filter(|source| seen.insert(source.clone()))
        .collect()
}

/// The stamp of the live document `id` of `coll` as `txn` has it.
fn live_stamp_in(
    txn: &crate::engine::WriteTxn<'_>,
    coll: &CollectionMeta,
    id: &DocId,
) -> Result<Option<Stamp>> {
    let key = crate::docs::doc_key(id)?;
    let docs = txn.open_table(tables::DOCS)?;
    Ok(match docs.get((coll.id.0, key.as_slice()))? {
        Some(raw) => {
            let (stamp, live) = codec::doc_record_header(raw.value())?;
            live.then_some(stamp)
        }
        None => None,
    })
}

/// Visit the chunks of the document `source` that the shadow `shadow` holds in `docs`, each with its key, the length
/// of its record as stored, the record's document and the chunk it reads as, until `visit` answers `false`.
///
/// **The end of the document's run is judged by the key and never by the record:** a removed chunk's record holds no
/// document, and a scan that looked for one would run on through every removed chunk after this run, under the
/// writer.
pub(crate) fn visit_run(
    docs: &impl ReadableTable<(u64, &'static [u8]), &'static [u8]>,
    shadow: CollectionId,
    source: &DocId,
    mut visit: impl FnMut(&[u8], usize, Document, VectorRecord) -> bool,
) -> Result<()> {
    let after = kimmy_core::keyenc::encode(&bson::Bson::String(VectorRecord::run_prefix(source)))?;
    // A string's key is its escaped bytes and a two-byte end, so every key of the run begins with the prefix's key
    // less that end, and the run's keys sort together.
    let run = &after[..after.len() - 2];
    for row in docs.range(crate::engine::doc_range_after(shadow, Some(&after)))? {
        let (key, value) = row?;
        #[cfg(test)]
        run_rows::note();
        if key.value().0 != shadow.0 || !key.value().1.starts_with(run) {
            break;
        }
        let Some(document) = codec::decode_doc_record(value.value())?.document()? else {
            continue;
        };
        let Ok(chunk) = bson::deserialize_from_document::<VectorRecord>(document.clone()) else {
            continue;
        };
        // The prefix is not proof of the owner: a String `_id` may hold a `#`.
        if chunk.source == *source && !visit(key.value().1, value.value().len(), document, chunk) {
            break;
        }
    }
    Ok(())
}

/// Whether the shadow `shadow` holds, as `txn` has it, a chunk of `source` made from the version `version` under the
/// configuration `fingerprint`. A chunk with no fingerprint is current by its version.
fn has_a_current_chunk_in(
    txn: &crate::engine::WriteTxn<'_>,
    shadow: CollectionId,
    source: &DocId,
    version: Hlc,
    fingerprint: u64,
) -> Result<bool> {
    let docs = txn.open_table(tables::DOCS)?;
    let mut found = false;
    visit_run(&docs, shadow, source, |_, _, _, chunk| {
        found =
            chunk.source_hlc == version && chunk.config.is_none_or(|config| config == fingerprint);
        !found
    })?;
    Ok(found)
}

/// Whether the shadow `shadow` holds, as `txn` has it, any chunk of `source`.
fn holds_a_chunk_in(
    txn: &crate::engine::WriteTxn<'_>,
    shadow: CollectionId,
    source: &DocId,
) -> Result<bool> {
    let docs = txn.open_table(tables::DOCS)?;
    let mut found = false;
    visit_run(&docs, shadow, source, |_, _, _, _| {
        found = true;
        false
    })?;
    Ok(found)
}

impl Engine {
    /// [`chunk_source_is_history`] over what is committed, counting a refusal: for a row about to be taken into the
    /// standing shadow `shadow`.
    pub(crate) fn refuses_chunk_of_history(
        &self,
        shadow: &CollectionMeta,
        body: &[u8],
    ) -> Result<bool> {
        if kimmy_core::vector_meta::base_name(&shadow.name).is_none() {
            return Ok(false);
        }
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let dropped = txn.open_table(tables::COLLECTIONS_DROPPED)?;
        let history = chunk_source_is_history(&collections, &dropped, shadow, body)?;
        if history {
            self.count_vector_source_refusals(1);
        }
        Ok(history)
    }

    /// [`Self::refuses_chunk_of_history`] as the writer `txn` sees it, for a row judged inside the transaction that
    /// would take it, which can already hold what moved the bound.
    pub(crate) fn refuses_chunk_of_history_in(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        shadow: &CollectionMeta,
        body: &[u8],
    ) -> Result<bool> {
        if kimmy_core::vector_meta::base_name(&shadow.name).is_none() {
            return Ok(false);
        }
        let history = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let dropped = txn.open_table(tables::COLLECTIONS_DROPPED)?;
            chunk_source_is_history(&collections, &dropped, shadow, body)?
        };
        if history {
            self.count_vector_source_refusals(1);
        }
        Ok(history)
    }

    /// What an answer of **history** leaves behind for a vector shadow that was not made (ADR-231): a drop record
    /// under the shadow's id. A later vector row names the shadow by its id alone, and with no record there it would
    /// stop the batch as for a collection this member knows nothing of.
    ///
    /// `created` is the stamp of what was refused, a creation or a configuration. Nothing is written where the shadow
    /// stands, or where nothing about the parent covers `created`, so any route may ask after any answer. **The
    /// record is of what made it history, never of the refused entry** (a record is a drop, and drops travel): the
    /// parent's drop record or its database's, or, for the parent's floor, which is a time, the parent's drop record
    /// at that time where one is held and otherwise a stamp with no origin built from it. The latest of those; an
    /// older record under a floor taken later from a page would stop short of it. A record already at or above it is
    /// kept.
    pub(crate) fn record_a_shadow_refused_as_history(
        &self,
        db: &str,
        shadow: &str,
        created: Hlc,
    ) -> Result<()> {
        let Some(base) = kimmy_core::vector_meta::base_name(shadow) else {
            return Ok(());
        };
        let floor = {
            let txn = self.db().begin_read()?;
            let collections = txn.open_table(tables::COLLECTIONS)?;
            if collections.get((db, shadow))?.is_some() {
                return Ok(());
            }
            match collections.get((db, base))? {
                Some(row) => {
                    serde_json::from_slice::<CollectionMeta>(row.value())?.floor_in_force()
                }
                None => None,
            }
        };
        let record = self.collection_dropped_at(CollectionId::derive(db, base))?;
        let by_floor = floor.map(|floor| {
            record
                .filter(|record| record.hlc == floor)
                .unwrap_or_else(|| Stamp::new(floor, NodeId::from_bytes([0; 16]), Epoch::ZERO))
        });
        let made_it_history =
            [record, self.database_dropped_at(db)?, by_floor].into_iter().flatten().max();
        match made_it_history.filter(|at| created <= at.hlc) {
            Some(at) => self.record_ids_at(&[CollectionId::derive(db, shadow)], at),
            None => Ok(()),
        }
    }

    /// What follows the removal of chunks of the document `source`, made from what a bound ended, in the
    /// transaction that removed them. Where the document is live: a vector the server makes is marked to be made
    /// again where none that is current is left; a client's is counted and logged, since only the client can write it
    /// again, and the document has none until it does.
    pub(crate) fn after_chunks_removed_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        parent: &CollectionMeta,
        source: &DocId,
    ) -> Result<()> {
        let Some(config) = parent.vector.as_ref() else {
            return Ok(());
        };
        if config.provider.embeds_server_side() {
            return self.mark_if_left_without_a_vector_in_txn(txn, parent, source);
        }
        let shadow =
            CollectionId::derive(&parent.db, &kimmy_core::vector_meta::shadow_name(&parent.name));
        // Once, by the removal that leaves it with none: a client's set can be removed over more than one commit.
        if live_stamp_in(txn, parent, source)?.is_some() && !holds_a_chunk_in(txn, shadow, source)?
        {
            self.count_client_vectors_removed();
            tracing::info!(
                db = %parent.db,
                collection = %parent.name,
                id = %source,
                "removed a client's vectors that were made from what a drop of the collection removed; the \
                 document has no vector until the client writes it again"
            );
        }
        Ok(())
    }

    /// **The store leaves the mark that brings a document back (ADR-231).** Where the server makes `parent`'s
    /// vectors and `source` is live and holds no current chunk, mark the collection to be scanned, in `txn`. It is
    /// asked wherever the store changes what a vector of the document would be made from, or removes one, **and no
    /// entry will wake the embedding worker for the document:** a chunk removed, a sweep's thinning, and a field
    /// apply that writes the row and gives the entry naming the document no new place in this member's log.
    pub(crate) fn mark_if_left_without_a_vector_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        parent: &CollectionMeta,
        source: &DocId,
    ) -> Result<()> {
        let Some(config) =
            parent.vector.as_ref().filter(|config| config.provider.embeds_server_side())
        else {
            return Ok(());
        };
        let Some(stamp) = live_stamp_in(txn, parent, source)? else {
            return Ok(());
        };
        let shadow =
            CollectionId::derive(&parent.db, &kimmy_core::vector_meta::shadow_name(&parent.name));
        if !has_a_current_chunk_in(txn, shadow, source, stamp.hlc, config.fingerprint())? {
            crate::vectors::mark_for_rescan_in_txn(txn, parent.id, false)?;
        }
        Ok(())
    }

    /// Whether a client's read of `db.name` by its name is to wait (ADR-231): it is a vector shadow whose row says it
    /// still owes the walk over what its vectors were made from, or whose collection does not stand here. **Both are
    /// read in one transaction,** so the two are of one moment: read apart, a row with no mark because there is no
    /// collection yet can be followed by a collection that is there, over a chunk the walk has not reached, and a
    /// collection that stands by a shadow left with none. `false` for a name that is no shadow's, and where no shadow
    /// is held, which is for the caller's resolve to answer.
    pub fn vector_shadow_is_unsettled(&self, db: &str, name: &str) -> Result<bool> {
        let Some(base) = kimmy_core::vector_meta::base_name(name) else {
            return Ok(false);
        };
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let Some(row) = collections.get((db, name))? else {
            return Ok(false);
        };
        let shadow = serde_json::from_slice::<CollectionMeta>(row.value())?;
        #[cfg(test)]
        door_seam::between_the_reads();
        Ok(shadow.source_walk_owed.is_some() || collections.get((db, base))?.is_none())
    }

    /// The stored record of `id`, read once: its stamp, its document and the oldest cell of it that a vector over
    /// `paths` reads. `None` where no record is held. **A vector's text, `source_hlc` and `source_oldest` all come from
    /// one such read,** or they can be of three states.
    pub fn read_source(
        &self,
        coll: &CollectionMeta,
        id: &DocId,
        paths: &[String],
    ) -> Result<Option<SourceRead>> {
        let key = crate::docs::doc_key(id)?;
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else {
            return Ok(None);
        };
        let (record, oldest) = match coll.merge_policy {
            MergePolicy::Document => {
                let record = codec::decode_doc_record(raw.value())?;
                let oldest = Some(record.stamp.hlc);
                (record, oldest)
            }
            MergePolicy::Field => {
                let record = codec::decode_doc_record_with_meta(raw.value())?;
                let state = field_write::load(record.meta.as_deref())?;
                let oldest = source_oldest(&state, paths);
                (record, oldest)
            }
        };
        let document = record.document()?;
        Ok(Some(SourceRead { stamp: record.stamp, document, oldest }))
    }

    /// Whether the chunk `record`, of the shadow `shadow`, was made from what its parent's bound has ended: the test
    /// every route that brings or keeps a chunk asks, as one read. The embedding worker asks it before a provider call,
    /// so that removed text is not sent.
    pub fn vector_source_is_history(
        &self,
        shadow: &CollectionMeta,
        oldest: Option<Hlc>,
    ) -> Result<bool> {
        let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
            return Ok(false);
        };
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let dropped = txn.open_table(tables::COLLECTIONS_DROPPED)?;
        Ok(source_is_history(oldest, bound_in(&collections, &dropped, &shadow.db, base)?))
    }
}

/// Test-only: how many rows [`has_a_current_chunk_in`] has read on this thread. Where it ends is not seen in its
/// answer, only in what it reads, under the writer.
#[cfg(test)]
pub(crate) mod run_rows {
    use std::cell::Cell;

    thread_local! {
        static COUNT: Cell<usize> = const { Cell::new(0) };
    }

    pub(crate) fn note() {
        COUNT.with(|c| c.set(c.get() + 1));
    }

    pub(crate) fn count() -> usize {
        COUNT.with(Cell::get)
    }
}

/// Test-only: run something between [`Engine::vector_shadow_is_unsettled`]'s read of the shadow's row and what it asks
/// of the parent. Its answer is of one moment, which only a change made there can show.
#[cfg(test)]
pub(crate) mod door_seam {
    use std::cell::RefCell;

    thread_local! {
        static HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
    }

    pub(crate) fn run_between_the_next_reads(hook: impl FnOnce() + 'static) {
        HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
    }

    pub(crate) fn between_the_reads() {
        if let Some(hook) = HOOK.with(|slot| slot.borrow_mut().take()) {
            hook();
        }
    }
}

#[cfg(test)]
mod tests {
    //! What `source_oldest` counts (ADR-231). The states are built with the merge state's own writer, each write at
    //! a time of the test's choosing: [`OLD`] is at or below [`BOUND`], [`NEW`] above it.

    use kimmy_core::merge_state::{JoinOptions, MStamp, Path, Value, Writer, WriterId, join};

    use super::*;

    const FIRST: u64 = 500;
    const OLD: u64 = 1_000;
    const BOUND: u64 = 2_000;
    const NEW: u64 = 3_000;

    fn options() -> JoinOptions {
        JoinOptions::new(1_000_000, i64::MAX).unwrap()
    }

    fn writer(name: u8) -> Writer {
        let id = WriterId { node: NodeId::from_bytes([name; 16]), epoch: Epoch::ZERO };
        Writer::new(id, options())
    }

    /// The stamps of one write at the time `ms`, as many as it asks for.
    fn at(writer: &Writer, ms: u64) -> impl FnMut() -> MStamp + use<> {
        let (id, mut count) = (writer.id, 0);
        move || {
            count += 1;
            MStamp { hlc: Hlc::new(ms, count), writer: id }
        }
    }

    fn path(dotted: &str) -> Path {
        Path::new(dotted.split('.')).unwrap()
    }

    fn text(value: &str) -> Value {
        Value::String(value.into())
    }

    fn inserted(writer: &mut Writer, ms: u64, fields: &[(&str, Value)]) {
        let fields: Vec<(Path, Value)> =
            fields.iter().map(|(name, value)| (path(name), value.clone())).collect();
        let mut stamp = at(writer, ms);
        writer.insert_stamped(&fields, &mut stamp).unwrap().expect("premise: the insert");
    }

    fn set(writer: &mut Writer, ms: u64, field: &str, value: &str) {
        let mut stamp = at(writer, ms);
        writer.write_set_stamped(&path(field), text(value), &mut stamp).unwrap().expect("premise");
    }

    /// Whether what is counted under `paths` is at or below the bound; `None` where nothing is counted.
    fn below_the_bound(state: &MergeState, paths: &[&str]) -> Option<bool> {
        let paths: Vec<String> = paths.iter().map(ToString::to_string).collect();
        oldest_counted_cell(state, &paths).map(|oldest| oldest <= Hlc::new(BOUND, 0))
    }

    /// The cells of `state` at or below the bound, by path, `_id` apart.
    fn old_cells(state: &MergeState) -> Vec<String> {
        let bound = Hlc::new(BOUND, 0);
        let registers = state
            .regs
            .iter()
            .filter(|(_, register)| register.stamp.hlc <= bound)
            .map(|((_, path), _)| path.segments().join("."));
        let slots = state
            .slots
            .iter()
            .filter(|(_, slot)| slot.stamp.hlc <= bound)
            .map(|((_, path, _, _), _)| format!("slot {}", path.segments().join(".")));
        registers.chain(slots).filter(|path| path != "_id").collect()
    }

    /// A cell above a field's path can supply its text: an array is one register, and a path is read through it.
    #[test]
    fn a_cell_above_a_fields_path_is_counted() {
        let mut w = writer(1);
        let held = Value::Array(vec![Value::Document(vec![("b".into(), text("old"))])]);
        inserted(&mut w, OLD, &[("_id", Value::Int64(1)), ("a", held)]);
        set(&mut w, NEW, "tag", "new");
        assert_eq!(old_cells(&w.state), ["a"], "premise: the one old cell is at `a`");
        assert_eq!(below_the_bound(&w.state, &["a.b"]), Some(true), "CLAIM");
    }

    /// A cell at the path itself is counted.
    #[test]
    fn a_cell_at_a_fields_path_is_counted() {
        let mut w = writer(1);
        inserted(&mut w, OLD, &[("_id", Value::Int64(1)), ("text", text("old"))]);
        set(&mut w, NEW, "tag", "new");
        assert_eq!(old_cells(&w.state), ["text"], "premise");
        assert_eq!(below_the_bound(&w.state, &["text"]), Some(true), "CLAIM");
    }

    /// A cell below a field's path makes the field a map. It is counted although a newer string hides it: the writer of
    /// the string never saw it, so unset nothing. Where in doubt this counts.
    #[test]
    fn a_cell_below_a_fields_path_is_counted_though_it_is_hidden() {
        let mut older = writer(1);
        inserted(&mut older, FIRST, &[("_id", Value::Int64(1))]);
        let mut newer = Writer::from_state(writer(2).id, older.state.clone(), options());
        set(&mut older, OLD, "a.x", "old");
        set(&mut newer, NEW, "a", "new");
        let (state, _) = join(&older.state, &newer.state, &options());
        assert!(old_cells(&state).contains(&"a.x".to_string()), "premise: the child is held");
        assert_eq!(below_the_bound(&state, &["a"]), Some(true), "CLAIM");
    }

    /// With no counted cell there is no oldest one, and a row that says so is history under no bound. A server-made
    /// vector of such a state carries that; a client's carries the stamp of the document's life.
    #[test]
    fn a_state_with_no_counted_cell_gives_a_servers_vector_no_oldest_and_a_clients_its_lifes() {
        let mut server = writer(1);
        inserted(&mut server, OLD, &[("_id", Value::Int64(1)), ("tag", text("old"))]);
        let mut clients = writer(1);
        inserted(&mut clients, OLD, &[("_id", Value::Int64(1))]);
        let found = (
            oldest_counted_cell(&server.state, &["a".to_string()]),
            oldest_counted_cell(&clients.state, &[]),
        );
        assert_eq!(found, (None, None), "CLAIM: nothing is counted");
        let filled =
            (source_oldest(&server.state, &["a".to_string()]), source_oldest(&clients.state, &[]));
        assert_eq!(
            filled,
            (None, Some(Hlc::new(OLD, 1))),
            "CLAIM: a server's vector carries none, a client's the life's stamp"
        );
        assert_eq!(
            (
                source_is_history(filled.1, Some(Hlc::new(BOUND, 0))),
                source_is_history(filled.1, Some(Hlc::new(FIRST, 0))),
            ),
            (true, false),
            "CLAIM: which is history under a bound at or above the life, and under none below it"
        );
        let latest = Some(Hlc::new(u64::MAX >> 16, 0));
        assert!(!source_is_history(None, latest), "CLAIM: and none is below no bound");
    }

    /// Two members that each made a deleted `_id` again leave two lives alive: the older one's stamp is a client's.
    #[test]
    fn of_two_lives_of_no_counted_cell_a_clients_vector_carries_the_olders_stamp() {
        let id = [("_id", Value::Int64(1))];
        let mut older = writer(1);
        inserted(&mut older, FIRST, &id);
        let mut stamp = at(&older, FIRST + 1);
        older.write_delete_stamped(&mut stamp).unwrap().expect("premise: the delete");
        let mut newer = Writer::from_state(writer(2).id, older.state.clone(), options());
        inserted(&mut older, OLD, &id);
        inserted(&mut newer, NEW, &id);
        let (state, _) = join(&older.state, &newer.state, &options());
        assert_eq!(state.alive(&options()).len(), 2, "premise: both lives stand");
        assert_eq!(oldest_counted_cell(&state, &[]), None, "premise: and no cell is counted");
        assert_eq!(source_oldest(&state, &[]), Some(Hlc::new(OLD, 1)), "CLAIM");
    }

    /// A record carries the stamp of the newest write merged into it, which can be one that left nothing: here a write
    /// to a life that a delete had ended. A floor judges the document by its life, so that is what a client's vector
    /// carries, and not the record's stamp.
    #[test]
    fn a_clients_read_of_a_document_of_its_id_alone_gives_its_lifes_stamp_not_the_records() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let a = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let b = Engine::open(&other.path().join("kimmy.redb")).unwrap();
        let coll = a.create_collection_with_policy("shop", "f", MergePolicy::Field, None).unwrap();
        let id = DocId::Int64(1);
        let later = || std::thread::sleep(std::time::Duration::from_millis(5));
        a.insert(&coll, bson::doc! { "_id": 1_i64 }).unwrap();
        let everything = |from: &Engine| {
            from.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap().entries
        };
        b.apply_batch(&everything(&a)).unwrap();
        later();
        a.delete(&coll, &id).unwrap();
        a.insert(&coll, bson::doc! { "_id": 1_i64 }).unwrap();
        let the_life_is_made = a.next_stamp().hlc;
        later();
        let on_b = b.get_collection("shop", "f").unwrap();
        b.replace(&on_b, &id, bson::doc! { "a": "late" }, false).unwrap();
        a.apply_batch(&everything(&b)).unwrap();
        let read = a.read_source(&coll, &id, &[]).unwrap().expect("premise: the record");
        assert_eq!(read.document, Some(bson::doc! { "_id": 1_i64 }), "premise: nothing of it");
        assert!(
            read.stamp.hlc > the_life_is_made,
            "premise: and the record is stamped above the life: {read:?} {the_life_is_made:?}"
        );
        assert!(
            read.oldest.is_some_and(|oldest| oldest < the_life_is_made),
            "CLAIM: the life's stamp: {read:?} {the_life_is_made:?}"
        );
    }

    /// A field the configuration does not read is not counted for a server-made vector. A client's vector can be made
    /// of any field, so every cell is counted for it, `_id` apart.
    #[test]
    fn only_what_a_configuration_reads_is_counted_and_every_cell_for_a_clients() {
        let mut w = writer(1);
        inserted(&mut w, OLD, &[("_id", Value::Int64(1)), ("c", text("old"))]);
        set(&mut w, NEW, "a", "new");
        assert_eq!(old_cells(&w.state), ["c"], "premise");
        assert_eq!(
            (below_the_bound(&w.state, &["a"]), below_the_bound(&w.state, &[])),
            (Some(false), Some(true)),
            "CLAIM: of `a`, nothing old; of every field, the old one"
        );
    }

    /// `_id` is never taken by a floor, so it is never what makes a vector old.
    #[test]
    fn the_id_is_not_counted() {
        let mut w = writer(1);
        inserted(&mut w, FIRST, &[("_id", Value::Int64(1))]);
        set(&mut w, NEW, "a", "new");
        assert_eq!(below_the_bound(&w.state, &[]), Some(false), "CLAIM");
    }

    /// A counter's slot is a cell as a register is.
    #[test]
    fn a_counter_slot_is_counted() {
        let mut w = writer(1);
        inserted(&mut w, FIRST, &[("_id", Value::Int64(1))]);
        let mut stamp = at(&w, OLD);
        w.write_inc_stamped(&path("n"), 1, &mut stamp).unwrap().expect("premise: the increment");
        set(&mut w, NEW, "text", "new");
        assert_eq!(old_cells(&w.state), ["slot n"], "premise: the one old cell is a slot");
        assert_eq!(
            (below_the_bound(&w.state, &["text", "n"]), below_the_bound(&w.state, &[])),
            (Some(true), Some(true)),
            "CLAIM"
        );
    }

    /// No delete is counted: no stored state holds a dead life with a cell, so a floor that takes a delete out brings
    /// no text back. Read from a stored record, under both merge policies; under `document` the count is the version.
    #[test]
    fn a_delete_is_not_counted_and_a_documents_count_is_its_version() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let field =
            engine.create_collection_with_policy("shop", "f", MergePolicy::Field, None).unwrap();
        let id = DocId::Int64(1);
        engine.insert(&field, bson::doc! { "_id": 1_i64, "a": "old" }).unwrap();
        engine.delete(&field, &id).unwrap();
        let deleted = engine.read_source(&field, &id, &[]).unwrap().expect("premise").stamp.hlc;
        std::thread::sleep(std::time::Duration::from_millis(5));
        engine.insert(&field, bson::doc! { "_id": 1_i64, "a": "new" }).unwrap();
        for paths in [vec!["a".to_string()], Vec::new()] {
            let read = engine.read_source(&field, &id, &paths).unwrap().expect("premise");
            assert!(
                read.oldest.is_some_and(|oldest| oldest > deleted),
                "CLAIM: what is counted is above the delete: {read:?} {deleted:?}"
            );
        }
        let plain = engine.create_collection("shop", "d").unwrap();
        engine.insert(&plain, bson::doc! { "_id": 1_i64, "a": "old" }).unwrap();
        engine.replace(&plain, &id, bson::doc! { "a": "old", "b": "new" }, false).unwrap();
        let read = engine.read_source(&plain, &id, &["a".to_string()]).unwrap().expect("premise");
        assert_eq!(read.oldest, Some(read.stamp.hlc), "CLAIM: under `document`, the version");
    }
}
