//! The collector of empty sets of vector collections.
//!
//! An empty set is the record a delete leaves where a document's vectors were. It stands until a retention pass removes
//! it, and **a pass removes an empty set of a vector collection whose set id is below the pass's cutoff, judged by the
//! set id and never by the row's stamp, and only an empty set**: a set of chunks is never this collector's, whatever its
//! id.
//!
//! - **One removal, one record.** Each removal goes through the one function that removes a vector row and says why
//!   ([`Engine::remove_vector_rows_in`]), so it is named in the record of its transaction and document with the empty set
//!   kept whole (a rewind to before it puts it back), and the collection's stream mark is raised in the commit, as for
//!   any removal that leaves a key empty. It writes **no oplog entry and no embedding mark**: it removes what a delete
//!   already said, and no member is told anything new.
//! - **It raises the cutoff of the doors** ([`crate::empty_cutoff`]) to the highest set id it removed in the transaction,
//!   and nothing else raises it. Never to the pass's cutoff: a cutoff is a time, and a pass under a clock that is ahead
//!   would otherwise refuse every empty set made with the time right.
//! - **Short commits, no writer for the scan.** The scan reads under a read transaction, at most
//!   [`EMPTY_SET_SCAN_BUDGET`] rows of the vector collections per pass, a chunk of [`EMPTY_SET_SCAN_CHUNK`] rows at a
//!   time, and resumes where it stopped at the next pass. What it found is removed in a retention write, re-read under
//!   it: a row that is no longer the same empty set is left. A pass that finds nothing takes no writer.

use std::collections::BTreeMap;

use kimmy_core::{CollectionId, DocId, Hlc, Stamp, VectorRecord};
use redb::{ReadableDatabase, ReadableTable};
use tracing::warn;

use crate::engine::{Engine, WriterHolder};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;
use crate::walk::WalkScope;

/// Rows of the vector collections one pass visits, under read transactions.
pub const EMPTY_SET_SCAN_BUDGET: usize = 100_000;

/// Rows visited, and empty sets removed, by one transaction of the scan.
pub const EMPTY_SET_SCAN_CHUNK: usize = 1_000;

/// What one chunk of the scan found.
struct Scanned {
    /// The empty sets below the cutoff.
    found: Vec<Found>,
    /// The last row it visited.
    last: Option<(u64, Vec<u8>)>,
    /// Whether the collections are walked to the end.
    exhausted: bool,
    /// How many rows it visited.
    seen: usize,
}

/// An empty set the scan found, as it was when seen.
struct Found {
    shadow: u64,
    source: DocId,
    key: Vec<u8>,
    stamp: Stamp,
}

impl Engine {
    /// Remove the empty sets of the vector collections whose set id is below `cutoff`, as one retention pass does, and
    /// raise the cutoff of the doors to the highest id removed. Returns how many it removed.
    pub(crate) fn collect_empty_sets(&self, cutoff: Hlc) -> Result<usize> {
        self.collect_empty_sets_within(cutoff, EMPTY_SET_SCAN_BUDGET, EMPTY_SET_SCAN_CHUNK)
    }

    /// [`Self::collect_empty_sets`] with the scan budget and the chunk as parameters, so a test can see a scan stop and
    /// resume without a collection of a hundred thousand rows.
    pub(crate) fn collect_empty_sets_within(
        &self,
        cutoff: Hlc,
        budget: usize,
        chunk: usize,
    ) -> Result<usize> {
        let shadows = self.shadows_with_a_parent()?;
        if shadows.is_empty() {
            return Ok(0);
        }
        let mut cursor = self.empty_set_scan_cursor();
        let mut visited = 0usize;
        let mut removed = 0usize;
        loop {
            // Retention serves no client: its walks end at the signal, and the next pass finds the same garbage.
            self.check_walk(WalkScope::Background)?;
            let scanned = self.scan_for_empty_sets(&shadows, cutoff, cursor.as_ref(), chunk)?;
            visited += scanned.seen;
            removed += self.remove_empty_sets(&shadows, &scanned.found, cutoff)?;
            if scanned.exhausted {
                cursor = None;
                break;
            }
            cursor = scanned.last;
            if visited >= budget {
                break;
            }
        }
        self.set_empty_set_scan_cursor(cursor);
        Ok(removed)
    }

    /// The vector collections whose parent stands, by id: a shadow with no parent is a drop's to remove.
    fn shadows_with_a_parent(&self) -> Result<BTreeMap<u64, CollectionMeta>> {
        let all = self.all_collections()?;
        let mut shadows = BTreeMap::new();
        for shadow in &all {
            if !kimmy_core::vector_meta::is_shadow(&shadow.name) {
                continue;
            }
            let Some(base) = kimmy_core::vector_meta::base_name(&shadow.name) else {
                continue;
            };
            if all.iter().any(|parent| parent.db == shadow.db && parent.name == base) {
                shadows.insert(shadow.id.0, shadow.clone());
            }
        }
        Ok(shadows)
    }

    /// One chunk of the scan, in a read transaction: the rows of the vector collections after `cursor`, at most
    /// `chunk` visited (in a pass, [`EMPTY_SET_SCAN_CHUNK`]), and the empty sets among them whose set id is below
    /// `cutoff`. Returns what it found, the last row it visited, whether the collections are walked to the end, and how
    /// many rows it visited.
    fn scan_for_empty_sets(
        &self,
        shadows: &BTreeMap<u64, CollectionMeta>,
        cutoff: Hlc,
        cursor: Option<&(u64, Vec<u8>)>,
        chunk: usize,
    ) -> Result<Scanned> {
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        let mut found = Vec::new();
        let mut last = None;
        let mut seen = 0usize;
        for (id, shadow) in shadows {
            let after = match cursor {
                Some((at, _)) if at > id => continue,
                Some((at, key)) if at == id => Some(key.as_slice()),
                _ => None,
            };
            for row in docs.range(crate::engine::doc_range_after(shadow.id, after))? {
                let (key, value) = row?;
                let doc_key = key.value().1;
                last = Some((*id, doc_key.to_vec()));
                seen += 1;
                match crate::codec::decode_doc_record(value.value()) {
                    Ok(record) if !record.deleted => {
                        if let Some((source, set)) = empty_set_of(&record.body)
                            && set < cutoff
                        {
                            found.push(Found {
                                shadow: *id,
                                source,
                                key: doc_key.to_vec(),
                                stamp: record.stamp,
                            });
                        }
                    }
                    Ok(_) => {}
                    Err(_) => warn!("undecodable document record retained"),
                }
                if found.len() >= chunk || seen >= chunk {
                    return Ok(Scanned { found, last, exhausted: false, seen });
                }
            }
        }
        Ok(Scanned { found, last, exhausted: true, seen })
    }

    /// Remove what a scan found, re-read under the writer, in one retention commit, and raise the cutoff of the doors to
    /// the highest id removed in it. Nothing found takes no writer.
    fn remove_empty_sets(
        &self,
        shadows: &BTreeMap<u64, CollectionMeta>,
        found: &[Found],
        cutoff: Hlc,
    ) -> Result<usize> {
        if found.is_empty() {
            return Ok(0);
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        let mut removed = 0usize;
        let mut highest: Option<Hlc> = None;
        let mut touched: Vec<CollectionId> = Vec::new();
        for seen in found {
            let Some(shadow) = shadows.get(&seen.shadow) else {
                continue;
            };
            let held = self.read_run_in(&txn, shadow, &seen.source)?;
            // The row the scan saw and no other: the same key, the same stamp, still an empty set below the cutoff.
            let doomed: Vec<&crate::vector_set::RunRow> = held
                .rows
                .iter()
                .filter(|row| {
                    row.named
                        && row.key == seen.key
                        && row.stamp == seen.stamp
                        && row
                            .record
                            .as_ref()
                            .is_some_and(|record| record.is_empty_set() && record.set < cutoff)
                })
                .collect();
            let gone = self.remove_vector_rows_in(
                &txn,
                shadow,
                &seen.source,
                crate::vector_removal::Cause::ThisWrite,
                doomed.iter().copied(),
            )?;
            for row in doomed.iter().filter(|row| gone.contains(&row.key)) {
                if let Some(record) = &row.record {
                    highest = Some(highest.map_or(record.set, |held| held.max(record.set)));
                }
                removed += 1;
            }
            if !gone.is_empty() && !touched.contains(&shadow.id) {
                touched.push(shadow.id);
            }
        }
        let Some(highest) = highest else {
            return Ok(0);
        };
        crate::empty_cutoff::raise_in_txn(&txn, highest)?;
        // The keys are empty now: the index's ids moved, and the index is told when the commit has landed.
        crate::vectors::bump_vector_renames(&txn, &touched)?;
        for shadow in &touched {
            txn.note_vector_rows_removed(*shadow);
        }
        txn.commit()?;
        Ok(removed)
    }
}

/// The source and the set id of a stored body that is an empty set: a vector record with no vector. Read from the raw
/// document, so that a row that is not one costs no decode of its vector.
fn empty_set_of(body: &[u8]) -> Option<(DocId, Hlc)> {
    let raw = bson::RawDocument::from_bytes(body).ok()?;
    match raw.get("vector").ok()?? {
        bson::raw::RawBsonRef::Array(vector) if vector.into_iter().next().is_none() => {}
        _ => return None,
    }
    let record = bson::deserialize_from_slice::<VectorRecord>(body).ok()?;
    record.is_empty_set().then_some((record.source, record.set))
}
