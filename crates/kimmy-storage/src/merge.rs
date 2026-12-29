//! Writing a computed set of documents into a collection — what `$merge` and
//! `$out` do once a pipeline has produced them (ADR-255).
//!
//! # One write path
//!
//! Every document goes through the bodies an ordinary insert and an ordinary
//! replace use ([`Engine::insert_in_txn`] and [`Engine::replace_in_txn`]), so
//! the size and id caps, the unique and other indexes, the stamp, the oplog
//! entry and the change-stream publish are the ones a client write has. There
//! is no second implementation to keep in step with them.
//!
//! # Chunks, and what a failure leaves
//!
//! The documents are written in transactions of at most
//! [`Engine::multi_chunk_docs`], or fewer where those that change a stored one, or the index entries, are large
//! ([`crate::engine::WriteTxn::ends_a_commit`]), the way a `multi` update is: a failure aborts
//! the chunk it is in and leaves the earlier ones committed, published and
//! replicating. Once one chunk has committed the request goes on waiting for
//! the writer without a budget, and any failure after it is
//! [`StorageError::PartiallyApplied`] carrying what had landed (ADR-192). It is
//! **not atomic**, and cannot be: a single transaction over a pipeline's whole
//! output would hold the single writer for as long as the output is long.
//!
//! # Why the key is `_id`
//!
//! A match is by `_id`, decided inside the write transaction against the
//! stored document. The store has no enforced uniqueness on any other key
//! across members (ADR-006), so two members merging on another key at the same
//! time would each find nothing and each insert. `_id` is the one key the
//! storage layer itself keeps unique per member and converges per document.

use bson::Document;
use kimmy_core::{DocId, OplogEntry};
use redb::ReadableTable;

use crate::docs::{doc_key, extract_id};
use crate::engine::WriterHolder;
use crate::error::{Result, StorageError};
use crate::index;
use crate::meta::CollectionMeta;
use crate::{Engine, ID_FIELD, codec, tables};

/// What a document that matches a stored one (by `_id`) does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhenMatched {
    /// The stored document is replaced whole; its `_id` is kept.
    Replace,
    /// The incoming document's top-level fields are laid over the stored one:
    /// fields only the stored document has are kept, the others overwritten.
    Merge,
    /// The stored document is left alone.
    KeepExisting,
}

/// How a computed document is written.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SinkMode {
    /// Insert every document; one whose `_id` is already stored fails the
    /// chunk it is in. A duplicate `_id` among the documents is refused before
    /// anything is written.
    Insert,
    /// Match each document to the stored one with its `_id`. A document with no
    /// `_id` cannot match.
    Merge { when_matched: WhenMatched, insert_unmatched: bool },
}

/// What a write did, by the decision taken for each document.
///
/// These count decisions, not changed bytes: a document merged over a stored
/// one that already held its values is `merged` all the same, so
/// `matched == replaced + merged + kept` always holds.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SinkCounts {
    pub matched: u64,
    pub inserted: u64,
    pub replaced: u64,
    pub merged: u64,
    pub kept: u64,
    pub discarded: u64,
}

impl SinkCounts {
    fn add(&mut self, other: &SinkCounts) {
        self.matched += other.matched;
        self.inserted += other.inserted;
        self.replaced += other.replaced;
        self.merged += other.merged;
        self.kept += other.kept;
        self.discarded += other.discarded;
    }
}

/// The answer of [`Engine::write_documents`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SinkOutcome {
    pub counts: SinkCounts,
    /// Write transactions that committed something. A chunk that wrote nothing
    /// (everything kept, discarded or unchanged) commits nothing.
    pub commits: u64,
}

impl Engine {
    /// Write `docs` into `coll` as `mode` says, in chunks of up to
    /// [`Engine::multi_chunk_docs`] documents; see the module documentation.
    pub fn write_documents(
        &self,
        coll: &CollectionMeta,
        docs: Vec<Document>,
        mode: SinkMode,
    ) -> Result<SinkOutcome> {
        self.check_output_ids(&docs)?;
        self.check_output_validation(coll, &docs, mode)?;
        self.check_output_indexes(coll, &docs, mode)?;
        if mode == SinkMode::Insert {
            refuse_duplicate_ids(&docs)?;
        }
        let chunk = self.multi_chunk_docs();
        let mut outcome = SinkOutcome::default();
        let mut rest = docs.into_iter();
        loop {
            if rest.as_slice().is_empty() {
                return Ok(outcome);
            }
            #[cfg(test)]
            if outcome.commits > 0 {
                crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::BetweenChunks);
            }
            // The request's deadline (ADR-266) is looked at before the first chunk and
            // not after it: a request that has written something keeps going (ADR-192),
            // so from the second chunk on the deadline is set aside. A stop before the
            // first commit is a failure of the first chunk and writes nothing.
            let _suspended = (outcome.commits > 0).then(kimmy_core::deadline::Deadline::suspend);
            let written = kimmy_core::deadline::check()
                .map_err(|e| (StorageError::from(e), 0))
                .and_then(|()| self.write_chunk(outcome.commits > 0, coll, &mut rest, chunk, mode));
            match written {
                Ok((counts, entries)) => {
                    outcome.counts.add(&counts);
                    if !entries.is_empty() {
                        outcome.commits += 1;
                        // Published per chunk, after its commit, as a
                        // multi update's are.
                        self.publish(entries);
                    }
                }
                Err((e, _)) if outcome.commits == 0 => return Err(e),
                Err((e, in_doubt)) => {
                    return Err(StorageError::PartiallyApplied {
                        applied: crate::Applied::Write {
                            counts: outcome.counts,
                            commits: outcome.commits,
                            in_doubt,
                        },
                        cause: Box::new(e),
                    });
                }
            }
        }
    }

    /// Refuse the whole output if any document's `_id` could not be stored: a
    /// type no `_id` may have, or one over the size cap. Every document is in
    /// memory before the first write, so a client error in the pipeline's own
    /// output is answered as one, with nothing written and, when the caller asks
    /// first, nothing created. A document with no `_id` is given one on insert.
    pub fn check_output_ids(&self, docs: &[Document]) -> Result<()> {
        let mut ticker = kimmy_core::deadline::Ticker::new();
        for doc in docs {
            ticker.tick()?;
            if let Some(value) = doc.get(ID_FIELD) {
                let id = DocId::try_from_bson(value)?;
                if self.caps_apply() {
                    kimmy_core::limits::check_id(&id)?;
                }
            }
        }
        Ok(())
    }

    /// Refuse the whole output before the first chunk when the target's validator
    /// (action `error`) would certainly refuse one of its documents, so a refused
    /// output writes nothing (ADR-257).
    ///
    /// **Only what is certain from the output alone.** A document `Insert` stores as
    /// it stands, and a `Replace` that also inserts the unmatched stores as it stands
    /// whether or not a document is there, so each is checked as an insert; under
    /// level `moderate` the second is not certain (a stored document that did not
    /// conform is replaced freely) and is left to the write. A `Merge` of a matched
    /// document is validated in its final form, the stored document with the incoming
    /// fields laid over it, inside the transaction that writes it (`write_one`, through
    /// `replace_in_txn`), where an earlier chunk has already committed, as for any
    /// other failure in a later chunk. Under `warn` nothing is refused and nothing
    /// is counted here: the write counts each warning once.
    fn check_output_validation(
        &self,
        coll: &CollectionMeta,
        docs: &[Document],
        mode: SinkMode,
    ) -> Result<()> {
        let Some(compiled) = self.validator_of(coll) else {
            return Ok(());
        };
        if compiled.action != kimmy_core::ValidationAction::Error {
            return Ok(());
        }
        let certain = match mode {
            SinkMode::Insert => true,
            SinkMode::Merge { when_matched: WhenMatched::Replace, insert_unmatched: true } => {
                compiled.level == kimmy_core::ValidationLevel::Strict
            }
            SinkMode::Merge { .. } => false,
        };
        if !certain {
            return Ok(());
        }
        let mut ticker = kimmy_core::deadline::Ticker::new();
        for doc in docs {
            ticker.tick()?;
            if doc.contains_key(ID_FIELD) {
                self.check_validation(coll, None, doc)?;
            } else {
                // The insert gives it an `_id` before the schema sees it.
                let mut probe = doc.clone();
                probe.insert(ID_FIELD, DocId::generate().to_bson());
                self.check_validation(coll, None, &probe)?;
            }
        }
        Ok(())
    }

    /// Refuse the whole output before the first chunk when one of the target's
    /// indexes cannot key one of its documents (ADR-258), so a refused output writes
    /// nothing and, when the caller asks first, creates nothing. A target that does
    /// not exist yet has no index and nothing to check.
    ///
    /// The refusal is the one the write gives, from the function `index::maintain`
    /// uses, naming the document by its `_id` and its place in the output.
    ///
    /// **Only what is certain from the output alone.** A document that is stored as
    /// it stands is checked as an insert: every document of `Insert`; of a `Merge`
    /// that inserts the unmatched, those the target holds no document for, and under
    /// `replace` the matched as well. A matched document under `merge` is stored in
    /// its final form, the stored document with the incoming fields laid over it,
    /// known only inside the transaction that writes it, and is left to the write
    /// (an earlier chunk has then committed, as for any other failure in a later
    /// chunk). A document repeating the `_id` of an earlier output document that
    /// the write inserts is matched by that insert, not an insert itself. A document that is kept, or discarded because it is unmatched, is
    /// never written and is not checked. Whether a document is matched is read
    /// here, ahead of the write; a writer that slips in between is an ordinary
    /// concurrent writer.
    pub fn check_output_indexes(
        &self,
        coll: &CollectionMeta,
        docs: &[Document],
        mode: SinkMode,
    ) -> Result<()> {
        if coll.indexes.is_empty() {
            return Ok(());
        }
        // Keys of the earlier output documents the write inserts: a later document
        // with one of them finds that insert in the same transaction, so it is
        // matched by it, as `stored_document` reads.
        let mut inserted = std::collections::HashSet::new();
        let mut ticker = kimmy_core::deadline::Ticker::new();
        for (position, doc) in docs.iter().enumerate() {
            ticker.tick()?;
            let certain = match mode {
                SinkMode::Insert => true,
                SinkMode::Merge { when_matched, insert_unmatched } => {
                    let replaces = when_matched == WhenMatched::Replace;
                    if replaces && insert_unmatched {
                        true
                    } else {
                        let key = match doc.get(ID_FIELD) {
                            Some(value) => Some(doc_key(&DocId::try_from_bson(value)?)?),
                            None => None,
                        };
                        let matched = match (&key, doc.get(ID_FIELD)) {
                            (Some(key), Some(value)) => {
                                inserted.contains(key)
                                    || self.get(coll, &DocId::try_from_bson(value)?)?.is_some()
                            }
                            _ => false,
                        };
                        if !matched && insert_unmatched {
                            inserted.extend(key);
                        }
                        if matched { replaces } else { insert_unmatched }
                    }
                }
            };
            if !certain {
                continue;
            }
            index::check_keyable(self, &coll.indexes, doc).map_err(|e| match e {
                StorageError::Core(kimmy_core::Error::InvalidQuery(message)) => {
                    StorageError::Core(kimmy_core::Error::InvalidQuery(format!(
                        "{message}; output document {position}"
                    )))
                }
                other => other,
            })?;
        }
        Ok(())
    }

    /// Refuse an output in which two documents carry one `_id`, as `write_documents`
    /// does before its first chunk; the caller runs it before creating a target.
    pub fn check_unique_output_ids(&self, docs: &[Document]) -> Result<()> {
        refuse_duplicate_ids(docs)
    }

    /// One transaction of [`Self::write_documents`], which takes up to `chunk` documents
    /// from `rest`, or fewer when they [end the commit](crate::engine::WriteTxn::ends_a_commit): the counts of the
    /// decisions taken and the entries to publish. A failure comes with the
    /// number of documents whose commit is in doubt, as in `modify_chunk`.
    fn write_chunk(
        &self,
        continuing: bool,
        coll: &CollectionMeta,
        rest: &mut std::vec::IntoIter<Document>,
        chunk: usize,
        mode: SinkMode,
    ) -> std::result::Result<(SinkCounts, Vec<OplogEntry>), (StorageError, u64)> {
        fn none(e: impl Into<StorageError>) -> (StorageError, u64) {
            (e.into(), 0)
        }
        let txn = if continuing {
            self.begin_write_continuing(WriterHolder::Bulk)
        } else {
            self.begin_write(WriterHolder::Bulk)
        }
        .map_err(none)?;

        let mut counts = SinkCounts::default();
        let mut entries = Vec::with_capacity(rest.len().min(chunk));
        for doc in rest.take(chunk) {
            if let Err(e) = self.write_one(&txn, coll, doc, mode, &mut counts, &mut entries) {
                txn.abort().map_err(none)?;
                return Err(none(e));
            }
            if txn.ends_a_commit() {
                break;
            }
        }
        if entries.is_empty() {
            // Nothing written: nothing to commit, mint or publish (ADR-208).
            txn.abort().map_err(none)?;
            return Ok((counts, entries));
        }
        match txn.commit() {
            Ok(()) => Ok((counts, entries)),
            Err(e @ StorageError::OutcomeUnknown(_)) => Err((e, entries.len() as u64)),
            Err(e) => Err(none(e)),
        }
    }

    fn write_one(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        coll: &CollectionMeta,
        doc: Document,
        mode: SinkMode,
        counts: &mut SinkCounts,
        entries: &mut Vec<OplogEntry>,
    ) -> Result<()> {
        let SinkMode::Merge { when_matched, insert_unmatched } = mode else {
            entries.push(self.insert_in_txn(txn, coll, doc)?.1);
            counts.inserted += 1;
            return Ok(());
        };
        let stored = match doc.get(ID_FIELD) {
            Some(value) => {
                let id = DocId::try_from_bson(value)?;
                stored_document(txn, coll, &id)?.map(|(stored, body)| (id, stored, body))
            }
            None => None,
        };
        let Some((id, stored, body)) = stored else {
            if insert_unmatched {
                entries.push(self.insert_in_txn(txn, coll, doc)?.1);
                counts.inserted += 1;
            } else {
                counts.discarded += 1;
            }
            return Ok(());
        };
        counts.matched += 1;
        let next = match when_matched {
            WhenMatched::KeepExisting => {
                counts.kept += 1;
                return Ok(());
            }
            WhenMatched::Replace => {
                drop(stored);
                counts.replaced += 1;
                doc
            }
            WhenMatched::Merge => {
                counts.merged += 1;
                // The write reads the document once more, so it is in memory as it was and as this leaves it.
                let admitted = self.admit_update(coll.merge_policy, &stored, body)?;
                let mut next = stored;
                for (field, value) in doc {
                    if field != ID_FIELD {
                        next.insert(field, value);
                    }
                }
                admitted.admit(self, &next)?;
                next
            }
        };
        let (_, entry) =
            self.replace_in_txn(txn, coll, &id, next, false, crate::docs::Condition::default())?;
        entries.extend(entry);
        Ok(())
    }
}

/// The live document with `id` and the length of its body, read in the write transaction so that an
/// earlier write of the same chunk is seen.
fn stored_document(
    txn: &crate::engine::WriteTxn<'_>,
    coll: &CollectionMeta,
    id: &DocId,
) -> Result<Option<(Document, usize)>> {
    let key = doc_key(id)?;
    let docs = txn.open_table(tables::DOCS)?;
    match docs.get((coll.id.0, key.as_slice()))? {
        Some(raw) => {
            let record = codec::decode_doc_record(raw.value())?;
            Ok(record.document()?.map(|doc| (doc, record.body.len())))
        }
        None => Ok(None),
    }
}

/// Two documents with one `_id` cannot both be inserted, and finding out in the
/// chunk that holds the second would leave the first one's chunk written.
fn refuse_duplicate_ids(docs: &[Document]) -> Result<()> {
    let mut seen = std::collections::HashSet::with_capacity(docs.len());
    let mut ticker = kimmy_core::deadline::Ticker::new();
    for (index, doc) in docs.iter().enumerate() {
        ticker.tick()?;
        if doc.get(ID_FIELD).is_none() {
            continue;
        }
        let id = extract_id(doc)?;
        if !seen.insert(doc_key(&id)?) {
            return Err(kimmy_core::Error::DuplicateKey(format!(
                "{} (the document at index {index} repeats an earlier `_id`)",
                doc.get(ID_FIELD).map_or_else(|| id.to_string(), ToString::to_string)
            ))
            .into());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use bson::{Bson, doc};

    use super::*;

    fn engine() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let c = e.create_collection("app", "rollup").unwrap();
        (e, c, dir)
    }

    const MERGE: SinkMode =
        SinkMode::Merge { when_matched: WhenMatched::Replace, insert_unmatched: true };

    #[test]
    fn an_id_no_document_may_have_refuses_the_whole_output_in_both_modes() {
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        let bad_ids = [
            Bson::Null,
            Bson::Double(2.5),
            Bson::Document(doc! { "d": "mon" }),
            Bson::Array(vec![Bson::Int32(1)]),
        ];
        for mode in [SinkMode::Insert, MERGE] {
            for bad in &bad_ids {
                let docs = vec![
                    doc! { "_id": 1, "n": 1 },
                    doc! { "_id": 2, "n": 2 },
                    doc! { "_id": 3, "n": 3 },
                    doc! { "_id": bad.clone() },
                ];
                let before = engine.commits();
                let err = engine.write_documents(&coll, docs, mode).unwrap_err();
                assert!(
                    matches!(err, StorageError::Core(kimmy_core::Error::InvalidDocumentId { .. })),
                    "{mode:?} {bad:?}: {err:?}"
                );
                assert_eq!(engine.commits(), before, "{mode:?} {bad:?}: nothing committed");
                assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_none());
            }
        }
    }

    /// Set an expired deadline on this thread, for the rest of the test: the test's own
    /// thread ends with it.
    fn expire_deadline_for_this_test() {
        std::mem::forget(kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO)));
    }

    fn output(n: i64) -> Vec<bson::Document> {
        (0..n).map(|id| doc! { "_id": id, "n": id }).collect()
    }

    #[test]
    fn a_deadline_that_has_passed_before_the_first_chunk_writes_nothing() {
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        expire_deadline_for_this_test();
        for mode in [SinkMode::Insert, MERGE] {
            let before = engine.commits();
            let err = engine.write_documents(&coll, output(5), mode).unwrap_err();
            assert!(
                matches!(err, StorageError::Core(kimmy_core::Error::DeadlineExceeded)),
                "{mode:?}: {err:?}"
            );
            assert_eq!(engine.commits(), before, "{mode:?}: nothing committed");
            assert!(engine.get(&coll, &DocId::Int64(0)).unwrap().is_none());
        }
    }

    #[test]
    fn a_deadline_that_passes_after_the_first_commit_does_not_stop_the_write() {
        // ADR-192: once a chunk has committed the request goes to its end.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        crate::sync::race_hooks::at(
            crate::sync::race_hooks::Race::BetweenChunks,
            expire_deadline_for_this_test,
        );
        let out = engine.write_documents(&coll, output(5), SinkMode::Insert).unwrap();
        assert_eq!((out.counts.inserted, out.commits), (5, 3));
        let held: Vec<bool> =
            (0..5).map(|id| engine.get(&coll, &DocId::Int64(id)).unwrap().is_some()).collect();
        assert_eq!(held, vec![true; 5]);
        // And the deadline is back once the write is over.
        assert!(matches!(kimmy_core::deadline::check(), Err(kimmy_core::Error::DeadlineExceeded)));
    }

    #[test]
    fn without_a_deadline_the_same_output_is_written_whole() {
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        let out = engine.write_documents(&coll, output(5), SinkMode::Insert).unwrap();
        assert_eq!((out.counts.inserted, out.commits), (5, 3));
    }

    #[test]
    fn the_checks_before_the_first_write_stop_at_a_passed_deadline_too() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "rollup", vec![crate::IndexField::ascending("n")], false, None)
            .unwrap();
        let indexed = engine.get_collection("app", "rollup").unwrap();
        expire_deadline_for_this_test();
        let docs = output(3);
        for result in [
            engine.check_output_ids(&docs),
            engine.check_output_indexes(&indexed, &docs, SinkMode::Insert),
            engine.check_unique_output_ids(&docs),
        ] {
            assert!(
                matches!(result, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
                "{result:?}"
            );
        }
    }

    #[test]
    fn the_allowed_id_types_are_written_and_a_missing_id_is_minted() {
        let (engine, coll, _dir) = engine();
        let docs = vec![
            doc! { "_id": bson::oid::ObjectId::new() },
            doc! { "_id": "s" },
            doc! { "_id": 7_i32 },
            doc! { "_id": 8_i64 },
            doc! { "_id": Bson::Binary(bson::Binary { subtype: bson::spec::BinarySubtype::Generic, bytes: vec![1, 2] }) },
            doc! { "_id": Bson::Decimal128(kimmy_core::decimal::parse("2.5").unwrap()) },
            doc! { "n": 1 },
        ];
        let out = engine.write_documents(&coll, docs, MERGE).unwrap();
        assert_eq!(out.counts.inserted, 7);
    }
}
