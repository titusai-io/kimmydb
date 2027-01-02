//! Vector configuration lifecycle and shadow collections.
//!
//! Enabling vectors on a collection creates a companion collection named
//! `{collection}.__vectors`. It is an ordinary collection — same durability,
//! same oplog, same eventual replication — rather than a parallel storage
//! mechanism that would need its own correctness argument.
//!
//! The `__` segment prefix is reserved for system objects, so a user cannot
//! create a collection that shadows one.

use std::collections::HashMap;

use kimmy_core::{
    ChunkSource, CollectionId, DocId, Error as CoreError, Hlc, ResumeToken, SetHead, SourceVersion,
    Unstamped, VectorConfig, VectorRecord, vector_meta,
};
use tracing::info;

use redb::{ReadableDatabase, ReadableTable};

use crate::docs::WriteScope;
use crate::engine::{WriteTxn, WriterHolder};
use crate::error::{Result, StorageError};
use crate::meta::CollectionMeta;
use crate::walk::WalkScope;

/// What turning vectors off did; see [`Engine::disable_vectors_reporting`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VectorsOff {
    /// The configuration was on and this call turned it off.
    pub disabled: bool,
    /// This call dropped the stored vectors.
    pub dropped_vectors: bool,
}

/// One pre-encoded chunk document inside a [`VectorWrite`] (ADR-299).
pub(crate) struct EncodedVectorDoc {
    pub(crate) id: DocId,
    pub(crate) key: Vec<u8>,
    pub(crate) body: Vec<u8>,
}

/// One document's chunk set, encoded for its shadow collection ahead of any
/// writer being taken.
///
/// A scope's contract (ADR-149) is to hold its inputs ready and do nothing
/// but write them, since every other writer on the node waits behind it; so
/// the raw-BSON encoding and key derivation of each chunk record happen here,
/// before [`crate::Engine::write_batch`] is opened, and [`WriteScope::put_vectors`]
/// or [`crate::Engine::put_vectors_of_a_client_many`] takes the result.
pub struct VectorWrite {
    /// The document, as its key identifies it.
    document: DocId,
    docs: Vec<EncodedVectorDoc>,
    /// The oldest [`VectorRecord::source_oldest`] among the records: what the writer judges the set by, so that it
    /// decodes nothing. `None` where no record has one.
    oldest: Option<kimmy_core::Hlc>,
    /// What the order of sets reads of every record of the write: the whole source stamp and the set id. `None` for a
    /// write of no record, which stores nothing and removes nothing.
    order: Option<SetHead>,
    /// The lives every record of the write names ([`VectorRecord::source_lives`]), the same on each. Empty for a write
    /// of no record, and for one made from a `document` collection.
    lives: Vec<kimmy_core::Stamp>,
    /// Whether this write is an empty set (a delete fact, not a chunk carrying text).
    is_empty_set: bool,
}

impl VectorWrite {
    /// Encode `records` — the complete new chunk set of the document keyed
    /// `document` — for the shadow collection, each at
    /// [`VectorRecord::id`]`(source, chunk)` (ADR-239). `source` is the
    /// document's chunk source ([`ChunkSource::from`]); one that is not the
    /// document's is refused, since its chunks would sit outside the
    /// document's run, where no read of it looks.
    ///
    /// **A put has one version and one id:** every record carries the same source stamp and the same `set`. A write
    /// whose records do not is refused, since a set is one write of one version of the document.
    pub fn encode(
        document: &DocId,
        source: &ChunkSource,
        records: &[VectorRecord],
    ) -> Result<Self> {
        if !source.is_of(document) {
            return Err(StorageError::Corrupt(format!(
                "a chunk source {source:?} that is not the document {document:?}'s"
            )));
        }
        // A record that names another document would sit in this one's run
        // for good, as debris it is re-embedded over.
        debug_assert!(
            records.iter().all(|record| record.source == *document),
            "every record of a document's chunk set names that document"
        );
        let mut docs = Vec::with_capacity(records.len());
        for record in records {
            let id = VectorRecord::id(source, record.chunk);
            let key = crate::docs::doc_key(&id)?;
            let body = record
                .encode_bson_with_id_first(&id)
                .map_err(|e| StorageError::Corrupt(format!("encoding vector record: {e}")))?;
            docs.push(EncodedVectorDoc { id, key, body });
        }
        let oldest = records.iter().filter_map(|record| record.source_oldest).min();
        let order = records.first().map(VectorRecord::set_head);
        if records.iter().any(|record| Some(record.set_head()) != order) {
            return Err(StorageError::Corrupt(format!(
                "the records of one write of the vectors of {document:?} do not carry one source stamp and one set id"
            )));
        }
        let lives = records.first().map(|record| record.source_lives.clone()).unwrap_or_default();
        if records.iter().any(|record| record.source_lives != lives) {
            return Err(StorageError::Corrupt(format!(
                "the records of one write of the vectors of {document:?} do not name one list of lives"
            )));
        }
        let is_empty_set = !records.is_empty() && records.iter().all(VectorRecord::is_empty_set);
        Ok(Self { document: document.clone(), docs, oldest, order, lives, is_empty_set })
    }
}

/// Where a vector configuration comes from, which decides how the shadow
/// collection it needs is created if it is missing (ADR-178).
#[derive(Clone, Copy, Debug)]
pub(crate) enum Configured {
    /// A client's configuration on this member. The shadow is created at a
    /// stamp minted here and logged, before the configuration's own entry,
    /// so a peer applying the window creates it from that entry, at that
    /// stamp, like any collection.
    Locally,
    /// A peer's `ConfigureVectors` entry, stamped so. A shadow missing here is
    /// created **at that stamp, unlogged**, and not at all when this member
    /// holds a newer tombstone for it. Never at a stamp minted here: a stamp
    /// later than the shadow's drop outlived the drop, and the shadow it
    /// created replicated back to the members that had dropped it.
    FromEntry(kimmy_core::Stamp),
    /// A snapshot page's definition, with the stamp of the change it describes
    /// (`CollectionState::vector_changed`). The shadow is its own collection on the
    /// page, restored at its own stamp, and is not created here. When the same page
    /// carries the shadow collection with a `created` stamp strictly above the parent's
    /// disable stamp, `shadow_page_created` carries that stamp so a receiver whose drop
    /// floor is below it keeps the shadow in place while the page's rows are applied.
    FromSnapshot { stamp: kimmy_core::Stamp, shadow_page_created: Option<kimmy_core::Hlc> },
    /// A late-drop sweep turning off a configuration of the life before (ADR-231),
    /// at the stamp given: the drop's, or the change's own where that sorts above the
    /// drop's in the drop's own `Hlc` (ADR-236: a tie is the drop's). Judged by
    /// last-writer-wins strictly: a configuration at that stamp is turned off (the drop's
    /// stamp alone would read as older than such a change and keep it on this member
    /// alone), and one changed above it since the sweep read it is kept. Only ever turns
    /// a configuration off.
    Swept(kimmy_core::Stamp),
}

impl Configured {
    /// Whether this change comes **dated from another member**: a snapshot page's
    /// (a winner by stamp, from a sender whose own coverage names it, ADR-163,
    /// ADR-226) or a replicated entry's, so the history behind it is the origin's
    /// and cannot be replayed here. Never a local change, which mints its own stamp
    /// and is a client's request to be refused or not on this member's state.
    fn is_dated_from_elsewhere(self) -> bool {
        matches!(self, Self::FromSnapshot { .. } | Self::FromEntry(_))
    }

    /// The stamp of the change this applies, when it comes with one from another
    /// member: what the standing state is judged against (ADR-226). A local change
    /// mints its own, under the writer.
    fn stamp(self) -> Option<kimmy_core::Stamp> {
        match self {
            Self::Locally => None,
            Self::FromEntry(stamp) | Self::Swept(stamp) | Self::FromSnapshot { stamp, .. } => {
                Some(stamp)
            }
        }
    }
}

impl crate::Engine {
    /// The swap wins (ADR-272, decision 12): a name with a register event of its own, in effect or only known ahead of
    /// its position, keeps no vector configuration in this release, and answers `SwappedNameKeepsNoVectors` (a 400); a name that only has a stage held,
    /// inside its deadline on this member's clock, is mid-`$out` and answers the retryable [`StorageError::SwapInFlight`]. The register
    /// event decides before the held stage is asked, and a stage past its deadline is an orphan that blocks nothing. A local door only: a
    /// replicated configuration is judged by the arms (Q6.5-4).
    fn refuse_vectors_on_a_swapped_name(
        &self,
        db: &str,
        collection: &str,
        verb: &'static str,
    ) -> Result<()> {
        let txn = self.db().begin_read()?;
        if crate::register::has_events(&txn, db, collection)? {
            return Err(StorageError::SwappedNameKeepsNoVectors {
                db: db.to_string(),
                logical: collection.to_string(),
                change: verb,
            });
        }
        if let Some(deadline) = crate::register::held_stage_deadline_inside(
            &txn,
            db,
            collection,
            crate::physical_now_ms(),
        )? {
            return Err(StorageError::SwapInFlight {
                db: db.to_string(),
                logical: collection.to_string(),
                deadline,
            });
        }
        Ok(())
    }

    /// Enable or replace auto-embedding for a collection.
    ///
    /// Creates the shadow collection if needed. Rejects an invalid
    /// configuration up front, so a typo surfaces here rather than on the first
    /// document write.
    pub fn configure_vectors(
        &self,
        db: &str,
        collection: &str,
        config: VectorConfig,
    ) -> Result<CollectionMeta> {
        kimmy_core::Error::refuse_stage_name(collection)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        self.refuse_vectors_on_a_swapped_name(db, collection, "configured on")?; // decision 12: the swap wins
        self.configure_vectors_inner(db, collection, config, Configured::Locally, &|_| Ok(false))
    }

    /// `log = false` when applying a replicated configuration. See
    /// `create_index_inner` for why a replicated change must not mint an entry.
    pub(crate) fn configure_vectors_inner(
        &self,
        db: &str,
        collection: &str,
        config: VectorConfig,
        by: Configured,
        history: &dyn Fn(&CollectionMeta) -> Result<bool>,
    ) -> Result<CollectionMeta> {
        // **A loop, not a self-call.** Every retry passes the same arguments, so
        // a lost race is a `continue`. It was a self-call, which made an
        // unbounded retry a stack overflow — and a bound low enough to protect
        // the stack (sixteen) fired under ordinary concurrent DDL, because K
        // changes to one collection queue at the writer gate and the last loses
        // K−1 races with nothing wrong at all. A loop cannot overflow, so the
        // bound below is only there to stop a check that can never pass.
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            let log = matches!(by, Configured::Locally);
            config.validate().map_err(|e| StorageError::Core(CoreError::InvalidQuery(e)))?;

            // A shadow collection holds vectors, not documents; configuring
            // embeddings on one would be a recursive absurdity.
            if vector_meta::is_shadow(collection) {
                return Err(StorageError::Core(CoreError::InvalidName {
                    name: collection.to_string(),
                    reason: "vectors cannot be configured on a shadow collection",
                }));
            }
            // Summary shadows are read-only to clients, so client-supplied (`byo`) vectors
            // can never be written; require a server-side embedding provider (ADR-290).
            if kimmy_core::summary_meta::is_shadow(collection)
                && !config.provider.embeds_server_side()
            {
                return Err(StorageError::Core(CoreError::InvalidQuery(
                    "client-supplied (byo) vectors cannot be configured on a summary shadow \
                     collection; use a server-side embedding provider"
                        .into(),
                )));
            }

            let mut meta = self.get_collection(db, collection)?;
            let read = meta.clone();
            // A configuration of a life of the collection that has since been
            // dropped and recreated here is history, and is not applied to the
            // life that stands. Judged on the definition read here, which the
            // writer's `definition_is` below holds unchanged, with the drop
            // tombstones held as it is judged (`definition_of_an_ended_life`), and
            // before the shadow is created, so history mints no shadow either. A
            // drop that lands after the judgement changes the definition (a burial,
            // a re-dating) or records a tombstone its own sweep then judges.
            if history(&meta)? {
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::VectorHistory);
                return Ok(meta);
            }
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::VectorConfiguration);
            // Last writer wins, on the stamp (ADR-226): a change at or below the one
            // standing here is the same change arriving again, or an older one
            // arriving late, and is not applied. An unstamped standing state reads as
            // older than any stamped change.
            if by.stamp().is_some_and(|incoming| meta.vector_changed.is_some_and(|c| c >= incoming))
            {
                return Ok(meta);
            }

            // A dimension change is safe exactly when the server can rebuild the
            // vectors itself: the embedding worker treats every ConfigureVectors
            // entry as a reindex trigger and re-embeds from the documents, and
            // both search paths skip records whose width does not match, so the
            // old vectors are invisible while the backfill replaces them.
            //
            // For byo the server holds vectors it can never regenerate — the
            // client computed them — so a changed width there still requires an
            // explicit drop, or search would quietly serve from a shrinking
            // remnant of the old width while nothing replaces it.
            //
            // **Not for a dated change from elsewhere** (ADR-227): a page's, or an entry's.
            // The origin cannot have made this change in place either: it turned the
            // configuration off between the two, and the entries that say so are what a
            // page stands in for, and are what an entry that arrives without them (the off
            // lost on its stamp to a change made here, or not yet applied) presupposes.
            // Applied here as that history reads: the configuration off and on again,
            // one change, in this transaction, so the dimension changes with nothing
            // to drop and no window in which the collection is without one. The stored vectors are left as they
            // are, as for an entry's off (`drop_vectors` is never a peer's to decide), and
            // the new width skips them. Judged below the history check and the
            // last-writer-wins guard, so a change that loses changes nothing, and for a
            // dated one only: a page with no stamp is not a winner and never overrides,
            // and a local change is refused as it always was.
            if let Some(existing) = &meta.vector
                && existing.dim != config.dim
                && !config.provider.embeds_server_side()
                && !by.is_dated_from_elsewhere()
            {
                return Err(StorageError::Core(CoreError::InvalidQuery(format!(
                    "vector dimension cannot change from {} to {} in place for client-supplied \
                 vectors; drop the vector configuration first, which discards them",
                    existing.dim, config.dim
                ))));
            }

            // The shadow is created in the same transaction as the configuration
            // it serves, so neither is ever durable without the other: minted
            // before the configuration's own commit, one that turned out history,
            // or whose collection was dropped in between, left a shadow whose
            // creation replicated; minted after it, a crash between the two left
            // a configuration the embedding worker skips for want of a shadow.
            let shadow = vector_meta::shadow_name(collection);
            let shadow_missing = match self.get_collection(db, &shadow) {
                Ok(_) => false,
                Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => true,
                Err(e) => return Err(e),
            };
            // A dropped shadow's rows refuse the shadow's creation, inside its
            // transaction (`create_collection_in_txn`, ADR-189); a shadow
            // standing is this collection's own, and re-enabling over it is
            // not refused.
            if shadow_missing {
                #[cfg(test)]
                crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::SystemCreate);
            }

            meta.vector = Some(config.clone());
            let txn = self.begin_write(WriterHolder::Ddl)?;
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::VectorsWriting);
            // The shadow first, so a local creation is logged before the
            // configuration, the order a peer applying the window meets them in.
            let created = match by {
                Configured::Locally => Some(self.create_collection_in_txn(
                    &txn,
                    db,
                    &shadow,
                    true,
                    None,
                    &|_| false,
                    || self.next_stamp(),
                    None,
                    kimmy_core::MergePolicy::Document,
                    None,
                    None,
                    None,
                    false,
                )),
                Configured::FromEntry(stamp) => Some(self.create_collection_in_txn(
                    &txn,
                    db,
                    &shadow,
                    false,
                    Some(stamp.hlc),
                    &|dropped| crate::sync::creation_is_history(stamp.hlc, dropped.hlc),
                    || stamp,
                    None,
                    kimmy_core::MergePolicy::Document,
                    None,
                    None,
                    None,
                    false,
                )),
                // A sweep only turns a configuration off, and never configures.
                Configured::FromSnapshot { .. } | Configured::Swept(_) => None,
            };
            // A replicated configuration makes the shadow through `create_collection_in_txn` WITH an origin, so it passes neither route's
            // top, and that function writes the options row of a local creation only. The creation is SEEN here, whatever becomes of it
            // (made, found standing, or history under the shadow's drop), and its options are kept for the shadow's id in this
            // transaction, which already holds the writer: `note_base_options` directly, not `note_creation_seen`, which takes the writer
            //. A gone shadow is made again from this row.
            if let Configured::FromEntry(stamp) = by {
                crate::register::note_base_options(
                    &txn,
                    &crate::register::BaseOptions::of_creation(
                        db,
                        &shadow,
                        stamp.hlc,
                        kimmy_core::MergePolicy::Document,
                        None,
                        None,
                        None,
                        false,
                    ),
                )?;
            }
            let shadow_entry = match created {
                Some(Ok(crate::engine::InTxn::Created(_, entry))) => entry,
                Some(Ok(crate::engine::InTxn::Exists)) => {
                    // Made by a concurrent configuration of this collection since
                    // it was found missing: the shadow this one wanted.
                    #[cfg(test)]
                    if shadow_missing {
                        crate::sync::race_hooks::absorbed(
                            crate::sync::race_hooks::Race::SystemCreate,
                        );
                    }
                    None
                }
                // A peer's configuration older than the shadow's drop here: the
                // configuration still applies, and the drop that came after it
                // stands.
                Some(Ok(crate::engine::InTxn::History)) | None => None,
                Some(Err(e)) => {
                    txn.abort()?;
                    return Err(e);
                }
            };
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(
                    crate::sync::race_hooks::Race::VectorConfiguration,
                );
                continue;
            }
            // The stamp of this change: minted here, after the shadow's, for a local
            // one, and the entry's own for a peer's.
            let stamp = match by {
                Configured::Locally => Some(self.next_stamp_above(meta.vector_changed)),
                other => other.stamp(),
            };
            meta.vector_changed = stamp;
            crate::Engine::put_collection_meta(&txn, &meta)?;
            // The configuration changed here (set or turned off): a refusal of it
            // is mended, and must not explain a later loss.
            crate::Engine::clear_refusal_hints_for_in(
                &txn,
                meta.id,
                &crate::definition_digest::DefinitionKey::vector(),
            )?;

            let logged = if log {
                let entry = crate::engine::ddl_entry(
                    stamp.expect("a local change mints its stamp"),
                    kimmy_core::OpKind::ConfigureVectors,
                    meta.id,
                    &kimmy_core::VectorSet {
                        db: db.to_string(),
                        collection: collection.to_string(),
                        config: Some(config),
                    },
                )?;
                crate::engine::append_oplog(&txn, &entry)?;
                Some(entry)
            } else {
                None
            };
            txn.commit()?;
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::VectorsCommitted);
            let published: Vec<_> = shadow_entry.into_iter().chain(logged).collect();
            if !published.is_empty() {
                self.publish(published);
            }

            info!(db, collection, shadow = %shadow, "configured auto-embedding");
            return Ok(meta);
        }
        // Unreachable under contention: see `MAX_DEFINITION_RETRIES`.
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// Turn off auto-embedding, optionally discarding the vectors.
    ///
    /// Keeping them by default means re-enabling with the same settings does
    /// not force a full re-embed, which for a remote provider is a real cost.
    pub fn disable_vectors(&self, db: &str, collection: &str, drop_vectors: bool) -> Result<bool> {
        Ok(self.disable_vectors_reporting(db, collection, drop_vectors)?.disabled)
    }

    /// [`Self::disable_vectors`], saying what this call did: whether it turned
    /// the configuration off, and whether it dropped the stored vectors.
    ///
    /// With `drop_vectors` both happen in one transaction (ADR-192), so no
    /// answer can report one without the other having landed. A call on a
    /// collection whose vectors are already off drops a shadow that is still
    /// there — what a partial disable by an earlier build left — and reports
    /// that it did.
    pub fn disable_vectors_reporting(
        &self,
        db: &str,
        collection: &str,
        drop_vectors: bool,
    ) -> Result<VectorsOff> {
        kimmy_core::Error::refuse_stage_name(collection)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        self.refuse_vectors_on_a_swapped_name(db, collection, "removed from")?; // decision 12: the swap wins
        let off =
            self.disable_vectors_inner(db, collection, drop_vectors, Configured::Locally, &|_| {
                Ok(false)
            })?;
        if off.disabled || !drop_vectors {
            return Ok(off);
        }
        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::LeftoverShadow);
        let dropped_vectors = self.drop_leftover_shadow(db, collection)?;
        Ok(VectorsOff { disabled: false, dropped_vectors })
    }

    /// Drop the shadow of a collection whose vectors are off, in one
    /// transaction that decides it under the writer: only while the parent
    /// still stands with its configuration off. Decided outside it, a
    /// configuration turned back on in between — which adopts the kept
    /// shadow — lost its vectors, leaving vectors on and the shadow gone.
    fn drop_leftover_shadow(&self, db: &str, collection: &str) -> Result<bool> {
        let shadow = vector_meta::shadow_name(collection);
        let txn = self.begin_write(WriterHolder::Ddl)?;
        let off = {
            let collections = txn.open_table(crate::tables::COLLECTIONS)?;
            match collections.get((db, collection))? {
                Some(raw) => {
                    let parent: CollectionMeta = crate::codec::from_row(raw.value())?;
                    parent.vector.is_none()
                }
                // A parent gone takes its shadow with it; nothing is left to
                // this call.
                None => false,
            }
        };
        let burial = if off {
            self.bury_in_txn(&txn, db, &shadow, None, crate::ended_marks::Cause::Drop)
        } else {
            Ok(None)
        };
        let burial = match burial {
            Ok(Some(burial)) => burial,
            Ok(None) => {
                txn.abort()?;
                return Ok(false);
            }
            Err(e) => {
                txn.abort()?;
                return Err(e);
            }
        };
        txn.commit()?;
        self.finish_burial(db, &shadow, burial);
        Ok(true)
    }

    pub(crate) fn disable_vectors_inner(
        &self,
        db: &str,
        collection: &str,
        drop_vectors: bool,
        by: Configured,
        history: &dyn Fn(&CollectionMeta) -> Result<bool>,
    ) -> Result<VectorsOff> {
        let log = matches!(by, Configured::Locally);
        // **A loop, not a self-call.** Every retry passes the same arguments, so
        // a lost race is a `continue`. It was a self-call, which made an
        // unbounded retry a stack overflow — and a bound low enough to protect
        // the stack (sixteen) fired under ordinary concurrent DDL, because K
        // changes to one collection queue at the writer gate and the last loses
        // K−1 races with nothing wrong at all. A loop cannot overflow, so the
        // bound below is only there to stop a check that can never pass.
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            let mut meta = self.get_collection(db, collection)?;
            let read = meta.clone();
            // As `configure_vectors_inner`: turning vectors off for a life that
            // has since been dropped and recreated here is history.
            if history(&meta)? {
                return Ok(VectorsOff { disabled: false, dropped_vectors: false });
            }
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::VectorRemoval);
            // Last writer wins, on the stamp (ADR-226), as for a configuration. A sweep's
            // turning off a configuration of the life before is judged strictly: the
            // configuration at the swept stamp itself (a change in the drop's own `Hlc`,
            // passed at its own stamp) is the drop's and goes, and one changed above it
            // since the sweep read it (a client's, or a replicated change stamped after
            // the drop, landing before the sweep takes the writer) is the newer life's
            // and stays, as it does on every other member.
            let swept = matches!(by, Configured::Swept(_));
            if by.stamp().is_some_and(|incoming| {
                meta.vector_changed
                    .is_some_and(|c| if swept { c > incoming } else { c >= incoming })
            }) {
                return Ok(VectorsOff { disabled: false, dropped_vectors: false });
            }
            // Already off. A **local** call is still a change: it is stamped and logged,
            // so the stamp is in this member's servable vector and a snapshot page
            // carrying it passes the receiver's coverage gate (ADR-163, ADR-226); a
            // retried disable therefore writes where it used to write nothing. A
            // peer's, or a page's, only records the stamp. Neither buries a shadow
            // (the caller drops a leftover one itself) or reports a configuration
            // turned off.
            let already_off = meta.vector.is_none();
            if already_off && by.stamp().is_none() && !log {
                return Ok(VectorsOff { disabled: false, dropped_vectors: false });
            }

            meta.vector = None;
            let txn = self.begin_write(WriterHolder::Ddl)?;
            // The definition written back was read before the writer
            // (`Engine::definition_is`).
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::VectorRemoval);
                continue;
            }
            let stamp = match by {
                Configured::Locally => Some(self.next_stamp_above(meta.vector_changed)),
                other => other.stamp(),
            };
            meta.vector_changed = stamp;
            crate::Engine::put_collection_meta(&txn, &meta)?;
            // The configuration changed here (set or turned off): a refusal of it
            // is mended, and must not explain a later loss.
            crate::Engine::clear_refusal_hints_for_in(
                &txn,
                meta.id,
                &crate::definition_digest::DefinitionKey::vector(),
            )?;

            let logged = if log {
                let entry = crate::engine::ddl_entry(
                    stamp.expect("a local change mints its stamp"),
                    kimmy_core::OpKind::ConfigureVectors,
                    meta.id,
                    &kimmy_core::VectorSet {
                        db: db.to_string(),
                        collection: collection.to_string(),
                        config: None,
                    },
                )?;
                crate::engine::append_oplog(&txn, &entry)?;
                Some(entry)
            } else {
                None
            };
            // The stored vectors go in the same transaction, buried as a drop
            // of the shadow by name, with its own tombstone and its own
            // `DropCollection` entry, so a peer drops its copy too. Its own
            // commit used to follow this one, and a failure between the two
            // answered an error for a configuration change that had landed
            // (ADR-192).
            let shadow_name = vector_meta::shadow_name(collection);
            let mut retired_shadow = None;
            let mut recheck_shadow = None;
            let shadow = if drop_vectors && !already_off {
                let burial =
                    self.bury_in_txn(&txn, db, &shadow_name, None, crate::ended_marks::Cause::Drop);
                match burial {
                    Ok(burial) => burial,
                    Err(e) => {
                        txn.abort()?;
                        return Err(e);
                    }
                }
            } else {
                // Rule 2: when vectors turn off without dropping stored vectors, a shadow that is
                // covered by a prior drop floor and holds no post-floor facts no longer stands.
                // Sweeps (`Configured::Swept`) evaluate Rule 2 on the shadow's own sweep path.
                let shadow_page_created = match by {
                    Configured::FromSnapshot { shadow_page_created, .. } => shadow_page_created,
                    _ => None,
                };
                if !swept {
                    match self.retire_shadow_on_disable_in_txn(
                        &txn,
                        &meta,
                        &shadow_name,
                        shadow_page_created,
                    ) {
                        Ok(crate::late_drop::ShadowDisableOutcome::Keep) => {}
                        Ok(crate::late_drop::ShadowDisableOutcome::Buried(burial)) => {
                            retired_shadow = Some(burial);
                        }
                        Ok(crate::late_drop::ShadowDisableOutcome::Recheck(floor)) => {
                            recheck_shadow = Some(floor);
                        }
                        Err(e) => {
                            txn.abort()?;
                            return Err(e);
                        }
                    }
                }
                None
            };
            txn.commit()?;
            if let Some(entry) = logged {
                self.publish(vec![entry]);
            }
            let dropped_vectors = shadow.is_some();
            if let Some(burial) = shadow {
                self.finish_burial(db, &shadow_name, burial);
            }
            if let Some(burial) = retired_shadow {
                let ids = self.finish_burial(db, &shadow_name, burial);
                crate::database_tombstone::Notify::Each.buried(self, db, &shadow_name, &ids);
            }
            if let Some(floor) = recheck_shadow {
                self.recheck_shadow_standing_after_disable(db, &shadow_name, floor, &|| {
                    self.check_walk(crate::WalkScope::Background)
                })?;
            }
            if already_off {
                return Ok(VectorsOff { disabled: false, dropped_vectors: false });
            }
            info!(db, collection, drop_vectors, "disabled auto-embedding");
            return Ok(VectorsOff { disabled: true, dropped_vectors });
        }
        // Unreachable under contention: see `MAX_DEFINITION_RETRIES`.
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// The shadow collection holding a collection's vectors, if configured.
    pub fn vector_collection(&self, db: &str, collection: &str) -> Result<Option<CollectionMeta>> {
        let meta = self.get_collection(db, collection)?;
        if meta.vector.is_none() {
            return Ok(None);
        }
        Ok(Some(self.get_collection(db, &vector_meta::shadow_name(collection))?))
    }

    /// Read a collection's vector shadow metadata and its O(1) live vector count
    /// in a single read transaction, when the caller already resolved the source
    /// collection and verified it has vector search configured.
    pub fn vector_shadow_and_live_count(
        &self,
        db: &str,
        collection: &str,
    ) -> Result<Option<(CollectionMeta, u64)>> {
        let shadow_name = vector_meta::shadow_name(collection);
        let txn = self.db().begin_read()?;
        let collections = txn.open_table(crate::tables::COLLECTIONS)?;
        let Some(raw) = collections.get((db, shadow_name.as_str()))? else {
            return Ok(None);
        };
        let shadow: CollectionMeta = crate::codec::from_row(raw.value())?;
        #[cfg(kimmy_bench_no_live_counts)]
        let count = {
            drop(collections);
            drop(txn);
            self.count(&shadow, WalkScope::Request)?
        };
        #[cfg(not(kimmy_bench_no_live_counts))]
        let count = crate::live_count::live_count(&txn, shadow.id)?;
        Ok(Some((shadow, count)))
    }

    /// Collections in a database that have embedding enabled.
    ///
    /// The embedding worker uses this to know what to watch. Shadow
    /// collections are excluded, so it cannot try to embed its own output.
    pub fn vector_enabled_collections(&self, db: &str) -> Result<Vec<CollectionMeta>> {
        Ok(self
            .list_collections(db)?
            .into_iter()
            .filter(|c| c.vector.is_some() && !vector_meta::is_shadow(&c.name))
            .collect())
    }

    /// Every collection this node holds, **shadow collections included**, as
    /// its id and the `created` stamp of the incarnation standing under it.
    ///
    /// Deliberately not [`Self::all_collection_ids`], which hides a shadow
    /// whose parent is present (ADR-138) because the cross-member existence
    /// check must not read the owning member's lifecycle lag as divergence.
    /// The ids it hides are exactly the ones a vector index is keyed by, so
    /// reconciling the index cache against it would forget every live graph
    /// on the node. The two are one walk (`Engine::collections`) one argument
    /// apart: `PairedShadows::Included` here, `Hidden` there.
    ///
    /// The stamp rides along because the id alone cannot vouch for a graph or
    /// a snapshot: ids are derived from names, so a name dropped and created
    /// again is live at the same id, and whatever was built for its
    /// predecessor is keyed and stored under it too.
    pub fn live_collections(&self) -> Result<HashMap<CollectionId, Hlc>> {
        Ok(self
            .collections(crate::engine::PairedShadows::Included)?
            .into_iter()
            .map(|c| (c.id, c.created))
            .collect())
    }

    /// Persist a background consumer's position in the oplog.
    ///
    /// Keyed by name so several consumers can track independently. Stored
    /// rather than recomputed, because rebuilding it would mean re-reading the
    /// whole log on every restart.
    pub fn put_consumer_position(&self, consumer: &str, token: ResumeToken) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Embedding)?;
        if let Err(e) = self.put_consumer_position_in_txn(&txn, consumer, token) {
            txn.abort()?;
            return Err(e);
        }
        txn.commit()?;
        Ok(())
    }

    /// The whole of [`Self::put_consumer_position`] except the transaction's
    /// lifecycle, so a scope can carry a position in the commit it makes
    /// anyway ([`WriteScope::put_consumer_position`]).
    ///
    /// A position is one row of the metadata table: it mints no stamp and
    /// appends no oplog entry, so ADR-148's rule about where a stamp is
    /// minted has nothing here to apply to, and there is nothing to publish
    /// after the caller commits.
    pub(crate) fn put_consumer_position_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        consumer: &str,
        token: ResumeToken,
    ) -> Result<()> {
        let mut meta = txn.open_table(crate::tables::META)?;
        meta.insert(consumer_key(consumer).as_str(), token.encode().as_bytes())?;
        Ok(())
    }

    /// Where a background consumer left off, if it has ever recorded a position.
    pub fn consumer_position(&self, consumer: &str) -> Result<Option<ResumeToken>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        let Some(raw) = meta.get(consumer_key(consumer).as_str())? else {
            return Ok(None);
        };
        let text = std::str::from_utf8(raw.value())
            .map_err(|_| StorageError::Corrupt("consumer position is not utf-8".into()))?;
        Ok(Some(ResumeToken::decode(text)?))
    }

    /// Record which configuration a collection's vectors were last *fully*
    /// embedded under.
    ///
    /// Written by the embedding worker only after a completed backfill scan —
    /// the same position-after-work rule every consumer follows, at the scan
    /// level. A stored fingerprint that differs from the live configuration
    /// is how the worker knows a replayed `ConfigureVectors` entry demands a
    /// full re-embed rather than a staleness-checked no-op: the per-document
    /// HLC cannot see a configuration change, because configurations do not
    /// touch documents.
    pub fn put_vector_fingerprint(&self, collection: CollectionId, fingerprint: u64) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Embedding)?;
        {
            let mut meta = txn.open_table(crate::tables::META)?;
            meta.insert(fingerprint_key(collection).as_str(), &fingerprint.to_be_bytes()[..])?;
        }
        txn.commit()?;
        Ok(())
    }

    /// Forget the fingerprint [`Self::put_vector_fingerprint`] recorded, so the
    /// collection reads as never fully scanned here. The embedding worker calls
    /// it when a configuration change is backfilled by another member: what was
    /// recorded attests a configuration this member no longer knows its vectors
    /// to be under, nor to be behind. Commits only when there was one.
    pub fn clear_vector_fingerprint(&self, collection: CollectionId) -> Result<()> {
        if self.vector_fingerprint(collection)?.is_none() {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Embedding)?;
        {
            let mut meta = txn.open_table(crate::tables::META)?;
            meta.remove(fingerprint_key(collection).as_str())?;
        }
        txn.commit()?;
        Ok(())
    }

    /// The configuration fingerprint the last completed backfill recorded.
    pub fn vector_fingerprint(&self, collection: CollectionId) -> Result<Option<u64>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        let Some(raw) = meta.get(fingerprint_key(collection).as_str())? else {
            return Ok(None);
        };
        let bytes: [u8; 8] = raw
            .value()
            .try_into()
            .map_err(|_| StorageError::Corrupt("vector fingerprint is not 8 bytes".into()))?;
        Ok(Some(u64::from_be_bytes(bytes)))
    }

    /// Record that a collection owes a scan: its embedding provider failed
    /// retryably, so a batch was held in memory, or its batches were skipped,
    /// and the vectors those would have written are missing. `force` says the
    /// scan must read a record with no configuration fingerprint as stale (a
    /// configuration change's backfill) rather than trust its version.
    ///
    /// Written by the embedding worker **before** it records an oplog position
    /// that passes the entries the held or skipped work came from, so a restart
    /// finds the debt without replaying the oplog for it. Cleared by
    /// [`Self::clear_vector_rescan`] when the scan has run.
    pub fn put_vector_rescan(&self, collection: CollectionId, force: bool) -> Result<RescanPut> {
        let txn = self.begin_write(WriterHolder::Embedding)?;
        let put = mark_for_rescan_in_txn(&txn, collection, force)?;
        txn.commit()?;
        Ok(put)
    }

    /// Forget the debt [`Self::put_vector_rescan`] recorded. Commits only when
    /// there was one.
    pub fn clear_vector_rescan(&self, collection: CollectionId) -> Result<()> {
        if !self.vector_rescans()?.iter().any(|(id, _)| *id == collection) {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Embedding)?;
        {
            let mut meta = txn.open_table(crate::tables::META)?;
            meta.remove(rescan_key(collection).as_str())?;
        }
        txn.commit()?;
        Ok(())
    }

    /// Forget the mark of `collection` **where it is still the one numbered
    /// `sequence`** (ADR-231): what a scan clears is the debt it loaded. A mark
    /// written while the scan ran, behind where it had read, has another number
    /// and stays.
    pub fn clear_vector_rescan_at(&self, collection: CollectionId, sequence: u64) -> Result<()> {
        if self.vector_rescan(collection)?.is_none_or(|(_, held)| held != sequence) {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Embedding)?;
        let cleared = {
            let mut meta = txn.open_table(crate::tables::META)?;
            let key = rescan_key(collection);
            let held = match meta.get(key.as_str())? {
                Some(raw) => Some(decode_rescan(raw.value())?.1),
                None => None,
            };
            held == Some(sequence) && meta.remove(key.as_str())?.is_some()
        };
        if cleared {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    /// The mark of one collection: whether its scan must be forced, and the
    /// mark's number.
    pub fn vector_rescan(&self, collection: CollectionId) -> Result<Option<(bool, u64)>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        match meta.get(rescan_key(collection).as_str())? {
            Some(raw) => Ok(Some(decode_rescan(raw.value())?)),
            None => Ok(None),
        }
    }

    /// The number of the last mark this store has written, `0` before the
    /// first. It only rises and is never given out twice while the store
    /// lives, so a running worker that sees it moved reads the marks again.
    pub fn vector_rescan_sequence(&self) -> Result<u64> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        Ok(match meta.get(RESCAN_SEQUENCE)? {
            Some(raw) => decode_sequence(raw.value())?,
            None => 0,
        })
    }

    /// Record that `source` in `db.base` owes a vector cleanup if this member currently holds a
    /// tombstone for it, inside `txn`. Independent of vector provider (`byo` included) and merge
    /// policy: any non-empty chunk stored while a tombstone stands makes cleanup due.
    pub(crate) fn mark_cleanup_due_if_tombstone_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        db: &str,
        base: &str,
        source: &DocId,
    ) -> Result<bool> {
        let parent = {
            let collections = txn.open_table(crate::tables::COLLECTIONS)?;
            match collections.get((db, base))? {
                Some(row) => crate::codec::from_row::<CollectionMeta>(row.value())?,
                None => return Ok(false),
            }
        };
        if !matches!(crate::vector_set::stored_header_in(txn, &parent, source)?, Some((_, false))) {
            return Ok(false);
        }
        let key = crate::docs::doc_key(source)?;
        let encoded = bson::serialize_to_vec(&bson::doc! { "id": source.to_bson() })?;
        let mut due = txn.open_table(crate::tables::VECTOR_CLEANUP_DUE)?;
        due.insert((parent.id.0, key.as_slice()), encoded.as_slice())?;
        Ok(true)
    }

    /// Up to `limit` documents whose vector cleanup is due on this member, from
    /// [`crate::tables::VECTOR_CLEANUP_DUE`].
    pub fn vector_cleanups_due(&self, limit: usize) -> Result<Vec<(CollectionId, DocId)>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let txn = self.db().begin_read()?;
        let table = txn.open_table(crate::tables::VECTOR_CLEANUP_DUE)?;
        let mut out = Vec::new();
        for entry in table.iter()? {
            if out.len() >= limit {
                break;
            }
            let (k, v) = entry?;
            let (coll_id, _) = k.value();
            let doc = bson::deserialize_from_slice::<bson::Document>(v.value())
                .map_err(|e| StorageError::Corrupt(format!("vector cleanup due id: {e}")))?;
            let raw_id = doc
                .get("id")
                .ok_or_else(|| StorageError::Corrupt("vector cleanup due missing id".into()))?;
            let id = DocId::try_from_bson(raw_id)
                .map_err(|e| StorageError::Corrupt(format!("vector cleanup due doc id: {e}")))?;
            out.push((CollectionId(coll_id), id));
        }
        Ok(out)
    }

    /// Remove a single due-cleanup mark (used when the collection or shadow no longer exists).
    pub fn clear_vector_cleanup_due(
        &self,
        collection: CollectionId,
        source: &DocId,
    ) -> Result<bool> {
        let txn = self.begin_write(WriterHolder::Embedding)?;
        let removed = clear_vector_cleanup_due_in_txn(&txn, collection, source)?;
        if removed {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(removed)
    }

    /// Every collection that owes a scan, with whether it must be forced.
    pub fn vector_rescans(&self) -> Result<Vec<(CollectionId, bool)>> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        let mut owed = Vec::new();
        // `;` is the character after `:`, so this range is exactly the prefix.
        for row in meta.range(RESCAN_PREFIX..RESCAN_END)? {
            let (key, value) = row?;
            let Some(id) = key.value().strip_prefix(RESCAN_PREFIX).and_then(|id| id.parse().ok())
            else {
                return Err(StorageError::Corrupt("vector rescan key is not an id".into()));
            };
            let (force, _) = decode_rescan(value.value())?;
            owed.push((CollectionId(id), force));
        }
        Ok(owed)
    }

    // -----------------------------------------------------------------------
    // Vector records
    // -----------------------------------------------------------------------

    /// Replace every chunk belonging to one source document.
    ///
    /// Writes the new chunks and removes any left over from a longer previous
    /// version. Without that cleanup, shortening a document would leave its
    /// tail chunks searchable forever — matches pointing at text the document
    /// no longer contains.
    ///
    /// The whole replacement is one commit, in one [`Engine::write_batch`]
    /// scope (ADR-149): every chunk write and every tail delete goes into the
    /// same transaction, so a document of N chunks costs one fsync rather
    /// than N, and a failure part way through leaves the previous chunk set
    /// exactly as it was — never a document with some new chunks and some
    /// old. This is the single-document form of [`WriteScope::put_vectors`],
    /// which the embedding worker composes for a whole provider batch; the
    /// records are encoded here, before the writer is taken, and the scope
    /// does nothing but write them.
    ///
    /// The chunks go under the ids of [`ChunkSource::from`]`(source)`
    /// (ADR-239).
    ///
    /// The generation moves only after the commit, never inside the scope: a
    /// bump before the commit would let an index build read the new
    /// generation against the old chunks and be served as fresh for it. The
    /// scope records the shadow and `write_batch` bumps it once the commit
    /// has landed. And it moves only when something changed: an empty
    /// `records` over a document with no chunks writes nothing, commits
    /// nothing and leaves the generation where it was, the same rule
    /// [`Engine::delete_vectors`] follows for a document that has nothing to
    /// delete.
    pub fn put_vectors(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
        records: &[VectorRecord],
    ) -> Result<usize> {
        let write = VectorWrite::encode(source, &ChunkSource::from(source), records)?;
        self.write_batch(WriterHolder::Embedding, |scope| scope.put_vectors(shadow, write))
    }

    /// Every vector belonging to one source document, in chunk order, once per
    /// chunk number.
    ///
    /// A document's chunks are those in its run
    /// ([`VectorRecord::run_prefix`]) whose record names it; a chunk there
    /// whose record names another document is not returned.
    pub fn get_vectors(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<Vec<VectorRecord>> {
        Ok(Held::read(self, shadow, source)?.served())
    }

    /// [`Self::get_vectors`] in flushed state: for whoever judges by them an entry it read in the log (ADR-303).
    pub fn flushed_vectors(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<Vec<VectorRecord>> {
        let view = FlushedShadow { engine: self, read: self.consumer_read()? };
        Ok(Held::read(&view, shadow, source)?.served())
    }

    /// Visit every vector belonging to one source document, in chunk order.
    ///
    /// The bounded form of [`Engine::for_each_vector`]: it reads one
    /// document's chunks, as [`Self::get_vectors`] does, rather than the
    /// collection, so a search that already knows which documents it wants
    /// can fetch their chunks by key instead of scanning for them. A record
    /// that does not decode is skipped with a warning, for the reason
    /// `for_each_vector` gives.
    pub fn for_each_vector_of<F>(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(VectorRecord) -> Result<bool>,
    {
        for record in self.get_vectors(shadow, source)? {
            if !f(record)? {
                break;
            }
        }
        Ok(())
    }

    /// A client's put of the vectors of `source`, a document of `parent`: [`Self::put_vectors`], and the mark's own
    /// question in the same transaction. The records say what text they were made against, from a read made before
    /// this write; where the document's text or version has moved since, nothing else looks at the set (no entry wakes
    /// the embedding worker for a vector's row), so the mark that brings the document back is written here. A set that
    /// is current writes none, and neither does a `byo` collection.
    ///
    /// A put of **no chunks** is the client's empty set: one record with no vector, which says this version of the
    /// document has none ([`VectorRecord::empty_set`]).
    ///
    /// A put that is lower than the set this member holds is refused ([`StorageError::DocumentNotHere`]): the vectors
    /// came before the document, and this member does not have the version they were made from yet. Or another put of the
    /// same document went by since this one was made, which the error tells from it (`make_again`).
    pub fn put_vectors_of_a_client(
        &self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
        records: &[VectorRecord],
    ) -> Result<usize> {
        let write = VectorWrite::encode(source, &ChunkSource::from(source), records)?;
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.put_vectors_of_a_client(parent, shadow, source, write)
        })
    }

    /// Store client-supplied vector sets for multiple documents of `parent` in
    /// one atomic commit (ADR-294, ADR-299).
    ///
    /// All-or-nothing: if any item is lower than the set held (`Put::Lower`),
    /// the entire transaction aborts with zero mutations and returns
    /// [`StorageError::DocumentNotHere`]. Empty-set items (delete facts) do not
    /// contribute to the returned chunk count.
    ///
    /// Fast path (plain `Document` shadow with no secondary indexes/validator
    /// and distinct source documents): hoists `parent`, `bound`, and shadow
    /// index metadata ONCE per transaction, uses a single [`BulkWriteTables`],
    /// writes pre-encoded raw BSON chunk bodies directly with sorted
    /// `CursorMut::insert_before` splicing on `DOCS` and `OPLOG*`, and flushes
    /// `tables.finish(txn)` once.
    pub fn put_vectors_of_a_client_many(
        &self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        items: Vec<VectorWrite>,
    ) -> Result<usize> {
        if items.is_empty() {
            return Ok(0);
        }

        // Check whether every item targets a distinct source document AND every chunk targets a
        // distinct shadow key; if not, fall back to the sequential `write_batch` loop so
        // intra-batch ordering runs unchanged.
        let all_distinct = {
            let mut seen_documents = std::collections::HashSet::with_capacity(items.len());
            let mut seen_keys = std::collections::HashSet::with_capacity(items.len());
            items.iter().all(|w| {
                seen_documents.insert(&w.document)
                    && w.docs.iter().all(|c| seen_keys.insert(c.key.as_slice()))
            })
        };
        if !all_distinct
            || shadow.merge_policy != kimmy_core::MergePolicy::Document
            || shadow.validator.is_some()
        {
            return self
                .put_vectors_of_a_client_made_under_the_writer(parent, shadow, || Ok(items));
        }

        let txn = self.begin_write(WriterHolder::Embedding)?;
        let shadow_indexes = match crate::index::current_indexes(&txn, shadow) {
            Ok(idxs) => idxs,
            Err(e) => {
                let _ = txn.abort();
                return Err(e);
            }
        };
        if !shadow_indexes.is_empty() {
            txn.abort()?;
            return self
                .put_vectors_of_a_client_made_under_the_writer(parent, shadow, || Ok(items));
        }

        let outcome: Result<(usize, Vec<kimmy_core::OplogEntry>, bool)> = (|| {
            // Hoist per-collection metadata ONCE for the entire batch.
            let shadow_parent = crate::vector_set::parent_in_txn(&txn, shadow)?;
            let bound = crate::vector_set::bound_in_txn(&txn, shadow)?;
            let embeds_server_side =
                parent.vector.as_ref().is_some_and(|c| c.provider.embeds_server_side());
            let parent_is_field = shadow_parent
                .as_ref()
                .is_some_and(|p| p.merge_policy == kimmy_core::MergePolicy::Field);
            let history_cause = match bound {
                Some(crate::ended_marks::Floor::At(b)) => crate::vector_removal::Cause::At(b),
                Some(crate::ended_marks::Floor::Ended) | None => {
                    crate::vector_removal::Cause::Unknown
                }
            };

            let mut tables = crate::engine::BulkWriteTables::open_for_write(&txn)?;

            // ---- Phase 1 (read-only validation & run inspection over `tables.docs`) ----
            let mut staged_removes: Vec<(
                DocId,
                crate::vector_set::RunRow,
                crate::vector_removal::Cause,
            )> = Vec::new();
            // Track keys staged for removal in Phase 2 (`hist_gone` / `ended_gone`) across the
            // batch so Phase 1 `tables.docs.get` probes treat them as absent rather than reading
            // a soon-to-be-removed row (which would emit `OpKind::Replace` instead of
            // `OpKind::Insert` or trigger an ADR-208 no-op over a deleted row).
            let mut removed_keys: std::collections::HashSet<Vec<u8>> =
                std::collections::HashSet::new();
            let mut accepted_chunks: Vec<(EncodedVectorDoc, Option<Vec<u8>>, bool)> =
                Vec::with_capacity(items.len());
            let mut sources_to_mark: Vec<DocId> =
                if embeds_server_side { Vec::with_capacity(items.len()) } else { Vec::new() };
            let mut total_stored = 0usize;
            let mut renamed = false;

            for write in items {
                let VectorWrite { document, docs, oldest, order, lives, is_empty_set } = write;
                if embeds_server_side {
                    sources_to_mark.push(document.clone());
                }
                let Some(order) = order else {
                    continue;
                };
                if let Some(p) = &shadow_parent {
                    let refused = match p.merge_policy {
                        kimmy_core::MergePolicy::Document => !lives.is_empty(),
                        kimmy_core::MergePolicy::Field => lives.is_empty(),
                    };
                    if refused {
                        return Err(StorageError::Corrupt(format!(
                            "a vector record of {}.{}, a collection of merge policy {:?}, names {} lives",
                            p.db,
                            p.name,
                            p.merge_policy,
                            lives.len()
                        )));
                    }
                }
                // Rule 1: dead source version under parent's floor is refused without error.
                let effective_source = if is_empty_set {
                    None
                } else {
                    Some(oldest.map_or(order.source_stamp.hlc, |o| o.min(order.source_stamp.hlc)))
                };
                if crate::vector_source::source_is_history(effective_source, bound) {
                    self.count_vector_source_refusals(docs.len());
                    crate::vector_removal::Unnamed::History.say();
                    continue;
                }

                let held =
                    crate::vector_set::read_run_from_docs(&tables.docs, shadow.id, &document)?;
                if held.rows.is_empty() && !parent_is_field {
                    if !is_empty_set {
                        total_stored += docs.len();
                    }
                    for chunk in docs {
                        accepted_chunks.push((chunk, None, false));
                    }
                    continue;
                }

                // Split held history rows.
                let (hist_gone, held_after_hist): (Vec<_>, Vec<_>) =
                    held.rows.into_iter().partition(|row| {
                        row.named
                            && row.record.as_ref().is_some_and(|r| {
                                crate::vector_source::chunk_record_is_history(r, bound)
                            })
                    });

                // Under `field`, load parent document life state directly from `tables.docs`.
                let life_state = if let Some(p) = shadow_parent
                    .as_ref()
                    .filter(|p| p.merge_policy == kimmy_core::MergePolicy::Field)
                {
                    let pkey = crate::docs::doc_key(&document)?;
                    match tables.docs.get((p.id.0, pkey.as_slice()))? {
                        Some(raw) => {
                            let rec = crate::codec::decode_doc_record_with_meta(raw.value())?;
                            self.life_state_of_record(p, &rec)?
                        }
                        None => None,
                    }
                } else {
                    None
                };

                let (ended_gone, kept_rows): (Vec<_>, Vec<_>) = if let Some(state) = &life_state {
                    held_after_hist.into_iter().partition(|row| {
                        row.named
                            && row.record.as_ref().is_some_and(|r| {
                                !r.marker && state.ended_by(&r.source_lives, r.source_stamp())
                            })
                    })
                } else {
                    (Vec::new(), held_after_hist)
                };

                if life_state
                    .as_ref()
                    .is_some_and(|state| state.ended_by(&lives, order.source_stamp))
                {
                    for row in hist_gone {
                        renamed = true;
                        removed_keys.insert(row.key.clone());
                        staged_removes.push((document.clone(), row, history_cause));
                    }
                    for row in ended_gone {
                        renamed = true;
                        removed_keys.insert(row.key.clone());
                        staged_removes.push((
                            document.clone(),
                            row,
                            crate::vector_removal::Cause::Unknown,
                        ));
                    }
                    crate::vector_removal::Unnamed::NeverStamped.say();
                    continue;
                }

                let held_kept = crate::vector_set::Held { rows: kept_rows };
                if let Some(highest) = held_kept.highest().filter(|h| order.cmp_set(h).is_lt()) {
                    crate::vector_removal::Unnamed::NeverStamped.say();
                    let again = made_again_is_higher(&tables.docs, parent, &document, &highest)?;
                    return Err(not_here(parent, &document, again));
                }

                let rewritten: std::collections::HashSet<&[u8]> =
                    docs.iter().map(|c| c.key.as_slice()).collect();
                for row in hist_gone {
                    if !rewritten.contains(row.key.as_slice()) {
                        renamed = true;
                    }
                    removed_keys.insert(row.key.clone());
                    staged_removes.push((document.clone(), row, history_cause));
                }
                for row in ended_gone {
                    if !rewritten.contains(row.key.as_slice()) {
                        renamed = true;
                    }
                    removed_keys.insert(row.key.clone());
                    staged_removes.push((
                        document.clone(),
                        row,
                        crate::vector_removal::Cause::Unknown,
                    ));
                }
                for row in held_kept.rows {
                    if !rewritten.contains(row.key.as_slice()) {
                        renamed = true;
                        staged_removes.push((
                            document.clone(),
                            row,
                            crate::vector_removal::Cause::ThisWrite,
                        ));
                    }
                }

                if !is_empty_set {
                    total_stored += docs.len();
                }
                for chunk in docs {
                    // Check if a live record will still sit at `chunk.key` after Phase 2 removals
                    // (needed for ADR-208 byte-identical no-op and `OpKind::Replace` vs `Insert`).
                    let (existing_live_body, existed) = if removed_keys
                        .contains(chunk.key.as_slice())
                    {
                        (None, false)
                    } else {
                        match tables.docs.get((shadow.id.0, chunk.key.as_slice()))? {
                            Some(raw) => match crate::codec::doc_record_live_body(raw.value())? {
                                Some(body) => (Some(body.to_vec()), true),
                                None => (None, false),
                            },
                            None => (None, false),
                        }
                    };
                    accepted_chunks.push((chunk, existing_live_body, existed));
                }
            }

            // Pre-check document size caps for all non-unchanged chunks BEFORE any removal or
            // HLC stamp minting (ADR-208).
            let caps_apply = self.caps_apply();
            if caps_apply {
                for (chunk, existing_live_body, _) in &accepted_chunks {
                    if existing_live_body.as_deref() == Some(chunk.body.as_slice()) {
                        continue;
                    }
                    kimmy_core::limits::check_document(&chunk.body)?;
                }
            }

            // ---- Phase 2 (apply removals, mint stamps, sorted CursorMut bulk-splice) ----
            let mut removed_any = false;
            for (source, row, cause) in &staged_removes {
                if crate::live_count::remove_record(
                    &txn,
                    &mut tables.docs,
                    shadow.id.0,
                    &row.key,
                    row.removal_case(shadow, source, *cause),
                )? {
                    removed_any = true;
                }
            }

            let mut doc_writes = Vec::with_capacity(accepted_chunks.len());
            let mut oplog_entries = Vec::with_capacity(accepted_chunks.len());
            for (chunk, existing_live_body, existed) in accepted_chunks {
                if existing_live_body.as_deref() == Some(chunk.body.as_slice()) {
                    continue;
                }
                let stamp = self.next_stamp();
                let encoded =
                    crate::codec::encode_doc_record_parts(&stamp, false, &chunk.body, None);
                doc_writes.push(crate::live_count::BatchDocWrite {
                    collection: shadow.id.0,
                    key: chunk.key,
                    record: encoded,
                    stamp,
                    state_hash: None,
                    single_origin: true,
                    has_prior: existed,
                    entry: oplog_entries.len(),
                });
                oplog_entries.push(kimmy_core::OplogEntry {
                    stamp,
                    kind: if existed {
                        kimmy_core::OpKind::Replace
                    } else {
                        kimmy_core::OpKind::Insert
                    },
                    collection: shadow.id,
                    doc_id: Some(chunk.id),
                    body: Some(chunk.body),
                    meta: None,
                });
            }

            let fresh = vec![None; oplog_entries.len()];
            tables.store_wave(&txn, &mut doc_writes, &oplog_entries, &fresh)?;
            tables.finish(&txn)?;

            let mut marked = false;
            if embeds_server_side {
                for src in &sources_to_mark {
                    marked |= self.mark_if_left_without_a_vector_in_txn(&txn, parent, src)?;
                }
            }

            let wrote_anything = !doc_writes.is_empty() || removed_any || marked;
            if !doc_writes.is_empty() || removed_any || total_stored > 0 {
                txn.note_vector_generation(shadow.id);
            }
            if renamed {
                bump_vector_renames(&txn, &[shadow.id])?;
            }
            Ok((total_stored, oplog_entries, wrote_anything))
        })();

        match outcome {
            Ok((total_stored, oplog_entries, wrote_anything)) => {
                if !wrote_anything {
                    txn.abort()?;
                    return Ok(total_stored);
                }
                txn.commit()?;
                if !oplog_entries.is_empty() {
                    self.publish(oplog_entries);
                }
                Ok(total_stored)
            }
            Err(e) => {
                let _ = txn.abort();
                Err(e)
            }
        }
    }

    /// [`Self::put_vectors_of_a_client_many`], with the sets made by `make` **while this holds the writer**, and put one
    /// after the other.
    ///
    /// Whoever makes a set before it has the writer can find a higher one held when it gets there: another put of the
    /// same document has gone by, made later or from a newer version. `DocumentNotHere` is right for a set from above
    /// the stored document and wrong for that. A put that is refused so again and again comes here, reads the document
    /// inside `make` and gives its set a new id: no put can go by any more, so what is refused here is refused for the
    /// document. Reads inside `make` see what the last commit left, and nothing commits until this has.
    pub fn put_vectors_of_a_client_made_under_the_writer<E: From<StorageError>>(
        &self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        make: impl FnOnce() -> std::result::Result<Vec<VectorWrite>, E>,
    ) -> std::result::Result<usize, E> {
        let mut not_made = None;
        let stored = self.write_batch(WriterHolder::Embedding, |scope| {
            let items = match make() {
                Ok(items) => items,
                Err(e) => {
                    // Nothing is written, so nothing is committed.
                    not_made = Some(e);
                    return Ok(0);
                }
            };
            let mut total_stored = 0usize;
            for write in items {
                let source = write.document.clone();
                let is_empty = write.is_empty_set;
                let stored = scope.put_vectors_of_a_client(parent, shadow, &source, write)?;
                if !is_empty {
                    total_stored += stored;
                }
            }
            Ok(total_stored)
        })?;
        match not_made {
            Some(e) => Err(e),
            None => Ok(stored),
        }
    }

    /// A client's delete of the vectors of `source`, a document of `parent`, read against the stored record of the
    /// document, once, under the writer:
    ///
    /// - **live:** the client's empty set, of the stored version and a fresh id, with no fingerprint, and the mark that
    ///   brings the server's vectors back where the server makes them (nothing arrives to wake the embedding worker,
    ///   and a stop between the two would lose the mark, so it is in the same transaction). A `byo` collection's
    ///   vectors stay deleted;
    /// - **a tombstone:** the cleanup of the delete that made it ([`Self::delete_vectors_a_delete_ends`]);
    /// - **no record of the document here:** refused ([`StorageError::DocumentNotHere`]), and nothing is written.
    ///
    /// An act that would be lower than the set held is refused the same way. Returns how many vectors it ended.
    pub fn delete_vectors_of_a_client(
        &self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<usize> {
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.delete_vectors_of_a_client(parent, shadow, source)
        })
    }

    /// What a delete entry stamped `delete` takes of the vectors of `source`
    /// ([`WriteScope::delete_vectors_a_delete_ends`]), in a scope of its own:
    /// one writer reads the records and removes. A delete that ends nothing
    /// costs no commit.
    pub fn delete_vectors_a_delete_ends(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
        delete: kimmy_core::Stamp,
    ) -> Result<usize> {
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.delete_vectors_a_delete_ends(collection, shadow, source, delete)
        })
    }

    /// [`WriteScope::delete_vectors_of_a_gone_document`], in a scope of its own.
    pub fn delete_vectors_of_a_gone_document(
        &self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<usize> {
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.delete_vectors_of_a_gone_document(collection, shadow, source)
        })
    }

    /// The server's empty set for `source`, in a scope of its own ([`WriteScope::put_an_empty_set_of_the_owner`]).
    /// Whether one was written.
    pub fn put_an_empty_set_of_the_owner(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
        version: kimmy_core::Stamp,
        lives: Vec<kimmy_core::Stamp>,
        config: u64,
        text_fp: [u8; 16],
    ) -> Result<bool> {
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.put_an_empty_set_of_the_owner(shadow, source, version, lives, config, text_fp)
        })
    }

    /// [`WriteScope::replace_vectors_made_under_another`], in a scope of its own. A document whose chunks are all
    /// under `config` costs no commit.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_vectors_made_under_another(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
        version: kimmy_core::Stamp,
        lives: Vec<kimmy_core::Stamp>,
        config: u64,
        text_fp: [u8; 16],
        unstamped: Unstamped,
    ) -> Result<usize> {
        self.write_batch(WriterHolder::Embedding, |scope| {
            scope.replace_vectors_made_under_another(
                shadow, source, version, lives, config, text_fp, unstamped,
            )
        })
    }

    /// How many times one shadow's chunks have been moved to other ids here: by
    /// a put that removed an id it did not rewrite. It can keep the count of
    /// chunks while changing their ids, so a graph
    /// saved before one is behind though the count agrees; the index cache
    /// compares this, not the count alone, before it adopts a graph a
    /// previous process saved (ADR-239). A chunk a peer's write removes from
    /// the shadow counts too, when it is applied here
    /// (`Engine::apply_remote_in_txn`): the owner makes the moves, and every
    /// other member receives them as an insert and a removal.
    pub fn vector_renames(&self, shadow: CollectionId) -> Result<u64> {
        let txn = self.db().begin_read()?;
        let meta = txn.open_table(crate::tables::META)?;
        read_renames(meta.get(renames_key(shadow).as_str())?.as_ref().map(|v| v.value()))
    }

    /// Visit every stored vector, with the id it is stored under. Used by
    /// search and by index rebuilds; a graph is keyed by the stored id, never
    /// by one recomputed from the record (ADR-239).
    ///
    /// A document that does not decode as a vector record is **skipped, not
    /// fatal**. A shadow collection is an ordinary collection, so a client with
    /// write access can put an arbitrary document in one; failing the scan
    /// would let a single malformed insert turn every subsequent search on that
    /// collection into a 500. Skipping costs one unusable record and keeps
    /// search available.
    ///
    /// It is logged at `warn` rather than passed over silently, because the
    /// other way to arrive here is genuine corruption.
    pub fn for_each_vector<F>(
        &self,
        shadow: &CollectionMeta,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&DocId, VectorRecord) -> Result<bool>,
    {
        self.for_each_doc(shadow, scope, |id, doc| match decode_vector(doc) {
            // An empty set stands for a document with no vectors, and no reader shows it.
            Ok(record) if record.is_empty_set() => Ok(true),
            Ok(record) => f(&id, record),
            Err(e) => {
                tracing::warn!(
                    collection = %shadow.name,
                    document = %id,
                    error = %e,
                    "skipping a document in a vector collection that is not a vector record"
                );
                Ok(true)
            }
        })
    }

    /// Scan every valid non-empty vector in `shadow` via a zero-allocation
    /// raw-BSON view, then hydrate only the winning keys selected by `select`
    /// inside the **same** read transaction (zero TOCTOU between scoring and
    /// hydration) via lightweight raw-BSON ([`HydratedVectorHit`]), skipping
    /// the `"vector"` array in O(1).
    ///
    /// Empty-set records are silently skipped. Malformed documents in the
    /// shadow collection are logged at `warn` and skipped rather than failing
    /// the scan.
    pub fn scan_vectors_and_hydrate<S, O, K, F, H>(
        &self,
        shadow: &CollectionMeta,
        scope: WalkScope,
        mut state: S,
        mut visit: F,
        select: H,
    ) -> Result<(O, Vec<(K, HydratedVectorHit)>)>
    where
        F: FnMut(&mut S, &RawVector<'_>) -> Result<bool>,
        H: FnOnce(S) -> Result<(O, Vec<(Vec<u8>, K)>)>,
    {
        let txn = self.db().begin_read()?;
        let docs = crate::walk::open_walk_table(&txn, crate::tables::DOCS, self.walk(scope))?;
        for entry in docs.range(crate::engine::doc_range(shadow.id))? {
            let (key, value) = entry?;
            let Some(body) = crate::codec::doc_record_live_body(value.value())? else {
                continue;
            };
            let key_bytes = key.value().1;
            let Some(raw_vec) = parse_or_warn_raw_vector(&shadow.name, key_bytes, body) else {
                continue;
            };
            if !visit(&mut state, &raw_vec)? {
                break;
            }
        }
        let (output, selected) = select(state)?;
        let mut hydrated = Vec::with_capacity(selected.len());
        for (key_bytes, meta) in selected {
            let Some(raw) = docs.get((shadow.id.0, key_bytes.as_slice()))? else {
                continue;
            };
            let Some(body) = crate::codec::doc_record_live_body(raw.value())? else {
                continue;
            };
            if let Some(hit) = hydrate_vector_hit(&shadow.name, &key_bytes, body) {
                hydrated.push((meta, hit));
            }
        }
        Ok((output, hydrated))
    }

    /// Hydrate lightweight hit metadata (`source`, `chunk`, `text`,
    /// `source_oldest`) for a bounded batch of stored chunk `_id`s in a single
    /// read transaction, skipping each record's `"vector"` array in O(1).
    ///
    /// When `expected_generation` is `Some(expected)`, verifies
    /// `self.vector_generation(shadow.id) == expected` **after** opening the
    /// read transaction (zero TOCTOU): returns `Ok(None)` if a write moved the
    /// generation so callers can fall back to storage re-scoring.
    pub fn hydrate_vector_hits_by_ids(
        &self,
        shadow: &CollectionMeta,
        ids: &[DocId],
        expected_generation: Option<u64>,
    ) -> Result<Option<Vec<Option<HydratedVectorHit>>>> {
        if ids.is_empty() {
            if expected_generation.is_some_and(|g| self.vector_generation(shadow.id) != g) {
                return Ok(None);
            }
            return Ok(Some(Vec::new()));
        }
        let encoded: Vec<Vec<u8>> =
            ids.iter().map(crate::docs::doc_key).collect::<Result<Vec<_>>>()?;
        let key_slices: Vec<&[u8]> = encoded.iter().map(Vec::as_slice).collect();
        self.hydrate_vector_hits_by_keys(shadow, &key_slices, expected_generation)
    }

    /// [`Self::hydrate_vector_hits_by_ids`] over pre-encoded `DOCS` keys
    /// (`RawVector::stored_key`).
    pub fn hydrate_vector_hits_by_keys(
        &self,
        shadow: &CollectionMeta,
        keys: &[&[u8]],
        expected_generation: Option<u64>,
    ) -> Result<Option<Vec<Option<HydratedVectorHit>>>> {
        let Some(rows) =
            self.hydrate_vector_hits_by_keys_with_live(shadow, keys, expected_generation, None)?
        else {
            return Ok(None);
        };
        Ok(Some(rows.into_iter().map(|opt| opt.map(|row| row.hit)).collect()))
    }

    /// [`Self::hydrate_vector_hits_by_keys`], optionally checking whether each
    /// hydrated hit's source document is still live in `live_source` inside the
    /// **same** read transaction and `DOCS` table.
    ///
    /// Each slot in the returned `Vec` is:
    /// - `None` if the shadow chunk row vanished or failed raw hydration
    ///   (signalling the caller to fall back to storage re-scoring),
    /// - `Some(LiveHydratedVectorHit)` otherwise (`is_live` is always `true`
    ///   when `live_source` is `None`).
    pub fn hydrate_vector_hits_by_keys_with_live(
        &self,
        shadow: &CollectionMeta,
        keys: &[&[u8]],
        expected_generation: Option<u64>,
        live_source: Option<&CollectionMeta>,
    ) -> Result<Option<Vec<Option<LiveHydratedVectorHit>>>> {
        if keys.is_empty() {
            if expected_generation.is_some_and(|g| self.vector_generation(shadow.id) != g) {
                return Ok(None);
            }
            return Ok(Some(Vec::new()));
        }
        let txn = self.db().begin_read()?;
        if expected_generation.is_some_and(|g| self.vector_generation(shadow.id) != g) {
            return Ok(None);
        }
        let docs = txn.open_table(crate::tables::DOCS)?;
        let mut out = Vec::with_capacity(keys.len());
        for &key in keys {
            let Some(raw) = docs.get((shadow.id.0, key))? else {
                out.push(None);
                continue;
            };
            let Some(body) = crate::codec::doc_record_live_body(raw.value())? else {
                out.push(None);
                continue;
            };
            let Some(hit) = hydrate_vector_hit(&shadow.name, key, body) else {
                out.push(None);
                continue;
            };
            let is_live = match live_source {
                Some(source) => {
                    let source_key = crate::docs::doc_key(&hit.source)?;
                    match docs.get((source.id.0, source_key.as_slice()))? {
                        Some(src_raw) => crate::codec::doc_record_is_live(src_raw.value())?,
                        None => false,
                    }
                }
                None => true,
            };
            out.push(Some(LiveHydratedVectorHit { hit, is_live }));
        }
        Ok(Some(out))
    }

    /// Score a bounded batch of candidate vector `_id`s in a single read
    /// transaction using zero-allocation raw-BSON parsing, then hydrate only
    /// the winning keys selected by `select` inside the **same** read
    /// transaction via lightweight raw-BSON ([`HydratedVectorHit`]).
    pub fn score_vectors_by_ids_and_hydrate<S, O, K, F, H>(
        &self,
        shadow: &CollectionMeta,
        ids: &[DocId],
        mut state: S,
        mut visit: F,
        select: H,
    ) -> Result<(O, Vec<(K, HydratedVectorHit)>)>
    where
        F: FnMut(&mut S, &RawVector<'_>) -> Result<bool>,
        H: FnOnce(S) -> Result<(O, Vec<(Vec<u8>, K)>)>,
    {
        if ids.is_empty() {
            let (output, _) = select(state)?;
            return Ok((output, Vec::new()));
        }
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(crate::tables::DOCS)?;
        for id in ids {
            let key = crate::docs::doc_key(id)?;
            let Some(raw) = docs.get((shadow.id.0, key.as_slice()))? else {
                continue;
            };
            let Some(body) = crate::codec::doc_record_live_body(raw.value())? else {
                continue;
            };
            let Some(raw_vec) = parse_or_warn_raw_vector(&shadow.name, &key, body) else {
                continue;
            };
            if !visit(&mut state, &raw_vec)? {
                break;
            }
        }
        let (output, selected) = select(state)?;
        let mut hydrated = Vec::with_capacity(selected.len());
        for (key_bytes, meta) in selected {
            let Some(raw) = docs.get((shadow.id.0, key_bytes.as_slice()))? else {
                continue;
            };
            let Some(body) = crate::codec::doc_record_live_body(raw.value())? else {
                continue;
            };
            if let Some(hit) = hydrate_vector_hit(&shadow.name, &key_bytes, body) {
                hydrated.push((meta, hit));
            }
        }
        Ok((output, hydrated))
    }

    /// Visit every valid non-empty vector in `shadow` via a zero-allocation
    /// raw-BSON view, without allocating `bson::Document`, `text`, or decoding
    /// float arrays unless the caller asks via [`RawVector::decode_vector_into`].
    pub fn for_each_vector_raw<F>(
        &self,
        shadow: &CollectionMeta,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(&RawVector<'_>) -> Result<bool>,
    {
        self.scan_vectors_and_hydrate(
            shadow,
            scope,
            (),
            |(), raw| f(raw),
            |()| Ok(((), Vec::<(Vec<u8>, ())>::new())),
        )?;
        Ok(())
    }

    /// Fetch a bounded batch of vector records by their stored `_id`s in a
    /// single read transaction, decoding directly from raw BSON bytes without
    /// constructing intermediate `bson::Document`s.
    ///
    /// Missing rows, tombstones, empty-set records, and malformed documents
    /// (logged at `warn`) return `None` in the corresponding slot, preserving
    /// the input order of `ids`.
    pub fn get_vectors_by_ids(
        &self,
        shadow: &CollectionMeta,
        ids: &[DocId],
    ) -> Result<Vec<Option<VectorRecord>>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(crate::tables::DOCS)?;
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            let key = crate::docs::doc_key(id)?;
            let Some(raw) = docs.get((shadow.id.0, key.as_slice()))? else {
                out.push(None);
                continue;
            };
            let Some(body) = crate::codec::doc_record_live_body(raw.value())? else {
                out.push(None);
                continue;
            };
            out.push(hydrate_vector_record(&shadow.name, &key, body));
        }
        Ok(out)
    }

    /// Whether a document's vectors need making again (ADR-239's rules, each
    /// over the chunks [`Self::get_vectors`] reads):
    ///
    /// - (a) none is held at all, since a document that has never been
    ///   embedded also needs work;
    /// - (b) one is older than the document itself, or is of its stamp and
    ///   made from another text, or was made under a configuration other than
    ///   the one fingerprinted `config` (ADR-203; a record with no
    ///   configuration fingerprint is judged as `unstamped` says,
    ///   [`VectorRecord::is_stale`]);
    /// - (c) the document's run holds a chunk whose record names another
    ///   document, or none: debris at its ids, which only its own put removes,
    ///   and which a judgement that passed it over would serve beside it.
    ///
    /// The fingerprint rides on the records this reads anyway, so the
    /// configuration costs no read of its own.
    pub fn vectors_are_stale(
        &self,
        shadow: &CollectionMeta,
        source: &DocId,
        current: SourceVersion,
        config: u64,
        unstamped: Unstamped,
    ) -> Result<bool> {
        Ok(Held::read(self, shadow, source)?.is_stale(current, config, unstamped))
    }
}

/// What a put of a set came to.
pub(crate) enum Put {
    /// The set was stored, over `replaced` vectors of the sets it replaced.
    Stored { stored: usize, replaced: usize },
    /// The set is lower than the one held, whose head this is: nothing of it was stored.
    Lower(SetHead),
    /// The set was made from what a drop of the parent ended: nothing of it was stored.
    History,
}

impl WriteScope<'_> {
    /// [`crate::Engine::put_vectors`], into this scope's transaction: one set of one document, stored by the rules of
    /// [`crate::vector_set`], with no commit of its own.
    ///
    /// The one implementation of the chunk loop. `Engine::put_vectors` is
    /// this in a scope of its own; the embedding worker calls it once per
    /// document of a provider batch inside one scope, with its position
    /// beside them (ADR-125, as amended). The write was encoded before the
    /// scope was opened ([`VectorWrite::encode`]), so nothing here but the
    /// writes themselves runs under the writer. What the document holds is
    /// read inside the scope, in its transaction: under the writer, so no
    /// other write can add or remove a chunk between the read and the
    /// replace, and seeing what the scope has written already.
    ///
    /// **A local write is one more arrival.** A set **lower** than the one held is not stored, and nothing is
    /// removed; the caller is told it stored none, and it is no error here. A **higher** one takes every record of the
    /// document first, so its rows are inserted; the same one replaces its own rows and takes the ones it does not
    /// rewrite. No removal makes a tombstone or an entry: the members that do not hold the set hear the new one, and
    /// remove the old when it arrives. What goes is chosen by stored id, never recomputed from a chunk number
    /// (ADR-239), and **debris in the document's own run** (a row there that names another document, or does not read
    /// as a chunk) goes too, which the staleness test would otherwise embed the document again for, for ever.
    ///
    /// **A set made from what the parent's bound has ended is not stored (ADR-231),** whatever its own stamp would be.
    /// And a set held that is history by that bound goes first, with no record, whatever comes of the write.
    ///
    /// The generation bump belongs to the commit, not to the write: the
    /// shadow is recorded here, when a chunk was written or removed, and
    /// `write_batch` bumps it once after the commit has landed — never
    /// inside the scope, and never for a scope that aborted. A write of no record writes nothing and records
    /// nothing. A write that removed a row also counts a move of the shadow's ids ([`crate::Engine::vector_renames`]).
    pub fn put_vectors(&mut self, shadow: &CollectionMeta, write: VectorWrite) -> Result<usize> {
        Ok(match self.put_a_set(shadow, write, false)? {
            Put::Stored { stored, .. } => stored,
            Put::Lower(_) | Put::History => 0,
        })
    }

    /// The lives of `source`'s stored state in `parent`, as this scope's transaction has it: the alive ones, or with
    /// `ended` the ones the state lists that are not alive. None for a `document` collection (it has no lives), for a
    /// document with no record, and for a record that holds no state.
    pub(crate) fn lives_of_the_stored_state(
        &self,
        parent: &CollectionMeta,
        source: &DocId,
        ended: bool,
    ) -> Result<Vec<kimmy_core::Stamp>> {
        if parent.merge_policy != kimmy_core::MergePolicy::Field {
            return Ok(Vec::new());
        }
        let key = crate::docs::doc_key(source)?;
        let docs = self.txn().open_table(crate::tables::DOCS)?;
        let Some(raw) = docs.get((parent.id.0, key.as_slice()))? else {
            return Ok(Vec::new());
        };
        let record = crate::codec::decode_doc_record_with_meta(raw.value())?;
        let Some(meta) = record.meta.as_deref() else {
            return Ok(Vec::new());
        };
        let state = crate::field_write::load(Some(meta))?;
        let options = self.engine.field_writer(parent)?.options();
        let alive: std::collections::BTreeSet<_> = state.alive(&options).into_iter().collect();
        Ok(state
            .lives
            .keys()
            .filter(|life| alive.contains(*life) != ended)
            .map(|life| crate::vector_source::life_stamp(*life))
            .collect())
    }

    /// A write that names lives its parent cannot have is refused: a `document` collection has none, and a record of
    /// a `field` collection is made from a state that has one at least. A cleanup's empty set (`marker`) names the
    /// lives it found ended and may name none: it is made where there is no state to read them from.
    fn refuse_lives_the_parent_cannot_have(
        &self,
        shadow: &CollectionMeta,
        lives: &[kimmy_core::Stamp],
        marker: bool,
    ) -> Result<()> {
        let Some(parent) = self.parent_of_the_shadow(shadow)? else {
            return Ok(());
        };
        let refused = match parent.merge_policy {
            kimmy_core::MergePolicy::Document => !lives.is_empty(),
            kimmy_core::MergePolicy::Field => lives.is_empty() && !marker,
        };
        if refused {
            return Err(StorageError::Corrupt(format!(
                "a vector record of {}.{}, a collection of merge policy {:?}, names {} lives",
                parent.db,
                parent.name,
                parent.merge_policy,
                lives.len()
            )));
        }
        Ok(())
    }

    /// Store one set of one document's records, as the order of sets and the parent's bound allow. `marker` is true
    /// for a cleanup's empty set, which names the lives it found ended and so may name none (see
    /// [`Self::refuse_lives_the_parent_cannot_have`]).
    pub(crate) fn put_a_set(
        &mut self,
        shadow: &CollectionMeta,
        write: VectorWrite,
        marker: bool,
    ) -> Result<Put> {
        let VectorWrite { document, docs, oldest, order, lives, is_empty_set } = write;
        let Some(order) = order else {
            return Ok(Put::Stored { stored: 0, replaced: 0 });
        };
        self.refuse_lives_the_parent_cannot_have(shadow, &lives, marker)?;
        // Rule 1: a non-empty chunk set whose source version is at or below its parent's floor is
        // dead and not stored (an empty set is a delete fact and is not judged by the parent's
        // floor). Asked under the writer, so the bound it is judged by is the bound it lands under.
        let effective_source = if is_empty_set {
            None
        } else {
            Some(oldest.map_or(order.source_stamp.hlc, |o| o.min(order.source_stamp.hlc)))
        };
        if self.chunks_made_from_history(shadow, effective_source)? {
            self.engine.count_vector_source_refusals(docs.len());
            crate::vector_removal::Unnamed::History.say();
            return Ok(Put::History);
        }
        let held = self.engine.read_run_in(self.txn(), shadow, &document)?;
        let mut rewritten = std::collections::HashSet::with_capacity(docs.len());
        for chunk in &docs {
            rewritten.insert(chunk.key.clone());
        }
        // A held set that is history is removed as the sweep would remove it: physically, with no entry, since an entry
        // stamped now could beat a higher set's row that arrives later at the same key.
        let (held, mut removed) =
            self.engine.remove_held_history_in(self.txn(), shadow, &document, held)?;
        // Under merge policy `field`, held non-marker chunks made from ended lives are removed first
        // (with a removal record), and a local non-marker put made from ended lives is not stored,
        // before the set order is asked.
        let life_state = match self.parent_of_the_shadow(shadow)? {
            Some(parent) => self.engine.document_life_state_in(self.txn(), &parent, &document)?,
            None => None,
        };
        let (held, ended_removed) = self.engine.remove_held_ended_lives_in(
            self.txn(),
            shadow,
            &document,
            held,
            life_state.as_ref(),
        )?;
        removed.extend(ended_removed);
        let ended = |state: &crate::vector_source::DocumentLifeState| {
            state.ended_by(&lives, order.source_stamp)
        };
        if !marker && life_state.as_ref().is_some_and(ended) {
            self.after_vector_rows_removed(shadow, &removed, &Default::default());
            crate::vector_removal::Unnamed::NeverStamped.say();
            return Ok(Put::History);
        }
        let replaced = held.chunks();
        if let Some(highest) = held.highest().filter(|highest| order.cmp_set(highest).is_lt()) {
            self.after_vector_rows_removed(shadow, &removed, &rewritten);
            // A local put is refused before any of its rows is stamped, so there is no row to name.
            crate::vector_removal::Unnamed::NeverStamped.say();
            return Ok(Put::Lower(highest));
        }

        // Every row of the run this write does not rewrite goes, each as a delete; a row at a key it does rewrite is
        // replaced in place.
        let doomed = held.rows.iter().filter(|row| !rewritten.contains(&row.key));
        removed.extend(self.delete_vector_rows(shadow, &document, doomed)?);
        self.after_vector_rows_removed(shadow, &removed, &rewritten);

        let stored = docs.len();
        for (written, chunk) in docs.into_iter().enumerate() {
            #[cfg(test)]
            chunk_fault::before_a_chunk(written)?;
            #[cfg(not(test))]
            let _ = written;
            let doc = kimmy_core::document_of_body(&chunk.body)
                .map_err(|e| StorageError::Corrupt(format!("decoding vector record: {e}")))?;
            self.replace(shadow, &chunk.id, doc, true)?;
        }
        if stored > 0 {
            self.touch_vector_generation(shadow.id);
        }
        Ok(Put::Stored { stored, replaced })
    }

    /// Remove the rows `doomed` of `source`'s run: physically, with no tombstone and no log entry, the row's entries in
    /// the ordinary indexes with it, and **named in the removal record of this transaction** (`vector_removal`). What
    /// travels is the writer's own rows: a member that does not hold them removes by its door. Returns the keys that went.
    fn delete_vector_rows<'a>(
        &mut self,
        shadow: &CollectionMeta,
        source: &DocId,
        doomed: impl IntoIterator<Item = &'a crate::vector_set::RunRow>,
    ) -> Result<Vec<Vec<u8>>> {
        // This member's own write: its cause is the record's own time.
        self.engine.remove_vector_rows_in(
            self.txn(),
            shadow,
            source,
            crate::vector_removal::Cause::ThisWrite,
            doomed,
        )
    }

    /// What follows rows removed by the rules of one set, in this scope's transaction: it commits, the vector index is
    /// told, and a move of ids is counted where a key of `removed` is not one `stored_at` writes again.
    fn after_vector_rows_removed(
        &mut self,
        shadow: &CollectionMeta,
        removed: &[Vec<u8>],
        stored_at: &std::collections::HashSet<Vec<u8>>,
    ) {
        if !removed.is_empty() {
            self.note_written();
            self.touch_vector_generation(shadow.id);
        }
        if removed.iter().any(|key| !stored_at.contains(key)) {
            self.note_vector_renames(shadow.id);
        }
    }

    /// [`crate::Engine::put_vectors_of_a_client`], into this scope's transaction.
    pub(crate) fn put_vectors_of_a_client(
        &mut self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
        write: VectorWrite,
    ) -> Result<usize> {
        let stored = match self.put_a_set(shadow, write, false)? {
            Put::Stored { stored, .. } => stored,
            Put::Lower(highest) => {
                let docs = self.txn().open_table(crate::tables::DOCS)?;
                let again = made_again_is_higher(&docs, parent, source, &highest)?;
                return Err(not_here(parent, source, again));
            }
            Put::History => 0,
        };
        self.mark_if_left_without_a_vector(parent, source)?;
        Ok(stored)
    }

    /// [`crate::Engine::delete_vectors_of_a_client`], into this scope's transaction.
    pub(crate) fn delete_vectors_of_a_client(
        &mut self,
        parent: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<usize> {
        match crate::vector_set::stored_header_in(self.txn(), parent, source)? {
            None => Err(not_here(parent, source, false)),
            Some((stamp, false)) => {
                self.delete_vectors_a_delete_ends(parent, shadow, source, stamp)
            }
            Some((stamp, true)) => {
                let set = self.engine.new_vector_set();
                // Made from the state it stands in now: the lives alive in it.
                let lives = self.lives_of_the_stored_state(parent, source, false)?;
                let empty =
                    VectorRecord::empty_set(source.clone(), stamp, set, None, lives, None, None);
                let write = VectorWrite::encode(source, &ChunkSource::from(source), &[empty])?;
                let ended = match self.put_a_set(shadow, write, false)? {
                    Put::Stored { replaced, .. } => replaced,
                    // Made from the stored version, under the writer.
                    Put::Lower(_) => return Err(not_here(parent, source, false)),
                    Put::History => 0,
                };
                self.mark_if_left_without_a_vector(parent, source)?;
                Ok(ended)
            }
        }
    }

    /// The cleanup after a delete stamped `delete` ended the document `source` of `collection`.
    ///
    /// Under merge policy `document`, records made from a version whose whole stamp is at or below
    /// the one that ended go, the empty set of `delete` apart: `delete` itself, or the version an expiry was decided on
    /// ([`Self::version_ended_by`]). Under merge policy `field`, records made from
    /// ended lives (asked inside this transaction via `document_life_state_in`) go, the cleanup's
    /// own marker apart. Where any record went, the cleanup's empty set stands in its place (naming
    /// the lives found ended under `field`, none under `document`); where nothing went, nothing is
    /// written. Nor is it where all that went was of lives that an expiry put to sleep: a marker beats every set of the lives
    /// it names, and a newer version can bring those back. Every member removes such a set as it takes the expiry
    /// (`Engine::end_the_set_of_lives_ended_without_a_delete_in`). Returns how many records went.
    pub fn delete_vectors_a_delete_ends(
        &mut self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
        delete: kimmy_core::Stamp,
    ) -> Result<usize> {
        let held = self.engine.read_run_in(self.txn(), shadow, source)?;
        let mut ended = delete;
        let (doomed_indices, marked, lives): (Vec<usize>, bool, Vec<kimmy_core::Stamp>) =
            match collection.merge_policy {
                kimmy_core::MergePolicy::Document => {
                    let Some(version) = self.version_ended_by(collection, source, delete)? else {
                        return Ok(0);
                    };
                    ended = version;
                    let indices: Vec<usize> = held
                        .rows
                        .iter()
                        .enumerate()
                        .filter(|(_, row)| {
                            row.record.as_ref().is_some_and(|r| {
                                row.named
                                    && r.source_stamp() <= ended
                                    && !(r.is_empty_set()
                                        && r.source_stamp() == ended
                                        && r.set == delete.hlc)
                            })
                        })
                        .map(|(i, _)| i)
                        .collect();
                    (indices, true, Vec::new())
                }
                kimmy_core::MergePolicy::Field => {
                    let Some(state) =
                        self.engine.document_life_state_in(self.txn(), collection, source)?
                    else {
                        return Ok(0);
                    };
                    let mut ended_lives: std::collections::BTreeSet<kimmy_core::Stamp> =
                        state.ended_lives().into_iter().collect();
                    let (mut indices, mut marked) = (Vec::new(), false);
                    for (i, row) in held.rows.iter().enumerate() {
                        if let Some(r) = row.record.as_ref()
                            && row.named
                            && !is_cleanup_marker(r)
                            && state.ended_by(&r.source_lives, r.source_stamp())
                        {
                            if !state.expired_by_age(&r.source_lives, r.source_stamp()) {
                                ended_lives.extend(r.source_lives.iter().copied());
                                marked = true;
                            }
                            indices.push(i);
                        }
                    }
                    (indices, marked, ended_lives.into_iter().collect())
                }
            };
        let doomed = doomed_indices.iter().map(|&i| &held.rows[i]);
        let removed = self.engine.remove_vector_rows_in(
            self.txn(),
            shadow,
            source,
            crate::vector_removal::Cause::At(delete.hlc),
            doomed,
        )?;
        if !marked {
            self.after_vector_rows_removed(shadow, &removed, &Default::default());
            return Ok(removed.len());
        }
        let empty = VectorRecord::cleanup_marker(source.clone(), ended, delete.hlc, lives);
        let write = VectorWrite::encode(source, &ChunkSource::from(source), &[empty])?;
        let stored_at: std::collections::HashSet<Vec<u8>> =
            write.docs.iter().map(|c| c.key.clone()).collect();
        self.after_vector_rows_removed(shadow, &removed, &stored_at);
        if !removed.is_empty() {
            self.put_a_set(shadow, write, true)?;
        }
        Ok(removed.len())
    }

    /// The version that the delete stamped `delete` ended of the document `source` of a `document` collection, with what that
    /// one beats: itself, or the version an expiry was decided on ([`kimmy_core::Place`]). That is in the delete's entry, and in
    /// its tombstone. `None` where neither is held and an older version stands: then the delete was an expiry, and what it ended
    /// is not known here.
    fn version_ended_by(
        &self,
        collection: &CollectionMeta,
        source: &DocId,
        delete: kimmy_core::Stamp,
    ) -> Result<Option<kimmy_core::Stamp>> {
        let of = |meta: Option<&[u8]>| {
            kimmy_core::Place::of_delete(delete, meta).expired_version().unwrap_or(delete)
        };
        let key = crate::codec::oplog_key(&delete);
        if let Some(raw) = self.txn().open_table(crate::tables::OPLOG)?.get(key.as_slice())? {
            let entry = crate::codec::decode_oplog_entry(&key, raw.value())?;
            return Ok(Some(of(entry.meta.as_deref())));
        }
        let key = crate::docs::doc_key(source)?;
        let docs = self.txn().open_table(crate::tables::DOCS)?;
        let Some(raw) = docs.get((collection.id.0, key.as_slice()))? else {
            return Ok(Some(delete));
        };
        let record = crate::codec::decode_doc_record_with_meta(raw.value())?;
        Ok(match record.stamp {
            at if at == delete => Some(of(record.meta.as_deref())),
            at if record.is_live() && at < delete => None,
            _ => Some(delete),
        })
    }

    /// The cleanup for a document that has gone, as the worker finds it: the stored record of `source` says what the
    /// delete was. **A tombstone** is the cleanup of the delete that made it, `D` being its stamp
    /// ([`Self::delete_vectors_a_delete_ends`]); **no record at all** is every record that names the document removed,
    /// and no empty set written, since there is no version for one to be of; a live document is not gone, and nothing
    /// is touched. Any pending due-cleanup mark for `source` is cleared in the same transaction.
    /// Returns how many records went.
    pub fn delete_vectors_of_a_gone_document(
        &mut self,
        collection: &CollectionMeta,
        shadow: &CollectionMeta,
        source: &DocId,
    ) -> Result<usize> {
        let removed = match crate::vector_set::stored_header_in(self.txn(), collection, source)? {
            Some((_, true)) => 0,
            Some((stamp, false)) => {
                self.delete_vectors_a_delete_ends(collection, shadow, source, stamp)?
            }
            None => {
                let held = self.engine.read_run_in(self.txn(), shadow, source)?;
                let removed =
                    self.delete_vector_rows(shadow, source, held.rows.iter().filter(|r| r.named))?;
                self.after_vector_rows_removed(shadow, &removed, &Default::default());
                removed.len()
            }
        };
        if clear_vector_cleanup_due_in_txn(self.txn(), collection.id, source)? {
            self.note_written();
        }
        Ok(removed)
    }

    /// The server's own empty set for the document `source`, of `version`, made against the text fingerprinted
    /// `text_fp` under the configuration fingerprinted `config`: what the owner writes where the document has no
    /// vectors to make (no text, or a provider that refused it for good). **It writes nothing over an empty set of the
    /// same version that is already the server's own for this text and configuration, nor over any empty set from
    /// above `version`:** the owner would otherwise write one at every pass. Over anything else it writes its own, once.
    /// Whether one was written; a set above it, or one made from what a drop ended, is not touched.
    pub fn put_an_empty_set_of_the_owner(
        &mut self,
        shadow: &CollectionMeta,
        source: &DocId,
        version: kimmy_core::Stamp,
        lives: Vec<kimmy_core::Stamp>,
        config: u64,
        text_fp: [u8; 16],
    ) -> Result<bool> {
        let held = self.engine.read_run_in(self.txn(), shadow, source)?;
        let settled =
            held.rows.iter().filter(|row| row.named).filter_map(|row| row.record.as_ref()).any(
                |r| {
                    r.is_empty_set()
                        && (r.source_stamp() > version
                            || (r.source_stamp() == version
                                && r.is_the_owners_empty_set(text_fp, config)))
                },
            );
        if settled {
            return Ok(false);
        }
        let set = self.engine.new_vector_set();
        let empty = VectorRecord::empty_set(
            source.clone(),
            version,
            set,
            None,
            lives,
            Some(config),
            Some(text_fp),
        );
        let write = VectorWrite::encode(source, &ChunkSource::from(source), &[empty])?;
        Ok(matches!(self.put_a_set(shadow, write, false)?, Put::Stored { .. }))
    }

    /// Replace the vectors of `source` with the server's empty set when any was made under a configuration other than
    /// the one fingerprinted `config` ([`VectorRecord::made_under_another`]; a chunk with no fingerprint is judged as
    /// `unstamped` says). The embedding worker calls it when the current configuration's provider permanently refuses
    /// the document: what it holds is another model's vectors, in another vector space, and a search would rank them
    /// against queries embedded by this one (ADR-203). Chunks already under `config` are kept, as is everything where
    /// none is of another. The records judged are the document's own, read under the writer, so no write can land
    /// between the judgement and the replacement. Returns how many vectors went.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_vectors_made_under_another(
        &mut self,
        shadow: &CollectionMeta,
        source: &DocId,
        version: kimmy_core::Stamp,
        lives: Vec<kimmy_core::Stamp>,
        config: u64,
        text_fp: [u8; 16],
        unstamped: Unstamped,
    ) -> Result<usize> {
        let held = Held::read(&*self, shadow, source)?;
        if !held.named().any(|r| r.made_under_another(config, unstamped)) {
            return Ok(0);
        }
        let chunks = held.named().filter(|r| !r.is_empty_set()).count();
        let set = self.engine.new_vector_set();
        let empty = VectorRecord::empty_set(
            source.clone(),
            version,
            set,
            None,
            lives,
            Some(config),
            Some(text_fp),
        );
        let write = VectorWrite::encode(source, &ChunkSource::from(source), &[empty])?;
        Ok(match self.put_a_set(shadow, write, false)? {
            Put::Stored { .. } => chunks,
            Put::Lower(_) | Put::History => 0,
        })
    }
}

/// Whether `record` is a cleanup's own empty-set marker.
fn is_cleanup_marker(record: &VectorRecord) -> bool {
    record.marker
}

/// Remove the due-cleanup mark for `(collection, source)` inside `txn`. Returns true if a mark was
/// present and removed.
fn clear_vector_cleanup_due_in_txn(
    txn: &crate::engine::WriteTxn<'_>,
    collection: CollectionId,
    source: &DocId,
) -> Result<bool> {
    let key = crate::docs::doc_key(source)?;
    let mut table = txn.open_table(crate::tables::VECTOR_CLEANUP_DUE)?;
    Ok(table.remove((collection.0, key.as_slice()))?.is_some())
}

/// The refusal of a client's act on the vectors of `source` that this member cannot take yet.
fn not_here(parent: &CollectionMeta, source: &DocId, make_again: bool) -> StorageError {
    StorageError::DocumentNotHere {
        db: parent.db.clone(),
        collection: parent.name.clone(),
        id: source.to_string(),
        make_again,
    }
}

/// Whether a client's set of `source` that is lower than `held` would be higher if it were made again, of the document
/// that `docs` has now. It would not where the set held is of a version above the stored one: the document has not come.
/// A document that is gone is one to look at again, since that is another answer. So is a cleanup's marker that is
/// ordered by lives, which this does not read.
fn made_again_is_higher(
    docs: &impl ReadableTable<(u64, &'static [u8]), &'static [u8]>,
    parent: &CollectionMeta,
    source: &DocId,
    held: &SetHead,
) -> Result<bool> {
    let key = crate::docs::doc_key(source)?;
    let Some(raw) = docs.get((parent.id.0, key.as_slice()))? else { return Ok(true) };
    let (stamp, live) = crate::codec::doc_record_header(raw.value())?;
    let by_lives = held.marker && parent.merge_policy == kimmy_core::MergePolicy::Field;
    Ok(!live || by_lives || held.source_stamp <= stamp)
}

/// Where one document's chunks are read from: the engine's own read, or a
/// scope's transaction, under the writer and seeing what the scope has
/// already written, which a decision the scope then writes by must see.
trait ShadowRead {
    /// Visit the shadow's documents after each encoded key of `afters` in turn,
    /// **in one read**, so what one place says is never judged beside what
    /// another said at another moment: `f` is told which, and answers `false`
    /// to end that one.
    fn docs_after_each(
        &self,
        shadow: &CollectionMeta,
        afters: &[Vec<u8>],
        f: &mut dyn FnMut(usize, DocId, bson::Document) -> Result<bool>,
    ) -> Result<()>;
}

impl ShadowRead for crate::Engine {
    fn docs_after_each(
        &self,
        shadow: &CollectionMeta,
        afters: &[Vec<u8>],
        f: &mut dyn FnMut(usize, DocId, bson::Document) -> Result<bool>,
    ) -> Result<()> {
        // One document's chunks, which is bounded: `Request`, so only the drain's
        // deadline ends it.
        self.for_each_doc_after_each(shadow, afters, WalkScope::Request, f)
    }
}

/// The shadow in the last flushed state ([`crate::Engine::consumer_read`]).
struct FlushedShadow<'e> {
    engine: &'e crate::Engine,
    read: crate::collection_names::Read,
}

impl ShadowRead for FlushedShadow<'_> {
    fn docs_after_each(
        &self,
        shadow: &CollectionMeta,
        afters: &[Vec<u8>],
        f: &mut dyn FnMut(usize, DocId, bson::Document) -> Result<bool>,
    ) -> Result<()> {
        self.engine.for_each_doc_after_each_in(&self.read, shadow, afters, WalkScope::Request, f)
    }
}

impl ShadowRead for WriteScope<'_> {
    fn docs_after_each(
        &self,
        shadow: &CollectionMeta,
        afters: &[Vec<u8>],
        f: &mut dyn FnMut(usize, DocId, bson::Document) -> Result<bool>,
    ) -> Result<()> {
        for (i, after) in afters.iter().enumerate() {
            self.for_each_doc_after(shadow, Some(after), |id, doc| f(i, id, doc))?;
        }
        Ok(())
    }
}

/// Visit one document's chunks, its run, in one read, whatever their records
/// hold: every key under [`VectorRecord::run_prefix`] whose parse names a
/// source of the document ([`ChunkSource::is_of`]), with that source and its
/// chunk number.
///
/// Chunk ids are String keys, and a string key encodes byte-for-byte in `_id`
/// order, so the run is a contiguous range of the shadow collection: its scan
/// starts just past the encoded prefix — which sorts before every key that
/// extends it — and stops at the first key that does not carry it. Reading a
/// document's chunks therefore costs its chunk count, not the collection's.
///
/// The prefix alone is not proof of ownership: a String may itself contain
/// `#`, so `a#1#0` (document `a#1`, chunk 0) sits inside `a#`'s run. Each key
/// is parsed and its source compared, and a key inside the run that belongs to
/// another document is passed over rather than ending the scan.
fn visit_document(
    view: &impl ShadowRead,
    shadow: &CollectionMeta,
    document: &DocId,
    mut run: impl FnMut(DocId, ChunkSource, u32, bson::Document),
) -> Result<()> {
    let prefix = VectorRecord::run_prefix(document);
    let after = kimmy_core::keyenc::encode(&bson::Bson::String(prefix.clone()))?;
    view.docs_after_each(shadow, &[after], &mut |_, id, doc| {
        // Strings sort together, so the first non-string key — or the first
        // string outside the prefix — is the end of the run.
        let DocId::String(raw) = &id else {
            return Ok(false);
        };
        if !raw.starts_with(prefix.as_str()) {
            return Ok(false);
        }
        if let Some((source, chunk)) = VectorRecord::parse_id(&id)
            && source.is_of(document)
        {
            run(id, source, chunk, doc);
        }
        Ok(true)
    })
}

/// Whether a stored chunk's record names `document` as its source.
fn names(doc: bson::Document, document: &DocId) -> bool {
    decode_vector(doc).is_ok_and(|record| record.source == *document)
}

/// What a shadow holds of one document, read for the per-document rules of
/// ADR-239.
struct Held {
    document: DocId,
    /// Every key of the document's run, as its record, `None` where the
    /// record does not decode.
    run: Vec<Option<VectorRecord>>,
}

impl Held {
    fn read(view: &impl ShadowRead, shadow: &CollectionMeta, document: &DocId) -> Result<Self> {
        let mut run = Vec::new();
        visit_document(view, shadow, document, |id, _, _, doc| {
            let record = match decode_vector(doc) {
                Ok(record) => Some(record),
                Err(e) => {
                    tracing::warn!(
                        collection = %shadow.name,
                        document = %id,
                        error = %e,
                        "skipping a document in a vector collection that is not a vector record"
                    );
                    None
                }
            };
            run.push(record);
        })?;
        Ok(Self { document: document.clone(), run })
    }

    /// The run's chunks whose record names the document.
    fn named(&self) -> impl Iterator<Item = &VectorRecord> {
        self.run.iter().filter_map(|r| r.as_ref()).filter(|r| r.source == self.document)
    }

    /// What is served for the document, once per chunk number and in chunk
    /// order: the run's chunks that name it.
    fn served(self) -> Vec<VectorRecord> {
        let Self { document, run } = self;
        let mut by_chunk: std::collections::BTreeMap<u32, VectorRecord> = Default::default();
        // No reader of vectors shows an empty set: it says the document has none.
        for record in
            run.into_iter().flatten().filter(|r| r.source == document && !r.is_empty_set())
        {
            by_chunk.insert(record.chunk, record);
        }
        by_chunk.into_values().collect()
    }

    /// Rules (a) to (c) of [`crate::Engine::vectors_are_stale`].
    fn is_stale(&self, current: SourceVersion, config: u64, unstamped: Unstamped) -> bool {
        let none = self.named().next().is_none();
        let behind = self.named().any(|r| r.is_stale(current, config, unstamped));
        let debris = self.named().count() < self.run.len();
        none || behind || debris
    }
}

/// META key counting the moves of one shadow's chunks to other ids.
fn renames_key(shadow: CollectionId) -> String {
    format!("vector_renames:{}", shadow.0)
}

/// Count one move of each shadow's chunk ids, inside the transaction that
/// commits the scope that moved them ([`WriteScope::note_vector_renames`]).
pub(crate) fn bump_vector_renames(txn: &WriteTxn<'_>, shadows: &[CollectionId]) -> Result<()> {
    if shadows.is_empty() {
        return Ok(());
    }
    let mut meta = txn.open_table(crate::tables::META)?;
    for shadow in shadows {
        let key = renames_key(*shadow);
        let now = read_renames(meta.get(key.as_str())?.as_ref().map(|v| v.value()))?;
        meta.insert(key.as_str(), &(now + 1).to_be_bytes()[..])?;
    }
    Ok(())
}

fn read_renames(raw: Option<&[u8]>) -> Result<u64> {
    match raw {
        None => Ok(0),
        Some(raw) => Ok(u64::from_be_bytes(
            raw.try_into()
                .map_err(|_| StorageError::Corrupt("vector renames is not 8 bytes".into()))?,
        )),
    }
}

/// META key holding one consumer's oplog position.
fn consumer_key(consumer: &str) -> String {
    format!("consumer_position:{consumer}")
}

fn fingerprint_key(collection: CollectionId) -> String {
    format!("vector_config:{}", collection.0)
}

const RESCAN_PREFIX: &str = "vector_rescan:";
const RESCAN_END: &str = "vector_rescan;";
/// The counter the marks are numbered from, outside the marks' own range: kept apart from them, so that clearing a mark
/// never gives its number out again.
const RESCAN_SEQUENCE: &str = "vector_rescan_sequence";

/// What writing a mark did ([`crate::Engine::put_vector_rescan`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RescanPut {
    /// The mark this one replaced: whether it forced, and its number.
    pub replaced: Option<(bool, u64)>,
    /// Whether the mark now stored forces the scan: the stronger kind of the two stands.
    pub force: bool,
    /// The new mark's number.
    pub sequence: u64,
}

fn decode_sequence(raw: &[u8]) -> Result<u64> {
    let bytes: [u8; 8] = raw
        .try_into()
        .map_err(|_| StorageError::Corrupt("the vector rescan sequence is not a number".into()))?;
    Ok(u64::from_be_bytes(bytes))
}

/// A stored mark: `check` or `force`, `:`, and its number.
fn decode_rescan(raw: &[u8]) -> Result<(bool, u64)> {
    let corrupt = || StorageError::Corrupt("vector rescan is not check or force".into());
    let text = std::str::from_utf8(raw).map_err(|_| corrupt())?;
    let (kind, sequence) = text.split_once(':').ok_or_else(corrupt)?;
    let force = match kind {
        "force" => true,
        "check" => false,
        _ => return Err(corrupt()),
    };
    Ok((force, sequence.parse().map_err(|_| corrupt())?))
}

/// Write the mark of `collection` into `txn`, under a new number. **A mark write keeps the stronger kind:** a `check`
/// written over a standing `force` would lose a forced backfill at the next start.
pub(crate) fn mark_for_rescan_in_txn(
    txn: &crate::capture::Txn,
    collection: CollectionId,
    force: bool,
) -> Result<RescanPut> {
    let mut meta = txn.open_table(crate::tables::META)?;
    let key = rescan_key(collection);
    let replaced = match meta.get(key.as_str())? {
        Some(raw) => Some(decode_rescan(raw.value())?),
        None => None,
    };
    let sequence = match meta.get(RESCAN_SEQUENCE)? {
        Some(raw) => decode_sequence(raw.value())?,
        None => 0,
    } + 1;
    meta.insert(RESCAN_SEQUENCE, sequence.to_be_bytes().as_slice())?;
    let force = force || replaced.is_some_and(|(forced, _)| forced);
    let kind = if force { "force" } else { "check" };
    meta.insert(key.as_str(), format!("{kind}:{sequence}").as_bytes())?;
    Ok(RescanPut { replaced, force, sequence })
}

fn rescan_key(collection: CollectionId) -> String {
    format!("{RESCAN_PREFIX}{}", collection.0)
}

fn decode_vector(doc: bson::Document) -> Result<VectorRecord> {
    bson::deserialize_from_document(doc)
        .map_err(|e| StorageError::Corrupt(format!("decoding vector record: {e}")))
}

/// Borrowed form of [`DocId`] parsed directly from raw BSON without allocating
/// for `ObjectId`, `Int64`, `Decimal128`, or when `String`/`Binary` is only
/// inspected.
#[derive(Clone, Copy, Debug)]
enum RawDocId<'a> {
    ObjectId(bson::oid::ObjectId),
    String(&'a str),
    Int64(i64),
    Binary { subtype: u8, bytes: &'a [u8] },
    Decimal128(kimmy_core::Decimal128Id),
}

impl RawDocId<'_> {
    fn to_doc_id(self) -> DocId {
        match self {
            Self::ObjectId(oid) => DocId::ObjectId(oid),
            Self::String(s) => DocId::String(s.to_owned()),
            Self::Int64(v) => DocId::Int64(v),
            Self::Binary { subtype, bytes } => DocId::Binary { subtype, bytes: bytes.to_vec() },
            Self::Decimal128(d) => DocId::Decimal128(d),
        }
    }
}

/// Lightweight metadata for a winning vector search hit, parsed directly from
/// raw BSON without deserializing the `"vector"` float array.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HydratedVectorHit {
    pub source: DocId,
    pub chunk: u32,
    pub text: String,
    pub source_oldest: Option<Hlc>,
}

/// A hydrated vector hit paired with whether its source document is live in the
/// same read transaction ([`Engine::hydrate_vector_hits_by_keys_with_live`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveHydratedVectorHit {
    pub hit: HydratedVectorHit,
    pub is_live: bool,
}

/// Zero-allocation borrowed view of a validated, non-empty [`VectorRecord`]
/// stored as raw BSON bytes in a shadow collection's `DOCS` table.
pub struct RawVector<'a> {
    stored_key: &'a [u8],
    stored_id_str: Option<&'a str>,
    source: RawDocId<'a>,
    chunk: u32,
    vector: &'a bson::RawArray,
}

impl<'a> RawVector<'a> {
    /// Encoded `DOCS` table key bytes for this row, for snapshot-consistent
    /// point lookups inside [`crate::Engine::scan_vectors_and_hydrate`].
    pub fn stored_key(&self) -> &'a [u8] {
        self.stored_key
    }

    /// The stored `_id` as a string slice when `_id` is a BSON string (all
    /// normal chunk keys). `None` if a client inserted a non-string `_id` into
    /// the shadow collection.
    pub fn stored_id_str(&self) -> Option<&'a str> {
        self.stored_id_str
    }

    /// The source document id (`VectorRecord::source`).
    pub fn source(&self) -> DocId {
        self.source.to_doc_id()
    }

    /// Whether `allowed` admits this chunk's source document. Avoids heap
    /// allocation when `allowed` is `None` or for `ObjectId`, `Int64`, and
    /// `Decimal128` sources.
    pub fn is_admitted(&self, allowed: Option<&std::collections::HashSet<DocId>>) -> bool {
        let Some(allowed) = allowed else {
            return true;
        };
        allowed.contains(&self.source.to_doc_id())
    }

    /// The chunk index (`VectorRecord::chunk`).
    pub fn chunk(&self) -> u32 {
        self.chunk
    }

    /// A readable identifier for warning logs if deferred vector decoding fails.
    pub fn display_id(&self) -> String {
        match self.stored_id_str {
            Some(s) => s.to_owned(),
            None => hex_key(self.stored_key),
        }
    }

    /// Decode the record's embedding floats into `buf`, reusing `buf`'s
    /// capacity across rows.
    ///
    /// Accepts BSON `Double`, `Int32`, and `Int64` elements. When
    /// `expected_dim` is `Some(d)`, returns `Ok(false)` early if the vector
    /// width differs from `d`. Returns `Err` if any visited element is
    /// non-numeric or malformed BSON so callers can warn-and-skip cleanly.
    pub fn decode_vector_into(
        &self,
        expected_dim: Option<usize>,
        buf: &mut Vec<f32>,
    ) -> Result<bool> {
        buf.clear();
        if let Some(dim) = expected_dim {
            buf.reserve(dim);
        }
        let bytes = self.vector.as_bytes();
        if bytes.len() < 5 || bytes[bytes.len() - 1] != 0 {
            return Err(StorageError::Corrupt("corrupt BSON vector array".into()));
        }
        let end = bytes.len() - 1;
        let mut pos = 4usize;
        while pos < end {
            let tag = bytes[pos];
            pos += 1;
            let mut key_valid_ascii = true;
            let mut found_nul = false;
            while pos < end {
                let b = bytes[pos];
                pos += 1;
                if b == 0 {
                    found_nul = true;
                    break;
                }
                if b >= 0x80 {
                    key_valid_ascii = false;
                }
            }
            if !found_nul {
                return Err(StorageError::Corrupt("unterminated key in BSON vector array".into()));
            }
            if !key_valid_ascii {
                return self.decode_vector_into_slow(expected_dim, buf);
            }
            let val = match tag {
                // BSON Double
                0x01 => {
                    if pos + 8 > end {
                        return Err(StorageError::Corrupt(
                            "truncated double in BSON vector array".into(),
                        ));
                    }
                    let bits = u64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8 bytes"));
                    pos += 8;
                    f64::from_bits(bits) as f32
                }
                // BSON Int32
                0x10 => {
                    if pos + 4 > end {
                        return Err(StorageError::Corrupt(
                            "truncated int32 in BSON vector array".into(),
                        ));
                    }
                    let v = i32::from_le_bytes(bytes[pos..pos + 4].try_into().expect("4 bytes"));
                    pos += 4;
                    v as f32
                }
                // BSON Int64
                0x12 => {
                    if pos + 8 > end {
                        return Err(StorageError::Corrupt(
                            "truncated int64 in BSON vector array".into(),
                        ));
                    }
                    let v = i64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8 bytes"));
                    pos += 8;
                    v as f32
                }
                other => {
                    return Err(StorageError::Corrupt(format!(
                        "non-numeric element type {other:#x} in vector array"
                    )));
                }
            };
            if expected_dim.is_some_and(|dim| buf.len() == dim) {
                return Ok(false);
            }
            buf.push(val);
        }
        Ok(expected_dim.is_none_or(|dim| buf.len() == dim))
    }

    fn decode_vector_into_slow(
        &self,
        expected_dim: Option<usize>,
        buf: &mut Vec<f32>,
    ) -> Result<bool> {
        buf.clear();
        for elem in self.vector.into_iter() {
            let val = match elem
                .map_err(|e| StorageError::Corrupt(format!("corrupt vector array: {e}")))?
            {
                bson::raw::RawBsonRef::Double(v) => v as f32,
                bson::raw::RawBsonRef::Int32(v) => v as f32,
                bson::raw::RawBsonRef::Int64(v) => v as f32,
                other => {
                    return Err(StorageError::Corrupt(format!(
                        "non-numeric element {:?} in vector array",
                        other.element_type()
                    )));
                }
            };
            if expected_dim.is_some_and(|dim| buf.len() == dim) {
                return Ok(false);
            }
            buf.push(val);
        }
        Ok(expected_dim.is_none_or(|dim| buf.len() == dim))
    }

    /// Validate that every element in `vector` is a BSON numeric value
    /// (`Double`, `Int32`, or `Int64`) without allocating or storing floats.
    pub fn validate_vector(&self) -> Result<()> {
        let bytes = self.vector.as_bytes();
        if bytes.len() < 5 || bytes[bytes.len() - 1] != 0 {
            return Err(StorageError::Corrupt("corrupt BSON vector array".into()));
        }
        let end = bytes.len() - 1;
        let mut pos = 4usize;
        while pos < end {
            let tag = bytes[pos];
            pos += 1;
            let mut key_valid_ascii = true;
            let mut found_nul = false;
            while pos < end {
                let b = bytes[pos];
                pos += 1;
                if b == 0 {
                    found_nul = true;
                    break;
                }
                if b >= 0x80 {
                    key_valid_ascii = false;
                }
            }
            if !found_nul {
                return Err(StorageError::Corrupt("unterminated key in BSON vector array".into()));
            }
            if !key_valid_ascii {
                return self.validate_vector_slow();
            }
            let width = match tag {
                // BSON Double / Int64
                0x01 | 0x12 => 8,
                // BSON Int32
                0x10 => 4,
                other => {
                    return Err(StorageError::Corrupt(format!(
                        "non-numeric element type {other:#x} in vector array"
                    )));
                }
            };
            if pos + width > end {
                return Err(StorageError::Corrupt(
                    "truncated numeric element in BSON vector array".into(),
                ));
            }
            pos += width;
        }
        Ok(())
    }

    fn validate_vector_slow(&self) -> Result<()> {
        for elem in self.vector.into_iter() {
            match elem.map_err(|e| StorageError::Corrupt(format!("corrupt vector array: {e}")))? {
                bson::raw::RawBsonRef::Double(_)
                | bson::raw::RawBsonRef::Int32(_)
                | bson::raw::RawBsonRef::Int64(_) => {}
                other => {
                    return Err(StorageError::Corrupt(format!(
                        "non-numeric element {:?} in vector array",
                        other.element_type()
                    )));
                }
            }
        }
        Ok(())
    }
}

fn hex_key(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn warn_malformed_vector(
    shadow_name: &str,
    key_bytes: &[u8],
    body: &[u8],
    error: &dyn std::fmt::Display,
) {
    let doc_label = bson::RawDocument::from_bytes(body)
        .ok()
        .and_then(|raw| raw.get("_id").ok().flatten())
        .and_then(|id| match id {
            bson::raw::RawBsonRef::String(s) => Some(s.to_owned()),
            bson::raw::RawBsonRef::Int64(v) => Some(v.to_string()),
            bson::raw::RawBsonRef::Int32(v) => Some(v.to_string()),
            bson::raw::RawBsonRef::ObjectId(oid) => Some(oid.to_hex()),
            _ => None,
        })
        .unwrap_or_else(|| hex_key(key_bytes));
    tracing::warn!(
        collection = %shadow_name,
        document = %doc_label,
        error = %error,
        "skipping a document in a vector collection that is not a vector record"
    );
}

fn parse_or_warn_raw_vector<'a>(
    shadow_name: &str,
    key_bytes: &'a [u8],
    body: &'a [u8],
) -> Option<RawVector<'a>> {
    match parse_raw_vector(key_bytes, body) {
        Ok(view) => view,
        Err(e) => {
            warn_malformed_vector(shadow_name, key_bytes, body, &e);
            None
        }
    }
}

fn hydrate_vector_hit(
    shadow_name: &str,
    key_bytes: &[u8],
    body: &[u8],
) -> Option<HydratedVectorHit> {
    match parse_raw_vector_parts(key_bytes, body) {
        Ok(Some(parts)) => Some(HydratedVectorHit {
            source: parts.raw.source(),
            chunk: parts.raw.chunk(),
            text: parts.text.to_owned(),
            source_oldest: parts.source_oldest,
        }),
        Ok(None) => None,
        Err(e) => {
            warn_malformed_vector(shadow_name, key_bytes, body, &e);
            None
        }
    }
}

fn hydrate_vector_record(shadow_name: &str, key_bytes: &[u8], body: &[u8]) -> Option<VectorRecord> {
    match bson::deserialize_from_slice::<VectorRecord>(body) {
        // An empty set stands for a document with no vectors: no reader shows it.
        Ok(record) if !record.is_empty_set() => Some(record),
        Ok(_) => None,
        Err(e) => {
            warn_malformed_vector(shadow_name, key_bytes, body, &e);
            None
        }
    }
}

const VF_SOURCE: u16 = 1 << 0;
const VF_CHUNK: u16 = 1 << 1;
const VF_SOURCE_HLC: u16 = 1 << 2;
const VF_SOURCE_NODE: u16 = 1 << 3;
const VF_SOURCE_EPOCH: u16 = 1 << 4;
const VF_SOURCE_LIVES: u16 = 1 << 5;
const VF_SET: u16 = 1 << 6;
const VF_VECTOR: u16 = 1 << 7;
const VF_TEXT: u16 = 1 << 8;
const VF_SOURCE_OLDEST: u16 = 1 << 9;
const VF_TEXT_FP: u16 = 1 << 10;
const VF_MARKER: u16 = 1 << 11;
const VF_CONFIG: u16 = 1 << 12;

const VF_REQUIRED: u16 = VF_SOURCE
    | VF_CHUNK
    | VF_SOURCE_HLC
    | VF_SOURCE_NODE
    | VF_SOURCE_EPOCH
    | VF_SOURCE_LIVES
    | VF_SET
    | VF_VECTOR
    | VF_TEXT
    | VF_SOURCE_OLDEST
    | VF_TEXT_FP;

fn mark_field(seen: &mut u16, bit: u16, name: &str) -> Result<()> {
    if *seen & bit != 0 {
        return Err(StorageError::Corrupt(format!("duplicate field `{name}` in vector record")));
    }
    *seen |= bit;
    Ok(())
}

fn parse_raw_hlc(doc: &bson::RawDocument) -> Result<Hlc> {
    let mut wall_ms: Option<u64> = None;
    let mut counter: Option<u16> = None;
    for elem in doc.iter_elements() {
        let elem = elem.map_err(|e| StorageError::Corrupt(format!("corrupt hlc bson: {e}")))?;
        match elem.key().as_str() {
            "wall_ms" => {
                if wall_ms.is_some() {
                    return Err(StorageError::Corrupt("duplicate hlc.wall_ms".into()));
                }
                let v = match elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt hlc.wall_ms: {e}")))?
                {
                    bson::raw::RawBsonRef::Int64(v) => u64::try_from(v).ok(),
                    bson::raw::RawBsonRef::Int32(v) => u64::try_from(v).ok(),
                    _ => None,
                }
                .ok_or_else(|| StorageError::Corrupt("invalid hlc.wall_ms".into()))?;
                wall_ms = Some(v);
            }
            "counter" => {
                if counter.is_some() {
                    return Err(StorageError::Corrupt("duplicate hlc.counter".into()));
                }
                let v = match elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt hlc.counter: {e}")))?
                {
                    bson::raw::RawBsonRef::Int32(v) => u16::try_from(v).ok(),
                    bson::raw::RawBsonRef::Int64(v) => u16::try_from(v).ok(),
                    _ => None,
                }
                .ok_or_else(|| StorageError::Corrupt("invalid hlc.counter".into()))?;
                counter = Some(v);
            }
            _ => {}
        }
    }
    match (wall_ms, counter) {
        (Some(wall_ms), Some(counter)) => Ok(Hlc::new(wall_ms, counter)),
        _ => Err(StorageError::Corrupt("missing hlc fields".into())),
    }
}

fn validate_raw_hlc(doc: &bson::RawDocument) -> Result<()> {
    parse_raw_hlc(doc).map(|_| ())
}

fn validate_raw_epoch(val: bson::raw::RawBsonRef<'_>) -> Result<()> {
    match val {
        bson::raw::RawBsonRef::String(s) if kimmy_core::Epoch::from_hex(s).is_some() => Ok(()),
        bson::raw::RawBsonRef::Binary(b)
            if b.subtype == bson::spec::BinarySubtype::Generic
                && b.bytes.len() == kimmy_core::Epoch::LEN =>
        {
            Ok(())
        }
        _ => Err(StorageError::Corrupt("invalid epoch in vector record".into())),
    }
}

fn validate_raw_stamp(doc: &bson::RawDocument) -> Result<()> {
    let mut has_hlc = false;
    let mut has_node = false;
    let mut has_epoch = false;
    for elem in doc.iter_elements() {
        let elem = elem.map_err(|e| StorageError::Corrupt(format!("corrupt stamp bson: {e}")))?;
        match elem.key().as_str() {
            "hlc" => {
                if has_hlc {
                    return Err(StorageError::Corrupt("duplicate stamp.hlc".into()));
                }
                let bson::raw::RawBsonRef::Document(hlc) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt stamp.hlc: {e}")))?
                else {
                    return Err(StorageError::Corrupt("stamp.hlc must be a document".into()));
                };
                validate_raw_hlc(hlc)?;
                has_hlc = true;
            }
            "node" => {
                if has_node {
                    return Err(StorageError::Corrupt("duplicate stamp.node".into()));
                }
                let bson::raw::RawBsonRef::String(s) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt stamp.node: {e}")))?
                else {
                    return Err(StorageError::Corrupt("stamp.node must be a string".into()));
                };
                s.parse::<kimmy_core::NodeId>()
                    .map_err(|_| StorageError::Corrupt("invalid stamp.node".into()))?;
                has_node = true;
            }
            "epoch" => {
                if has_epoch {
                    return Err(StorageError::Corrupt("duplicate stamp.epoch".into()));
                }
                let val = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt stamp.epoch: {e}")))?;
                validate_raw_epoch(val)?;
                has_epoch = true;
            }
            _ => {}
        }
    }
    if has_hlc && has_node && has_epoch {
        Ok(())
    } else {
        Err(StorageError::Corrupt("missing stamp fields".into()))
    }
}

fn validate_raw_text_fp(val: bson::raw::RawBsonRef<'_>) -> Result<()> {
    match val {
        bson::raw::RawBsonRef::Null => Ok(()),
        bson::raw::RawBsonRef::Binary(b)
            if b.subtype == bson::spec::BinarySubtype::Generic && b.bytes.len() == 16 =>
        {
            Ok(())
        }
        bson::raw::RawBsonRef::Array(arr) => {
            let mut count = 0usize;
            for item in arr.into_iter() {
                let ok = match item
                    .map_err(|e| StorageError::Corrupt(format!("corrupt text_fp array: {e}")))?
                {
                    bson::raw::RawBsonRef::Int32(v) => u8::try_from(v).is_ok(),
                    bson::raw::RawBsonRef::Int64(v) => u8::try_from(v).is_ok(),
                    _ => false,
                };
                if !ok {
                    return Err(StorageError::Corrupt("invalid byte in text_fp array".into()));
                }
                count += 1;
            }
            if count == 16 {
                Ok(())
            } else {
                Err(StorageError::Corrupt("text_fp array must have 16 bytes".into()))
            }
        }
        _ => Err(StorageError::Corrupt("invalid text_fp in vector record".into())),
    }
}

fn parse_raw_doc_id(doc: &bson::RawDocument) -> Result<RawDocId<'_>> {
    let mut iter = doc.iter_elements();
    let elem = iter
        .next()
        .ok_or_else(|| StorageError::Corrupt("empty DocId document".into()))?
        .map_err(|e| StorageError::Corrupt(format!("corrupt DocId bson: {e}")))?;
    if iter.next().is_some() {
        return Err(StorageError::Corrupt("DocId document has multiple variants".into()));
    }
    let val =
        elem.value().map_err(|e| StorageError::Corrupt(format!("corrupt DocId value: {e}")))?;
    match elem.key().as_str() {
        "ObjectId" => match val {
            bson::raw::RawBsonRef::ObjectId(oid) => Ok(RawDocId::ObjectId(oid)),
            _ => Err(StorageError::Corrupt("DocId::ObjectId expects ObjectId".into())),
        },
        "String" => match val {
            bson::raw::RawBsonRef::String(s) => Ok(RawDocId::String(s)),
            _ => Err(StorageError::Corrupt("DocId::String expects String".into())),
        },
        "Int64" => match val {
            bson::raw::RawBsonRef::Int64(v) => Ok(RawDocId::Int64(v)),
            bson::raw::RawBsonRef::Int32(v) => Ok(RawDocId::Int64(i64::from(v))),
            _ => Err(StorageError::Corrupt("DocId::Int64 expects integer".into())),
        },
        "Binary" => {
            let bson::raw::RawBsonRef::Document(inner) = val else {
                return Err(StorageError::Corrupt("DocId::Binary expects document".into()));
            };
            let mut subtype: Option<u8> = None;
            let mut bytes: Option<&[u8]> = None;
            for field in inner.iter_elements() {
                let field = field
                    .map_err(|e| StorageError::Corrupt(format!("corrupt DocId::Binary: {e}")))?;
                match field.key().as_str() {
                    "subtype" => {
                        if subtype.is_some() {
                            return Err(StorageError::Corrupt(
                                "duplicate DocId::Binary.subtype".into(),
                            ));
                        }
                        let v = match field.value().map_err(|e| {
                            StorageError::Corrupt(format!("corrupt DocId::Binary.subtype: {e}"))
                        })? {
                            bson::raw::RawBsonRef::Int32(n) => u8::try_from(n).ok(),
                            bson::raw::RawBsonRef::Int64(n) => u8::try_from(n).ok(),
                            _ => None,
                        }
                        .ok_or_else(|| {
                            StorageError::Corrupt("invalid DocId::Binary.subtype".into())
                        })?;
                        subtype = Some(v);
                    }
                    "bytes" => {
                        if bytes.is_some() {
                            return Err(StorageError::Corrupt(
                                "duplicate DocId::Binary.bytes".into(),
                            ));
                        }
                        let bson::raw::RawBsonRef::Binary(b) = field.value().map_err(|e| {
                            StorageError::Corrupt(format!("corrupt DocId::Binary.bytes: {e}"))
                        })?
                        else {
                            return Err(StorageError::Corrupt(
                                "DocId::Binary.bytes expects binary".into(),
                            ));
                        };
                        if b.subtype != bson::spec::BinarySubtype::Generic {
                            return Err(StorageError::Corrupt(
                                "DocId::Binary.bytes expects generic binary subtype".into(),
                            ));
                        }
                        bytes = Some(b.bytes);
                    }
                    _ => {}
                }
            }
            match (subtype, bytes) {
                (Some(subtype), Some(bytes)) => Ok(RawDocId::Binary { subtype, bytes }),
                _ => Err(StorageError::Corrupt("missing DocId::Binary fields".into())),
            }
        }
        "Decimal128" => {
            let bson::raw::RawBsonRef::Binary(b) = val else {
                return Err(StorageError::Corrupt("DocId::Decimal128 expects binary".into()));
            };
            if b.subtype != bson::spec::BinarySubtype::Generic {
                return Err(StorageError::Corrupt(
                    "DocId::Decimal128 expects generic binary subtype".into(),
                ));
            }
            let id = kimmy_core::Decimal128Id::from_bytes(b.bytes).ok_or_else(|| {
                StorageError::Corrupt("invalid canonical Decimal128 DocId".into())
            })?;
            Ok(RawDocId::Decimal128(id))
        }
        other => Err(StorageError::Corrupt(format!("unknown DocId variant `{other}`"))),
    }
}

struct RawVectorParts<'a> {
    raw: RawVector<'a>,
    text: &'a str,
    source_oldest: Option<Hlc>,
}

/// Parse and validate a raw BSON document as a [`VectorRecord`] in a single
/// pass with zero allocations.
///
/// Returns `Ok(None)` for a valid empty-set record (`vector` is empty),
/// `Ok(Some(RawVector))` for a valid non-empty vector record, and `Err(...)`
/// for any document that does not conform to [`VectorRecord`]'s schema.
fn parse_raw_vector<'a>(stored_key: &'a [u8], body: &'a [u8]) -> Result<Option<RawVector<'a>>> {
    Ok(parse_raw_vector_parts(stored_key, body)?.map(|parts| parts.raw))
}

fn parse_raw_vector_parts<'a>(
    stored_key: &'a [u8],
    body: &'a [u8],
) -> Result<Option<RawVectorParts<'a>>> {
    let raw_doc = bson::RawDocument::from_bytes(body)
        .map_err(|e| StorageError::Corrupt(format!("corrupt BSON document: {e}")))?;

    let mut seen: u16 = 0;
    let mut stored_id_str: Option<&'a str> = None;
    let mut source: Option<RawDocId<'a>> = None;
    let mut chunk: Option<u32> = None;
    let mut vector: Option<&'a bson::RawArray> = None;
    let mut text: Option<&'a str> = None;
    let mut source_oldest: Option<Hlc> = None;

    for elem in raw_doc.iter_elements() {
        let elem = elem.map_err(|e| StorageError::Corrupt(format!("corrupt BSON element: {e}")))?;
        match elem.key().as_str() {
            "_id" => {
                if elem.element_type() == bson::spec::ElementType::String {
                    let bson::raw::RawBsonRef::String(s) = elem
                        .value()
                        .map_err(|e| StorageError::Corrupt(format!("corrupt `_id`: {e}")))?
                    else {
                        return Err(StorageError::Corrupt("corrupt `_id`".into()));
                    };
                    stored_id_str = Some(s);
                }
            }
            "source" => {
                mark_field(&mut seen, VF_SOURCE, "source")?;
                let bson::raw::RawBsonRef::Document(doc) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`source` must be a document".into()));
                };
                source = Some(parse_raw_doc_id(doc)?);
            }
            "chunk" => {
                mark_field(&mut seen, VF_CHUNK, "chunk")?;
                let val = match elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `chunk`: {e}")))?
                {
                    bson::raw::RawBsonRef::Int32(v) => u32::try_from(v).ok(),
                    bson::raw::RawBsonRef::Int64(v) => u32::try_from(v).ok(),
                    _ => None,
                }
                .ok_or_else(|| StorageError::Corrupt("`chunk` must be a u32".into()))?;
                chunk = Some(val);
            }
            "source_hlc" => {
                mark_field(&mut seen, VF_SOURCE_HLC, "source_hlc")?;
                let bson::raw::RawBsonRef::Document(doc) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source_hlc`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`source_hlc` must be a document".into()));
                };
                validate_raw_hlc(doc)?;
            }
            "source_node" => {
                mark_field(&mut seen, VF_SOURCE_NODE, "source_node")?;
                let bson::raw::RawBsonRef::String(s) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source_node`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`source_node` must be a string".into()));
                };
                s.parse::<kimmy_core::NodeId>()
                    .map_err(|_| StorageError::Corrupt("invalid `source_node`".into()))?;
            }
            "source_epoch" => {
                mark_field(&mut seen, VF_SOURCE_EPOCH, "source_epoch")?;
                let val = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source_epoch`: {e}")))?;
                validate_raw_epoch(val)?;
            }
            "source_lives" => {
                mark_field(&mut seen, VF_SOURCE_LIVES, "source_lives")?;
                let bson::raw::RawBsonRef::Array(arr) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source_lives`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`source_lives` must be an array".into()));
                };
                for item in arr.into_iter() {
                    let bson::raw::RawBsonRef::Document(stamp_doc) = item.map_err(|e| {
                        StorageError::Corrupt(format!("corrupt `source_lives` entry: {e}"))
                    })?
                    else {
                        return Err(StorageError::Corrupt(
                            "`source_lives` entries must be documents".into(),
                        ));
                    };
                    validate_raw_stamp(stamp_doc)?;
                }
            }
            "marker" => {
                mark_field(&mut seen, VF_MARKER, "marker")?;
                let bson::raw::RawBsonRef::Boolean(_) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `marker`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`marker` must be a boolean".into()));
                };
            }
            "set" => {
                mark_field(&mut seen, VF_SET, "set")?;
                let bson::raw::RawBsonRef::Document(doc) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `set`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`set` must be a document".into()));
                };
                validate_raw_hlc(doc)?;
            }
            "vector" => {
                mark_field(&mut seen, VF_VECTOR, "vector")?;
                let bson::raw::RawBsonRef::Array(arr) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `vector`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`vector` must be an array".into()));
                };
                vector = Some(arr);
            }
            "text" => {
                mark_field(&mut seen, VF_TEXT, "text")?;
                let bson::raw::RawBsonRef::String(s) = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `text`: {e}")))?
                else {
                    return Err(StorageError::Corrupt("`text` must be a string".into()));
                };
                text = Some(s);
            }
            "config" => {
                mark_field(&mut seen, VF_CONFIG, "config")?;
                if !matches!(
                    elem.element_type(),
                    bson::spec::ElementType::Int64
                        | bson::spec::ElementType::Int32
                        | bson::spec::ElementType::Null
                ) {
                    return Err(StorageError::Corrupt("`config` must be int64 or null".into()));
                }
            }
            "source_oldest" => {
                mark_field(&mut seen, VF_SOURCE_OLDEST, "source_oldest")?;
                match elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `source_oldest`: {e}")))?
                {
                    bson::raw::RawBsonRef::Null => {
                        source_oldest = None;
                    }
                    bson::raw::RawBsonRef::Document(doc) => {
                        source_oldest = Some(parse_raw_hlc(doc)?);
                    }
                    _ => {
                        return Err(StorageError::Corrupt(
                            "`source_oldest` must be null or a document".into(),
                        ));
                    }
                }
            }
            "text_fp" => {
                mark_field(&mut seen, VF_TEXT_FP, "text_fp")?;
                let val = elem
                    .value()
                    .map_err(|e| StorageError::Corrupt(format!("corrupt `text_fp`: {e}")))?;
                validate_raw_text_fp(val)?;
            }
            _ => {}
        }
    }

    if (seen & VF_REQUIRED) != VF_REQUIRED {
        return Err(StorageError::Corrupt("missing required VectorRecord fields".into()));
    }

    let vector = vector.expect("VF_VECTOR checked");
    // O(1) empty-set detection matching `VectorRecord::is_empty_set()`, plus a
    // quick type sanity check on the first element so obvious junk like
    // `vector: ["bad"]` is rejected even when callers only count rows.
    match vector.into_iter().next() {
        None => return Ok(None),
        Some(Ok(
            bson::raw::RawBsonRef::Double(_)
            | bson::raw::RawBsonRef::Int32(_)
            | bson::raw::RawBsonRef::Int64(_),
        )) => {}
        Some(Ok(other)) => {
            return Err(StorageError::Corrupt(format!(
                "non-numeric first element {:?} in `vector`",
                other.element_type()
            )));
        }
        Some(Err(e)) => {
            return Err(StorageError::Corrupt(format!("corrupt `vector` array: {e}")));
        }
    }

    Ok(Some(RawVectorParts {
        raw: RawVector {
            stored_key,
            stored_id_str,
            source: source.expect("VF_SOURCE checked"),
            chunk: chunk.expect("VF_CHUNK checked"),
            vector,
        },
        text: text.expect("VF_TEXT checked"),
        source_oldest,
    }))
}

/// How a live record of a vector shadow stamped above a sweep's floor is classified under Rules 1
/// and 2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ShadowSweepRow {
    /// Non-empty chunk whose source version is dead under its parent's floor (Rule 1).
    DeadChunk,
    /// Non-empty chunk whose source version is above its parent's floor (or non-vector record).
    LiveChunk,
    /// Empty set (a delete fact, never struck by Rule 1; keeps the shadow standing under Rule 2).
    EmptySet,
}

/// Rule 1 & Rule 2 classification of a live vector shadow record `raw` stamped above a sweep's
/// floor, under its parent's floor `ended`. Never reads the parent's document row.
pub(crate) fn classify_shadow_record(
    ended: Option<crate::ended_marks::Floor>,
    raw: &[u8],
) -> ShadowSweepRow {
    let Ok(Some(document)) = crate::codec::decode_doc_record(raw).and_then(|r| Ok(r.document()?))
    else {
        return ShadowSweepRow::LiveChunk;
    };
    let Ok(record) = decode_vector(document) else {
        return ShadowSweepRow::LiveChunk;
    };
    if record.is_empty_set() {
        return ShadowSweepRow::EmptySet;
    }
    if crate::vector_source::chunk_record_is_history(&record, ended) {
        ShadowSweepRow::DeadChunk
    } else {
        ShadowSweepRow::LiveChunk
    }
}

/// Test-only: make the write of a set fail before the chunk written `n`th (counting from zero), as a storage error
/// does in the middle of a set, with the chunks before it already written in the one scope. The failure is the one a
/// unique index would give, which a vector collection can no longer be made to have by a client. It fires once.
#[cfg(test)]
pub(crate) mod chunk_fault {
    use std::cell::Cell;

    use crate::error::{Result, StorageError};

    thread_local! {
        static AT: Cell<Option<usize>> = const { Cell::new(None) };
    }

    pub(crate) fn fail_before_the_chunk(n: usize) {
        AT.with(|at| at.set(Some(n)));
    }

    pub(crate) fn before_a_chunk(written: usize) -> Result<()> {
        if AT.with(Cell::get) == Some(written) {
            AT.with(|at| at.set(None));
            return Err(StorageError::Core(kimmy_core::Error::UniqueViolation {
                index: "chunk_fault".into(),
                detail: format!("the chunk written after {written} was refused"),
            }));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use kimmy_core::{OpKind, ProviderConfig, vector_meta};

    use super::*;
    use crate::Engine;

    /// The version stamped `stamp`. The records of these tests carry no text fingerprint unless one is set, and such a
    /// record is judged by its stamp alone.
    fn version_of(stamp: Hlc) -> SourceVersion {
        SourceVersion { stamp, text: [0; 16] }
    }

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        (engine, dir)
    }

    #[test]
    fn a_recorded_rescan_reads_back_and_is_cleared() {
        let (engine, _dir) = engine();
        let (a, b) = (CollectionId(7), CollectionId(8));
        assert!(engine.vector_rescans().unwrap().is_empty(), "nothing owed yet");
        engine.put_vector_rescan(a, false).unwrap();
        engine.put_vector_rescan(b, true).unwrap();
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a, false), (b, true)]);
        engine.put_vector_rescan(a, true).unwrap();
        engine.clear_vector_rescan(b).unwrap();
        engine.clear_vector_rescan(b).unwrap();
        assert_eq!(engine.vector_rescans().unwrap(), vec![(a, true)]);
        assert_eq!(engine.vector_fingerprint(a).unwrap(), None, "no other key reads it");
    }

    /// The store writes marks too, in the commits that leave a document without its vector. Its mark asks for a check,
    /// and a collection already marked for a forced scan keeps that, across a restart (ADR-231).
    #[test]
    fn a_forced_mark_stays_forced_when_the_store_marks_a_check() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let collection = CollectionId(7);
        {
            let engine = Engine::open(&path).unwrap();
            engine.put_vector_rescan(collection, true).unwrap();
            let txn = engine.begin_write(crate::engine::WriterHolder::Embedding).unwrap();
            super::mark_for_rescan_in_txn(&txn, collection, false).unwrap();
            txn.commit().unwrap();
        }
        let engine = Engine::open(&path).unwrap();
        let forced = engine.vector_rescan(collection).unwrap().map(|(force, _)| force);
        assert_eq!(forced, Some(true), "CLAIM: the scan owed is still the forced one");
    }

    /// A scan forgets the mark it ran for by its number, so a number is never used again: not after the mark is
    /// cleared, and not after a restart (ADR-231).
    #[test]
    fn a_mark_written_after_a_clear_and_a_restart_has_another_number() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let collection = CollectionId(7);
        let first = {
            let engine = Engine::open(&path).unwrap();
            let first = engine.put_vector_rescan(collection, false).unwrap().sequence;
            engine.clear_vector_rescan_at(collection, first).unwrap();
            assert_eq!(engine.vector_rescan(collection).unwrap(), None, "premise: cleared");
            first
        };
        let engine = Engine::open(&path).unwrap();
        let second = engine.put_vector_rescan(collection, false).unwrap().sequence;
        assert_ne!(first, second, "CLAIM: the second mark has another number");
    }

    /// What a delete takes of a document's vectors depends on whether the document stands, and that is read under the
    /// writer that removes (ADR-231). Here the removal is started while a writer is held that then inserts the `_id`
    /// again and stores a vector for it. Read ahead of the writer, the record is still the delete's, and the new
    /// document's vector would be taken with the old one's.
    #[test]
    fn a_delete_reads_its_document_under_the_writer_that_removes() {
        let (engine, _dir) = engine();
        let config = VectorConfig {
            fields: vec!["text".into()],
            provider: ProviderConfig::Byo {},
            dim: 4,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        };
        engine.configure_vectors("app", "docs", config).unwrap();
        let docs = engine.get_collection("app", "docs").unwrap();
        let shadow = engine.get_collection("app", &vector_meta::shadow_name("docs")).unwrap();
        let id = engine.insert(&docs, bson::doc! { "_id": 1_i64 }).unwrap();
        let chunk = |source_hlc| VectorRecord {
            source: id.clone(),
            chunk: 0,
            source_hlc,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: source_hlc,
            source_oldest: None,
            vector: vec![1.0, 0.0, 0.0, 0.0],
            text: "t".into(),
            config: None,
            text_fp: None,
        };
        let first = engine.document_stamp(&docs, &id).unwrap().expect("premise").hlc;
        engine.put_vectors(&shadow, &id, &[chunk(first)]).unwrap();
        engine.delete(&docs, &id).unwrap();
        let delete = engine
            .entries_for_peer(kimmy_core::Hlc::ZERO, 1_000, crate::WalkScope::Background)
            .unwrap()
            .entries
            .into_iter()
            .rfind(|entry| entry.kind == OpKind::Delete)
            .expect("premise: the delete's entry")
            .stamp;
        // The new document's version is above the delete, by more than the test takes.
        let again = kimmy_core::Hlc::new(delete.hlc.wall_ms + 60_000, 0);
        let write = VectorWrite::encode(&id, &ChunkSource::from(&id), &[chunk(again)]).unwrap();

        let (ahead_of_the_writer, waiting) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            let remover = engine
                .write_batch(crate::engine::WriterHolder::Embedding, |scope| {
                    scope.insert(&docs, bson::doc! { "_id": 1_i64 })?;
                    let (engine, docs, shadow, id) = (&engine, &docs, &shadow, &id);
                    let remover = threads.spawn(move || {
                        crate::engine::writer_seam::run_before_the_next_wait(move || {
                            ahead_of_the_writer.send(()).unwrap();
                        });
                        engine.delete_vectors_a_delete_ends(docs, shadow, id, delete)
                    });
                    // Whatever the removal does ahead of the writer is done: it is about to wait for the one this
                    // scope holds, and can write nothing until the scope commits.
                    waiting
                        .recv_timeout(std::time::Duration::from_secs(30))
                        .expect("premise: the removal gets as far as the writer");
                    assert_eq!(scope.put_vectors(shadow, write)?, 1, "premise: stored");
                    Ok(remover)
                })
                .unwrap();
            remover.join().unwrap().unwrap();
        });
        let held: Vec<_> = engine
            .get_vectors(&shadow, &id)
            .unwrap()
            .into_iter()
            .map(|record| record.source_hlc)
            .collect();
        assert_eq!(held, [again], "CLAIM: the new document's vector is held");
    }

    #[test]
    fn a_recorded_fingerprint_reads_back() {
        // The idempotency mechanism for reindexing: a completed backfill
        // records the configuration it ran under, and a replayed
        // `ConfigureVectors` entry compares against it. If the read always
        // reported "nothing recorded", every replay would re-embed the whole
        // collection — silently, and expensively.
        let (engine, _dir) = engine();
        let coll = engine.get_collection("app", "docs").unwrap().id;

        assert_eq!(engine.vector_fingerprint(coll).unwrap(), None, "nothing recorded yet");

        engine.put_vector_fingerprint(coll, 0xDEAD_BEEF).unwrap();
        assert_eq!(engine.vector_fingerprint(coll).unwrap(), Some(0xDEAD_BEEF));

        // Replaced rather than accumulated, so a reconfigure leaves one answer.
        engine.put_vector_fingerprint(coll, 7).unwrap();
        assert_eq!(engine.vector_fingerprint(coll).unwrap(), Some(7));
    }

    #[test]
    fn fingerprints_do_not_collide_between_collections() {
        // They share one metadata table, so the key has to carry the
        // collection. A constant key would make configuring vectors on one
        // collection mark every other collection as already backfilled.
        let (engine, _dir) = engine();
        engine.create_collection("app", "other").unwrap();
        let a = engine.get_collection("app", "docs").unwrap().id;
        let b = engine.get_collection("app", "other").unwrap().id;

        engine.put_vector_fingerprint(a, 111).unwrap();

        assert_eq!(engine.vector_fingerprint(a).unwrap(), Some(111));
        assert_eq!(
            engine.vector_fingerprint(b).unwrap(),
            None,
            "one collection's fingerprint must not answer for another"
        );

        engine.put_vector_fingerprint(b, 222).unwrap();
        assert_eq!(engine.vector_fingerprint(a).unwrap(), Some(111), "and must not overwrite it");
        assert_eq!(engine.vector_fingerprint(b).unwrap(), Some(222));
    }

    fn config(dim: usize) -> VectorConfig {
        VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        }
    }

    #[test]
    fn a_filter_the_order_cannot_compare_does_not_crash_a_vector_change() {
        // The other pair of callers of the definition write-back. A NaN in any
        // partial filter on this collection made `configure_vectors` and
        // `disable_vectors` abort the node, exactly as a drop or a create did:
        // the check compared metadata with `==`, `NaN != NaN`, and the retry was
        // a self-call with nothing counting it.
        let (engine, _dir) = engine();
        engine
            .create_index_with(
                "app",
                "docs",
                vec![kimmy_core::IndexField::ascending("z")],
                false,
                Default::default(),
                Some("z_nan".into()),
                None,
                Some(bson::doc! { "k": f64::NAN }),
            )
            .unwrap();

        engine.configure_vectors("app", "docs", config(8)).unwrap();
        assert!(engine.vector_collection("app", "docs").unwrap().is_some());
        assert!(engine.disable_vectors("app", "docs", true).unwrap());
    }

    /// Run `change(i)` for `0..n` on `n` threads released together, and require
    /// every one to succeed.
    fn all_at_once<T: Send + 'static>(
        engine: &std::sync::Arc<Engine>,
        n: usize,
        change: impl Fn(&Engine, usize) -> Result<T> + Send + Sync + 'static,
    ) {
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(n));
        let change = std::sync::Arc::new(change);
        let handles: Vec<_> = (0..n)
            .map(|i| {
                let (engine, barrier, change) = (
                    std::sync::Arc::clone(engine),
                    std::sync::Arc::clone(&barrier),
                    std::sync::Arc::clone(&change),
                );
                std::thread::spawn(move || {
                    barrier.wait();
                    change(&engine, i).map(|_| ())
                })
            })
            .collect();
        let errors: Vec<String> = handles
            .into_iter()
            .filter_map(|h| h.join().expect("no thread panics").err().map(|e| e.to_string()))
            .collect();
        assert!(
            errors.is_empty(),
            "{} of {n} concurrent changes on one collection failed, which is the bound firing on \
             contention rather than on a bug: {:?}",
            errors.len(),
            &errors[..errors.len().min(3)]
        );
    }

    #[test]
    fn concurrent_vector_configurations_on_one_collection_all_succeed() {
        // The configuration's loop under contention, which nothing had put it
        // under: cutting it to two attempts left every test green. Each thread
        // configures its own field list, so every one changes the definition
        // and is a race the others can lose.
        let (engine, _dir) = engine();
        let engine = std::sync::Arc::new(engine);
        all_at_once(&engine, 64, |engine, i| {
            engine.configure_vectors(
                "app",
                "docs",
                VectorConfig { fields: vec![format!("body{i}")], ..config(8) },
            )
        });
    }

    #[test]
    fn a_vector_removal_racing_configurations_succeeds() {
        // The removal's loop, likewise. Removals cannot contend with each other
        // — once one lands the rest find nothing to remove and return — so one
        // removal races 63 configurations of its collection, each of which it
        // can lose to. Several rounds, because how often it loses is the
        // scheduler's choice.
        let (engine, _dir) = engine();
        let engine = std::sync::Arc::new(engine);
        for round in 0..8 {
            all_at_once(&engine, 64, move |engine, i| {
                if i == 0 {
                    engine.disable_vectors("app", "docs", false).map(|_| ())
                } else {
                    engine
                        .configure_vectors(
                            "app",
                            "docs",
                            VectorConfig { fields: vec![format!("body{round}_{i}")], ..config(8) },
                        )
                        .map(|_| ())
                }
            });
        }
    }

    #[test]
    fn a_vector_configuration_whose_check_never_passes_is_an_error_not_an_abort() {
        // The bound, forced, at this site: see the note above
        // `a_definition_check_that_never_passes_is_an_error_not_an_abort`.
        let (engine, _dir) = engine();
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            engine.configure_vectors("app", "docs", config(8))
        });
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_none(), "nothing set");
    }

    #[test]
    fn a_vector_removal_whose_check_never_passes_is_an_error_not_an_abort() {
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            engine.disable_vectors("app", "docs", true)
        });
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_some(), "still set");
    }

    #[test]
    fn enabling_vectors_creates_the_shadow_collection() {
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();

        let shadow = engine.get_collection("app", "docs.__vectors").unwrap();
        assert_eq!(shadow.name, vector_meta::shadow_name("docs"));
        assert!(engine.vector_collection("app", "docs").unwrap().is_some());
    }

    #[test]
    fn an_invalid_config_is_rejected_before_anything_is_created() {
        let (engine, _dir) = engine();
        let mut bad = config(8);
        bad.fields.clear();

        assert!(engine.configure_vectors("app", "docs", bad).is_err());
        // Nothing should have been created by the failed attempt.
        assert!(engine.get_collection("app", "docs.__vectors").is_err());
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_none());
    }

    #[test]
    fn turning_vectors_off_and_dropping_them_is_one_commit_and_a_resend_says_it_did_nothing() {
        // Two commits used to follow each other, and a failure between them
        // answered an error over a configuration change that had landed
        // (ADR-192). The shadow now goes in the configuration's transaction.
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        let mut rx = engine.subscribe();

        let before = engine.commits();
        let off = engine.disable_vectors_reporting("app", "docs", true).unwrap();
        assert_eq!(off, VectorsOff { disabled: true, dropped_vectors: true });
        assert_eq!(engine.commits() - before, 1, "the configuration and the shadow together");
        assert!(engine.get_collection("app", "docs.__vectors").is_err(), "the shadow is gone");

        // Both changes replicate: the configuration's entry and the shadow's
        // own drop, so a peer drops its copy of the vectors.
        let mut kinds = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            kinds.push(entry.kind);
        }
        assert_eq!(kinds, vec![OpKind::ConfigureVectors, OpKind::DropCollection]);

        // A resend says it did nothing -- the configuration was already off -- and it
        // is a change all the same (ADR-226): stamped and logged, one commit, so the
        // stamp is in this member's servable vector and a page carrying it passes the
        // receiver's coverage gate. It used to commit nothing.
        let resend = engine.disable_vectors_reporting("app", "docs", true).unwrap();
        assert_eq!(resend, VectorsOff { disabled: false, dropped_vectors: false });
        assert_eq!(engine.commits() - before, 2, "a resend is stamped and logged: one commit");
        let mut kinds = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            kinds.push(entry.kind);
        }
        assert_eq!(kinds, vec![OpKind::ConfigureVectors], "and its entry replicates");
    }

    #[test]
    fn a_resend_drops_a_shadow_an_earlier_partial_disable_left() {
        // What a failure between the two commits left behind before ADR-192:
        // the configuration off and the vectors still stored. A resend with
        // `drop_vectors` finishes the job and says so.
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        assert!(engine.disable_vectors("app", "docs", false).unwrap());
        assert!(engine.get_collection("app", "docs.__vectors").is_ok());

        let off = engine.disable_vectors_reporting("app", "docs", true).unwrap();
        assert_eq!(off, VectorsOff { disabled: false, dropped_vectors: true });
        assert!(engine.get_collection("app", "docs.__vectors").is_err());
    }

    #[test]
    fn a_resend_does_not_drop_the_shadow_of_vectors_turned_back_on_meanwhile() {
        // The resend used to find the configuration off, then drop the shadow
        // in a transaction of its own. A configuration turned back on between
        // the two adopts the kept shadow, and lost it: vectors on, shadow
        // gone. The drop is now decided under the writer.
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        assert!(engine.disable_vectors("app", "docs", false).unwrap());
        let engine = std::sync::Arc::new(engine);
        let competitor = std::sync::Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::LeftoverShadow, move || {
            competitor.configure_vectors("app", "docs", config(8)).unwrap();
        });
        let off = engine.disable_vectors_reporting("app", "docs", true).unwrap();
        assert_eq!(off, VectorsOff { disabled: false, dropped_vectors: false });
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_some());
        assert!(
            engine.get_collection("app", "docs.__vectors").is_ok(),
            "the shadow of vectors that are on was dropped"
        );
    }

    #[test]
    fn the_dimension_cannot_change_in_place() {
        // Mixing widths in one index is meaningless, so this must be explicit.
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();

        let err = engine.configure_vectors("app", "docs", config(16)).unwrap_err();
        assert!(err.to_string().contains("dimension"), "unhelpful error: {err}");

        // Same width is a fine reconfiguration.
        assert!(engine.configure_vectors("app", "docs", config(8)).is_ok());
    }

    #[test]
    fn disabling_keeps_the_vectors_by_default() {
        // Re-enabling should not force a full re-embed, which for a remote
        // provider costs real money.
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();

        assert!(engine.disable_vectors("app", "docs", false).unwrap());
        assert!(engine.get_collection("app", "docs").unwrap().vector.is_none());
        assert!(engine.get_collection("app", "docs.__vectors").is_ok(), "vectors were discarded");

        // Disabling twice reports that there was nothing to do.
        assert!(!engine.disable_vectors("app", "docs", false).unwrap());
    }

    #[test]
    fn disabling_can_discard_the_vectors() {
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        engine.disable_vectors("app", "docs", true).unwrap();
        assert!(engine.get_collection("app", "docs.__vectors").is_err());
    }

    #[test]
    fn vectors_cannot_be_configured_on_a_shadow_collection() {
        let (engine, _dir) = engine();
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        assert!(engine.configure_vectors("app", "docs.__vectors", config(8)).is_err());
    }

    #[test]
    fn shadow_collections_are_not_listed_as_embeddable() {
        // Otherwise the worker would try to embed its own output.
        let (engine, _dir) = engine();
        engine.create_collection("app", "other").unwrap();
        engine.configure_vectors("app", "docs", config(8)).unwrap();

        let enabled = engine.vector_enabled_collections("app").unwrap();
        assert_eq!(enabled.len(), 1);
        assert_eq!(enabled[0].name, "docs");
    }

    #[test]
    fn a_user_cannot_create_a_collection_that_shadows_one() {
        let (engine, _dir) = engine();
        // The reserved `__` prefix is what protects the namespace.
        assert!(engine.create_collection("app", "__vectors").is_err());
    }

    // -----------------------------------------------------------------------
    // Vector records
    // -----------------------------------------------------------------------

    fn record(chunk: u32, hlc_ms: u64, text: &str) -> VectorRecord {
        VectorRecord {
            source: DocId::Int64(1),
            chunk,
            source_hlc: Hlc::new(hlc_ms, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(hlc_ms, 0),
            source_oldest: None,
            vector: vec![chunk as f32, 1.0],
            text: text.into(),
            config: None,
            text_fp: None,
        }
    }

    /// An engine with vectors enabled, returning the shadow collection.
    fn with_vectors() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let (engine, dir) = engine();
        engine.configure_vectors("app", "docs", config(2)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        (engine, shadow, dir)
    }

    /// A scope holding only a position commits (ADR-149's "nothing written"
    /// rule is measured by writes, not by entries): the embedding worker's
    /// held position with no batch to ride in goes through the same scope
    /// as one with a batch, and must still land.
    #[test]
    fn a_scope_holding_only_a_position_commits_once() {
        let (engine, _dir) = engine();
        let mut rx = engine.subscribe();
        let token = ResumeToken::new(Hlc::new(7, 1), engine.origin());

        let commits = engine.commits();
        engine
            .write_batch(WriterHolder::Bulk, |scope| {
                scope.put_consumer_position("worker", token.clone())
            })
            .unwrap();
        assert_eq!(engine.commits() - commits, 1, "a position is a write, and a write commits");
        assert_eq!(engine.consumer_position("worker").unwrap(), Some(token), "and it is readable");
        assert!(rx.try_recv().is_err(), "a position is not an entry: nothing to publish");
    }

    /// The scope's vector write bumps the generation after the commit, as
    /// `put_vectors` does, and a scope that aborts bumps nothing: a build
    /// must never read a generation the data has not caught up with.
    #[test]
    fn a_scoped_vector_write_bumps_the_generation_only_once_it_has_committed() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let three: Vec<VectorRecord> = (0..3).map(|n| record(n, 10, "before")).collect();
        engine.put_vectors(&shadow, &source, &three).unwrap();
        let generation = engine.vector_generation(shadow.id);

        let commits = engine.commits();
        let one =
            VectorWrite::encode(&source, &ChunkSource::from(&source), &[record(0, 20, "after")])
                .unwrap();
        engine
            .write_batch(WriterHolder::Bulk, |scope| {
                scope.put_vectors(&shadow, one)?;
                assert_eq!(
                    engine.vector_generation(shadow.id),
                    generation,
                    "not bumped inside the scope: the commit has not happened yet"
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(engine.commits() - commits, 1);
        assert_eq!(engine.vector_generation(shadow.id), generation + 1, "bumped once, after");
        let chunks: Vec<u32> =
            engine.get_vectors(&shadow, &source).unwrap().iter().map(|r| r.chunk).collect();
        assert_eq!(chunks, vec![0], "the tail was dropped in the same commit");

        let two = VectorWrite::encode(
            &source,
            &ChunkSource::from(&source),
            &[record(0, 30, "x"), record(1, 30, "y")],
        )
        .unwrap();
        let err = engine
            .write_batch(WriterHolder::Bulk, |scope| {
                scope.put_vectors(&shadow, two)?;
                Err::<(), _>(StorageError::Transaction("abandoned".into()))
            })
            .unwrap_err();
        assert!(matches!(err, StorageError::Transaction(_)));
        assert_eq!(engine.vector_generation(shadow.id), generation + 1, "an abort bumps nothing");
    }

    /// Who builds from the vectors reads their generation first and then the rows, and keeps what it built for as long as the
    /// generation stands. While a write of vectors is appended the rows are those before it, so the generation has to be too.
    #[test]
    fn a_generation_read_while_vectors_are_appended_is_over_once_they_are_there() {
        use crate::commit_log::in_a_test::{Hooks, Watch, with};
        struct Reader(Engine, CollectionMeta, std::cell::RefCell<Vec<(u64, usize)>>);
        impl Reader {
            fn read(&self) -> (u64, usize) {
                let Self(engine, shadow, _) = self;
                let generation = engine.vector_generation(shadow.id);
                (generation, engine.get_vectors(shadow, &DocId::Int64(1)).unwrap().len())
            }
        }
        impl Watch for Reader {
            fn appending(&self) {
                let read = self.read();
                self.2.borrow_mut().push(read);
            }
        }
        let (engine, shadow, _dir) = with_vectors();
        let reader = std::rc::Rc::new(Reader(engine, shadow, Default::default()));
        let Reader(engine, shadow, during) = &*reader;
        let source = DocId::Int64(1);
        let hooks = Hooks { watch: Some(std::rc::Rc::clone(&reader) as _), ..Default::default() };
        with(hooks, || {
            for (chunks, at) in [(3, 10), (1, 20)] {
                let before = reader.read();
                let records: Vec<VectorRecord> =
                    (0..chunks).map(|n| record(n, at, "text")).collect();
                engine.put_vectors(shadow, &source, &records).unwrap();
                let during = std::mem::take(&mut *during.borrow_mut());
                assert!(!during.is_empty(), "premise: the write was appended");
                assert!(during.iter().all(|read| *read == before), "{before:?}: {during:?}");
                let after = reader.read();
                assert_eq!(after.1, chunks as usize, "premise: the rows are there");
                assert!(after.0 > before.0, "CLAIM: what was read before them is over");
            }
        });
    }

    #[test]
    fn vectors_round_trip_in_chunk_order() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        // Written out of order to prove the read sorts them.
        let records = vec![record(1, 10, "second"), record(0, 10, "first")];
        engine.put_vectors(&shadow, &source, &records).unwrap();

        let read = engine.get_vectors(&shadow, &source).unwrap();
        assert_eq!(read.len(), 2);
        assert_eq!(read[0].chunk, 0);
        assert_eq!(read[0].text, "first");
        assert_eq!(read[1].text, "second");
        assert_eq!(read[0].vector, vec![0.0, 1.0]);
    }

    #[test]
    fn re_embedding_replaces_chunks_rather_than_accumulating() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);

        engine.put_vectors(&shadow, &source, &[record(0, 10, "old")]).unwrap();
        engine.put_vectors(&shadow, &source, &[record(0, 20, "new")]).unwrap();

        let read = engine.get_vectors(&shadow, &source).unwrap();
        assert_eq!(read.len(), 1, "the chunk should be replaced, not duplicated");
        assert_eq!(read[0].text, "new");
        assert_eq!(read[0].source_hlc, Hlc::new(20, 0));
    }

    #[test]
    fn shortening_a_document_removes_its_orphaned_tail_chunks() {
        // Otherwise the removed text stays searchable forever, and a hit points
        // at content the document no longer contains.
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);

        let long = vec![record(0, 10, "a"), record(1, 10, "b"), record(2, 10, "c")];
        engine.put_vectors(&shadow, &source, &long).unwrap();
        assert_eq!(engine.get_vectors(&shadow, &source).unwrap().len(), 3);

        engine.put_vectors(&shadow, &source, &[record(0, 20, "a")]).unwrap();
        let read = engine.get_vectors(&shadow, &source).unwrap();
        assert_eq!(read.len(), 1, "chunks 1 and 2 should be gone");
        assert_eq!(read[0].chunk, 0);
    }

    /// Every entry the change feed holds right now, as `(doc id, kind)`.
    fn drain(
        rx: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<kimmy_core::OplogEntry>>,
    ) -> Vec<(DocId, kimmy_core::OpKind)> {
        let mut out = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            out.push((entry.doc_id.clone().unwrap(), entry.kind));
        }
        out
    }

    /// ADR-149's promise for the vector write, in the shape of the ADR-119
    /// test: a document's chunks are one commit however many it holds, and
    /// they reach the change feed only after that commit. The loop this
    /// replaces committed once per chunk and once per stale tail chunk, and
    /// published each as it went.
    #[test]
    fn a_documents_chunks_are_one_commit_however_many_it_holds() {
        use kimmy_core::OpKind;

        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let five: Vec<VectorRecord> = (0..5).map(|n| record(n, 10, "long")).collect();
        engine.put_vectors(&shadow, &source, &five).unwrap();
        assert_eq!(
            engine.commits() - commits,
            1,
            "five chunks over an empty shadow must be one commit, not five"
        );
        let published = drain(&mut rx);
        assert_eq!(published.len(), 5, "five entries, after the commit: {published:?}");
        assert!(
            published.iter().all(|(_, kind)| *kind == OpKind::Insert),
            "every chunk was new: {published:?}"
        );

        // Shorter now: three chunks replaced in place, two stale tails gone.
        let commits = engine.commits();
        let three: Vec<VectorRecord> = (0..3).map(|n| record(n, 20, "short")).collect();
        engine.put_vectors(&shadow, &source, &three).unwrap();
        assert_eq!(
            engine.commits() - commits,
            1,
            "three replaces and two tail deletes must be one commit, not five"
        );
        let published = drain(&mut rx);
        let replaces = published.iter().filter(|(_, k)| *k == OpKind::Replace).count();
        let deletes = published.iter().filter(|(_, k)| *k == OpKind::Delete).count();
        // The two stale tails are removed rows, not deletes: they leave no entry and no tombstone, and one removal
        // record names them (O4).
        assert_eq!((replaces, deletes), (3, 0), "3 replaces and no deletes: {published:?}");
        assert_eq!(published.len(), 3, "and nothing else: {published:?}");
        let records = engine.vector_removals().unwrap();
        assert_eq!(records.len(), 1, "one record for the two tails: {records:?}");
        let named = |records: &[kimmy_core::RemovalRecord]| {
            let mut ids: Vec<DocId> =
                records[0].removal.rows.iter().map(|r| r.id.clone()).collect();
            ids.sort_by_key(|id| id.to_string());
            ids
        };
        let chunk_id =
            |n: u32| kimmy_core::VectorRecord::id(&kimmy_core::ChunkSource::from(&source), n);
        assert_eq!(
            named(&records),
            vec![chunk_id(3), chunk_id(4)],
            "naming the two tails, chunks 3 and 4, and not a chunk the rewrite replaced: {records:?}"
        );

        let stored: Vec<u32> =
            engine.get_vectors(&shadow, &source).unwrap().iter().map(|r| r.chunk).collect();
        assert_eq!(stored, vec![0, 1, 2], "the stored chunk set is exactly 0..3");
    }

    /// The twin for the delete: one commit for the whole chunk set, the
    /// generation moved once, and a second delete of a document with no
    /// chunks costs nothing — no commit, no entry, no generation. The cleanup
    /// after a delete is the removal here, and the empty set it leaves in the
    /// chunks' place is the one entry beyond the five deletes.
    #[test]
    fn deleting_a_documents_vectors_is_one_commit_however_many_it_holds() {
        use kimmy_core::OpKind;

        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let five: Vec<VectorRecord> = (0..5).map(|n| record(n, 10, "text")).collect();
        engine.put_vectors(&shadow, &source, &five).unwrap();
        let mut rx = engine.subscribe();

        let delete = kimmy_core::Stamp::new(
            Hlc::new(20, 0),
            kimmy_core::NodeId::from_bytes([0; 16]),
            kimmy_core::Epoch::ZERO,
        );
        let commits = engine.commits();
        let generation = engine.vector_generation(shadow.id);
        assert_eq!(
            engine.delete_vectors_a_delete_ends(&shadow, &shadow, &source, delete).unwrap(),
            5
        );
        assert_eq!(engine.commits() - commits, 1, "five deletes must be one commit, not five");
        let published = drain(&mut rx);
        // The chunks are removed rows: no delete entries, one record naming them (O4). The empty set that takes
        // their place is the one entry.
        assert_eq!(published.len(), 1, "the empty set only: {published:?}");
        assert_eq!(
            published.iter().filter(|(_, k)| *k == OpKind::Delete).count(),
            0,
            "{published:?}"
        );
        let records = engine.vector_removals().unwrap();
        assert_eq!(records.len(), 1, "one record for the chunks: {records:?}");
        // The empty set stands where the first chunk was (that key is filled again, so it is not named), and the other
        // four keys are left empty.
        let mut named: Vec<DocId> = records[0].removal.rows.iter().map(|r| r.id.clone()).collect();
        named.sort_by_key(|id| id.to_string());
        let chunk_id =
            |n: u32| kimmy_core::VectorRecord::id(&kimmy_core::ChunkSource::from(&source), n);
        assert_eq!(
            named,
            vec![chunk_id(1), chunk_id(2), chunk_id(3), chunk_id(4)],
            "naming keys 1 to 4, the ones left empty, and not key 0 where the empty set stands: {records:?}"
        );
        assert_eq!(
            published.iter().filter(|(_, k)| *k == OpKind::Insert).count(),
            1,
            "{published:?}"
        );
        assert_eq!(engine.vector_generation(shadow.id), generation + 1, "bumped once");
        assert!(engine.get_vectors(&shadow, &source).unwrap().is_empty());

        // Nothing left to delete: nothing happens.
        let commits = engine.commits();
        let generation = engine.vector_generation(shadow.id);
        assert_eq!(
            engine.delete_vectors_a_delete_ends(&shadow, &shadow, &source, delete).unwrap(),
            0
        );
        assert_eq!(engine.commits(), commits, "a delete of nothing must not commit");
        assert!(rx.try_recv().is_err(), "a delete of nothing must not publish");
        assert_eq!(engine.vector_generation(shadow.id), generation, "or move the generation");
    }

    /// The correctness half of one commit: a write that fails at the third
    /// of five chunks leaves the previous chunk set exactly as it was, not a
    /// document with two new chunks in front of its old ones. The failure
    /// is a unique violation, given by a test-only fault ([`chunk_fault`]) at
    /// the third write: a client can no longer make the vector collection
    /// refuse a write with a unique index of its own.
    #[test]
    fn a_failed_chunk_write_leaves_the_previous_chunk_set_intact() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let from = ChunkSource::from(&source);
        let before: Vec<VectorRecord> =
            (0..3).map(|n| record(n, 10, &format!("old {n}"))).collect();
        engine.put_vectors(&shadow, &source, &before).unwrap();
        let raw_before: Vec<Option<bson::Document>> =
            (0..3).map(|n| engine.get(&shadow, &VectorRecord::id(&from, n)).unwrap()).collect();
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let generation = engine.vector_generation(shadow.id);
        let tail = engine.read_arrival_from(0, 100).unwrap().len();

        // The third write fails, after two chunks of the new set are written in the same scope.
        chunk_fault::fail_before_the_chunk(2);
        let torn = vec![
            record(0, 20, "new 0"),
            record(1, 20, "new 1"),
            record(2, 20, "new 2"),
            record(3, 20, "new 3"),
            record(4, 20, "new 4"),
        ];
        let err = engine.put_vectors(&shadow, &source, &torn).unwrap_err();
        assert!(
            matches!(err, StorageError::Core(CoreError::UniqueViolation { .. })),
            "the write fails on the third chunk: {err}"
        );

        assert_eq!(engine.get_vectors(&shadow, &source).unwrap(), before, "the old set is intact");
        for n in 0..3 {
            let raw = engine.get(&shadow, &VectorRecord::id(&from, n)).unwrap();
            assert_eq!(raw, raw_before[n as usize], "chunk {n} is byte-for-byte what it was");
        }
        for n in 3..5 {
            assert!(
                engine.get(&shadow, &VectorRecord::id(&from, n)).unwrap().is_none(),
                "chunk {n} was never committed"
            );
        }
        assert_eq!(engine.commits(), commits, "a failed write must not commit");
        assert!(rx.try_recv().is_err(), "a failed write must not publish");
        assert_eq!(
            engine.read_arrival_from(0, 100).unwrap().len(),
            tail,
            "the oplog must not move"
        );
        assert_eq!(engine.vector_generation(shadow.id), generation, "the generation must not move");
    }

    /// An empty chunk set over a document that has none is not a write: no
    /// commit, and no generation, since nothing an index could see changed.
    #[test]
    fn an_empty_vector_write_over_nothing_costs_nothing() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let mut rx = engine.subscribe();

        let commits = engine.commits();
        let generation = engine.vector_generation(shadow.id);
        engine.put_vectors(&shadow, &source, &[]).unwrap();
        assert_eq!(engine.commits(), commits, "an empty write over nothing must not commit");
        assert!(rx.try_recv().is_err(), "or publish");
        assert_eq!(engine.vector_generation(shadow.id), generation, "or move the generation");
        assert!(engine.get_vectors(&shadow, &source).unwrap().is_empty());
    }

    #[test]
    fn vectors_are_scoped_to_their_source_document() {
        let (engine, shadow, _dir) = with_vectors();
        let a = DocId::Int64(1);
        let b = DocId::Int64(2);

        engine.put_vectors(&shadow, &a, &[record(0, 10, "from a")]).unwrap();
        let mut for_b = record(0, 10, "from b");
        for_b.source = b.clone();
        engine.put_vectors(&shadow, &b, &[for_b]).unwrap();

        assert_eq!(engine.get_vectors(&shadow, &a).unwrap()[0].text, "from a");
        assert_eq!(engine.get_vectors(&shadow, &b).unwrap()[0].text, "from b");

        // Deleting one must not touch the other.
        assert_eq!(remove_all(&engine, &shadow, &a), 1);
        assert!(engine.get_vectors(&shadow, &a).unwrap().is_empty());
        assert_eq!(engine.get_vectors(&shadow, &b).unwrap().len(), 1);
    }

    /// The fingerprint of one string is one value, on every build and every machine: a chunk carries it from the member
    /// that made it to the members that judge it. XXH3, 128 bits, unseeded, most significant byte first.
    #[test]
    fn the_fingerprint_of_a_text_is_a_fixed_value() {
        assert_eq!(
            crate::text_fingerprint(""),
            0x99aa_06d3_0147_98d8_6001_c324_468d_497f_u128.to_be_bytes()
        );
    }

    #[test]
    fn staleness_is_derived_from_the_document_version() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let stale = |ms| {
            let version = version_of(Hlc::new(ms, 0));
            engine.vectors_are_stale(&shadow, &source, version, 7, Unstamped::ByVersion)
        };

        // Never embedded: work is needed.
        assert!(stale(10).unwrap());

        engine.put_vectors(&shadow, &source, &[record(0, 10, "text")]).unwrap();
        assert!(!stale(10).unwrap());
        assert!(stale(11).unwrap());
    }

    /// A record's configuration fingerprint is stored with it and read back,
    /// and a chunk made under another configuration marks the document stale
    /// at the same version, where one with no fingerprint is left to the
    /// version (ADR-203).
    #[test]
    fn staleness_reads_the_configuration_each_chunk_carries() {
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        let at = version_of(Hlc::new(10, 0));
        let stamped = |chunk, config| VectorRecord { config, ..record(chunk, 10, "t") };

        engine.put_vectors(&shadow, &source, &[stamped(0, Some(u64::MAX))]).unwrap();
        assert_eq!(engine.get_vectors(&shadow, &source).unwrap()[0].config, Some(u64::MAX));
        assert!(
            !engine.vectors_are_stale(&shadow, &source, at, u64::MAX, Unstamped::Stale).unwrap()
        );

        engine
            .put_vectors(&shadow, &source, &[stamped(0, Some(u64::MAX)), stamped(1, Some(7))])
            .unwrap();
        assert!(
            engine.vectors_are_stale(&shadow, &source, at, u64::MAX, Unstamped::ByVersion).unwrap(),
            "one chunk made under another configuration"
        );

        engine.put_vectors(&shadow, &source, &[stamped(0, None)]).unwrap();
        assert_eq!(engine.get_vectors(&shadow, &source).unwrap()[0].config, None);
        assert!(!engine.vectors_are_stale(&shadow, &source, at, 7, Unstamped::ByVersion).unwrap());
        assert!(engine.vectors_are_stale(&shadow, &source, at, 7, Unstamped::Stale).unwrap());
    }

    #[test]
    fn one_stale_chunk_marks_the_document_stale() {
        // A partial re-embed that failed halfway must not look complete.
        let (engine, shadow, _dir) = with_vectors();
        let source = DocId::Int64(1);
        stored_at(&engine, &shadow, "1#0", &record(0, 20, "fresh"));
        stored_at(&engine, &shadow, "1#1", &record(1, 10, "stale"));
        let at = version_of(Hlc::new(20, 0));
        assert!(engine.vectors_are_stale(&shadow, &source, at, 7, Unstamped::ByVersion).unwrap());
    }

    #[test]
    fn every_vector_can_be_visited_for_a_rebuild() {
        let (engine, shadow, _dir) = with_vectors();
        for i in 1..=3i64 {
            let mut r = record(0, 10, "t");
            r.source = DocId::Int64(i);
            engine.put_vectors(&shadow, &DocId::Int64(i), &[r]).unwrap();
        }

        let mut seen = 0;
        engine
            .for_each_vector(&shadow, crate::WalkScope::Request, |_, _| {
                seen += 1;
                Ok(true)
            })
            .unwrap();
        assert_eq!(seen, 3);
    }

    #[test]
    fn one_documents_chunks_are_read_as_a_run_of_keys() {
        // Ids `1`, `10` and `1#2` all begin with `1`, and `1#2`'s chunk key
        // `1#2#0` sits *inside* `1#`'s run, between `1#2` and `1#3`. The
        // per-document read must return exactly the document's own chunks:
        // pass over the interloper without ending the run, and end the run
        // before `10#0` rather than at the end of the collection.
        let (engine, shadow, _dir) = with_vectors();
        let put = |id: DocId, chunks: &[u32]| {
            let records: Vec<VectorRecord> = chunks
                .iter()
                .map(|&c| {
                    let mut r = record(c, 10, &format!("{id}/{c}"));
                    r.source = id.clone();
                    r
                })
                .collect();
            engine.put_vectors(&shadow, &id, &records).unwrap();
        };
        put(DocId::Int64(1), &[0, 1, 2, 10]);
        put(DocId::Int64(10), &[0]);
        put(DocId::String("1#2".into()), &[0]);
        put(DocId::Int64(2), &[0]);

        let texts = |id: DocId| -> Vec<String> {
            let mut out = Vec::new();
            engine
                .for_each_vector_of(&shadow, &id, |r| {
                    out.push(r.text);
                    Ok(true)
                })
                .unwrap();
            out
        };
        // Chunk order, not key order (which is textual: `#10` before `#2`).
        assert_eq!(texts(DocId::Int64(1)), vec!["1/0", "1/1", "1/2", "1/10"]);
        assert_eq!(texts(DocId::Int64(10)), vec!["10/0"]);
        assert_eq!(texts(DocId::String("1#2".into())), vec!["1#2/0"]);
        assert_eq!(texts(DocId::Int64(2)), vec!["2/0"]);
        assert!(texts(DocId::Int64(3)).is_empty(), "a document with no chunks reads as none");

        // `get_vectors` puts the same run in chunk order.
        let chunks: Vec<u32> = engine
            .get_vectors(&shadow, &DocId::Int64(1))
            .unwrap()
            .iter()
            .map(|r| r.chunk)
            .collect();
        assert_eq!(chunks, vec![0, 1, 2, 10]);

        // The visitor's stop is honoured.
        let mut seen = 0;
        engine
            .for_each_vector_of(&shadow, &DocId::Int64(1), |_| {
                seen += 1;
                Ok(false)
            })
            .unwrap();
        assert_eq!(seen, 1);

        // And a write of `1` leaves the interloper inside its prefix alone:
        // `1#2#0` is not in `1`'s run, so it is neither removed as `1`'s tail
        // nor read as debris at `1`'s ids (ADR-239).
        put(DocId::Int64(1), &[0]);
        assert_eq!(texts(DocId::String("1#2".into())), vec!["1#2/0"]);
        let at = version_of(Hlc::new(10, 0));
        let stale =
            engine.vectors_are_stale(&shadow, &DocId::Int64(1), at, 7, Unstamped::ByVersion);
        assert!(!stale.unwrap(), "only `1`'s own chunk is in its run");
    }

    #[test]
    fn a_documents_run_skips_records_that_are_not_vectors() {
        // Same rule as the full scan: a malformed record inside the run is
        // passed over, and a key inside the run that is not a chunk key at all
        // (`1#junk`) neither ends it nor surfaces.
        let (engine, shadow, _dir) = with_vectors();
        engine
            .put_vectors(
                &shadow,
                &DocId::Int64(1),
                &[record(0, 10, "first"), record(9, 10, "last")],
            )
            .unwrap();
        engine.insert(&shadow, bson::doc! { "_id": "1#5", "not": "a vector record" }).unwrap();
        engine.insert(&shadow, bson::doc! { "_id": "1#junk", "not": "a chunk key" }).unwrap();

        let mut seen = Vec::new();
        engine
            .for_each_vector_of(&shadow, &DocId::Int64(1), |r| {
                seen.push(r.text);
                Ok(true)
            })
            .unwrap();
        assert_eq!(seen, vec!["first".to_string(), "last".to_string()]);
        let texts: Vec<String> = engine
            .get_vectors(&shadow, &DocId::Int64(1))
            .unwrap()
            .into_iter()
            .map(|r| r.text)
            .collect();
        assert_eq!(texts, ["first", "last"], "and so does the read of the set");

        // The malformed record sits at one of the document's ids, so the
        // document reads as stale until its own put removes it (ADR-239).
        let at = version_of(Hlc::new(10, 0));
        let stale = |engine: &Engine| {
            engine
                .vectors_are_stale(&shadow, &DocId::Int64(1), at, 7, Unstamped::ByVersion)
                .unwrap()
        };
        assert!(stale(&engine));
        engine.put_vectors(&shadow, &DocId::Int64(1), &[record(0, 10, "first")]).unwrap();
        assert!(!stale(&engine));
        assert!(engine.get(&shadow, &DocId::String("1#5".into())).unwrap().is_none());
        assert!(engine.get(&shadow, &DocId::String("1#junk".into())).unwrap().is_some());
    }

    #[test]
    fn a_document_that_is_not_a_vector_record_is_skipped_not_fatal() {
        // A shadow collection is an ordinary collection, so anyone with write
        // access can insert an arbitrary document into one. If that failed the
        // scan, a single bad insert would turn every later search on the
        // collection into a 500 — a client could brick search with one write.
        let (engine, shadow, _dir) = with_vectors();
        engine.put_vectors(&shadow, &DocId::Int64(1), &[record(0, 10, "real")]).unwrap();

        let junk = bson::doc! { "_id": "junk", "not": "a vector record" };
        engine.insert(&shadow, junk).unwrap();

        let mut seen = Vec::new();
        engine
            .for_each_vector(&shadow, crate::WalkScope::Request, |_, r| {
                seen.push(r.text);
                Ok(true)
            })
            .unwrap();
        assert_eq!(seen, vec!["real".to_string()], "the good record must still be visible");
    }

    #[test]
    fn vectors_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let source = DocId::Int64(1);
        {
            let engine = Engine::open(&path).unwrap();
            engine.create_collection("app", "docs").unwrap();
            engine.configure_vectors("app", "docs", config(2)).unwrap();
            let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
            engine.put_vectors(&shadow, &source, &[record(0, 10, "durable")]).unwrap();
        }

        let engine = Engine::open(&path).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let read = engine.get_vectors(&shadow, &source).unwrap();
        assert_eq!(read[0].text, "durable");
        assert_eq!(read[0].vector, vec![0.0, 1.0]);
    }

    #[test]
    fn the_config_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            engine.create_collection("app", "docs").unwrap();
            engine.configure_vectors("app", "docs", config(384)).unwrap();
        }

        let engine = Engine::open(&path).unwrap();
        let meta = engine.get_collection("app", "docs").unwrap();
        assert_eq!(meta.vector.expect("config should persist").dim, 384);
    }

    /// A vector-enabled collection holding one document with one chunk.
    fn with_one_embedded_document(engine: &Engine) {
        engine.configure_vectors("app", "docs", config(8)).unwrap();
        let docs = engine.get_collection("app", "docs").unwrap();
        engine
            .insert(
                &docs,
                bson::doc! { "_id": "ghost", "body": "text that is about to be dropped" },
            )
            .unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        engine
            .put_vectors(
                &shadow,
                &DocId::String("ghost".into()),
                &[VectorRecord {
                    source: DocId::String("ghost".into()),
                    chunk: 0,
                    source_hlc: Hlc::ZERO,
                    source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                    source_epoch: kimmy_core::Epoch::ZERO,
                    source_lives: Vec::new(),
                    marker: false,
                    set: Hlc::ZERO,
                    source_oldest: None,
                    vector: vec![0.5; 8],
                    text: "text that is about to be dropped".into(),
                    config: None,
                    text_fp: None,
                }],
            )
            .unwrap();
    }

    #[test]
    fn dropping_a_collection_takes_its_vectors_with_it() {
        // The shadow is an ordinary collection with its own id, so removing the
        // parent's rows never touched it. Its chunks outlived the documents they
        // described.
        let (engine, _dir) = engine();
        with_one_embedded_document(&engine);
        assert!(engine.get_collection("app", "docs.__vectors").is_ok());

        engine.drop_collection("app", "docs").unwrap();

        assert!(
            engine.get_collection("app", "docs.__vectors").is_err(),
            "the shadow collection must not outlive the collection it describes"
        );
    }

    #[test]
    fn a_collection_recreated_with_the_same_name_does_not_inherit_old_vectors() {
        // Why the leak mattered rather than merely wasted space. The shadow's
        // name is derived from the parent's, so a new collection with the same
        // name adopted the orphaned chunks -- and they were searchable. On a
        // live cluster a document from the dropped collection came back from
        // `vector_search` scoring 1.0, above the new collection's own document,
        // with an `_id` that resolved to nothing.
        let (engine, _dir) = engine();
        with_one_embedded_document(&engine);
        engine.drop_collection("app", "docs").unwrap();

        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(8)).unwrap();

        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let inherited = engine.count(&shadow, crate::WalkScope::Request).unwrap();
        assert_eq!(
            inherited, 0,
            "a new collection must not inherit the vectors of a dropped one with the same name"
        );
    }

    #[test]
    fn dropping_a_shadow_collection_directly_still_works() {
        // The cascade must not recurse: a shadow has no shadow of its own, and
        // `disable_vectors(drop_vectors: true)` drops one by name.
        let (engine, _dir) = engine();
        with_one_embedded_document(&engine);

        engine.drop_collection("app", "docs.__vectors").unwrap();

        assert!(engine.get_collection("app", "docs.__vectors").is_err());
        assert!(
            engine.get_collection("app", "docs").is_ok(),
            "dropping the shadow must not drop the collection it belongs to"
        );
    }

    // -----------------------------------------------------------------------
    // Chunk ids (ADR-239)
    // -----------------------------------------------------------------------

    /// Every record that names `source` removed: the cleanup of a document the member holds no record of.
    fn remove_all(engine: &Engine, shadow: &CollectionMeta, source: &DocId) -> usize {
        let base = kimmy_core::vector_meta::base_name(&shadow.name).expect("a shadow");
        let parent = engine.get_collection(&shadow.db, base).unwrap();
        engine.delete_vectors_of_a_gone_document(&parent, shadow, source).unwrap()
    }

    fn chunk_of(source: &DocId, chunk: u32, hlc_ms: u64, text: &str) -> VectorRecord {
        VectorRecord { source: source.clone(), ..record(chunk, hlc_ms, text) }
    }

    /// A put as the embedding worker makes it, with the subtype the stored
    /// body names.
    fn put_as(
        engine: &Engine,
        shadow: &CollectionMeta,
        document: &DocId,
        source: &ChunkSource,
        records: &[VectorRecord],
    ) {
        let write = VectorWrite::encode(document, source, records).unwrap();
        engine
            .write_batch(WriterHolder::Embedding, |scope| scope.put_vectors(shadow, write))
            .unwrap();
    }

    /// A record stored at `id` whatever the id says, as debris or a member's
    /// racing write would leave it.
    fn stored_at(engine: &Engine, shadow: &CollectionMeta, id: &str, record: &VectorRecord) {
        let doc = bson::serialize_to_document(record).unwrap();
        engine.replace(shadow, &DocId::String(id.into()), doc, true).unwrap();
    }

    fn texts_of(engine: &Engine, shadow: &CollectionMeta, source: &DocId) -> Vec<String> {
        engine.get_vectors(shadow, source).unwrap().into_iter().map(|r| r.text).collect()
    }

    /// Every id the shadow holds, in key order.
    fn ids_in(engine: &Engine, shadow: &CollectionMeta) -> Vec<String> {
        let mut ids = Vec::new();
        engine
            .for_each_doc(shadow, crate::WalkScope::Request, |id, _| {
                ids.push(match id {
                    DocId::String(s) => s,
                    other => format!("{other:?}"),
                });
                Ok(true)
            })
            .unwrap();
        ids
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    /// X is the 16 bytes 0..15, Y is 100..115: two UUIDs of one length.
    fn x_and_y() -> (DocId, DocId) {
        (
            DocId::Binary { subtype: 4, bytes: (0..16).collect() },
            DocId::Binary { subtype: 4, bytes: (100..116).collect() },
        )
    }

    fn bytes_of(id: &DocId) -> Vec<u8> {
        match id {
            DocId::Binary { bytes, .. } => bytes.clone(),
            other => panic!("not a binary: {other:?}"),
        }
    }

    const AT: u64 = 10;

    fn stale(engine: &Engine, shadow: &CollectionMeta, source: &DocId) -> bool {
        let at = version_of(Hlc::new(AT, 0));
        engine.vectors_are_stale(shadow, source, at, 7, Unstamped::ByVersion).unwrap()
    }

    /// Test 7, S8 inverted: two 16-byte binary ids keep their own chunks, each
    /// reads its own text, and deleting one leaves the other's. At 0.50.0
    /// both were `bin(16 bytes)#0`: one chunk, the last writer's, and a delete
    /// of either took it.
    #[test]
    fn s8_two_binary_ids_of_one_length_keep_their_own_chunks() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, y) = x_and_y();
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT, "document X")]);
        put_as(&engine, &shadow, &y, &ChunkSource::from(&y), &[chunk_of(&y, 0, AT, "document Y")]);
        assert_eq!(
            ids_in(&engine, &shadow),
            vec![
                format!("~b:{}.04#0", hex(&bytes_of(&x))),
                format!("~b:{}.04#0", hex(&bytes_of(&y)))
            ],
            "two chunk sets, each id carrying its bytes and subtype 4"
        );
        assert_eq!(texts_of(&engine, &shadow, &x), ["document X"]);
        assert_eq!(texts_of(&engine, &shadow, &y), ["document Y"]);
        assert!(!stale(&engine, &shadow, &x) && !stale(&engine, &shadow, &y));

        assert_eq!(remove_all(&engine, &shadow, &y), 1);
        assert_eq!(texts_of(&engine, &shadow, &x), ["document X"], "X keeps its vectors");
        assert!(texts_of(&engine, &shadow, &y).is_empty());
    }

    /// Test 8, one byte string and two subtypes: two documents, each with
    /// its own chunk ids, and a delete of one leaves the other's.
    #[test]
    fn two_subtypes_of_one_byte_string_are_two_documents() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, _) = x_and_y();
        let generic = DocId::Binary { subtype: 0, bytes: bytes_of(&x) };
        put_as(
            &engine,
            &shadow,
            &x,
            &ChunkSource::from(&x),
            &[chunk_of(&x, 0, AT, "as uuid 0"), chunk_of(&x, 1, AT, "as uuid 1")],
        );
        put_as(
            &engine,
            &shadow,
            &generic,
            &ChunkSource::from(&generic),
            &[chunk_of(&generic, 0, AT, "as generic")],
        );
        let hx = hex(&bytes_of(&x));
        assert_eq!(
            ids_in(&engine, &shadow),
            vec![format!("~b:{hx}.00#0"), format!("~b:{hx}.04#0"), format!("~b:{hx}.04#1")]
        );
        assert_eq!(texts_of(&engine, &shadow, &generic), ["as generic"]);
        assert_eq!(texts_of(&engine, &shadow, &x), ["as uuid 0", "as uuid 1"]);
        assert_eq!(remove_all(&engine, &shadow, &x), 2);
        assert_eq!(texts_of(&engine, &shadow, &generic), ["as generic"]);
    }

    /// A `Decimal128` `_id` has chunks of its own, under `~d:` and its canonical bytes: the
    /// String that is its `Display` text (the twin a display-text id would have shared
    /// chunks with) keeps separate ones, and deleting either leaves the other's.
    #[test]
    fn a_decimal128_id_keeps_its_own_chunks() {
        let (engine, shadow, _dir) = with_vectors();
        let decimal =
            DocId::try_from_bson(&bson::Bson::Decimal128("1.5".parse().unwrap())).unwrap();
        assert!(matches!(decimal, DocId::Decimal128(_)));
        let twin = DocId::String(decimal.to_string());
        put_as(
            &engine,
            &shadow,
            &decimal,
            &ChunkSource::from(&decimal),
            &[chunk_of(&decimal, 0, AT, "the decimal")],
        );
        put_as(
            &engine,
            &shadow,
            &twin,
            &ChunkSource::from(&twin),
            &[chunk_of(&twin, 0, AT, "the string")],
        );
        assert_eq!(
            ids_in(&engine, &shadow),
            vec!["1.5E+0#0".to_string(), "~d:00ffff0000000000000000000000000000000f#0".to_string()],
            "the String keeps its own id and the decimal has its own"
        );
        assert_eq!(texts_of(&engine, &shadow, &decimal), ["the decimal"]);
        assert_eq!(texts_of(&engine, &shadow, &twin), ["the string"]);
        assert_eq!(remove_all(&engine, &shadow, &decimal), 1);
        assert_eq!(texts_of(&engine, &shadow, &twin), ["the string"], "the twin keeps its vectors");
    }

    /// Test 9, twins: the Int64 7 and the String `"7"`, an ObjectId and the
    /// String of its hex, and a String beginning with `~` and the String of
    /// its own encoding, keep separate chunks; deleting one leaves the other.
    #[test]
    fn twins_keep_separate_chunks() {
        let oid = bson::oid::ObjectId::parse_str("65f1a2b3c4d5e6f708192a3b").unwrap();
        let twins = [
            (DocId::Int64(7), DocId::String("7".into())),
            (DocId::ObjectId(oid), DocId::String(oid.to_hex())),
            (DocId::String("~x".into()), DocId::String("~s:~x".into())),
        ];
        for (a, b) in twins {
            let (engine, shadow, _dir) = with_vectors();
            engine.put_vectors(&shadow, &a, &[chunk_of(&a, 0, AT, "a")]).unwrap();
            engine.put_vectors(&shadow, &b, &[chunk_of(&b, 0, AT, "b")]).unwrap();
            assert_eq!(ids_in(&engine, &shadow).len(), 2, "{a:?} / {b:?}");
            assert_eq!(texts_of(&engine, &shadow, &a), ["a"], "{a:?}");
            assert_eq!(texts_of(&engine, &shadow, &b), ["b"], "{b:?}");
            assert!(!stale(&engine, &shadow, &a) && !stale(&engine, &shadow, &b));
            assert_eq!(remove_all(&engine, &shadow, &b), 1);
            assert_eq!(texts_of(&engine, &shadow, &a), ["a"], "{a:?} kept");
            assert_eq!(remove_all(&engine, &shadow, &a), 1);
            assert!(ids_in(&engine, &shadow).is_empty());
        }
    }

    /// Test 10, rule (a): nothing held is stale.
    #[test]
    fn staleness_a_nothing_held() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, _) = x_and_y();
        assert!(stale(&engine, &shadow, &x));
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT, "x")]);
        assert!(!stale(&engine, &shadow, &x), "the control: X's own chunk");
    }

    /// Test 10, rule (b): a chunk older than the document, or made under
    /// another configuration, as before.
    #[test]
    fn staleness_b_behind_the_document_or_its_configuration() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, _) = x_and_y();
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT - 1, "x")]);
        assert!(stale(&engine, &shadow, &x), "older than the document");
        let other = VectorRecord { config: Some(9), ..chunk_of(&x, 0, AT, "x") };
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[other]);
        assert!(stale(&engine, &shadow, &x), "made under another configuration");
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT, "x")]);
        assert!(!stale(&engine, &shadow, &x), "the control");
    }

    /// Test 10, rule (c), and test 12: another document's chunk at the
    /// document's ids is not returned for it, makes it stale, and goes with
    /// its next put, after which it reads as current: no loop.
    #[test]
    fn staleness_d_debris_at_the_documents_ids() {
        let (engine, shadow, _dir) = with_vectors();
        let (s, t) = (DocId::Int64(5), DocId::String("5".into()));
        engine.put_vectors(&shadow, &s, &[chunk_of(&s, 0, AT, "s0")]).unwrap();
        assert!(!stale(&engine, &shadow, &s), "the control");
        // The String "5"'s chunk 1, stored at the Int64 5's id.
        stored_at(&engine, &shadow, "5#1", &chunk_of(&t, 1, AT, "t1"));
        assert_eq!(texts_of(&engine, &shadow, &s), ["s0"], "not returned for S");
        assert!(stale(&engine, &shadow, &s), "debris at S's ids");

        engine.put_vectors(&shadow, &s, &[chunk_of(&s, 0, AT, "s0")]).unwrap();
        assert_eq!(ids_in(&engine, &shadow), ["5#0"], "S's put removed it");
        assert!(!stale(&engine, &shadow, &s), "and S is current: no loop");
    }

    /// Test 10: a put removes every id of its run it does not rewrite, whatever
    /// those hold, and nothing else.
    #[test]
    fn a_put_removes_every_id_of_the_run_it_does_not_rewrite() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, y) = x_and_y();
        let (hx, hy) = (hex(&bytes_of(&x)), hex(&bytes_of(&y)));
        stored_at(&engine, &shadow, &format!("~b:{hx}.04#2"), &chunk_of(&x, 2, AT, "x2"));
        stored_at(&engine, &shadow, &format!("~b:{hx}.04#3"), &chunk_of(&y, 3, AT, "debris"));
        stored_at(
            &engine,
            &shadow,
            &format!("~b:{hx}.00#3"),
            &chunk_of(&y, 3, AT, "other subtype"),
        );
        stored_at(&engine, &shadow, &format!("~b:{hy}.04#0"), &chunk_of(&y, 0, AT, "y0"));

        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT, "x0 new")]);
        assert_eq!(
            ids_in(&engine, &shadow),
            [format!("~b:{hx}.00#3"), format!("~b:{hx}.04#0"), format!("~b:{hy}.04#0")],
            "what is outside X's run stays"
        );
        assert_eq!(texts_of(&engine, &shadow, &x), ["x0 new"]);
        assert_eq!(texts_of(&engine, &shadow, &y), ["y0"]);
    }

    /// Test 10: a delete removes the chunks naming the document, in its run,
    /// and leaves another document's.
    #[test]
    fn a_delete_removes_only_the_chunks_naming_the_document() {
        let (engine, shadow, _dir) = with_vectors();
        let (x, y) = x_and_y();
        let hx = hex(&bytes_of(&x));
        let hy = hex(&bytes_of(&y));
        put_as(&engine, &shadow, &y, &ChunkSource::from(&y), &[chunk_of(&y, 0, AT, "y0")]);
        stored_at(&engine, &shadow, &format!("~b:{hx}.04#0"), &chunk_of(&x, 0, AT, "x0 new"));
        stored_at(&engine, &shadow, &format!("~b:{hx}.04#1"), &chunk_of(&y, 1, AT, "debris"));

        assert_eq!(remove_all(&engine, &shadow, &x), 1);
        assert_eq!(ids_in(&engine, &shadow), [format!("~b:{hx}.04#1"), format!("~b:{hy}.04#0")]);
        assert_eq!(texts_of(&engine, &shadow, &y), ["y0"]);
        // And the refused-input removal judges and removes the same chunks.
        stored_at(&engine, &shadow, &format!("~b:{hx}.04#0"), &chunk_of(&x, 0, AT, "x0"));
        let removed = engine
            .replace_vectors_made_under_another(
                &shadow,
                &x,
                kimmy_core::Stamp::new(
                    Hlc::new(AT, 0),
                    kimmy_core::NodeId::from_bytes([0; 16]),
                    kimmy_core::Epoch::ZERO,
                ),
                Vec::new(),
                7,
                [0; 16],
                Unstamped::Stale,
            )
            .unwrap();
        assert_eq!(removed, 1);
        // The chunk is replaced by the server's empty set at the same key, and the debris in the run goes with it, as
        // any put of the document removes it.
        assert_eq!(ids_in(&engine, &shadow), [format!("~b:{hx}.04#0"), format!("~b:{hy}.04#0")]);
        assert!(texts_of(&engine, &shadow, &x).is_empty(), "the empty set is shown by no reader");
    }

    /// A write's chunk source must be its document's.
    #[test]
    fn a_chunk_source_of_another_document_is_refused() {
        let (x, y) = x_and_y();
        assert!(VectorWrite::encode(&x, &ChunkSource::from(&y), &[]).is_err());
        assert!(
            VectorWrite::encode(&DocId::Int64(7), &ChunkSource::String("7".into()), &[]).is_err()
        );
        assert!(VectorWrite::encode(&x, &ChunkSource::from(&x), &[]).is_ok());
    }

    /// A move of chunk ids is counted in the commit that makes it, and a write
    /// that only replaces in place counts none.
    #[test]
    fn moves_of_chunk_ids_are_counted() {
        let (engine, shadow, _dir) = with_vectors();
        engine.put_vectors(&shadow, &DocId::Int64(1), &[record(0, AT, "a")]).unwrap();
        engine.put_vectors(&shadow, &DocId::Int64(1), &[record(0, AT + 1, "b")]).unwrap();
        assert_eq!(engine.vector_renames(shadow.id).unwrap(), 0, "in place");
        let (x, _) = x_and_y();
        let two = [chunk_of(&x, 0, AT, "x0"), chunk_of(&x, 1, AT, "x1")];
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &two);
        assert_eq!(engine.vector_renames(shadow.id).unwrap(), 0, "a first write removes nothing");
        put_as(&engine, &shadow, &x, &ChunkSource::from(&x), &[chunk_of(&x, 0, AT, "x0")]);
        assert_eq!(engine.vector_renames(shadow.id).unwrap(), 1, "a put that removed an id");
    }

    /// A record naming another document is refused in a debug build: in the
    /// document's run it would be debris for good.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "names that document")]
    fn a_record_of_another_document_is_refused_in_a_debug_build() {
        let (x, y) = x_and_y();
        let _ = VectorWrite::encode(&x, &ChunkSource::from(&x), &[chunk_of(&y, 0, AT, "y")]);
    }

    #[test]
    fn raw_vector_scan_matches_for_each_vector_across_all_doc_id_variants_and_wire_forms() {
        let (engine, shadow, _dir) = with_vectors();
        let oid = bson::oid::ObjectId::new();
        let dec = DocId::try_from_bson(&bson::Bson::Decimal128("12.345".parse().unwrap())).unwrap();
        let life = kimmy_core::Stamp::new(
            Hlc::new(50, 1),
            kimmy_core::NodeId::from_bytes([7; 16]),
            kimmy_core::Epoch::from_u64(9),
        );
        let cases = [
            (DocId::ObjectId(oid), Some(Hlc::new(5, 1)), Some([0xAA; 16]), Some(u64::MAX)),
            (DocId::String("doc-alpha".into()), None, None, None),
            (DocId::Int64(-42), Some(Hlc::new(9, 2)), None, Some(123)),
            (DocId::Binary { subtype: 4, bytes: vec![1, 2, 3, 4] }, None, Some([0x11; 16]), None),
            (dec, Some(Hlc::new(11, 0)), None, Some(0)),
        ];
        for (idx, (source, oldest, text_fp, cfg)) in cases.iter().enumerate() {
            let rec = VectorRecord {
                source: source.clone(),
                chunk: idx as u32,
                source_hlc: Hlc::new(100 + idx as u64, 3),
                source_node: kimmy_core::NodeId::from_bytes([idx as u8 + 1; 16]),
                source_epoch: kimmy_core::Epoch::from_u64(idx as u64 + 2),
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(200 + idx as u64, 0),
                vector: vec![idx as f32 + 0.5, -1.25],
                text: format!("text-{idx}"),
                config: *cfg,
                source_oldest: *oldest,
                text_fp: *text_fp,
            };
            engine.put_vectors(&shadow, source, &[rec]).unwrap();
        }

        // Also test a record serialized with binary Epoch (via serialize_to_vec)
        // and non-empty `source_lives` directly through `parse_raw_vector`.
        let binary_epoch_rec = VectorRecord {
            source: DocId::String("bin-epoch".into()),
            chunk: 7,
            source_hlc: Hlc::new(300, 1),
            source_node: kimmy_core::NodeId::from_bytes([9; 16]),
            source_epoch: kimmy_core::Epoch::from_u64(42),
            source_lives: vec![life],
            marker: true,
            set: Hlc::new(301, 0),
            vector: vec![1.0, 2.0, 3.0],
            text: "field-policy chunk".into(),
            config: Some(999),
            source_oldest: Some(Hlc::new(50, 0)),
            text_fp: Some([0x55; 16]),
        };
        let raw_bytes = bson::serialize_to_vec(&binary_epoch_rec).unwrap();
        let parsed = parse_raw_vector(b"k", &raw_bytes).unwrap().expect("non-empty");
        assert_eq!(parsed.source(), binary_epoch_rec.source);
        assert_eq!(parsed.chunk(), 7);
        let mut buf = Vec::new();
        assert!(parsed.decode_vector_into(Some(3), &mut buf).unwrap());
        assert_eq!(buf, vec![1.0, 2.0, 3.0]);

        // Empty-set record in the shadow is silently skipped by both scans.
        let empty_source = DocId::Int64(999);
        let empty_rec = VectorRecord::empty_set(
            empty_source.clone(),
            life,
            Hlc::new(500, 0),
            None,
            Vec::new(),
            None,
            None,
        );
        engine.put_vectors(&shadow, &empty_source, &[empty_rec]).unwrap();

        let mut expected = Vec::new();
        engine
            .for_each_vector(&shadow, WalkScope::Request, |id, r| {
                let DocId::String(k) = id else { panic!("expected string chunk key") };
                expected.push((k.clone(), r.source, r.chunk, r.vector));
                Ok(true)
            })
            .unwrap();

        let mut got = Vec::new();
        let mut scratch = Vec::new();
        engine
            .for_each_vector_raw(&shadow, WalkScope::Request, |raw| {
                assert!(raw.decode_vector_into(Some(2), &mut scratch)?);
                got.push((
                    raw.stored_id_str().unwrap().to_owned(),
                    raw.source(),
                    raw.chunk(),
                    scratch.clone(),
                ));
                Ok(true)
            })
            .unwrap();

        assert_eq!(got, expected);
    }

    #[test]
    fn raw_vector_rejects_malformed_docs_and_skips_them_cleanly() {
        let (engine, shadow, _dir) = with_vectors();
        engine.put_vectors(&shadow, &DocId::Int64(1), &[record(0, 10, "valid")]).unwrap();

        let valid_doc = bson::serialize_to_document(&record(0, 10, "valid")).unwrap();
        // Missing each required field one at a time.
        for field in [
            "source",
            "chunk",
            "source_hlc",
            "source_node",
            "source_epoch",
            "source_lives",
            "set",
            "vector",
            "text",
            "source_oldest",
            "text_fp",
        ] {
            let mut missing = valid_doc.clone();
            missing.remove(field);
            let bytes = bson::serialize_to_vec(&missing).unwrap();
            assert!(parse_raw_vector(b"k", &bytes).is_err(), "missing `{field}` must be rejected");
        }

        // Invalid field types and out-of-range values.
        let mut bad_chunk = valid_doc.clone();
        bad_chunk.insert("chunk", -1i32);
        let mut bad_chunk_hi = valid_doc.clone();
        bad_chunk_hi.insert("chunk", i64::from(u32::MAX) + 1);
        let mut bad_marker = valid_doc.clone();
        bad_marker.insert("marker", "yes");
        let mut bad_config = valid_doc.clone();
        bad_config.insert("config", "not-int64");
        let mut bad_vec_elem = valid_doc.clone();
        bad_vec_elem.insert("vector", vec![bson::Bson::String("bad".into())]);
        let mut bad_vec_late = valid_doc.clone();
        bad_vec_late
            .insert("vector", vec![bson::Bson::Double(1.0), bson::Bson::String("bad".into())]);
        let mut bad_source = valid_doc.clone();
        bad_source.insert("source", bson::doc! { "Unknown": 1 });

        for (label, doc) in [
            ("negative chunk", bad_chunk),
            ("overflow chunk", bad_chunk_hi),
            ("bad marker", bad_marker),
            ("bad config", bad_config),
            ("bad first vector elem", bad_vec_elem),
            ("bad source variant", bad_source),
        ] {
            let bytes = bson::serialize_to_vec(&doc).unwrap();
            assert!(parse_raw_vector(b"k", &bytes).is_err(), "{label} must be rejected");
        }

        // Empty-set records (both `marker: false` and `marker: true`) parse as `Ok(None)`, not `Err`.
        let empty_plain = VectorRecord::empty_set(
            DocId::Int64(1),
            kimmy_core::Stamp::new(
                Hlc::new(20, 0),
                kimmy_core::NodeId::from_bytes([0; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            Hlc::new(20, 0),
            None,
            Vec::new(),
            None,
            None,
        );
        let empty_marker = VectorRecord::cleanup_marker(
            DocId::Int64(1),
            kimmy_core::Stamp::new(
                Hlc::new(21, 0),
                kimmy_core::NodeId::from_bytes([0; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            Hlc::new(21, 0),
            Vec::new(),
        );
        for (label, empty_rec) in
            [("plain empty_set", empty_plain), ("cleanup_marker", empty_marker)]
        {
            let bytes = bson::serialize_to_vec(&empty_rec).unwrap();
            assert!(
                parse_raw_vector(b"k", &bytes).unwrap().is_none(),
                "{label} must parse as Ok(None)"
            );
        }

        // Non-Generic binary subtypes must be rejected in all 4 binary positions,
        // matching bson::deserialize_from_slice::<VectorRecord>.
        let non_generic = |bytes: Vec<u8>| {
            bson::Bson::Binary(bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes })
        };
        let mut bad_epoch_sub = valid_doc.clone();
        bad_epoch_sub.insert("source_epoch", non_generic(vec![0u8; kimmy_core::Epoch::LEN]));
        let mut bad_text_fp_sub = valid_doc.clone();
        bad_text_fp_sub.insert("text_fp", non_generic(vec![0xAA; 16]));
        let mut bad_bin_id_sub = valid_doc.clone();
        bad_bin_id_sub.insert(
            "source",
            bson::doc! { "Binary": { "subtype": 4i32, "bytes": non_generic(vec![1; 16]) } },
        );
        let dec = DocId::try_from_bson(&bson::Bson::Decimal128("1.5".parse().unwrap())).unwrap();
        let DocId::Decimal128(dec_id) = dec else { panic!("decimal") };
        let mut bad_dec_id_sub = valid_doc.clone();
        bad_dec_id_sub
            .insert("source", bson::doc! { "Decimal128": non_generic(dec_id.to_bytes().to_vec()) });
        for (label, doc) in [
            ("non-generic source_epoch", bad_epoch_sub),
            ("non-generic text_fp", bad_text_fp_sub),
            ("non-generic DocId::Binary.bytes", bad_bin_id_sub),
            ("non-generic DocId::Decimal128", bad_dec_id_sub),
        ] {
            let bytes = bson::serialize_to_vec(&doc).unwrap();
            assert!(
                bson::deserialize_from_slice::<VectorRecord>(&bytes).is_err(),
                "serde baseline rejects {label}"
            );
            assert!(parse_raw_vector(b"k", &bytes).is_err(), "{label} must be rejected");
        }

        // Non-numeric element after element 0 fails both `decode_vector_into` and `validate_vector`.
        let late_bytes = bson::serialize_to_vec(&bad_vec_late).unwrap();
        let parsed = parse_raw_vector(b"k", &late_bytes).unwrap().unwrap();
        let mut buf = Vec::new();
        assert!(parsed.decode_vector_into(Some(2), &mut buf).is_err());
        assert!(parsed.validate_vector().is_err());

        // Int32 and Int64 elements decode and validate cleanly; early dim mismatch returns Ok(false).
        let mut mixed_num = valid_doc;
        mixed_num.insert(
            "vector",
            vec![bson::Bson::Double(1.5), bson::Bson::Int32(2), bson::Bson::Int64(-3)],
        );
        let mixed_bytes = bson::serialize_to_vec(&mixed_num).unwrap();
        let parsed = parse_raw_vector(b"k", &mixed_bytes).unwrap().unwrap();
        assert!(parsed.validate_vector().is_ok());
        assert!(!parsed.decode_vector_into(Some(2), &mut buf).unwrap());
        assert!(!parsed.decode_vector_into(Some(4), &mut buf).unwrap());
        assert!(parsed.decode_vector_into(Some(3), &mut buf).unwrap());
        assert_eq!(buf, vec![1.5, 2.0, -3.0]);

        // Inserting arbitrary user junk into the shadow does not fail raw scan.
        engine.insert(&shadow, bson::doc! { "_id": "junk", "foo": "bar" }).unwrap();
        let mut count = 0;
        engine
            .for_each_vector_raw(&shadow, WalkScope::Request, |_| {
                count += 1;
                Ok(true)
            })
            .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn get_vectors_by_ids_returns_live_non_empty_records_in_order() {
        let (engine, shadow, _dir) = with_vectors();
        let a = DocId::Int64(1);
        let b = DocId::Int64(2);
        let empty = DocId::Int64(3);
        let c = DocId::Int64(4);
        let mut r2 = record(0, 10, "two");
        r2.source = b.clone();
        let mut r4 = record(0, 10, "four");
        r4.source = c.clone();
        engine.put_vectors(&shadow, &a, &[record(0, 10, "one")]).unwrap();
        engine.put_vectors(&shadow, &b, &[r2]).unwrap();
        engine.put_vectors(&shadow, &c, &[r4]).unwrap();
        let empty_rec = VectorRecord::empty_set(
            empty.clone(),
            kimmy_core::Stamp::new(
                Hlc::new(20, 0),
                kimmy_core::NodeId::from_bytes([0; 16]),
                kimmy_core::Epoch::ZERO,
            ),
            Hlc::new(20, 0),
            None,
            Vec::new(),
            None,
            None,
        );
        engine.put_vectors(&shadow, &empty, &[empty_rec]).unwrap();
        // A malformed non-VectorRecord document in the shadow must yield `None`,
        // not fail the whole batch with an error.
        let id_junk = DocId::String("junk#0".into());
        engine.insert(&shadow, bson::doc! { "_id": "junk#0", "not": "a vector record" }).unwrap();

        let id_a = VectorRecord::id(&ChunkSource::from(&a), 0);
        let id_b = VectorRecord::id(&ChunkSource::from(&b), 0);
        let id_empty = VectorRecord::id(&ChunkSource::from(&empty), 0);
        let id_c = VectorRecord::id(&ChunkSource::from(&c), 0);
        let id_missing = DocId::String("missing#0".into());

        // Tombstone `id_b` and verify `get_vectors_by_ids` returns `None` for it.
        assert!(engine.delete(&shadow, &id_b).unwrap());

        assert!(engine.get_vectors_by_ids(&shadow, &[]).unwrap().is_empty());
        let batch = engine
            .get_vectors_by_ids(&shadow, &[id_missing, id_a, id_b, id_empty, id_junk, id_c])
            .unwrap();
        assert_eq!(batch.len(), 6);
        assert!(batch[0].is_none());
        assert_eq!(batch[1].as_ref().map(|r| r.text.as_str()), Some("one"));
        assert!(batch[2].is_none());
        assert!(batch[3].is_none());
        assert!(batch[4].is_none());
        assert_eq!(batch[5].as_ref().map(|r| r.text.as_str()), Some("four"));
    }

    #[test]
    fn hydrate_vector_hits_by_ids_checks_generation_and_parses_metadata() {
        let (engine, shadow, _dir) = with_vectors();
        let a = DocId::Int64(1);
        let b = DocId::Int64(2);
        let mut r1 = record(0, 10, "alpha");
        r1.source = a.clone();
        r1.source_oldest = Some(Hlc::new(9, 3));
        let mut r2 = record(1, 10, "beta");
        r2.source = b.clone();
        r2.source_oldest = None;
        engine.put_vectors(&shadow, &a, &[r1]).unwrap();
        engine.put_vectors(&shadow, &b, &[r2]).unwrap();

        let generation = engine.vector_generation(shadow.id);
        let id_a = VectorRecord::id(&ChunkSource::from(&a), 0);
        let id_b = VectorRecord::id(&ChunkSource::from(&b), 1);
        let id_missing = DocId::String("missing#0".into());

        // Matching generation hydrates lightweight hits in order.
        let hits = engine
            .hydrate_vector_hits_by_ids(
                &shadow,
                &[id_missing.clone(), id_a.clone(), id_b.clone()],
                Some(generation),
            )
            .unwrap()
            .expect("matching generation returns Some");
        assert_eq!(hits.len(), 3);
        assert!(hits[0].is_none());
        assert_eq!(
            hits[1],
            Some(HydratedVectorHit {
                source: a.clone(),
                chunk: 0,
                text: "alpha".into(),
                source_oldest: Some(Hlc::new(9, 3)),
            })
        );
        assert_eq!(
            hits[2],
            Some(HydratedVectorHit {
                source: b.clone(),
                chunk: 1,
                text: "beta".into(),
                source_oldest: None,
            })
        );

        // Stale generation returns Ok(None) so callers fall back cleanly.
        assert!(
            engine
                .hydrate_vector_hits_by_ids(&shadow, &[id_a], Some(generation.wrapping_add(1)))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn are_documents_live_and_read_sources_batch_correctly() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        let a = DocId::String("a".into());
        let b = DocId::String("b".into());
        let missing = DocId::String("missing".into());
        engine.insert(&coll, bson::doc! { "_id": "a", "body": "hello" }).unwrap();
        engine.insert(&coll, bson::doc! { "_id": "b", "body": "world" }).unwrap();
        assert!(engine.delete(&coll, &b).unwrap());

        assert_eq!(
            engine.are_documents_live(&coll, &[&a, &b, &missing]).unwrap(),
            vec![true, false, false]
        );
        let sources = engine.read_sources(&coll, &[a.clone(), b.clone(), missing], &[]).unwrap();
        assert_eq!(sources.len(), 3);
        assert!(sources[0].as_ref().and_then(|s| s.document.as_ref()).is_some());
        assert!(sources[1].as_ref().is_some_and(|s| s.document.is_none()));
        assert!(sources[2].is_none());
    }

    #[test]
    fn put_vectors_of_a_client_many_is_atomic_on_lower_set() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        let parent = engine.configure_vectors("app", "docs", config(2)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        let d1 = DocId::Int64(1);
        let d2 = DocId::Int64(2);
        engine.insert(&parent, bson::doc! { "_id": 1i64, "body": "one" }).unwrap();
        engine.insert(&parent, bson::doc! { "_id": 2i64, "body": "two" }).unwrap();

        let s1 = engine.read_source(&parent, &d1, &[]).unwrap().unwrap();
        let s2 = engine.read_source(&parent, &d2, &[]).unwrap().unwrap();

        // Store a high set for d2 first.
        let mut r2_hi = record(0, s2.stamp.hlc.wall_ms + 10_000, "d2-hi");
        r2_hi.source = d2.clone();
        r2_hi.source_node = s2.stamp.node;
        r2_hi.source_epoch = s2.stamp.epoch;
        r2_hi.source_oldest = s2.oldest;
        engine.put_vectors_of_a_client(&parent, &shadow, &d2, &[r2_hi]).unwrap();

        // Now submit a batch where d1 is valid, but d2 is LOWER than the held set.
        let mut r1 = record(0, s1.stamp.hlc.wall_ms, "d1-ok");
        r1.source = d1.clone();
        r1.source_hlc = s1.stamp.hlc;
        r1.source_node = s1.stamp.node;
        r1.source_epoch = s1.stamp.epoch;
        r1.source_oldest = s1.oldest;
        r1.set = engine.new_vector_set();

        let mut r2_lo = record(0, 1, "d2-lo");
        r2_lo.source = d2.clone();
        r2_lo.source_node = s2.stamp.node;
        r2_lo.source_epoch = s2.stamp.epoch;
        r2_lo.source_oldest = s2.oldest;
        r2_lo.set = engine.new_vector_set();

        let w1 = VectorWrite::encode(&d1, &ChunkSource::from(&d1), &[r1]).unwrap();
        let w2 = VectorWrite::encode(&d2, &ChunkSource::from(&d2), &[r2_lo]).unwrap();
        let err = engine.put_vectors_of_a_client_many(&parent, &shadow, vec![w1, w2]).unwrap_err();
        assert!(matches!(err, StorageError::DocumentNotHere { .. }), "unexpected err: {err}");
        // All-or-nothing: d1's write was aborted too!
        assert!(engine.get_vectors(&shadow, &d1).unwrap().is_empty());
        assert_eq!(engine.get_vectors(&shadow, &d2).unwrap()[0].text, "d2-hi");
    }

    #[test]
    fn put_vectors_of_a_client_many_inserts_fresh_over_ended_life_chunk_key() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine
            .create_collection_with_policy(
                "app",
                "field_docs",
                kimmy_core::MergePolicy::Field,
                None,
            )
            .unwrap();
        let parent = engine.configure_vectors("app", "field_docs", config(2)).unwrap();
        let shadow = engine.vector_collection("app", "field_docs").unwrap().unwrap();

        let d1 = DocId::Int64(1);
        engine.insert(&parent, bson::doc! { "_id": 1i64, "body": "life1" }).unwrap();
        let s1 = engine.read_source(&parent, &d1, &[]).unwrap().unwrap();
        let mut r1 = record(0, s1.stamp.hlc.wall_ms, "same-text");
        r1.source = d1.clone();
        r1.source_hlc = s1.stamp.hlc;
        r1.source_node = s1.stamp.node;
        r1.source_epoch = s1.stamp.epoch;
        r1.source_lives = s1.lives.clone();
        r1.source_oldest = s1.oldest;
        r1.set = engine.new_vector_set();
        engine.put_vectors_of_a_client(&parent, &shadow, &d1, &[r1]).unwrap();

        // Delete and re-insert `d1` under `MergePolicy::Field` so the held chunk #0 row belongs
        // to an ended life (`ended_gone`) while occupying the exact same shadow key `"1#0"`.
        assert!(engine.delete(&parent, &d1).unwrap());
        engine.insert(&parent, bson::doc! { "_id": 1i64, "body": "life2" }).unwrap();
        let s2 = engine.read_source(&parent, &d1, &[]).unwrap().unwrap();

        let oplog_before = engine
            .read_oplog_from(kimmy_core::Hlc::ZERO, usize::MAX, crate::WalkScope::Request)
            .unwrap()
            .len();

        let mut r2 = record(0, s2.stamp.hlc.wall_ms, "same-text");
        r2.source = d1.clone();
        r2.source_hlc = s2.stamp.hlc;
        r2.source_node = s2.stamp.node;
        r2.source_epoch = s2.stamp.epoch;
        r2.source_lives = s2.lives.clone();
        r2.source_oldest = s2.oldest;
        r2.set = engine.new_vector_set();
        let w2 = VectorWrite::encode(&d1, &ChunkSource::from(&d1), &[r2.clone()]).unwrap();
        let prior_raw_body = w2.docs[0].body.clone();

        let stored = engine.put_vectors_of_a_client_many(&parent, &shadow, vec![w2]).unwrap();
        assert_eq!(stored, 1);

        // Shadow row must be present with the new life's record.
        let held = engine.get_vectors(&shadow, &d1).unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].source_lives, s2.lives);
        assert_eq!(held[0].set, r2.set);

        // Because the prior `ended_gone` row was removed before writing the new chunk, the oplog
        // must record `OpKind::Insert` (not `OpKind::Replace`).
        let entries = engine
            .read_oplog_from(kimmy_core::Hlc::ZERO, usize::MAX, crate::WalkScope::Request)
            .unwrap();
        let new_shadow_entries: Vec<_> =
            entries[oplog_before..].iter().filter(|e| e.collection == shadow.id).collect();
        assert_eq!(new_shadow_entries.len(), 1);
        assert_eq!(new_shadow_entries[0].kind, kimmy_core::OpKind::Insert);

        // Identical-body case over an `ended_gone` row: delete + re-insert `d1` again, then pass a
        // `VectorWrite` whose chunk #0 body is byte-identical to the currently stored shadow row.
        // Without `removed_keys`, Phase 1 would see `old_body == chunk.body` and skip writing it
        // AFTER Phase 2 deleted it, leaving zero rows!
        assert!(engine.delete(&parent, &d1).unwrap());
        engine.insert(&parent, bson::doc! { "_id": 1i64, "body": "life3" }).unwrap();
        let s3 = engine.read_source(&parent, &d1, &[]).unwrap().unwrap();

        let oplog_before_ident = engine
            .read_oplog_from(kimmy_core::Hlc::ZERO, usize::MAX, crate::WalkScope::Request)
            .unwrap()
            .len();
        let mut r3 = record(0, s3.stamp.hlc.wall_ms, "same-text");
        r3.source = d1.clone();
        r3.source_hlc = s3.stamp.hlc;
        r3.source_node = s3.stamp.node;
        r3.source_epoch = s3.stamp.epoch;
        r3.source_lives = s3.lives.clone();
        r3.source_oldest = s3.oldest;
        r3.set = engine.new_vector_set();
        let mut w3 = VectorWrite::encode(&d1, &ChunkSource::from(&d1), &[r3]).unwrap();
        // Force byte-identical body against the `ended_gone` row still sitting in `DOCS`.
        w3.docs[0].body = prior_raw_body;

        let stored_ident = engine.put_vectors_of_a_client_many(&parent, &shadow, vec![w3]).unwrap();
        assert_eq!(stored_ident, 1);
        assert_eq!(
            engine.get_vectors(&shadow, &d1).unwrap().len(),
            1,
            "shadow row must not be dropped by ADR-208 no-op when prior row was staged for removal"
        );
        let entries_ident = engine
            .read_oplog_from(kimmy_core::Hlc::ZERO, usize::MAX, crate::WalkScope::Request)
            .unwrap();
        let ident_shadow_entries: Vec<_> = entries_ident[oplog_before_ident..]
            .iter()
            .filter(|e| e.collection == shadow.id)
            .collect();
        assert_eq!(ident_shadow_entries.len(), 1);
        assert_eq!(ident_shadow_entries[0].kind, kimmy_core::OpKind::Insert);
    }

    #[test]
    fn put_vectors_of_a_client_many_oversized_chunk_refuses_without_advancing_hlc() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        let parent = engine.configure_vectors("app", "docs", config(2)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        let d1 = DocId::Int64(1);
        let d2 = DocId::Int64(2);
        engine.insert(&parent, bson::doc! { "_id": 1i64, "body": "a" }).unwrap();
        engine.insert(&parent, bson::doc! { "_id": 2i64, "body": "b" }).unwrap();
        let s1 = engine.read_source(&parent, &d1, &[]).unwrap().unwrap();
        let s2 = engine.read_source(&parent, &d2, &[]).unwrap().unwrap();

        let mut r1 = record(0, s1.stamp.hlc.wall_ms, "ok");
        r1.source = d1.clone();
        r1.source_hlc = s1.stamp.hlc;
        r1.source_node = s1.stamp.node;
        r1.source_epoch = s1.stamp.epoch;
        r1.set = engine.new_vector_set();
        let w1 = VectorWrite::encode(&d1, &ChunkSource::from(&d1), &[r1]).unwrap();

        let mut r2 = record(0, s2.stamp.hlc.wall_ms, "too-big");
        r2.source = d2.clone();
        r2.source_hlc = s2.stamp.hlc;
        r2.source_node = s2.stamp.node;
        r2.source_epoch = s2.stamp.epoch;
        r2.set = engine.new_vector_set();
        let mut w2 = VectorWrite::encode(&d2, &ChunkSource::from(&d2), &[r2]).unwrap();
        // Exceed MAX_DOCUMENT_BYTES on the second item after a valid first item.
        w2.docs[0].body = vec![0u8; kimmy_core::limits::MAX_DOCUMENT_BYTES + 1];

        let hlc_before = engine.clock_last();
        let err = engine.put_vectors_of_a_client_many(&parent, &shadow, vec![w1, w2]).unwrap_err();
        assert!(
            matches!(err, crate::StorageError::Core(_)),
            "expected Core LimitExceeded error, got {err:?}"
        );
        assert_eq!(
            engine.clock_last(),
            hlc_before,
            "oversized chunk refusal must not advance HLC (ADR-208)"
        );
        assert!(engine.get_vectors(&shadow, &d1).unwrap().is_empty());
        assert!(engine.get_vectors(&shadow, &d2).unwrap().is_empty());
    }
}
