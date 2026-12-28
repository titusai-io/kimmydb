//! Summary configuration lifecycle, shadow collections, and atomic summary commits (ADR-290).
//!
//! Enabling summaries on a collection `{coll}` creates a companion read-only shadow
//! collection `{coll}.__summaries` (`MergePolicy::Document`, `append_only = false`).
//! It is an ordinary replicated collection — same durability, same oplog, same
//! anti-entropy — and can itself be server-side vector-indexed (`{coll}.__summaries.__vectors`).

use std::str::FromStr;

use bson::Document;
use kimmy_core::{
    CollectionId, DocId, Error as CoreError, Hlc, Origin, Stamp, SummaryConfig, VersionVector,
    summary_meta,
};
use redb::{ReadableDatabase, ReadableTable};
use tracing::info;

use crate::codec::{self, RecordView};
use crate::docs::{Condition, doc_key, extract_id};
use crate::engine::{WriterHolder, doc_range_after};
use crate::error::{Result, StorageError};
use crate::meta::CollectionMeta;
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// What turning summaries off did; see [`crate::Engine::disable_summaries_reporting`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SummariesOff {
    /// The configuration was on and this call turned it off.
    pub disabled: bool,
    /// This call dropped the stored summary shadow (and any nested vector shadow).
    pub dropped_summaries: bool,
}

/// Where a summary configuration change came from, mirroring [`crate::vectors::Configured`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum SummaryConfigured {
    /// A client's configuration on this member. Creates `{coll}.__summaries` in the same
    /// transaction and logs both entries.
    Locally,
    /// A peer's `ConfigureSummaries` oplog entry, stamped so. Creates a missing shadow at that
    /// stamp (unlogged) unless covered by a newer tombstone.
    FromEntry(Stamp),
    /// A snapshot page's definition (`CollectionState::summary_changed`). The shadow is its own
    /// collection on the page (or fetched via `shadows_missing`).
    FromSnapshot { stamp: Stamp },
    /// A late-drop sweep turning off a configuration of the life before (ADR-231).
    Swept(Stamp),
}

impl SummaryConfigured {
    fn stamp(self) -> Option<Stamp> {
        match self {
            Self::Locally => None,
            Self::FromEntry(stamp) | Self::Swept(stamp) | Self::FromSnapshot { stamp } => {
                Some(stamp)
            }
        }
    }
}

/// Identity and configuration guard binding a background summary commit or delete to a specific
/// incarnation and configuration of `(source, shadow)` (ADR-290).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SummaryGuard {
    pub source_id: CollectionId,
    pub source_created: Hlc,
    pub shadow_id: CollectionId,
    pub shadow_created: Hlc,
    pub config_fingerprint: u64,
}

impl SummaryGuard {
    /// Build a guard from standing `(source, shadow)` metadata, returning `None` if summaries
    /// are not enabled on `source`.
    pub fn from_metas(source: &CollectionMeta, shadow: &CollectionMeta) -> Option<Self> {
        let cfg = source.summary.as_ref()?;
        Some(Self {
            source_id: source.id,
            source_created: source.created,
            shadow_id: shadow.id,
            shadow_created: shadow.created,
            config_fingerprint: cfg.fingerprint(),
        })
    }
}

/// Outcome of an atomic writer-locked summary commit or delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryWriteOutcome {
    /// The write or delete committed and published its oplog entry at this stamp.
    Committed(Stamp),
    /// A pre-commit guard detected a concurrent drop/recreate, disable/reconfigure, or newer
    /// standing summary; nothing was written.
    Skipped,
}

/// Format a [`VersionVector`] as a canonical BSON document mapping `Origin::to_string()` -> `"wall_ms:counter"`.
pub fn format_coverage_vv(vv: &VersionVector) -> Document {
    let mut doc = Document::new();
    for (origin, hlc) in vv.iter() {
        doc.insert(origin.to_string(), format!("{}:{}", hlc.wall_ms, hlc.counter));
    }
    doc
}

/// Parse a coverage `versionVector` BSON document written by [`format_coverage_vv`].
pub fn parse_coverage_vv(doc: &Document) -> Option<VersionVector> {
    let mut vv = VersionVector::new();
    for (k, v) in doc {
        let origin = Origin::from_str(k).ok()?;
        let text = v.as_str()?;
        let hlc = parse_hlc_str(text)?;
        vv.insert(origin, hlc);
    }
    Some(vv)
}

/// Format an [`Hlc`] as `"wall_ms:counter"`.
pub fn format_hlc_str(hlc: Hlc) -> String {
    format!("{}:{}", hlc.wall_ms, hlc.counter)
}

/// Parse an [`Hlc`] formatted as `"wall_ms:counter"` (or `"wall_ms.counter"`).
pub fn parse_hlc_str(text: &str) -> Option<Hlc> {
    let (wall, counter) = text.split_once(':').or_else(|| text.split_once('.'))?;
    let wall_ms: u64 = wall.parse().ok()?;
    let counter: u16 = counter.parse().ok()?;
    Some(Hlc::new(wall_ms, counter))
}

/// Returns `true` iff `a` covers every origin in `b` at or above `b`'s HLC, and strictly
/// exceeds `b` for at least one origin.
pub fn vv_strictly_dominates(a: &VersionVector, b: &VersionVector) -> bool {
    for (origin, b_hlc) in b.iter() {
        if a.get(origin) < b_hlc {
            return false;
        }
    }
    a.iter().any(|(origin, a_hlc)| a_hlc > b.get(origin))
}

fn check_summary_target_name(db: &str, collection: &str) -> Result<()> {
    if db.starts_with("__") || collection.starts_with("__") {
        return Err(StorageError::Core(CoreError::InvalidName {
            name: format!("{db}.{collection}"),
            reason: "summaries cannot be configured on system databases or system collections",
        }));
    }
    if summary_meta::is_any_shadow(collection) {
        return Err(StorageError::Core(CoreError::InvalidName {
            name: collection.to_string(),
            reason: "summaries cannot be configured on a shadow collection",
        }));
    }
    Ok(())
}

fn read_standing_meta(
    txn: &crate::engine::WriteTxn<'_>,
    db: &str,
    name: &str,
) -> Result<Option<CollectionMeta>> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    match collections.get((db, name))? {
        Some(raw) => Ok(Some(crate::codec::from_row(raw.value())?)),
        None => Ok(None),
    }
}

fn verify_guard_in_txn(
    txn: &crate::engine::WriteTxn<'_>,
    db: &str,
    collection: &str,
    guard: &SummaryGuard,
) -> Result<Option<CollectionMeta>> {
    let Some(source_meta) = read_standing_meta(txn, db, collection)? else {
        return Ok(None);
    };
    if source_meta.id != guard.source_id || source_meta.created != guard.source_created {
        return Ok(None);
    }
    if source_meta.summary.as_ref().map(SummaryConfig::fingerprint)
        != Some(guard.config_fingerprint)
    {
        return Ok(None);
    }
    let shadow_name = summary_meta::shadow_name(collection);
    let Some(shadow_meta) = read_standing_meta(txn, db, &shadow_name)? else {
        return Ok(None);
    };
    if shadow_meta.id != guard.shadow_id || shadow_meta.created != guard.shadow_created {
        return Ok(None);
    }
    Ok(Some(shadow_meta))
}

impl crate::Engine {
    /// Refuse summary configuration changes on a swapped name or one with an in-flight `$out`
    /// stage inside its deadline (ADR-272, decision 12; ADR-290).
    fn refuse_summaries_on_a_swapped_name(
        &self,
        db: &str,
        collection: &str,
        verb: &'static str,
    ) -> Result<()> {
        let txn = self.db().begin_read()?;
        if crate::register::has_events(&txn, db, collection)? {
            return Err(StorageError::SwappedNameKeepsNoSummaries {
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

    /// Enable or replace LLM-maintained summaries for a collection.
    ///
    /// Creates `{collection}.__summaries` atomically in the same transaction as storing the
    /// summary configuration.
    pub fn configure_summaries(
        &self,
        db: &str,
        collection: &str,
        config: SummaryConfig,
    ) -> Result<CollectionMeta> {
        CoreError::refuse_stage_name(collection)?; // Guard 1: stage name first, on name alone.
        check_summary_target_name(db, collection)?; // Guards 2 & 3: system DB/coll & shadow refusal.
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // Guard 4: U1(b) clock guard.
        self.refuse_summaries_on_a_swapped_name(db, collection, "configured on")?; // Guard 5: swapped name.
        crate::meta::check_definition("the summary configuration", |meta| {
            meta.summary = Some(config.clone());
        })?;
        self.configure_summaries_inner(db, collection, config, SummaryConfigured::Locally, &|_| {
            Ok(false)
        })
    }

    pub(crate) fn configure_summaries_inner(
        &self,
        db: &str,
        collection: &str,
        config: SummaryConfig,
        by: SummaryConfigured,
        history: &dyn Fn(&CollectionMeta) -> Result<bool>,
    ) -> Result<CollectionMeta> {
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            let log = matches!(by, SummaryConfigured::Locally);
            config.validate().map_err(|e| StorageError::Core(CoreError::InvalidQuery(e)))?;
            check_summary_target_name(db, collection)?;

            let mut meta = self.get_collection(db, collection)?;
            let read = meta.clone();
            if history(&meta)? {
                return Ok(meta);
            }
            if by
                .stamp()
                .is_some_and(|incoming| meta.summary_changed.is_some_and(|c| c >= incoming))
            {
                return Ok(meta);
            }

            let shadow = summary_meta::shadow_name(collection);
            meta.summary = Some(config.clone());
            let txn = self.begin_write(WriterHolder::Ddl)?;
            let created = match by {
                SummaryConfigured::Locally => Some(self.create_collection_in_txn(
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
                SummaryConfigured::FromEntry(stamp) => Some(self.create_collection_in_txn(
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
                SummaryConfigured::FromSnapshot { .. } | SummaryConfigured::Swept(_) => None,
            };
            if let SummaryConfigured::FromEntry(stamp) = by {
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
                Some(Ok(crate::engine::InTxn::Exists | crate::engine::InTxn::History)) | None => {
                    None
                }
                Some(Err(e)) => {
                    txn.abort()?;
                    return Err(e);
                }
            };
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                continue;
            }
            let stamp = match by {
                SummaryConfigured::Locally => Some(self.next_stamp_above(meta.summary_changed)),
                other => other.stamp(),
            };
            meta.summary_changed = stamp;
            crate::Engine::put_collection_meta(&txn, &meta)?;

            let logged = if log {
                let entry = crate::engine::ddl_entry(
                    stamp.expect("a local change mints its stamp"),
                    kimmy_core::OpKind::ConfigureSummaries,
                    meta.id,
                    &kimmy_core::SummarySet {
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
            let published: Vec<_> = shadow_entry.into_iter().chain(logged).collect();
            if !published.is_empty() {
                self.publish(published);
            }

            info!(db, collection, shadow = %shadow, "configured summary shadow");
            return Ok(meta);
        }
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// Turn off LLM-maintained summaries, optionally discarding `{collection}.__summaries`
    /// (and `{collection}.__summaries.__vectors` if present).
    pub fn disable_summaries(
        &self,
        db: &str,
        collection: &str,
        drop_summaries: bool,
    ) -> Result<bool> {
        Ok(self.disable_summaries_reporting(db, collection, drop_summaries)?.disabled)
    }

    /// [`Self::disable_summaries`], reporting both whether the configuration was turned off and
    /// whether the summary shadow was dropped.
    pub fn disable_summaries_reporting(
        &self,
        db: &str,
        collection: &str,
        drop_summaries: bool,
    ) -> Result<SummariesOff> {
        CoreError::refuse_stage_name(collection)?; // Guard 1
        check_summary_target_name(db, collection)?; // Guards 2 & 3
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // Guard 4
        self.refuse_summaries_on_a_swapped_name(db, collection, "removed from")?; // Guard 5
        let off = self.disable_summaries_inner(
            db,
            collection,
            drop_summaries,
            SummaryConfigured::Locally,
            &|_| Ok(false),
        )?;
        if off.disabled || !drop_summaries {
            return Ok(off);
        }
        let dropped_summaries = self.drop_leftover_summary_shadow(db, collection)?;
        Ok(SummariesOff { disabled: false, dropped_summaries })
    }

    fn drop_leftover_summary_shadow(&self, db: &str, collection: &str) -> Result<bool> {
        let shadow = summary_meta::shadow_name(collection);
        let txn = self.begin_write(WriterHolder::Ddl)?;
        let off = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            match collections.get((db, collection))? {
                Some(raw) => {
                    let parent: CollectionMeta = crate::codec::from_row(raw.value())?;
                    parent.summary.is_none()
                }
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

    pub(crate) fn disable_summaries_inner(
        &self,
        db: &str,
        collection: &str,
        drop_summaries: bool,
        by: SummaryConfigured,
        history: &dyn Fn(&CollectionMeta) -> Result<bool>,
    ) -> Result<SummariesOff> {
        let log = matches!(by, SummaryConfigured::Locally);
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            let mut meta = self.get_collection(db, collection)?;
            let read = meta.clone();
            if history(&meta)? {
                return Ok(SummariesOff { disabled: false, dropped_summaries: false });
            }
            let swept = matches!(by, SummaryConfigured::Swept(_));
            if by.stamp().is_some_and(|incoming| {
                meta.summary_changed
                    .is_some_and(|c| if swept { c > incoming } else { c >= incoming })
            }) {
                return Ok(SummariesOff { disabled: false, dropped_summaries: false });
            }
            let already_off = meta.summary.is_none();
            if already_off && by.stamp().is_none() && !log {
                return Ok(SummariesOff { disabled: false, dropped_summaries: false });
            }

            meta.summary = None;
            let txn = self.begin_write(WriterHolder::Ddl)?;
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                continue;
            }
            let stamp = match by {
                SummaryConfigured::Locally => Some(self.next_stamp_above(meta.summary_changed)),
                other => other.stamp(),
            };
            meta.summary_changed = stamp;
            crate::Engine::put_collection_meta(&txn, &meta)?;

            let logged = if log {
                let entry = crate::engine::ddl_entry(
                    stamp.expect("a local change mints its stamp"),
                    kimmy_core::OpKind::ConfigureSummaries,
                    meta.id,
                    &kimmy_core::SummarySet {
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
            let shadow_name = summary_meta::shadow_name(collection);
            let shadow = if drop_summaries && !already_off {
                match self.bury_in_txn(
                    &txn,
                    db,
                    &shadow_name,
                    None,
                    crate::ended_marks::Cause::Drop,
                ) {
                    Ok(burial) => burial,
                    Err(e) => {
                        txn.abort()?;
                        return Err(e);
                    }
                }
            } else {
                None
            };
            txn.commit()?;
            if let Some(entry) = logged {
                self.publish(vec![entry]);
            }
            let dropped_summaries = shadow.is_some();
            if let Some(burial) = shadow {
                self.finish_burial(db, &shadow_name, burial);
            }
            if already_off {
                return Ok(SummariesOff { disabled: false, dropped_summaries: false });
            }
            info!(db, collection, drop_summaries, "disabled summary shadow");
            return Ok(SummariesOff { disabled: true, dropped_summaries });
        }
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// The shadow collection holding a collection's summaries, if summaries are enabled.
    pub fn summary_collection(&self, db: &str, collection: &str) -> Result<Option<CollectionMeta>> {
        let meta = self.get_collection(db, collection)?;
        if meta.summary.is_none() {
            return Ok(None);
        }
        Ok(Some(self.get_collection(db, &summary_meta::shadow_name(collection))?))
    }

    /// Collections in a database that have LLM summaries enabled (never including shadows).
    pub fn summary_enabled_collections(&self, db: &str) -> Result<Vec<CollectionMeta>> {
        Ok(self
            .list_collections(db)?
            .into_iter()
            .filter(|c| c.summary.is_some() && !summary_meta::is_any_shadow(&c.name))
            .collect())
    }

    /// Iterate over every live document in `coll`, yielding `(doc_id, encoded_key, record_view, doc)`.
    ///
    /// `RecordView` exposes `stamp`, `MergePolicy::Field` loss-free state hash (`state`), and full
    /// `origins` version vector so the summary coverage engine can compute exact `live_digest::term_of`
    /// hashes and `origins`-complete coverage predicates for both merge policies.
    pub fn for_each_doc_view<F>(
        &self,
        coll: &CollectionMeta,
        scope: WalkScope,
        mut f: F,
    ) -> Result<()>
    where
        F: FnMut(DocId, Vec<u8>, RecordView, Document) -> Result<bool>,
    {
        let txn = self.db().begin_read()?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        for entry in docs.range(doc_range_after(coll.id, None))? {
            let (key, value) = entry?;
            let raw = value.value();
            let view = codec::doc_record_view(raw)?;
            if !view.live {
                continue;
            }
            let record = codec::decode_doc_record(raw)?;
            let doc = kimmy_core::document_of_body(&record.body)?;
            let id = extract_id(&doc)?;
            if !f(id, key.value().1.to_vec(), view, doc)? {
                break;
            }
        }
        Ok(())
    }

    /// Atomically commit a summary document into `{collection}.__summaries` under
    /// [`WriterHolder::Summary`], aborting if any of the four pre-commit guards fail:
    /// 1. Standing `source_meta` exists with matching `(id, created)`.
    /// 2. `source_meta.summary` has matching `config_fingerprint`.
    /// 3. Standing `shadow_meta` exists with matching `(id, created)`.
    /// 4. Standing `S_now` concurrency guard using `expected_standing_stamp` (the live standing
    ///    summary stamp observed before calling the LLM, or `None` if absent):
    ///    - When `standing_stamp == expected_standing_stamp`: skip only if writing `"current"`
    ///      over an already-`"current"` summary with matching fingerprint and equal `sourceDigest`
    ///      (so delete/TTL/`group_by`-move full recompactions where `new_vv < now_vv` and
    ///      `"current" -> "stale"/"error"` transitions preserving `coverage` commit cleanly).
    ///    - When `standing_stamp != expected_standing_stamp`: skip if the incoming write is not
    ///      `"current"` (never clobber a newer summary with a stale `"stale"`/`"error"` write),
    ///      or if standing `S_now` is `"current"` with matching fingerprint and either equal
    ///      `sourceDigest` or a `versionVector` that strictly dominates `new_vv`.
    #[allow(clippy::too_many_arguments)]
    pub fn put_summary_if_current(
        &self,
        db: &str,
        collection: &str,
        guard: &SummaryGuard,
        group_id: &DocId,
        expected_standing_stamp: Option<Stamp>,
        doc: Document,
        new_source_digest: &str,
        new_vv: &VersionVector,
    ) -> Result<SummaryWriteOutcome> {
        if self.caps_apply() {
            kimmy_core::limits::check_id(group_id)?;
        }
        let key = doc_key(group_id)?;
        let fp_hex = format!("{:016x}", guard.config_fingerprint);
        let is_current_write = doc.get_str("status").ok() == Some("current");
        let txn = self.begin_write(WriterHolder::Summary)?;
        let Some(shadow_meta) = verify_guard_in_txn(&txn, db, collection, guard)? else {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        };

        // Guard 4: inspect standing S_now inside the write transaction.
        let skip = {
            let docs = txn.open_table(tables::DOCS)?;
            match docs.get((shadow_meta.id.0, key.as_slice()))? {
                Some(raw) => {
                    let record = codec::decode_doc_record(raw.value())?;
                    let standing_stamp = (!record.deleted).then_some(record.stamp);
                    let (standing_is_current_with_fp, same_digest, dominated) = if !record.deleted
                        && let Ok(s_now) = bson::deserialize_from_slice::<Document>(&record.body)
                        && s_now.get_str("configFingerprint").ok() == Some(fp_hex.as_str())
                        && s_now.get_str("status").ok() == Some("current")
                    {
                        let cov = s_now.get_document("coverage").ok();
                        let same_digest = cov.and_then(|c| c.get_str("sourceDigest").ok())
                            == Some(new_source_digest);
                        let dominated = cov
                            .and_then(|c| c.get_document("versionVector").ok())
                            .and_then(parse_coverage_vv)
                            .is_some_and(|now_vv| vv_strictly_dominates(&now_vv, new_vv));
                        (true, same_digest, dominated)
                    } else {
                        (false, false, false)
                    };
                    if standing_stamp == expected_standing_stamp {
                        is_current_write && standing_is_current_with_fp && same_digest
                    } else {
                        !is_current_write
                            || (standing_is_current_with_fp && (same_digest || dominated))
                    }
                }
                None => expected_standing_stamp.is_some() && !is_current_write,
            }
        };
        if skip {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        }

        let (_, entry) =
            self.replace_in_txn(&txn, &shadow_meta, group_id, doc, true, Condition::default())?;
        let Some(entry) = entry else {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        };
        let stamp = entry.stamp;
        txn.commit()?;
        self.publish(vec![entry]);
        Ok(SummaryWriteOutcome::Committed(stamp))
    }

    /// Atomically delete an empty group's summary document from `{collection}.__summaries` under
    /// [`WriterHolder::Summary`], aborting if any of the four pre-commit guards fail:
    /// 1. Standing `source_meta` exists with matching `(id, created)`.
    /// 2. `source_meta.summary` has matching `config_fingerprint`.
    /// 3. Standing `shadow_meta` exists with matching `(id, created)`.
    /// 4. Standing `S_now` is still live with `stamp == expected_summary_stamp` and (when given)
    ///    `coverage.sourceDigest == expected_summary_digest`, preventing a delete from racing a
    ///    concurrently committed summary for a newly arrived document.
    pub fn delete_summary_if_current(
        &self,
        db: &str,
        collection: &str,
        guard: &SummaryGuard,
        group_id: &DocId,
        expected_summary_stamp: Stamp,
        expected_summary_digest: Option<&str>,
    ) -> Result<SummaryWriteOutcome> {
        let key = doc_key(group_id)?;
        let txn = self.begin_write(WriterHolder::Summary)?;
        let Some(shadow_meta) = verify_guard_in_txn(&txn, db, collection, guard)? else {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        };

        // Guard 4 (NIT-1): verify standing S_now still matches the observed stamp/digest.
        let still_matches = {
            let docs = txn.open_table(tables::DOCS)?;
            match docs.get((shadow_meta.id.0, key.as_slice()))? {
                Some(raw) => {
                    let record = codec::decode_doc_record(raw.value())?;
                    if record.deleted || record.stamp != expected_summary_stamp {
                        false
                    } else if let Some(expected_digest) = expected_summary_digest {
                        bson::deserialize_from_slice::<Document>(&record.body)
                            .ok()
                            .and_then(|s_now| {
                                s_now
                                    .get_document("coverage")
                                    .ok()
                                    .and_then(|c| c.get_str("sourceDigest").ok())
                                    .map(|d| d == expected_digest)
                            })
                            .unwrap_or(false)
                    } else {
                        true
                    }
                }
                None => false,
            }
        };
        if !still_matches {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        }

        let entry = self.delete_in_txn(&txn, &shadow_meta, group_id, None, |_, _| Ok(true))?;
        let Some(entry) = entry else {
            txn.abort()?;
            return Ok(SummaryWriteOutcome::Skipped);
        };
        let stamp = entry.stamp;
        txn.commit()?;
        self.publish(vec![entry]);
        Ok(SummaryWriteOutcome::Committed(stamp))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{Engine, PairedShadows};
    use crate::snapshot::SnapshotProgress;
    use bson::doc;
    use kimmy_core::{
        ChunkConfig, MergePolicy, NodeId, OpKind, OplogEntry, ProviderConfig,
        SummaryCompactionConfig, SummaryProviderConfig, ValidationAction, ValidationLevel,
        ValidatorSpec, VectorConfig,
    };

    fn test_engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    fn sample_summary_config(instructions: &str) -> SummaryConfig {
        SummaryConfig {
            group_by: Some("tenantId".into()),
            order_by: Some("ts".into()),
            fields: Some(vec!["title".into(), "body".into()]),
            instructions: Some(instructions.into()),
            output_schema: Some(doc! {
                "type": "object",
                "properties": {
                    "summary": { "type": "string" }
                },
                "required": ["summary"]
            }),
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: Some(1_000),
            },
            compaction: SummaryCompactionConfig::default(),
        }
    }

    fn openai_vector_config() -> VectorConfig {
        VectorConfig {
            fields: vec!["summary".into()],
            dim: 4,
            metric: kimmy_core::Metric::Cosine,
            provider: ProviderConfig::OpenAi {
                model: "text-embedding-3-small".into(),
                endpoint: None,
                api_key_env: "OPENAI_API_KEY".into(),
                dimensions: Some(4),
            },
            chunk: ChunkConfig::default(),
            document_prefix: None,
            query_prefix: None,
        }
    }

    fn byo_vector_config() -> VectorConfig {
        VectorConfig {
            fields: vec!["summary".into()],
            dim: 4,
            metric: kimmy_core::Metric::Cosine,
            provider: ProviderConfig::Byo {},
            chunk: ChunkConfig::default(),
            document_prefix: None,
            query_prefix: None,
        }
    }

    #[test]
    fn oplog_tag_20_configure_summaries_round_trip() {
        let stamp =
            Stamp::new(Hlc::new(10_000, 1), NodeId::from_bytes([7; 16]), kimmy_core::Epoch::ZERO);
        let coll_id = CollectionId::derive("app", "orders");
        for cfg in [Some(sample_summary_config("Summarize orders.")), None] {
            let body = bson::serialize_to_vec(&kimmy_core::SummarySet {
                db: "app".into(),
                collection: "orders".into(),
                config: cfg.clone(),
            })
            .unwrap();
            let entry = OplogEntry {
                stamp,
                kind: OpKind::ConfigureSummaries,
                collection: coll_id,
                doc_id: None,
                body: Some(body),
                meta: None,
            };
            let key = codec::oplog_key(&stamp);
            let value = codec::encode_oplog_entry(&entry);
            assert_eq!(value[1], 20, "ConfigureSummaries must encode as oplog tag 20");
            let decoded = codec::decode_oplog_entry(&key, &value).unwrap();
            assert_eq!(decoded, entry);
            let round: kimmy_core::SummarySet =
                bson::deserialize_from_slice(decoded.body.as_deref().unwrap()).unwrap();
            assert_eq!(round.config, cfg);
        }
    }

    #[test]
    fn configure_summaries_all_five_ddl_guards_and_nested_shadow_rules() {
        let (engine, _dir) = test_engine();
        engine.create_collection("app", "orders").unwrap();
        let cfg = sample_summary_config("Summarize orders.");

        // Guard 1: stage name refused first (even when stage does not exist).
        let err = engine.configure_summaries("app", "orders.__stg.a1", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::StageCollection { .. })), "{err:?}");

        // Guard 2: system DB and system collections refused (even when physically created).
        engine.create_system_collection("__kimmy", "__users").unwrap();
        let err = engine.configure_summaries("__kimmy", "__users", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidName { .. })), "{err:?}");
        let err = engine.configure_summaries("app", "__sys", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidName { .. })), "{err:?}");

        // Guard 3: shadow-of-shadow refused on .__vectors, .__summaries, .__summaries.__vectors.
        engine.configure_vectors("app", "orders", openai_vector_config()).unwrap();
        let err = engine.configure_summaries("app", "orders.__vectors", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidName { .. })), "{err:?}");

        engine.configure_summaries("app", "orders", cfg.clone()).unwrap();
        let err = engine.configure_summaries("app", "orders.__summaries", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidName { .. })), "{err:?}");

        // NIT-2: byo vectors refused on .__summaries; server-side vectors accepted.
        let err =
            engine.configure_vectors("app", "orders.__summaries", byo_vector_config()).unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidQuery(_))), "{err:?}");
        engine.configure_vectors("app", "orders.__summaries", openai_vector_config()).unwrap();
        assert!(engine.get_collection("app", "orders.__summaries.__vectors").is_ok());
        let err = engine
            .configure_summaries("app", "orders.__summaries.__vectors", cfg.clone())
            .unwrap_err();
        assert!(matches!(err, StorageError::Core(CoreError::InvalidName { .. })), "{err:?}");

        // set_validator refused on .__summaries and .__summaries.__vectors.
        let validator = ValidatorSpec {
            schema: doc! { "bsonType": "object" },
            level: ValidationLevel::Strict,
            action: ValidationAction::Error,
        };
        assert!(matches!(
            engine.set_validator("app", "orders.__summaries", Some(validator.clone())),
            Err(StorageError::Core(CoreError::InvalidName { .. }))
        ));
        assert!(matches!(
            engine.set_validator("app", "orders.__summaries.__vectors", Some(validator)),
            Err(StorageError::Core(CoreError::InvalidName { .. }))
        ));

        // $out create_stage into summarized collection refused with OutTargetHasSummaries (NIT-2).
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        let err = engine
            .create_stage("app", "orders.__stg.s1", MergePolicy::Document, deadline)
            .unwrap_err();
        assert!(matches!(err, StorageError::OutTargetHasSummaries { .. }), "{err:?}");

        // $out bind_out_stage into a collection that gained summaries mid-flight is refused
        // with OutTargetHasSummaries, and an in-flight stage blocks configure_summaries with SwapInFlight.
        engine.create_collection("app", "items").unwrap();
        let stage =
            engine.create_stage("app", "items.__stg.s1", MergePolicy::Document, deadline).unwrap();
        let err = engine.configure_summaries("app", "items", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::SwapInFlight { .. }), "{err:?}");

        // Bind the stage to make `items` a swapped name, then verify SwappedNameKeepsNoSummaries.
        engine.bind_out_stage_raw_for_test("app", "items", &stage.name, true).unwrap();
        let err = engine.configure_summaries("app", "items", cfg.clone()).unwrap_err();
        assert!(matches!(err, StorageError::SwappedNameKeepsNoSummaries { .. }), "{err:?}");

        // Also exercise bind_out_stage OutTargetHasSummaries when target gains summaries after stage creation
        // via internal configure_summaries_inner (simulating a concurrent peer DDL arriving before bind).
        engine.create_collection("app", "race").unwrap();
        let race_stage =
            engine.create_stage("app", "race.__stg.s1", MergePolicy::Document, deadline).unwrap();
        let peer_stamp = Stamp::new(
            Hlc::new(crate::physical_now_ms() + 10, 0),
            NodeId::from_bytes([9; 16]),
            kimmy_core::Epoch::ZERO,
        );
        engine
            .configure_summaries_inner(
                "app",
                "race",
                cfg,
                SummaryConfigured::FromEntry(peer_stamp),
                &|_| Ok(false),
            )
            .unwrap();
        let err =
            engine.bind_out_stage_raw_for_test("app", "race", &race_stage.name, true).unwrap_err();
        assert!(matches!(err, StorageError::OutTargetHasSummaries { .. }), "{err:?}");
    }

    #[test]
    fn cascading_burial_paired_shadows_and_disable_summaries_lifecycle() {
        let (engine, _dir) = test_engine();
        engine.create_collection("app", "orders").unwrap();
        engine.configure_vectors("app", "orders", openai_vector_config()).unwrap();
        engine.configure_summaries("app", "orders", sample_summary_config("Summarize.")).unwrap();
        engine.configure_vectors("app", "orders.__summaries", openai_vector_config()).unwrap();

        // PairedShadows::Hidden hides all three paired shadows.
        let hidden: Vec<String> = engine
            .collections(PairedShadows::Hidden)
            .unwrap()
            .into_iter()
            .filter(|c| c.db == "app")
            .map(|c| c.name)
            .collect();
        assert_eq!(hidden, vec!["orders".to_string()]);
        assert_eq!(engine.summary_enabled_collections("app").unwrap().len(), 1);
        assert_eq!(
            engine.summary_collection("app", "orders").unwrap().unwrap().name,
            "orders.__summaries"
        );

        // disable_summaries(drop_summaries=false) keeps both .__summaries and .__summaries.__vectors.
        let off = engine.disable_summaries_reporting("app", "orders", false).unwrap();
        assert_eq!(off, SummariesOff { disabled: true, dropped_summaries: false });
        assert!(engine.get_collection("app", "orders.__summaries").is_ok());
        assert!(engine.get_collection("app", "orders.__summaries.__vectors").is_ok());
        assert!(engine.summary_collection("app", "orders").unwrap().is_none());

        // `PairedShadows::Hidden` (ADR-138) hides any shadow whose parent collection is present,
        // even when summaries are disabled with `drop_summaries = false`; `all_collections` still
        // includes both kept shadows.
        let hidden_after: Vec<String> = engine
            .collections(PairedShadows::Hidden)
            .unwrap()
            .into_iter()
            .filter(|c| c.db == "app")
            .map(|c| c.name)
            .collect();
        assert_eq!(hidden_after, vec!["orders".to_string()]);

        // Re-calling disable_summaries_reporting(drop_summaries=true) drops the leftover shadow
        // and cascades to .__summaries.__vectors.
        let off2 = engine.disable_summaries_reporting("app", "orders", true).unwrap();
        assert_eq!(off2, SummariesOff { disabled: false, dropped_summaries: true });
        assert!(engine.get_collection("app", "orders.__summaries").is_err());
        assert!(engine.get_collection("app", "orders.__summaries.__vectors").is_err());

        // Re-enable summaries + nested vectors, then drop base collection -> cascades all 3 shadows.
        engine
            .configure_summaries("app", "orders", sample_summary_config("Summarize v2."))
            .unwrap();
        engine.configure_vectors("app", "orders.__summaries", openai_vector_config()).unwrap();
        assert!(engine.drop_collection("app", "orders").unwrap());
        assert!(engine.get_collection("app", "orders").is_err());
        assert!(engine.get_collection("app", "orders.__vectors").is_err());
        assert!(engine.get_collection("app", "orders.__summaries").is_err());
        assert!(engine.get_collection("app", "orders.__summaries.__vectors").is_err());

        // Also test 3-tier drop_database cascade.
        engine.create_collection("db2", "notes").unwrap();
        engine.configure_vectors("db2", "notes", openai_vector_config()).unwrap();
        engine
            .configure_summaries("db2", "notes", sample_summary_config("Summarize notes."))
            .unwrap();
        engine.configure_vectors("db2", "notes.__summaries", openai_vector_config()).unwrap();
        engine.drop_database("db2").unwrap();
        assert!(engine.list_collections("db2").unwrap().is_empty());
    }

    #[test]
    fn for_each_doc_view_exposes_field_state_and_document_origins() {
        let (engine, _dir) = test_engine();
        let doc_coll = engine
            .create_collection_with_policy("app", "doc_pol", MergePolicy::Document, None)
            .unwrap();
        let field_coll = engine
            .create_collection_with_policy("app", "field_pol", MergePolicy::Field, None)
            .unwrap();
        engine.insert(&doc_coll, doc! { "_id": "d1", "a": 1 }).unwrap();
        engine.insert(&field_coll, doc! { "_id": "f1", "a": 1, "b": "x" }).unwrap();

        let mut doc_views = Vec::new();
        engine
            .for_each_doc_view(&doc_coll, WalkScope::Request, |id, _key, view, doc| {
                doc_views.push((id, view, doc));
                Ok(true)
            })
            .unwrap();
        assert_eq!(doc_views.len(), 1);
        assert!(doc_views[0].1.live);
        assert!(doc_views[0].1.state.is_none());
        assert!(
            doc_views[0].1.origins.is_empty(),
            "Document merge policy carries no per-field origins vector (stamp is the sole stamp)"
        );

        let mut field_views = Vec::new();
        engine
            .for_each_doc_view(&field_coll, WalkScope::Request, |id, _key, view, doc| {
                field_views.push((id, view, doc));
                Ok(true)
            })
            .unwrap();
        assert_eq!(field_views.len(), 1);
        assert!(field_views[0].1.live);
        assert!(field_views[0].1.state.is_some(), "Field merge policy must expose state hash");
        assert!(!field_views[0].1.origins.is_empty());
    }

    #[test]
    fn put_and_delete_summary_if_current_race_guards_and_nit1() {
        let (engine, _dir) = test_engine();
        engine.create_collection("app", "orders").unwrap();
        let cfg = sample_summary_config("Summarize orders.");
        let src = engine.configure_summaries("app", "orders", cfg.clone()).unwrap();
        let shadow = engine.summary_collection("app", "orders").unwrap().unwrap();
        let guard = SummaryGuard::from_metas(&src, &shadow).unwrap();
        let gid = DocId::String("tenant-a".into());
        let fp_hex = cfg.fingerprint_hex();

        let origin = Origin::new(NodeId::from_bytes([1; 16]), kimmy_core::Epoch::ZERO);
        let mut vv1 = VersionVector::new();
        vv1.insert(origin, Hlc::new(1_000, 0));
        let mut vv2 = VersionVector::new();
        vv2.insert(origin, Hlc::new(2_000, 0));

        let make_doc = |status: &str, digest: &str, vv: &VersionVector| {
            doc! {
                "_id": "tenant-a",
                "status": status,
                "configFingerprint": &fp_hex,
                "coverage": {
                    "sourceDigest": digest,
                    "versionVector": format_coverage_vv(vv),
                },
                "data": { "summary": "ok" }
            }
        };

        // 1. Happy path commits when absent (`expected_standing_stamp = None`).
        let s1 = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                None,
                make_doc("current", "d1", &vv1),
                "d1",
                &vv1,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => panic!("expected initial commit"),
        };

        // 2. Duplicate `"current"` digest while current -> Skipped (whether expected matches or not).
        assert_eq!(
            engine
                .put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &gid,
                    Some(s1),
                    make_doc("current", "d1", &vv2),
                    "d1",
                    &vv2
                )
                .unwrap(),
            SummaryWriteOutcome::Skipped
        );

        // 3. Advance to vv2 with digest d2 -> Committed.
        let s2 = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                Some(s1),
                make_doc("current", "d2", &vv2),
                "d2",
                &vv2,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => panic!("expected newer vv commit"),
        };
        assert!(s2 > s1);

        // 4a. Stale concurrent write (`expected = Some(s1)`, standing = `Some(s2)`) with
        // dominated vv1 -> Skipped because standing vv2 strictly dominates vv1.
        assert_eq!(
            engine
                .put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &gid,
                    Some(s1),
                    make_doc("current", "d3", &vv1),
                    "d3",
                    &vv1
                )
                .unwrap(),
            SummaryWriteOutcome::Skipped
        );

        // 4b. MUST-1: Delete/TTL/`group_by`-move full recompaction where `new_vv` (`vv1`) is
        // strictly dominated by standing `now_vv` (`vv2`), observing standing `Some(s2)` -> MUST commit!
        let s_recomp = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                Some(s2),
                make_doc("current", "d_after_delete", &vv1),
                "d_after_delete",
                &vv1,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => {
                panic!("delete-induced full recompaction with matching standing stamp must commit")
            }
        };
        assert!(s_recomp > s2);

        // 4c. MUST-1: `"current" -> "stale"` and `"current" -> "error"` transitions preserving
        // `coverage.sourceDigest` MUST commit when `expected_standing_stamp` matches, and MUST skip
        // if another summary landed concurrently (`expected_standing_stamp != standing_stamp`).
        assert_eq!(
            engine
                .put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &gid,
                    Some(s2), // stale stamp: s_recomp already landed!
                    make_doc("error", "d_after_delete", &vv1),
                    "d_after_delete",
                    &vv1,
                )
                .unwrap(),
            SummaryWriteOutcome::Skipped,
            "stale concurrent error write must not clobber newer standing summary"
        );
        let s_stale = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                Some(s_recomp),
                make_doc("stale", "d_after_delete", &vv1),
                "d_after_delete",
                &vv1,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => {
                panic!("current -> stale preserving coverage.sourceDigest must commit")
            }
        };
        let s_err = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                Some(s_stale),
                make_doc("error", "d_after_delete", &vv1),
                "d_after_delete",
                &vv1,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => {
                panic!("stale -> error preserving coverage.sourceDigest must commit")
            }
        };
        // Restore to current at s_cur with d2/vv2 for delete_summary_if_current tests below.
        let s_cur = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                Some(s_err),
                make_doc("current", "d2", &vv2),
                "d2",
                &vv2,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => panic!("expected recovery to current"),
        };

        // 4d. SHOULD-2: oversized group_id is refused by ADR-250 cap check before acquiring writer.
        let oversized_id = DocId::String("x".repeat(kimmy_core::limits::MAX_ID_BYTES + 1));
        assert!(
            matches!(
                engine.put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &oversized_id,
                    None,
                    make_doc("current", "d_big", &vv2),
                    "d_big",
                    &vv2,
                ),
                Err(StorageError::Core(CoreError::IdTooLarge { .. }))
            ),
            "oversized group_id must be refused by check_id"
        );

        // 5. NIT-1 delete_summary_if_current guards: stale stamp or wrong digest must skip!
        assert_eq!(
            engine
                .delete_summary_if_current("app", "orders", &guard, &gid, s1, Some("d2"))
                .unwrap(),
            SummaryWriteOutcome::Skipped,
            "stale stamp must not delete newly committed summary"
        );
        assert_eq!(
            engine
                .delete_summary_if_current("app", "orders", &guard, &gid, s_cur, Some("d1"))
                .unwrap(),
            SummaryWriteOutcome::Skipped,
            "mismatched digest must not delete standing summary"
        );
        // Matching stamp & digest deletes cleanly.
        assert!(matches!(
            engine
                .delete_summary_if_current("app", "orders", &guard, &gid, s_cur, Some("d2"))
                .unwrap(),
            SummaryWriteOutcome::Committed(_)
        ));
        assert!(engine.get(&shadow, &gid).unwrap().is_none());

        // 6. Re-commit then verify config change invalidates old guard.
        let s3 = match engine
            .put_summary_if_current(
                "app",
                "orders",
                &guard,
                &gid,
                None,
                make_doc("current", "d4", &vv2),
                "d4",
                &vv2,
            )
            .unwrap()
        {
            SummaryWriteOutcome::Committed(s) => s,
            SummaryWriteOutcome::Skipped => panic!("expected commit after delete"),
        };
        let cfg2 = sample_summary_config("Different prompt.");
        engine.configure_summaries("app", "orders", cfg2).unwrap();
        assert_eq!(
            engine
                .put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &gid,
                    Some(s3),
                    make_doc("current", "d5", &vv2),
                    "d5",
                    &vv2
                )
                .unwrap(),
            SummaryWriteOutcome::Skipped,
            "stale config fingerprint must skip"
        );
        assert_eq!(
            engine
                .delete_summary_if_current("app", "orders", &guard, &gid, s3, Some("d4"))
                .unwrap(),
            SummaryWriteOutcome::Skipped
        );

        // 7. Drop and recreate source with identical original config -> old guard still skipped
        // because source_created changed!
        engine.drop_collection("app", "orders").unwrap();
        engine.finish_purges_now().unwrap();
        engine.create_collection("app", "orders").unwrap();
        let recreated = engine.configure_summaries("app", "orders", cfg).unwrap();
        assert_ne!(recreated.created, src.created);
        assert_eq!(
            engine
                .put_summary_if_current(
                    "app",
                    "orders",
                    &guard,
                    &gid,
                    None,
                    make_doc("current", "d6", &vv2),
                    "d6",
                    &vv2
                )
                .unwrap(),
            SummaryWriteOutcome::Skipped,
            "drop+recreate with identical config must invalidate old guard"
        );
    }

    #[test]
    fn swapped_name_refuses_replicated_summary_shadows_and_marks_compacted_burial() {
        let (engine, _dir) = test_engine();
        engine.create_collection("app", "items").unwrap();
        let deadline = Hlc::new(crate::physical_now_ms() + 60_000, 0);
        let stage =
            engine.create_stage("app", "items.__stg.s1", MergePolicy::Document, deadline).unwrap();
        let bound_stamp =
            engine.bind_out_stage_raw_for_test("app", "items", &stage.name, true).unwrap();

        // MUST-2a: Replicated creation of `items.__summaries` or `items.__summaries.__vectors`
        // for a swapped logical name must be treated as history and NOT create an orphan shadow.
        let peer_origin = NodeId::from_bytes([8; 16]);
        for (i, shadow_name) in
            ["items.__summaries", "items.__summaries.__vectors"].into_iter().enumerate()
        {
            let stamp = Stamp::new(
                Hlc::new(bound_stamp.hlc.wall_ms + 10 + i as u64, 0),
                peer_origin,
                kimmy_core::Epoch::ZERO,
            );
            let body = bson::serialize_to_vec(&kimmy_core::CollectionCreate {
                db: "app".into(),
                name: shadow_name.into(),
                merge_policy: MergePolicy::Document,
                join_retention_ms: None,
                loss_limits: None,
                validator: None,
                validator_changed: None,
                indexes: Vec::new(),
                stage: None,
                append_only: false,
            })
            .unwrap();
            let entry = OplogEntry {
                stamp,
                kind: OpKind::CreateCollection,
                collection: CollectionId::derive("app", shadow_name),
                doc_id: None,
                body: Some(body),
                meta: None,
            };
            engine.apply_batch(&[entry]).unwrap();
            assert!(
                engine.get_collection("app", shadow_name).is_err(),
                "replicated shadow {shadow_name} must not be created for a swapped base name"
            );
        }

        // MUST-2b: `is_compacted_buried_in_read` and `is_compacted_buried_in_write` must walk
        // `parent_chain` so `.__summaries` and `.__summaries.__vectors` see an ancestor's
        // `OUT_LATE_FROM` mark.
        let base_id = CollectionId::derive("app", "items");
        let summary_id = CollectionId::derive("app", "items.__summaries");
        let nested_id = CollectionId::derive("app", "items.__summaries.__vectors");
        let rtxn = engine.db().begin_read().unwrap();
        assert!(
            Engine::is_compacted_buried_in_read(&rtxn, "app", "items.__summaries", summary_id)
                .unwrap(),
            "read path must recognize summary shadow of compacted-buried swap physical"
        );
        assert!(
            Engine::is_compacted_buried_in_read(
                &rtxn,
                "app",
                "items.__summaries.__vectors",
                nested_id
            )
            .unwrap(),
            "read path must recognize nested vector shadow of compacted-buried swap physical"
        );
        drop(rtxn);

        let wtxn = engine.begin_write(WriterHolder::Ddl).unwrap();
        assert!(
            Engine::is_compacted_buried_in_write(&wtxn, "app", "items.__summaries", summary_id)
                .unwrap()
        );
        assert!(
            Engine::is_compacted_buried_in_write(
                &wtxn,
                "app",
                "items.__summaries.__vectors",
                nested_id
            )
            .unwrap()
        );
        // Sanity check: base_id itself has the late-from mark.
        assert!(crate::out_loss::has_late_from_write(&wtxn, base_id).unwrap());
        wtxn.abort().unwrap();
    }

    #[test]
    fn definition_digest_replication_snapshot_and_late_drop_for_summaries() {
        let (a, _dir_a) = test_engine();
        let (b, _dir_b) = test_engine();
        let (c, _dir_c) = test_engine();

        // 1. definition_digest changes on enable, update, and disable.
        let m0 = a.create_collection("app", "orders").unwrap();
        let d0 = crate::definition_digest::definition_digest(&m0);
        let cfg1 = sample_summary_config("Prompt 1");
        let m1 = a.configure_summaries("app", "orders", cfg1.clone()).unwrap();
        let d1 = crate::definition_digest::definition_digest(&m1);
        assert_ne!(d0, d1);
        let cfg2 = sample_summary_config("Prompt 2");
        let m2 = a.configure_summaries("app", "orders", cfg2.clone()).unwrap();
        let d2 = crate::definition_digest::definition_digest(&m2);
        assert_ne!(d1, d2);
        a.disable_summaries("app", "orders", false).unwrap();
        let m3 = a.get_collection("app", "orders").unwrap();
        let d3 = crate::definition_digest::definition_digest(&m3);
        assert_ne!(d2, d3);
        assert_eq!(d0, d3, "disabling summaries restores the original digest");

        // Re-enable for replication & snapshot checks.
        let m4 = a.configure_summaries("app", "orders", cfg2.clone()).unwrap();

        // 2. Replicate A's oplog to B and verify B receives summary config and shadow.
        let entries = a.serve_entries_to_peer(Hlc::ZERO, 1_000, None, &[], None).unwrap().entries;
        b.apply_batch(&entries).unwrap();
        let b_meta = b.get_collection("app", "orders").unwrap();
        assert_eq!(b_meta.summary, Some(cfg2.clone()));
        assert_eq!(b_meta.summary_changed, m4.summary_changed);
        assert!(b.get_collection("app", "orders.__summaries").is_ok());

        // 3. Snapshot page scoped to `orders` from A carries summary & summary_changed;
        // applying to C restores it and reports orders.__summaries in shadows_missing.
        let page = a.snapshot_page(None, Some(m4.id)).unwrap();
        let state = page
            .collections
            .iter()
            .find(|c| c.db == "app" && c.name == "orders")
            .expect("orders in snapshot page");
        assert_eq!(state.summary, Some(cfg2.clone()));
        assert_eq!(state.summary_changed, m4.summary_changed);
        let mut progress = SnapshotProgress::of_collection(m4.id);
        let applied = c.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
        let summary_shadow_id = CollectionId::derive("app", "orders.__summaries");
        assert!(
            applied.shadows_missing.contains(&summary_shadow_id),
            "missing summary shadow must be flagged: {:?}",
            applied.shadows_missing
        );
        let c_meta = c.get_collection("app", "orders").unwrap();
        assert_eq!(c_meta.summary, Some(cfg2));
        assert_eq!(c_meta.summary_changed, m4.summary_changed);

        // 4. Late drop arriving at B after summary configuration sweeps summary off and buries shadow.
        a.configure_vectors("app", "orders.__summaries", openai_vector_config()).unwrap();
        a.drop_collection("app", "orders").unwrap();
        let all_a = a.serve_entries_to_peer(Hlc::ZERO, 1_000, None, &[], None).unwrap().entries;
        b.apply_batch(&all_a).unwrap();
        assert!(b.get_collection("app", "orders").is_err());
        assert!(b.get_collection("app", "orders.__summaries").is_err());
        assert!(b.get_collection("app", "orders.__summaries.__vectors").is_err());
    }
}
