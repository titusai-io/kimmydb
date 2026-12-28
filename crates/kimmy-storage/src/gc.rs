//! Retention: collecting oplog entries and tombstones that are past their age.
//!
//! Both tables grow monotonically until something removes from them. The oplog
//! gains an entry per mutation forever, and a delete leaves a tombstone rather
//! than removing a key. Retention was configurable long before it was enforced;
//! this is the enforcement.
//!
//! # The invariant that makes this safe
//!
//! **The newest oplog entry is never collected, whatever its age.**
//!
//! The logical clock is not persisted separately — it is resumed on startup
//! from the oplog tail ([`Engine::open`]). Collect the last entry and a restart
//! reads an empty oplog, resumes at [`Hlc::ZERO`], and begins minting stamps
//! *below* ones already on disk. Every subsequent write to an existing document
//! would then lose to its own older version under last-writer-wins, and lose
//! silently: no error, no log line, just an update that does not take.
//!
//! An idle node is exactly where this bites — no writes means every entry is
//! eventually older than the retention window, so the naive rule empties the
//! log precisely when nothing is happening to hide the damage.
//!
//! # What collection costs
//!
//! Collecting a tombstone gives up the ability to out-argue a *later-arriving,
//! older* delete-versus-insert: a partitioned peer that never saw the delete
//! can reintroduce the document. That is the documented reason
//! `tombstone_retention_secs` must exceed the longest partition you intend to
//! survive — see [Operations](../../../docs/operations.md).
//!
//! Collecting an oplog prefix expires resume tokens that point into it. Change
//! streams already handle that (`ResumeTokenExpired`, surfaced as HTTP 410), so
//! it is a contract, not a surprise.

use kimmy_core::{CollectionId, Hlc, OpKind};
use redb::{ReadableDatabase, ReadableTable};
use tracing::{debug, warn};

use crate::codec;
use crate::engine::{Engine, WriterHolder, physical_now_ms};
use crate::error::Result;
use crate::tables;
use crate::walk::{WalkScope, open_walk_table};

/// How long each kind of garbage is retained.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetentionPolicy {
    pub oplog_secs: u64,
    pub tombstone_secs: u64,
}

impl RetentionPolicy {
    pub const fn new(oplog_secs: u64, tombstone_secs: u64) -> Self {
        Self { oplog_secs, tombstone_secs }
    }
}

/// Oplog entries removed per write transaction of a retention pass.
///
/// Each chunk is one commit, and the writer is released between chunks, so
/// this bounds how long one pass can hold it at a stretch while a day's
/// worth of expired entries is collected in as many chunks as it takes
/// (ADR-151).
pub const OPLOG_COLLECT_CHUNK: usize = 1_000;

/// Documents the tombstone scan visits per pass, under a read transaction.
///
/// A pass over a table larger than this covers the rest on the passes that
/// follow, resuming where it stopped; a tombstone is collected within
/// `ceil(documents / budget)` passes of expiring. At the default interval
/// that is a few passes for a million documents, against a retention of a
/// day (ADR-151).
pub const TOMBSTONE_SCAN_BUDGET: usize = 100_000;

/// Tombstones removed per write transaction of a retention pass.
pub const TOMBSTONE_COLLECT_CHUNK: usize = 1_000;

/// A tombstone the scan found expired, as it was when seen.
struct ExpiredTombstone {
    collection: u64,
    key: Vec<u8>,
    stamp: kimmy_core::Stamp,
}

/// What one collection pass removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GcOutcome {
    pub oplog_removed: usize,
    pub tombstones_removed: usize,
}

impl GcOutcome {
    pub fn is_empty(&self) -> bool {
        self.oplog_removed == 0 && self.tombstones_removed == 0
    }
}

impl Engine {
    /// Run one retention pass against the current wall clock.
    pub fn collect_garbage(&self, policy: RetentionPolicy) -> Result<GcOutcome> {
        self.collect_garbage_at(physical_now_ms(), policy)
    }

    /// Run one retention pass as though it were `now_ms`.
    ///
    /// Taking the time as a parameter is what makes retention testable at all:
    /// the alternative is a test that sleeps for the retention window.
    pub fn collect_garbage_at(&self, now_ms: u64, policy: RetentionPolicy) -> Result<GcOutcome> {
        // Named, so a transaction this pass holds too long is reported
        // under it (ADR-151).
        let _span = tracing::info_span!("storage.retention").entered();
        let started = std::time::Instant::now();
        let tombstone_cutoff = cutoff(now_ms, policy.tombstone_secs);
        // Refresh the swap register carry gauge and evaluate quarter/half growth
        // warnings on the retention cadence so members that never serve a snapshot
        // or receive a scrape still warn when the register grows (ADR-272). A scrape
        // reads this value and does not measure, so this pass is what keeps it fresh.
        // First, ahead of every step that can fail the pass: a pass that keeps failing
        // would otherwise freeze the gauge and its warnings at the last pass that got
        // this far. None of the steps below writes what the carry measures, so the
        // figure is the same read before them as after. A register that cannot be
        // measured does not fail the pass.
        if let Err(error) = self.refresh_register_carry_at(now_ms) {
            warn!(%error, "could not measure the swap register in the retention pass; its size is not refreshed");
        }
        // Which stages are unbound, and so the count and the age, measured first for the same reason: a cheap read of the
        // collections table and of one stage row each. Their bytes are the pass's last step, below. Non-stopping errors are
        // logged without failing the pass; a shutdown stop propagates so the pass exits promptly.
        self.refresh_unbound_stages_stopping_or_warn(
            crate::walk::WalkScope::Background,
            false,
            "in the retention pass",
        )?;
        // Non-fatal fallback for any post-grant database tombstone sweep whose bounded retries
        // exhausted: never fails the retention pass.
        if let Err(error) = self.bury_under_database_tombstones() {
            warn!(
                %error,
                "could not sweep collections under database tombstones in the retention pass; will retry next pass"
            );
        }
        // What a drop left is the drop purger's to remove, never this pass's:
        // a pass that removed it too could meet a purge in progress and report
        // it as rows left behind (ADR-189). The pass asks the purger to look,
        // and keeps any tombstone with rows still under it, below.
        self.ask_for_owed_check();
        let oplog_cutoff = cutoff(now_ms, policy.oplog_secs);
        let oplog_removed = self.collect_oplog(oplog_cutoff)?;
        self.age_state_in_place(oplog_cutoff)?;
        // The removal records of the vector collections go when the oplog horizon reaches their own time (O4).
        self.collect_vector_removals(oplog_cutoff)?;
        // The empty sets of the vector collections go when the tombstone horizon reaches their set id.
        self.collect_empty_sets(tombstone_cutoff)?;
        // The records held aside whose lives never came, or whose collection went (AS-5).
        self.collect_vector_aside(now_ms)?;
        if oplog_removed > 0 {
            self.trim_violation_rows()?;
        }
        self.expire_parked_loss_records(now_ms)?;
        let outcome = GcOutcome {
            oplog_removed,
            tombstones_removed: self.collect_tombstones(tombstone_cutoff)?
                + self.collect_dropped_collections(tombstone_cutoff, oplog_cutoff)?
                + self.collect_dropped_indexes(tombstone_cutoff)?,
        };
        // Swap register compaction: remove buried superseded history strictly below
        // `tombstone_cutoff` after dropped collections are collected and before base-options GC.
        let compacted = self.compact_register(tombstone_cutoff)?;
        if !compacted.is_empty()
            && let Err(error) = self.refresh_register_carry_at(now_ms)
        {
            warn!(%error, "could not refresh swap register size after compaction");
        }
        // After the tombstones and register compaction: an options row nothing holds any more goes
        // with the last tombstone or names row that covered it.
        self.collect_options_rows()?;
        // The one place the violations table's `through` moves forward, when
        // the table is ready, in every pass: a start that found no violation
        // leaves it behind and counts on this, so the rescan at the next start
        // is a pass's writes and not the oplog's retention. A pass with nothing
        // written since the last commits nothing (ADR-200). The last step that
        // can fail the pass, so that a failure of it, which like any storage error here stops the node
        // (ADR-188), has not kept this pass from its collection.
        self.advance_violations_through()?;
        // The unbound stages' bytes, measured here and not at open, so that a start does not read every row of every stage: a
        // scrape reads the stored figure and walks no stage. It reads every row of each unbound stage, a stage that is still
        // filling included, so it comes after every collection of the pass and delays none of them. Non-stopping errors are
        // logged without failing the pass; a shutdown stop propagates so the pass exits promptly.
        self.refresh_unbound_stages_stopping_or_warn(
            crate::walk::WalkScope::Background,
            true,
            "in the retention pass",
        )?;

        // Always, not only when something was removed: a pass that collects
        // nothing still reads, and how long it took is the one thing an
        // operator reading the log for a slow member needs to see.
        debug!(
            oplog = outcome.oplog_removed,
            tombstones = outcome.tombstones_removed,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "retention pass"
        );
        Ok(outcome)
    }

    /// Compact buried, superseded swap register history strictly below `cutoff`, skipping while
    /// any inbound snapshot pull is in flight (`pulls_in_flight` or `SNAPSHOT_PROGRESS`).
    ///
    /// Runs a read-only eligibility check first so an idle pass takes no write lock. When rows are
    /// removed, raises `META_TOMBSTONE_HORIZON` in the same commit, bumps
    /// `kimmy_register_compacted_total{table}`, and logs an `INFO` summary.
    pub(crate) fn compact_register(&self, cutoff: Hlc) -> Result<crate::register::CompactOutcome> {
        if !self.pulls_in_flight.lock().is_empty() {
            return Ok(crate::register::CompactOutcome::default());
        }
        let max_clock_skew_ms = self.max_clock_skew_ms.load(std::sync::atomic::Ordering::Relaxed);
        let has_work = {
            let txn = self.db().begin_read()?;
            let owed = owed_ids_in_read(&txn)?;
            let pending_loss = crate::out_loss::pending_loss_physical_ids_read(&txn)?;
            crate::register::has_compactable_register_rows(
                &txn,
                cutoff,
                max_clock_skew_ms,
                &owed,
                &pending_loss,
            )?
        };
        if !has_work {
            return Ok(crate::register::CompactOutcome::default());
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        if !self.pulls_in_flight.lock().is_empty() {
            txn.abort()?;
            return Ok(crate::register::CompactOutcome::default());
        }
        let owed = owed_ids_in_write(&txn)?;
        let pending_loss = crate::out_loss::pending_loss_physical_ids(&txn)?;
        let outcome = crate::register::compact_register_below(
            &txn,
            cutoff,
            max_clock_skew_ms,
            &owed,
            &pending_loss,
        )?;
        if !outcome.is_empty() {
            crate::tombstone_horizon::raise_tombstone_horizon_in_txn(&txn, cutoff)?;
            txn.commit()?;
            self.record_register_compacted(
                outcome.events_removed,
                outcome.stages_removed,
                outcome.names_removed,
            );
            tracing::info!(
                events = outcome.events_removed,
                stages = outcome.stages_removed,
                names = outcome.names_removed,
                register_drops = outcome.register_drops_removed,
                cutoff_ms = cutoff.wall_ms,
                "compacted swap register history"
            );
        } else {
            txn.abort()?;
        }
        Ok(outcome)
    }

    /// Collect the options rows nothing holds (P12): no collection stands under the id, neither its own tombstone nor its database's is held,
    /// the id has no names row, and NO PULL IS IN FLIGHT: a pull this process is in the middle of (`pulls_in_flight`, set before a page's rows are
    /// judged, so on the first page too) judged the rows the member held not news and relies on them until it completes, and a later page of it may
    /// bring the tombstone of one; a stored progress record also defers the pass, as insurance. Never by comparing the row's `at` with a cutoff, and
    /// never a names row (unreferenced names rows are collected only by `compact_register_below`, not here). Found in a read transaction and
    /// removed under the writer only when something was found, each re-checked there, so a pass with nothing to collect takes no writer (ADR-151).
    fn collect_options_rows(&self) -> Result<usize> {
        let free = {
            let txn = self.db().begin_read()?;
            crate::register::options_rows_nothing_holds(&txn)?
        };
        if free.is_empty() {
            return Ok(0);
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        // Read under the writer: a page of a pull judges its rows under the writer too, after the registration, so a pull that began before this
        // transaction is seen here and one that begins after it judges the rows as the removal leaves them.
        if !self.pulls_in_flight.lock().is_empty() {
            txn.abort()?;
            return Ok(0);
        }
        let removed = crate::register::remove_options_rows(&txn, &free)?;
        if removed > 0 {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(removed)
    }

    /// Drop oplog entries older than `cutoff`, **except the newest** and **except an event held parked**.
    ///
    /// An entry whose stamp has a row in REGISTER_INFO is the entry of an event that reached this member ahead of its position: when a
    /// grant covers it, the release reads the entry and the event takes effect, so the entry stays, with its held mark, until the
    /// release has taken the row away. After that it is an entry like any other and the next pass collects it.
    ///
    /// The oplog is keyed by stamp, so the expired prefix is a key range and
    /// nothing past it is read. It is scanned under a read transaction and
    /// removed in chunks of [`OPLOG_COLLECT_CHUNK`], each its own commit, so
    /// the single writer is held for one chunk's removal at a time and never
    /// for the scan (ADR-151).
    fn collect_oplog(&self, cutoff: Hlc) -> Result<usize> {
        // Resolved before anything is removed so the comparison has a plain
        // value; the tail cannot move below itself while this runs.
        let Some(newest) = self.oplog_tail()? else {
            return Ok(0);
        };
        // Every key below this bound decodes to a stamp older than `cutoff`.
        let bound = codec::oplog_key_lower_bound(cutoff);

        let mut removed = 0usize;
        loop {
            let expired = {
                let txn = self.db().begin_read()?;
                // Retention serves no client: its scans end at the signal, and
                // the next pass finds the same garbage.
                let oplog = open_walk_table(&txn, tables::OPLOG, self.walk(WalkScope::Background))?;
                // The entries of the events held parked (REGISTER_INFO), read in the transaction that scans: an event parked
                // ahead of its position is released from its entry when coverage reaches it, however long that takes, so
                // its entry is not aged out while its row is there.
                let parked = crate::register::parked_oplog_keys(&txn)?;
                let mut keys: Vec<Vec<u8>> = Vec::new();
                for row in oplog.range(..bound.as_slice())? {
                    let (key, _) = row?;
                    let key = key.value();
                    if parked.contains(key) {
                        continue;
                    }
                    // not a row: the row's key, kept when it will not decode.
                    let Ok(stamp) = codec::decode_oplog_key(key) else {
                        // An entry whose key will not decode cannot be aged,
                        // so it is kept rather than silently dropped. Keeping
                        // unreadable data is recoverable; deleting it is not.
                        warn!("undecodable oplog key retained");
                        continue;
                    };
                    // The tail is load-bearing: it is where the logical clock
                    // resumes from. See this module's documentation.
                    if stamp == newest {
                        continue;
                    }
                    keys.push(key.to_vec());
                    if keys.len() >= OPLOG_COLLECT_CHUNK {
                        break;
                    }
                }
                keys
            };
            if expired.is_empty() {
                break;
            }
            let full = expired.len() >= OPLOG_COLLECT_CHUNK;
            removed += self.remove_oplog_entries(&expired)?;
            if !full {
                break;
            }
        }
        Ok(removed)
    }

    /// What this member holds as state in place of entries (ADR-311) is history from when retention would have removed the
    /// first of them, as it would be if they had come.
    fn age_state_in_place(&self, cutoff: Hlc) -> Result<()> {
        let old = |row: &crate::engine::InPlaceRow| row.since < cutoff;
        let is_due = {
            let txn = self.db().begin_read()?;
            let held = Self::state_held_in(&txn)?;
            Self::state_in_place_in(&txn, &held)?.values().any(old)
        };
        if is_due {
            let txn = self.begin_write(WriterHolder::Retention)?;
            Self::forget_state_in_place_in_txn(&txn, old)?;
            txn.commit()?;
        }
        Ok(())
    }

    /// Self-healing, once per pass that removed entries: a violations row below
    /// the oldest entry the oplog still holds names nothing, whoever collected
    /// the entry (a build that does not know the table does not remove its
    /// rows), so it goes. The table is one row per violation entry, so this
    /// reads a handful of keys and not the oplog; the scan is a read, and the
    /// write is taken only when there is something to remove (ADR-200).
    /// Delete the loss records parked for a document with no row whose window has closed (`loss_pending.rs`). A
    /// read first, so a pass with nothing to delete writes nothing.
    fn expire_parked_loss_records(&self, now_ms: u64) -> Result<()> {
        let due = {
            let txn = self.db().begin_read()?;
            let table = txn.open_table(tables::LOSS_PENDING)?;
            let mut due = false;
            for row in table.iter()? {
                if crate::loss_pending::is_expired(row?.1.value(), now_ms)? {
                    due = true;
                    break;
                }
            }
            due
        };
        if !due {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        crate::loss_pending::expire(&txn, now_ms)?;
        txn.commit()?;
        Ok(())
    }

    fn trim_violation_rows(&self) -> Result<()> {
        let stale: Vec<Vec<u8>> = {
            let txn = self.db().begin_read()?;
            let oplog = txn.open_table(tables::OPLOG)?;
            let Some((oldest, _)) = oplog.first()? else { return Ok(()) };
            let oldest = oldest.value().to_vec();
            let table = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            let mut stale = Vec::new();
            for row in table.iter()? {
                let (row_key, _) = row?;
                if crate::violations_table::stamp_of(row_key.value())
                    .is_some_and(|stamp| stamp < oldest.as_slice())
                {
                    stale.push(row_key.value().to_vec());
                }
            }
            stale
        };
        if stale.is_empty() {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        {
            let mut table = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            for row_key in &stale {
                table.remove(row_key.as_slice())?;
            }
        }
        txn.commit()?;
        Ok(())
    }

    /// Remove `keys` from the oplog and its arrival index, and record the
    /// horizon they leave behind, in one transaction.
    pub(crate) fn remove_oplog_entries(&self, keys: &[Vec<u8>]) -> Result<usize> {
        let txn = self.begin_write(WriterHolder::Retention)?;
        let mut removed = 0usize;
        // The collections of the document changes removed here that this member never sent: each was held above this
        // member's cap, and it is above the witnessed vector, so no token this member issued covers it.
        let mut unsent: std::collections::BTreeSet<CollectionId> = Default::default();
        {
            let mut oplog = txn.open_table(tables::OPLOG)?;
            let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            // The state mark goes with the entry, for the same reason and in
            // the same transaction as the arrival index: a mark on an entry
            // that is gone is a row nothing will ever remove. ADR-160.
            let mut held = txn.open_table(tables::OPLOG_HELD)?;
            // And the mark of an entry never applied here, the same.
            let mut unapplied = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            let mut violations = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            let mut missing = txn.open_table(tables::MISSING_THROUGH)?;
            // Removing entries appends nothing, so the live counts' mark is
            // carried across the removal here (ADR-174). An emptied oplog or
            // index would otherwise leave it behind, and force a rebuild.
            let mark_before = crate::live_count::mark_of(&arrival, &oplog)?;

            let mut highest = None;
            // The highest arrival position removed, which is never given out
            // again (fault 18).
            let mut highest_position: Option<u64> = None;
            // And the highest of an entry a reader could have been handed, which the readers are told of (fault 18):
            // a marked entry was handed to none (ADR-275).
            let mut highest_told: Option<u64> = None;
            // The same high-water mark per origin: the coarse horizon says a
            // peer below it may lack something collected, this says at which
            // origins it actually does (ADR-097). `per_origin_figure` tracks
            // only non-observation (replicated) entries so collecting a local
            // observation never causes a subsequent real write to trigger
            // `BeyondHorizon` against a peer already at the figure.
            let mut per_origin = kimmy_core::VersionVector::new();
            let mut per_origin_figure = kimmy_core::VersionVector::new();
            // This member's witnessed vector as this transaction found it, read at the first held entry removed and
            // not before: a pass that removes none reads nothing, and one that removes many reads it once.
            let mut witnessed: Option<kimmy_core::VersionVector> = None;
            // The entries of the events held parked, read again under the writer: one parked since the scan is spared too.
            let parked = crate::register::parked_oplog_keys_under_writer(&txn)?;
            for key in keys {
                if parked.contains(key.as_slice()) {
                    continue;
                }
                // Collected in one transaction with the entries themselves,
                // so the arrival index can never point at something that is
                // gone. A stream reading it mid-collection sees either state,
                // never a mixture.
                let Some(old) = oplog.remove(key.as_slice())? else {
                    continue;
                };
                // A violation entry's row goes with it, in this transaction:
                // its header, from the value just removed, says whether it was
                // one and whose (ADR-200). The same header says whether it was a document change, and in which
                // collection, for the mark below.
                let header = codec::decode_oplog_kind_and_collection(old.value());
                // Undecodable headers are treated conservatively as replicated so retention never
                // masks a real gap.
                let is_local_observation =
                    matches!(header, Ok((kind, _)) if kind.is_local_observation());
                let document_in = match header {
                    Ok((kind, collection)) if kind.is_document() => Some(collection),
                    _ => None,
                };
                if let Ok((OpKind::UniqueViolation, collection)) = header {
                    drop(old);
                    violations.remove(
                        crate::violations_table::row_key(collection, key.as_slice()).as_slice(),
                    )?;
                } else {
                    // An entry of a `field` document that carries its state: what it recorded of its writer is no
                    // longer an entry here, which the rewind of the document must know (`missing.rs`), in the
                    // transaction that removes it.
                    if codec::oplog_entry_carries_state(old.value())
                        && let Ok(entry) = codec::decode_oplog_entry_body(key, old.value())
                        && entry.kind.is_document()
                        && let Some(id) = &entry.doc_id
                    {
                        drop(old);
                        crate::missing::raise(
                            &mut missing,
                            entry.collection.0,
                            &crate::docs::doc_key(id)?,
                            [(entry.stamp.origin(), entry.stamp.hlc)],
                        )?;
                    } else {
                        drop(old);
                    }
                }
                removed += 1;
                if let Ok(stamp) = codec::decode_oplog_key(key) {
                    highest = Some(highest.map_or(stamp.hlc, |h: Hlc| h.max(stamp.hlc)));
                    per_origin.observe(stamp);
                    if !is_local_observation {
                        per_origin_figure.observe(stamp);
                    }
                }
                let seq = by_stamp.remove(key.as_slice())?.map(|seq| seq.value());
                if let Some(seq) = seq {
                    arrival.remove(seq)?;
                    highest_position = highest_position.max(Some(seq));
                }
                // A held entry of a page was never sent, and what it changed is in the documents: where no token of
                // this member covers it, the webhook of its collection is told to read again, which nothing else
                // does once the entry is gone.
                if held.remove(key.as_slice())?.is_some()
                    && let Some(collection) = document_in
                    && let Ok(stamp) = codec::decode_oplog_key(key)
                {
                    if witnessed.is_none() {
                        witnessed = Some(txn.witnessed_before()?);
                    }
                    if witnessed.as_ref().is_some_and(|seen| stamp.hlc > seen.get(stamp.origin())) {
                        unsent.insert(collection);
                    }
                }
                let marked = unapplied.remove(key.as_slice())?.is_some();
                if !marked {
                    highest_told = highest_told.max(seq);
                }
            }
            if let Some(position) = highest_position {
                crate::arrival_high_water::raise(&txn, position)?;
            }
            if let Some(position) = highest_told {
                crate::retention_record::record(&txn, position)?;
            }
            crate::live_count::carry_mark(
                &txn,
                &mark_before,
                &crate::live_count::mark_of(&arrival, &oplog)?,
            )?;

            // Recording the horizon is what lets a peer be told it needs a
            // snapshot rather than being served a silent gap. Both records in
            // the same transaction as the removal, so neither can claim more
            // or less was collected than actually was.
            if let Some(highest) = highest {
                // the page versions of buried physicals, kept for as long as the oplog keeps what they stand beside
                crate::out_retained::prune_through(&txn, highest)?;
                let mut meta = txn.open_table(tables::META)?;
                let previous = match meta.get(tables::META_OPLOG_COLLECTED_THROUGH)? {
                    Some(raw) => codec::decode_oplog_key(raw.value()).ok().map(|s| s.hlc),
                    None => None,
                };
                if previous.is_none_or(|p| highest > p) {
                    let origin = self.origin();
                    let marker = kimmy_core::Stamp::new(highest, origin.node, origin.epoch);
                    meta.insert(
                        tables::META_OPLOG_COLLECTED_THROUGH,
                        codec::oplog_key(&marker).as_slice(),
                    )?;
                }

                for (origin, hlc) in per_origin_figure.iter() {
                    Engine::raise_collected_figure_in_meta(&mut meta, origin, hlc)?;
                }
                for (origin, _) in per_origin.iter() {
                    if per_origin_figure.get(origin) == Hlc::ZERO {
                        Engine::note_collected_observation_only_in_meta(&mut meta, origin)?;
                    }
                }
                drop(meta);

                for (origin, hlc) in per_origin.iter() {
                    crate::engine::raise_origin_version(
                        &txn,
                        tables::OPLOG_COLLECTED,
                        origin,
                        hlc,
                    )?;
                }
            }
        }
        // With every table above closed (a table opens once in a transaction): the rows that stand, matched by id. A
        // collection with no row is passed over. The mark is raised by the commit below, under its lock.
        if !unsent.is_empty() {
            let rows = txn.open_table(tables::COLLECTIONS)?;
            for row in rows.iter()? {
                let (_, value) = row?;
                let meta: crate::meta::CollectionMeta = crate::codec::from_row(value.value())?;
                if unsent.contains(&meta.id) {
                    txn.note_for_webhooks(&meta.db, &meta.name);
                }
            }
        }
        txn.commit()?;
        Ok(removed)
    }

    /// Drop tombstones older than `cutoff`.
    ///
    /// Only tombstones: a live record is data, however old. Index entries were
    /// already removed when the delete was applied, so nothing else refers to
    /// the key being dropped.
    ///
    /// A tombstone is a document record with the deleted flag, in the one
    /// table with every live document, and nothing indexes it by age; finding
    /// them is a walk. So the walk is done under a read transaction, which
    /// holds no writer, visits at most [`TOMBSTONE_SCAN_BUDGET`] documents per
    /// pass, and resumes next pass where it stopped; what it finds is removed
    /// in chunks of [`TOMBSTONE_COLLECT_CHUNK`], each its own short commit
    /// (ADR-151). A tombstone the scan saw is removed only if it is still the
    /// same tombstone when the writer is held: a document re-created at that
    /// key in between is data.
    fn collect_tombstones(&self, cutoff: Hlc) -> Result<usize> {
        self.collect_tombstones_within(cutoff, TOMBSTONE_SCAN_BUDGET)
    }

    /// [`Self::collect_tombstones`] with the scan budget as a parameter, so
    /// a test can see a scan stop and resume without a table of a hundred
    /// thousand documents.
    fn collect_tombstones_within(&self, cutoff: Hlc, budget: usize) -> Result<usize> {
        let mut cursor = self.gc_scan_cursor();
        let mut visited = 0usize;
        let mut removed = 0usize;
        loop {
            let (expired, last, exhausted, seen) = {
                let txn = self.db().begin_read()?;
                let docs = open_walk_table(&txn, tables::DOCS, self.walk(WalkScope::Background))?;
                let start = match &cursor {
                    Some((collection, key)) => {
                        std::ops::Bound::Excluded((*collection, key.as_slice()))
                    }
                    None => std::ops::Bound::Unbounded,
                };
                let mut expired: Vec<ExpiredTombstone> = Vec::new();
                let mut last = None;
                let mut seen = 0usize;
                let mut exhausted = true;
                for row in docs.range((start, std::ops::Bound::Unbounded))? {
                    let (key, value) = row?;
                    let (collection, doc_key) = key.value();
                    last = Some((collection, doc_key.to_vec()));
                    seen += 1;
                    match codec::decode_doc_record(value.value()) {
                        Ok(record) if record.deleted && record.stamp.hlc < cutoff => {
                            expired.push(ExpiredTombstone {
                                collection,
                                key: doc_key.to_vec(),
                                stamp: record.stamp,
                            });
                        }
                        Ok(_) => {}
                        // not a row: the row's record, kept when it will not decode.
                        Err(_) => warn!("undecodable document record retained"),
                    }
                    if expired.len() >= TOMBSTONE_COLLECT_CHUNK || visited + seen >= budget {
                        exhausted = false;
                        break;
                    }
                }
                (expired, last, exhausted, seen)
            };
            visited += seen;
            removed += self.remove_tombstones(&expired, cutoff)?;
            if exhausted {
                // The whole table has been walked: the next pass starts over.
                cursor = None;
                break;
            }
            cursor = last;
            if visited >= budget {
                break;
            }
        }
        self.set_gc_scan_cursor(cursor);
        Ok(removed)
    }

    /// Remove the tombstones a scan found, re-checking each under the writer.
    fn remove_tombstones(&self, expired: &[ExpiredTombstone], cutoff: Hlc) -> Result<usize> {
        // Nothing to do, and no transaction: a scan that found nothing must
        // not cost a commit.
        if expired.is_empty() {
            return Ok(0);
        }
        let txn = self.begin_write(WriterHolder::Retention)?;
        let mut removed = 0usize;
        {
            let mut docs = txn.open_table(tables::DOCS)?;
            for tombstone in expired {
                let key = (tombstone.collection, tombstone.key.as_slice());
                let unchanged = match docs.get(key)? {
                    Some(value) => match codec::decode_doc_record(value.value()) {
                        Ok(record) => {
                            record.deleted
                                && record.stamp == tombstone.stamp
                                && record.stamp.hlc < cutoff
                        }
                        Err(_) => false,
                    },
                    None => false,
                };
                if unchanged
                    && crate::live_count::remove_record(
                        &txn,
                        &mut docs,
                        key.0,
                        key.1,
                        crate::vector_removal::Case::NoRecord(
                            crate::vector_removal::Why::Collected,
                        ),
                    )?
                {
                    removed += 1;
                    // The document is gone for good: so is what was recorded of its collected entries.
                    crate::missing::remove_in_txn(&txn, key.0, key.1)?;
                }
            }
        }
        // The horizon, in the transaction that removes: one commit, no window in which a
        // tombstone is gone and the horizon has not moved (design 13.1).
        crate::tombstone_horizon::raise_tombstone_horizon_in_txn(&txn, cutoff)?;
        txn.commit()?;
        Ok(removed)
    }

    /// Drop collection tombstones older than `cutoff`.
    ///
    /// Counted alongside document tombstones because they answer the same
    /// question over the same window: "was this deleted more recently than the
    /// thing a peer is trying to replay?"
    ///
    /// **A tombstone is kept while the log holds an entry addressed to its
    /// collection** (ADR-275, B1), whatever its age: the log keeps a write it
    /// judged history, and a member that is handed that write and holds neither
    /// the collection nor its tombstone must be able to fetch the fact that judged
    /// it. `oplog_cutoff` is this pass's oplog cutoff, which bounds the memo.
    fn collect_dropped_collections(&self, cutoff: Hlc, oplog_cutoff: Hlc) -> Result<usize> {
        let mut expired = self.scan_dropped_collections(cutoff)?;
        let walked = self.keep_tombstones_the_log_holds(&mut expired, oplog_cutoff)?;
        crate::sync::at_the_tombstone_removal();
        self.remove_dropped_collections_after(&expired, cutoff, walked)
    }

    /// Take out of `expired` every tombstone whose collection has an entry in
    /// the log. The log is walked only when a tombstone is expired, and not for
    /// one this process kept while the newest entry of its collection it saw is
    /// at or above `oplog_cutoff` (`Engine::kept_tombstones`): retention has not
    /// collected that entry, so it is still there. One walk serves every
    /// tombstone that needs one. An entry whose header does not decode might
    /// name any collection, so a walk that meets one keeps every tombstone it
    /// was asked about, and remembers none.
    ///
    /// -> the arrival tail the walk's transaction saw, when it walked: a write
    /// of an asked collection that arrives after it is looked for again under
    /// the writer ([`Self::remove_dropped_collections_after`]).
    fn keep_tombstones_the_log_holds(
        &self,
        expired: &mut Vec<(u64, Vec<u8>)>,
        oplog_cutoff: Hlc,
    ) -> Result<Option<Option<u64>>> {
        if expired.is_empty() {
            return Ok(None);
        }
        let mut asked = std::collections::HashSet::new();
        {
            let memo = self.kept_tombstones.lock();
            expired.retain(|(id, _)| match memo.get(id) {
                Some(newest) if *newest >= oplog_cutoff => false,
                _ => {
                    asked.insert(*id);
                    true
                }
            });
        }
        if asked.is_empty() {
            return Ok(None);
        }
        let txn = self.db().begin_read()?;
        let tail = txn.open_table(tables::OPLOG_ARRIVAL)?.last()?.map(|(seq, _)| seq.value());
        let Some(newest) = self.newest_entries_in(&txn, &asked)? else {
            expired.retain(|(id, _)| !asked.contains(id));
            return Ok(None);
        };
        drop(txn);
        let mut memo = self.kept_tombstones.lock();
        for id in &asked {
            match newest.get(id) {
                Some(hlc) => memo.insert(*id, *hlc),
                None => memo.remove(id),
            };
        }
        drop(memo);
        expired.retain(|(id, _)| !newest.contains_key(id));
        Ok(Some(tail))
    }

    /// The newest entry the log holds of each collection in `ids`, by its id,
    /// in a read transaction the caller holds; `None` when an entry's header
    /// does not decode. One walk of the log, reading each entry's header only,
    /// that serves no client and ends at the stop. A database's drop names the
    /// database's id, which is no collection, and is passed over: B1 keeps a
    /// collection's tombstone, and a database's drop outlives what it judged.
    pub(crate) fn newest_entries_in(
        &self,
        txn: &redb::ReadTransaction,
        ids: &std::collections::HashSet<u64>,
    ) -> Result<Option<std::collections::HashMap<u64, Hlc>>> {
        let oplog = open_walk_table(txn, tables::OPLOG, self.walk(WalkScope::Background))?;
        let mut newest = std::collections::HashMap::new();
        for row in oplog.iter()? {
            let (key, value) = row?;
            // not a row: an entry this walk cannot read could name any collection.
            let (Ok((kind, collection)), Ok(stamp)) = (
                codec::decode_oplog_kind_and_collection(value.value()),
                codec::decode_oplog_key(key.value()),
            ) else {
                warn!("an undecodable oplog entry keeps every expired collection tombstone");
                return Ok(None);
            };
            if ids.contains(&collection.0) && !is_a_database_drop(kind, key.value(), value.value())
            {
                let at = newest.entry(collection.0).or_insert(stamp.hlc);
                if stamp.hlc > *at {
                    *at = stamp.hlc;
                }
            }
        }
        Ok(Some(newest))
    }

    /// The collection tombstones older than `cutoff`, each with the stamp bytes
    /// the scan saw, and with no rows still owed under them.
    ///
    /// Found under a read transaction, removed under the writer only when
    /// there is something to remove, so a pass with nothing to collect
    /// never takes the writer (ADR-151). One row per dropped collection, so the
    /// table is walked whole.
    pub(crate) fn scan_dropped_collections(&self, cutoff: Hlc) -> Result<Vec<(u64, Vec<u8>)>> {
        let mut expired = {
            let txn = self.db().begin_read()?;
            crate::ended_marks::scan_expired_drops(&txn, cutoff)?
        };
        // A drop record with rows still under it is the only marker of a purge
        // that is still owed; collecting it would leave those rows reachable
        // by nothing but a creation under the same name. Kept until the drop
        // purger has removed them (ADR-189).
        // Unsure is kept too: a record left one more pass costs nothing.
        expired.retain(|(id, _)| {
            matches!(self.collection_range_is_empty(CollectionId(*id)), Ok(true))
        });
        Ok(expired)
    }

    /// Remove the collection tombstones a scan found, re-checking each under
    /// the writer.
    pub(crate) fn remove_dropped_collections(
        &self,
        expired: &[(u64, Vec<u8>)],
        cutoff: Hlc,
    ) -> Result<usize> {
        self.remove_dropped_collections_after(expired, cutoff, None)
    }

    /// [`Self::remove_dropped_collections`], for tombstones a walk of the log
    /// found no entry of (`walked`: the arrival tail that walk saw). A write of
    /// one of their collections can have arrived since, judged history against
    /// the tombstone still standing (ADR-275, B1): under the writer, the
    /// arrivals after that tail are read, and the tombstone of a collection
    /// one of them names is kept for the next pass. Only those arrivals, so a
    /// member taking writes of other collections still collects. A header that
    /// does not decode keeps every one, as in the walk.
    fn remove_dropped_collections_after(
        &self,
        expired: &[(u64, Vec<u8>)],
        cutoff: Hlc,
        walked: Option<Option<u64>>,
    ) -> Result<usize> {
        if expired.is_empty() {
            return Ok(0);
        }

        let asked = expired.len();
        let txn = self.begin_write(WriterHolder::Retention)?;
        let arrived = match walked {
            Some(tail) => Some(Self::collections_arrived_after(&txn, tail)?),
            None => None,
        };
        let expired: Vec<&(u64, Vec<u8>)> = expired
            .iter()
            .filter(|(id, _)| match &arrived {
                None => true,
                Some(Some(ids)) => !ids.contains(id),
                Some(None) => false,
            })
            .collect();
        crate::sync::the_tombstone_removal_kept(arrived.is_some() && expired.len() < asked);
        let mut removed = 0usize;
        for (key, seen) in expired {
            if crate::ended_marks::collect_expired_id(&txn, CollectionId(*key), seen, cutoff)? {
                removed += 1;
            }
        }
        crate::tombstone_horizon::raise_tombstone_horizon_in_txn(&txn, cutoff)?;
        txn.commit()?;
        Ok(removed)
    }

    /// The collections the oplog's arrivals after `tail` name, read under the
    /// writer; `None` when a header does not decode. Bounded by what arrived
    /// since a walk of the log read `tail`: the writes of a retention pass's
    /// walk.
    fn collections_arrived_after(
        txn: &crate::capture::Txn,
        tail: Option<u64>,
    ) -> Result<Option<std::collections::HashSet<u64>>> {
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let mut named = std::collections::HashSet::new();
        for row in arrival.range(tail.map_or(0, |seq| seq + 1)..)? {
            let (_, key) = row?;
            let Some(value) = oplog.get(key.value())? else { continue };
            let Ok((kind, collection)) = codec::decode_oplog_kind_and_collection(value.value())
            else {
                return Ok(None);
            };
            if !is_a_database_drop(kind, key.value(), value.value()) {
                named.insert(collection.0);
            }
        }
        Ok(Some(named))
    }

    /// Drop index tombstones older than `cutoff`.
    ///
    /// Counted with the other tombstones for the reason collection tombstones
    /// are: the question is the same — "was this dropped more recently than
    /// the creation a peer is replaying?" — and so is the window in which the
    /// answer can be trusted (ADR-123).
    fn collect_dropped_indexes(&self, cutoff: Hlc) -> Result<usize> {
        let expired = self.scan_dropped_indexes(cutoff)?;
        self.remove_dropped_indexes(&expired, cutoff)
    }

    /// The index tombstones older than `cutoff`, each with the stamp bytes the
    /// scan saw.
    ///
    /// Found under a read transaction, removed under the writer only when
    /// there is something to remove, so a pass with nothing to collect
    /// never takes the writer (ADR-151). One row per dropped index, so the
    /// table is walked whole.
    pub(crate) fn scan_dropped_indexes(&self, cutoff: Hlc) -> Result<Vec<IndexTombstone>> {
        let txn = self.db().begin_read()?;
        let dropped = txn.open_table(tables::INDEXES_DROPPED)?;
        let mut expired = Vec::new();
        for row in dropped.iter()? {
            let (key, value) = row?;
            let Ok(stamp) = codec::decode_oplog_key(value.value()) else {
                warn!("undecodable index tombstone retained");
                continue;
            };
            if stamp.hlc < cutoff {
                expired.push((key.value(), value.value().to_vec()));
            }
        }
        Ok(expired)
    }

    /// Remove the index tombstones a scan found, re-checking each under the
    /// writer.
    pub(crate) fn remove_dropped_indexes(
        &self,
        expired: &[IndexTombstone],
        cutoff: Hlc,
    ) -> Result<usize> {
        if expired.is_empty() {
            return Ok(0);
        }

        let txn = self.begin_write(WriterHolder::Retention)?;
        let mut removed = 0usize;
        {
            let mut dropped = txn.open_table(tables::INDEXES_DROPPED)?;
            for (key, seen) in expired {
                // Still the tombstone the scan saw: a drop recorded again
                // since then carries a newer stamp and is kept.
                let unchanged = dropped.get(*key)?.is_some_and(|v| v.value() == seen);
                if unchanged && dropped.remove(*key)?.is_some() {
                    removed += 1;
                }
            }
        }
        crate::tombstone_horizon::raise_tombstone_horizon_in_txn(&txn, cutoff)?;
        txn.commit()?;
        Ok(removed)
    }

    /// The newest stamp in the oplog.
    fn oplog_tail(&self) -> Result<Option<kimmy_core::Stamp>> {
        let txn = self.db().begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        match oplog.last()? {
            Some((key, _)) => Ok(Some(codec::decode_oplog_key(key.value())?)),
            None => Ok(None),
        }
    }
}

/// An index tombstone a scan found: `(collection id, index id)` and the stamp
/// bytes it held.
pub(crate) type IndexTombstone = ((u64, u32), Vec<u8>);

/// The timestamp below which a record of this age is expired.
///
/// Saturating, so a retention window longer than the clock's age keeps
/// everything instead of wrapping into a cutoff in the far future — which would
/// collect the entire database.
/// Whether the entry stored under `key` is a database's drop: a `DropCollection` filed under the reserved name (ADR-229).
/// Its body is read only for a drop, which is rare.
fn is_a_database_drop(kind: OpKind, key: &[u8], value: &[u8]) -> bool {
    kind == OpKind::DropCollection
        && codec::decode_oplog_entry(key, value)
            .ok()
            .and_then(|entry| entry.body)
            .and_then(|body| bson::deserialize_from_slice::<kimmy_core::CollectionRef>(&body).ok())
            .is_some_and(|target| target.name == kimmy_core::DATABASE_DROP_NAME)
}

fn cutoff(now_ms: u64, retention_secs: u64) -> Hlc {
    let age_ms = retention_secs.saturating_mul(1000);
    Hlc::new(now_ms.saturating_sub(age_ms), 0)
}

/// Collection ids that still owe rows to the drop purger or late-write row scan (read transaction).
fn owed_ids_in_read(
    txn: &redb::ReadTransaction,
) -> Result<std::collections::HashSet<CollectionId>> {
    let mut owed = crate::out_loss::owed_scan_physical_ids_read(txn)?;
    let mut ended = crate::ended_marks::all_ended_ids(txn)?;
    ended.extend(crate::out_loss::all_late_from_physical_ids_read(txn)?);
    if ended.is_empty() {
        return Ok(owed);
    }
    let docs = txn.open_table(tables::DOCS)?;
    let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
    for id in ended {
        if docs.range(crate::engine::doc_range(id))?.next().is_some()
            || indexes.range(crate::engine::index_range(id))?.next().is_some()
            || crate::vector_aside::holds_rows_of(txn, id.0)?
        {
            owed.insert(id);
        }
    }
    Ok(owed)
}

/// Collection ids that still owe rows to the drop purger or late-write row scan (write transaction).
fn owed_ids_in_write(txn: &crate::capture::Txn) -> Result<std::collections::HashSet<CollectionId>> {
    let mut owed = crate::out_loss::owed_scan_physical_ids(txn)?;
    let mut ended = crate::ended_marks::all_ended_ids_in_write(txn)?;
    ended.extend(crate::out_loss::all_late_from_physical_ids_write(txn)?);
    if ended.is_empty() {
        return Ok(owed);
    }
    {
        let docs = txn.open_table(tables::DOCS)?;
        let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
        for id in &ended {
            if docs.range(crate::engine::doc_range(*id))?.next().is_some()
                || indexes.range(crate::engine::index_range(*id))?.next().is_some()
            {
                owed.insert(*id);
            }
        }
    }
    for id in ended {
        if !owed.contains(&id) && crate::vector_aside::holds_rows_of_in_write(txn, id.0)? {
            owed.insert(id);
        }
    }
    Ok(owed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use kimmy_core::{DocId, MergePolicy};

    const HOUR_MS: u64 = 60 * 60 * 1000;
    const DAY: u64 = 24 * 60 * 60;

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    fn policy() -> RetentionPolicy {
        RetentionPolicy::new(DAY, DAY)
    }

    /// A time far enough ahead that everything written "now" is expired.
    fn much_later() -> u64 {
        physical_now_ms() + 365 * 24 * HOUR_MS
    }

    fn oplog_len(engine: &Engine) -> usize {
        let txn = engine.db().begin_read().unwrap();
        let oplog = txn.open_table(tables::OPLOG).unwrap();
        oplog.iter().unwrap().count()
    }

    /// A collection tombstone is how an owed purge is found, by the start and
    /// by the retention pass (ADR-158's addendum), so it is not collected
    /// while rows remain under it, however old it is. (It is kept as well
    /// while the log holds an entry of its collection, ADR-275's B1, so this
    /// world collects the log first, behind a newer entry of another
    /// collection: the rows are what it is about.)
    #[test]
    fn a_collection_tombstone_is_kept_while_its_drop_still_owes_rows() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        for i in 0..5i64 {
            engine.insert(&coll, doc! { "_id": i }).unwrap();
        }
        engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");
        let cutoff = Hlc::new(much_later(), 0);
        // A drop leaves a second tombstone, under the id the collection's vector
        // collection has or would have (ADR-231).
        let shadow = kimmy_core::CollectionId::derive(
            "shop",
            &kimmy_core::vector_meta::shadow_name("orders"),
        );
        assert!(engine.collection_dropped_at(shadow).unwrap().is_some(), "premise: the second");
        let other = engine.create_collection("shop", "other").unwrap();
        engine.insert(&other, doc! { "_id": 0i64 }).unwrap();
        engine.collect_oplog(cutoff).unwrap();
        let ids = [coll.id.0, shadow.0].into_iter().collect();
        assert_eq!(
            engine.newest_entries_of(&ids).unwrap(),
            Some(std::collections::HashMap::new()),
            "premise: the log holds no entry of either"
        );

        // No rows are owed under the dependent shadows (`.__vectors`, `.__summaries`,
        // `.__summaries.__vectors`), so all three are collected while the base collection stays.
        let expected_shadows = kimmy_core::summary_meta::dependent_shadow_names("orders").len();
        assert_eq!(
            engine.collect_dropped_collections(cutoff, cutoff).unwrap(),
            expected_shadows,
            "rows still owed"
        );
        assert!(engine.collection_dropped_at(shadow).unwrap().is_none());
        assert!(engine.collection_dropped_at(coll.id).unwrap().is_some());

        engine.purge_dropped_collection(coll.id).unwrap();
        assert_eq!(
            engine.collect_dropped_collections(cutoff, cutoff).unwrap(),
            1,
            "nothing owed now"
        );
        assert!(engine.collection_dropped_at(coll.id).unwrap().is_none());
    }

    #[test]
    fn nothing_is_collected_before_its_time() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine.insert(&meta, doc! { "_id": "a", "v": 1 }).unwrap();
        engine.delete(&meta, &DocId::String("a".into())).unwrap();

        let before = oplog_len(&engine);
        let outcome = engine.collect_garbage(policy()).unwrap();

        assert_eq!(outcome, GcOutcome::default(), "fresh records must survive");
        assert_eq!(oplog_len(&engine), before);
    }

    #[test]
    fn expired_tombstones_are_collected() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine.insert(&meta, doc! { "_id": "a" }).unwrap();
        engine.insert(&meta, doc! { "_id": "b" }).unwrap();
        engine.delete(&meta, &DocId::String("a".into())).unwrap();

        let outcome = engine.collect_garbage_at(much_later(), policy()).unwrap();

        assert_eq!(outcome.tombstones_removed, 1);
        // The live document is untouched, however old it is.
        assert!(engine.get(&meta, &DocId::String("b".into())).unwrap().is_some());
        assert!(engine.get(&meta, &DocId::String("a".into())).unwrap().is_none());
    }

    #[test]
    fn an_index_tombstone_is_collected_on_the_tombstone_window() {
        // Same window as a document's or a collection's tombstone: the
        // creation it exists to outrank ages out of the oplog under
        // `oplog_retention_secs`, and the tombstone has to outlive that.
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine
            .create_index("db", "c", vec![kimmy_core::IndexField::ascending("a")], false, None)
            .unwrap();
        engine.drop_index("db", "c", "a_1").unwrap();
        let index_id = kimmy_core::IndexMeta::derive_id("a_1");
        assert!(engine.index_dropped_at(meta.id, index_id).unwrap().is_some());

        let early = engine.collect_garbage(policy()).unwrap();
        assert_eq!(early.tombstones_removed, 0, "not before its time");
        assert!(engine.index_dropped_at(meta.id, index_id).unwrap().is_some());

        let outcome = engine.collect_garbage_at(much_later(), policy()).unwrap();
        assert_eq!(outcome.tombstones_removed, 1, "{outcome:?}");
        assert!(
            engine.index_dropped_at(meta.id, index_id).unwrap().is_none(),
            "an expired index tombstone must be collected"
        );
    }

    #[test]
    fn a_live_record_is_never_collected_however_old() {
        // Age expires tombstones, not data. Getting this wrong would delete the
        // database.
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        for i in 0..5 {
            engine.insert(&meta, doc! { "_id": i, "v": i }).unwrap();
        }

        engine.collect_garbage_at(much_later(), policy()).unwrap();

        for i in 0..5 {
            assert!(
                engine.get(&meta, &DocId::Int64(i)).unwrap().is_some(),
                "live document {i} was collected"
            );
        }
    }

    #[test]
    fn the_newest_oplog_entry_survives_collection() {
        // The clock resumes from the oplog tail. Collecting it would reset the
        // clock to zero on the next restart, and every write afterwards would
        // lose to its own older version. See this module's documentation.
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        for i in 0..10 {
            engine.insert(&meta, doc! { "_id": i }).unwrap();
        }

        engine.collect_garbage_at(much_later(), policy()).unwrap();

        assert_eq!(oplog_len(&engine), 1, "exactly the tail should remain");
    }

    #[test]
    fn the_clock_still_resumes_after_an_aggressive_collection() {
        // The property the previous test protects, stated end to end: a restart
        // after collection must not mint stamps below what is already stored.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let highest = {
            let engine = Engine::open(&path).unwrap();
            let meta = engine.create_collection("db", "c").unwrap();
            for i in 0..10 {
                engine.insert(&meta, doc! { "_id": i }).unwrap();
            }
            // Retention of zero: collect everything collectable.
            engine.collect_garbage_at(much_later(), RetentionPolicy::new(0, 0)).unwrap();
            engine.oplog_tail().unwrap().unwrap().hlc
        };

        let reopened = Engine::open(&path).unwrap();
        let meta = reopened.get_collection("db", "c").unwrap();
        reopened.insert(&meta, doc! { "_id": "after-restart" }).unwrap();

        let next = reopened.oplog_tail().unwrap().unwrap().hlc;
        assert!(
            next > highest,
            "a post-restart write must stamp above the retained tail: {next} <= {highest}"
        );
    }

    #[test]
    fn collecting_an_empty_oplog_is_harmless() {
        let (engine, _dir) = engine();
        assert_eq!(
            engine.collect_garbage_at(much_later(), policy()).unwrap(),
            GcOutcome::default()
        );
    }

    #[test]
    fn collection_is_idempotent() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine.insert(&meta, doc! { "_id": "a" }).unwrap();
        engine.delete(&meta, &DocId::String("a".into())).unwrap();

        let first = engine.collect_garbage_at(much_later(), policy()).unwrap();
        let second = engine.collect_garbage_at(much_later(), policy()).unwrap();

        assert!(!first.is_empty());
        assert!(second.is_empty(), "a second pass had nothing left to do: {second:?}");
    }

    #[test]
    fn a_collected_resume_token_is_reported_as_expired() {
        // The contract change streams already document: a token pointing into a
        // collected prefix is 410, not a silent gap.
        use crate::watch::{WatchOptions, WatchScope};

        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine.insert(&meta, doc! { "_id": "first" }).unwrap();

        let early = engine.oplog_tail().unwrap().unwrap();

        for i in 0..5 {
            engine.insert(&meta, doc! { "_id": i }).unwrap();
        }
        engine.collect_garbage_at(much_later(), RetentionPolicy::new(0, DAY)).unwrap();

        let token = kimmy_core::ResumeToken::from_stamp(early);
        let err = engine
            .watch(
                WatchScope::Collection(meta.id),
                WatchOptions { resume_after: Some(token), ..Default::default() },
            )
            .err()
            .expect("a token pointing into a collected prefix must be refused");

        assert!(
            matches!(err, crate::StorageError::Core(kimmy_core::Error::ResumeTokenExpired)),
            "expected an expired token, got {err:?}"
        );
    }

    #[test]
    fn a_retention_window_longer_than_the_clock_collects_nothing() {
        // saturating_sub, not wrapping: a cutoff that wrapped into the far
        // future would collect the entire database.
        let far = cutoff(1_000, u64::MAX);
        assert_eq!(far, Hlc::new(0, 0));
    }

    #[test]
    fn the_cutoff_is_the_retention_window_behind_now() {
        assert_eq!(cutoff(10 * HOUR_MS, DAY), Hlc::new(0, 0));
        assert_eq!(cutoff(48 * HOUR_MS, DAY), Hlc::new(24 * HOUR_MS, 0));
    }

    /// Two engines with entries from both origins on `a`, `b` having written
    /// last so its final entry is the tail `a` keeps.
    fn two_origins() -> (Engine, Engine, tempfile::TempDir, tempfile::TempDir) {
        let (a, da) = engine();
        let (b, db) = engine();
        let ca = a.create_collection("db", "c").unwrap();
        a.insert(&ca, doc! { "_id": "a-1" }).unwrap();
        a.insert(&ca, doc! { "_id": "a-2" }).unwrap();
        for entry in
            a.entries_for_peer(Hlc::ZERO, usize::MAX, crate::WalkScope::Background).unwrap().entries
        {
            b.apply_batch(&[entry]).unwrap();
        }
        let cb = b.get_collection("db", "c").unwrap();
        b.insert(&cb, doc! { "_id": "b-1" }).unwrap();
        b.insert(&cb, doc! { "_id": "b-2" }).unwrap();
        let start = a.version_vector().unwrap().get(b.origin());
        let entries =
            b.entries_for_peer(start, usize::MAX, crate::WalkScope::Background).unwrap().entries;
        a.apply_batch(&entries).unwrap();
        (a, b, da, db)
    }

    #[test]
    fn collection_is_recorded_per_origin_as_well_as_overall() {
        let (a, b, _da, _db) = two_origins();
        let before = a.version_vector().unwrap();

        a.collect_garbage_at(much_later(), policy()).unwrap();

        let collected = a.oplog_collected().unwrap();
        // Everything of A's went; A's record is its newest.
        assert_eq!(collected.get(a.origin()), before.get(a.origin()));
        // B's last entry is the tail and survives, so B's record is the one
        // before it — strictly below what A holds of B.
        let b_recorded = collected.get(b.origin());
        assert!(b_recorded > Hlc::ZERO && b_recorded < before.get(b.origin()), "{collected:?}");
        // The coarse horizon is the highest of the per-origin records: the two
        // are one fact at two grains, written in one transaction.
        assert_eq!(
            a.oplog_collected_through().unwrap(),
            collected.iter().map(|(_, hlc)| hlc).max().unwrap()
        );
        // Nothing collected on B, so nothing recorded.
        assert!(b.oplog_collected().unwrap().is_empty());
    }

    #[test]
    fn a_database_an_earlier_build_collected_from_is_seeded_with_the_coarse_horizon() {
        // An earlier build moved the horizon without keeping the per-origin
        // record. Reopened by this one, every origin held is given the
        // horizon: coarse below it, as before; exact above it, from now on.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let node;
        let horizon;
        let held;
        {
            let a = Engine::open(&path).unwrap();
            let ca = a.create_collection("db", "c").unwrap();
            a.insert(&ca, doc! { "_id": "a-1" }).unwrap();
            a.insert(&ca, doc! { "_id": "a-2" }).unwrap();
            a.collect_garbage_at(much_later(), policy()).unwrap();
            node = a.origin();
            horizon = a.oplog_collected_through().unwrap();
            held = a.version_vector().unwrap();
            assert!(horizon > Hlc::ZERO);

            // What the earlier build leaves behind: the horizon, no record.
            let db = a.db();
            let txn = db.begin_write().unwrap();
            txn.open_table(tables::OPLOG_COLLECTED).unwrap().retain(|_, _| false).unwrap();
            txn.commit().unwrap();
            assert!(a.oplog_collected().unwrap().is_empty());
        }

        let reopened = Engine::open(&path).unwrap();
        let collected = reopened.oplog_collected().unwrap();
        assert_eq!(collected.len(), held.len(), "every held origin is seeded");
        assert_eq!(collected.get(node), horizon);

        // Reopening a database whose record already vouches for the horizon
        // leaves it alone.
        drop(reopened);
        let again = Engine::open(&path).unwrap();
        assert_eq!(again.oplog_collected().unwrap(), collected);
    }

    #[test]
    fn nothing_is_seeded_where_nothing_was_ever_collected() {
        // The opposite corner: a fresh database has no horizon, so a peer
        // holding nothing must still be served from the oplog rather than
        // handed a snapshot it does not need.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let a = Engine::open(&path).unwrap();
            let ca = a.create_collection("db", "c").unwrap();
            a.insert(&ca, doc! { "_id": "a-1" }).unwrap();
        }
        let reopened = Engine::open(&path).unwrap();
        assert!(reopened.oplog_collected().unwrap().is_empty());
        assert!(reopened.can_serve_peer_holding(&kimmy_core::VersionVector::default()).unwrap());
    }

    /// The expired prefix is removed a chunk per commit, and the writer is
    /// released between chunks (ADR-151): a day of entries costs as many
    /// short transactions as it takes, never one long one.
    #[test]
    fn an_expired_oplog_is_collected_a_chunk_per_commit() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        let batches = 3;
        for batch in 0..batches {
            let docs = (0..OPLOG_COLLECT_CHUNK)
                .map(|i| doc! { "_id": (batch * OPLOG_COLLECT_CHUNK + i) as i64 })
                .collect();
            engine.insert_many(&meta, docs).unwrap();
        }
        let entries = oplog_len(&engine);
        assert!(entries > batches * OPLOG_COLLECT_CHUNK, "{entries} entries to collect");
        let before = engine.commits();

        let outcome = engine.collect_garbage_at(much_later(), policy()).unwrap();

        assert_eq!(outcome.oplog_removed, entries - 1, "everything but the tail");
        assert_eq!(oplog_len(&engine), 1);
        let commits = (engine.commits() - before) as usize;
        let chunks = (entries - 1).div_ceil(OPLOG_COLLECT_CHUNK);
        // One more: the violations table's `through` follows the collection.
        assert_eq!(commits, chunks + 1, "one commit per chunk of {OPLOG_COLLECT_CHUNK}");
    }

    /// A pass that collects nothing takes the writer for nothing but one short
    /// commit that moves the violations table's `through` to the tail, and only
    /// when something was written since the last: the scans run under readers,
    /// and the writer is taken to remove, or to record that. A second pass over
    /// the same store opens no write transaction at all.
    #[test]
    fn a_pass_with_nothing_to_collect_holds_the_writer_for_nothing() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        for i in 0..50 {
            engine.insert(&meta, doc! { "_id": i }).unwrap();
        }
        let before = engine.commits();
        let waits = engine.writer_wait().count;

        let outcome = engine.collect_garbage(policy()).unwrap();

        assert_eq!(outcome, GcOutcome::default());
        assert_eq!(engine.commits(), before + 1, "the one commit is `through`'s advance");
        assert_eq!(engine.writer_wait().count, waits + 1, "and the one writer wait is its");

        let after = engine.commits();
        let waits = engine.writer_wait().count;
        let outcome = engine.collect_garbage(policy()).unwrap();
        assert_eq!(outcome, GcOutcome::default());
        assert_eq!(engine.commits(), after, "a no-op pass must not commit");
        assert_eq!(engine.writer_wait().count, waits, "a no-op pass must not take the writer");
    }

    /// The tombstone scan visits a bounded number of documents per pass and
    /// resumes where it stopped, so every expired tombstone is collected
    /// within a few passes without any one pass walking the whole table.
    #[test]
    fn the_tombstone_scan_resumes_where_the_budget_stopped_it() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        for i in 0..10 {
            engine.insert(&meta, doc! { "_id": i }).unwrap();
        }
        // Tombstones spread through the key range, including the last key.
        for i in [1, 4, 9] {
            engine.delete(&meta, &DocId::Int64(i)).unwrap();
        }
        let cutoff = cutoff(much_later(), 0);

        let mut removed = 0;
        let mut passes = 0;
        loop {
            removed += engine.collect_tombstones_within(cutoff, 4).unwrap();
            passes += 1;
            if engine.gc_scan_cursor().is_none() {
                break;
            }
            assert!(passes < 10, "the scan never reached the end of the table");
        }
        assert_eq!(removed, 3, "every expired tombstone, across passes");
        assert_eq!(passes, 3, "ten documents at four per pass");
        for i in 0..10 {
            let held = engine.get(&meta, &DocId::Int64(i)).unwrap().is_some();
            assert_eq!(held, ![1, 4, 9].contains(&i), "document {i}");
        }
    }

    /// A tombstone the scan saw is removed only if it is still the same
    /// record when the writer is held: a document re-created at that key in
    /// between is data, and a key that changed since the scan is left for
    /// the next pass to look at again.
    #[test]
    fn a_tombstone_that_changed_since_the_scan_is_kept() {
        let (engine, _dir) = engine();
        let meta = engine.create_collection("db", "c").unwrap();
        engine.insert(&meta, doc! { "_id": "a" }).unwrap();
        engine.delete(&meta, &DocId::String("a".into())).unwrap();
        let stale = {
            let txn = engine.db().begin_read().unwrap();
            let docs = txn.open_table(tables::DOCS).unwrap();
            let key = crate::docs::doc_key(&DocId::String("a".into())).unwrap();
            let raw = docs.get((meta.id.0, key.as_slice())).unwrap().unwrap();
            let record = codec::decode_doc_record(raw.value()).unwrap();
            assert!(record.deleted);
            ExpiredTombstone { collection: meta.id.0, key, stamp: record.stamp }
        };
        // Re-created after the scan: the key now holds a live document with
        // a newer stamp.
        engine.insert(&meta, doc! { "_id": "a", "back": true }).unwrap();

        let removed = engine.remove_tombstones(&[stale], cutoff(much_later(), 0)).unwrap();

        assert_eq!(removed, 0);
        assert!(engine.get(&meta, &DocId::String("a".into())).unwrap().is_some(), "data kept");
    }

    // -- Retention takes a change this member holds as state and has not sent -------------------------------------------
    //
    // A page's document (of a `document` collection) is kept as an entry under a held mark, above the witnessed vector, and
    // raises no time of the collection's mark. Nothing tells a webhook of it but the entry, which a delivery planned under
    // the cap does not send. Retention that takes the entry takes away what could have told it.

    fn pause() {
        std::thread::sleep(std::time::Duration::from_millis(5));
    }

    /// Every entry `engine` has logged, as a peer is served it.
    fn everything_of(engine: &Engine) -> Vec<kimmy_core::OplogEntry> {
        engine.entries_for_peer(Hlc::ZERO, usize::MAX, WalkScope::Background).unwrap().entries
    }

    /// The stamp of `engine`'s newest write of document `id`.
    fn stamp_of(engine: &Engine, id: i64) -> kimmy_core::Stamp {
        everything_of(engine)
            .into_iter()
            .filter(|e| e.kind.is_document() && e.doc_id == Some(DocId::Int64(id)))
            .map(|e| e.stamp)
            .max()
            .expect("premise: the write is logged")
    }

    /// `to` takes collection `id` of `from` by a one-collection page: what it carries is applied as state, under `Hold`,
    /// and a scoped page grants nothing.
    fn take_by_pages(to: &Engine, from: &Engine, id: CollectionId) {
        let mut progress = crate::SnapshotProgress::of_collection(id);
        let mut pages = 0;
        while !progress.is_complete() {
            let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            crate::test_pull::counted(
                &mut pages,
                8,
                to.apply_snapshot_page(from.node_id(), &mut progress, &page)
                    .expect("premise: the page is taken"),
            );
        }
    }

    /// Whether `engine`'s log holds `stamp` under a held mark (`OPLOG_HELD`).
    fn holds_a_held_mark(engine: &Engine, stamp: &kimmy_core::Stamp) -> bool {
        let txn = engine.db().begin_read().unwrap();
        let held = txn.open_table(tables::OPLOG_HELD).unwrap();
        held.get(codec::oplog_key(stamp).as_slice()).unwrap().is_some()
    }

    /// The mark of `shop.<name>` on `engine`, as stored.
    fn mark_of(engine: &Engine, name: &str) -> crate::meta::CollectionMark {
        engine.get_collection("shop", name).unwrap().mark
    }

    /// One retention pass that removes every entry older than just above `g`, and keeps the rest.
    fn retention_just_above(engine: &Engine, g: &kimmy_core::Stamp) {
        engine
            .collect_garbage_at(g.hlc.wall_ms + 1 + 1_000, RetentionPolicy::new(1, u64::MAX))
            .unwrap();
    }

    /// W makes `shop.orders` (`document`) and writes document 10 (w0); B takes W's log in position and makes `shop.other`
    /// with one document. W writes document 7 (g); B takes `shop.orders` by a one-collection page, so g is in B's log
    /// under a held mark, above B's witnessed vector. B writes document 5 of `shop.orders` last, so g is not the newest
    /// entry of its log (the newest is never collected).
    ///
    /// PREMISES: B's witnessed vector at W's origin covers w0 and is below g; g is in B's log under a held mark, and
    /// document 7 stands on B; no row of B holds a time.
    struct HeldAbove {
        _dirs: [tempfile::TempDir; 2],
        w: Engine,
        b: Engine,
        g: kimmy_core::Stamp,
    }

    fn a_change_held_above_the_cap() -> HeldAbove {
        let (w, dw) = engine();
        let (b, db) = engine();
        let on_w =
            w.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        w.insert(&on_w, doc! { "_id": 10i64, "v": "w0" }).unwrap();
        let w0 = stamp_of(&w, 10);
        b.apply_batch(&everything_of(&w)).unwrap();
        let other = b.create_collection("shop", "other").unwrap();
        b.insert(&other, doc! { "_id": 1i64 }).unwrap();
        pause();
        w.insert(&on_w, doc! { "_id": 7i64, "v": "g" }).unwrap();
        let g = stamp_of(&w, 7);
        take_by_pages(&b, &w, on_w.id);
        pause();
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 5i64, "v": "five" }).unwrap();

        let witnessed = b.witnessed_vector().unwrap();
        assert!(
            witnessed.get(g.origin()) >= w0.hlc && witnessed.get(g.origin()) < g.hlc,
            "premise: B's witnessed vector covers w0 and is below g: {witnessed:?}, w0 {w0:?}, \
             g {g:?}"
        );
        assert!(
            b.has_oplog_entry(&g).unwrap()
                && holds_a_held_mark(&b, &g)
                && b.get(&on_b, &DocId::Int64(7)).unwrap().is_some(),
            "premise: g is in B's log under a held mark, and document 7 stands on B"
        );
        assert!(
            mark_of(&b, "orders").is_empty() && mark_of(&b, "other").is_empty(),
            "CLAIM (retention world, setup read): no row of B holds a time before retention"
        );
        HeldAbove { _dirs: [dw, db], w, b, g }
    }

    /// Retention takes g, a change held above the cap, in one pass. CLAIMS: (1) the row's `applied` and `swept` times are
    /// not raised: no stream of the collection is ended by it; (2) its `webhook` time is raised: a webhook is told of the
    /// change by the row, because the entry is gone; (3) the other collection's mark holds no time; (4) at the mint of the
    /// time (`run_after_the_next_mint`, which runs after the mint and before the commit, on the thread of the pass) g is
    /// still in the committed log: one transaction removes the entry and raises the time. RED before the fix at 2.
    #[test]
    fn retention_taking_a_held_change_raises_the_webhook_time_of_its_collection_and_only_that() {
        let HeldAbove { _dirs, b, g, .. } = a_change_held_above_the_cap();
        let b = std::sync::Arc::new(b);
        let at_the_mint = std::sync::Arc::new(parking_lot::Mutex::new(None::<bool>));
        let (reader, seen) = (std::sync::Arc::clone(&b), std::sync::Arc::clone(&at_the_mint));
        crate::collection_mark::seam::run_after_the_next_mint(move || {
            *seen.lock() = Some(reader.has_oplog_entry(&g).unwrap());
        });

        retention_just_above(&b, &g);

        assert!(
            !b.has_oplog_entry(&g).unwrap(),
            "CLAIM (retention, setup read): the pass removed g from B's log"
        );
        let row = mark_of(&b, "orders");
        assert!(
            row.applied.is_none() && row.swept.is_none(),
            "CLAIM (retention, 1): retention raises neither `applied` nor `swept`: {row:?}"
        );
        assert!(
            row.webhook.is_some(),
            "CLAIM (retention, 2): retention raises the `webhook` time of the collection it took g \
             from: {row:?}"
        );
        let other = mark_of(&b, "other");
        assert!(
            other.is_empty(),
            "CLAIM (retention, 3): the mark of the other collection holds no time: {other:?}"
        );
        assert_eq!(
            *at_the_mint.lock(),
            Some(true),
            "CLAIM (retention, 4): at the mint of the time g is still in the committed log, so one \
             transaction removes it and raises the time (`Some(true)`); `None` is a seam that did \
             not run"
        );
    }

    /// Retention takes a change the witnessed vector has passed, whose held mark still stands (a cover, as a batch with
    /// no window, raised the vector and left the mark). SETUP READS: the vector has passed g; g's mark still stands; the
    /// cover raised no time. CLAIM: the row's mark holds no time: the receiver's place covers the change, and a notice
    /// for it would be one for nothing. GREEN today.
    #[test]
    fn retention_taking_a_held_change_the_witnessed_vector_has_passed_raises_no_time() {
        let HeldAbove { _dirs, w, b, g } = a_change_held_above_the_cap();
        b.apply_batch(&everything_of(&w)).unwrap();
        let witnessed = b.witnessed_vector().unwrap();
        assert!(
            witnessed.get(g.origin()) >= g.hlc
                && b.held_marks_covered_by(&witnessed)
                    .unwrap()
                    .iter()
                    .any(|(span, stamps)| span.origin == g.origin() && stamps.contains(&g.hlc)),
            "CLAIM (retention covered, setup read): the cover raised B's witnessed vector past g \
             and left g's held mark: {witnessed:?}"
        );
        assert!(
            mark_of(&b, "orders").is_empty(),
            "CLAIM (retention covered, setup read): the cover raised no time"
        );

        retention_just_above(&b, &g);

        assert!(
            !b.has_oplog_entry(&g).unwrap(),
            "CLAIM (retention covered, setup read): the pass removed g from B's log"
        );
        let row = mark_of(&b, "orders");
        assert!(
            row.is_empty(),
            "CLAIM (retention covered, 1): a change the witnessed vector had passed raises no \
             time: {row:?}"
        );
    }

    /// Retention takes an index's creation that B holds under a held mark above its cap (a page restored the definition
    /// and logged it again, under `Hold`): it is not a document change. W makes `shop.orders` and then an index on it, B
    /// takes the collection by a page, and B writes one more entry (the creation is not the newest of its log). PREMISES:
    /// the creation of the index is in B's log under a held mark, above B's witnessed vector, and it is the only held
    /// mark, so no document change is held; SETUP READ: the page raised no time. CLAIM: the row's mark holds no time. GREEN
    /// today.
    #[test]
    fn retention_taking_a_held_index_creation_raises_no_time() {
        let (w, _dw) = engine();
        let (b, _db) = engine();
        w.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        pause();
        w.create_index(
            "shop",
            "orders",
            vec![crate::IndexField::ascending("v")],
            false,
            Some("by_v".into()),
        )
        .unwrap();
        let made = w.get_collection("shop", "orders").unwrap().indexes[0]
            .created
            .expect("premise: the index carries the stamp it was made at");
        take_by_pages(&b, &w, CollectionId::derive("shop", "orders"));
        pause();
        let on_b = b.get_collection("shop", "orders").unwrap();
        b.insert(&on_b, doc! { "_id": 5i64, "v": "five" }).unwrap();
        assert!(
            b.witnessed_vector().unwrap().get(made.origin()) < made.hlc
                && b.oplog_entry(&made).unwrap().is_some_and(|e| e.kind == OpKind::CreateIndex)
                && holds_a_held_mark(&b, &made)
                && b.held_len().unwrap() == 1,
            "premise (retention index): the index's creation is in B's log under the only held \
             mark, above its witnessed vector"
        );
        assert!(
            mark_of(&b, "orders").is_empty(),
            "CLAIM (retention index, setup read): the page raised no time"
        );

        retention_just_above(&b, &made);

        assert!(
            !b.has_oplog_entry(&made).unwrap(),
            "CLAIM (retention index, setup read): the pass removed the creation from B's log"
        );
        let row = mark_of(&b, "orders");
        assert!(
            row.is_empty(),
            "CLAIM (retention index, 1): the removal of an index's creation raises no time: {row:?}"
        );
    }

    /// The time retention raised survives a backup and a restore: the restored row holds the time the member it came from
    /// held. [`a_change_held_above_the_cap`]; retention takes g; backup, restore, open. SETUP READ: the restored log
    /// does not hold g. CLAIM: the restored row's `webhook` time is a time, and the one the source held. RED before the
    /// fix: the source holds none.
    #[test]
    fn the_webhook_time_a_retention_pass_raised_survives_a_restore() {
        let HeldAbove { _dirs, b, g, .. } = a_change_held_above_the_cap();
        retention_just_above(&b, &g);
        assert!(
            !b.has_oplog_entry(&g).unwrap(),
            "CLAIM (restore, setup read): the pass removed g from the source's log"
        );
        let source = mark_of(&b, "orders").webhook;
        let mut backup = Vec::new();
        b.backup_to(&mut backup, WalkScope::Request).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        crate::backup::restore(&path, &mut backup.as_slice()).unwrap();
        let restored = Engine::open(&path).unwrap();
        assert!(
            !restored.has_oplog_entry(&g).unwrap(),
            "CLAIM (restore, setup read): the restored log does not hold g"
        );

        let carried = mark_of(&restored, "orders").webhook;

        assert!(
            carried.is_some() && carried == source,
            "CLAIM (restore, 1): the restored row's `webhook` time is the one the source held: \
             source {source:?}, restored {carried:?}"
        );
    }
}
