//! redb-backed storage engine for KimmyDB.
//!
//! Owns the on-disk layout: collections, documents, secondary indexes, and the
//! oplog. Every mutation appends exactly one oplog entry *in the same
//! transaction* as the change itself, so the log can never disagree with the
//! data — which is what lets change streams, the embedding pipeline, and
//! cluster anti-entropy all read the same log and trust it.

#![allow(dead_code)]
// Tests build stores with redb directly; production opens them only after the
// check before the open (ADR-190, and `disallowed-methods` in clippy.toml).
#![cfg_attr(test, allow(clippy::disallowed_methods))]

mod arrival_high_water;
pub mod backup;
mod capture;
pub mod check;
mod checkpoint_sync;
pub mod class_step;
pub mod clock_bound;
pub mod codec;
mod combiner;
pub mod containment;
mod database_tombstone;
pub mod definition_digest;
pub mod definition_probe;
mod definition_repair;
pub mod digest_probe;
pub mod divergence;
pub mod docs;
pub mod engine;
pub mod error;
pub mod expiry;
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod faults;
pub mod format;
pub mod gc;
pub mod own_clock;
// The mark: what changed a read of a collection with no event of its own (R2).
mod collection_mark;
pub mod collection_names;
#[cfg(test)]
mod collection_names_tests;
#[cfg(test)]
mod commit_bytes_tests;
mod commit_log;
#[cfg(test)]
mod concerning_tests;
// The field path of a write (insert, replace, delete) over a record's merge state.
#[cfg(test)]
mod append_only_tests;
#[cfg(test)]
mod collection_replaced_stream_tests;
#[cfg(test)]
mod combined_mutation_tests;
#[cfg(test)]
mod conflict_event_tests;
mod conflict_winner;
#[cfg(test)]
mod database_drop_loss_tests;
mod empty_collector;
mod empty_cutoff;
mod ended_marks;
mod field_write;
mod flushed_reads;
#[cfg(test)]
mod flushed_reads_tests;
#[cfg(test)]
mod fresh_record_tests;
pub mod health;
pub mod hold_meter;
pub mod index;
#[cfg(test)]
mod index_entries_tests;
mod join;
#[cfg(feature = "lab-hooks")]
pub mod lab_hooks;
mod late_drop;
mod leaf_order;
#[cfg(test)]
mod leaf_order_tests;
mod live_count;
pub mod live_digest;
mod live_walk;
mod log_walk_ahead;
#[cfg(test)]
mod log_walk_ahead_tests;
#[cfg(test)]
mod loss_order_tests;
mod loss_pending;
#[cfg(test)]
mod loss_stream_tests;
pub mod merge;
pub mod meta;
pub mod migrate;
mod missing;
pub mod modify;
pub mod open_progress;
mod out_loss;
#[cfg(test)]
mod out_loss_cell_tests;
#[cfg(test)]
mod out_loss_field_tests;
#[cfg(test)]
mod out_loss_late_tests;
#[cfg(test)]
mod out_loss_record_tests;
#[cfg(test)]
mod out_loss_tests;
#[cfg(test)]
mod out_loss_window_tests;
#[cfg(test)]
mod out_replaced_stream_tests;
mod out_retained;
#[cfg(test)]
mod out_retained_tests;
pub mod purge;
mod purge_order;
#[cfg(test)]
mod purge_order_tests;
pub mod refusal_hint;
mod register;
mod register_carry;
#[cfg(test)]
mod register_carry_tests;
#[cfg(test)]
mod register_compaction_tests;
pub mod register_detector;
#[cfg(test)]
mod register_detector_tests;
pub mod register_repair;
#[cfg(test)]
mod register_repair_storage_tests;
mod remake;
#[cfg(test)]
mod replicated_run_tests;
mod replicated_tables;
mod retention_record;
pub mod rewind;
mod side_by_side;
pub mod snapshot;
#[cfg(test)]
mod source_files;
mod state_memory;
#[cfg(test)]
mod state_memory_tests;
mod store_lock;
pub mod summaries;
pub mod sync;
pub mod tables;
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub mod test_pull;
mod tombstone_horizon;
pub mod validator;
pub mod vector_aside;
mod vector_removal;
mod vector_rewind;
mod vector_set;
mod vector_source;
pub mod vectors;
mod vectors_owed;
pub mod verified;
pub mod violations_table;
#[cfg(test)]
mod violations_table_tests;
mod wal;
pub mod walk;
pub use validator::{
    Compiled as CompiledValidator, VIOLATIONS_PAGE_MAX, VIOLATIONS_SCAN_PAGE, ValidationCount,
    ValidatorViolations, check_validator_spec,
};
pub use verified::VerifiedWalk;
pub use violations_table::{BackfillStep, ViolationsSnapshot};
pub use walk::WalkScope;
pub mod watch;
pub mod writer_hold;

/// Test seams of a drop's stops and of the floor's read: where a stop or a failed read lands in a late drop's sweep, in
/// its pass over the vector shadow's rows, in a database's drop, and in the read of a collection's floor, for the rows
/// of kimmy-api that `#[cfg(test)]` hooks cannot reach. Test builds and `test-hooks` only, which only
/// `[dev-dependencies]` turn on. Each is a thread-local, armed and fired on the thread that applies, drops or reads (a
/// test's own), and one-shot. **None of them writes anything**: each answers an error where a real stop or a full disk
/// would, or counts, and a build without them has no seam, no count and no ask.
#[cfg(any(test, feature = "test-hooks"))]
pub mod drop_seams {
    use std::cell::Cell;

    use kimmy_core::ids::CollectionId;

    use crate::error::{Result, StopReason, StorageError};

    thread_local! {
        /// The collection whose next read of its floor on this thread fails.
        static FAIL_THE_FLOOR_READ_OF: Cell<Option<CollectionId>> = const { Cell::new(None) };
        /// How many reads of a floor on this thread the seam above has failed.
        static FLOOR_READS_FAILED: Cell<usize> = const { Cell::new(0) };
        /// Stop a late drop's sweep on this thread once this many of its chunks have committed since the arming.
        static STOP_THE_SWEEP_AFTER: Cell<Option<usize>> = const { Cell::new(None) };
        /// The chunks a late drop's sweep committed on this thread since the last arming of the stop above.
        static SWEEP_CHUNKS: Cell<usize> = const { Cell::new(0) };
        /// Stop the next pass over a vector shadow's rows on this thread after its last chunk, before its end.
        static STOP_THE_SHADOW_PASS: Cell<bool> = const { Cell::new(false) };
        /// Stop the next database drop on this thread after its record, before its burials.
        static STOP_THE_DATABASE_DROP: Cell<bool> = const { Cell::new(false) };
    }

    /// **S-floor** (ST-21): the next read on this thread of `id`'s floor ([`crate::Engine`]'s `floor_in`, which T's
    /// read goes through) answers an I/O error carrying [`crate::ARMED_FAULT`], as a full disk would, and disarms. A
    /// read of any other collection's floor passes, and leaves it armed. A thread-local because `floor_in` takes no
    /// engine, so [`crate::Engine::fail_next_for_test`] cannot reach it; so it holds only where the read runs on the
    /// arming thread. Any read of that floor fires it, an apply's as much as a stream's.
    pub fn fail_the_next_floor_read_for_tests(id: CollectionId) {
        FAIL_THE_FLOOR_READ_OF.with(|armed| armed.set(Some(id)));
    }

    /// How many reads of a floor S-floor has failed on this thread so far: its own count, to show it fired.
    pub fn floor_reads_failed_for_tests() -> usize {
        FLOOR_READS_FAILED.with(Cell::get)
    }

    /// At the read of `id`'s floor: the armed fault, where S-floor is armed for `id`.
    pub(crate) fn fail_the_floor_read_if_armed(id: CollectionId) -> Result<()> {
        if FAIL_THE_FLOOR_READ_OF.with(Cell::get) != Some(id) {
            return Ok(());
        }
        FAIL_THE_FLOOR_READ_OF.with(|armed| armed.set(None));
        FLOOR_READS_FAILED.with(|failed| failed.set(failed.get() + 1));
        Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            crate::engine::ARMED_FAULT,
        )))
    }

    /// **S-sweep** (WH-3k, WH-5b): a late drop's sweep on this thread answers `Stopping` at its stop ask between two
    /// chunks once `chunks` of its chunks have committed since this call, as the node's stop does there, and disarms.
    /// `0` stops it before its first chunk, ahead of its definitions and of the commit that records what it owes. The
    /// chunks that landed stand; the rest is run by the next sweep of the collection, at a start
    /// ([`crate::Engine::reconcile_late_drops`]) or by the drop arriving again. Resets the count below to zero.
    pub fn stop_the_sweep_after_chunks_for_tests(chunks: usize) {
        SWEEP_CHUNKS.with(|count| count.set(0));
        STOP_THE_SWEEP_AFTER.with(|armed| armed.set(Some(chunks)));
    }

    /// How many chunks a late drop's sweep has committed on this thread since S-sweep was last armed: its own count.
    pub fn sweep_chunks_committed_for_tests() -> usize {
        SWEEP_CHUNKS.with(Cell::get)
    }

    /// After a chunk of a late drop's sweep commits.
    pub(crate) fn a_sweep_chunk_committed() {
        SWEEP_CHUNKS.with(|count| count.set(count.get() + 1));
    }

    /// At a late drop's sweep's stop ask between two chunks: `Stopping` where S-sweep is armed and its chunks have
    /// committed.
    pub(crate) fn stop_the_sweep_if_armed() -> Result<()> {
        let Some(chunks) = STOP_THE_SWEEP_AFTER.with(Cell::get) else { return Ok(()) };
        if SWEEP_CHUNKS.with(Cell::get) < chunks {
            return Ok(());
        }
        STOP_THE_SWEEP_AFTER.with(|armed| armed.set(None));
        Err(StorageError::Stopping(StopReason::Shutdown))
    }

    /// **S-shadow** (WH-62): the next pass on this thread over a vector shadow's rows by what they were made from
    /// answers `Stopping` once its last chunk has committed, before the collection's record of the sweep it owes is
    /// cleared, and disarms: the collection's floor is at the drop and the record still stands. The pass is finished by
    /// the next sweep of the collection, or at a start ([`crate::Engine::reconcile_late_drops`]).
    pub fn stop_the_shadow_pass_before_its_end_for_tests() {
        STOP_THE_SHADOW_PASS.with(|armed| armed.set(true));
    }

    /// At the end of the pass over a shadow's rows, before the record is cleared: `Stopping` where S-shadow is armed.
    pub(crate) fn stop_the_shadow_pass_if_armed() -> Result<()> {
        if STOP_THE_SHADOW_PASS.with(|armed| armed.replace(false)) {
            return Err(StorageError::Stopping(StopReason::Shutdown));
        }
        Ok(())
    }

    /// **S-db** (WH-3e): the next [`crate::Engine::drop_database`] on this thread of a database that exists answers as a
    /// stop at the drain's deadline would at its first burial: once the database's drop record has committed, before
    /// any collection is buried, and disarms. The record stands, and the collections it covers are buried by
    /// [`crate::Engine::bury_under_database_tombstones`] (or at a start, by
    /// [`crate::Engine::reconcile_database_tombstones`]).
    pub fn stop_the_next_database_drop_before_its_burials_for_tests() {
        STOP_THE_DATABASE_DROP.with(|armed| armed.set(true));
    }

    /// In a database's drop, after its record and before its burials: whether S-db is armed, which disarms it.
    pub(crate) fn the_database_drop_stops_here() -> bool {
        STOP_THE_DATABASE_DROP.with(|armed| armed.replace(false))
    }
}

#[cfg(test)]
mod decimal_cost_tests;
#[cfg(test)]
mod key_walk_tests;

#[cfg(test)]
mod database_drop_tests;

#[cfg(test)]
mod epoch_tests;

#[cfg(test)]
mod containment_tests;

#[cfg(test)]
mod field_write_tests;

#[cfg(test)]
mod merge_policy_tests;

#[cfg(test)]
mod converge_tests;

#[cfg(test)]
mod converge_field_tests;

#[cfg(test)]
mod definition_levels_tests;
#[cfg(test)]
mod definition_repair_tests;

#[cfg(test)]
mod field_apply_tests;

#[cfg(test)]
mod field_digest_tests;

#[cfg(test)]
mod clock_bound_entry_tests;

#[cfg(test)]
mod clock_bound_document_tests;
#[cfg(test)]
mod clock_bound_tombstone_tests;

#[cfg(test)]
mod database_drop_stage_tests;

#[cfg(test)]
mod swap_kind_tests;

#[cfg(test)]
mod register_tests;

#[cfg(test)]
mod rule_b_tests;

#[cfg(test)]
mod one_binding_tests;

pub mod unbound_stages;

#[cfg(test)]
mod unbound_stages_tests;

#[cfg(test)]
mod abandon_tests;

#[cfg(test)]
mod release_effect_tests;

#[cfg(test)]
mod own_release_tests;

#[cfg(test)]
mod parked_stop_tests;

#[cfg(test)]
mod staging_row_tests;

#[cfg(test)]
mod staging_delivery_tests;

#[cfg(test)]
mod ldrop_tests;

#[cfg(test)]
mod stage_name_tests;

#[cfg(test)]
mod stage_copy_tests;

#[cfg(test)]
mod resolve_tests;

#[cfg(test)]
mod burial_tests;

#[cfg(test)]
mod logical_drop_tests;

#[cfg(test)]
mod seed_asymmetry_tests;

#[cfg(test)]
mod seed_door_tests;

#[cfg(test)]
mod out_bind_abandon_tests;
#[cfg(test)]
mod out_bind_cluster_tests;
#[cfg(test)]
mod out_bind_rows_tests;
#[cfg(test)]
mod out_bind_tests;
#[cfg(test)]
mod out_counter_tests;

#[cfg(test)]
mod join_tests;

#[cfg(test)]
mod shadow_burial_tests;

#[cfg(test)]
mod definition_floor_tests;

#[cfg(test)]
mod carried_drop_tests;
#[cfg(test)]
mod paged_register_carry_tests;

#[cfg(test)]
mod resolve_row_property_tests;

#[cfg(test)]
mod adopted_creation_tests;

#[cfg(test)]
mod creation_check_guard_tests;

#[cfg(test)]
mod gone_arm_guard_tests;

#[cfg(test)]
mod register_guard_tests;

#[cfg(test)]
mod ended_marks_tests;

#[cfg(test)]
mod swap_database_drop_rows_tests;

#[cfg(test)]
mod shadow_sweep_marker_guard_tests;
#[cfg(test)]
mod swap_routes_tests;

#[cfg(test)]
mod backup_log_tests;
#[cfg(test)]
mod backup_register_tests;
#[cfg(test)]
mod check_log_tests;

#[cfg(test)]
mod register_retention_tests;

#[cfg(test)]
mod names_and_options_tests;

#[cfg(test)]
mod unit_s_shadow_tests;

#[cfg(test)]
mod definition_door_tests;
#[cfg(test)]
mod recreate_tests;
#[cfg(test)]
mod register_growth_bench;

#[cfg(test)]
mod d10_tests;

#[cfg(test)]
mod purge_defer_tests;

#[cfg(test)]
mod doomed_call_tests;

#[cfg(test)]
mod own_clock_tests;

#[cfg(test)]
mod clock_bound_state_tests;

#[cfg(test)]
mod clock_bound_frame_tests;

#[cfg(test)]
mod missing_tests;

#[cfg(test)]
mod clock_bound_claim_tests;

#[cfg(test)]
mod join_retention_tests;

#[cfg(test)]
mod field_snapshot_tests;

#[cfg(test)]
mod carried_delete_state_tests;

#[cfg(test)]
mod carried_delete_join_tests;

#[cfg(test)]
mod expiry_form_tests;

#[cfg(test)]
mod expiry_reader_tests;

#[cfg(test)]
mod expired_versions_tests;

#[cfg(test)]
mod sweep_tombstone_tests;

#[cfg(test)]
mod rewind_field_tests;

#[cfg(test)]
mod floor_filter_tests;

#[cfg(test)]
mod sweep_rewrite_tests;

#[cfg(test)]
mod sweep_resume_tests;

#[cfg(test)]
mod state_hold_tests;

#[cfg(test)]
mod state_hold_rule_tests;

#[cfg(test)]
mod held_gap_tests;

#[cfg(test)]
mod tombstone_horizon_tests;

// The break-the-guard tests of the repair build's third review: the never-resurrect schedules
// and the random-history oracle.
#[cfg(test)]
mod revc_break_tests;

#[cfg(test)]
mod keep_later_writes_tests;

#[cfg(test)]
mod definition_digest_tests;

#[cfg(test)]
mod unkeyed_tests;

#[cfg(test)]
mod definition_probe_tests;

#[cfg(test)]
mod refusal_hint_tests;

#[cfg(test)]
mod snapshot_stamp_tests;

#[cfg(test)]
mod vector_width_tests;

#[cfg(test)]
mod life_supersession_tests;

#[cfg(test)]
mod cut_origin_tests;
#[cfg(test)]
mod gone_creation_tests;
#[cfg(test)]
mod stream_floor_tests;
#[cfg(test)]
mod sweep_marker_tests;

#[cfg(test)]
mod convergence_model_tests;

#[cfg(test)]
mod later_life_stop_tests;

#[cfg(test)]
mod young_stamp_model_tests;

#[cfg(test)]
mod decimal_definition_tests;
#[cfg(test)]
mod pending_write_rows_tests;
#[cfg(test)]
mod plain_life_tests;
#[cfg(test)]
mod size_cap_tests;
#[cfg(test)]
mod snapshot_pages_tests;
#[cfg(test)]
mod validator_tests;
#[cfg(test)]
mod writer_reread_tests;

#[cfg(test)]
mod log_capture;
#[cfg(feature = "test-hooks")]
pub use live_walk::stop_open_after_rows_for_test;

pub use clock_bound::{ClockBound, ClockRefusal, ClockStop, DEFAULT_MAX_CLOCK_SKEW_MS};
pub use collection_names::Feature;
pub use commit_log::directory as commit_log_directory;
pub use commit_log::{
    CHECKPOINT_BUCKETS_US, CommitLogReading, LOG_APPEND_BUCKETS_US, LogWait, Timings as LogTimings,
};
pub use conflict_winner::{ConflictReport, ConflictWinner};
pub use database_tombstone::{Buried, BuriedCollection, Swept};
pub use definition_digest::{DefinitionKey, DefinitionKind};
pub use definition_probe::{
    DefinitionAnswered, DefinitionAsk, DefinitionDefer, DefinitionEntry, DefinitionOutcome,
    DefinitionReply, DefinitionRound, DefinitionVerdict, WireDefinition, WireRefusal,
};
pub use definition_repair::{DEFINITION_RESULTS, DefinitionRestore};
pub use digest_probe::{
    ANSWER_KEY_BYTES, ASK_KEY_BYTES, Defer, DigestAnswered, DigestAsk, DigestEntry, DigestMarks,
    DigestOutcome, DigestPlan, DigestReply, DigestRound, DigestVerdict, RAISED_CUT, SCAN_BYTES,
    SCAN_WALL, ScanBudget, SelfCheck, Uncovered,
};
pub use divergence::{
    DivergenceTracker, Findings as DivergenceFindings, LocalState as DivergenceLocalState,
    PeerAnswer as DivergencePeerAnswer, compare as compare_divergence, next_probe,
};
pub use docs::{
    BulkInsertError, ID_FIELD, RawDocReadOutcome, Seen, UndecodableDelete, WriteOutcome, WriteScope,
};
pub use engine::Arrival;
#[cfg(any(test, feature = "test-hooks"))]
pub use engine::{ARMED_FAULT, FailPoint};
pub use engine::{
    BuryCause, LIFE_BURIAL_LABELS, OUT_BURIAL_CAUSES, OUT_LOSS_DROP_REASONS, OUT_LOSS_KINDS,
    REGISTER_COMPACTED_TABLES, SNAPSHOT_SKIP_LABELS,
};
pub use engine::{
    CacheReading, DurabilityClass, Engine, NotClosed, OpenOptions, PendingBind, RepairsAtOpen,
    Resolved, WRITER_HOLD_BUCKETS_US, WRITER_HOLD_WARN, WRITER_WAIT_BUCKETS_US, WriterHoldSnapshot,
    WriterHolder, WriterWaitSnapshot, blocking, metered_writer_wait, with_write_wait_budget,
};
pub use engine::{parse_test_clock_offset_secs, physical_now_ms, set_test_clock_offset_secs};
pub use error::{
    Applied, OUT_TARGET_CHANGE_KINDS, OutTargetChange, RefusedKind, Result, StopReason,
    StorageError,
};
pub use expiry::{ExpiryOutcome, MAX_EXPIRED_PER_PASS, ttl_indexes};
pub use gc::{GcOutcome, RetentionPolicy};
pub use hold_meter::{
    Component as HoldComponent, HoldDecomposition, Phase as HoldPhase, SERVE_WALK_BUCKETS_US,
    ServeSnapshot, ServeWalk, WalkPath,
};
pub use index::{
    CandidateOrder, CoveredExactKey, CoveredExactPageOutcome, CoveredExactPageParams,
    CoveredIndexScan, Dropped, INLINE_COVERED_FIND_CAP, INLINE_COVERED_FIND_MAX_SCANNED, IndexScan,
    IndexScanOutcome, KeyHold, ScanExtras, UnkeyedPage,
};
pub use join::FloorAdopted;
pub use late_drop::{
    RemovalCause, RemovalPending, RemovalTime, ServedPhysical, StandingStage, WebhookCollectionView,
};
pub use loss_pending::LossRefusal;
pub use merge::{SinkCounts, SinkMode, SinkOutcome, WhenMatched};
pub use meta::{
    CollectionMark, CollectionMeta, DatabaseMeta, Enforcement, IndexField, IndexMeta, VectorConfig,
};
pub use modify::{
    Candidates, MAX_CHUNK_DOCS, MatchHold, ModifyManyOutcome, ModifyOutcome, ModifySpec,
};
pub use open_progress::{
    OpenPhase, OpenSnapshot, open_snapshot, open_stop_requested, request_open_stop, set_open_phase,
};
pub use own_clock::OwnStampRefusal;
pub use purge::PurgeCounters;
pub use refusal_hint::{HintKind, RefusalHint};
pub use register_carry::register_limit;
pub use register_detector::{
    DbFactHashes, DropCompareReply, EMPTY_FACT_HASH, ListedRegisterFact, MissingRegisterFact,
    PassedMarks, RegisterDetectorAsk, RegisterDetectorFinding, RegisterDetectorReply,
    RegisterDetectorReplyWithState, RegisterDropKind, RegisterFact, RegisterFactAnswer,
    RegisterFactKind, RegisterStateComparison, RegisterStateDbHash, RegisterStateReply,
    compare_state_hashes, drop_covered_by_serving_vector, fact_eligible_for_peer_record,
};
pub use register_repair::{
    MAX_ASK_FACTS, PendingRegisterRepairRecord, RegisterConfirmationOutcome, RegisterGrantDischarge,
};
#[cfg(any(test, feature = "test-hooks"))]
pub use snapshot::SnapshotReaderHook;
pub use snapshot::{
    CARRY_DROP_FACTS, CARRY_NAMES, CARRY_OPTIONS, CARRY_REGISTER_DROPS, CARRY_REGISTER_EVENTS,
    CARRY_REGISTER_PARKED, CARRY_REGISTER_STAGES, CarriedFactNote, CarriedRow, Carry, CarryCursor,
    CollectionState, CursorLiveReasons, LEFT_IDS_NAMED, RegisterCarry, SNAPSHOT_PAGE,
    SNAPSHOT_PAGE_BYTES, ScopedRegisterAnswer, ServeVerdict, SnapshotApplied, SnapshotCursor,
    SnapshotDoc, SnapshotPage, SnapshotPolicy, SnapshotProgress, SnapshotTombstone,
};
pub use state_memory::{Room, before_a_large_write, give_back};
pub use summaries::{SummariesOff, SummaryGuard, SummaryWriteOutcome};
pub use sync::{
    EntryWait, MarkedRange, PeerWindow, PullTiming, SERVED_WINDOW_BYTES, SyncOutcome,
    UnknownCollection, WindowEnd, coverage_up_to, is_delivered_to_consumers, lacks_collected,
    lag_behind_ms, lag_beyond_horizon_ms,
};
pub use vector_source::{
    SourceMetaRead, SourceRead, extract_text, oldest_counted_cell, source_version, text_fingerprint,
};
pub use vectors::{
    HydratedVectorHit, LiveHydratedVectorHit, RawVector, RescanPut, VectorWrite, VectorsOff,
};
pub use watch::{
    ArrivalWindow, ChangeEvent, ChangeStream, ExamineBudget, InvalidateReason, Met, OplogWindow,
    Reader, ResumeRefusal, ResumeVerdict, Shown, ShownForDelivery, Turn, WatchOptions, WatchScope,
    WindowRoom, set_test_serve_walk_budget, set_test_serve_walk_linear,
};
#[cfg(test)]
mod gate_rows_tests;
#[cfg(test)]
mod keep_by_page_tests;
#[cfg(test)]
mod keep_by_row_tests;
#[cfg(test)]
mod log_keeps_tests;
#[cfg(test)]
mod loss_apply_tests;
#[cfg(test)]
mod loss_emission_tests;
#[cfg(test)]
mod loss_entry_tests;
#[cfg(test)]
mod loss_free_digest_tests;
#[cfg(test)]
mod loss_lifecycle_tests;
#[cfg(test)]
mod loss_limits_tests;
#[cfg(test)]
mod plain_life_n_rows_tests;
#[cfg(test)]
mod plain_life_page_rows_tests;
#[cfg(test)]
mod purge_remake_tests;
#[cfg(test)]
mod remake_loss_tests;
#[cfg(test)]
mod remake_page_tests;
#[cfg(test)]
mod shadow_forcing_tests;
#[cfg(test)]
mod shadow_rules_tests;
#[cfg(test)]
mod survivor_rows_tests;
#[cfg(test)]
mod tombstone_id_tests;

#[cfg(test)]
mod arrival_position_tests;

#[cfg(test)]
mod retention_record_tests;

#[cfg(test)]
mod rewind_slice_tests;
#[cfg(test)]
mod spent_lives_tests;
#[cfg(test)]
mod st_c1_tests;
#[cfg(test)]
mod st_conflict_h_tests;
#[cfg(test)]
mod st_figure_tests;
#[cfg(test)]
mod st_mark_tests;
#[cfg(test)]
mod st_n1_tests;
#[cfg(test)]
mod st_n1d_tests;
#[cfg(test)]
mod st_r3_tests;
#[cfg(test)]
mod st_repair_tests;
#[cfg(test)]
mod st_s2_tests;
#[cfg(test)]
mod st_v1_tests;
#[cfg(test)]
mod unsendable_tests;
#[cfg(test)]
mod vector_aside_tests;
#[cfg(test)]
mod vector_cutoff_tests;
#[cfg(test)]
mod vector_lives_tests;
#[cfg(test)]
mod vector_widen_tests;
