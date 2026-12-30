//! Process counters behind `/metrics`.
//!
//! Plain atomics rather than a metrics framework. The endpoint renders
//! Prometheus text directly, the set of series is small and fixed, and a
//! registry would add a dependency and an abstraction to hold nine numbers.
//!
//! # What is deliberately not here
//!
//! **Per-collection series.** `/metrics` is unauthenticated, and a series per
//! collection would put the schema on it. The endpoint has always reported
//! counts rather than names for that reason.
//!
//! The two absences ADR-043 recorded are now filled, each on the terms that
//! kept it out. The latency histogram's buckets were **measured**, not
//! guessed — end-to-end against a release build, conditions in ADR-046 — and
//! replication lag is **pushed here by the replication loop**, which is the
//! only place a peer's version vector exists.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

/// Upper bounds of `kimmy_backup_duration_seconds`, in microseconds (ADR-170).
///
/// A backup reads the whole store, so its duration follows the store's size and
/// whether the file is in page cache, not the request: measured from 15 s for
/// an 800 MB backup to 1,903 s for a 4.29 GB one on a cold cache. The bounds
/// run from a second to the hour, which brackets both with room either side;
/// anything longer lands in `+Inf`, which is what an operator should be looking
/// at anyway.
pub const BACKUP_BUCKETS_US: [u64; 10] = [
    1_000_000,
    5_000_000,
    15_000_000,
    30_000_000,
    60_000_000,
    120_000_000,
    300_000_000,
    600_000_000,
    1_800_000_000,
    3_600_000_000,
];

/// Histogram bucket upper bounds, in microseconds.
///
/// Chosen from measurement, not preference (ADR-046): end-to-end against a
/// release build, point reads (`GET /docs/{id}`) run p50 ≈ 250 µs / p99 under
/// 1 ms, filtered finds ≈ 1.4–2.6 ms, single-document inserts p50 ≈ 6 ms —
/// one durable commit each — and a 10k-document aggregation 10–43 ms. The
/// buckets bracket those clusters with headroom on both ends; the wide top
/// bucket exists so a stall shows as a shape change rather than vanishing
/// into `+Inf`.
const LATENCY_BUCKETS_US: [u64; 12] =
    [100, 250, 500, 1_000, 2_500, 5_000, 10_000, 25_000, 50_000, 100_000, 1_000_000, 10_000_000];

/// The `kimmy_epoch_origins` help line. A constant rather than text in the page's
/// format string: the configuration-message scan in `kimmyd` reads a sentence that
/// ends in a section name and is followed by that string's newline escape as a setting.
const EPOCH_ORIGINS_HELP: &str = "Origins (node and epoch) in this member's own version vector.";

/// Every counter as a plain value, for a reader that is not the renderer.
///
/// A value struct rather than an accessor per counter: the OTLP bridge wants
/// all of them, once, and twenty-five getters would be twenty-five things to
/// forget when a counter is added. See [`Metrics::snapshot`].
/// What the storage engine, the vector cache and the kernel report at the
/// moment a reader asks: the block `/metrics` renders ahead of the process
/// counters, and the one the OTLP bridge reads beside them (ADR-142).
///
/// Read by the caller, which has the engine, and handed in: this type holds
/// no database handle, and the two readers — the `/metrics` handler and the
/// bridge's export callback — each take a fresh reading so neither reports a
/// window the other measured. Every field is a level or a monotonic count,
/// so a reading taken at read time is exact.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageReadings {
    pub databases: u64,
    pub collections: u64,
    pub unique_violations: u64,
    pub commits: u64,
    pub fsyncs: u64,
    pub commits_grouped: u64,
    pub storage_bytes: u64,
    /// The commit log and its checkpoints (`Engine::commit_log_reading`, ADR-305).
    pub commit_log: kimmy_storage::CommitLogReading,
    /// Entries in the oplog now (`Engine::oplog_entries`), and what the walk
    /// that last verified the version vector read, which is zero with no
    /// record: the next open walks (`Engine::version_vector_verified`,
    /// ADR-173's addendum of 2026-09-26).
    pub oplog_entries: u64,
    /// Origins (node and epoch) in this member's own version vector: its length
    /// at the moment of the reading (`Engine::version_vector`). A restore adds
    /// one, because the restored member writes under a new epoch.
    pub epoch_origins: u64,
    pub oplog_verified: kimmy_storage::VerifiedWalk,
    /// The repair redb made when the store was opened, by whether it rolled
    /// back the latest commit (`Engine::repairs_at_open`, ADR-204).
    pub store_repairs: kimmy_storage::RepairsAtOpen,
    /// The storage engine's page cache: its fill (read cache and write
    /// buffer together), evictions, and page reads hit and missed, since the
    /// database was opened (`Engine::cache_reading`).
    pub storage_cache: kimmy_storage::CacheReading,
    /// How large the page cache may grow (`Engine::cache_max_bytes`, ADR-316).
    pub storage_cache_max_bytes: u64,
    pub vector_index_cache_bytes: u64,
    /// How large the cache of the vector graphs may grow, zero for no bound (`IndexCache::max_bytes`, ADR-316).
    pub vector_index_cache_max_bytes: u64,
    /// Resident HNSW graphs served while their rebuild, or the judging of the
    /// snapshot they came from, is due (`IndexCache::stale_graphs`, ADR-245).
    pub vector_graphs_stale: u64,
    /// HNSW builds queued or running, one per collection
    /// (`IndexCache::builds_pending`, ADR-245).
    pub vector_graph_builds_pending: u64,
    /// The highest sampled unreached score among the graphs this process
    /// built (`IndexCache::unreached_sample`, ADR-241).
    pub vector_graph_unreached_sample: u64,
    /// This process's resident memory and its high-water mark, as the
    /// kernel reports them ([`ProcessMemory`], ADR-147). The figure a
    /// container memory limit is enforced against, which neither of the two
    /// byte gauges above is.
    pub process_resident_bytes: u64,
    pub process_resident_peak_bytes: u64,
    /// Documents filed under an index's unkeyed run since start
    /// (`Engine::unkeyed_writes`, ADR-139).
    pub index_unkeyed: u64,
    /// Local writes refused because an index could not key the document they
    /// would store, since start (`Engine::unkeyed_refusals`, ADR-258).
    pub index_unkeyed_refusals: u64,
    /// Schema changes a snapshot restore appended to the oplog since start
    /// (`Engine::ddl_relogged`, ADR-180). A reading rather than a counter
    /// here: the engine counts each once its commit lands, which a round's
    /// report, returned only when the whole page succeeds, could not.
    pub sync_ddl_relogged: u64,
    /// Windows refused a peer because they would have crossed history this node
    /// holds only as the state a snapshot gave it (`Engine::state_held_refusals`,
    /// ADR-224). A reading, for the reason `sync_ddl_relogged` is.
    pub sync_horizon_state_held: u64,
    /// Asks of a peer that no frame could answer (`Engine::unsendable`, ADR-311). A
    /// reading, for the same reason.
    pub sync_unsendable: u64,
    /// How long writes waited for the single writer, the writes that gave
    /// up waiting inside their budget, and the longest any one transaction
    /// held it (ADR-151). The wait is the part of a write's latency that
    /// is not its own work, and nothing else on this page separates the two.
    pub writer_wait: kimmy_storage::WriterWaitSnapshot,
    pub writer_wait_timeouts: u64,
    pub writer_hold_max_us: u64,
    /// How long the writer was held, split by what held it (ADR-159). The
    /// maximum above says how bad the worst hold was and nothing about what
    /// caused it; this is the reading an operator acts on.
    pub writer_hold: kimmy_storage::WriterHoldSnapshot,
    /// What those holds were made of, per holder (ADR-176): the reading that
    /// says *which part* of a hold moved when the hold did.
    pub writer_hold_decomposition: kimmy_storage::HoldDecomposition,
    /// What serving peers' windows has cost this node (ADR-176).
    pub serve: kimmy_storage::ServeSnapshot,
    /// The unique-violations table's state (ADR-200).
    pub violations: kimmy_storage::ViolationsSnapshot,
    /// Writes accepted under `validationAction: "warn"` that failed the schema, writes
    /// refused under `"error"`, and stored validators this build could not parse
    /// (ADR-257). Totals for the member: `/metrics` is unauthenticated and names no
    /// collection.
    pub validation_warnings: u64,
    pub validation_refusals: u64,
    pub validators_unparseable: u64,
    /// Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector
    /// searches that hold the keys of an index range or the ids a filter admits (one counter
    /// for all of them), refused for passing their own memory limit (`413`) and for finding
    /// the node's pool of aggregation memory held by others (`503`), since start, and the
    /// bytes of that pool reserved now (ADR-269). Totals for the member.
    pub aggregate_limit_refusals: u64,
    pub aggregate_pool_refusals: u64,
    pub aggregate_pool_used_bytes: u64,
    /// Requests refused because the bodies of others had the memory theirs takes once parsed, since
    /// start, and what is held for bodies now (ADR-319).
    pub request_body_refusals: u64,
    pub request_body_held_bytes: u64,
    /// Requests refused because the pages of others had the memory, what is held for pages now, and
    /// the pages that lost theirs because nobody read them (ADR-322).
    pub page_memory_refusals: u64,
    pub page_memory_held_bytes: u64,
    pub page_memory_taken_back: u64,
    /// Entries held as state that a sync window released, since start
    /// (`Engine::held_marks_released`, ADR-169's addendum).
    pub held_marks_released: u64,
    /// Entries held as state right now (`Engine::held_marks`, ADR-160).
    pub held_marks: u64,
    /// What U1 has refused since start, by the origin's node id in hex: at most 64 named and the
    /// rest summed under `other` (`Engine::clock_refusals`). Not a level: a monotonic count.
    pub clock_refusals: Vec<(String, u64)>,
    /// The batches a binding stopped because its stage's creation is not held here (ADR-272), by the origin that sent the
    /// binding: at most 64 named and the rest summed under `other` (`Engine::register_waiting_for_stage`). A monotonic count.
    pub register_waiting: Vec<(String, u64)>,
    /// Resolutions of a swapped name that found the stored visibility row stale or missing (`Engine::register_resolve_fallbacks`): the series
    /// `kimmy_register_resolve_fallback_total`. A monotonic count; expected 0.
    pub register_resolve_fallbacks: u64,
    /// Whole-database snapshots this member restarted from their first page (`Engine::snapshot_join_restarts`): the series
    /// `kimmy_snapshot_join_restarts_total`. A monotonic count; expected 0.
    pub snapshot_join_restarts: u64,
    /// Stages a snapshot's last page listed as not alive that this member left standing and did not restart for
    /// (`Engine::snapshot_listed_stages_left`): the series `kimmy_snapshot_listed_stages_left_total`. A monotonic count; expected 0.
    pub snapshot_listed_stages_left: u64,
    /// Vector chunks refused for being made from what a drop removed (`Engine::vector_source_refusals`; ADR-231).
    pub vector_source_refusals: u64,
    /// Documents whose client-written vectors were removed for it (`Engine::client_vectors_removed`; ADR-231).
    pub vector_client_vectors_removed: u64,
    /// Vector records held aside now (`Engine::vector_rows_aside`; ADR-287): the gauge `kimmy_vector_rows_aside`.
    pub vector_rows_aside: u64,
    /// What became of the records held aside since start (`Engine::vector_aside_counts`; ADR-287): the series
    /// `kimmy_vector_aside_total{outcome}`.
    pub vector_aside: kimmy_storage::vector_aside::AsideCounts,
    /// Rows of the side that did not decode and were skipped, since start (`Engine::vector_aside_unreadable`;
    /// ADR-287): the series `kimmy_vector_aside_unreadable_total`. A monotonic count; expected 0.
    pub vector_aside_unreadable: u64,
    /// Standing lives the register buried, by the route that buried them (`Engine::register_life_burials`): the series
    /// `kimmy_register_life_burials_total{by}`. A monotonic count; expected 0.
    pub register_life_burials: Vec<(&'static str, u64)>,
    /// Creations taken from a peer that the register then hid on this member (`Engine::register_hidden_creations`): the series
    /// `kimmy_register_hidden_creations_total`. A monotonic count; expected 0.
    pub register_hidden_creations: u64,
    /// Creations under a reserved name with nothing to make it the swap's that this member refused (`Engine::sync_reserved_names_refused`):
    /// the series `kimmy_sync_reserved_names_refused_total`. A monotonic count; expected 0.
    pub sync_reserved_names_refused: u64,
    /// How far this member's logical clock leads its physical clock, in whole seconds rounded up (`Engine::clock_lead_ms`): 0 when it does not.
    pub clock_hlc_lead_seconds: u64,
    /// How long a live peer is still known to refuse this member's entries for their clock, in whole seconds rounded up
    /// (`Engine::own_stamps_refused_for_ms`): 0 when none does.
    pub own_stamps_refused_seconds: u64,
    /// Loss records not kept since start, by reason (`Engine::loss_records_refused`): refused on arrival (`cap`, `floor`,
    /// `horizon`, `oversize`, `invalid`) and `evicted` (held ones a newer record displaced). A monotonic count.
    pub loss_records_refused: Vec<(&'static str, u64)>,
    /// `conflictResolved` events this member has made since start, by kind (`Engine::conflicts_resolved`): one for each loss entry of its
    /// own that a committed transaction stored. A monotonic count.
    pub conflicts_resolved: Vec<(&'static str, u64)>,
    /// Swaps this member applied live since start (`Engine::out_swaps`): the series `kimmy_out_swaps_total`.
    pub out_swaps: u64,
    /// Burials of a swap's physicals since start, by cause (`Engine::out_buried`): the series `kimmy_out_buried_total{cause}`.
    pub out_buried: Vec<(&'static str, u64)>,
    /// Swap register rows compacted since start, by table (`Engine::register_compacted`): the series `kimmy_register_compacted_total{table}`.
    pub register_compacted: Vec<(&'static str, u64)>,
    /// Loss records of a swap minted on this member since start, by kind (`Engine::out_loss_records`): the series
    /// `kimmy_out_loss_records_total{kind}`.
    pub out_loss_records: Vec<(&'static str, u64)>,
    /// Loss records of a swap's `field` cells this member did not keep since start, by reason (`Engine::out_loss_dropped`): the series
    /// `kimmy_out_loss_records_dropped_total{reason}`.
    pub out_loss_dropped: Vec<(&'static str, u64)>,
    /// Replacing `$out` binds refused with `409 out_target_changed`, by cause (`Engine::out_target_changed`): the series
    /// `kimmy_out_target_changed_total{what}`.
    pub out_target_changed: Vec<(&'static str, u64)>,
    /// Replicated vector configurations this member discarded for a swapped name since start (`Engine::out_vector_config_discarded`): the
    /// series `kimmy_out_vector_config_discarded_total`.
    pub out_vector_config_discarded: u64,
    /// Replicated non-insert mutations applied to an `append_only` collection since start (`Engine::append_only_replicated_mutations`):
    /// the series `kimmy_append_only_replicated_mutation_total`.
    pub append_only_replicated_mutations: u64,
    /// Alive stages on this member that no valid binding known here names (`Engine::unbound_stages_summary`): the gauge
    /// `kimmy_out_unbound_stages`.
    pub out_unbound_stages: u64,
    /// Seconds past its deadline of the oldest alive unbound stage on this member, 0 within it (`Engine::unbound_stages_summary`): the gauge
    /// `kimmy_out_oldest_unbound_stage_age_seconds`.
    pub out_oldest_unbound_stage_age_seconds: u64,
    /// Stored bytes held across alive unbound stages on this member, as last measured (`Engine::unbound_stages_summary`): the gauge
    /// `kimmy_out_unbound_stage_bytes`.
    pub out_unbound_stage_bytes: u64,
    /// State checks this member did not run because it was applying a change that can alter the applied register state
    /// (`Engine::state_skipped_busy`): the series `kimmy_register_state_skipped_busy_total`.
    pub register_state_skipped_busy: u64,
    /// Documents a snapshot page carried that this member skipped, by `within_grant`
    /// (`Engine::snapshot_documents_skipped`): the series
    /// `kimmy_snapshot_documents_skipped_total{within_grant}`.
    pub snapshot_documents_skipped: Vec<(&'static str, u64)>,
    /// The size of this member's swap register carry as last measured, read from the stored value and not measured by the scrape
    /// (`Engine::snapshot_register_carry_bytes`): the gauge `kimmy_snapshot_register_carry_bytes`.
    pub snapshot_register_carry_bytes: u64,
    /// Ages in milliseconds of held whole-database snapshot pulls, keyed by peer node id: rendered
    /// in seconds as the gauge `kimmy_snapshot_pull_age_seconds{peer}` (no sample lines when none
    /// is held).
    pub snapshot_pull_ages_ms: Vec<(String, u64)>,
    /// Registered webhook subscriptions by state, counted from the registry
    /// at the read (ADR-187). They were set by the dispatcher at the end of
    /// each pass, so a dispatcher that had stopped left them at whatever it
    /// last saw. Counting a small system collection costs one walk; a read
    /// that fails fails the scrape, as every other reading here does, instead
    /// of reporting none.
    pub webhook_active: u64,
    /// Registry records that do not decode as a document: counted, rather
    /// than failing the scrape, so one bad record is visible without taking
    /// the page down.
    pub webhook_unreadable: u64,
    /// Subscriptions this node delivers and sends nothing, because it lacks a
    /// write their receiver was shown: `waitingOn` in the listing. Read from the
    /// map the listing reads, with the counts above.
    pub webhook_waiting: u64,
    /// Subscriptions whose endpoint did not take this node's last delivery:
    /// `unreachable` in the listing. One can be in both.
    pub webhook_unreachable: u64,
    /// Maximum lag in milliseconds across active durable cursors on this member,
    /// bounded per scrape; 0 when none exist or all are caught up.
    pub durable_cursor_lag_ms: u64,
    /// Peers this node's SWIM membership currently holds, counted from the
    /// member set at the read (ADR-187); 0 with clustering off, by
    /// construction. It was written by the webhook dispatcher's loop, which
    /// had nothing to do with membership and could stop writing it.
    pub cluster_members: u64,
    /// Ownership as this member sees it (ADR-201).
    pub ownership: OwnershipReading,
}

/// How this member sees the ownership of work, read at the scrape (ADR-201).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OwnershipReading {
    /// Live peers by [`kimmy_cluster::PeerState`], in `PeerState::ALL` order.
    pub peers: [u64; kimmy_cluster::PeerState::ALL.len()],
    /// Live peers that have not echoed this member's block, per class, while it
    /// yields the class, in `OwnerClass::ALL` order.
    pub unconfirmed: [u64; kimmy_cluster::OwnerClass::ALL.len()],
    /// Blocks that arrived and did not decode, since start.
    pub undecodable: u64,
    /// TTL collections this member holds an index on, by
    /// [`crate::ownership::TtlState`], in `TtlState::ALL` order.
    pub ttl_collections: [u64; crate::ownership::TtlState::ALL.len()],
    /// This member's catching-up state (ADR-202): an index into
    /// [`kimmy_cluster::catchup::STATES`]; 0 is `none`.
    pub catching_up: usize,
    /// The nodes this member waits for before it drops spent lives (ADR-321), in `WaitsFor::ALL` order, and last whether
    /// there may be one that it cannot name.
    pub spent_lives_waits: [u64; kimmy_cluster::WaitsFor::ALL.len() + 1],
    /// What the yield evaluator last decided (ADR-213).
    pub evaluator: YieldReading,
}

/// The readings `by_label` as an array in the order of `labels`; a label the readings do not carry reads 0.
fn labelled<const N: usize>(labels: &[&str; N], by_label: &[(&'static str, u64)]) -> [u64; N] {
    std::array::from_fn(|slot| {
        by_label.iter().find(|(label, _)| *label == labels[slot]).map_or(0, |(_, n)| *n)
    })
}

/// The refusal codes `kimmy_api_refused_total{code}` counts, in the order the series renders them (ADR-272, decision 7).
pub const REFUSED_CODES: [crate::error::ErrorCode; 3] = [
    crate::error::ErrorCode::StageCollection,
    crate::error::ErrorCode::SwapInProgress,
    crate::error::ErrorCode::ClockAhead,
];
/// The classes' states, in the order the series renders them; `unknown` is not a
/// series (an evaluator that stopped ticking is told by its age).
pub const YIELD_STATES: [&str; 4] = ["ok", "idle", "suspect", "stalled"];
/// Why a class is `stalled`, in the order the series renders them.
pub const YIELD_CAUSES: [&str; 3] = ["local", "runtime", "probation"];
/// What a fault counted against a class was.
pub const YIELD_FAULT_KINDS: [&str; 3] = ["local", "remote", "config"];

/// What the yield evaluator last decided, and what the classes counted, read at
/// the scrape (ADR-213). Indexed by class in `OwnerClass::ALL` order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct YieldReading {
    /// An index into [`YIELD_STATES`], or 4 for `unknown`.
    pub state: [usize; kimmy_cluster::OwnerClass::ALL.len()],
    /// 0 for none, else 1 + an index into [`YIELD_CAUSES`].
    pub cause: [usize; kimmy_cluster::OwnerClass::ALL.len()],
    /// The advertised yield bits.
    pub yielding: [bool; kimmy_cluster::OwnerClass::ALL.len()],
    pub owned: [u64; kimmy_cluster::OwnerClass::ALL.len()],
    /// Per class, by [`YIELD_FAULT_KINDS`].
    pub faults: [[u64; 3]; kimmy_cluster::OwnerClass::ALL.len()],
    /// Per class, by direction: yield, reclaim, withdraw.
    pub transitions: [[u64; 3]; kimmy_cluster::OwnerClass::ALL.len()],
    /// Per class, by suppression reason: switched_off, shared_fault, no_target, cap.
    pub suppressed: [[bool; 4]; kimmy_cluster::OwnerClass::ALL.len()],
    /// Per class, by verdict: good, bad, idle, neutral, void.
    pub observations: [[u64; 5]; kimmy_cluster::OwnerClass::ALL.len()],
    pub ticks: u64,
    pub responsive: bool,
    /// The runtime stalled within the last judged ticks, as `responsive` is false
    /// for that and not for want of evidence at the start (ADR-220).
    pub runtime_stalled: bool,
    /// The writer's hold is past the wedge bound (ADR-220).
    pub writer_wedged: bool,
    /// The age of the hold the last judged tick found, in milliseconds: zero when
    /// the writer was free or held by a holder that is not judged.
    pub writer_hold_age_ms: u64,
    /// `KIMMY_OWNERSHIP_YIELD` is not `off`.
    pub enabled: bool,
    /// This start began in probation.
    pub probation: bool,
}

/// The background writers behind the page's measured gauges, each with a
/// progress age (`kimmy_task_progress_age_seconds{task}`, ADR-187), by the name
/// each is supervised under.
///
/// A gauge that can be read at scrape is read at scrape and needs no age. What
/// is left here are values only a background pass can know: the replication
/// loop's lag, backoff and divergence figures, the stall probe's lateness, the
/// dispatcher's backlog, and the embedding worker's work. Every name is a
/// `kimmy_task::TASKS` entry or `THREADS` entry (`yield_evaluator` is a thread),
/// which `every_progress_writer_is_a_supervised_task_or_thread` holds. The ttl pass is read
/// from its class cell's last beat and the evaluator from its last tick, not from
/// a mark a writer sets (ADR-213, amending ADR-187).
pub const PROGRESS_WRITERS: [&str; 8] = [
    "drop_purger",
    "embedding_worker",
    "replication",
    "stall_probe",
    "summary_worker",
    "ttl_expiry",
    "webhook_dispatcher",
    "yield_evaluator",
];

/// Where `writer` sits in [`PROGRESS_WRITERS`], and so in every array ordered
/// by it. Read by name, so that a writer added to the list cannot move a
/// reader onto its neighbour's age.
pub fn progress_slot(writer: &str) -> usize {
    PROGRESS_WRITERS
        .iter()
        .position(|w| *w == writer)
        .unwrap_or_else(|| panic!("{writer} is not a progress writer"))
}

/// The most resident memory any reading of this process has seen, in bytes.
static PEAK_SEEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The process's resident memory, read from the kernel.
///
/// `VmRSS` and `VmHWM` from `/proc/self/status`, which is what the project's
/// own allocator measurements sample (docs/benchmarks.md) and what a cgroup
/// memory limit is enforced against. Parsed with the standard library alone:
/// two lines of a text file are not worth a crate, and the release binary
/// is a static musl build where every dependency is a build to audit.
///
/// Zero where there is no `/proc` — a macOS build, or a mount namespace
/// without one. Zero rather than absent, so the series is always on the
/// page and a dashboard built against it does not go blank on a platform;
/// the HELP text says what a zero means.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProcessMemory {
    /// Bytes resident right now (`VmRSS`).
    pub resident_bytes: u64,
    /// The most bytes seen resident at any moment of this process's life
    /// (`VmHWM`, and every `VmRSS` read, whichever is larger). What a container
    /// limit was hit *by*, after the fact, when the current figure has already
    /// come back down. Never falls, and is never below `resident_bytes`.
    pub peak_resident_bytes: u64,
}

impl ProcessMemory {
    /// Read the kernel's figures for this process, fresh, with the peak made
    /// the most this process has *seen*.
    ///
    /// One small file read; `/proc` is not a disk, so this costs what a
    /// scrape can afford. A file that cannot be read reads as zeros, which
    /// is what the HELP text promises for a platform without it.
    ///
    /// **The kernel's `VmHWM` can fall.** It reports the larger of its
    /// high-water mark and the current resident size, and updates the mark
    /// lazily (not on every drop of the resident size, whose counters are
    /// batched per CPU), so a process whose resident size was its maximum can
    /// read lower a moment later. Every reading, of both fields, is therefore
    /// folded into a process-wide running maximum ([`Self::fold`]).
    pub fn read() -> Self {
        #[cfg(target_os = "linux")]
        let raw = std::fs::read_to_string("/proc/self/status")
            .map(|s| Self::parse(&s))
            .unwrap_or_default();
        #[cfg(not(target_os = "linux"))]
        let raw = Self::default();
        Self::fold(raw, &PEAK_SEEN)
    }

    /// `raw` with its peak raised to the most `seen` has recorded, and `seen`
    /// raised to the larger of the two readings: so the peak never falls, and
    /// is never below the current figure.
    fn fold(raw: Self, seen: &std::sync::atomic::AtomicU64) -> Self {
        let candidate = raw.resident_bytes.max(raw.peak_resident_bytes);
        let peak = seen.fetch_max(candidate, std::sync::atomic::Ordering::Relaxed).max(candidate);
        Self { resident_bytes: raw.resident_bytes, peak_resident_bytes: peak }
    }

    /// Pull the two fields out of the text of `/proc/self/status`.
    ///
    /// The kernel prints both in kB whatever the value, as
    /// `VmRSS:\t  123456 kB`. A line that is missing or does not parse leaves
    /// its field at zero rather than failing the reading: the other field is
    /// still worth having.
    pub fn parse(status: &str) -> Self {
        let field = |name: &str| -> u64 {
            status
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .and_then(|rest| rest.split_whitespace().next())
                .and_then(|kb| kb.parse::<u64>().ok())
                .map_or(0, |kb| kb.saturating_mul(1024))
        };
        Self { resident_bytes: field("VmRSS:"), peak_resident_bytes: field("VmHWM:") }
    }
}

/// What computes the replication lag, in milliseconds, when it is read.
pub type LagSource = std::sync::Arc<dyn Fn() -> u64 + Send + Sync>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    /// The engine's block, as read for this snapshot (ADR-142).
    pub databases: u64,
    pub collections: u64,
    pub unique_violations: u64,
    /// Loss records not kept, in the order of `kimmy_storage::LossRefusal::ALL` (cap, evicted, floor, horizon, oversize,
    /// invalid): the series `kimmy_loss_records_refused_total{reason}`.
    pub loss_records_refused: [u64; 6],
    /// `conflictResolved` events made, in the order of `LossKind::ALL`: the series `kimmy_conflicts_resolved_total{kind}`.
    pub conflicts_resolved: [u64; 6],
    /// Swaps applied live: the series `kimmy_out_swaps_total`.
    pub out_swaps: u64,
    /// Burials of a swap's physicals, in the order of `kimmy_storage::OUT_BURIAL_CAUSES`: the series `kimmy_out_buried_total{cause}`.
    pub out_buried: [u64; kimmy_storage::OUT_BURIAL_CAUSES.len()],
    /// Swap register rows compacted, in the order of `kimmy_storage::REGISTER_COMPACTED_TABLES`: the series `kimmy_register_compacted_total{table}`.
    pub register_compacted: [u64; kimmy_storage::REGISTER_COMPACTED_TABLES.len()],
    /// Loss records of a swap, in the order of `kimmy_storage::OUT_LOSS_KINDS`: the series `kimmy_out_loss_records_total{kind}`.
    pub out_loss_records: [u64; kimmy_storage::OUT_LOSS_KINDS.len()],
    /// Loss records not kept, in the order of `kimmy_storage::OUT_LOSS_DROP_REASONS`: the series
    /// `kimmy_out_loss_records_dropped_total{reason}`.
    pub out_loss_dropped: [u64; kimmy_storage::OUT_LOSS_DROP_REASONS.len()],
    /// Replacing `$out` binds refused with `409 out_target_changed`, in the order of `kimmy_storage::OUT_TARGET_CHANGE_KINDS`:
    /// the series `kimmy_out_target_changed_total{what}`.
    pub out_target_changed: [u64; kimmy_storage::OUT_TARGET_CHANGE_KINDS.len()],
    /// Replicated vector configurations discarded for a swapped name: the series `kimmy_out_vector_config_discarded_total`.
    pub out_vector_config_discarded: u64,
    /// Replicated non-insert mutations applied to an `append_only` collection: the series `kimmy_append_only_replicated_mutation_total`.
    pub append_only_replicated_mutations: u64,
    /// Alive unbound stages on this member: the gauge `kimmy_out_unbound_stages`.
    pub out_unbound_stages: u64,
    /// Seconds past its deadline of the oldest alive unbound stage on this member: the gauge `kimmy_out_oldest_unbound_stage_age_seconds`.
    pub out_oldest_unbound_stage_age_seconds: u64,
    /// Stored bytes held across alive unbound stages on this member: the gauge `kimmy_out_unbound_stage_bytes`.
    pub out_unbound_stage_bytes: u64,
    /// Documents a snapshot page carried that this member skipped, in the order of `kimmy_storage::SNAPSHOT_SKIP_LABELS`: the series
    /// `kimmy_snapshot_documents_skipped_total{within_grant}`.
    pub snapshot_documents_skipped: [u64; kimmy_storage::SNAPSHOT_SKIP_LABELS.len()],
    /// The size of this member's swap register carry, computed directly from the register tables: the gauge `kimmy_snapshot_register_carry_bytes`.
    pub snapshot_register_carry_bytes: u64,
    /// Maximum age in whole seconds across held whole-database snapshot pulls (0 when none is held).
    pub snapshot_pull_max_age_secs: u64,
    pub commits: u64,
    pub fsyncs: u64,
    pub commits_grouped: u64,
    pub storage_bytes: u64,
    /// As [`StorageReadings::commit_log`]. The bridge has the sums and counts of its two histograms.
    pub commit_log: kimmy_storage::CommitLogReading,
    /// As [`StorageReadings::oplog_entries`] and [`StorageReadings::oplog_verified`].
    pub oplog_entries: u64,
    /// As [`StorageReadings::epoch_origins`].
    pub epoch_origins: u64,
    pub oplog_verified: kimmy_storage::VerifiedWalk,
    /// As [`StorageReadings::store_repairs`].
    pub store_repairs: kimmy_storage::RepairsAtOpen,
    /// The storage engine's page cache, as [`StorageReadings::storage_cache`].
    pub storage_cache: kimmy_storage::CacheReading,
    /// As [`StorageReadings::storage_cache_max_bytes`].
    pub storage_cache_max_bytes: u64,
    pub vector_index_cache_bytes: u64,
    /// As [`StorageReadings::vector_index_cache_max_bytes`].
    pub vector_index_cache_max_bytes: u64,
    /// As [`StorageReadings::vector_graphs_stale`].
    pub vector_graphs_stale: u64,
    /// As [`StorageReadings::vector_graph_builds_pending`].
    pub vector_graph_builds_pending: u64,
    /// As [`StorageReadings::vector_graph_unreached_sample`].
    pub vector_graph_unreached_sample: u64,
    /// Resident memory and its high-water mark, from the same reading
    /// (ADR-147).
    pub process_resident_bytes: u64,
    pub process_resident_peak_bytes: u64,
    pub uptime_secs: u64,
    pub requests: u64,
    pub responses_2xx: u64,
    pub responses_4xx: u64,
    pub responses_5xx: u64,
    pub authz_denied: u64,
    pub auth_failures: u64,
    pub rate_limited: u64,
    /// The subset of `rate_limited` refused by the per-principal limit
    /// (ADR-099); the rest were login attempts.
    pub rate_limited_principal: u64,
    pub backups: u64,
    pub ttl_expired: u64,
    pub ttl_skipped: u64,
    /// Expiry candidates declined because the index's partial filter no
    /// longer selected the document (ADR-181).
    pub ttl_skipped_filter: u64,
    /// Documents filed under an index's unkeyed run — stored, but with no
    /// key the index could derive, so every scan of that index rechecks
    /// them (ADR-139). One of the engine's readings.
    pub index_unkeyed: u64,
    /// Local writes an index refused because it could not key the document
    /// (ADR-258). One of the engine's readings.
    pub index_unkeyed_refusals: u64,
    /// Writes that gave up waiting for the writer, and the longest hold in
    /// microseconds (ADR-151); the wait histogram itself is not bridged.
    pub write_lock_wait_timeouts: u64,
    pub write_lock_held_max_us: u64,
    /// Holds of the writer, and microseconds it was held for, by each
    /// [`kimmy_storage::WriterHolder`] in `WriterHolder::ALL` order
    /// (ADR-159). The histogram's buckets are on `/metrics` alone; these
    /// two rows are what the bridge carries, one instrument per holder.
    pub write_lock_holds: [u64; kimmy_storage::WriterHolder::COUNT],
    pub write_lock_held_us: [u64; kimmy_storage::WriterHolder::COUNT],
    /// What the holds were made of, and what serving peers cost (ADR-176).
    /// Counters only, so the whole of both is on the bridge.
    pub write_lock_hold: kimmy_storage::HoldDecomposition,
    pub sync_serve: kimmy_storage::ServeSnapshot,
    /// The unique-violations table's state (ADR-200).
    pub violations: kimmy_storage::ViolationsSnapshot,
    /// The validator counters (ADR-257), as `StorageReadings` carries them.
    pub validation_warnings: u64,
    pub validation_refusals: u64,
    pub validators_unparseable: u64,
    /// As [`StorageReadings::aggregate_limit_refusals`] and its two neighbours (ADR-269).
    pub aggregate_limit_refusals: u64,
    pub aggregate_pool_refusals: u64,
    pub aggregate_pool_used_bytes: u64,
    /// As [`StorageReadings::request_body_refusals`] and its neighbour (ADR-319).
    pub request_body_refusals: u64,
    pub request_body_held_bytes: u64,
    /// As [`StorageReadings::page_memory_refusals`] and its two neighbours (ADR-322).
    pub page_memory_refusals: u64,
    pub page_memory_held_bytes: u64,
    pub page_memory_taken_back: u64,
    pub webhook_delivered: u64,
    pub webhook_failed: u64,
    pub webhook_events: u64,
    pub webhook_dead_lettered: u64,
    pub webhook_dropped: u64,
    pub webhook_active: u64,
    pub webhook_unreadable: u64,
    pub webhook_waiting: u64,
    pub webhook_unreachable: u64,
    pub webhook_backlog_secs: u64,
    pub durable_cursor_lag_ms: u64,
    pub cluster_members: u64,
    pub ownership: OwnershipReading,
    /// Seconds since each of [`PROGRESS_WRITERS`] last made progress, in that
    /// order, or since the process started before its first (ADR-187). `None`
    /// for a writer this node does not run, which has no row.
    pub task_progress_age_secs: [Option<u64>; PROGRESS_WRITERS.len()],
    /// Milliseconds, since ADR-175; rendered and bridged as seconds.
    pub replication_lag_ms: u64,
    /// Anti-entropy rounds that failed, peers currently backed off, and
    /// replicated schema changes skipped (ADR-123): the failures themselves,
    /// which the lag gauge, counting a failing peer's advertised vector since
    /// ADR-175's addendum, shows only as lag.
    pub sync_failures: u64,
    pub sync_peers_backing_off: u64,
    pub sync_ddl_refused: u64,
    /// Replicated index drops declined as older than the index standing
    /// here (ADR-141).
    pub sync_ddl_declined: u64,
    /// Replicated schema changes applied here, by the way they arrived: a
    /// pulled window, or a window a peer pushed to confirm a change
    /// (ADR-140). Every entry the apply took as applied, not one whose entry
    /// this node already held as sent — see
    /// [`Metrics::record_ddl_applied_push`].
    pub sync_ddl_applied_pull: u64,
    pub sync_ddl_applied_push: u64,
    /// Replicated schema changes a window carried that this node already
    /// held, entry and all, by the same two ways: not applied again, and
    /// their append committed nothing (a kind's own writes are unchanged).
    /// The overlap of windows, kept visible.
    pub sync_ddl_held_pull: u64,
    pub sync_ddl_held_push: u64,
    /// Schema-change confirmations on each member, by how each ended, in
    /// `ConfirmOutcome::ALL` order (ADR-191); and the windows pushed for
    /// them, whose ratio to the confirmations is the coalescing.
    pub ddl_confirmations: [u64; kimmy_cluster::ConfirmOutcome::COUNT],
    pub ddl_confirm_pushes: u64,
    /// The restored-member replay, `[inbound, outbound]` by
    /// `ReplayResult::ALL` order: what the process-wide counters hold plus what
    /// was recorded here (the tests' door).
    pub replay: [[u64; 7]; 2],
    /// API refusals answered to a client, by code, in [`REFUSED_CODES`] order: the series
    /// `kimmy_api_refused_total{code}` (ADR-272, decision 7).
    pub api_refused: [u64; REFUSED_CODES.len()],
    /// Peer connections this node failed to serve, by reason, in
    /// `ServeFailure::ALL` order.
    pub sync_serve_failures: [u64; kimmy_cluster::ServeFailure::COUNT],
    /// Accept errors that were a listener's own, by listener, in
    /// `AcceptListener::ALL` order.
    pub accept_errors: [u64; kimmy_cluster::AcceptListener::COUNT],
    /// Schema changes a snapshot restore re-logged so that this node can
    /// serve them onward (ADR-180). One of the engine's readings.
    pub sync_ddl_relogged: u64,
    /// Windows refused a peer for a hole (ADR-224). One of the engine's readings.
    pub sync_horizon_state_held: u64,
    /// Asks of a peer that no frame could answer (ADR-311). One of the engine's readings.
    pub sync_unsendable: u64,
    /// Collections the cross-member divergence check currently has confirmed
    /// (ADR-133): held by a peer and not here, or held by both with
    /// disagreeing document counts, seen on two ticks running. Moves for a
    /// divergence none of the three counters above can express, because
    /// nothing about it fails a round.
    pub sync_divergent_collections: u64,
    /// Peer contacts whose round ran the cross-member divergence check, and
    /// contacts whose round skipped it because the pull was truncated by the
    /// batch cap (ADR-135). What makes `sync_divergent_collections` reading 0
    /// mean *checked and agreed* rather than *not checked*.
    pub sync_divergence_checks: u64,
    pub sync_divergence_skips: u64,
    /// Checked contacts in which the count half of the check compared a
    /// document count, and checked contacts in which it was deferred
    /// because the peer was behind and still advancing (ADR-145). What
    /// says whether the half that catches a lost run of documents has
    /// looked at anything.
    pub sync_divergence_count_compared: u64,
    pub sync_divergence_count_deferred: u64,
    /// Collections the cut digest currently has confirmed (B3): also counted
    /// in `sync_divergent_collections`, which this attributes.
    pub sync_digest_divergent_collections: u64,
    /// Collections the cut digest compared, equal or not; checked contacts
    /// whose peer answered no digest; and contacts asked with the cut alone.
    pub sync_digest_compared: u64,
    pub sync_digest_unanswered: u64,
    pub sync_digest_probed: u64,
    /// Collections not compared, by reason (`kimmy_storage::Defer::ALL`).
    pub sync_digest_deferred: [u64; kimmy_storage::Defer::ALL.len()],
    /// Kept digest rows a self-check found drifted and corrected.
    pub sync_digest_drift: u64,
    /// Document repairs by outcome (`kimmy_cluster::DigestRepairOutcome::ALL`).
    pub sync_digest_repairs: [u64; kimmy_cluster::DigestRepairOutcome::ALL.len()],
    /// The loop guard's judgements (`kimmy_cluster::Judgement::ALL`).
    pub sync_digest_repair_judgements: [u64; kimmy_cluster::Judgement::ALL.len()],
    /// Rows of the repair's pages (`kimmy_cluster::RowResult::ALL`).
    pub sync_digest_repair_rows: [u64; kimmy_cluster::RowResult::ALL.len()],
    /// Collections whose document repair is stopped for recurring. A level.
    pub sync_digest_repair_stopped_collections: u64,
    /// 1 when `cluster.divergence_repair` is on.
    pub sync_divergence_repair_enabled: u64,
    /// The collected-through horizon, seconds since the epoch. A level.
    pub gc_tombstone_horizon_seconds: u64,
    /// Definition repairs by outcome (`DigestRepairOutcome::DEFINITION` are the labels used),
    /// the loop guard's judgements of them (`DefinitionJudgement::ALL`) and what their pages
    /// did with indexes (`kimmy_storage::DEFINITION_RESULTS`).
    pub sync_definition_repairs: [u64; kimmy_cluster::DigestRepairOutcome::ALL.len()],
    pub sync_definition_repair_judgements: [u64; kimmy_cluster::DefinitionJudgement::ALL.len()],
    pub sync_definition_repair_indexes: [u64; kimmy_storage::DEFINITION_RESULTS.len()],
    /// Collections the definition digest currently has confirmed (B3 half 2):
    /// also counted in `sync_divergent_collections`, which this attributes.
    pub sync_definition_divergent_collections: u64,
    /// Collections whose definitions were compared (equal or not), whose
    /// differences a refusal hint explained, and checked contacts whose peer
    /// answered no definition digest.
    pub sync_definition_compared: u64,
    pub sync_definition_explained: u64,
    pub sync_definition_unanswered: u64,
    /// Collections whose definitions were not compared, by reason
    /// (`kimmy_storage::DefinitionDefer::ALL`).
    pub sync_definition_deferred: [u64; kimmy_storage::DefinitionDefer::ALL.len()],
    /// Seconds since the last contact whose round ran the check, computed
    /// when this snapshot was taken from the instant the loop last
    /// reported; since the process started before the first (ADR-145,
    /// ADR-154, ADR-187). How old the gauge's
    /// reading is, on a member whose rounds have stopped completing — or
    /// whose loop has stopped ticking, which is why it is computed here and
    /// not carried from the loop's last tick.
    pub sync_divergence_check_age_secs: u64,
    /// Batches a sync round stopped at an entry for a collection this node
    /// does not hold, and entries a round left for a later window because
    /// they sat above the vector the peer had advertised (ADR-148). Two
    /// reasons on one series: the first is a hole being held open until a
    /// snapshot closes it, the second ordinary and rare.
    pub sync_entries_skipped_unknown_collection: u64,
    pub sync_entries_skipped_beyond_advertised: u64,
    pub sync_entries_skipped_purge_pending: u64,
    pub sync_entries_skipped_clock_refused: u64,
    /// Batches a binding stopped for the want of its stage's creation, all origins summed (ADR-272): the one scalar the OTLP
    /// bridge carries of `kimmy_register_waiting_for_stage{origin}`.
    pub register_waiting_for_stage: u64,
    /// `kimmy_register_resolve_fallback_total`: resolutions of a swapped name answered from the events because the stored row was stale.
    pub register_resolve_fallback: u64,
    /// `kimmy_snapshot_join_restarts_total`: whole-database snapshots restarted from their first page.
    pub snapshot_join_restart: u64,
    /// `kimmy_snapshot_listed_stages_left_total`: listed stages a snapshot left standing and did not restart for.
    pub snapshot_listed_stage_left: u64,
    /// Standing lives the register buried, in the order of `kimmy_storage::LIFE_BURIAL_LABELS`: the series
    /// `kimmy_register_life_burials_total{by}` (lost and reported).
    pub register_life_burials: [u64; kimmy_storage::LIFE_BURIAL_LABELS.len()],
    /// `kimmy_register_hidden_creations_total`: creations taken from a peer that the register hid on this member.
    pub register_hidden_creations: u64,
    /// `kimmy_sync_reserved_names_refused_total`: creations under a reserved name of no swap that were refused.
    pub sync_reserved_names_refused: u64,
    /// Entries held as state that a sync window released (ADR-169's
    /// addendum): the release path itself, which `beyond_advertised` cannot
    /// tell from the ordinary race. An engine reading, not a round report.
    pub sync_held_marks_released: u64,
    /// Entries held as state right now (ADR-160): an engine reading.
    pub sync_held_marks: u64,
    /// How far this member's logical clock leads its physical clock (an engine reading), in seconds.
    pub clock_hlc_lead_seconds: u64,
    /// How long a live peer is still known to refuse this member's entries for their clock (an engine reading), in seconds.
    pub own_stamps_refused_seconds: u64,
    /// Rounds spent repairing against a peer (ADR-148): re-serving its
    /// oplog from below this node's position or pulling its snapshot, on
    /// the strength of a confirmed divergence or a stopped batch.
    pub sync_repair_rounds: u64,
    /// Distinct collection ids remembered as register holes from the existence half that this
    /// member still holds no record of (expected 0).
    pub sync_register_holes: u64,
    /// `(peer, id)` pairs currently standing stopped at an entry into a missing register physical
    /// created within this member's coverage (expected 0).
    pub sync_register_stops: u64,
    /// Scoped register physical answers whose creation stamp sat above this member's witnessed
    /// vector.
    pub sync_register_answer_above_vector: u64,
    /// Confirmed register divergences found by the register detector.
    pub register_findings: u64,
    /// Pending register repairs that did not discharge on a whole-database pull.
    pub register_repair_failed: u64,
    /// Register detector exchanges where the peer lacked a covered fact this member held.
    pub register_peer_lacks: u64,
    /// Register detector exchanges whose drop part was not compared because the peer's horizon sat above the asked bound.
    pub register_not_compared: u64,
    /// Databases whose applied register state hash was compared at an equal cut.
    pub register_state_compared: u64,
    /// Databases whose applied register state hash differed at an equal cut on two comparisons in a row with one peer
    /// (observe-only).
    pub register_state_differs: u64,
    /// State checks this member did not run because it was applying a change that can alter the applied register state.
    pub register_state_skipped_busy: u64,
    /// Count-repair fallbacks on a held hidden physical refused without a scoped snapshot.
    pub sync_count_repair_hidden_refused: u64,
    /// Sync ticks scheduled by a reset rather than by `sync_interval_secs`
    /// (ADR-195): the previous tick ended a peer's contact still draining
    /// and this one resumed it at once. Rising steadily, tick after tick,
    /// is a peer with a deep enough backlog to fill every tick's budget;
    /// it stops once that peer catches up.
    pub sync_reset_ticks: u64,
    /// Best-effort push-notify wake-up hints sent to peers after local commits.
    pub cluster_push_notify_sent: u64,
    /// Local commits or in-flight push-notify hints coalesced rather than sent individually.
    pub cluster_push_notify_coalesced: u64,
    /// Replication pull ticks woken early by an inbound `Notify` hint ahead of this member's watermark.
    pub cluster_push_notify_woke_pull: u64,
    /// Where sync pulls spent their time, how long what they carried had
    /// waited, and how contacts ended (ADR-175): the loop's report, summed
    /// since start. The histograms' buckets are on `/metrics` alone; their
    /// sums and counts, and the counters, are what the bridge carries.
    pub sync_pulls: kimmy_cluster::PullReport,
    pub tls_reloads_ok: u64,
    pub tls_reloads_failed: u64,
    pub jwks_refresh_ok: u64,
    pub jwks_refresh_failed: u64,
    /// Embedding-worker counters, all zero when the worker is disabled on
    /// this node — which is exactly the distinction an operator needs.
    pub embed_documents_embedded: u64,
    pub embed_chunks_embedded: u64,
    pub embed_deferred: u64,
    pub embed_skipped_not_owned: u64,
    pub embed_skipped_no_shadow: u64,
    pub embed_removed_text_not_sent: u64,
    pub vector_source_refusals: u64,
    pub vector_client_vectors_removed: u64,
    /// `kimmy_vector_rows_aside`: vector records held aside now (ADR-287).
    pub vector_rows_aside: u64,
    /// `kimmy_vector_aside_total{outcome}`, in the order of `kimmy_storage::vector_aside::ASIDE_OUTCOMES`.
    pub vector_aside: [u64; 4],
    /// `kimmy_vector_aside_unreadable_total`: rows of the side skipped as undecodable (ADR-287).
    pub vector_aside_unreadable: u64,
    pub embed_failures: u64,
    /// Transport failures among `embed_failures`, in the order connect,
    /// timeout, reset, other.
    pub embed_transport: [u64; 4],
    /// Provider calls answered and input tokens billed, process-wide.
    pub embed_provider_requests: u64,
    pub embed_provider_tokens: u64,
    /// Summary-worker counters and gauges (ADR-290), all zero when the worker
    /// is disabled on this node.
    pub summary: kimmy_summary::SummaryMetricsSnapshot,
    /// Requests observed by the latency histogram — health and metrics routes
    /// excluded, so this is smaller than `requests` on any real node.
    pub latency_count: u64,
    pub latency_sum_us: u64,
    /// Microseconds spent producing backups (ADR-170); `backups` is the
    /// matching count. The histogram's buckets are on `/metrics` alone.
    pub backup_duration_sum_us: u64,
}

/// Counters for one running server.
pub struct Metrics {
    started: Instant,
    latency_buckets: [AtomicU64; LATENCY_BUCKETS_US.len()],
    latency_sum_us: AtomicU64,
    latency_count: AtomicU64,
    /// `kimmy_backup_duration_seconds`, non-cumulative like the latency
    /// buckets; its count is `backups`.
    backup_buckets: [AtomicU64; BACKUP_BUCKETS_US.len()],
    backup_sum_us: AtomicU64,
    /// The gauge computed when it is read, from each peer's last advertised
    /// vector (ADR-175's addendum): what a node that replicates installs,
    /// once. A `OnceLock`, so a scrape calls it with no lock held.
    replication_lag_source: std::sync::OnceLock<LagSource>,
    /// Every sync tick's [`kimmy_cluster::PullReport`], summed (ADR-175). A
    /// mutex over the loop's own shape rather than an atomic per bucket: some
    /// fifty numbers arrive together once a tick and are read together once
    /// a scrape, and neither holds it for longer than a copy.
    sync_pulls: parking_lot::Mutex<kimmy_cluster::PullReport>,
    /// Pushed by the replication loop after every sync tick (ADR-123): two
    /// counters and a level. What a wedged round looks like from outside,
    /// which the lag gauge — set only by a round that succeeded — cannot
    /// show.
    sync_failures: AtomicU64,
    sync_peers_backing_off: AtomicU64,
    sync_ddl_refused: AtomicU64,
    sync_ddl_declined: AtomicU64,
    sync_ddl_applied_pull: AtomicU64,
    sync_ddl_applied_push: AtomicU64,
    sync_ddl_held_pull: AtomicU64,
    sync_ddl_held_push: AtomicU64,
    ddl_confirmations: [AtomicU64; kimmy_cluster::ConfirmOutcome::COUNT],
    ddl_confirm_pushes: AtomicU64,
    /// [`Self::record_replay`]'s count, added to the transport's own counters.
    replay_recorded: [[AtomicU64; 7]; 2],
    api_refused: [AtomicU64; REFUSED_CODES.len()],
    sync_serve_failures: [AtomicU64; kimmy_cluster::ServeFailure::COUNT],
    accept_errors: [AtomicU64; kimmy_cluster::AcceptListener::COUNT],
    sync_divergent_collections: AtomicU64,
    /// The gauge above says how many collections disagree; these two say
    /// whether anything looked (ADR-135). Counters, unlike the gauge beside
    /// them, because "has the check run recently" is a question about a
    /// window of time and a level cannot answer it.
    sync_divergence_checks: AtomicU64,
    sync_divergence_skips: AtomicU64,
    /// The count half's own pair (ADR-145): `ran` above says the check ran,
    /// these say whether the half that compares a document count did, or
    /// was held back for a peer still catching up. Counters, like the pair
    /// above and for the same reason.
    sync_divergence_count_compared: AtomicU64,
    sync_divergence_count_deferred: AtomicU64,
    /// The cut digest's (B3): a level, and counters, on the same terms.
    sync_digest_divergent_collections: AtomicU64,
    sync_digest_compared: AtomicU64,
    sync_digest_unanswered: AtomicU64,
    sync_digest_probed: AtomicU64,
    sync_digest_deferred: [AtomicU64; kimmy_storage::Defer::ALL.len()],
    sync_digest_drift: AtomicU64,
    sync_digest_repairs: [AtomicU64; kimmy_cluster::DigestRepairOutcome::ALL.len()],
    sync_digest_repair_judgements: [AtomicU64; kimmy_cluster::Judgement::ALL.len()],
    sync_digest_repair_rows: [AtomicU64; kimmy_cluster::RowResult::ALL.len()],
    sync_digest_repair_stopped_collections: AtomicU64,
    sync_divergence_repair_enabled: AtomicU64,
    gc_tombstone_horizon_seconds: AtomicU64,
    sync_definition_repairs: [AtomicU64; kimmy_cluster::DigestRepairOutcome::ALL.len()],
    sync_definition_repair_judgements: [AtomicU64; kimmy_cluster::DefinitionJudgement::ALL.len()],
    sync_definition_repair_indexes: [AtomicU64; kimmy_storage::DEFINITION_RESULTS.len()],
    /// The definition digest's (B3 half 2): a level, and counters, on the same
    /// terms.
    sync_definition_divergent_collections: AtomicU64,
    sync_definition_compared: AtomicU64,
    sync_definition_explained: AtomicU64,
    sync_definition_unanswered: AtomicU64,
    sync_definition_deferred: [AtomicU64; kimmy_storage::DefinitionDefer::ALL.len()],
    /// When the loop last ran the check against any peer, as the loop
    /// reported it at its last tick; `None` before the first check
    /// (ADR-145, ADR-154). What `kimmy_sync_divergence_check_age_seconds`
    /// is computed from *at the moment it is read*, so the age keeps
    /// rising on a member whose rounds all fail — where the two counters
    /// above stop and the gauge holds its last value — and equally on a
    /// member whose loop has stopped completing ticks and pushes nothing at
    /// all. Under ADR-145 this held the age the loop computed at the end of
    /// its tick, and a loop stuck behind the single writer for an hour left
    /// it reading the same number on every scrape: the one series meant to
    /// say the gauge was stale was frozen with it.
    ///
    /// A mutex rather than an atomic because it holds an `Instant`, which
    /// has no lock-free encoding that is not a fiction about some epoch;
    /// it is taken for one copy on a tick and one on a scrape, never held.
    sync_divergence_last_check: parking_lot::Mutex<Option<Instant>>,
    sync_entries_skipped_unknown_collection: AtomicU64,
    sync_entries_skipped_beyond_advertised: AtomicU64,
    sync_entries_skipped_purge_pending: AtomicU64,
    sync_entries_skipped_clock_refused: AtomicU64,
    sync_repair_rounds: AtomicU64,
    sync_register_holes: AtomicU64,
    sync_register_stops: AtomicU64,
    sync_register_answer_above_vector: AtomicU64,
    register_findings: AtomicU64,
    register_repair_failed: AtomicU64,
    register_peer_lacks: AtomicU64,
    register_not_compared: AtomicU64,
    register_state_compared: AtomicU64,
    register_state_differs: AtomicU64,
    sync_count_repair_hidden_refused: AtomicU64,
    sync_reset_ticks: AtomicU64,
    cluster_push_notify_sent: AtomicU64,
    cluster_push_notify_coalesced: AtomicU64,
    cluster_push_notify_woke_pull: AtomicU64,
    /// The worst scheduling delay the runtime probe saw since the last
    /// scrape, in microseconds. A worker that blocks on a storage commit
    /// shows up here before it shows up as a peer's handshake timeout.
    ///
    /// **One high-water mark per reader**, because reading one clears it.
    /// `/metrics` and the OTLP bridge are two independent consumers on two
    /// unrelated schedules: with a single mark, whichever read first would take
    /// the value and leave the other reporting a window it did not measure, and
    /// on a deployment that only ever reads through a collector nothing would
    /// clear the `/metrics` mark at all. Every other series here is a counter or
    /// a level, where a plain load serves every reader; this is the only
    /// take-on-read series, so it is the only one that needs a mark each.
    runtime_stall_us: AtomicU64,
    /// The OTLP bridge's own copy of [`Self::runtime_stall_us`]. Fed by the
    /// same `fetch_max`, cleared by the bridge's own read.
    runtime_stall_otlp_us: AtomicU64,
    requests: AtomicU64,
    responses_2xx: AtomicU64,
    responses_4xx: AtomicU64,
    responses_5xx: AtomicU64,
    authz_denied: AtomicU64,
    auth_failures: AtomicU64,
    rate_limited: AtomicU64,
    /// Bumped by the `Auth` extractor rather than derived from the status,
    /// unlike `rate_limited`: a 429 no longer has exactly one source, and the
    /// question this series answers is *which* limit an operator is hitting.
    rate_limited_principal: AtomicU64,
    backups: AtomicU64,
    webhook_delivered: AtomicU64,
    webhook_failed: AtomicU64,
    webhook_events: AtomicU64,
    webhook_dead_lettered: AtomicU64,
    webhook_dropped: AtomicU64,
    webhook_backlog_secs: AtomicU64,
    /// When the stall probe last woke, when the dispatcher last completed the
    /// pass that sets the backlog, and when a replication round last
    /// completed, as the loop's round report carried it; `None` before the
    /// first (ADR-187). The embedding worker's instant is in its own
    /// counters, so it is not kept here.
    stall_probe_progress: parking_lot::Mutex<Option<Instant>>,
    dispatcher_progress: parking_lot::Mutex<Option<Instant>>,
    replication_progress: parking_lot::Mutex<Option<Instant>>,
    /// The writers this node runs, fixed once startup has spawned them
    /// ([`Self::fix_progress_writers`]); every one of [`PROGRESS_WRITERS`]
    /// until then, so a render with no startup behind it — a test — has
    /// every row.
    progress_writers: OnceLock<Vec<&'static str>>,
    /// The yield evaluator's marks of the runtime probe: its subject, atomics
    /// only (ADR-213).
    probe_marks: Arc<kimmy_cluster::yielding::ProbeMarks>,
    /// The evaluator's read side, once the daemon has started it.
    yield_handle: OnceLock<Arc<crate::yielding::YieldHandle>>,
    tls_reloads_ok: AtomicU64,
    tls_reloads_failed: AtomicU64,
    jwks_refresh_ok: AtomicU64,
    jwks_refresh_failed: AtomicU64,
    ttl_expired: AtomicU64,
    ttl_skipped: AtomicU64,
    ttl_skipped_filter: AtomicU64,
    /// Set once at startup when the embedding worker runs. `None` — the
    /// renderer then reports zeros — means this node has
    /// `[vector] worker_enabled = false`, which an operator must be able to
    /// distinguish from "worker enabled but idle".
    vector_counters: OnceLock<std::sync::Arc<kimmy_vector::WorkerCounters>>,
    /// Set once at startup when the summary worker runs (ADR-290). `None`
    /// renders zeros when `[summary] worker_enabled = false`.
    summary_metrics: OnceLock<std::sync::Arc<kimmy_summary::SummaryMetrics>>,
    /// The drop purger's, for its progress age (ADR-189).
    purge_counters: OnceLock<std::sync::Arc<kimmy_storage::PurgeCounters>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            latency_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            latency_sum_us: AtomicU64::new(0),
            latency_count: AtomicU64::new(0),
            backup_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            backup_sum_us: AtomicU64::new(0),
            replication_lag_source: std::sync::OnceLock::new(),
            sync_pulls: parking_lot::Mutex::new(kimmy_cluster::PullReport::default()),
            sync_failures: AtomicU64::new(0),
            sync_peers_backing_off: AtomicU64::new(0),
            sync_ddl_refused: AtomicU64::new(0),
            sync_ddl_declined: AtomicU64::new(0),
            sync_ddl_applied_pull: AtomicU64::new(0),
            sync_ddl_applied_push: AtomicU64::new(0),
            sync_ddl_held_pull: AtomicU64::new(0),
            sync_ddl_held_push: AtomicU64::new(0),
            ddl_confirmations: std::array::from_fn(|_| AtomicU64::new(0)),
            ddl_confirm_pushes: AtomicU64::new(0),
            replay_recorded: std::array::from_fn(|_| std::array::from_fn(|_| AtomicU64::new(0))),
            api_refused: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_serve_failures: std::array::from_fn(|_| AtomicU64::new(0)),
            accept_errors: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_divergent_collections: AtomicU64::new(0),
            sync_divergence_checks: AtomicU64::new(0),
            sync_divergence_skips: AtomicU64::new(0),
            sync_divergence_count_compared: AtomicU64::new(0),
            sync_divergence_count_deferred: AtomicU64::new(0),
            sync_digest_divergent_collections: AtomicU64::new(0),
            sync_digest_compared: AtomicU64::new(0),
            sync_digest_unanswered: AtomicU64::new(0),
            sync_digest_probed: AtomicU64::new(0),
            sync_digest_deferred: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_digest_drift: AtomicU64::new(0),
            sync_digest_repairs: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_digest_repair_judgements: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_digest_repair_rows: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_digest_repair_stopped_collections: AtomicU64::new(0),
            sync_divergence_repair_enabled: AtomicU64::new(0),
            gc_tombstone_horizon_seconds: AtomicU64::new(0),
            sync_definition_repairs: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_definition_repair_judgements: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_definition_repair_indexes: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_definition_divergent_collections: AtomicU64::new(0),
            sync_definition_compared: AtomicU64::new(0),
            sync_definition_explained: AtomicU64::new(0),
            sync_definition_unanswered: AtomicU64::new(0),
            sync_definition_deferred: std::array::from_fn(|_| AtomicU64::new(0)),
            sync_divergence_last_check: parking_lot::Mutex::new(None),
            sync_entries_skipped_unknown_collection: AtomicU64::new(0),
            sync_entries_skipped_beyond_advertised: AtomicU64::new(0),
            sync_entries_skipped_purge_pending: AtomicU64::new(0),
            sync_entries_skipped_clock_refused: AtomicU64::new(0),
            sync_repair_rounds: AtomicU64::new(0),
            sync_register_holes: AtomicU64::new(0),
            sync_register_stops: AtomicU64::new(0),
            sync_register_answer_above_vector: AtomicU64::new(0),
            register_findings: AtomicU64::new(0),
            register_repair_failed: AtomicU64::new(0),
            register_peer_lacks: AtomicU64::new(0),
            register_not_compared: AtomicU64::new(0),
            register_state_compared: AtomicU64::new(0),
            register_state_differs: AtomicU64::new(0),
            sync_count_repair_hidden_refused: AtomicU64::new(0),
            sync_reset_ticks: AtomicU64::new(0),
            cluster_push_notify_sent: AtomicU64::new(0),
            cluster_push_notify_coalesced: AtomicU64::new(0),
            cluster_push_notify_woke_pull: AtomicU64::new(0),
            runtime_stall_us: AtomicU64::new(0),
            runtime_stall_otlp_us: AtomicU64::new(0),
            requests: AtomicU64::new(0),
            responses_2xx: AtomicU64::new(0),
            responses_4xx: AtomicU64::new(0),
            responses_5xx: AtomicU64::new(0),
            authz_denied: AtomicU64::new(0),
            auth_failures: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            rate_limited_principal: AtomicU64::new(0),
            backups: AtomicU64::new(0),
            webhook_delivered: AtomicU64::new(0),
            webhook_failed: AtomicU64::new(0),
            webhook_events: AtomicU64::new(0),
            webhook_dead_lettered: AtomicU64::new(0),
            webhook_dropped: AtomicU64::new(0),
            ttl_expired: AtomicU64::new(0),
            ttl_skipped: AtomicU64::new(0),
            ttl_skipped_filter: AtomicU64::new(0),
            webhook_backlog_secs: AtomicU64::new(0),
            stall_probe_progress: parking_lot::Mutex::new(None),
            dispatcher_progress: parking_lot::Mutex::new(None),
            replication_progress: parking_lot::Mutex::new(None),
            progress_writers: OnceLock::new(),
            probe_marks: Arc::default(),
            yield_handle: OnceLock::new(),
            tls_reloads_ok: AtomicU64::new(0),
            tls_reloads_failed: AtomicU64::new(0),
            jwks_refresh_ok: AtomicU64::new(0),
            jwks_refresh_failed: AtomicU64::new(0),
            vector_counters: OnceLock::new(),
            summary_metrics: OnceLock::new(),
            purge_counters: OnceLock::new(),
        }
    }
}

impl Metrics {
    /// The drop purger's counters, read for its progress age (ADR-189).
    pub fn set_purge_counters(&self, counters: std::sync::Arc<kimmy_storage::PurgeCounters>) {
        let _ = self.purge_counters.set(counters);
    }

    /// Share the worker's counters with this renderer. Called once at node
    /// startup, before the worker task is spawned; later calls are ignored,
    /// because a renderer that switched handles mid-flight would report two
    /// partial series where one total was meant.
    pub fn set_vector_counters(&self, counters: std::sync::Arc<kimmy_vector::WorkerCounters>) {
        let _ = self.vector_counters.set(counters);
    }

    /// Share the summary worker's metrics with this renderer (ADR-290). Called
    /// once at node startup, before the worker task is spawned.
    pub fn set_summary_metrics(&self, metrics: std::sync::Arc<kimmy_summary::SummaryMetrics>) {
        let _ = self.summary_metrics.set(metrics);
    }
    /// Count one finished request.
    ///
    /// The three specific counters are derived from the status rather than
    /// incremented where the refusal happens, because each of those statuses
    /// has exactly one source: 401 from token or credential rejection, 403 from
    /// `ApiError::forbidden` (RBAC and nothing else), 429 from a rate
    /// limiter. Deriving them here keeps the counting in one place instead of
    /// threading a metrics handle into the authorization path — and a counter
    /// that lives beside the check is a counter someone forgets to bump when
    /// they add a route. The one exception is
    /// [`Metrics::record_principal_rate_limited`], which splits the 429s by
    /// *which* limiter refused, a fact the status does not carry.
    pub fn record_request(&self, status: u16) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        match status {
            200..=299 => &self.responses_2xx,
            400..=499 => &self.responses_4xx,
            500..=599 => &self.responses_5xx,
            // 1xx and 3xx are counted in the total and nowhere else; neither is
            // a success or a failure worth its own series here.
            _ => return,
        }
        .fetch_add(1, Ordering::Relaxed);

        match status {
            401 => self.auth_failures.fetch_add(1, Ordering::Relaxed),
            403 => self.authz_denied.fetch_add(1, Ordering::Relaxed),
            429 => self.rate_limited.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
    }

    /// One authenticated request refused by the per-principal limit
    /// (ADR-099).
    ///
    /// The response is a 429, so `record_request` counts it in
    /// `rate_limited_total` as well; this series is the part of that total an
    /// operator tuning `server.rate_limit.per_principal` is looking for, kept
    /// apart from the login limiter's refusals, which mean something else.
    pub fn record_principal_rate_limited(&self) {
        self.rate_limited_principal.fetch_add(1, Ordering::Relaxed);
    }

    /// One delivery attempt, and how many events it carried.
    ///
    /// Batches, not events, are counted as the outcome: a retried batch is one
    /// failure, and counting per event would make one dead endpoint look like
    /// thousands of separate problems.
    pub fn record_webhook_delivery(&self, succeeded: bool, events: usize) {
        if succeeded {
            self.webhook_delivered.fetch_add(1, Ordering::Relaxed);
            self.webhook_events.fetch_add(events as u64, Ordering::Relaxed);
        } else {
            self.webhook_failed.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record change events written to a dead-letter collection after reaching `maxAttempts`.
    pub fn record_webhook_dead_lettered(&self, events: usize) {
        if events > 0 {
            self.webhook_dead_lettered.fetch_add(events as u64, Ordering::Relaxed);
        }
    }

    /// Record change events dropped after reaching `maxAttempts` with no `deadLetterCollection`.
    pub fn record_webhook_dropped(&self, events: usize) {
        if events > 0 {
            self.webhook_dropped.fetch_add(events as u64, Ordering::Relaxed);
        }
    }

    /// The webhook backlog, set by the dispatcher once per pass, and the
    /// dispatcher's progress with it (ADR-187).
    ///
    /// Set rather than accumulated: it describes a state at an instant, and
    /// the dispatcher computes it while walking the registry. Recomputing it
    /// on every `/metrics` scrape would re-read the progress collection once
    /// per subscription for a number the dispatcher had in hand two seconds
    /// earlier. That cost is why this one stays with its writer while the
    /// subscription counts are read at scrape: an age says how old it is.
    ///
    /// Covers only subscriptions **this node owns**. A node that has stood
    /// down must not report a backlog it is not the one working through, or
    /// every node in a cluster would alert for the same lag.
    ///
    /// **Called only by a pass that read the registry.** A pass whose read
    /// failed has no backlog to report, and writing 0 there would be a
    /// healthy value after a failed read.
    pub fn set_webhook_backlog(&self, backlog_secs: u64) {
        self.webhook_backlog_secs.store(backlog_secs, Ordering::Relaxed);
        *self.dispatcher_progress.lock() = Some(Instant::now());
    }

    /// Record one request's end-to-end latency.
    ///
    /// Non-cumulative per bucket; the render accumulates, because Prometheus
    /// buckets are cumulative on the wire but a store-time increment of every
    /// bucket ≥ the observation would be N writes for one sample.
    pub fn record_latency(&self, elapsed: std::time::Duration) {
        let micros = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        let slot = LATENCY_BUCKETS_US.iter().position(|&upper| micros <= upper);
        if let Some(slot) = slot {
            self.latency_buckets[slot].fetch_add(1, Ordering::Relaxed);
        }
        // Above every bound: only `+Inf` (derived from the count) sees it.
        self.latency_sum_us.fetch_add(micros, Ordering::Relaxed);
        self.latency_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Compute `kimmy_replication_lag_seconds` with `source` whenever it is
    /// read (ADR-175's addendum): from each peer's last advertised vector,
    /// so a peer whose rounds fail still counts, and the reading moves with
    /// the clock between rounds. Installed once, when the node starts
    /// replicating; a second source is ignored.
    pub fn compute_replication_lag_with(&self, source: LagSource) {
        let _ = self.replication_lag_source.set(source);
    }

    /// The one value both `/metrics` and the OTLP bridge's snapshot render
    /// for `kimmy_replication_lag_seconds`: the live source if one is
    /// installed, else 0 — a node that has not started replicating, or
    /// never will (clustering off), has no lag to report. A single
    /// accessor so the two surfaces cannot read it two different ways
    /// again.
    fn replication_lag_ms_now(&self) -> u64 {
        self.replication_lag_source.get().map_or(0, |source| source())
    }

    /// One sync tick of the replication loop: how many rounds failed, how
    /// many peers are now being backed off, how many replicated schema
    /// changes were refused and skipped (ADR-123), and how many collections
    /// the cross-member divergence check currently has confirmed (ADR-133).
    ///
    /// Pushed after every tick, reached peers or not — unlike the lag gauge,
    /// which a tick that reached nobody leaves alone. The first and third
    /// counters accumulate; the backoff figure and the divergence count are
    /// each a level and replace the last one. A rising failure count against
    /// a lag gauge that reads 0 is one shape of a replication wedge that
    /// reads as healthy everywhere else; a divergent-collections count above
    /// 0 against the *same* healthy reading is another, and it is the one
    /// none of the other three can express, because nothing about it fails a
    /// round.
    ///
    /// `divergence_checks` and `divergence_skips` qualify the fourth rather
    /// than adding a fifth signal (ADR-135): a divergent count of 0 is
    /// evidence of agreement only while checks are still being made, and the
    /// skip count is why they are not. Both accumulate. Pushed on this same
    /// call rather than through a second one from the same hook, so a tick
    /// cannot land half of what it saw.
    ///
    /// `divergence_count_compared` and `divergence_count_deferred` qualify
    /// the check one level further (ADR-145): whether the half that
    /// compares a document count ran, or was held back for a peer still
    /// catching up. Both accumulate. `divergence_last_check` is a level
    /// and replaces the last one: *when* the divergent count was last
    /// re-examined, from which every read of the age series subtracts its
    /// own clock (ADR-154) — the number that keeps moving when a member's
    /// rounds stop completing and every counter here stops with them, and
    /// when the loop itself stops and this method is not called again.
    /// `None` — no check has ever run — renders as an age of `0`, beside a
    /// `ran` count that also reads `0`.
    ///
    /// **The report is taken whole, not field by field.** Six of its numbers
    /// now reach `/metrics`, all of them `usize`, four of them counting
    /// different things about the same tick — and the only call site is a
    /// closure in `kimmyd::spawn_cluster` that no test covers, so a pair of
    /// positional arguments swapped there would compile, pass every gate, and
    /// silently report one series' value under another's name for the life of
    /// the release. Passing the struct removes the argument order from the
    /// problem entirely: the fields are named at the point they are read, and
    /// a field added to [`kimmy_cluster::RoundReport`] cannot quietly take
    /// another's place. The `usize` to `u64` widening happens here for the
    /// same reason — six casts at a call site are six more chances to write
    /// the wrong one.
    pub fn record_sync_round(&self, round: &kimmy_cluster::RoundReport) {
        self.sync_failures.fetch_add(round.failed as u64, Ordering::Relaxed);
        self.sync_peers_backing_off.store(round.backing_off as u64, Ordering::Relaxed);
        self.sync_ddl_refused.fetch_add(round.ddl_refused as u64, Ordering::Relaxed);
        self.sync_ddl_declined.fetch_add(round.ddl_declined as u64, Ordering::Relaxed);
        self.sync_ddl_applied_pull.fetch_add(round.ddl_applied as u64, Ordering::Relaxed);
        self.sync_ddl_held_pull.fetch_add(round.ddl_held as u64, Ordering::Relaxed);
        self.sync_divergent_collections
            .store(round.divergent_collections as u64, Ordering::Relaxed);
        self.sync_divergence_checks.fetch_add(round.divergence_checks as u64, Ordering::Relaxed);
        self.sync_divergence_skips.fetch_add(round.divergence_skips as u64, Ordering::Relaxed);
        self.sync_divergence_count_compared
            .fetch_add(round.divergence_count_compared as u64, Ordering::Relaxed);
        self.sync_divergence_count_deferred
            .fetch_add(round.divergence_count_deferred as u64, Ordering::Relaxed);
        self.sync_digest_divergent_collections
            .store(round.digest_divergent_collections as u64, Ordering::Relaxed);
        self.sync_digest_compared.fetch_add(round.digest_compared as u64, Ordering::Relaxed);
        self.sync_digest_unanswered.fetch_add(round.digest_unanswered as u64, Ordering::Relaxed);
        self.sync_digest_probed.fetch_add(round.digest_probed as u64, Ordering::Relaxed);
        for (slot, n) in self.sync_digest_deferred.iter().zip(round.digest_deferred) {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        // A total the loop reads from the engine, so a level this stores.
        self.sync_digest_drift.store(round.digest_drift_total, Ordering::Relaxed);
        for (slot, n) in self.sync_digest_repairs.iter().zip(round.repair.digest_repairs) {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        for (slot, n) in
            self.sync_digest_repair_judgements.iter().zip(round.repair.digest_judgements)
        {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        for (slot, n) in self.sync_digest_repair_rows.iter().zip(round.repair.digest_rows) {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        self.sync_digest_repair_stopped_collections
            .store(round.digest_repair_stopped as u64, Ordering::Relaxed);
        self.sync_divergence_repair_enabled
            .store(u64::from(round.repair_enabled), Ordering::Relaxed);
        self.gc_tombstone_horizon_seconds.store(round.tombstone_horizon_secs, Ordering::Relaxed);
        for (slot, n) in self.sync_definition_repairs.iter().zip(round.repair.definition_repairs) {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        for (slot, n) in
            self.sync_definition_repair_judgements.iter().zip(round.repair.definition_judgements)
        {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        for (slot, n) in
            self.sync_definition_repair_indexes.iter().zip(round.repair.definition_indexes)
        {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        self.sync_definition_divergent_collections
            .store(round.definition_divergent_collections as u64, Ordering::Relaxed);
        self.sync_definition_compared
            .fetch_add(round.definition_compared as u64, Ordering::Relaxed);
        self.sync_definition_explained
            .fetch_add(round.definition_explained as u64, Ordering::Relaxed);
        self.sync_definition_unanswered
            .fetch_add(round.definition_unanswered as u64, Ordering::Relaxed);
        for (slot, n) in self.sync_definition_deferred.iter().zip(round.definition_deferred) {
            slot.fetch_add(n as u64, Ordering::Relaxed);
        }
        *self.sync_divergence_last_check.lock() = round.divergence_last_check;
        *self.replication_progress.lock() = round.last_completed_round;
        self.record_entries_skipped(
            round.entries_skipped_unknown_collection as u64,
            round.entries_skipped_beyond_advertised as u64,
            round.entries_skipped_purge_pending as u64,
            round.entries_skipped_clock_refused as u64,
        );
        self.sync_repair_rounds.fetch_add(round.repair_rounds as u64, Ordering::Relaxed);
        self.sync_register_holes.store(round.register_holes as u64, Ordering::Relaxed);
        self.sync_register_stops.store(round.register_stops as u64, Ordering::Relaxed);
        self.sync_register_answer_above_vector
            .fetch_add(round.register_answer_above_vector as u64, Ordering::Relaxed);
        self.register_findings
            .fetch_add(round.register_detector.findings as u64, Ordering::Relaxed);
        self.register_repair_failed
            .fetch_add(round.register_detector.repair_failed as u64, Ordering::Relaxed);
        self.register_peer_lacks
            .fetch_add(round.register_detector.peer_lacks as u64, Ordering::Relaxed);
        self.register_not_compared
            .fetch_add(round.register_detector.not_compared as u64, Ordering::Relaxed);
        self.register_state_compared
            .fetch_add(round.register_detector.state_compared as u64, Ordering::Relaxed);
        self.register_state_differs
            .fetch_add(round.register_detector.state_differs as u64, Ordering::Relaxed);
        self.sync_count_repair_hidden_refused
            .fetch_add(round.count_repair_hidden_refused as u64, Ordering::Relaxed);
        self.sync_reset_ticks.fetch_add(u64::from(round.reset), Ordering::Relaxed);
        self.sync_pulls.lock().add(&round.pulls);
    }

    /// Count what a batch left rather than took (ADR-148), on the series a
    /// pulled and a pushed batch share, for the reason
    /// [`Self::record_ddl_refused`] gives: `unknown_collection` batches
    /// stopped at a collection this node lacks, `beyond_advertised` entries
    /// left for a later window, `purge_pending` batches stopped at a creation
    /// waiting for the drop purger (ADR-189), `clock_refused` batches and snapshot pages stopped at an
    /// entry or document whose clock is past `max_clock_skew_secs` (U1).
    pub fn record_entries_skipped(
        &self,
        unknown_collection: u64,
        beyond_advertised: u64,
        purge_pending: u64,
        clock_refused: u64,
    ) {
        self.sync_entries_skipped_unknown_collection
            .fetch_add(unknown_collection, Ordering::Relaxed);
        self.sync_entries_skipped_beyond_advertised.fetch_add(beyond_advertised, Ordering::Relaxed);
        self.sync_entries_skipped_purge_pending.fetch_add(purge_pending, Ordering::Relaxed);
        self.sync_entries_skipped_clock_refused.fetch_add(clock_refused, Ordering::Relaxed);
    }

    /// Count schema changes a peer pushed to this node that it could not
    /// apply and skipped (ADR-140), on the series a pulled refusal lands on:
    /// the member's own counter must not depend on which way the change
    /// arrived.
    pub fn record_ddl_refused(&self, n: u64) {
        self.sync_ddl_refused.fetch_add(n, Ordering::Relaxed);
    }

    /// Count index drops a peer pushed to this node that it declined as older
    /// than the index it holds (ADR-141), on the series a pulled decline
    /// lands on, for the reason [`Self::record_ddl_refused`] gives.
    pub fn record_ddl_declined(&self, n: u64) {
        self.sync_ddl_declined.fetch_add(n, Ordering::Relaxed);
    }

    /// Everything a window a peer pushed to this node did that its metrics
    /// count (ADR-140): what it refused, declined and skipped, on the series
    /// a pulled window's land on, and what it applied and what it already
    /// held, under `via="push"`.
    /// One call per pushed window, from the node's push hook.
    pub fn record_pushed(&self, outcome: &kimmy_storage::SyncOutcome) {
        self.record_ddl_refused(outcome.ddl_refused as u64);
        self.record_ddl_declined(outcome.ddl_declined as u64);
        self.record_ddl_applied_push(outcome.ddl as u64);
        self.record_ddl_held_push(outcome.ddl_held as u64);
        self.record_entries_skipped(
            outcome.unknown_collection as u64,
            outcome.deferred as u64,
            outcome.purge_pending as u64,
            outcome.clock_refused as u64,
        );
    }

    /// One schema-change confirmation on one member, by how it ended
    /// (ADR-191). Called once per member per change, from the confirmer.
    pub fn record_ddl_confirmation(&self, outcome: kimmy_cluster::ConfirmOutcome) {
        self.ddl_confirmations[outcome.slot()].fetch_add(1, Ordering::Relaxed);
    }

    /// One refusal answered to a client (ADR-272, decision 7). Called at the two exits an answer leaves
    /// the member by, the HTTP middleware and the MCP `render`, never where the error is built: a built
    /// error may never be answered, and nothing there holds the metrics. Only the three codes of
    /// [`REFUSED_CODES`] count; every other code is ignored, so the series has no `other`.
    pub fn record_refused(&self, code: crate::error::ErrorCode) {
        if let Some(slot) = REFUSED_CODES.iter().position(|c| *c == code) {
            self.api_refused[slot].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One peer connection this node failed to serve, and why.
    pub fn record_sync_serve_failure(&self, reason: kimmy_cluster::ServeFailure) {
        self.sync_serve_failures[reason.slot()].fetch_add(1, Ordering::Relaxed);
    }

    /// One accept error that was `listener`'s own: out of descriptors or
    /// memory, not one client's connection going away first.
    /// Counts one replay result as the transport would, without a cluster: for
    /// tests of the series. A running node's counts come from the transport's
    /// process-wide counters, which [`Self::snapshot`] adds.
    pub fn record_replay(&self, inbound: bool, result: kimmy_cluster::ReplayResult) {
        self.replay_recorded[usize::from(!inbound)][result as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `[inbound, outbound][result]` since start.
    fn replay_totals(&self) -> [[u64; 7]; 2] {
        let live = kimmy_cluster::replay_counters();
        std::array::from_fn(|way| {
            std::array::from_fn(|slot| {
                let result = kimmy_cluster::ReplayResult::ALL[slot];
                self.get(&self.replay_recorded[way][slot]) + live.get(way == 0, result)
            })
        })
    }

    pub fn record_accept_error(&self, listener: kimmy_cluster::AcceptListener) {
        self.accept_errors[listener.slot()].fetch_add(1, Ordering::Relaxed);
    }

    /// One window pushed to confirm schema changes (ADR-191).
    pub fn record_ddl_confirm_push(&self) {
        self.ddl_confirm_pushes.fetch_add(1, Ordering::Relaxed);
    }

    /// Count best-effort push-notify wake-up hints sent to peers.
    pub fn record_cluster_push_notify_sent(&self, count: u64) {
        self.cluster_push_notify_sent.fetch_add(count, Ordering::Relaxed);
    }

    /// Count local commits or in-flight push-notify hints coalesced rather than sent individually.
    pub fn record_cluster_push_notify_coalesced(&self, count: u64) {
        self.cluster_push_notify_coalesced.fetch_add(count, Ordering::Relaxed);
    }

    /// Count pull ticks woken early by an inbound `Notify` hint ahead of the witnessed watermark.
    pub fn record_cluster_push_notify_woke_pull(&self, count: u64) {
        self.cluster_push_notify_woke_pull.fetch_add(count, Ordering::Relaxed);
    }

    /// Count schema changes a peer pushed to this node that it applied
    /// (ADR-140), beside the pulled ones on the same series under
    /// `via="push"`. Unlike the refusal, which way the change arrived is the
    /// point here: a push that confirms one change carries the whole window
    /// the member lacks (ADR-143), and the pushed count is where the work a
    /// burst costs shows. A change whose entry this node already held as sent
    /// is not applied again and is not counted here, but under
    /// [`Self::record_ddl_held_push`].
    pub fn record_ddl_applied_push(&self, n: u64) {
        self.sync_ddl_applied_push.fetch_add(n, Ordering::Relaxed);
    }

    /// Count schema changes a peer pushed to this node that it already held,
    /// entry and all, under `via="push"`: not applied again, and its append
    /// committed nothing.
    pub fn record_ddl_held_push(&self, n: u64) {
        self.sync_ddl_held_push.fetch_add(n, Ordering::Relaxed);
    }

    /// One backup produced, and how long the walk and the spill took
    /// (ADR-170). Recorded when the backup exists, before it is sent.
    pub fn record_backup(&self, elapsed: std::time::Duration) {
        let micros = elapsed.as_micros().min(u128::from(u64::MAX)) as u64;
        if let Some(slot) = BACKUP_BUCKETS_US.iter().position(|&upper| micros <= upper) {
            self.backup_buckets[slot].fetch_add(1, Ordering::Relaxed);
        }
        self.backup_sum_us.fetch_add(micros, Ordering::Relaxed);
        self.backups.fetch_add(1, Ordering::Relaxed);
    }

    /// One collection's expiry pass.
    ///
    /// `expired` is what makes the ownership choice checkable: expiry is owned
    /// by one node per collection so a document produces **one** delete
    /// cluster-wide, and summing this counter across a cluster is how that
    /// stops being an assertion nobody measures. `skipped` counts candidates
    /// refused because the document was refreshed between the scan and the
    /// write — a steady rise there means TTLs are being reset as fast as the
    /// pass finds them.
    pub fn record_expiry(&self, expired: u64, skipped: u64, skipped_filter: u64) {
        self.ttl_expired.fetch_add(expired, Ordering::Relaxed);
        self.ttl_skipped.fetch_add(skipped, Ordering::Relaxed);
        self.ttl_skipped_filter.fetch_add(skipped_filter, Ordering::Relaxed);
    }

    /// Count one certificate reload attempt.
    ///
    /// A failed reload is the quiet failure this metric exists for: the node
    /// keeps serving the certificate it already had, perfectly, until that one
    /// expires and every client drops at once. Nothing about a working request
    /// reveals that the renewal never took (ADR-049).
    pub fn record_tls_reload(&self, succeeded: bool) {
        let counter = if succeeded { &self.tls_reloads_ok } else { &self.tls_reloads_failed };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Count one attempt to refresh the identity provider's signing keys.
    ///
    /// The same quiet failure as a certificate reload, one step worse: a node
    /// that cannot reach its provider keeps verifying tokens perfectly against
    /// the keys it already has, until the provider rotates and every federated
    /// caller is refused at once. Nothing about a working request reveals that
    /// the refresh has been failing for a day (ADR-064).
    pub fn record_jwks_refresh(&self, succeeded: bool) {
        let counter = if succeeded { &self.jwks_refresh_ok } else { &self.jwks_refresh_failed };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started.elapsed().as_secs()
    }

    /// `kimmy_sync_divergence_check_age_seconds` as of `now`: seconds since
    /// the instant the replication loop last reported a check, and since the
    /// process started before the first (ADR-145, ADR-154, ADR-187).
    ///
    /// Computed here, at the read, and not stored: a stored age is as old
    /// as the tick that stored it, and the member this was written for had
    /// a tick that did not end for an hour. `now` is a parameter so a test
    /// can read the age ninety seconds after a check without waiting ninety
    /// seconds; every caller outside a test passes `Instant::now()`.
    ///
    /// **Never 0 for "not yet".** It read 0 before the first check, which is
    /// also what a check a moment ago reads, so a member that had never
    /// checked anything reported the freshest possible reading (ADR-187).
    ///
    /// **0 on a node that runs no replication loop**, which is a node with
    /// clustering off: there is nothing to check against, and an age that
    /// climbed from the start there would fire the documented alert on every
    /// standalone node and never clear. Such a node has no replication row
    /// either, so this is the one reading of the pair it keeps.
    fn sync_divergence_check_age_secs_at(&self, now: Instant) -> u64 {
        if !self.runs("replication") {
            return 0;
        }
        self.age_at(*self.sync_divergence_last_check.lock(), now)
    }

    /// Whether this node runs `writer`: every writer, until startup has fixed
    /// the set ([`Self::fix_progress_writers`]).
    fn runs(&self, writer: &str) -> bool {
        self.progress_writers.get().is_none_or(|ws| ws.contains(&writer))
    }

    /// Seconds from `last` to `now`, or from the process start when there is
    /// no `last` yet: the one rule every age on this page follows (ADR-187).
    fn age_at(&self, last: Option<Instant>, now: Instant) -> u64 {
        now.saturating_duration_since(last.unwrap_or(self.started)).as_secs()
    }

    /// Fix which of [`PROGRESS_WRITERS`] this node runs, from the tasks
    /// startup supervised. Called once, after every background task is
    /// spawned and before the HTTP listener binds, so the label set is the
    /// same on every scrape; a second call is ignored.
    ///
    /// A writer this node does not start has no row, rather than a row that
    /// climbs for ever or one that reads 0: replication on a node with
    /// clustering off, or the embedding worker where it is disabled.
    pub fn fix_progress_writers(&self, started: &[&'static str]) {
        let writers = PROGRESS_WRITERS.iter().copied().filter(|w| started.contains(w)).collect();
        let _ = self.progress_writers.set(writers);
    }

    /// Each writer's progress age as of `now`, in [`PROGRESS_WRITERS`] order,
    /// `None` for one this node does not run.
    fn task_progress_ages_at(&self, now: Instant) -> [Option<u64>; PROGRESS_WRITERS.len()] {
        PROGRESS_WRITERS.map(|writer| {
            let last = match writer {
                "drop_purger" => self.purge_counters.get().and_then(|c| c.last_progress()),
                "embedding_worker" => self.vector_counters.get().and_then(|c| c.last_progress()),
                "replication" => *self.replication_progress.lock(),
                "stall_probe" => *self.stall_probe_progress.lock(),
                "summary_worker" => self.summary_metrics.get().and_then(|m| m.last_progress()),
                "webhook_dispatcher" => *self.dispatcher_progress.lock(),
                // Read from the class cell and the evaluator's last tick, which
                // the cell and the evaluator keep: no second mark to forget.
                "ttl_expiry" => {
                    self.yield_handle.get().and_then(|h| now.checked_sub(h.ttl_beat_age()))
                }
                "yield_evaluator" => {
                    self.yield_handle.get().and_then(|h| now.checked_sub(h.evaluator_age()))
                }
                _ => unreachable!("every progress writer has a source"),
            };
            self.runs(writer).then(|| self.age_at(last, now))
        })
    }

    /// Record how late the runtime probe woke up. Keeps the maximum until the
    /// next scrape reads it, so a one-off stall between scrapes is not lost.
    /// Each wake is the probe's progress (ADR-187): a probe that has stopped
    /// waking reads 0 here for ever, and only its age says so.
    ///
    /// Fed to both marks: each reader gets the worst stall since *its own* last
    /// read, and neither can consume the other's.
    pub fn record_runtime_stall(&self, late: std::time::Duration) {
        let us = u64::try_from(late.as_micros()).unwrap_or(u64::MAX);
        self.runtime_stall_us.fetch_max(us, Ordering::Relaxed);
        self.runtime_stall_otlp_us.fetch_max(us, Ordering::Relaxed);
        // The evaluator's own mark: atomics, read without a lock (ADR-213).
        self.probe_marks.record(late);
        *self.stall_probe_progress.lock() = Some(Instant::now());
    }

    /// The probe's marks the yield evaluator reads.
    pub fn probe_marks(&self) -> Arc<kimmy_cluster::yielding::ProbeMarks> {
        Arc::clone(&self.probe_marks)
    }

    /// Hand the metrics the yield evaluator's read side. Once.
    pub fn set_yield_handle(&self, handle: Arc<crate::yielding::YieldHandle>) {
        let _ = self.yield_handle.set(handle);
    }

    /// The yield evaluator's read side, once the daemon has started it.
    pub fn yield_handle(&self) -> Option<&Arc<crate::yielding::YieldHandle>> {
        self.yield_handle.get()
    }

    /// The worst runtime stall since the last call, in seconds.
    fn take_runtime_stall_secs(&self) -> f64 {
        self.runtime_stall_us.swap(0, Ordering::Relaxed) as f64 / 1_000_000.0
    }

    /// The worst runtime stall since the OTLP bridge last asked, in
    /// microseconds.
    ///
    /// Separate from [`Self::take_runtime_stall_secs`] because both clear on
    /// read and the two surfaces are read on unrelated schedules. In
    /// microseconds rather than seconds because the instrument carries `us` as
    /// its unit: the interesting values are well under a second, and rounding
    /// them to seconds would report every one as 0.
    ///
    /// **Not part of [`Self::snapshot`]**, which is a plain read every other
    /// bridged instrument shares and which must stay non-destructive — a
    /// clearing read hidden inside it would silently break every other caller.
    pub fn take_runtime_stall_otlp_us(&self) -> u64 {
        self.runtime_stall_otlp_us.swap(0, Ordering::Relaxed)
    }

    fn get(&self, counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    /// Every counter, read once, as plain numbers.
    ///
    /// The read surface the OTLP bridge uses (ADR-070). Counters are
    /// **bridged, not duplicated**: an observable instrument's callback reads
    /// this and reports it, so `/metrics` and a collector are two renderings of
    /// one set of atomics rather than two sets that can drift. A second set is
    /// the failure this avoids — a Prometheus dashboard and a trace backend
    /// disagreeing about how many requests a node served, with nothing to say
    /// which is right.
    ///
    /// Not a consistent snapshot, and it does not need to be: each field is a
    /// relaxed load, so a value may be one increment behind a sibling. That is
    /// already true of `render`, and of any counter read without a lock.
    pub fn snapshot(&self) -> MetricsSnapshot {
        self.snapshot_with(&StorageReadings::default())
    }

    /// [`Self::snapshot`], with the engine's readings filled in — the form
    /// the OTLP bridge uses, so every series `/metrics` renders has a field
    /// here (ADR-142). The reading-free form above is for a caller with no
    /// engine in hand, which is a test.
    pub fn snapshot_with(&self, readings: &StorageReadings) -> MetricsSnapshot {
        self.snapshot_with_at(readings, Instant::now())
    }

    /// [`Self::snapshot_with`], with the age of the divergence check's
    /// reading measured against `now` rather than the clock (ADR-154). For
    /// a test; nothing else has a reason to read the age as of any moment
    /// but this one.
    pub fn snapshot_with_at(&self, readings: &StorageReadings, now: Instant) -> MetricsSnapshot {
        MetricsSnapshot {
            databases: readings.databases,
            collections: readings.collections,
            unique_violations: readings.unique_violations,
            loss_records_refused: {
                let mut refused = [0u64; 6];
                for (label, n) in &readings.loss_records_refused {
                    if let Some(i) =
                        kimmy_storage::LossRefusal::ALL.iter().position(|r| r.label() == *label)
                    {
                        refused[i] = *n;
                    }
                }
                refused
            },
            out_swaps: readings.out_swaps,
            out_buried: labelled(&kimmy_storage::OUT_BURIAL_CAUSES, &readings.out_buried),
            register_compacted: labelled(
                &kimmy_storage::REGISTER_COMPACTED_TABLES,
                &readings.register_compacted,
            ),
            out_loss_records: labelled(&kimmy_storage::OUT_LOSS_KINDS, &readings.out_loss_records),
            out_loss_dropped: labelled(
                &kimmy_storage::OUT_LOSS_DROP_REASONS,
                &readings.out_loss_dropped,
            ),
            out_target_changed: labelled(
                &kimmy_storage::OUT_TARGET_CHANGE_KINDS,
                &readings.out_target_changed,
            ),
            out_vector_config_discarded: readings.out_vector_config_discarded,
            append_only_replicated_mutations: readings.append_only_replicated_mutations,
            out_unbound_stages: readings.out_unbound_stages,
            out_oldest_unbound_stage_age_seconds: readings.out_oldest_unbound_stage_age_seconds,
            out_unbound_stage_bytes: readings.out_unbound_stage_bytes,
            snapshot_documents_skipped: labelled(
                &kimmy_storage::SNAPSHOT_SKIP_LABELS,
                &readings.snapshot_documents_skipped,
            ),
            snapshot_register_carry_bytes: readings.snapshot_register_carry_bytes,
            snapshot_pull_max_age_secs: readings
                .snapshot_pull_ages_ms
                .iter()
                .map(|(_, ms)| *ms / 1000)
                .max()
                .unwrap_or(0),
            conflicts_resolved: {
                let mut made = [0u64; 6];
                for (label, n) in &readings.conflicts_resolved {
                    if let Some(i) = kimmy_core::merge_state::LossKind::ALL
                        .iter()
                        .position(|k| k.as_str() == *label)
                    {
                        made[i] = *n;
                    }
                }
                made
            },
            commits: readings.commits,
            fsyncs: readings.fsyncs,
            commits_grouped: readings.commits_grouped,
            storage_bytes: readings.storage_bytes,
            commit_log: readings.commit_log,
            oplog_entries: readings.oplog_entries,
            epoch_origins: readings.epoch_origins,
            oplog_verified: readings.oplog_verified,
            store_repairs: readings.store_repairs,
            storage_cache: readings.storage_cache,
            storage_cache_max_bytes: readings.storage_cache_max_bytes,
            vector_index_cache_bytes: readings.vector_index_cache_bytes,
            vector_index_cache_max_bytes: readings.vector_index_cache_max_bytes,
            vector_graphs_stale: readings.vector_graphs_stale,
            vector_graph_builds_pending: readings.vector_graph_builds_pending,
            vector_graph_unreached_sample: readings.vector_graph_unreached_sample,
            process_resident_bytes: readings.process_resident_bytes,
            process_resident_peak_bytes: readings.process_resident_peak_bytes,
            write_lock_wait_timeouts: readings.writer_wait_timeouts,
            write_lock_held_max_us: readings.writer_hold_max_us,
            write_lock_holds: readings.writer_hold.count,
            write_lock_held_us: readings.writer_hold.sum_us,
            write_lock_hold: readings.writer_hold_decomposition,
            sync_serve: readings.serve,
            violations: readings.violations,
            validation_warnings: readings.validation_warnings,
            validation_refusals: readings.validation_refusals,
            validators_unparseable: readings.validators_unparseable,
            aggregate_limit_refusals: readings.aggregate_limit_refusals,
            aggregate_pool_refusals: readings.aggregate_pool_refusals,
            aggregate_pool_used_bytes: readings.aggregate_pool_used_bytes,
            request_body_refusals: readings.request_body_refusals,
            request_body_held_bytes: readings.request_body_held_bytes,
            page_memory_refusals: readings.page_memory_refusals,
            page_memory_held_bytes: readings.page_memory_held_bytes,
            page_memory_taken_back: readings.page_memory_taken_back,
            uptime_secs: self.uptime_secs(),
            requests: self.get(&self.requests),
            responses_2xx: self.get(&self.responses_2xx),
            responses_4xx: self.get(&self.responses_4xx),
            responses_5xx: self.get(&self.responses_5xx),
            authz_denied: self.get(&self.authz_denied),
            auth_failures: self.get(&self.auth_failures),
            rate_limited: self.get(&self.rate_limited),
            rate_limited_principal: self.get(&self.rate_limited_principal),
            backups: self.get(&self.backups),
            backup_duration_sum_us: self.get(&self.backup_sum_us),
            ttl_expired: self.get(&self.ttl_expired),
            ttl_skipped: self.get(&self.ttl_skipped),
            ttl_skipped_filter: self.get(&self.ttl_skipped_filter),
            index_unkeyed: readings.index_unkeyed,
            index_unkeyed_refusals: readings.index_unkeyed_refusals,
            webhook_delivered: self.get(&self.webhook_delivered),
            webhook_failed: self.get(&self.webhook_failed),
            webhook_events: self.get(&self.webhook_events),
            webhook_dead_lettered: self.get(&self.webhook_dead_lettered),
            webhook_dropped: self.get(&self.webhook_dropped),
            webhook_active: readings.webhook_active,
            webhook_unreadable: readings.webhook_unreadable,
            webhook_waiting: readings.webhook_waiting,
            webhook_unreachable: readings.webhook_unreachable,
            webhook_backlog_secs: self.get(&self.webhook_backlog_secs),
            durable_cursor_lag_ms: readings.durable_cursor_lag_ms,
            cluster_members: readings.cluster_members,
            ownership: readings.ownership,
            task_progress_age_secs: self.task_progress_ages_at(now),
            replication_lag_ms: self.replication_lag_ms_now(),
            sync_failures: self.get(&self.sync_failures),
            sync_peers_backing_off: self.get(&self.sync_peers_backing_off),
            sync_ddl_refused: self.get(&self.sync_ddl_refused),
            sync_ddl_declined: self.get(&self.sync_ddl_declined),
            sync_ddl_applied_pull: self.get(&self.sync_ddl_applied_pull),
            sync_ddl_applied_push: self.get(&self.sync_ddl_applied_push),
            sync_ddl_held_pull: self.get(&self.sync_ddl_held_pull),
            sync_ddl_held_push: self.get(&self.sync_ddl_held_push),
            ddl_confirmations: std::array::from_fn(|slot| self.get(&self.ddl_confirmations[slot])),
            ddl_confirm_pushes: self.get(&self.ddl_confirm_pushes),
            replay: self.replay_totals(),
            accept_errors: std::array::from_fn(|slot| self.get(&self.accept_errors[slot])),
            api_refused: std::array::from_fn(|slot| self.get(&self.api_refused[slot])),
            sync_serve_failures: std::array::from_fn(|slot| {
                self.get(&self.sync_serve_failures[slot])
            }),
            sync_ddl_relogged: readings.sync_ddl_relogged,
            sync_horizon_state_held: readings.sync_horizon_state_held,
            sync_unsendable: readings.sync_unsendable,
            sync_divergent_collections: self.get(&self.sync_divergent_collections),
            sync_divergence_checks: self.get(&self.sync_divergence_checks),
            sync_divergence_skips: self.get(&self.sync_divergence_skips),
            sync_divergence_count_compared: self.get(&self.sync_divergence_count_compared),
            sync_divergence_count_deferred: self.get(&self.sync_divergence_count_deferred),
            sync_digest_divergent_collections: self.get(&self.sync_digest_divergent_collections),
            sync_digest_compared: self.get(&self.sync_digest_compared),
            sync_digest_unanswered: self.get(&self.sync_digest_unanswered),
            sync_digest_probed: self.get(&self.sync_digest_probed),
            sync_digest_deferred: std::array::from_fn(|slot| {
                self.get(&self.sync_digest_deferred[slot])
            }),
            sync_digest_drift: self.get(&self.sync_digest_drift),
            sync_digest_repairs: std::array::from_fn(|slot| {
                self.get(&self.sync_digest_repairs[slot])
            }),
            sync_digest_repair_judgements: std::array::from_fn(|slot| {
                self.get(&self.sync_digest_repair_judgements[slot])
            }),
            sync_digest_repair_rows: std::array::from_fn(|slot| {
                self.get(&self.sync_digest_repair_rows[slot])
            }),
            sync_digest_repair_stopped_collections: self
                .get(&self.sync_digest_repair_stopped_collections),
            sync_divergence_repair_enabled: self.get(&self.sync_divergence_repair_enabled),
            gc_tombstone_horizon_seconds: self.get(&self.gc_tombstone_horizon_seconds),
            sync_definition_repairs: std::array::from_fn(|slot| {
                self.get(&self.sync_definition_repairs[slot])
            }),
            sync_definition_repair_judgements: std::array::from_fn(|slot| {
                self.get(&self.sync_definition_repair_judgements[slot])
            }),
            sync_definition_repair_indexes: std::array::from_fn(|slot| {
                self.get(&self.sync_definition_repair_indexes[slot])
            }),
            sync_definition_divergent_collections: self
                .get(&self.sync_definition_divergent_collections),
            sync_definition_compared: self.get(&self.sync_definition_compared),
            sync_definition_explained: self.get(&self.sync_definition_explained),
            sync_definition_unanswered: self.get(&self.sync_definition_unanswered),
            sync_definition_deferred: std::array::from_fn(|slot| {
                self.get(&self.sync_definition_deferred[slot])
            }),
            sync_divergence_check_age_secs: self.sync_divergence_check_age_secs_at(now),
            sync_entries_skipped_unknown_collection: self
                .get(&self.sync_entries_skipped_unknown_collection),
            sync_entries_skipped_beyond_advertised: self
                .get(&self.sync_entries_skipped_beyond_advertised),
            sync_entries_skipped_purge_pending: self.get(&self.sync_entries_skipped_purge_pending),
            sync_entries_skipped_clock_refused: self.get(&self.sync_entries_skipped_clock_refused),
            register_waiting_for_stage: readings.register_waiting.iter().map(|(_, n)| *n).sum(),
            register_resolve_fallback: readings.register_resolve_fallbacks,
            snapshot_join_restart: readings.snapshot_join_restarts,
            snapshot_listed_stage_left: readings.snapshot_listed_stages_left,
            register_life_burials: labelled(
                &kimmy_storage::LIFE_BURIAL_LABELS,
                &readings.register_life_burials,
            ),
            register_hidden_creations: readings.register_hidden_creations,
            sync_reserved_names_refused: readings.sync_reserved_names_refused,
            sync_held_marks_released: readings.held_marks_released,
            sync_held_marks: readings.held_marks,
            clock_hlc_lead_seconds: readings.clock_hlc_lead_seconds,
            own_stamps_refused_seconds: readings.own_stamps_refused_seconds,
            sync_repair_rounds: self.get(&self.sync_repair_rounds),
            sync_register_holes: self.get(&self.sync_register_holes),
            sync_register_stops: self.get(&self.sync_register_stops),
            sync_register_answer_above_vector: self.get(&self.sync_register_answer_above_vector),
            register_findings: self.get(&self.register_findings),
            register_repair_failed: self.get(&self.register_repair_failed),
            register_peer_lacks: self.get(&self.register_peer_lacks),
            register_not_compared: self.get(&self.register_not_compared),
            register_state_compared: self.get(&self.register_state_compared),
            register_state_differs: self.get(&self.register_state_differs),
            register_state_skipped_busy: readings.register_state_skipped_busy,
            sync_count_repair_hidden_refused: self.get(&self.sync_count_repair_hidden_refused),
            sync_reset_ticks: self.get(&self.sync_reset_ticks),
            cluster_push_notify_sent: self.get(&self.cluster_push_notify_sent),
            cluster_push_notify_coalesced: self.get(&self.cluster_push_notify_coalesced),
            cluster_push_notify_woke_pull: self.get(&self.cluster_push_notify_woke_pull),
            sync_pulls: *self.sync_pulls.lock(),
            tls_reloads_ok: self.get(&self.tls_reloads_ok),
            tls_reloads_failed: self.get(&self.tls_reloads_failed),
            jwks_refresh_ok: self.get(&self.jwks_refresh_ok),
            jwks_refresh_failed: self.get(&self.jwks_refresh_failed),
            latency_count: self.get(&self.latency_count),
            latency_sum_us: self.get(&self.latency_sum_us),
            embed_documents_embedded: self
                .vector_counters
                .get()
                .map_or(0, |c| c.documents_embedded.load(Ordering::Relaxed)),
            embed_chunks_embedded: self
                .vector_counters
                .get()
                .map_or(0, |c| c.chunks_embedded.load(Ordering::Relaxed)),
            embed_deferred: self
                .vector_counters
                .get()
                .map_or(0, |c| c.deferred.load(Ordering::Relaxed)),
            embed_skipped_not_owned: self
                .vector_counters
                .get()
                .map_or(0, |c| c.skipped_not_owned.load(Ordering::Relaxed)),
            embed_skipped_no_shadow: self
                .vector_counters
                .get()
                .map_or(0, |c| c.skipped_no_shadow.load(Ordering::Relaxed)),
            embed_removed_text_not_sent: self
                .vector_counters
                .get()
                .map_or(0, |c| c.removed_text_not_sent.load(Ordering::Relaxed)),
            vector_source_refusals: readings.vector_source_refusals,
            vector_client_vectors_removed: readings.vector_client_vectors_removed,
            vector_rows_aside: readings.vector_rows_aside,
            vector_aside: readings.vector_aside.by_outcome(),
            vector_aside_unreadable: readings.vector_aside_unreadable,
            embed_failures: self
                .vector_counters
                .get()
                .map_or(0, |c| c.failures.load(Ordering::Relaxed)),
            embed_provider_requests: kimmy_vector::provider_totals().0,
            embed_provider_tokens: kimmy_vector::provider_totals().1,
            embed_transport: self.vector_counters.get().map_or([0; 4], |c| {
                kimmy_vector::TransportKind::ALL.map(|k| c.transport_failures(k))
            }),
            summary: self
                .summary_metrics
                .get()
                .map_or_else(kimmy_summary::SummaryMetricsSnapshot::default, |m| m.snapshot()),
        }
    }

    /// Render the page in Prometheus text format, with no engine readings —
    /// every engine series at zero. For a caller with no engine in hand,
    /// which is a test; the `/metrics` handler uses [`Self::render_with`].
    pub fn render(&self) -> String {
        self.render_with(&StorageReadings::default())
    }

    /// [`Self::render`], with the age of the divergence check's reading
    /// measured against `now` rather than the clock (ADR-154). For a test.
    pub fn render_at(&self, now: Instant) -> String {
        self.render_with_at(&StorageReadings::default(), now)
    }

    /// Render the whole `/metrics` page: the engine's readings first, then
    /// the process counters, in the order a scrape has always seen them.
    ///
    /// The engine block used to be a second format string in the route
    /// handler, ahead of this one, which is how nine series came to be on
    /// `/metrics` and not on the OTLP bridge with nothing to object: the
    /// guard that compares the two surfaces reads this render, and those
    /// series were not in it (ADR-142). The readings are handed in rather
    /// than read here, so this type still holds no database handle.
    pub fn render_with(&self, readings: &StorageReadings) -> String {
        self.render_with_at(readings, Instant::now())
    }

    /// [`Self::render_with`], with the age of the divergence check's
    /// reading measured against `now` rather than the clock (ADR-154). The
    /// one series on the page that is a subtraction against the moment of
    /// the read rather than a load of something stored — so it is the one
    /// a test has to be able to read at a moment of its choosing. Uptime
    /// reads the process clock as it always has; it has no test that needs
    /// otherwise.
    pub fn render_with_at(&self, readings: &StorageReadings, now: Instant) -> String {
        // Read once: the worker's atomics move as it runs, and a render that
        // straddled an increment would show mismatched document/chunk pairs.
        // One line per declared task, always, including the ones at 0: the rule
        // for this page is that no series is conditional, so the label set comes
        // from the declared task list rather than from what has happened to
        // retry (`kimmy_task::TASKS`).
        // One line per outcome, always: the label set is the enum's
        // (ADR-191), not what has happened.
        let ddl_confirmations = kimmy_cluster::ConfirmOutcome::ALL
            .iter()
            .map(|outcome| {
                format!(
                    "kimmy_ddl_confirmations_total{{outcome=\"{}\"}} {}\n",
                    outcome.label(),
                    self.get(&self.ddl_confirmations[outcome.slot()])
                )
            })
            .collect::<String>();
        // One line per code, always, from the fixed array and never from what has been seen.
        let api_refused = REFUSED_CODES
            .iter()
            .enumerate()
            .map(|(slot, code)| {
                format!(
                    "kimmy_api_refused_total{{code=\"{}\"}} {}\n",
                    code.as_str(),
                    self.get(&self.api_refused[slot])
                )
            })
            .collect::<String>();
        // Likewise one line per reason, always.
        let sync_serve_failures = kimmy_cluster::ServeFailure::ALL
            .iter()
            .map(|reason| {
                format!(
                    "kimmy_sync_serve_failures_total{{reason=\"{}\"}} {}\n",
                    reason.label(),
                    self.get(&self.sync_serve_failures[reason.slot()])
                )
            })
            .collect::<String>();
        // One line per way and result, always.
        let replay_series = self
            .replay_totals()
            .iter()
            .zip(["inbound", "outbound"])
            .flat_map(|(row, via)| {
                kimmy_cluster::ReplayResult::ALL.iter().map(move |result| {
                    format!(
                        "kimmy_replay_total{{via=\"{via}\",result=\"{}\"}} {}\n",
                        result.label(),
                        row[*result as usize]
                    )
                })
            })
            .collect::<String>();
        let accept_errors = kimmy_cluster::AcceptListener::ALL
            .iter()
            .map(|listener| {
                format!(
                    "kimmy_accept_errors_total{{listener=\"{}\"}} {}\n",
                    listener.label(),
                    self.get(&self.accept_errors[listener.slot()])
                )
            })
            .collect::<String>();
        // The storage engine's page cache, only in a build with its statistics
        // (`storage-cache-metrics`): without them redb reports zeros, which
        // would read as an empty cache, so the series are absent instead.
        let storage_cache = if cfg!(feature = "storage-cache-metrics") {
            format!(
                "# HELP kimmy_storage_cache_bytes Bytes the storage engine's page cache holds now: the read cache and the write buffer together, filled by reads and by commits. Bounded by storage.cache_bytes, softly: it can briefly exceed it, and can count a page twice after a non-durable commit. It is not released on a timer, so it settles at the busiest period's level, and it is most of a node's resident memory.\n\
             # TYPE kimmy_storage_cache_bytes gauge\n\
             kimmy_storage_cache_bytes {cache_bytes}\n\
             # HELP kimmy_storage_cache_evictions_total Pages the storage engine's page cache gave up, since the database was opened: read-cache pages dropped to make room, and write-buffer pages written out early once a transaction's writes pass half of storage.cache_bytes. Rising with reads while kimmy_storage_cache_bytes sits at the bound means the working set is larger than the cache; rising with a large bulk write is the write buffer spilling.\n\
             # TYPE kimmy_storage_cache_evictions_total counter\n\
             kimmy_storage_cache_evictions_total {cache_evictions}\n\
             # HELP kimmy_storage_cache_reads_total Page reads the storage engine served from its page cache (hit) or from the file (miss), since the database was opened.\n\
             # TYPE kimmy_storage_cache_reads_total counter\n\
             kimmy_storage_cache_reads_total{{result=\"hit\"}} {cache_hits}\n\
             kimmy_storage_cache_reads_total{{result=\"miss\"}} {cache_misses}\n",
                cache_bytes = readings.storage_cache.used_bytes,
                cache_evictions = readings.storage_cache.evictions,
                cache_hits = readings.storage_cache.read_hits,
                cache_misses = readings.storage_cache.read_misses,
            )
        } else {
            String::new()
        };
        let task_retries = kimmy_task::retries()
            .into_iter()
            .map(|(task, n)| format!("kimmy_task_retries_total{{task=\"{task}\"}} {n}\n"))
            .collect::<String>();
        // One line per writer this node runs, fixed at startup: a row that
        // appeared later would be a series a dashboard could lose (ADR-187).
        let task_progress = PROGRESS_WRITERS
            .iter()
            .zip(self.task_progress_ages_at(now))
            .filter_map(|(task, age)| {
                age.map(|age| format!("kimmy_task_progress_age_seconds{{task=\"{task}\"}} {age}\n"))
            })
            .collect::<String>();

        let vc = self.vector_counters.get();
        let (embed_docs, embed_chunks, embed_deferred, embed_not_owned, embed_failures, transport) =
            match vc {
                Some(c) => (
                    c.documents_embedded.load(Ordering::Relaxed),
                    c.chunks_embedded.load(Ordering::Relaxed),
                    c.deferred.load(Ordering::Relaxed),
                    c.skipped_not_owned.load(Ordering::Relaxed),
                    c.failures.load(Ordering::Relaxed),
                    kimmy_vector::TransportKind::ALL.map(|k| c.transport_failures(k)),
                ),
                None => (0, 0, 0, 0, 0, [0; 4]),
            };
        let embed_no_shadow = vc.map_or(0, |c| c.skipped_no_shadow.load(Ordering::Relaxed));
        let embed_removed_text = vc.map_or(0, |c| c.removed_text_not_sent.load(Ordering::Relaxed));
        let [t_connect, t_timeout, t_reset, t_other] = transport;
        let sum = self
            .summary_metrics
            .get()
            .map_or_else(kimmy_summary::SummaryMetricsSnapshot::default, |m| m.snapshot());
        let [s_connect, s_timeout, s_reset, s_other] = sum.transport_errors;
        // Copied once, so the counters and the histograms below are the same
        // ticks' worth.
        let pulls = *self.sync_pulls.lock();
        let mut out = format!(
            "# HELP kimmy_databases Number of databases.\n\
             # TYPE kimmy_databases gauge\n\
             kimmy_databases {databases}\n\
             # HELP kimmy_collections Number of collections across all databases.\n\
             # TYPE kimmy_collections gauge\n\
             kimmy_collections {collections}\n\
             # HELP kimmy_unique_violations Unique constraints broken by merging replicated writes.\n\
             # TYPE kimmy_unique_violations counter\n\
             kimmy_unique_violations {violations}\n\
             # HELP kimmy_loss_records_refused_total Loss records this member did not keep, by reason: `cap` (refused on arrival: the document already held K greater ones), `evicted` (a record it held that a newer one displaced), `floor` and `horizon` (a single record older than the collection's floor or the state's horizon), `oversize` (a value over the collection's cut) and `invalid`. Each count is an event on this member, not a count of distinct records: a record refused again by another route counts again. Records that age out of a state with the retention window are not refusals. Not part of any state, and not replicated.\n\
             # TYPE kimmy_loss_records_refused_total counter\n\
             {loss_refused_lines}\
             # HELP kimmy_conflicts_resolved_total `conflictResolved` events this member has made, by the kind of the loss: one for each loss record that entered its state and that it reported (a record older than the retention time by this member's clock is not reported). Per member: two members count one lost write separately, and a write that carries a second kind counts again. `retiredWriter` is reserved and stays 0.\n\
             # TYPE kimmy_conflicts_resolved_total counter\n\
             {conflicts_resolved_lines}\
             # HELP kimmy_out_swaps_total Swaps this member applied live (ADR-272): replacing `$out` bindings that took effect on this member and were the event the name answered from when the pass ended. A binding that took effect and is not visible, and a swap that arrived inside a snapshot grant, count none. This member's own count: two members that meet the same events in another order can differ. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_swaps_total counter\n\
             kimmy_out_swaps_total {out_swaps}\n\
             # HELP kimmy_out_loss_records_total Loss records of a replacing `$out` that this member minted, by kind: `late_write` (a write that lost to a swap) and `snapshot_delete` (reserved, always 0). An event on this member, not a count of distinct records. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_loss_records_total counter\n\
             {out_loss_lines}\
             # HELP kimmy_out_loss_records_dropped_total Loss records of a replacing `$out` that this member did not keep, by reason: `outranked` (a lost cell of a `field` collection that its document's window leaves out: this member makes no record of it) and `evicted` (a record held, put out of the window by a cell it prefers). A window holds `K` lost cells of one document, one cell of each lost write before a second of any, `K` being that of the collection the lost write was addressed to. It counts judgements. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_loss_records_dropped_total counter\n\
             {out_loss_dropped_lines}\
             # HELP kimmy_out_buried_total Physicals of a replacing `$out` that this member buried, by cause: `bound_out` (a later event of the name became visible and the loser rule buried it), `doomed` (a stage no event can make visible, buried with the event that proves it), `orphan` (a stage its creator abandoned before binding it, buried at the abandon) and `drop` (a drop of the name or of its database). Counted by the commit that finished the burial, once per physical this member held; a physical it never held counts none. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_buried_total counter\n\
             {out_buried_lines}\
             # HELP kimmy_register_compacted_total Swap register rows removed by retention compaction, by table: `events` (`REGISTER`), `stages` (`REGISTER_STAGES`), and `names` (`REGISTER_NAMES`). Only buried, superseded history strictly below `tombstone_retention_secs` is compacted; the visible head, its floor event, parked events, and live stages are always kept. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_register_compacted_total counter\n\
             {register_compacted_lines}\
             # HELP kimmy_out_vector_config_discarded_total Replicated vector configurations and removals of one that this member discarded because a replacing `$out` has swapped the name (ADR-272, decision 12: a swapped name keeps no vector configuration in this release): one per delivery, so an entry that arrives twice counts twice. A configuration of a name that only has a stage held, or a binding known ahead of its position, is applied and counts none. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_vector_config_discarded_total counter\n\
             kimmy_out_vector_config_discarded_total {out_vector_config_discarded}\n\
             # HELP kimmy_append_only_replicated_mutation_total Replicated non-insert mutations (update or replace) applied to an append-only collection (for example from a concurrent creation race before options converged). Never refused on replication; logged at WARN. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_append_only_replicated_mutation_total counter\n\
             kimmy_append_only_replicated_mutation_total {append_only_replicated_mutations}\n\
             # HELP kimmy_out_target_changed_total Replacing `$out` binds this member aborted with `409 out_target_changed` because the target collection changed while the stage was built (ADR-272), by what changed: `dropped` (the target or its database was dropped), `options` (merge policy, append_only, conflict retention/cap, or validator changed) and `indexes` (an index was added, dropped or changed, or the target was created while absent). Does not count `503 swap_in_progress` refusals. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_out_target_changed_total counter\n\
             {out_target_changed_lines}\
             # HELP kimmy_out_unbound_stages Alive staging copies of a replacing `$out` held on this member that no valid binding known here names (ADR-272, decision 15). Per member: a member that holds a valid binding does not count the stage, so read every member. 0 at rest.\n\
             # TYPE kimmy_out_unbound_stages gauge\n\
             kimmy_out_unbound_stages {out_unbound_stages}\n\
             # HELP kimmy_out_oldest_unbound_stage_age_seconds Seconds past its deadline, on this member's clock, of the oldest alive unbound `$out` stage held on this member (ADR-272, decision 15); 0 while every stage is within its deadline, and 0 when none is held. Per member: a stage past its deadline is an orphan, so alert on this above 0, sustained.\n\
             # TYPE kimmy_out_oldest_unbound_stage_age_seconds gauge\n\
             kimmy_out_oldest_unbound_stage_age_seconds {out_oldest_unbound_stage_age_seconds}\n\
             # HELP kimmy_out_unbound_stage_bytes Stored bytes (the keys and values of `DOCS` only, with no index entries, oplog or page overhead) across alive unbound `$out` stages on this member (ADR-272, decision 15), as last measured: once in the background after start and in each retention pass; 0 when none is held. Per member.\n\
             # TYPE kimmy_out_unbound_stage_bytes gauge\n\
             kimmy_out_unbound_stage_bytes {out_unbound_stage_bytes}\n\
             # HELP kimmy_commits Writes committed by the storage engine, each durable before it was acknowledged and before anyone could read it. Writes that shared a commit under storage.durability = coalesced count one each.\n\
             # TYPE kimmy_commits counter\n\
             kimmy_commits {commits}\n\
             # HELP kimmy_fsyncs Times the disk was asked to make something durable, whether or not that took an fsync call: one append to the commit log for each commit (a durable commit of the database file for one that is not in the log), one for the commit that writes shared under coalesced, and one for each checkpoint.\n\
             # TYPE kimmy_fsyncs counter\n\
             kimmy_fsyncs {fsyncs}\n\
             # HELP kimmy_commits_grouped_total Writes made durable by the one append of a commit they shared rather than one of their own. 0 under storage.durability = durable.\n\
             # TYPE kimmy_commits_grouped_total counter\n\
             kimmy_commits_grouped_total {grouped}\n\
             {writer_wait}\
             # HELP kimmy_write_lock_wait_timeouts_total Writes that did not get the storage writer inside server.request_timeout_secs, because another transaction held it or because the disk was too far behind with earlier writes; nothing was written and the client was told to retry.\n\
             # TYPE kimmy_write_lock_wait_timeouts_total counter\n\
             kimmy_write_lock_wait_timeouts_total {writer_wait_timeouts}\n\
             # HELP kimmy_write_lock_held_seconds_max The longest any one transaction has held the storage writer since start. Every other write on the node waited behind it.\n\
             # TYPE kimmy_write_lock_held_seconds_max gauge\n\
             kimmy_write_lock_held_seconds_max {writer_hold_max}\n\
             {writer_hold}\
             {hold_decomposition}\
             # HELP kimmy_storage_bytes Size of the database file on disk. The commit log beside it (kimmy_commit_log_size_bytes) is not in it.\n\
             # TYPE kimmy_storage_bytes gauge\n\
             kimmy_storage_bytes {storage}\n\
             {storage_cache}\
             # HELP kimmy_storage_cache_max_bytes The size of the page cache this store was opened with, in bytes: storage.cache_bytes where it is set, else an eighth of the memory the process may use and at least 256 MiB.\n\
             # TYPE kimmy_storage_cache_max_bytes gauge\n\
             kimmy_storage_cache_max_bytes {page_cache_max}\n\
             # HELP kimmy_store_repairs_total What this process had to repair when it opened a store that was not closed: rolled_back=\"false\" kept every commit, and applied from the commit log those that only the log had; rolled_back=\"true\" found a last commit that was not whole, which nobody was told had succeeded unless the disk lost or damaged it, and discarded it. At most one per process. A repair after a clean shutdown means a damaged store.\n\
             # TYPE kimmy_store_repairs_total counter\n\
             kimmy_store_repairs_total{{rolled_back=\"false\"}} {repairs_kept}\n\
             kimmy_store_repairs_total{{rolled_back=\"true\"}} {repairs_rolled_back}\n\
             # HELP kimmy_oplog_entries Entries in the oplog now, read from the count the table keeps. What an open that walks the oplog reads, with their bytes.\n\
             # TYPE kimmy_oplog_entries gauge\n\
             kimmy_oplog_entries {oplog_entries}\n\
             # HELP kimmy_epoch_origins {epoch_origins_help}\n\
             # TYPE kimmy_epoch_origins gauge\n\
             kimmy_epoch_origins {epoch_origins}\n\
             # HELP kimmy_oplog_verified_entries Oplog entries read by the walk that last verified the version vector, at an open or a rewind. 0 with no record, and then the next open walks.\n\
             # TYPE kimmy_oplog_verified_entries gauge\n\
             kimmy_oplog_verified_entries {oplog_verified_entries}\n\
             # HELP kimmy_oplog_verified_logical_bytes Key and value bytes that walk read: logical bytes, not bytes of the file. 0 with no record.\n\
             # TYPE kimmy_oplog_verified_logical_bytes gauge\n\
             kimmy_oplog_verified_logical_bytes {oplog_verified_bytes}\n\
             # HELP kimmy_oplog_verified_walk_seconds How long that walk took. 0 with no record.\n\
             # TYPE kimmy_oplog_verified_walk_seconds gauge\n\
             kimmy_oplog_verified_walk_seconds {oplog_verified_secs}\n\
             # HELP kimmy_vector_index_cache_bytes Estimated bytes of HNSW graphs and packed vectors held in memory across vector collections, those being read or packed now among them. Bounded by vector.index_cache.max_bytes; a graph larger than the whole budget is held anyway.\n\
             # TYPE kimmy_vector_index_cache_bytes gauge\n\
             kimmy_vector_index_cache_bytes {index_cache}\n\
             # HELP kimmy_vector_index_cache_max_bytes The bound of the HNSW graphs and packed vectors held in memory, in bytes: vector.index_cache.max_bytes where it is set, else an eighth of the memory the process may use and at least 512 MiB. 0 is no bound.\n\
             # TYPE kimmy_vector_index_cache_max_bytes gauge\n\
             kimmy_vector_index_cache_max_bytes {index_cache_max}\n\
             # HELP kimmy_vector_graphs_stale HNSW graphs served while they are rebuilt: adopted from a snapshot that was behind the store, or from one a previous process saved and a builder has not yet judged. Rises at the first start of 0.52.0 with the collections searched and falls as the rebuilds land; a graph evicted meanwhile is counted by kimmy_vector_graph_builds_pending.\n\
             # TYPE kimmy_vector_graphs_stale gauge\n\
             kimmy_vector_graphs_stale {graphs_stale}\n\
             # HELP kimmy_vector_graph_builds_pending HNSW builds queued or running, one per collection: what kimmy_vector_graphs_stale counts and also a collection with no graph at all, answered by exact scans until its build lands, and an adopted graph evicted while its rebuild waited. Roll the next member once both read 0.\n\
             # TYPE kimmy_vector_graph_builds_pending gauge\n\
             kimmy_vector_graph_builds_pending {builds_pending}\n\
             # HELP kimmy_vector_graph_unreached_sample The highest score among the HNSW graphs this process built and holds: of the 128 stored vectors each build asks to find themselves, how many did not at the build check's search effort. 8 or more is logged as a warning; every vector is linked, so it is a collection that is hard to search, not one that lost data.\n\
             # TYPE kimmy_vector_graph_unreached_sample gauge\n\
             kimmy_vector_graph_unreached_sample {unreached_sample}\n\
             # HELP kimmy_process_resident_bytes Resident memory of this process as the kernel reports it (VmRSS in /proc/self/status) - the figure a container memory limit is enforced against. Holds storage.cache_bytes, the HNSW graphs, and whatever heap the allocator keeps for reuse after a burst, which is why it does not follow the two byte gauges above down. 0 where /proc is not available.\n\
             # TYPE kimmy_process_resident_bytes gauge\n\
             kimmy_process_resident_bytes {resident}\n\
             # HELP kimmy_process_resident_peak_bytes The most resident memory this process has had at any moment since it started, as this process has seen it (the kernel's VmHWM, and every VmRSS read, whichever is larger) - what a container limit was reached by, readable after the current figure has come back down. 0 where /proc is not available.\n\
             # TYPE kimmy_process_resident_peak_bytes gauge\n\
             kimmy_process_resident_peak_bytes {resident_peak}\n\
             # HELP kimmy_up Always 1; presence indicates the node is serving.\n\
             # TYPE kimmy_up gauge\n\
             kimmy_up 1\n\
             # HELP kimmy_uptime_seconds Seconds since this process started serving.\n\
             # TYPE kimmy_uptime_seconds gauge\n\
             kimmy_uptime_seconds {uptime}\n\
             # HELP kimmy_task_retries_total Times a supervised background task retried its work in place after a transient failure, by task. A task whose count rises while nothing else changes is retrying for ever: alive, and doing no work. For the embedding worker, read it beside kimmy_task_progress_age_seconds, which rises through a retry that never succeeds.\n\
             # TYPE kimmy_task_retries_total counter\n\
             {task_retries}\
             # HELP kimmy_task_progress_age_seconds Seconds since a background writer last completed its work, computed when this page is read: a completed replication round, a stall-probe wake, a dispatcher pass, an embedding flush or idle turn. Since the process started before the first, never 0. Alert on this, and read the gauges a writer sets only while its age is fresh: a dead, stuck or retrying writer leaves them at their last value. A writer this node does not run has no row.\n\
             # TYPE kimmy_task_progress_age_seconds gauge\n\
             {task_progress}\
             # HELP kimmy_runtime_stall_seconds Worst delay a 250 ms timer on the async runtime saw since the last scrape. Above a few tens of milliseconds, something blocked a worker thread - the storage lock or an fsync - and peers may have marked this node down.\n\
             # TYPE kimmy_runtime_stall_seconds gauge\n\
             kimmy_runtime_stall_seconds {stall}\n\
             # HELP kimmy_requests_total HTTP requests handled.\n\
             # TYPE kimmy_requests_total counter\n\
             kimmy_requests_total {requests}\n\
             # HELP kimmy_responses_total HTTP responses by status class.\n\
             # TYPE kimmy_responses_total counter\n\
             kimmy_responses_total{{class=\"2xx\"}} {ok}\n\
             kimmy_responses_total{{class=\"4xx\"}} {client}\n\
             kimmy_responses_total{{class=\"5xx\"}} {server}\n\
             # HELP kimmy_api_refused_total API refusals answered to a client, by code: `stage_collection` (400: a schema change addressed to a hidden staging copy of a replacing `$out`), `swap_in_progress` (503: a write or a vector change to a name whose replacing `$out` is in flight on this member; retry) and `clock_ahead` (503: a schema change refused because this member's own stamps would be refused by the rest of the cluster; retry on another member). Counted where the answer leaves this member, over HTTP and over MCP, so an error that was built and never answered does not count. Every other refusal is not counted here. This member's own count: not part of any state, and not replicated.\n\
             # TYPE kimmy_api_refused_total counter\n\
             {api_refused}\
             # HELP kimmy_authz_denied_total Operations refused by RBAC.\n\
             # TYPE kimmy_authz_denied_total counter\n\
             kimmy_authz_denied_total {denied}\n\
             # HELP kimmy_auth_failures_total Rejected credentials and tokens.\n\
             # TYPE kimmy_auth_failures_total counter\n\
             kimmy_auth_failures_total {auth}\n\
             # HELP kimmy_rate_limited_total Requests refused by a rate limit.\n\
             # TYPE kimmy_rate_limited_total counter\n\
             kimmy_rate_limited_total {limited}\n\
             # HELP kimmy_rate_limited_principal_total Authenticated requests refused by the per-principal rate limit. Also counted in kimmy_rate_limited_total; the difference is the login limiter.\n\
             # TYPE kimmy_rate_limited_principal_total counter\n\
             kimmy_rate_limited_principal_total {limited_principal}\n\
             # HELP kimmy_backups_total Backups served.\n\
             # TYPE kimmy_backups_total counter\n\
             kimmy_backups_total {backups}\n\
             # HELP kimmy_ttl_expired_total Documents deleted by a TTL index.\n\
             # TYPE kimmy_ttl_expired_total counter\n\
             kimmy_ttl_expired_total {ttl_expired}\n\
             # HELP kimmy_ttl_skipped_total Expiry candidates refused because the document was refreshed before the delete.\n\
             # TYPE kimmy_ttl_skipped_total counter\n\
             kimmy_ttl_skipped_total {ttl_skipped}\n\
             # HELP kimmy_ttl_skipped_filter_total Expiry candidates a TTL index held that its partial filter, evaluated as find evaluates it, did not select when the delete re-read the document, and were not deleted. A document moved out of the filter while the pass ran, or one the index should never have held. Should fall to near zero once partial-index membership agrees with the filter; until then each one is a document expiry used to delete.\n\
             # TYPE kimmy_ttl_skipped_filter_total counter\n\
             kimmy_ttl_skipped_filter_total {ttl_skipped_filter}\n\
             # HELP kimmy_index_unkeyed_total Documents stored under an index that could not key them - arrays at two of a compound index's paths, or more than 1000 keys - and are rechecked on every scan of that index instead. Each one is logged at warning naming the index and the document; the index listing reports how many stand under each index as `unkeyed`.\n\
             # TYPE kimmy_index_unkeyed_total counter\n\
             kimmy_index_unkeyed_total {index_unkeyed}\n\
             # HELP kimmy_index_unkeyed_refusals_total Local writes and index creates refused with 400 because an index on this member could not key a document - arrays at two of a compound index's paths, or more than 1000 keys. Counted on the member that refused it, since start; a replicated write is never refused and counts in kimmy_index_unkeyed_total.\n\
             # TYPE kimmy_index_unkeyed_refusals_total counter\n\
             kimmy_index_unkeyed_refusals_total {index_unkeyed_refusals}\n\
             # HELP kimmy_webhook_deliveries_total Webhook delivery attempts by outcome.\n\
             # TYPE kimmy_webhook_deliveries_total counter\n\
             kimmy_webhook_deliveries_total{{outcome=\"delivered\"}} {wh_ok}\n\
             kimmy_webhook_deliveries_total{{outcome=\"failed\"}} {wh_fail}\n\
             # HELP kimmy_webhook_events_total Change events pushed to endpoints.\n\
             # TYPE kimmy_webhook_events_total counter\n\
             kimmy_webhook_events_total {wh_events}\n\
             # HELP kimmy_webhook_dead_lettered_total Change events written to a dead-letter collection after reaching maxAttempts consecutive delivery failures.\n\
             # TYPE kimmy_webhook_dead_lettered_total counter\n\
             kimmy_webhook_dead_lettered_total {wh_dead_lettered}\n\
             # HELP kimmy_webhook_dropped_total Change events dropped after reaching maxAttempts consecutive delivery failures with no deadLetterCollection.\n\
             # TYPE kimmy_webhook_dropped_total counter\n\
             kimmy_webhook_dropped_total {wh_dropped}\n\
             # HELP kimmy_webhook_subscriptions Registered subscriptions by state, counted from this node's registry when this page is read.\n\
             # TYPE kimmy_webhook_subscriptions gauge\n\
             kimmy_webhook_subscriptions{{state=\"active\"}} {wh_active}\n\
             kimmy_webhook_subscriptions{{state=\"unreadable\"}} {wh_unreadable}\n\
             # HELP kimmy_webhook_subscriptions_stalled Active subscriptions this node delivers whose events are held up now, by cause, counted when this page is read; one can count under both.\n\
             # TYPE kimmy_webhook_subscriptions_stalled gauge\n\
             kimmy_webhook_subscriptions_stalled{{cause=\"waiting\"}} {wh_waiting}\n\
             kimmy_webhook_subscriptions_stalled{{cause=\"unreachable\"}} {wh_unreachable}\n\
             # HELP kimmy_webhook_backlog_seconds Age of the oldest undelivered event, across subscriptions this node owns, as of the dispatcher's last pass; kimmy_task_progress_age_seconds says how old that is.\n\
             # TYPE kimmy_webhook_backlog_seconds gauge\n\
             kimmy_webhook_backlog_seconds {wh_backlog}\n\
             # HELP kimmy_durable_cursor_lag_seconds Maximum lag in seconds across active durable cursors on this member, to the millisecond: age of the oldest undelivered entry behind any non-invalidated durable cursor, bounded per scrape. 0 when no durable cursors exist or all are caught up.\n\
             # TYPE kimmy_durable_cursor_lag_seconds gauge\n\
             kimmy_durable_cursor_lag_seconds {durable_cursor_lag}\n\
             # HELP kimmy_cluster_members Peers this node's SWIM membership currently considers alive, counted when this page is read. 0 with clustering off.\n\
             # TYPE kimmy_cluster_members gauge\n\
             kimmy_cluster_members {cluster}\n\
             # HELP kimmy_replication_lag_seconds Seconds this node trails its peers, to the millisecond: the most over every peer of the age of the newest entry this node has witnessed from an origin that peer holds newer entries of. Computed when read, against this node's witnessed vector now and the vector each peer advertised at the start of its last round, successful or not, so a peer whose rounds keep failing still counts, and the reading grows with the clock until the entries arrive by any route. 0 once every peer's advertised entries are here; a peer membership no longer lists as live does not count. 0 when clustering is off.\n\
             # TYPE kimmy_replication_lag_seconds gauge\n\
             kimmy_replication_lag_seconds {lag}\n\
             # HELP kimmy_sync_failures_total Anti-entropy rounds against a peer that failed, any cause: unreachable, refused, or a batch this node could not apply. Rising with kimmy_replication_lag_seconds rising too is a peer whose rounds fail while it holds entries this node lacks.\n\
             # TYPE kimmy_sync_failures_total counter\n\
             kimmy_sync_failures_total {sync_failures}\n\
             # HELP kimmy_sync_peers_backing_off Peers this node is currently backing off from after failed rounds. 0 when every peer answered its last round or clustering is off.\n\
             # TYPE kimmy_sync_peers_backing_off gauge\n\
             kimmy_sync_peers_backing_off {sync_backing_off}\n\
             # HELP kimmy_sync_ddl_refused_total Replicated schema changes this node could not apply to its own data and skipped - an index its peers hold and it does not. Each one is logged at warning with the reason.\n\
             # TYPE kimmy_sync_ddl_refused_total counter\n\
             kimmy_sync_ddl_refused_total {sync_ddl_refused}\n\
             # HELP kimmy_sync_ddl_declined_total Replicated index drops this node declined as older than the index standing under the name here, and had not already recorded. A drop applied when it was current leaves a tombstone, so a re-served window carrying it past the recreation it preceded is a replay and is not counted. What is counted is a drop this member has never seen - a member whose clock ran ahead when it created the index, which is now the only member still holding it; drop it directly on that member.\n\
             # TYPE kimmy_sync_ddl_declined_total counter\n\
             kimmy_sync_ddl_declined_total {sync_ddl_declined}\n\
             # HELP kimmy_sync_ddl_applied_total Replicated schema changes this node applied, by how they arrived: pull, a window this node pulled from a peer; push, a window a peer pushed to confirm a change it made (ADR-140). Counted per entry applied, not per entry received: a refused, declined or skipped entry is not counted here, and neither is a replayed drop this node had already recorded or a change for a collection dropped here, which no outcome series counts. Nor is a change whose entry this node already held as sent, which is not applied again and whose append commits nothing (a kind's own writes are unchanged); it is counted in kimmy_sync_ddl_held_total. A burst of N index changes on one member should read about N on each other member, summed over both labels; compare the increase over a burst, not the total.\n\
             # TYPE kimmy_sync_ddl_applied_total counter\n\
             kimmy_sync_ddl_applied_total{{via=\"pull\"}} {sync_ddl_applied_pull}\n\
             kimmy_sync_ddl_applied_total{{via=\"push\"}} {sync_ddl_applied_push}\n\
             # HELP kimmy_sync_ddl_held_total Replicated schema changes a window carried that this node already held, entry and all, by how they arrived: pull or push, as for kimmy_sync_ddl_applied_total. Not applied again: the append of the entry commits nothing, though a kind's own writes are unchanged (a drop of an index already gone still records its tombstone). Windows overlap by design - a pull that read this node's position before a push landed, a third member relaying what the origin pushed - and this is how much; for an index create it costs a read, not a commit.\n\
             # TYPE kimmy_sync_ddl_held_total counter\n\
             kimmy_sync_ddl_held_total{{via=\"pull\"}} {sync_ddl_held_pull}\n\
             kimmy_sync_ddl_held_total{{via=\"push\"}} {sync_ddl_held_push}\n\
             # HELP kimmy_sync_serve_failures_total Replication connections a peer opened to this node that ended in an error on this side, by reason. io: reading or writing the connection failed mid-exchange. It is a lower bound for peers that gave up waiting: a peer that closes cleanly after this node answered is seen as an ordinary close, so the pushing side's kimmy_ddl_confirmations_total{{outcome=\"failed\"}} and {{outcome=\"timeout\"}} are the reliable signal for abandoned pushes. timeout: a bounded wait ran out mid-exchange: the handshake, a frame that began and stopped arriving, or an answer the peer stopped reading. malformed: a frame this node could not read or would not accept. local: this node's own storage failed answering the peer, a read to serve it or a write applying a window it pushed; a pushed entry this node cannot decode is malformed. unauthenticated: the peer failed the shared-secret proof, or hung up on reading this node's - a member with a different cluster_secret, or one shutting down or giving up mid-handshake, so a burst during a rolling restart is expected. fault: the peer reported a fault of its own; binding: the TLS session gave no channel binding. A kimmyd member produces neither once its handshake completes. release: this node refused the peer at the handshake because it runs another release (a different cluster protocol), so every member must run one. idle: the connection sent no request for the idle bound (300 s): a dialler that died without closing it, or one busy locally for longer (an index build), so an alert on timeout does not fire for it. A clean close between requests is not counted, and neither is a TLS handshake that never completes, which anything that can reach the port can cause. Each is also logged, naming the peer, at WARN, or at INFO for idle.\n\
             # TYPE kimmy_sync_serve_failures_total counter\n\
             {sync_serve_failures}\
             # HELP kimmy_accept_errors_total Accept errors that were a listener's own, by listener: the process or host is out of file descriptors, buffers or memory, so new connections are refused until it clears. A client whose connection went away before it was accepted is not counted. cluster: the replication listener; http: the client-facing listener. Both back off after an error, and both are logged, so a steady rise on both at once is descriptor exhaustion for the whole process.\n\
             # TYPE kimmy_accept_errors_total counter\n\
             {accept_errors}\
             # HELP kimmy_ddl_confirmations_total Schema-change confirmations on a member, one per member per index create or drop this node made (ADR-140), by how each ended (ADR-191). confirmed: the member took the change and did not refuse it. refused: it could not apply it, or declined a drop older than the index it holds. The rest are pending, and anti-entropy carries the change: timeout, the request's deadline passed first; failed, the push errored or timed out; unreached, the member is more than a batch behind or below the retention horizon; purging, it is still purging a drop of the name; stopped_unknown, its batch stopped earlier at a collection it lacks; other_member, a different node answered at the address; task_ended, the push task panicked or was aborted; backoff, the member did not answer the last push and is not pushed to for a while; cancelled, the request went away before an answer, with its client. clock_refused, its batch stopped at a replicated entry whose clock is past its max_clock_skew_secs, and applies once the entry is due.\n\
             # TYPE kimmy_ddl_confirmations_total counter\n\
             {ddl_confirmations}\
             # HELP kimmy_ddl_confirm_pushes_total Windows pushed to members to confirm schema changes (ADR-191). At most one is in flight per member, and each carries everything queued for it, so in a burst this rises far slower than kimmy_ddl_confirmations_total.\n\
             # TYPE kimmy_ddl_confirm_pushes_total counter\n\
             kimmy_ddl_confirm_pushes_total {ddl_confirm_pushes}\n\
             # HELP kimmy_replay_total The restored-member replay (ADR-212): pages of a restored member's own writes that a peer holds, by way and result. inbound: a peer that contacted this member served them; outbound: this member asked on a connection it dialled. served: a page this member sent to a peer that asked; applied: a page carrying this member's own entries applied here (an empty page is not counted); refused: a page that was not what was asked for; ack_timeout: the acknowledgement did not come, so the contact ended (the ordinary pull and push happen at the next one); stalled: a page named a collection this member lacks or is purging and was not applied, which clears itself once an ordinary round brings the collection; kept_failed_local and kept_failed_entry: what was kept of a peer's replay behind a write of this member's own could not be applied, on this member's own storage or on what the entry is, once for each failed try, and it stays kept and is tried again. A restored member that rises on outbound but never on inbound cannot be dialled, which is the case inbound exists for.\n\
             # TYPE kimmy_replay_total counter\n\
             {replay_series}\
             # HELP kimmy_sync_ddl_relogged_total Schema changes a snapshot restore appended to this node's oplog so that it can serve them onward. Not an error: 0 on a member that never caught up by snapshot, and one per index definition a snapshot restored where it did not already hold the entry.\n\
             # TYPE kimmy_sync_ddl_relogged_total counter\n\
             kimmy_sync_ddl_relogged_total {sync_ddl_relogged}\n\
             # HELP kimmy_sync_horizon_state_held_total Pulls this node refused because the window would have crossed history it holds only as the state a snapshot gave it, not because retention removed it (ADR-224). The member asking is told BeyondHorizon; it asks another member first and takes a snapshot only if none can serve it. Not an error: 0 on a member that never caught up by a whole-database snapshot, and a few after one while members behind its grant ask it first.\n\
             # TYPE kimmy_sync_horizon_state_held_total counter\n\
             kimmy_sync_horizon_state_held_total {sync_horizon_state_held}\n\
             # HELP kimmy_sync_unsendable_total Asks of a peer this node could not answer with what was asked for, because an oplog entry, or a document with its merge state on a page of a snapshot, is larger than a frame between members (ADR-311). The peer receives nothing more from this node until retention has removed the entry, or the document is deleted. The log names it. 0 in a healthy cluster: no write that would leave such an entry is accepted.\n\
             # TYPE kimmy_sync_unsendable_total counter\n\
             kimmy_sync_unsendable_total {sync_unsendable}\n\
             # HELP kimmy_sync_divergent_collections Collections a periodic cross-member check currently finds disagreeing with a peer - held there and not here, held by both with a different document count, or (0.48.0) held by both with a different set of (id, stamp) pairs, which kimmy_sync_digest_divergent_collections attributes, or (0.49.0) held by both with different index or vector definitions, which kimmy_sync_definition_divergent_collections attributes; nothing repairs either - confirmed on two checks running. 0 on a converged cluster. Moves for a divergence that leaves every other sync series reading healthy, because nothing about it fails a round.\n\
             # TYPE kimmy_sync_divergent_collections gauge\n\
             kimmy_sync_divergent_collections {sync_divergent}\n\
             # HELP kimmy_sync_divergence_checks_total Contacts with a peer in which the cross-member divergence check above ran, and rounds that did not run it - completed with the pull truncated by the batch cap, or failed. kimmy_sync_divergent_collections reading 0 is evidence that the peers agree only while ran is rising; ran flat while skipped rises means nothing looked, which a bare 0 cannot say. A round that failed is counted in kimmy_sync_failures_total and here as skipped, so ran plus skipped is every round attempted.\n\
             # TYPE kimmy_sync_divergence_checks_total counter\n\
             kimmy_sync_divergence_checks_total{{outcome=\"ran\"}} {sync_div_ran}\n\
             kimmy_sync_divergence_checks_total{{outcome=\"skipped\"}} {sync_div_skipped}\n\
             # HELP kimmy_sync_divergence_count_probes_total Checked contacts in which the document-count half of the check compared the probed collection's count against the peer's, and checked contacts in which it was deferred because one member was behind the other and still catching up. compared flat while ran rises means no document count has been compared against any peer, whatever the gauge reads. A member that is behind but whose position has not moved for {frozen} consecutive checked contacts and {frozen_secs} seconds is compared regardless, so a member whose replication has stopped is not deferred for as long as it stays stopped.\n\
             # TYPE kimmy_sync_divergence_count_probes_total counter\n\
             kimmy_sync_divergence_count_probes_total{{outcome=\"compared\"}} {sync_div_compared}\n\
             kimmy_sync_divergence_count_probes_total{{outcome=\"deferred\"}} {sync_div_deferred}\n\
             # HELP kimmy_sync_digest_divergent_collections Collections the cut digest currently finds disagreeing with a peer: the two members hold different (id, stamp) sets for them once what each had not yet processed is set aside, seen on two compared checks running. Also counted in kimmy_sync_divergent_collections, which this attributes. Repaired by the document repair unless cluster.divergence_repair is off (kimmy_sync_digest_repairs_total); a finding that stands after it is a divergence the repair does not change. Compare (id, stamp) of the collection on both members before wiping either (operations.md, The divergence check).\n\
             # TYPE kimmy_sync_digest_divergent_collections gauge\n\
             kimmy_sync_digest_divergent_collections {sync_digest_divergent}\n\
             # HELP kimmy_sync_divergence_digest_probes_total Collections the cut digest looked at, by outcome. compared: both sides' digests were taken at one cut, with the keys either side had not yet processed set aside, and compared; the gauge reading 0 means the members agree only while this rises. unanswered: a checked contact whose peer returned no digest (a build before it). probed: a contact asked with the cut alone, to learn whether the peer answers digests. deferred, by reason: not compared, and none is silent. bare_tombstone: a tombstone no oplog entry stands behind sits above the cut on either side. horizon: the oplog above the cut cannot be read in full here. database_tombstone: a database drop is recorded for the collection's database and the cut does not yet cover it, or the collection is not newer than the drop. moved: a write landed between the plan and the comparison. uncovered_cap: more uncovered keys than a request or an answer carries. budget: the scan or the point reads that subtract uncovered keys spent their wall time or their bytes (expected when the tail is cold). busy: the peer was already answering a digest probe, counted once for each collection planned. incarnation: this side or the peer holds a drop tombstone for the collection that the cut does not yet cover, so a member may still hold the life it ended, or the collection is not newer than the drop. self_check_busy: a self-check was running or over its budget. error: this side failed to plan or to compare, and the contact went on without the digest. malformed: an entry of the peer's answer did not decode and was dropped. corrected: a mismatch was this node's own row drifting from its records, corrected and not reported. A collection busy on the peer that the contact's rotation does not name is not answered and not counted; the rotation names it another contact. Deferrals are reported, not graded; compared must be above 0 for each live pair.\n\
             # TYPE kimmy_sync_divergence_digest_probes_total counter\n\
             kimmy_sync_divergence_digest_probes_total{{outcome=\"compared\"}} {sync_digest_compared}\n\
             kimmy_sync_divergence_digest_probes_total{{outcome=\"unanswered\"}} {sync_digest_unanswered}\n\
             kimmy_sync_divergence_digest_probes_total{{outcome=\"probed\"}} {sync_digest_probed}\n\
             {sync_digest_deferred_lines}\
             # HELP kimmy_sync_digest_drift_total Kept digest rows a self-check found disagreeing with the records they summarise, and corrected, since the process started. A healthy node reads 0; a rising value is a bug in the digest's maintenance and is logged at ERROR.\n\
             # TYPE kimmy_sync_digest_drift_total counter\n\
             kimmy_sync_digest_drift_total {sync_digest_drift}\n\
             # HELP kimmy_sync_digest_repairs_total Document repairs of a confirmed cut-digest finding, by outcome: the end of a repair, or the gate that refused to plan one. applied: a repair ran to its end; whether it worked is judged at the next compared digest and counted in kimmy_sync_digest_repair_judgements_total. too_large: the collection holds more live documents than cluster.repair_max_documents and is left to the operator. abandoned: three rounds in a row applied nothing. transient: a peer error, a stop, a drop, a whole-database pull taking the peer over, or a cancellation; changes nothing but the cooldown. skipped_count_repair: a count repair of the collection is queued, active or cooling. disabled: cluster.divergence_repair is off.\n\
             # TYPE kimmy_sync_digest_repairs_total counter\n\
             {sync_digest_repairs_lines}\
             # HELP kimmy_sync_digest_repair_judgements_total What the loop guard made of a document repair, at the first compared digest after it ended. effective: the digests matched. ineffective: they differed, and the repair backs off (5 min, 15 min, 45 min, 2 h 15 min, 6 h). unjudged: no compared digest arrived within the deadline. recurring: the finding cleared and recurred more than three times in an hour and the collection was stopped, and an ERROR is logged.\n\
             # TYPE kimmy_sync_digest_repair_judgements_total counter\n\
             {sync_digest_repair_judgements_lines}\
             # HELP kimmy_sync_digest_repair_rows_total Rows of the pages a document repair pulled, by result. applied: rows that won last-writer-wins and were written. created: young lost inserts written. left: live rows this member held nothing for and the repair did not write (the operator rule in operations.md decides). left_tombstone: tombstone rows this member held nothing for. superseded: rows that addressed a life this member has buried.\n\
             # TYPE kimmy_sync_digest_repair_rows_total counter\n\
             {sync_digest_repair_rows_lines}\
             # HELP kimmy_sync_digest_repair_stopped_collections Collections whose document repair the loop guard has stopped for recurring (more than three clear-and-recur episodes in an hour). A stop lasts six hours or until the collection has had no confirmed finding for an hour.\n\
             # TYPE kimmy_sync_digest_repair_stopped_collections gauge\n\
             kimmy_sync_digest_repair_stopped_collections {sync_digest_repair_stopped}\n\
             # HELP kimmy_sync_divergence_repair_enabled 1 when cluster.divergence_repair is on, 0 when this member only detects.\n\
             # TYPE kimmy_sync_divergence_repair_enabled gauge\n\
             kimmy_sync_divergence_repair_enabled {sync_divergence_repair_enabled}\n\
             # HELP kimmy_gc_tombstone_horizon_seconds The collected-through horizon, as a Unix time in seconds: the cutoff of the last retention pass that removed a tombstone, or this build's reset at open (a start after an upgrade, a rollback or a restore resets it to the start time). It moves only when a pass removes something, so a member that collects nothing holds it indefinitely; it is not now minus retention. A document repair writes a row only when the row is newer than the larger of this member's horizon and the sender's. A fast clock pins it ahead until real time passes it.\n\
             # TYPE kimmy_gc_tombstone_horizon_seconds gauge\n\
             kimmy_gc_tombstone_horizon_seconds {gc_tombstone_horizon}\n\
             # HELP kimmy_sync_definition_repairs_total Definition repairs of a confirmed definition finding, by outcome: the end of a repair, or the gate that refused to plan one. applied: the repair pulled the first page of the peer's snapshot of the collection and applied it; whether it worked is judged at the next compared definition digest (kimmy_sync_definition_repair_judgements_total), and what it did with each index is in kimmy_sync_definition_repair_indexes_total. too_large: the collection holds more live documents than cluster.repair_max_index_documents. abandoned: three rounds in a row applied nothing. transient: a peer error, a stop, a drop, a whole-database pull taking the peer over, or a cancellation. disabled: cluster.divergence_repair is off.\n\
             # TYPE kimmy_sync_definition_repairs_total counter\n\
             {sync_definition_repairs_lines}\
             # HELP kimmy_sync_definition_repair_judgements_total What the loop guard made of a definition repair, at the first compared definition digest after it ended. effective: the digests matched. ineffective: they differed. explained: this build refused a definition the repair applied, so a refusal hint covers the difference; not effective, and the finding stops being repaired. unjudged: no compared definition digest arrived within the deadline.\n\
             # TYPE kimmy_sync_definition_repair_judgements_total counter\n\
             {sync_definition_repair_judgements_lines}\
             # HELP kimmy_sync_definition_repair_indexes_total What a definition repair did with the indexes of the page it applied, by result. built: a plain index this member lacked was built. refused: this build cannot apply the definition (also counted in kimmy_sync_ddl_refused_total). rival: the name is held here under a different definition. unique, ttl: not built, because building a unique index can refuse documents and a TTL index deletes them. history: the index belongs to a life this member buried. tombstoned: this member dropped the index after it was made. ambiguous: the index is at or below the collected-through horizon, so a drop this member made may have been collected. gone: the collection is gone here. too_large: the collection holds more live documents than cluster.repair_max_index_documents.\n\
             # TYPE kimmy_sync_definition_repair_indexes_total counter\n\
             {sync_definition_repair_indexes_lines}\
             # HELP kimmy_sync_definition_divergent_collections Collections the definition digest currently finds disagreeing with a peer: the two members hold different index or vector definitions for them, seen on two compared checks running. Also counted in kimmy_sync_divergent_collections, which this attributes. Repaired by the definition repair unless cluster.divergence_repair is off (kimmy_sync_definition_repairs_total), for a missing plain index only; every other difference stands. Read the indexes of the collection on both members (GET /v1/db/{{db}}/coll/{{coll}}/indexes) and compare the definition the WARN names, including expireAfterSeconds and unique, before recreating anything (operations.md, The definition digest).\n\
             # TYPE kimmy_sync_definition_divergent_collections gauge\n\
             kimmy_sync_definition_divergent_collections {sync_definition_divergent}\n\
             # HELP kimmy_sync_divergence_definition_probes_total Collections the definition digest looked at, by outcome. compared: both sides' digests of the collection's index and vector definitions were taken at one cut and compared; the gauge reading 0 means the members agree only while this rises. explained: the digests differed and a valid refusal hint on one side covers every differing definition, a refusal this member or the peer remembers (the hint outlives a restart; kimmy_sync_ddl_refused_total does not), so the difference is known; never counted as compared; read GET /v1/db/{{db}}/coll/{{coll}}/indexes on both members to see it. unanswered: a checked contact whose peer returned no definition digest (a build before it). deferred, by reason: not compared, and none is silent. incarnation: this side or the peer holds a drop tombstone for the collection that the cut does not yet cover, or the collection is not newer than the drop. database_tombstone: the same for the collection's database. definition_above_cut: an index or vector configuration of the collection was made or dropped above the cut, so it is in motion. horizon: the cut is below what retention removed, so no collection can be judged on either side. error: this side failed to compute or to compare, and the contact went on without it. malformed: an entry of the peer's answer did not decode, or carried a digest of the wrong width. format: the peer's answer is of another format of the digest (a roll across a change of what is hashed), so no collection is compared with it until both run the same. Deferrals are reported, not graded; compared must be above 0 for each live pair.\n\
             # TYPE kimmy_sync_divergence_definition_probes_total counter\n\
             kimmy_sync_divergence_definition_probes_total{{outcome=\"compared\"}} {sync_definition_compared}\n\
             kimmy_sync_divergence_definition_probes_total{{outcome=\"explained\"}} {sync_definition_explained}\n\
             kimmy_sync_divergence_definition_probes_total{{outcome=\"unanswered\"}} {sync_definition_unanswered}\n\
             {sync_definition_deferred_lines}\
             # HELP kimmy_sync_divergence_check_age_seconds Seconds since the last contact, with any peer, in which the cross-member divergence check ran, computed when this page is read. Before the first such contact, seconds since the process started, never 0; 0 on a node without clustering, so alert on it only where kimmy_task_progress_age_seconds has a replication row. Above a few multiples of cluster.sync_interval_secs, kimmy_sync_divergent_collections is holding a value nothing has re-examined, whether the rounds are failing or the loop itself is stuck - look at kimmy_sync_failures_total, kimmy_sync_peers_backing_off and kimmy_write_lock_wait_seconds.\n\
             # TYPE kimmy_sync_divergence_check_age_seconds gauge\n\
             kimmy_sync_divergence_check_age_seconds {sync_div_age}\n\
             # HELP kimmy_sync_entries_skipped_total Replicated entries a sync round left rather than took. unknown_collection: batches stopped at an entry for a collection this node has no record of - neither holding it nor a tombstone for it - because its creation was witnessed here without being applied, or has aged out of the peer's oplog; one per stopped batch, the window is re-served from the same place every round, and the round plans a snapshot from the peer to bring the collection. A collection dropped here is history instead and stops nothing. beyond_advertised: entries above the vector the peer advertised before serving the window, left for the next round, which asks for them from the right position; ordinary and rare on a busy cluster. A hole of either kind reads 0 on kimmy_replication_lag_seconds; this and kimmy_sync_divergent_collections are what move. purge_pending: batches stopped at a replicated creation, and snapshot pages that would create a collection, of a name whose earlier collection this node's drop purger is still removing (ADR-189); nothing is missing, so no snapshot is planned and a repair waiting on one is not abandoned, the window or page is asked for again from the same place until the purge is done, and nothing stamped after the creation is taken meanwhile, so kimmy_sync_divergence_check_age_seconds rises by design. clock_refused: batches stopped at an entry of a field collection, and snapshot pages stopped at a document, whose clock is more than max_clock_skew_secs ahead of this node's (U1); nothing is missing, so no repair is planned, nothing stamped after it is taken meanwhile, and the window or page is asked for again from the same place and applies once the entry is due; see kimmy_sync_clock_refused_total for the origin.\n\
             # TYPE kimmy_sync_entries_skipped_total counter\n\
             kimmy_sync_entries_skipped_total{{reason=\"unknown_collection\"}} {sync_skipped_unknown}\n\
             kimmy_sync_entries_skipped_total{{reason=\"beyond_advertised\"}} {sync_skipped_beyond}\n\
             kimmy_sync_entries_skipped_total{{reason=\"purge_pending\"}} {sync_skipped_purge}\n\
             kimmy_sync_entries_skipped_total{{reason=\"clock_refused\"}} {sync_skipped_clock}\n\
             # HELP kimmy_sync_clock_refused_total Replicated entries and snapshot documents of any collection this node refused until due because their clock is more than max_clock_skew_secs ahead of its own (U1), by the origin (node id) that sent them. One per stopped batch or page, counted once its commit is final; at most 64 origins are named and the rest are summed under origin=\"other\", because the label comes from a peer's stamp. A refused entry is neither applied nor witnessed and applies once it is due: a rising value names a member whose clock is ahead of this one by more than the bound, or a write from the future.\n\
             # TYPE kimmy_sync_clock_refused_total counter\n\
             {sync_clock_refused_lines}\
             # HELP kimmy_register_waiting_for_stage Replicated bindings of a swap's stage (`$out`, ADR-272) that stopped a sync batch because the stage's creation is not held here, by the origin (node id) that sent the binding. One per stopped batch, counted once its transaction aborted; at most 64 origins are named and the rest are summed under origin=\"other\". Nothing is lost: the batch stops at the binding, is asked for again from the same place, and goes on once the creation arrives, in the same round. A value that keeps rising for one origin names a member whose stage creation never reaches this node.\n\
             # TYPE kimmy_register_waiting_for_stage counter\n\
             {register_waiting_lines}\
             # HELP kimmy_register_resolve_fallback_total Resolutions of a swapped name that found the stored visibility row stale or missing, and answered from the register's events instead: the row named a collection this member does not hold, the newest event in effect is not the one the row was decided against, or the name has events and no row. The answer is right and slower until the next settle pass rewrites the row. Expected to read 0 on every member, except one that took a name's events with no stage row to name them from (a fresh joiner of such a member), which counts one per resolve of the name until the name's next event: a value that rises otherwise names a transaction that changed what a name serves without running the pass for it. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_register_resolve_fallback_total counter\n\
             kimmy_register_resolve_fallback_total {register_resolve_fallback}\n\
             # HELP kimmy_snapshot_join_restarts_total Whole-database snapshots this member restarted from their first page. A snapshot's last page found a stage the sender buried after the first page read it, by an event the first page's grant does not cover, so the member held the stage partly filled and its own tests could not bury it; the last page was not applied and the snapshot asked again from page one, whose grant covers the event. A stage restarts a snapshot once, so the restarts of one snapshot are bounded by the stages the sender buries while it runs. Expected to read 0 on a quiet cluster; a value that keeps rising names a sender that swaps a name faster than a snapshot of it is read. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_snapshot_join_restarts_total counter\n\
             kimmy_snapshot_join_restarts_total {snapshot_join_restart}\n\
             # HELP kimmy_snapshot_listed_stages_left_total Stages a snapshot's last page listed as not alive at the sender that this member left standing, or holds none of, and did not restart the snapshot for: no event above the grant says why the sender buried them (a plain drop of a hidden collection, or a stage that already restarted this snapshot), and this member's own tests do not bury them. The snapshot completes; the stage row is kept, with no collection and no tombstone. Expected to read 0. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_snapshot_listed_stages_left_total counter\n\
             kimmy_snapshot_listed_stages_left_total {snapshot_listed_stage_left}\n\
             # HELP kimmy_register_life_burials_total Standing lives the register buried, by the route that buried them (ADR-272 decision 6). A member that dropped a name, or met its drop, before it knew of a swap may make the name again; when the swap's stage, created below that drop, reaches it, the drop is the swap's, as it is on every member that knew of the swap first, and the life it made is buried with its documents. The route `seed` is the member meeting the stage after the drop (the drop it holds as a tombstone becomes a logical drop of the name over the life); the route `drop` is the member holding the stage first and meeting the drop after the life was made. Both are the loss the ADR names, lost and reported: the count and the warning that carries the drop's stamp and the life's creation are the report. A life made after a database's drop is never buried this way. Expected to read 0 on a cluster whose members all know of a swap before a client makes its name again; a value that rises names a name made again by a member the swap had not reached. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_register_life_burials_total counter\n\
             {register_life_burial_lines}\
             # HELP kimmy_register_hidden_creations_total Creations of a collection that this member took from a peer and whose name the register then hides: the name answers NOT FOUND here for the collection just made, because a drop of the name that is in effect here (a logical drop of a swapped name, or the drop a database drop writes beside it) is above it, while a member that did not meet the swap in this order serves the collection (ADR-272 decision 5). The disagreement does not heal by itself. It is counted where the creation is taken, with a warning that names the collection, the creation's stamp and the event that hides it; a collection made on this member is not counted, and a snapshot page cannot make one. Expected 0: a value above 0 is a member that answers NOT FOUND for a name another member serves.\n\
             # TYPE kimmy_register_hidden_creations_total counter\n\
             kimmy_register_hidden_creations_total {register_hidden_creations}\n\
             # HELP kimmy_sync_reserved_names_refused_total Creations of a collection that this member refused because the name is one the atomic `$out` swap reserves and nothing makes it the swap's: a name that carries `.__stg.` and a creation with no stage's information, or one that carries `.__rc.` and no parseable recreation stamp. A client cannot make either name, so one that arrives, in a replicated entry or in a snapshot page's definition, is from a member whose own check was bypassed; it would stand as a hidden collection the register knows nothing of. It is refused where it arrives, with a warning that names the collection and where it came from, and what follows it in the window or the page goes on. Expected to read 0. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_sync_reserved_names_refused_total counter\n\
             kimmy_sync_reserved_names_refused_total {sync_reserved_names_refused}\n\
             # HELP kimmy_snapshot_documents_skipped_total Documents a snapshot page carried that this member skipped because it holds no collection for them and has no tombstone to say the collection is gone, by `within_grant`: `true` when the document's stamp is at or below the snapshot's grant (nothing will serve it again: a physical of a swapped name this member never held, or a vector shadow whose parent was buried, are the known cases), `false` when it is above the grant (the entries route serves it). The page still applies. Expected to read 0 on a join; a value that rises names a snapshot whose documents arrived without their collection. This member's own count. Not part of any state, and not replicated.\n\
             # TYPE kimmy_snapshot_documents_skipped_total counter\n\
             {snapshot_skip_lines}\
             # HELP kimmy_snapshot_register_carry_bytes The size, in bytes, of this member's swap register carry, computed directly from its register tables (events in effect, stage rows, post-drop rows, and their names rows) on every member without waiting for a snapshot, and refreshed at start, on each retention pass and when a snapshot is built (a scrape reads the value last measured). The named budget is 63 MiB (about 180,000 swaps cluster-wide at about 365 bytes each). Warnings at a quarter and at half of that budget are each logged at most once an hour. A member cannot join by snapshot while the swap register's carry exceeds one page (63 MiB): the join is refused until the register is paged. This member's own measure, not part of any state and not replicated.\n\
             # TYPE kimmy_snapshot_register_carry_bytes gauge\n\
             kimmy_snapshot_register_carry_bytes {snapshot_register_carry_bytes}\n\
             # HELP kimmy_snapshot_pull_age_seconds Age in seconds of each held whole-database snapshot pull, from the commit of its first page, by peer. Present only while a whole-database pull is held; survives restart. An old pull whose age keeps rising is landing pages without completing.\n\
             # TYPE kimmy_snapshot_pull_age_seconds gauge\n\
             {snapshot_pull_age_lines}\
             # HELP kimmy_clock_hlc_lead_seconds How far this member's logical clock leads its own physical clock, in whole seconds rounded up; 0 when it does not. A gauge, read at scrape. Replication cannot push it past max_clock_skew_secs, so a value above that is a member whose own clock ran ahead: every other member holds back its entries, and its schema changes and replacing $out requests are refused with 503 clock_ahead, until the lead is gone. Fix the clock; if the lead is long, wipe the member and rejoin it.\n\
             # TYPE kimmy_clock_hlc_lead_seconds gauge\n\
             kimmy_clock_hlc_lead_seconds {clock_hlc_lead_seconds}\n\
             # HELP kimmy_clock_own_stamps_refused_seconds How long, in whole seconds rounded up, a live peer is still known to refuse this member's entries because their clock is past that peer's max_clock_skew_secs, on this member's clock; 0 when none does. A gauge, read at scrape. It is set when a peer's answer to a push says it stopped at an entry of this member for its clock, and ends when a later push to that peer went through or the time passes. While it is above 0 this member's schema changes and replacing $out requests are refused with 503 clock_ahead. A peer whose clock is behind is the usual cause: check the clocks.\n\
             # TYPE kimmy_clock_own_stamps_refused_seconds gauge\n\
             kimmy_clock_own_stamps_refused_seconds {own_stamps_refused_seconds}\n\
             # HELP kimmy_sync_held_marks_released_total Entries this node held as state - written by a snapshot page, a carried delete or a scoped repair, above the vector it advertises - that arrived in a sync window served contiguously from its position and were released: the mark removed and both vectors raised over the entry. One per entry, counted when the batch commits. The release path itself: the beyond_advertised reason of kimmy_sync_entries_skipped_total rises on a peer while these entries are held and also for the ordinary race, and only this tells the two apart.\n\
             # TYPE kimmy_sync_held_marks_released_total counter\n\
             kimmy_sync_held_marks_released_total {sync_held_released}\n\
             # HELP kimmy_sync_held_marks Entries this node holds as state rather than history - written by a snapshot page, a carried delete or a scoped repair above the vector it advertises - and still waiting to arrive in a sync window contiguous from its position, which releases them. A gauge, read at scrape. Non-zero is not a fault: a member caught up by snapshot holds entries until they arrive as history. Non-zero and not falling over many rounds is a member whose peers are not serving those entries, and each pull names them to its peers as spans until they are.\n\
             # TYPE kimmy_sync_held_marks gauge\n\
             kimmy_sync_held_marks {sync_held_marks}\n\
             # HELP kimmy_sync_repair_rounds_total Sync rounds spent on the count half's repair against a peer (the document and definition repairs have their own series): re-serving its oplog from the earlier of the divergent collection's creation and its incarnation floor, or pulling its snapshot, after the divergence check confirmed a collection against it or a batch stopped at a collection this node lacks. Rising is a repair under way; it stops when the repair reaches the peer's tail.\n\
             # TYPE kimmy_sync_repair_rounds_total counter\n\
             kimmy_sync_repair_rounds_total {sync_repair_rounds}\n\
             # HELP kimmy_sync_count_repair_outcomes_total Count-repair outcomes of special dispositions. hidden_physical_refused: count-repair fallbacks on a held hidden physical collection (stage or recreation) refused without sending a scoped snapshot; the finding stays in kimmy_sync_divergent_collections.\n\
             # TYPE kimmy_sync_count_repair_outcomes_total counter\n\
             kimmy_sync_count_repair_outcomes_total{{result=\"hidden_physical_refused\"}} {sync_count_repair_hidden_refused}\n\
             # HELP kimmy_sync_register_holes Distinct register physical collection ids that the existence half learned this member lacks while already covered past their creation, and still holds no record of. Expected 0; falls as soon as a record arrives by any route.\n\
             # TYPE kimmy_sync_register_holes gauge\n\
             kimmy_sync_register_holes {sync_register_holes}\n\
             # HELP kimmy_sync_register_stops Pairs of (peer, collection id) whose replication currently stands stopped at an entry into a missing register physical created within this member's coverage. Expected 0; falls when a record arrives or when the peer leaves a non-empty member list.\n\
             # TYPE kimmy_sync_register_stops gauge\n\
             kimmy_sync_register_stops {sync_register_stops}\n\
             # HELP kimmy_sync_register_answer_above_vector_total Scoped register physical answers whose creation stamp sat above this member's witnessed vector; counted apart and not remembered as a hole.\n\
             # TYPE kimmy_sync_register_answer_above_vector_total counter\n\
             kimmy_sync_register_answer_above_vector_total {sync_register_answer_above_vector}\n\
             # HELP kimmy_register_findings_total Confirmed register divergences found by the register detector, including confirmations that record state-held rows without queuing a repair because the peer held the fact parked.\n\
             # TYPE kimmy_register_findings_total counter\n\
             kimmy_register_findings_total {register_findings}\n\
             # HELP kimmy_register_repair_failed_total Pending register repairs that did not discharge on a whole-database pull, including the non-fault race where a collection is dropped between confirmation and the pull.\n\
             # TYPE kimmy_register_repair_failed_total counter\n\
             kimmy_register_repair_failed_total {register_repair_failed}\n\
             # HELP kimmy_register_peer_lacks_total Register detector exchanges where the peer lacked a covered register fact that this member held; the peer runs its own detector.\n\
             # TYPE kimmy_register_peer_lacks_total counter\n\
             kimmy_register_peer_lacks_total {register_peer_lacks}\n\
             # HELP kimmy_register_not_compared_total Register detector exchanges whose drop part was not compared because the peer's tombstone horizon sat above the asked drop bound.\n\
             # TYPE kimmy_register_not_compared_total counter\n\
             kimmy_register_not_compared_total {register_not_compared}\n\
             # HELP kimmy_register_state_compared_total Databases whose applied register state hash was compared at an equal cut by the observe-only state check.\n\
             # TYPE kimmy_register_state_compared_total counter\n\
             kimmy_register_state_compared_total {register_state_compared}\n\
             # HELP kimmy_register_state_differs_total Databases whose applied register state hash differed at an equal cut in the observe-only state check on two comparisons in a row with one peer; a first difference is only a suspect. Expected 0; plans no repair.\n\
             # TYPE kimmy_register_state_differs_total counter\n\
             kimmy_register_state_differs_total {register_state_differs}\n\
             # HELP kimmy_register_state_skipped_busy_total State checks this member did not run because it was applying a change that can alter the applied register state (a window or batch holding a schema change, a snapshot pull including one a restart left part way through, or a local database drop) while it hashed, as asker or as answerer. Rising under schema-change load is expected; rising with nothing applying points at a snapshot pull left unfinished.\n\
             # TYPE kimmy_register_state_skipped_busy_total counter\n\
             kimmy_register_state_skipped_busy_total {register_state_skipped_busy}\n\
             # HELP kimmy_sync_reset_ticks_total Sync ticks scheduled by a reset rather than by cluster.sync_interval_secs: the previous tick ended a peer's contact still draining and this one resumed it at once instead of waiting out the rest of the interval. Rising steadily, tick after tick, is a peer with a backlog deep enough to fill every tick's budget; it stops once that peer catches up or the contact instead hits the pull ceiling, which is never resumed this way.\n\
             # TYPE kimmy_sync_reset_ticks_total counter\n\
             kimmy_sync_reset_ticks_total {sync_reset_ticks}\n\
             # HELP kimmy_cluster_push_notify_sent_total Best-effort push-notify wake-up hints sent to peers after local commits.\n\
             # TYPE kimmy_cluster_push_notify_sent_total counter\n\
             kimmy_cluster_push_notify_sent_total {cluster_push_notify_sent}\n\
             # HELP kimmy_cluster_push_notify_coalesced_total Local commits or in-flight push-notify hints coalesced rather than sent individually.\n\
             # TYPE kimmy_cluster_push_notify_coalesced_total counter\n\
             kimmy_cluster_push_notify_coalesced_total {cluster_push_notify_coalesced}\n\
             # HELP kimmy_cluster_push_notify_woke_pull_total Replication pull ticks woken early by an inbound Notify hint ahead of this member's witnessed watermark.\n\
             # TYPE kimmy_cluster_push_notify_woke_pull_total counter\n\
             kimmy_cluster_push_notify_woke_pull_total {cluster_push_notify_woke_pull}\n\
             # HELP kimmy_sync_pulled_entries_total Entries sync pulls carried from peers, whatever became of each - applied, superseded, a schema change or left for a later window. Divide the growth of kimmy_sync_pull_seconds_sum{{phase=\"apply\"}} by the growth of this for what applying one entry costs, whatever size the batches were.\n\
             # TYPE kimmy_sync_pulled_entries_total counter\n\
             kimmy_sync_pulled_entries_total {sync_pulled_entries}\n\
             # HELP kimmy_sync_entry_wait_ahead_total Sync pulls whose oldest entry this node lacked carried a timestamp later than this node's clock read when the batch arrived, so its wait could not be taken and is not in kimmy_sync_entry_wait_seconds. A peer's clock, or one its stamps witnessed, runs ahead of this node's; rising steadily is clock skew between members, and the wait histogram is under-reading by the pulls counted here.\n\
             # TYPE kimmy_sync_entry_wait_ahead_total counter\n\
             kimmy_sync_entry_wait_ahead_total {sync_entry_wait_ahead}\n\
             # HELP kimmy_sync_contacts_total Contacts with a peer in a sync tick, by how they ended. caught_up: the last pull did not come back truncated, so nothing more could be pulled at once. budget: a pull came back truncated and the next would not have fitted in what was left of cluster.sync_interval_secs, so a backlog was carried into the next tick. ceiling: truncated with time left, after the most pulls one contact may make. failed: a pull failed. budget rising is a backlog outliving a tick; kimmy_sync_pull_seconds says whether the tick's time went to the peer serving, to waiting for this node's writer, or to applying.\n\
             # TYPE kimmy_sync_contacts_total counter\n\
             kimmy_sync_contacts_total{{ended=\"caught_up\"}} {sync_ended_caught_up}\n\
             kimmy_sync_contacts_total{{ended=\"budget\"}} {sync_ended_budget}\n\
             kimmy_sync_contacts_total{{ended=\"ceiling\"}} {sync_ended_ceiling}\n\
             kimmy_sync_contacts_total{{ended=\"failed\"}} {sync_ended_failed}\n\
             # HELP kimmy_tls_reloads_total Certificate reload attempts by outcome. A failed reload leaves the certificate already in use serving.\n\
             # TYPE kimmy_tls_reloads_total counter\n\
             kimmy_tls_reloads_total{{outcome=\"ok\"}} {tls_ok}\n\
             kimmy_tls_reloads_total{{outcome=\"failed\"}} {tls_fail}\n\
             # HELP kimmy_jwks_refresh_total Attempts to refresh the OIDC provider's signing keys, by outcome. A failed refresh leaves the key set already in use verifying.\n\
             # TYPE kimmy_jwks_refresh_total counter\n\
             kimmy_jwks_refresh_total{{outcome=\"ok\"}} {jwks_ok}\n\
             kimmy_jwks_refresh_total{{outcome=\"failed\"}} {jwks_fail}\n\
             # HELP kimmy_embed_documents_total Documents whose vectors this node wrote.\n\
             # TYPE kimmy_embed_documents_total counter\n\
             kimmy_embed_documents_total {embed_docs}\n\
             # HELP kimmy_embed_chunks_total Provider inputs embedded - the closest proxy for provider spend.\n\
             # TYPE kimmy_embed_chunks_total counter\n\
             kimmy_embed_chunks_total {embed_chunks}\n\
             # HELP kimmy_embed_deferred_total Foreign-written documents held for a later re-check.\n\
             # TYPE kimmy_embed_deferred_total counter\n\
             kimmy_embed_deferred_total {embed_deferred}\n\
             # HELP kimmy_embed_skipped_not_owned_total Documents dropped un-embedded because another node owns embedding - the duplicate provider calls this counts replacing is the 3x amplification measured in the August 2026 load test.\n\
             # TYPE kimmy_embed_skipped_not_owned_total counter\n\
             kimmy_embed_skipped_not_owned_total {embed_not_owned}\n\
             # HELP kimmy_embed_skipped_no_shadow_total Documents and scans skipped because a collection is configured for vectors and its shadow collection is not on this node. Should read 0; rising means a configuration without the collection its vectors are stored in.\n\
             # TYPE kimmy_embed_skipped_no_shadow_total counter\n\
             kimmy_embed_skipped_no_shadow_total {embed_no_shadow}\n\
             # HELP kimmy_embed_removed_text_not_sent_total Embeddings the worker did not ask the provider for because the text was made from what a drop of the collection removed. The document gets a vector when what is stored of it is clean.\n\
             # TYPE kimmy_embed_removed_text_not_sent_total counter\n\
             kimmy_embed_removed_text_not_sent_total {embed_removed_text}\n\
             # HELP kimmy_vector_source_refusals_total Vector chunks this member refused, from a client or a peer, because they were made from what a drop of their collection removed.\n\
             # TYPE kimmy_vector_source_refusals_total counter\n\
             kimmy_vector_source_refusals_total {vector_source_refusals}\n\
             # HELP kimmy_vector_client_vectors_removed_total Documents whose client-written vectors this member removed because they were made from what a drop of the collection removed. Each has no vector until its client writes one again.\n\
             # TYPE kimmy_vector_client_vectors_removed_total counter\n\
             kimmy_vector_client_vectors_removed_total {vector_client_vectors_removed}\n\
             # HELP kimmy_vector_rows_aside Vector records this member holds aside: records from another member, of a document of merge policy field, that name a life of the document this member has not heard of, or that rank below the stored set and name a life it does not. Each is stored once its lives are heard of, refused and named, or collected. It can be non-zero at rest: where two lives of a document both stand, the lower set stays aside. It holds at most one set per list of lives of a document, and only until the winning set goes, a set naming both lives is stored, the lives end, or the collection goes.\n\
             # TYPE kimmy_vector_rows_aside gauge\n\
             kimmy_vector_rows_aside {vector_rows_aside}\n\
             # HELP kimmy_vector_aside_total Vector records this member held aside, and what became of them: held when one went aside, stored when its lives were heard of and the door stored it, refused when it was refused and named, collected when it was removed without being stored, by the retention pass (its collection gone, history, or its lives never heard of) or by a drop's purge.\n\
             # TYPE kimmy_vector_aside_total counter\n\
             {vector_aside_lines}\
             # HELP kimmy_vector_aside_unreadable_total Rows of the vector side, records held aside or the documents that name them, that did not decode and were skipped, counted each time a read skips one, since start. Expected 0: a non-zero value means a damaged side row was skipped. The record it held is neither stored nor collected by time; a drop of its collection removes it. Each skip is logged at WARN.\n\
             # TYPE kimmy_vector_aside_unreadable_total counter\n\
             kimmy_vector_aside_unreadable_total {vector_aside_unreadable}\n\
             # HELP kimmy_embed_failures_total Failed provider calls, including each retry, and calls whose endpoint lookup failed before any request was made. Climbing while embed_documents stays flat is a provider outage.\n\
             # TYPE kimmy_embed_failures_total counter\n\
             kimmy_embed_failures_total {embed_failures}\n\
             # HELP kimmy_embed_provider_errors_total Provider calls that failed before a response, by what failed: connect (DNS, TCP, TLS), timeout, reset (the far side closed an open connection), other.\n\
             # TYPE kimmy_embed_provider_errors_total counter\n\
             kimmy_embed_provider_errors_total{{kind=\"connect\"}} {t_connect}\n\
             kimmy_embed_provider_errors_total{{kind=\"timeout\"}} {t_timeout}\n\
             kimmy_embed_provider_errors_total{{kind=\"reset\"}} {t_reset}\n\
             kimmy_embed_provider_errors_total{{kind=\"other\"}} {t_other}\n\
             # HELP kimmy_embed_provider_requests_total Embedding provider calls answered, documents and search queries alike - compare with the provider's own request count.\n\
             # TYPE kimmy_embed_provider_requests_total counter\n\
             kimmy_embed_provider_requests_total {p_requests}\n\
             # HELP kimmy_embed_provider_tokens_total Input tokens the embedding provider reported billing for - the number a metered provider's invoice is made of. Zero for providers that report none.\n\
             # TYPE kimmy_embed_provider_tokens_total counter\n\
             kimmy_embed_provider_tokens_total {p_tokens}\n\
             # HELP kimmy_summary_provider_requests_total Completed outbound LLM chat-completion calls made by the summary worker.\n\
             # TYPE kimmy_summary_provider_requests_total counter\n\
             kimmy_summary_provider_requests_total {sum_requests}\n\
             # HELP kimmy_summary_provider_input_tokens_total Prompt/input tokens reported by the summary LLM provider.\n\
             # TYPE kimmy_summary_provider_input_tokens_total counter\n\
             kimmy_summary_provider_input_tokens_total {sum_input_tokens}\n\
             # HELP kimmy_summary_provider_output_tokens_total Completion/output tokens reported by the summary LLM provider.\n\
             # TYPE kimmy_summary_provider_output_tokens_total counter\n\
             kimmy_summary_provider_output_tokens_total {sum_output_tokens}\n\
             # HELP kimmy_summary_updates_total Summary documents committed to shadow collections, by compaction kind: incremental or full.\n\
             # TYPE kimmy_summary_updates_total counter\n\
             kimmy_summary_updates_total{{kind=\"incremental\"}} {sum_updates_inc}\n\
             kimmy_summary_updates_total{{kind=\"full\"}} {sum_updates_full}\n\
             # HELP kimmy_summary_deletes_total Summary documents deleted because their source group became empty.\n\
             # TYPE kimmy_summary_deletes_total counter\n\
             kimmy_summary_deletes_total {sum_deletes}\n\
             # HELP kimmy_summary_hierarchical_folds_total Invocations of bounded hierarchical tree folding when formatted inputs exceeded max_input_chars.\n\
             # TYPE kimmy_summary_hierarchical_folds_total counter\n\
             kimmy_summary_hierarchical_folds_total {sum_folds}\n\
             # HELP kimmy_summary_failures_total Summary compaction failures classified as retryable or permanent.\n\
             # TYPE kimmy_summary_failures_total counter\n\
             kimmy_summary_failures_total{{class=\"retryable\"}} {sum_fail_retryable}\n\
             kimmy_summary_failures_total{{class=\"permanent\"}} {sum_fail_permanent}\n\
             # HELP kimmy_summary_provider_errors_total Outbound summary provider calls that failed before a response, by transport error kind: connect, timeout, reset, other.\n\
             # TYPE kimmy_summary_provider_errors_total counter\n\
             kimmy_summary_provider_errors_total{{kind=\"connect\"}} {s_connect}\n\
             kimmy_summary_provider_errors_total{{kind=\"timeout\"}} {s_timeout}\n\
             kimmy_summary_provider_errors_total{{kind=\"reset\"}} {s_reset}\n\
             kimmy_summary_provider_errors_total{{kind=\"other\"}} {s_other}\n\
             # HELP kimmy_summary_skipped_not_owned_total Source oplog entries skipped by the summary worker because another member owns the collection.\n\
             # TYPE kimmy_summary_skipped_not_owned_total counter\n\
             kimmy_summary_skipped_not_owned_total {sum_not_owned}\n\
             # HELP kimmy_summary_skipped_ungrouped_total Source documents skipped because group_by was absent, null, or not a valid document id.\n\
             # TYPE kimmy_summary_skipped_ungrouped_total counter\n\
             kimmy_summary_skipped_ungrouped_total {sum_ungrouped}\n\
             # HELP kimmy_summary_rate_limited_total Summary compaction attempts delayed by a collection's max_calls_per_minute rate limit.\n\
             # TYPE kimmy_summary_rate_limited_total counter\n\
             kimmy_summary_rate_limited_total {sum_rate_limited}\n\
             # HELP kimmy_summary_deferred_partition_total Summary compaction batches deferred because this member lacks majority visibility under summary.require_majority.\n\
             # TYPE kimmy_summary_deferred_partition_total counter\n\
             kimmy_summary_deferred_partition_total {sum_deferred_partition}\n\
             # HELP kimmy_summary_majority_blocked Whether outbound summary LLM calls are currently paused by the majority-visibility spend guard (1 when blocked, 0 otherwise).\n\
             # TYPE kimmy_summary_majority_blocked gauge\n\
             kimmy_summary_majority_blocked {sum_majority_blocked}\n\
             # HELP kimmy_summary_stale_groups Groups currently marked stale by this node's summary worker after repeated retryable failures.\n\
             # TYPE kimmy_summary_stale_groups gauge\n\
             kimmy_summary_stale_groups {sum_stale_groups}\n",
            databases = readings.databases,
            collections = readings.collections,
            violations = readings.unique_violations,
            commits = readings.commits,
            fsyncs = readings.fsyncs,
            grouped = readings.commits_grouped,
            writer_wait = render_writer_wait(&readings.writer_wait),
            writer_hold = render_writer_hold(&readings.writer_hold),
            hold_decomposition = render_hold_decomposition(&readings.writer_hold_decomposition),
            writer_wait_timeouts = readings.writer_wait_timeouts,
            writer_hold_max = readings.writer_hold_max_us as f64 / 1e6,
            storage = readings.storage_bytes,
            oplog_entries = readings.oplog_entries,
            epoch_origins = readings.epoch_origins,
            epoch_origins_help = EPOCH_ORIGINS_HELP,
            repairs_kept = readings.store_repairs.kept,
            repairs_rolled_back = readings.store_repairs.rolled_back,
            oplog_verified_entries = readings.oplog_verified.rows,
            oplog_verified_bytes = readings.oplog_verified.logical_bytes,
            oplog_verified_secs = readings.oplog_verified.elapsed_ms as f64 / 1e3,
            storage_cache = storage_cache,
            index_cache = readings.vector_index_cache_bytes,
            index_cache_max = readings.vector_index_cache_max_bytes,
            page_cache_max = readings.storage_cache_max_bytes,
            graphs_stale = readings.vector_graphs_stale,
            builds_pending = readings.vector_graph_builds_pending,
            unreached_sample = readings.vector_graph_unreached_sample,
            resident = readings.process_resident_bytes,
            resident_peak = readings.process_resident_peak_bytes,
            p_requests = kimmy_vector::provider_totals().0,
            p_tokens = kimmy_vector::provider_totals().1,
            uptime = self.uptime_secs(),
            stall = self.take_runtime_stall_secs(),
            requests = self.get(&self.requests),
            ok = self.get(&self.responses_2xx),
            client = self.get(&self.responses_4xx),
            server = self.get(&self.responses_5xx),
            denied = self.get(&self.authz_denied),
            auth = self.get(&self.auth_failures),
            limited = self.get(&self.rate_limited),
            limited_principal = self.get(&self.rate_limited_principal),
            backups = self.get(&self.backups),
            wh_ok = self.get(&self.webhook_delivered),
            wh_fail = self.get(&self.webhook_failed),
            wh_events = self.get(&self.webhook_events),
            wh_dead_lettered = self.get(&self.webhook_dead_lettered),
            wh_dropped = self.get(&self.webhook_dropped),
            ttl_expired = self.get(&self.ttl_expired),
            ttl_skipped = self.get(&self.ttl_skipped),
            ttl_skipped_filter = self.get(&self.ttl_skipped_filter),
            index_unkeyed = readings.index_unkeyed,
            index_unkeyed_refusals = readings.index_unkeyed_refusals,
            wh_active = readings.webhook_active,
            wh_unreadable = readings.webhook_unreadable,
            wh_waiting = readings.webhook_waiting,
            wh_unreachable = readings.webhook_unreachable,
            wh_backlog = self.get(&self.webhook_backlog_secs),
            durable_cursor_lag = readings.durable_cursor_lag_ms as f64 / 1e3,
            cluster = readings.cluster_members,
            lag = self.replication_lag_ms_now() as f64 / 1e3,
            sync_failures = self.get(&self.sync_failures),
            sync_backing_off = self.get(&self.sync_peers_backing_off),
            sync_ddl_refused = self.get(&self.sync_ddl_refused),
            sync_ddl_declined = self.get(&self.sync_ddl_declined),
            sync_ddl_applied_pull = self.get(&self.sync_ddl_applied_pull),
            sync_ddl_applied_push = self.get(&self.sync_ddl_applied_push),
            sync_ddl_held_pull = self.get(&self.sync_ddl_held_pull),
            sync_ddl_held_push = self.get(&self.sync_ddl_held_push),
            ddl_confirm_pushes = self.get(&self.ddl_confirm_pushes),
            sync_ddl_relogged = readings.sync_ddl_relogged,
            sync_horizon_state_held = readings.sync_horizon_state_held,
            sync_unsendable = readings.sync_unsendable,
            sync_divergent = self.get(&self.sync_divergent_collections),
            sync_div_ran = self.get(&self.sync_divergence_checks),
            sync_div_skipped = self.get(&self.sync_divergence_skips),
            sync_div_compared = self.get(&self.sync_divergence_count_compared),
            sync_div_deferred = self.get(&self.sync_divergence_count_deferred),
            sync_digest_divergent = self.get(&self.sync_digest_divergent_collections),
            sync_digest_compared = self.get(&self.sync_digest_compared),
            sync_digest_unanswered = self.get(&self.sync_digest_unanswered),
            sync_digest_probed = self.get(&self.sync_digest_probed),
            sync_digest_deferred_lines = kimmy_storage::Defer::ALL
                .iter()
                .map(|reason| {
                    format!(
                        "kimmy_sync_divergence_digest_probes_total{{outcome=\"deferred\",reason=\"{}\"}} {}\n",
                        reason.label(),
                        self.get(&self.sync_digest_deferred[reason.index()])
                    )
                })
                .collect::<String>(),
            sync_digest_drift = self.get(&self.sync_digest_drift),
            sync_digest_repairs_lines = kimmy_cluster::DigestRepairOutcome::ALL
                .iter()
                .map(|outcome| {
                    format!(
                        "kimmy_sync_digest_repairs_total{{outcome=\"{}\"}} {}\n",
                        outcome.label(),
                        self.get(&self.sync_digest_repairs[outcome.index()])
                    )
                })
                .collect::<String>(),
            sync_digest_repair_judgements_lines = kimmy_cluster::Judgement::ALL
                .iter()
                .map(|result| {
                    format!(
                        "kimmy_sync_digest_repair_judgements_total{{result=\"{}\"}} {}\n",
                        result.label(),
                        self.get(&self.sync_digest_repair_judgements[result.index()])
                    )
                })
                .collect::<String>(),
            sync_digest_repair_rows_lines = kimmy_cluster::RowResult::ALL
                .iter()
                .map(|result| {
                    format!(
                        "kimmy_sync_digest_repair_rows_total{{result=\"{}\"}} {}\n",
                        result.label(),
                        self.get(&self.sync_digest_repair_rows[result.index()])
                    )
                })
                .collect::<String>(),
            sync_digest_repair_stopped = self.get(&self.sync_digest_repair_stopped_collections),
            sync_divergence_repair_enabled = self.get(&self.sync_divergence_repair_enabled),
            gc_tombstone_horizon = self.get(&self.gc_tombstone_horizon_seconds),
            sync_definition_repairs_lines = kimmy_cluster::DigestRepairOutcome::DEFINITION
                .iter()
                .map(|outcome| {
                    format!(
                        "kimmy_sync_definition_repairs_total{{outcome=\"{}\"}} {}\n",
                        outcome.label(),
                        self.get(&self.sync_definition_repairs[outcome.index()])
                    )
                })
                .collect::<String>(),
            sync_definition_repair_judgements_lines = kimmy_cluster::DefinitionJudgement::ALL
                .iter()
                .map(|result| {
                    format!(
                        "kimmy_sync_definition_repair_judgements_total{{result=\"{}\"}} {}\n",
                        result.label(),
                        self.get(&self.sync_definition_repair_judgements[result.index()])
                    )
                })
                .collect::<String>(),
            sync_definition_repair_indexes_lines = kimmy_storage::DEFINITION_RESULTS
                .iter()
                .enumerate()
                .map(|(slot, label)| {
                    format!(
                        "kimmy_sync_definition_repair_indexes_total{{result=\"{label}\"}} {}\n",
                        self.get(&self.sync_definition_repair_indexes[slot])
                    )
                })
                .collect::<String>(),
            sync_definition_divergent = self.get(&self.sync_definition_divergent_collections),
            sync_definition_compared = self.get(&self.sync_definition_compared),
            sync_definition_explained = self.get(&self.sync_definition_explained),
            sync_definition_unanswered = self.get(&self.sync_definition_unanswered),
            sync_definition_deferred_lines = kimmy_storage::DefinitionDefer::ALL
                .iter()
                .map(|reason| {
                    format!(
                        "kimmy_sync_divergence_definition_probes_total{{outcome=\"deferred\",reason=\"{}\"}} {}\n",
                        reason.label(),
                        self.get(&self.sync_definition_deferred[reason.index()])
                    )
                })
                .collect::<String>(),
            sync_div_age = self.sync_divergence_check_age_secs_at(now),
            sync_skipped_unknown = self.get(&self.sync_entries_skipped_unknown_collection),
            sync_skipped_beyond = self.get(&self.sync_entries_skipped_beyond_advertised),
            sync_skipped_purge = self.get(&self.sync_entries_skipped_purge_pending),
            sync_skipped_clock = self.get(&self.sync_entries_skipped_clock_refused),
            // One sample per origin the engine names; `origin="other"` alone, at zero, before anything
            // has been refused, so the series always exists and a rate over it is defined.
            sync_clock_refused_lines = if readings.clock_refusals.is_empty() {
                "kimmy_sync_clock_refused_total{origin=\"other\"} 0\n".to_string()
            } else {
                readings
                    .clock_refusals
                    .iter()
                    .map(|(origin, n)| {
                        format!("kimmy_sync_clock_refused_total{{origin=\"{origin}\"}} {n}\n")
                    })
                    .collect::<String>()
            },
            register_resolve_fallback = readings.register_resolve_fallbacks,
            snapshot_join_restart = readings.snapshot_join_restarts,
            snapshot_listed_stage_left = readings.snapshot_listed_stages_left,
            vector_source_refusals = readings.vector_source_refusals,
            vector_client_vectors_removed = readings.vector_client_vectors_removed,
            vector_rows_aside = readings.vector_rows_aside,
            vector_aside_lines = kimmy_storage::vector_aside::ASIDE_OUTCOMES
                .iter()
                .zip(readings.vector_aside.by_outcome())
                .map(|(outcome, n)| format!("kimmy_vector_aside_total{{outcome=\"{outcome}\"}} {n}\n"))
                .collect::<String>(),
            vector_aside_unreadable = readings.vector_aside_unreadable,
            register_hidden_creations = readings.register_hidden_creations,
            sync_reserved_names_refused = readings.sync_reserved_names_refused,
            register_life_burial_lines = kimmy_storage::LIFE_BURIAL_LABELS
                .iter()
                .map(|by| {
                    let n = readings
                        .register_life_burials
                        .iter()
                        .find(|(held, _)| held == by)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_register_life_burials_total{{by=\"{by}\"}} {n}\n")
                })
                .collect::<String>(),
            register_waiting_lines = if readings.register_waiting.is_empty() {
                "kimmy_register_waiting_for_stage{origin=\"other\"} 0\n".to_string()
            } else {
                readings
                    .register_waiting
                    .iter()
                    .map(|(origin, n)| {
                        format!("kimmy_register_waiting_for_stage{{origin=\"{origin}\"}} {n}\n")
                    })
                    .collect::<String>()
            },
            out_swaps = readings.out_swaps,
            out_vector_config_discarded = readings.out_vector_config_discarded,
            append_only_replicated_mutations = readings.append_only_replicated_mutations,
            out_unbound_stages = readings.out_unbound_stages,
            out_oldest_unbound_stage_age_seconds = readings.out_oldest_unbound_stage_age_seconds,
            out_unbound_stage_bytes = readings.out_unbound_stage_bytes,
            // Every kind and every cause always has its sample, from the fixed arrays and never from what has been seen
            out_loss_lines = kimmy_storage::OUT_LOSS_KINDS
                .iter()
                .map(|kind| {
                    let n = readings
                        .out_loss_records
                        .iter()
                        .find(|(label, _)| label == kind)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_out_loss_records_total{{kind=\"{kind}\"}} {n}\n")
                })
                .collect::<String>(),
            out_loss_dropped_lines = kimmy_storage::OUT_LOSS_DROP_REASONS
                .iter()
                .map(|reason| {
                    let n = readings
                        .out_loss_dropped
                        .iter()
                        .find(|(label, _)| label == reason)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_out_loss_records_dropped_total{{reason=\"{reason}\"}} {n}\n")
                })
                .collect::<String>(),
            snapshot_register_carry_bytes = readings.snapshot_register_carry_bytes,
            snapshot_pull_age_lines = readings
                .snapshot_pull_ages_ms
                .iter()
                .map(|(peer, ms)| {
                    let escaped =
                        peer.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
                    let age = *ms as f64 / 1000.0;
                    format!("kimmy_snapshot_pull_age_seconds{{peer=\"{escaped}\"}} {age}\n")
                })
                .collect::<String>(),
            snapshot_skip_lines = kimmy_storage::SNAPSHOT_SKIP_LABELS
                .iter()
                .map(|label| {
                    let n = readings
                        .snapshot_documents_skipped
                        .iter()
                        .find(|(held, _)| held == label)
                        .map_or(0, |(_, n)| *n);
                    format!(
                        "kimmy_snapshot_documents_skipped_total{{within_grant=\"{label}\"}} {n}\n"
                    )
                })
                .collect::<String>(),
            out_buried_lines = kimmy_storage::OUT_BURIAL_CAUSES
                .iter()
                .map(|cause| {
                    let n = readings
                        .out_buried
                        .iter()
                        .find(|(label, _)| label == cause)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_out_buried_total{{cause=\"{cause}\"}} {n}\n")
                })
                .collect::<String>(),
            register_compacted_lines = kimmy_storage::REGISTER_COMPACTED_TABLES
                .iter()
                .map(|table| {
                    let n = readings
                        .register_compacted
                        .iter()
                        .find(|(label, _)| label == table)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_register_compacted_total{{table=\"{table}\"}} {n}\n")
                })
                .collect::<String>(),
            out_target_changed_lines = kimmy_storage::OUT_TARGET_CHANGE_KINDS
                .iter()
                .map(|what| {
                    let n = readings
                        .out_target_changed
                        .iter()
                        .find(|(label, _)| label == what)
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_out_target_changed_total{{what=\"{what}\"}} {n}\n")
                })
                .collect::<String>(),
            // Every kind always has its sample, at zero before anything was reported, so a rate over it is defined.
            conflicts_resolved_lines = kimmy_core::merge_state::LossKind::ALL
                .iter()
                .map(|kind| {
                    let n = readings
                        .conflicts_resolved
                        .iter()
                        .find(|(label, _)| *label == kind.as_str())
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_conflicts_resolved_total{{kind=\"{}\"}} {n}\n", kind.as_str())
                })
                .collect::<String>(),
            // Every reason always has its sample, at zero before anything was dropped, so a rate over it is defined.
            loss_refused_lines = kimmy_storage::LossRefusal::ALL
                .iter()
                .map(|reason| {
                    let n = readings
                        .loss_records_refused
                        .iter()
                        .find(|(label, _)| *label == reason.label())
                        .map_or(0, |(_, n)| *n);
                    format!("kimmy_loss_records_refused_total{{reason=\"{}\"}} {n}\n", reason.label())
                })
                .collect::<String>(),
            sync_held_released = readings.held_marks_released,
            sync_held_marks = readings.held_marks,
            clock_hlc_lead_seconds = readings.clock_hlc_lead_seconds,
            own_stamps_refused_seconds = readings.own_stamps_refused_seconds,
            sync_repair_rounds = self.get(&self.sync_repair_rounds),
            sync_count_repair_hidden_refused = self.get(&self.sync_count_repair_hidden_refused),
            sync_register_holes = self.get(&self.sync_register_holes),
            sync_register_stops = self.get(&self.sync_register_stops),
            sync_register_answer_above_vector = self.get(&self.sync_register_answer_above_vector),
            register_findings = self.get(&self.register_findings),
            register_repair_failed = self.get(&self.register_repair_failed),
            register_peer_lacks = self.get(&self.register_peer_lacks),
            register_not_compared = self.get(&self.register_not_compared),
            register_state_compared = self.get(&self.register_state_compared),
            register_state_differs = self.get(&self.register_state_differs),
            register_state_skipped_busy = readings.register_state_skipped_busy,
            sync_reset_ticks = self.get(&self.sync_reset_ticks),
            cluster_push_notify_sent = self.get(&self.cluster_push_notify_sent),
            cluster_push_notify_coalesced = self.get(&self.cluster_push_notify_coalesced),
            cluster_push_notify_woke_pull = self.get(&self.cluster_push_notify_woke_pull),
            sync_pulled_entries = pulls.entries,
            sync_entry_wait_ahead = pulls.entry_wait_ahead,
            sync_ended_caught_up = pulls.contacts[kimmy_cluster::ContactEnd::CaughtUp.slot()],
            sync_ended_budget = pulls.contacts[kimmy_cluster::ContactEnd::Budget.slot()],
            sync_ended_ceiling = pulls.contacts[kimmy_cluster::ContactEnd::Ceiling.slot()],
            sync_ended_failed = pulls.contacts[kimmy_cluster::ContactEnd::Failed.slot()],
            frozen = kimmy_cluster::FROZEN_CONTACTS,
            frozen_secs = kimmy_cluster::FROZEN_AFTER.as_secs(),
            tls_ok = self.get(&self.tls_reloads_ok),
            tls_fail = self.get(&self.tls_reloads_failed),
            embed_docs = embed_docs,
            embed_chunks = embed_chunks,
            embed_deferred = embed_deferred,
            embed_not_owned = embed_not_owned,
            embed_no_shadow = embed_no_shadow,
            embed_failures = embed_failures,
            sum_requests = sum.provider_requests,
            sum_input_tokens = sum.provider_input_tokens,
            sum_output_tokens = sum.provider_output_tokens,
            sum_updates_inc = sum.updates_incremental,
            sum_updates_full = sum.updates_full,
            sum_deletes = sum.deletes,
            sum_folds = sum.hierarchical_folds,
            sum_fail_retryable = sum.failures_retryable,
            sum_fail_permanent = sum.failures_permanent,
            sum_not_owned = sum.skipped_not_owned,
            sum_ungrouped = sum.skipped_ungrouped,
            sum_rate_limited = sum.rate_limited,
            sum_deferred_partition = sum.deferred_partition,
            sum_majority_blocked = sum.majority_blocked,
            sum_stale_groups = sum.stale_groups,
            jwks_ok = self.get(&self.jwks_refresh_ok),
            jwks_fail = self.get(&self.jwks_refresh_failed),
        );
        self.render_latency(&mut out);
        self.render_backup_duration(&mut out);
        render_sync_pulls(&mut out, &pulls);
        render_sync_serve(&mut out, &readings.serve);
        render_violations(&mut out, &readings.violations);
        render_validation(&mut out, readings);
        render_aggregate_memory(&mut out, readings);
        render_request_memory(&mut out, readings);
        render_page_memory(&mut out, readings);
        render_commit_log(&mut out, &readings.commit_log);
        render_ownership(&mut out, &readings.ownership);
        out
    }

    /// The backup-duration histogram (ADR-170), in the latency histogram's
    /// shape. Its count is the backup counter, read once here so the two
    /// cannot disagree within a scrape.
    fn render_backup_duration(&self, out: &mut String) {
        use std::fmt::Write;

        out.push_str(
            "# HELP kimmy_backup_duration_seconds How long a backup took to produce: the walk of the whole store and its spill to disk, before any of it was sent. Follows the store's size and whether the file is in page cache.\n\
             # TYPE kimmy_backup_duration_seconds histogram\n",
        );
        let mut cumulative = 0u64;
        for (slot, upper) in BACKUP_BUCKETS_US.iter().enumerate() {
            cumulative += self.get(&self.backup_buckets[slot]);
            let le = *upper as f64 / 1e6;
            let _ =
                writeln!(out, "kimmy_backup_duration_seconds_bucket{{le=\"{le}\"}} {cumulative}");
        }
        let count = self.get(&self.backups);
        let sum = self.get(&self.backup_sum_us) as f64 / 1e6;
        let _ = writeln!(out, "kimmy_backup_duration_seconds_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "kimmy_backup_duration_seconds_sum {sum}");
        let _ = writeln!(out, "kimmy_backup_duration_seconds_count {count}");
    }

    /// The latency histogram, in Prometheus's cumulative-bucket form.
    ///
    /// Buckets are stored non-cumulative and summed here, and the `le` labels
    /// are the microsecond bounds converted to seconds — `f64` prints `0.0001`
    /// and `10` exactly for every bound in the table, so the labels stay
    /// stable strings rather than formatting artifacts.
    fn render_latency(&self, out: &mut String) {
        use std::fmt::Write;

        out.push_str(
            "# HELP kimmy_request_duration_seconds End-to-end request latency. Health and \
             metrics routes are excluded, so scrapes do not crowd the buckets the real \
             traffic lands in.\n\
             # TYPE kimmy_request_duration_seconds histogram\n",
        );
        let mut cumulative = 0u64;
        for (slot, upper) in LATENCY_BUCKETS_US.iter().enumerate() {
            cumulative += self.get(&self.latency_buckets[slot]);
            let le = *upper as f64 / 1e6;
            let _ =
                writeln!(out, "kimmy_request_duration_seconds_bucket{{le=\"{le}\"}} {cumulative}");
        }
        let count = self.get(&self.latency_count);
        let sum = self.get(&self.latency_sum_us) as f64 / 1e6;
        let _ = writeln!(out, "kimmy_request_duration_seconds_bucket{{le=\"+Inf\"}} {count}");
        let _ = writeln!(out, "kimmy_request_duration_seconds_sum {sum}");
        let _ = writeln!(out, "kimmy_request_duration_seconds_count {count}");
    }
}

/// The two sync-pull histograms (ADR-175), in Prometheus's cumulative-bucket
/// form. Every phase is rendered whether or not a pull has run, for the reason
/// every holder of the writer-hold histogram is: a dashboard split by phase
/// must not gain a series the first time a peer answers.
fn render_sync_pulls(out: &mut String, pulls: &kimmy_cluster::PullReport) {
    use std::fmt::Write;

    out.push_str(
        "# HELP kimmy_sync_pull_seconds Where a sync pull's time went, by phase, one observation per pull of a peer's oplog. serve: from asking the peer for a window to holding it - the peer walking its oplog and the wire. wait: applying the window, waiting for this node's single writer behind whatever else was writing. apply: applying the window less that wait - every entry's work, the commits and their appends to the commit log. The three add up to the pull, and each is a different fix. A snapshot page is not a pull and is not observed here.\n\
         # TYPE kimmy_sync_pull_seconds histogram\n",
    );
    for (phase, histogram) in
        [("serve", &pulls.serve), ("wait", &pulls.wait), ("apply", &pulls.apply)]
    {
        let mut cumulative = 0u64;
        for (slot, upper) in kimmy_cluster::PULL_BUCKETS_US.iter().enumerate() {
            cumulative += histogram.buckets[slot];
            let le = *upper as f64 / 1e6;
            let _ = writeln!(
                out,
                "kimmy_sync_pull_seconds_bucket{{phase=\"{phase}\",le=\"{le}\"}} {cumulative}"
            );
        }
        let count = histogram.count;
        let sum = histogram.sum_us as f64 / 1e6;
        let _ = writeln!(
            out,
            "kimmy_sync_pull_seconds_bucket{{phase=\"{phase}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(out, "kimmy_sync_pull_seconds_sum{{phase=\"{phase}\"}} {sum}");
        let _ = writeln!(out, "kimmy_sync_pull_seconds_count{{phase=\"{phase}\"}} {count}");
    }

    out.push_str(
        "# HELP kimmy_sync_entry_wait_seconds How long the oldest entry a sync pull carried that this node lacked had waited when the pull arrived: from its origin's timestamp to this node's clock. The time an entry spends before any pull takes it - waiting for the next tick, or behind a backlog - which kimmy_sync_pull_seconds does not see. Crosses member clocks, so skew shifts it; a wait that would be negative is counted in kimmy_sync_entry_wait_ahead_total instead.\n\
         # TYPE kimmy_sync_entry_wait_seconds histogram\n",
    );
    let wait = &pulls.entry_wait;
    let mut cumulative = 0u64;
    for (slot, upper) in kimmy_cluster::ENTRY_WAIT_BUCKETS_US.iter().enumerate() {
        cumulative += wait.buckets[slot];
        let le = *upper as f64 / 1e6;
        let _ = writeln!(out, "kimmy_sync_entry_wait_seconds_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let sum = wait.sum_us as f64 / 1e6;
    let _ = writeln!(out, "kimmy_sync_entry_wait_seconds_bucket{{le=\"+Inf\"}} {}", wait.count);
    let _ = writeln!(out, "kimmy_sync_entry_wait_seconds_sum {sum}");
    let _ = writeln!(out, "kimmy_sync_entry_wait_seconds_count {}", wait.count);
}

/// The commit log and its checkpoints (ADR-305, ADR-306).
fn render_commit_log(out: &mut String, log: &kimmy_storage::CommitLogReading) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_commit_log_uncovered_bytes Bytes of the commit log that no durable checkpoint covers yet: what a start after a crash would have to apply. It rises to a few MiB between checkpoints and falls with each. From three eighths of kimmy_commit_log_size_bytes on, writes are held back, and from three quarters on they wait for room.\n\
         # TYPE kimmy_commit_log_uncovered_bytes gauge\n\
         kimmy_commit_log_uncovered_bytes {}\n\
         # HELP kimmy_commit_log_size_bytes Size of the commit log's ring of files, kimmy.wal beside the database file, allocated at the first start and never larger.\n\
         # TYPE kimmy_commit_log_size_bytes gauge\n\
         kimmy_commit_log_size_bytes {}\n\
         # HELP kimmy_commit_log_applied_at_start Commits that only the commit log held when this process opened the store, and that it applied to the database file. 0 after a clean stop.\n\
         # TYPE kimmy_commit_log_applied_at_start gauge\n\
         kimmy_commit_log_applied_at_start {}\n\
         # HELP kimmy_commit_log_direct_writes 1 when appends go to the disk past the page cache, 0 when the filesystem refuses that and each append is written and then synced with fdatasync.\n\
         # TYPE kimmy_commit_log_direct_writes gauge\n\
         kimmy_commit_log_direct_writes {}\n",
        log.uncovered_bytes,
        log.size_bytes,
        log.applied_at_open,
        u64::from(log.direct),
    );
    render_log_timings(
        out,
        "kimmy_commit_log_append_seconds",
        "How long one append to the commit log took until the disk had it: the part of a commit that is the disk's. The count is the appends that succeeded; a commit made durable in the database file instead is not in it.",
        &kimmy_storage::LOG_APPEND_BUCKETS_US,
        &log.appends,
    );
    out.push_str(
        "# HELP kimmy_commit_log_wait_seconds_total Seconds writes took for the commit log or a checkpoint beyond their own append, by cause. crowded: a transaction let time pass before it took the writer, because the disk was behind with what was committed. memory: a write to the database file waited because the most that may be held in memory was held. no_room: commits made durable in the database file because the log was full or the disk had no room for all of the database file. barrier: an index drop or a large index build had the disk take what was committed so far, before it took the writer.\n\
         # TYPE kimmy_commit_log_wait_seconds_total counter\n",
    );
    for why in kimmy_storage::LogWait::ALL {
        let _ = writeln!(
            out,
            "kimmy_commit_log_wait_seconds_total{{cause=\"{}\"}} {}",
            why.label(),
            log.waited_us[why.slot()] as f64 / 1e6
        );
    }
    render_log_timings(
        out,
        "kimmy_checkpoint_seconds",
        "How long a checkpoint took, from its commit until the database file held it durably. No client waits for one. The count is the checkpoints made.",
        &kimmy_storage::CHECKPOINT_BUCKETS_US,
        &log.checkpoints,
    );
    let _ = write!(
        out,
        "# HELP kimmy_checkpoint_failures_total Checkpoints that failed. A storage error stops the process (exit 70), so anything but 0 is the last this process has to say.\n\
         # TYPE kimmy_checkpoint_failures_total counter\n\
         kimmy_checkpoint_failures_total {}\n\
         # HELP kimmy_checkpoint_held_bytes Bytes of the database file held in memory until a checkpoint is durable, 256 MiB at most, and less on a member with less than 2 GiB of memory. Part of the process's memory, outside storage.cache_bytes.\n\
         # TYPE kimmy_checkpoint_held_bytes gauge\n\
         kimmy_checkpoint_held_bytes {}\n\
         # HELP kimmy_storage_blocks_missing 1 while the disk had no room to allocate all of the database file: every commit is then made durable in that file, which is slower, and a write fails when the disk is full. Free space on the volume. 0 otherwise, also on a filesystem that cannot allocate ahead.\n\
         # TYPE kimmy_storage_blocks_missing gauge\n\
         kimmy_storage_blocks_missing {}\n",
        log.checkpoint_failures,
        log.held_bytes,
        u64::from(log.blocks_missing),
    );
}

/// One histogram, in Prometheus's cumulative-bucket form.
fn render_log_timings(
    out: &mut String,
    series: &str,
    help: &str,
    bounds: &[u64],
    timings: &kimmy_storage::LogTimings,
) {
    use std::fmt::Write;

    let _ = writeln!(out, "# HELP {series} {help}\n# TYPE {series} histogram");
    let mut cumulative = 0u64;
    for (upper, bucket) in bounds.iter().zip(timings.buckets) {
        cumulative += bucket;
        let le = *upper as f64 / 1e6;
        let _ = writeln!(out, "{series}_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let _ = writeln!(out, "{series}_bucket{{le=\"+Inf\"}} {}", timings.count);
    let _ = writeln!(out, "{series}_sum {}", timings.sum_us as f64 / 1e6);
    let _ = writeln!(out, "{series}_count {}", timings.count);
}

/// The writer-wait histogram, in Prometheus's cumulative-bucket form
/// (ADR-151); the same shape as `render_latency`, from the engine's buckets.
fn render_writer_wait(wait: &kimmy_storage::WriterWaitSnapshot) -> String {
    use std::fmt::Write;

    let mut out = String::from(
        "# HELP kimmy_write_lock_wait_seconds How long a write transaction waited for the storage writer before it could begin. The part of a write's latency that is not its own work: a bulk, a repair or a retention pass holding the writer shows here on every other write, and so does the time it waited for the disk before it asked for the writer (kimmy_commit_log_wait_seconds_total).\n\
         # TYPE kimmy_write_lock_wait_seconds histogram\n",
    );
    let mut cumulative = 0u64;
    for (slot, upper) in kimmy_storage::WRITER_WAIT_BUCKETS_US.iter().enumerate() {
        cumulative += wait.buckets[slot];
        let le = *upper as f64 / 1e6;
        let _ = writeln!(out, "kimmy_write_lock_wait_seconds_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let sum = wait.sum_us as f64 / 1e6;
    let _ = writeln!(out, "kimmy_write_lock_wait_seconds_bucket{{le=\"+Inf\"}} {}", wait.count);
    let _ = writeln!(out, "kimmy_write_lock_wait_seconds_sum {sum}");
    let _ = writeln!(out, "kimmy_write_lock_wait_seconds_count {}", wait.count);
    out
}

/// The writer-hold histogram, one row per holder (ADR-159).
///
/// The same cumulative-bucket shape as `render_writer_wait`, carrying the
/// `holder` label. Every holder is rendered whether or not it has held the
/// writer yet, for the reason the whole page renders counters at zero: a
/// dashboard split by holder must not gain a series the first time a
/// retention pass removes something.
fn render_writer_hold(hold: &kimmy_storage::WriterHoldSnapshot) -> String {
    use std::fmt::Write;

    let mut out = String::from(
        "# HELP kimmy_write_lock_held_seconds How long a transaction held the storage writer, by what held it. Every other write on the node waited behind the hold, so this is the cause kimmy_write_lock_wait_seconds is the effect of.\n\
         # TYPE kimmy_write_lock_held_seconds histogram\n",
    );
    for holder in kimmy_storage::WriterHolder::ALL {
        let row = holder.slot();
        let label = holder.label();
        let mut cumulative = 0u64;
        for (slot, upper) in kimmy_storage::WRITER_HOLD_BUCKETS_US.iter().enumerate() {
            cumulative += hold.buckets[row][slot];
            let le = *upper as f64 / 1e6;
            let _ = writeln!(
                out,
                "kimmy_write_lock_held_seconds_bucket{{holder=\"{label}\",le=\"{le}\"}} {cumulative}"
            );
        }
        let count = hold.count[row];
        let sum = hold.sum_us[row] as f64 / 1e6;
        let _ = writeln!(
            out,
            "kimmy_write_lock_held_seconds_bucket{{holder=\"{label}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(out, "kimmy_write_lock_held_seconds_sum{{holder=\"{label}\"}} {sum}");
        let _ = writeln!(out, "kimmy_write_lock_held_seconds_count{{holder=\"{label}\"}} {count}");
    }
    out
}

/// What the writer's holds were made of, per holder (ADR-176): five
/// components of what the holding thread was doing, three phases of the
/// transaction, the bytes it read and wrote, the bound on the component
/// split's error, and the holds whose measured parts came to more than the
/// hold. Every holder is rendered whether or not it has held the writer, as
/// the hold histogram's are.
fn render_hold_decomposition(d: &kimmy_storage::HoldDecomposition) -> String {
    use kimmy_storage::{HoldComponent, HoldPhase, WriterHolder};
    use std::fmt::Write;

    let seconds = |ns: u64| ns as f64 / 1e9;
    let mut out = String::from(
        "# HELP kimmy_write_lock_held_component_seconds_total Seconds holds of the storage writer spent, by holder and by what the holding thread was doing. read, write, sync: inside the database file's page reads and page writes, and inside what makes a commit durable: its append to the commit log, or a sync of the database file. cpu: on the CPU outside those - B-tree work over cached pages, encoding, index keys, bookkeeping. off_cpu: the rest - off the CPU outside any file call, which is scheduler delay or a wait on a lock inside the storage engine. The five add up to kimmy_write_lock_held_seconds_sum. off_cpu is a residual, so anything the other four fail to capture lands there too; read it beside kimmy_write_lock_held_write_estimated_seconds_total. cpu and off_cpu leave out holds counted in kimmy_write_lock_held_cpu_unmeasured_total.\n\
         # TYPE kimmy_write_lock_held_component_seconds_total counter\n",
    );
    for holder in WriterHolder::ALL {
        for component in HoldComponent::ALL {
            let _ = writeln!(
                out,
                "kimmy_write_lock_held_component_seconds_total{{holder=\"{}\",component=\"{}\"}} {}",
                holder.label(),
                component.label(),
                seconds(d.component_ns[holder.slot()][component.slot()])
            );
        }
    }
    out.push_str(
        "# HELP kimmy_write_lock_held_phase_seconds_total Seconds holds of the storage writer spent, by holder and by where in the transaction. work: from taking the writer to asking to commit, the whole hold of one that aborted. counts: writing the collections' live document counts, once per transaction. commit: the append to the commit log and the storage engine's commit, to letting go. The three add up to kimmy_write_lock_held_seconds_sum.\n\
         # TYPE kimmy_write_lock_held_phase_seconds_total counter\n",
    );
    for holder in WriterHolder::ALL {
        for phase in HoldPhase::ALL {
            let _ = writeln!(
                out,
                "kimmy_write_lock_held_phase_seconds_total{{holder=\"{}\",phase=\"{}\"}} {}",
                holder.label(),
                phase.label(),
                seconds(d.phase_ns[holder.slot()][phase.slot()])
            );
        }
    }
    out.push_str(
        "# HELP kimmy_write_lock_held_io_bytes_total Bytes holds of the storage writer read from and wrote to the database file, by holder; what is appended to the commit log is not in it. Beside the read and write components: more bytes is more pages, and the same bytes in more seconds is slower pages.\n\
         # TYPE kimmy_write_lock_held_io_bytes_total counter\n",
    );
    for holder in WriterHolder::ALL {
        for (io, bytes) in [("read", d.read_bytes), ("write", d.write_bytes)] {
            let _ = writeln!(
                out,
                "kimmy_write_lock_held_io_bytes_total{{holder=\"{}\",io=\"{io}\"}} {}",
                holder.label(),
                bytes[holder.slot()]
            );
        }
    }
    out.push_str(
        "# HELP kimmy_write_lock_held_write_estimated_seconds_total Seconds of page writes, inside holds of the storage writer, whose CPU time was estimated from a sample rather than read. The most by which cpu and off_cpu in kimmy_write_lock_held_component_seconds_total can be misattributed between each other, in either direction; 0 for a hold of 32 page writes or fewer, which is measured exactly.\n\
         # TYPE kimmy_write_lock_held_write_estimated_seconds_total counter\n",
    );
    for holder in WriterHolder::ALL {
        let _ = writeln!(
            out,
            "kimmy_write_lock_held_write_estimated_seconds_total{{holder=\"{}\"}} {}",
            holder.label(),
            seconds(d.write_estimated_ns[holder.slot()])
        );
    }
    out.push_str(
        "# HELP kimmy_write_lock_held_overcounted_total Holds of the storage writer whose measured components came to more than the hold, past the clocks' tolerance: something was counted twice. Should read 0; it cannot see a component that was missed, which lands in off_cpu instead.\n\
         # TYPE kimmy_write_lock_held_overcounted_total counter\n",
    );
    for holder in WriterHolder::ALL {
        let _ = writeln!(
            out,
            "kimmy_write_lock_held_overcounted_total{{holder=\"{}\"}} {}",
            holder.label(),
            d.overcounted[holder.slot()]
        );
    }
    let _ = write!(
        out,
        "# HELP kimmy_write_lock_held_cpu_unmeasured_total Holds of the storage writer, of any holder, whose thread CPU time could not be read, so they are not in the cpu and off_cpu components. Rises on every hold on a platform without a per-thread CPU clock; 0 on Linux and macOS.\n\
         # TYPE kimmy_write_lock_held_cpu_unmeasured_total counter\n\
         kimmy_write_lock_held_cpu_unmeasured_total {}\n",
        d.cpu_unmeasured
    );
    out
}

/// The unique-violations table (ADR-200): whether `/violations` reads it, what
/// the background pass that completes it has read, and which way each call was
/// answered.
fn render_violations(out: &mut String, violations: &kimmy_storage::ViolationsSnapshot) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_violations_table_ready 1 when the unique-violations table is complete through the oplog's tail and /violations reads it; 0 while it is being completed after an open that found it behind (an older build wrote in between, or it is new), when /violations walks the oplog instead.\n\
         # TYPE kimmy_violations_table_ready gauge\n\
         kimmy_violations_table_ready {}\n\
         # HELP kimmy_violations_backfill_rows_total Oplog rows the background pass that completes the unique-violations table has read, since start.\n\
         # TYPE kimmy_violations_backfill_rows_total counter\n\
         kimmy_violations_backfill_rows_total {}\n\
         # HELP kimmy_violations_walk_path_total /violations calls, by how they were answered: table, from the unique-violations table; oplog, by walking the retained oplog, which is what a call takes until the table is ready.\n\
         # TYPE kimmy_violations_walk_path_total counter\n\
         kimmy_violations_walk_path_total{{path=\"table\"}} {}\n\
         kimmy_violations_walk_path_total{{path=\"oplog\"}} {}\n",
        u8::from(violations.ready),
        violations.backfilled_rows,
        violations.calls_from_table,
        violations.calls_from_oplog,
    );
}

/// The collection validator's counters (ADR-257): writes accepted under `warn` that
/// failed the schema, writes refused under `error`, and stored validators this build
/// could not parse. Totals for the member, with no collection named: `/metrics` is
/// served without a credential.
fn render_validation(out: &mut String, readings: &StorageReadings) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_validation_warnings_total Writes accepted although they fail their collection's validator, because its validationAction is warn. Counted on the member that accepted the write, since start; each is also logged at warning with the collection and the reason, at most one line a second per collection.\n\
         # TYPE kimmy_validation_warnings_total counter\n\
         kimmy_validation_warnings_total {}\n\
         # HELP kimmy_validation_refusals_total Writes refused because they fail their collection's validator and its validationAction is error (validation_failed). Counted on the member that refused the write, since start.\n\
         # TYPE kimmy_validation_refusals_total counter\n\
         kimmy_validation_refusals_total {}\n\
         # HELP kimmy_validator_unparseable_total Stored validators this build could not parse, each counted when first read. The collection is not validated until its validator is replaced or removed, and the cause is logged at error: a build that changed the $jsonSchema dialect under a stored validator.\n\
         # TYPE kimmy_validator_unparseable_total counter\n\
         kimmy_validator_unparseable_total {}\n",
        readings.validation_warnings, readings.validation_refusals, readings.validators_unparseable,
    );
}

/// What aggregations hold (ADR-269): the requests refused for passing their own memory
/// limit and for finding the node's pool held by others, and the pool's bytes reserved now.
/// Totals for the member, with nothing named.
fn render_aggregate_memory(out: &mut String, readings: &StorageReadings) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_aggregate_memory_limit_refusals_total Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 413 because what they held passed aggregate.memory_limit_bytes. The message names what held the memory. Counted on the member that refused, since start.\n\
         # TYPE kimmy_aggregate_memory_limit_refusals_total counter\n\
         kimmy_aggregate_memory_limit_refusals_total {}\n\
         # HELP kimmy_aggregate_memory_pool_refusals_total Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 503 because the node's pool of aggregation memory (aggregate.memory_pool_bytes) was held by other requests. Counted on the member that refused, since start.\n\
         # TYPE kimmy_aggregate_memory_pool_refusals_total counter\n\
         kimmy_aggregate_memory_pool_refusals_total {}\n\
         # HELP kimmy_aggregate_memory_pool_used_bytes The BSON bytes of the pool of aggregation memory reserved by running aggregations and by what finds, writes and filtered vector searches hold now: the keys of an index range, the documents a write matches, the ids a filter admits.\n\
         # TYPE kimmy_aggregate_memory_pool_used_bytes gauge\n\
         kimmy_aggregate_memory_pool_used_bytes {}\n",
        readings.aggregate_limit_refusals,
        readings.aggregate_pool_refusals,
        readings.aggregate_pool_used_bytes,
    );
}

/// What the bodies of requests hold (ADR-319), and the requests refused because others held it.
fn render_request_memory(out: &mut String, readings: &StorageReadings) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_request_body_memory_refusals_total Requests refused with 503 because the bodies of other requests had the memory that parsing and answering theirs, or the update of a very large document, takes. Counted on the member that refused, since start.\n\
         # TYPE kimmy_request_body_memory_refusals_total counter\n\
         kimmy_request_body_memory_refusals_total {}\n\
         # HELP kimmy_request_body_memory_held_bytes The memory held for the bodies of the requests that are parsed or answered now, as worked out from what is in them, and for updates of very large documents: at most the figure in the startup log. A small body holds nothing.\n\
         # TYPE kimmy_request_body_memory_held_bytes gauge\n\
         kimmy_request_body_memory_held_bytes {}\n",
        readings.request_body_refusals, readings.request_body_held_bytes,
    );
}

/// What the pages of documents hold (ADR-322), the requests refused because others held it, and the
/// pages that lost it.
fn render_page_memory(out: &mut String, readings: &StorageReadings) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_page_memory_refusals_total Finds of a large page and updates of a very large document refused with 503 because other pages and such updates had the memory. Counted on the member that refused, since start.\n\
         # TYPE kimmy_page_memory_refusals_total counter\n\
         kimmy_page_memory_refusals_total {}\n\
         # HELP kimmy_page_memory_held_bytes The memory held for the pages of documents that are written or sent now, and for the updates of very large documents: at most the figure in the startup log. A page of 1 MiB or less holds nothing.\n\
         # TYPE kimmy_page_memory_held_bytes gauge\n\
         kimmy_page_memory_held_bytes {}\n\
         # HELP kimmy_page_memory_taken_back_total Pages of documents that were ended before their end because their clients had not read for 30 s and another request needed the memory, since start.\n\
         # TYPE kimmy_page_memory_taken_back_total counter\n\
         kimmy_page_memory_taken_back_total {}\n",
        readings.page_memory_refusals,
        readings.page_memory_held_bytes,
        readings.page_memory_taken_back,
    );
}

/// The reasons of `kimmy_spent_lives_waits_for`, in the order of [`OwnershipReading::spent_lives_waits`].
fn spent_lives_reasons() -> impl Iterator<Item = &'static str> {
    kimmy_cluster::WaitsFor::ALL.into_iter().map(kimmy_cluster::WaitsFor::label).chain(["unnamed"])
}

/// Ownership as this member sees it (ADR-201): its peers by what they last said,
/// and the peers a yielding class is waiting on.
fn render_ownership(out: &mut String, ownership: &OwnershipReading) {
    use std::fmt::Write;

    let _ = writeln!(
        out,
        "# HELP kimmy_ownership_peers Live peers by how this member sees them: eligible to own work by the block they last sent (within its lease); ineligible_catching_up (the catching-up marker is set, which no class overrides); ineligible_yielding (at least one class given up); unknown (no block held from the peer's current process: an older version, one not yet heard, or one this member dropped on SWIM down or its own rejoin; an unknown peer is no longer a candidate for webhooks or embeddings); stale (a block past its lease with no fresh one, which keeps saying what it last said). Each member reports its own view, and views differ while blocks converge.\n\
         # TYPE kimmy_ownership_peers gauge"
    );
    for state in kimmy_cluster::PeerState::ALL {
        let _ = writeln!(
            out,
            "kimmy_ownership_peers{{state=\"{}\"}} {}",
            state.label(),
            ownership.peers[state.slot()]
        );
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_unconfirmed_peers Live peers that have not confirmed this member's yield of the class: those that do not echo the block back and those whose echo is below the generation that set the bit. A member that yields a class keeps owning it until every live peer has echoed the block that says so and the live set has held still for a lease; a peer that never does keeps it owning, and is named in a WARN. Always 0 while no class yields.\n\
         # TYPE kimmy_yield_unconfirmed_peers gauge"
    );
    for class in kimmy_cluster::OwnerClass::ALL {
        let _ = writeln!(
            out,
            "kimmy_yield_unconfirmed_peers{{class=\"{}\"}} {}",
            class.label(),
            ownership.unconfirmed[class as usize]
        );
    }
    render_yield(out, &ownership.evaluator);
    let _ = writeln!(
        out,
        "# HELP kimmy_ownership_facts_undecodable_total Blocks a peer sent about itself that did not decode and were treated as none. A peer whose blocks never decode looks exactly like an older version that sends none, so this and the WARN naming the peer are how they are told apart. Should stay 0.\n\
         # TYPE kimmy_ownership_facts_undecodable_total counter\n\
         kimmy_ownership_facts_undecodable_total {}",
        ownership.undecodable
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_catching_up Whether this member knows it is behind (ADR-202), its restore guard holds it or it is halted, one-hot over the reason, so exactly one series is 1: none; seeded_empty (it created its store in a cluster it has seeds for); restored (it was restored from a backup, or a peer holds writes it made and it no longer does); snapshot (a peer's oplog no longer covers it, and a whole-database snapshot is under way); unknown (the marker is set and either no peer that could say has been reached for cluster.catch_up_wait_secs, or a member the cluster lists live has not answered the replay of this member's own origin past that wait; it serves, with owner work still off); restore_guard (its mistaken-restore guard holds it, a restore not yet let in, whether or not it is marked: ADR-274); halted (this host is halted, ADR-274: it serves only its probes and this page until it is recovered), which covers every other. While any reason but none holds, no expiry, embedding or webhook work runs here, and requests are refused except when unknown.\n\
         # TYPE kimmy_catching_up gauge"
    );
    for (slot, reason) in kimmy_cluster::catchup::STATES.into_iter().enumerate() {
        let _ = writeln!(
            out,
            "kimmy_catching_up{{reason=\"{reason}\"}} {}",
            u8::from(ownership.catching_up == slot)
        );
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_spent_lives_waits_for Nodes this member waits for before it drops the spent lives of merge states (ADR-321), by reason: older_build (a member of a build before 0.76.0), knows_older_build (a member that said last that it knows one), not_heard (a member that has not said yet what it can or holds), never_met (a node that wrote within the join retention and that this process does not know), unnamed (1 while there may be one that it cannot name: fewer members were met than cluster.expected_members or the seeds say, a seed was not resolved, the store could not say who wrote to it, membership is off, or a restore is held by its guard). All 0 once it drops them, and on a node without a cluster. GET /v1/topology names the nodes.\n\
         # TYPE kimmy_spent_lives_waits_for gauge"
    );
    for (reason, n) in spent_lives_reasons().zip(ownership.spent_lives_waits) {
        let _ = writeln!(out, "kimmy_spent_lives_waits_for{{reason=\"{reason}\"}} {n}");
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_ttl_collections Collections this member holds a TTL index on, by how their expiry stands from this member's view: owned (this member expires it), owed_elsewhere (another member does), unowned_no_holder (no member is known to hold the index and be able to expire it: an operator or index-definition problem), unowned_catching_up (every member known to hold it is catching up: a transient, and the expiry waits). Each member reports its own view, so aggregate with max across members.\n\
         # TYPE kimmy_ttl_collections gauge"
    );
    for state in crate::ownership::TtlState::ALL {
        let _ = writeln!(
            out,
            "kimmy_ttl_collections{{state=\"{}\"}} {}",
            state.label(),
            ownership.ttl_collections[state.slot()]
        );
    }
}

/// What serving peers' windows has cost this node (ADR-176).
fn render_sync_serve(out: &mut String, serve: &kimmy_storage::ServeSnapshot) {
    use std::fmt::Write;

    let _ = write!(
        out,
        "# HELP kimmy_sync_served_windows_total Windows of this node's oplog walked for peers that pulled from it, including one too large for a frame that the peer is asked to take in fewer entries.\n\
         # TYPE kimmy_sync_served_windows_total counter\n\
         kimmy_sync_served_windows_total {}\n\
         # HELP kimmy_sync_served_entries_total Entries the windows this node served to peers carried.\n\
         # TYPE kimmy_sync_served_entries_total counter\n\
         kimmy_sync_served_entries_total {}\n\
         # HELP kimmy_sync_serve_passed_entries_total Entries the walks behind served windows examined and did not serve, mostly because the pulling peer already held them. A walk costs what it examines: this plus kimmy_sync_served_entries_total.\n\
         # TYPE kimmy_sync_serve_passed_entries_total counter\n\
         kimmy_sync_serve_passed_entries_total {}\n\
         # HELP kimmy_sync_serve_walk_read_seconds_total Seconds the walks behind served windows spent reading pages of the storage file its cache did not hold: the serving load on this node's disk.\n\
         # TYPE kimmy_sync_serve_walk_read_seconds_total counter\n\
         kimmy_sync_serve_walk_read_seconds_total {}\n\
         # HELP kimmy_sync_serve_walk_read_bytes_total Bytes the walks behind served windows read from the storage file.\n\
         # TYPE kimmy_sync_serve_walk_read_bytes_total counter\n\
         kimmy_sync_serve_walk_read_bytes_total {}\n\
         # HELP kimmy_sync_serve_walk_seconds How long this node took to walk its oplog for one window served to a peer, the wire not included.\n\
         # TYPE kimmy_sync_serve_walk_seconds histogram\n",
        serve.windows,
        serve.entries,
        serve.passed,
        serve.read_ns as f64 / 1e9,
        serve.read_bytes,
    );
    let mut cumulative = 0u64;
    for (slot, upper) in kimmy_storage::SERVE_WALK_BUCKETS_US.iter().enumerate() {
        cumulative += serve.walk_buckets[slot];
        let le = *upper as f64 / 1e6;
        let _ = writeln!(out, "kimmy_sync_serve_walk_seconds_bucket{{le=\"{le}\"}} {cumulative}");
    }
    let _ = writeln!(out, "kimmy_sync_serve_walk_seconds_bucket{{le=\"+Inf\"}} {}", serve.windows);
    let _ = writeln!(out, "kimmy_sync_serve_walk_seconds_sum {}", serve.walk_sum_us as f64 / 1e6);
    let _ = writeln!(out, "kimmy_sync_serve_walk_seconds_count {}", serve.windows);
    let _ = writeln!(
        out,
        "# HELP kimmy_sync_serve_walk_path_total Windows this node served, by the kind of request that asked (serve: a peer's pull; push: the push a schema change's confirmation makes) and the path that read them. keys: from the keys of the arrival index, reading a body only for an entry served or withheld, which is what a request that names what the peer holds takes. linear: the whole oplog, which a request that names nothing held always takes. fallback_length, fallback_missing_body and fallback_error: the key walk found the oplog and its arrival index disagreeing (a different number of rows; a key with no body; or an index or body that could not be read), and the linear walk answered instead. A nonzero fallback is a bug or damage and is logged.\n\
         # TYPE kimmy_sync_serve_walk_path_total counter"
    );
    for walk in kimmy_storage::ServeWalk::ALL {
        for path in kimmy_storage::WalkPath::ALL {
            let _ = writeln!(
                out,
                "kimmy_sync_serve_walk_path_total{{path=\"{}\",walk=\"{}\"}} {}",
                path.label(),
                walk.label(),
                serve.paths[walk.slot()][path.slot()]
            );
        }
    }
}

/// The yield evaluator's series (ADR-213), every one always rendered.
fn render_yield(out: &mut String, y: &YieldReading) {
    use std::fmt::Write;
    let classes = kimmy_cluster::OwnerClass::ALL;
    let _ = writeln!(
        out,
        "# HELP kimmy_owner_class_state How this member's own class of owned work stands, one-hot over ok (owns work in the class and does it), idle (owns none, nothing wrong), suspect (bad evidence now, not yet enough to yield: out of target eligibility at once) and stalled (enough bad evidence to yield it, by its cause: local for an overdue class or failing cycles, runtime for the runtime's stalls, probation for a start after an unclean end). Only the stalled series carries a cause label. The state last decided, not read at the scrape: kimmy_task_progress_age_seconds{{task=\"yield_evaluator\"}} says how old that is.\n\
         # TYPE kimmy_owner_class_state gauge"
    );
    for (i, class) in classes.into_iter().enumerate() {
        for (slot, state) in YIELD_STATES.iter().enumerate().take(3) {
            let _ = writeln!(
                out,
                "kimmy_owner_class_state{{class=\"{}\",state=\"{state}\"}} {}",
                class.label(),
                u8::from(y.state[i] == slot)
            );
        }
        for (cause_slot, cause) in YIELD_CAUSES.iter().enumerate() {
            let _ = writeln!(
                out,
                "kimmy_owner_class_state{{class=\"{}\",state=\"stalled\",cause=\"{cause}\"}} {}",
                class.label(),
                u8::from(y.state[i] == 3 && y.cause[i] == cause_slot + 1)
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_owner_class_owned Items of the class this member owned at its last owner check: owned subscriptions, owned embedding collections, TTL collections it expires. 0 while the class is yielded or gated, and the last value it had while its task is stuck (a stalled class does not update it). Read it beside the state: a negative test that nothing owned work proves nothing. For embeddings the count is set by the worker's loop, so while a provider call is held it lags until the call ends; the class is judged by its heartbeat meanwhile.\n\
         # TYPE kimmy_owner_class_owned gauge"
    );
    for (i, class) in classes.into_iter().enumerate() {
        let _ =
            writeln!(out, "kimmy_owner_class_owned{{class=\"{}\"}} {}", class.label(), y.owned[i]);
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yielding Whether this member advertises that it yields the class (0 or 1): the bit its peers read. Advertised, not effective: this member keeps owning the class until every live peer has echoed the block that says so, which kimmy_yield_unconfirmed_peers counts.\n\
         # TYPE kimmy_yielding gauge"
    );
    for (i, class) in classes.into_iter().enumerate() {
        let _ = writeln!(
            out,
            "kimmy_yielding{{class=\"{}\"}} {}",
            class.label(),
            u8::from(y.yielding[i])
        );
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_transitions_total Times this member changed what it yields: yield (set the bit), reclaim (took the class back after good ticks) and withdraw (took it back while still stalled, for the shared-fault latch or the tie-break). A fault that follows the data costs one yield and one withdraw, then today's behaviour.\n\
         # TYPE kimmy_yield_transitions_total counter"
    );
    for (i, class) in classes.into_iter().enumerate() {
        for direction in kimmy_cluster::yielding::Direction::ALL {
            let _ = writeln!(
                out,
                "kimmy_yield_transitions_total{{class=\"{}\",direction=\"{}\"}} {}",
                class.label(),
                direction.label(),
                y.transitions[i][direction as usize]
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_suppressed Why a stalled class is not yielding (0 or 1 per reason): switched_off (KIMMY_OWNERSHIP_YIELD=off), shared_fault (two members are stalled locally in the class: the latch), no_target (no fresh, responsive peer is ok or idle in it) and cap (the class's yielders are at the cap). At most one is 1, the first that applies in that order.\n\
         # TYPE kimmy_yield_suppressed gauge"
    );
    for (i, class) in classes.into_iter().enumerate() {
        for reason in kimmy_cluster::yielding::Suppression::ALL {
            let _ = writeln!(
                out,
                "kimmy_yield_suppressed{{class=\"{}\",reason=\"{}\"}} {}",
                class.label(),
                reason.label(),
                u8::from(y.suppressed[i][reason.slot()])
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_observations_total What each evaluator tick counted a class as: good (owned work and made progress), bad (overdue, a failing cycle, or the runtime stalled), idle (owns nothing and nothing is wrong), neutral (gated, switched off, stopping, or nothing to say) and void (the tick judged nothing because a pause of the whole process delayed it). A rise in good, idle or neutral beside a rise in ticks is what says a quiet cluster was really watched.\n\
         # TYPE kimmy_yield_observations_total counter"
    );
    for (i, class) in classes.into_iter().enumerate() {
        for verdict in kimmy_cluster::yielding::Verdict::ALL {
            let _ = writeln!(
                out,
                "kimmy_yield_observations_total{{class=\"{}\",verdict=\"{}\"}} {}",
                class.label(),
                verdict.label(),
                y.observations[i][verdict.slot()]
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_evaluator_ticks_total Ticks the yield evaluator has made, one every five seconds. Never rises while it is frozen for a stop, and stops rising if the evaluator thread is wedged, which kimmy_task_progress_age_seconds{{task=\"yield_evaluator\"}} shows and which makes this member advertise every class as unknown.\n\
         # TYPE kimmy_yield_evaluator_ticks_total counter\n\
         kimmy_yield_evaluator_ticks_total {}",
        y.ticks
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_faults_total Faults counted against a class by its own heartbeat, by kind: local (the storage engine, the registry, a list: this member's health, and the only kind that counts towards yielding), remote (a failed delivery or provider call: an endpoint's, never this member's) and config (a policy refusal, a missing key: this node's configuration). A local success in the same cycle masks local failures for yielding; they stay visible here.\n\
         # TYPE kimmy_yield_faults_total counter"
    );
    for (i, class) in classes.into_iter().enumerate() {
        for (k, kind) in YIELD_FAULT_KINDS.iter().enumerate() {
            let _ = writeln!(
                out,
                "kimmy_yield_faults_total{{class=\"{}\",kind=\"{kind}\"}} {}",
                class.label(),
                y.faults[i][k]
            );
        }
    }
    let _ = writeln!(
        out,
        "# HELP kimmy_runtime_responsive Whether this member's async runtime has not stalled for the last six judged evaluator ticks (0 or 1): quick to 0, slow to 1. Only a responsive member is a target for a peer's yield.\n\
         # TYPE kimmy_runtime_responsive gauge\n\
         kimmy_runtime_responsive {}",
        u8::from(y.responsive)
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_writer_wedged Whether the single writer has been held past the wedge bound (0 or 1): one hold, of a holder whose length is bounded by nature (an index build or drop is never judged), for longer than 60 s. While 1 this member can do no write, its classes that own work count it against them, and no peer hands it work. Read at the last judged evaluator tick; a paused process leaves it as it was.\n\
         # TYPE kimmy_writer_wedged gauge\n\
         kimmy_writer_wedged {}",
        u8::from(y.writer_wedged)
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_writer_hold_age_seconds How long the hold that has the single writer had lasted at the last judged evaluator tick, in seconds: 0 when the writer was free or held by an index build or drop, which are not judged.\n\
         # TYPE kimmy_writer_hold_age_seconds gauge\n\
         kimmy_writer_hold_age_seconds {}",
        y.writer_hold_age_ms as f64 / 1000.0
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_ownership_yield_enabled Whether this member may set its own yield bits (1), or KIMMY_OWNERSHIP_YIELD=off is set (0). Off, it still judges, advertises its states, honours its peers' bits and can be a target.\n\
         # TYPE kimmy_ownership_yield_enabled gauge\n\
         kimmy_ownership_yield_enabled {}",
        u8::from(y.enabled)
    );
    let _ = writeln!(
        out,
        "# HELP kimmy_yield_probation Whether this start began in probation (0 or 1), set at start: the previous run ended storage_failed or task_died, or unclean or storage_not_closed with low free space, a short run or a second non-clean end in a row. In probation every class starts stalled and yields from the first block, and leaves by the ordinary reclaim.\n\
         # TYPE kimmy_yield_probation gauge\n\
         kimmy_yield_probation {}",
        u8::from(y.probation)
    );
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// One instance with every counter at a value nothing else has.
    ///
    /// Distinct on purpose: with several counters sharing a value, a render
    /// that printed the wrong one would still match.
    ///
    /// `now` is the moment the render or snapshot under test is taken at:
    /// the divergence check's age is computed at the read, from an instant
    /// the loop reported (ADR-154), so the instant recorded here is placed
    /// relative to it.
    /// A tick's pull report: one pull observed at `[serve, wait, apply]`
    /// milliseconds carrying `entries`, its oldest lacked entry having waited
    /// `waited` milliseconds, `ahead` pulls that could not observe one, and
    /// contacts ended in `ContactEnd::ALL` order.
    fn pulls_observed(
        [serve, wait, apply]: [u64; 3],
        entries: usize,
        waited: Option<u64>,
        ahead: u64,
        contacts: [u64; kimmy_cluster::ContactEnd::COUNT],
    ) -> kimmy_cluster::PullReport {
        let mut report = kimmy_cluster::PullReport::default();
        report.pulled(&kimmy_storage::PullTiming {
            serve: Duration::from_millis(serve),
            wait: Duration::from_millis(wait),
            apply: Duration::from_millis(apply),
            entries,
            oldest_lacked: waited
                .map(|ms| kimmy_storage::EntryWait::Waited(Duration::from_millis(ms))),
        });
        report.entry_wait_ahead += ahead;
        report.contacts = contacts;
        report
    }

    fn every_counter_distinct(now: Instant) -> Metrics {
        let m = Metrics::default();
        // 2 × 2xx, 3 × 4xx (one each of 401/403/429), 4 × 5xx, and one 304
        // that lands in the total alone: ten requests, no two classes equal.
        for _ in 0..2 {
            m.record_request(200);
        }
        m.record_request(401);
        m.record_request(403);
        m.record_request(429);
        for _ in 0..4 {
            m.record_request(500);
        }
        m.record_request(304);

        // Five refusals by the per-principal limit. Not paired with five 429s
        // above on purpose: the two series are recorded from different places,
        // and a render that printed one for the other must not match.
        for _ in 0..5 {
            m.record_principal_rate_limited();
        }

        m.record_backup(Duration::from_secs(42));
        m.record_expiry(11, 12, 93);
        m.record_webhook_delivery(true, 13);
        m.record_webhook_delivery(true, 14);
        m.record_webhook_delivery(false, 0);
        m.record_webhook_dead_lettered(1511);
        m.record_webhook_dropped(1512);
        // The subscription counts (15, 16) and the member count (18) are
        // readings now (ADR-187), in `distinct_readings`.
        m.set_webhook_backlog(17);
        // Not a whole number of seconds: the gauge renders milliseconds
        // (ADR-175), and a render that truncated would print 19. A live
        // source, not the (now-deleted) pushed field: every reader of this
        // fixture must see the branch a replicating node actually takes.
        m.compute_replication_lag_with(std::sync::Arc::new(|| 19_250));
        // Every embed_* series a distinct value, and a `last_progress` of
        // its own (87 s ago) so "embedding_worker"'s row is not the
        // since-start fallback every other writer with no counters
        // installed reads.
        m.set_vector_counters(std::sync::Arc::new(kimmy_vector::WorkerCounters::for_test(
            Some(now - Duration::from_secs(87)),
            301,
            302,
            303,
            304,
            305,
            307,
            306,
            [311, 312, 313, 314],
        )));
        m.set_summary_metrics(std::sync::Arc::new(kimmy_summary::SummaryMetrics::for_test(
            Some(now - Duration::from_secs(88)),
            kimmy_summary::SummaryMetricsSnapshot {
                provider_requests: 321,
                provider_input_tokens: 322,
                provider_output_tokens: 323,
                updates_incremental: 324,
                updates_full: 325,
                deletes: 326,
                hierarchical_folds: 327,
                failures_retryable: 328,
                failures_permanent: 329,
                transport_errors: [330, 331, 332, 333],
                skipped_not_owned: 334,
                skipped_ungrouped: 335,
                rate_limited: 336,
                deferred_partition: 337,
                majority_blocked: 1,
                stale_groups: 338,
            },
        )));
        // Likewise "drop_purger"'s row (89 s ago).
        m.set_purge_counters(std::sync::Arc::new(kimmy_storage::PurgeCounters::for_test(Some(
            now - Duration::from_secs(89),
        ))));
        // Two ticks: the counters accumulate, the backoff level, the
        // divergence count and the check's instant are each replaced. A
        // render that printed the first tick's level, or a level that
        // accumulated, would not match: the age is 71 at `now` only if the
        // second tick's instant is the one kept.
        // Every field written out rather than `..Default::default()`: a
        // field added to the report must break this and be given a distinct
        // value here, not default silently into the golden below.
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 20,
            backing_off: 99,
            ddl_applied: 83,
            ddl_held: 43,
            ddl_refused: 21,
            ddl_declined: 28,
            divergent_collections: 12,
            divergence_checks: 30,
            divergence_skips: 33,
            divergence_count_compared: 61,
            divergence_count_deferred: 64,
            digest_compared: 111,
            digest_unanswered: 112,
            digest_probed: 113,
            digest_deferred: [121, 122, 123, 124, 125, 126, 127, 128, 129, 130, 131, 132],
            digest_divergent_collections: 15,
            digest_drift_total: 16,
            repair: kimmy_cluster::RepairCounts {
                digest_repairs: [201, 202, 203, 204, 205, 206],
                digest_judgements: [211, 212, 213, 214],
                digest_rows: [221, 222, 223, 224, 225],
                definition_repairs: [231, 232, 233, 234, 235, 236],
                definition_judgements: [241, 242, 243, 244],
                definition_indexes: [251, 252, 253, 254, 255, 256, 257, 258, 259, 260],
                definition_floors_adopted: 0,
            },
            digest_repair_stopped: 31,
            repair_enabled: false,
            tombstone_horizon_secs: 1_700_000_001,
            definition_compared: 141,
            definition_explained: 142,
            definition_unanswered: 143,
            definition_deferred: [151, 152, 153, 154, 155, 156, 157],
            definition_divergent_collections: 17,
            divergence_last_check: Some(now - Duration::from_secs(70)),
            last_completed_round: Some(now - Duration::from_secs(80)),
            entries_skipped_unknown_collection: 72,
            entries_skipped_beyond_advertised: 74,
            entries_skipped_purge_pending: 77,
            entries_skipped_clock_refused: 82,
            repair_rounds: 76,
            reset: true,
            early_retry: false,
            peers_known: 0,
            discoveries: 0,
            opened: true,
            pulls: pulls_observed([3, 40, 700], 1_024, Some(1_500), 115, [101, 102, 103, 104]),
            register_holes: 18,
            register_stops: 20,
            register_answer_above_vector: 79,
            count_repair_hidden_refused: 78,
            register_detector: kimmy_cluster::register_repair::RegisterDetectorCounts {
                findings: 801,
                repair_failed: 802,
                peer_lacks: 803,
                not_compared: 804,
                state_compared: 805,
                state_differs: 806,
            },
        });
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 3,
            backing_off: 24,
            ddl_applied: 6,
            ddl_held: 5,
            ddl_refused: 4,
            ddl_declined: 8,
            divergent_collections: 5,
            divergence_checks: 2,
            divergence_skips: 1,
            divergence_count_compared: 2,
            divergence_count_deferred: 3,
            digest_compared: 2,
            digest_unanswered: 3,
            digest_probed: 4,
            digest_deferred: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            digest_divergent_collections: 7,
            digest_drift_total: 9,
            repair: kimmy_cluster::RepairCounts {
                digest_repairs: [1, 2, 3, 4, 5, 6],
                digest_judgements: [11, 12, 13, 14],
                digest_rows: [21, 22, 23, 24, 25],
                definition_repairs: [31, 32, 33, 34, 35, 36],
                definition_judgements: [41, 42, 43, 44],
                definition_indexes: [51, 52, 53, 54, 55, 56, 57, 58, 59, 60],
                definition_floors_adopted: 0,
            },
            digest_repair_stopped: 32,
            repair_enabled: true,
            tombstone_horizon_secs: 1_700_000_002,
            definition_compared: 2,
            definition_explained: 3,
            definition_unanswered: 4,
            definition_deferred: [1, 2, 3, 4, 5, 6, 7],
            definition_divergent_collections: 5,
            divergence_last_check: Some(now - Duration::from_secs(71)),
            last_completed_round: Some(now - Duration::from_secs(81)),
            entries_skipped_unknown_collection: 1,
            entries_skipped_beyond_advertised: 1,
            entries_skipped_purge_pending: 1,
            entries_skipped_clock_refused: 0,
            repair_rounds: 1,
            reset: false,
            early_retry: false,
            peers_known: 0,
            discoveries: 0,
            opened: true,
            // A wait of 45 s: past the old 10 s top, so the golden reads the
            // buckets a long wait for the writer lands in (ADR-175).
            pulls: pulls_observed([8, 45_000, 3_000], 81, Some(45_000), 2, [10, 10, 10, 10]),
            register_holes: 19,
            register_stops: 21,
            register_answer_above_vector: 3,
            count_repair_hidden_refused: 2,
            register_detector: kimmy_cluster::register_repair::RegisterDetectorCounts {
                findings: 10,
                repair_failed: 20,
                peer_lacks: 30,
                not_compared: 40,
                state_compared: 50,
                state_differs: 60,
            },
        });
        // The pushed applies, on the series the pulled ones share: a push
        // recorded under `via="pull"` would read 186 there.
        m.record_ddl_applied_push(97);
        m.record_ddl_held_push(58);
        // A distinct count per refusal code: 120 for the first, one more for each after it, so a line under the wrong label cannot match.
        for (slot, code) in REFUSED_CODES.iter().enumerate() {
            for _ in 0..(120 + slot) {
                m.record_refused(*code);
            }
        }
        // A distinct count per reason: 140 for the first, one more for each
        // after it, so a line under the wrong label cannot match.
        for reason in kimmy_cluster::ServeFailure::ALL {
            for _ in 0..(140 + reason.slot()) {
                m.record_sync_serve_failure(reason);
            }
        }
        // Likewise per way and result: 160.. inbound, 170.. outbound.
        for (way, inbound) in [true, false].into_iter().enumerate() {
            for result in kimmy_cluster::ReplayResult::ALL {
                for _ in 0..(160 + way * 10 + result as usize) {
                    m.record_replay(inbound, result);
                }
            }
        }
        // Likewise per listener: 150 for the first, 151 for the second.
        for listener in kimmy_cluster::AcceptListener::ALL {
            for _ in 0..(150 + listener.slot()) {
                m.record_accept_error(listener);
            }
        }
        // A distinct count per outcome, so a line under the wrong label
        // cannot match: 120 for the first, one more for each after it.
        for outcome in kimmy_cluster::ConfirmOutcome::ALL {
            for _ in 0..(120 + outcome.slot()) {
                m.record_ddl_confirmation(outcome);
            }
        }
        for _ in 0..137 {
            m.record_ddl_confirm_push();
        }
        m.record_cluster_push_notify_sent(138);
        m.record_cluster_push_notify_coalesced(139);
        m.record_cluster_push_notify_woke_pull(140);
        for _ in 0..20 {
            m.record_tls_reload(true);
        }
        m.record_tls_reload(false);
        for _ in 0..22 {
            m.record_jwks_refresh(true);
        }
        m.record_jwks_refresh(false);

        // One observation in three different buckets, so the cumulative sum is
        // visible in the golden text rather than being three copies of 1.
        m.record_latency(Duration::from_micros(90));
        m.record_latency(Duration::from_micros(400));
        m.record_latency(Duration::from_millis(30));
        // The stall probe's and the dispatcher's instants are taken by the
        // calls above when they are made, so they are placed here instead,
        // each at an age of its own (ADR-187). The embedding worker has no
        // counters on this `Metrics`, so its row reads the time since the
        // process started: 99, the whole of `now`'s 100 s less the moments
        // since `Metrics::default()`.
        *m.stall_probe_progress.lock() = Some(now - Duration::from_secs(83));
        *m.dispatcher_progress.lock() = Some(now - Duration::from_secs(85));
        m
    }

    /// The hold histogram with every holder's row distinct from every
    /// other's, so a row rendered under the wrong label cannot match the
    /// golden (ADR-159).
    ///
    /// Each holder lands `slot + 1` holds in the bucket its own slot picks,
    /// one more in the top bucket, and one hold above every bound — so the
    /// cumulative sum, the `+Inf` overflow and the `holder` label are each
    /// visible in the golden text rather than inferred from it.
    /// A yield reading with a different number in every cell, so a value rendered under
    /// another label cannot match the golden (ADR-213). The states are one-hot, so those
    /// are chosen by position instead: webhooks is stalled by cause `runtime`, ttl is
    /// `suspect`, embeddings is `ok`, summaries is `idle`.
    fn distinct_yield() -> YieldReading {
        let mut y = YieldReading {
            state: [2, 3, 0, 1],
            cause: [0, 2, 0, 0],
            yielding: [false, true, false, false],
            owned: [1_601, 1_602, 1_603, 1_604],
            ticks: 1_699,
            responsive: true,
            runtime_stalled: false,
            writer_wedged: true,
            writer_hold_age_ms: 61_500,
            enabled: false,
            probation: true,
            ..YieldReading::default()
        };
        let mut n = 1_700u64;
        for class in 0..kimmy_cluster::OwnerClass::ALL.len() {
            for slot in &mut y.faults[class] {
                *slot = n;
                n += 1;
            }
            for slot in &mut y.transitions[class] {
                *slot = n;
                n += 1;
            }
            for slot in &mut y.observations[class] {
                *slot = n;
                n += 1;
            }
        }
        y.suppressed = [[false; 4], [false, false, true, false], [false; 4], [false; 4]];
        y
    }

    fn distinct_hold() -> kimmy_storage::WriterHoldSnapshot {
        let top = kimmy_storage::WRITER_HOLD_BUCKETS_US.len() - 1;
        let mut hold = kimmy_storage::WriterHoldSnapshot::default();
        for holder in kimmy_storage::WriterHolder::ALL {
            let row = holder.slot();
            hold.buckets[row][row % (top + 1)] += row as u64 + 1;
            hold.buckets[row][top] += 1;
            hold.count[row] = row as u64 + 3;
            hold.sum_us[row] = (row as u64 + 1) * 1_500_000;
        }
        hold
    }

    /// The engine's readings, every one distinct from every counter above
    /// and from each other, so a reading rendered under another's name
    /// cannot match the golden.
    fn distinct_readings() -> StorageReadings {
        StorageReadings {
            databases: 41,
            collections: 42,
            unique_violations: 43,
            commits: 44,
            fsyncs: 45,
            commits_grouped: 46,
            storage_bytes: 47,
            commit_log: kimmy_storage::CommitLogReading {
                uncovered_bytes: 1_701,
                size_bytes: 1_702,
                appends: kimmy_storage::LogTimings {
                    buckets: [1, 0, 2, 0, 0, 0, 0, 0, 0, 1],
                    count: 5,
                    sum_us: 4_250_000,
                },
                checkpoints: kimmy_storage::LogTimings {
                    buckets: [0, 3, 0, 0, 0, 0, 0, 0, 0, 0],
                    count: 4,
                    sum_us: 90_500_000,
                },
                checkpoint_failures: 1_703,
                waited_us: [1_250_000, 2_250_000, 3_250_000, 5_250_000],
                applied_at_open: 1_704,
                direct: true,
                held_bytes: 1_705,
                blocks_missing: true,
            },
            // Values of their own, so no other series' line can match them.
            oplog_entries: 1_301,
            epoch_origins: 1_305,
            oplog_verified: kimmy_storage::VerifiedWalk {
                rows: 1_302,
                logical_bytes: 1_303,
                elapsed_ms: 1_304,
            },
            store_repairs: kimmy_storage::RepairsAtOpen { kept: 1_401, rolled_back: 1_402 },
            storage_cache: kimmy_storage::CacheReading {
                used_bytes: 9_101,
                evictions: 9_102,
                read_hits: 9_103,
                read_misses: 9_104,
            },
            storage_cache_max_bytes: 9_105,
            vector_index_cache_bytes: 48,
            vector_index_cache_max_bytes: 9_106,
            vector_graphs_stale: 1_501,
            vector_graph_builds_pending: 1_503,
            vector_graph_unreached_sample: 1_502,
            process_resident_bytes: 49,
            process_resident_peak_bytes: 50,
            index_unkeyed: 26,
            index_unkeyed_refusals: 27,
            sync_ddl_relogged: 91,
            sync_horizon_state_held: 92,
            sync_unsendable: 93,
            webhook_active: 15,
            webhook_unreadable: 38,
            webhook_waiting: 1_506,
            webhook_unreachable: 1_507,
            durable_cursor_lag_ms: 4_250,
            cluster_members: 18,
            writer_wait: kimmy_storage::WriterWaitSnapshot {
                buckets: [1, 2, 0, 0, 3, 0, 0, 1],
                count: 8,
                sum_us: 6_500_000,
            },
            writer_wait_timeouts: 51,
            writer_hold_max_us: 52_500_000,
            held_marks_released: 53,
            held_marks: 54,
            clock_refusals: vec![
                ("01010101010101010101010101010101".to_string(), 94),
                ("other".to_string(), 95),
            ],
            register_waiting: vec![
                ("02020202020202020202020202020202".to_string(), 96),
                ("other".to_string(), 97),
            ],
            register_resolve_fallbacks: 8_261,
            snapshot_join_restarts: 8_262,
            snapshot_listed_stages_left: 8_263,
            vector_source_refusals: 8_401,
            vector_client_vectors_removed: 8_402,
            vector_rows_aside: 8_403,
            vector_aside: kimmy_storage::vector_aside::AsideCounts {
                held: 8_404,
                stored: 8_405,
                refused: 8_406,
                collected: 8_407,
            },
            vector_aside_unreadable: 8_408,
            register_life_burials: vec![("seed", 8_264), ("drop", 8_265)],
            register_hidden_creations: 8_267,
            sync_reserved_names_refused: 8_266,
            clock_hlc_lead_seconds: 7_001,
            own_stamps_refused_seconds: 7_002,
            loss_records_refused: vec![
                ("cap", 7_201),
                ("evicted", 7_202),
                ("floor", 7_203),
                ("horizon", 7_204),
                ("oversize", 7_205),
                ("invalid", 7_206),
            ],
            conflicts_resolved: vec![
                ("clash", 8_101),
                ("deleteWon", 8_102),
                ("insertLost", 8_103),
                ("retiredWriter", 8_104),
                ("typeClash", 8_105),
                ("arrayClash", 8_106),
            ],
            out_swaps: 8_201,
            out_buried: vec![
                ("bound_out", 8_211),
                ("doomed", 8_212),
                ("orphan", 8_213),
                ("drop", 8_214),
            ],
            register_compacted: vec![("events", 8_215), ("stages", 8_216), ("names", 8_217)],
            out_loss_records: vec![("late_write", 8_221), ("snapshot_delete", 8_222)],
            out_loss_dropped: vec![("outranked", 8_223), ("evicted", 8_224)],
            out_vector_config_discarded: 8_231,
            append_only_replicated_mutations: 8_239,
            out_target_changed: vec![("dropped", 8_233), ("options", 8_234), ("indexes", 8_235)],
            out_unbound_stages: 8_236,
            out_oldest_unbound_stage_age_seconds: 8_237,
            out_unbound_stage_bytes: 8_238,
            register_state_skipped_busy: 8_232,
            snapshot_documents_skipped: vec![("true", 8_241), ("false", 8_242)],
            snapshot_register_carry_bytes: 8_251,
            snapshot_pull_ages_ms: Vec::new(),
            ownership: OwnershipReading {
                peers: [1_501, 1_502, 1_503, 1_504, 1_505],
                unconfirmed: [1_511, 1_512, 1_513, 1_514],
                undecodable: 1_531,
                ttl_collections: [1_521, 1_522, 1_523, 1_524],
                // `restored`, so the golden shows one 1 among the zeros.
                catching_up: 2,
                spent_lives_waits: [1_541, 1_542, 1_543, 1_544, 1],
                evaluator: distinct_yield(),
            },
            // One holder per row, none of them equal, so a row rendered
            // under another holder's label cannot match the golden. The
            // counts are the buckets' sum, as a real snapshot's are.
            writer_hold: distinct_hold(),
            writer_hold_decomposition: distinct_decomposition(),
            serve: kimmy_storage::ServeSnapshot {
                // Distinct per walk and path, so a count rendered under
                // another label cannot match.
                paths: [[300, 301, 302, 303, 304], [310, 311, 312, 313, 314]],
                windows: 1_201,
                entries: 1_202,
                passed: 1_203,
                walk_buckets: [3, 0, 1_190, 0, 0, 0, 0, 0, 0, 0, 0, 7],
                walk_sum_us: 2_500_000,
                read_ns: 3_300_000_000,
                read_bytes: 1_204,
            },
            violations: kimmy_storage::ViolationsSnapshot {
                ready: true,
                backfilled_rows: 1_401,
                calls_from_table: 1_402,
                calls_from_oplog: 1_403,
            },
            validation_warnings: 1_601,
            validation_refusals: 1_602,
            validators_unparseable: 1_603,
            aggregate_limit_refusals: 1_611,
            aggregate_pool_refusals: 1_612,
            aggregate_pool_used_bytes: 1_613,
            request_body_refusals: 1_614,
            request_body_held_bytes: 1_615,
            page_memory_refusals: 1_616,
            page_memory_held_bytes: 1_617,
            page_memory_taken_back: 1_618,
        }
    }

    /// What the holds were made of, with every holder's, component's and
    /// phase's value distinct from every other, so a value rendered under
    /// another's labels cannot match the golden (ADR-176).
    fn distinct_decomposition() -> kimmy_storage::HoldDecomposition {
        let ms = |n: usize| n as u64 * 1_000_000;
        kimmy_storage::HoldDecomposition {
            component_ns: std::array::from_fn(|h| {
                std::array::from_fn(|c| ms((h + 1) * 100 + c + 1))
            }),
            phase_ns: std::array::from_fn(|h| std::array::from_fn(|p| ms((h + 1) * 100 + p + 11))),
            read_bytes: std::array::from_fn(|h| (h as u64 + 1) * 1_000 + 1),
            write_bytes: std::array::from_fn(|h| (h as u64 + 1) * 1_000 + 2),
            write_estimated_ns: std::array::from_fn(|h| ms((h + 1) * 100 + 21)),
            overcounted: std::array::from_fn(|h| h as u64 + 61),
            cpu_unmeasured: 99,
        }
    }

    /// **Production clusters scrape this endpoint. Any diff is a
    /// regression** — a renamed series is a dashboard that goes blank and an
    /// alert that stops firing, and neither announces itself.
    ///
    /// A whole-string comparison rather than a set of `contains` assertions,
    /// because the failure this guards against is the one `contains` cannot
    /// see: a series *added*, a HELP line reworded, a blank line appearing
    /// between two samples. `render` is fully deterministic in a test —
    /// `uptime_secs` is 0 on a fresh instance, and the one other series that
    /// is a subtraction against a clock, the divergence check's age, is
    /// read at an instant this test chooses (ADR-154) — so there is no
    /// reason to check it loosely.
    ///
    /// If this fails because you meant to change the output, read the diff as
    /// the release note it is: every line here is something a scrape config or
    /// a dashboard may name.
    #[test]
    fn the_render_is_byte_for_byte_what_a_scrape_receives() {
        let expected = "\
# HELP kimmy_databases Number of databases.
# TYPE kimmy_databases gauge
kimmy_databases 41
# HELP kimmy_collections Number of collections across all databases.
# TYPE kimmy_collections gauge
kimmy_collections 42
# HELP kimmy_unique_violations Unique constraints broken by merging replicated writes.
# TYPE kimmy_unique_violations counter
kimmy_unique_violations 43
# HELP kimmy_loss_records_refused_total Loss records this member did not keep, by reason: `cap` (refused on arrival: the document already held K greater ones), `evicted` (a record it held that a newer one displaced), `floor` and `horizon` (a single record older than the collection's floor or the state's horizon), `oversize` (a value over the collection's cut) and `invalid`. Each count is an event on this member, not a count of distinct records: a record refused again by another route counts again. Records that age out of a state with the retention window are not refusals. Not part of any state, and not replicated.
# TYPE kimmy_loss_records_refused_total counter
kimmy_loss_records_refused_total{reason=\"cap\"} 7201
kimmy_loss_records_refused_total{reason=\"evicted\"} 7202
kimmy_loss_records_refused_total{reason=\"floor\"} 7203
kimmy_loss_records_refused_total{reason=\"horizon\"} 7204
kimmy_loss_records_refused_total{reason=\"oversize\"} 7205
kimmy_loss_records_refused_total{reason=\"invalid\"} 7206
# HELP kimmy_conflicts_resolved_total `conflictResolved` events this member has made, by the kind of the loss: one for each loss record that entered its state and that it reported (a record older than the retention time by this member's clock is not reported). Per member: two members count one lost write separately, and a write that carries a second kind counts again. `retiredWriter` is reserved and stays 0.
# TYPE kimmy_conflicts_resolved_total counter
kimmy_conflicts_resolved_total{kind=\"clash\"} 8101
kimmy_conflicts_resolved_total{kind=\"deleteWon\"} 8102
kimmy_conflicts_resolved_total{kind=\"insertLost\"} 8103
kimmy_conflicts_resolved_total{kind=\"retiredWriter\"} 8104
kimmy_conflicts_resolved_total{kind=\"typeClash\"} 8105
kimmy_conflicts_resolved_total{kind=\"arrayClash\"} 8106
# HELP kimmy_out_swaps_total Swaps this member applied live (ADR-272): replacing `$out` bindings that took effect on this member and were the event the name answered from when the pass ended. A binding that took effect and is not visible, and a swap that arrived inside a snapshot grant, count none. This member's own count: two members that meet the same events in another order can differ. Not part of any state, and not replicated.
# TYPE kimmy_out_swaps_total counter
kimmy_out_swaps_total 8201
# HELP kimmy_out_loss_records_total Loss records of a replacing `$out` that this member minted, by kind: `late_write` (a write that lost to a swap) and `snapshot_delete` (reserved, always 0). An event on this member, not a count of distinct records. Not part of any state, and not replicated.
# TYPE kimmy_out_loss_records_total counter
kimmy_out_loss_records_total{kind=\"late_write\"} 8221
kimmy_out_loss_records_total{kind=\"snapshot_delete\"} 8222
# HELP kimmy_out_loss_records_dropped_total Loss records of a replacing `$out` that this member did not keep, by reason: `outranked` (a lost cell of a `field` collection that its document's window leaves out: this member makes no record of it) and `evicted` (a record held, put out of the window by a cell it prefers). A window holds `K` lost cells of one document, one cell of each lost write before a second of any, `K` being that of the collection the lost write was addressed to. It counts judgements. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_out_loss_records_dropped_total counter
kimmy_out_loss_records_dropped_total{reason=\"outranked\"} 8223
kimmy_out_loss_records_dropped_total{reason=\"evicted\"} 8224
# HELP kimmy_out_buried_total Physicals of a replacing `$out` that this member buried, by cause: `bound_out` (a later event of the name became visible and the loser rule buried it), `doomed` (a stage no event can make visible, buried with the event that proves it), `orphan` (a stage its creator abandoned before binding it, buried at the abandon) and `drop` (a drop of the name or of its database). Counted by the commit that finished the burial, once per physical this member held; a physical it never held counts none. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_out_buried_total counter
kimmy_out_buried_total{cause=\"bound_out\"} 8211
kimmy_out_buried_total{cause=\"doomed\"} 8212
kimmy_out_buried_total{cause=\"orphan\"} 8213
kimmy_out_buried_total{cause=\"drop\"} 8214
# HELP kimmy_register_compacted_total Swap register rows removed by retention compaction, by table: `events` (`REGISTER`), `stages` (`REGISTER_STAGES`), and `names` (`REGISTER_NAMES`). Only buried, superseded history strictly below `tombstone_retention_secs` is compacted; the visible head, its floor event, parked events, and live stages are always kept. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_register_compacted_total counter
kimmy_register_compacted_total{table=\"events\"} 8215
kimmy_register_compacted_total{table=\"stages\"} 8216
kimmy_register_compacted_total{table=\"names\"} 8217
# HELP kimmy_out_vector_config_discarded_total Replicated vector configurations and removals of one that this member discarded because a replacing `$out` has swapped the name (ADR-272, decision 12: a swapped name keeps no vector configuration in this release): one per delivery, so an entry that arrives twice counts twice. A configuration of a name that only has a stage held, or a binding known ahead of its position, is applied and counts none. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_out_vector_config_discarded_total counter
kimmy_out_vector_config_discarded_total 8231
# HELP kimmy_append_only_replicated_mutation_total Replicated non-insert mutations (update or replace) applied to an append-only collection (for example from a concurrent creation race before options converged). Never refused on replication; logged at WARN. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_append_only_replicated_mutation_total counter
kimmy_append_only_replicated_mutation_total 8239
# HELP kimmy_out_target_changed_total Replacing `$out` binds this member aborted with `409 out_target_changed` because the target collection changed while the stage was built (ADR-272), by what changed: `dropped` (the target or its database was dropped), `options` (merge policy, append_only, conflict retention/cap, or validator changed) and `indexes` (an index was added, dropped or changed, or the target was created while absent). Does not count `503 swap_in_progress` refusals. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_out_target_changed_total counter
kimmy_out_target_changed_total{what=\"dropped\"} 8233
kimmy_out_target_changed_total{what=\"options\"} 8234
kimmy_out_target_changed_total{what=\"indexes\"} 8235
# HELP kimmy_out_unbound_stages Alive staging copies of a replacing `$out` held on this member that no valid binding known here names (ADR-272, decision 15). Per member: a member that holds a valid binding does not count the stage, so read every member. 0 at rest.
# TYPE kimmy_out_unbound_stages gauge
kimmy_out_unbound_stages 8236
# HELP kimmy_out_oldest_unbound_stage_age_seconds Seconds past its deadline, on this member's clock, of the oldest alive unbound `$out` stage held on this member (ADR-272, decision 15); 0 while every stage is within its deadline, and 0 when none is held. Per member: a stage past its deadline is an orphan, so alert on this above 0, sustained.
# TYPE kimmy_out_oldest_unbound_stage_age_seconds gauge
kimmy_out_oldest_unbound_stage_age_seconds 8237
# HELP kimmy_out_unbound_stage_bytes Stored bytes (the keys and values of `DOCS` only, with no index entries, oplog or page overhead) across alive unbound `$out` stages on this member (ADR-272, decision 15), as last measured: once in the background after start and in each retention pass; 0 when none is held. Per member.
# TYPE kimmy_out_unbound_stage_bytes gauge
kimmy_out_unbound_stage_bytes 8238
# HELP kimmy_commits Writes committed by the storage engine, each durable before it was acknowledged and before anyone could read it. Writes that shared a commit under storage.durability = coalesced count one each.
# TYPE kimmy_commits counter
kimmy_commits 44
# HELP kimmy_fsyncs Times the disk was asked to make something durable, whether or not that took an fsync call: one append to the commit log for each commit (a durable commit of the database file for one that is not in the log), one for the commit that writes shared under coalesced, and one for each checkpoint.
# TYPE kimmy_fsyncs counter
kimmy_fsyncs 45
# HELP kimmy_commits_grouped_total Writes made durable by the one append of a commit they shared rather than one of their own. 0 under storage.durability = durable.
# TYPE kimmy_commits_grouped_total counter
kimmy_commits_grouped_total 46
# HELP kimmy_write_lock_wait_seconds How long a write transaction waited for the storage writer before it could begin. The part of a write's latency that is not its own work: a bulk, a repair or a retention pass holding the writer shows here on every other write, and so does the time it waited for the disk before it asked for the writer (kimmy_commit_log_wait_seconds_total).
# TYPE kimmy_write_lock_wait_seconds histogram
kimmy_write_lock_wait_seconds_bucket{le=\"0.001\"} 1
kimmy_write_lock_wait_seconds_bucket{le=\"0.005\"} 3
kimmy_write_lock_wait_seconds_bucket{le=\"0.025\"} 3
kimmy_write_lock_wait_seconds_bucket{le=\"0.1\"} 3
kimmy_write_lock_wait_seconds_bucket{le=\"0.5\"} 6
kimmy_write_lock_wait_seconds_bucket{le=\"1\"} 6
kimmy_write_lock_wait_seconds_bucket{le=\"5\"} 6
kimmy_write_lock_wait_seconds_bucket{le=\"30\"} 7
kimmy_write_lock_wait_seconds_bucket{le=\"+Inf\"} 8
kimmy_write_lock_wait_seconds_sum 6.5
kimmy_write_lock_wait_seconds_count 8
# HELP kimmy_write_lock_wait_timeouts_total Writes that did not get the storage writer inside server.request_timeout_secs, because another transaction held it or because the disk was too far behind with earlier writes; nothing was written and the client was told to retry.
# TYPE kimmy_write_lock_wait_timeouts_total counter
kimmy_write_lock_wait_timeouts_total 51
# HELP kimmy_write_lock_held_seconds_max The longest any one transaction has held the storage writer since start. Every other write on the node waited behind it.
# TYPE kimmy_write_lock_held_seconds_max gauge
kimmy_write_lock_held_seconds_max 52.5
# HELP kimmy_write_lock_held_seconds How long a transaction held the storage writer, by what held it. Every other write on the node waited behind the hold, so this is the cause kimmy_write_lock_wait_seconds is the effect of.
# TYPE kimmy_write_lock_held_seconds histogram
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"0.001\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"0.01\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"0.1\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"1\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"5\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"30\"} 1
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"300\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"write\",le=\"+Inf\"} 3
kimmy_write_lock_held_seconds_sum{holder=\"write\"} 1.5
kimmy_write_lock_held_seconds_count{holder=\"write\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"0.01\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"0.1\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"1\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"5\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"30\"} 2
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"300\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"bulk\",le=\"+Inf\"} 4
kimmy_write_lock_held_seconds_sum{holder=\"bulk\"} 3
kimmy_write_lock_held_seconds_count{holder=\"bulk\"} 4
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"0.1\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"1\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"5\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"30\"} 3
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"300\"} 4
kimmy_write_lock_held_seconds_bucket{holder=\"ddl\",le=\"+Inf\"} 5
kimmy_write_lock_held_seconds_sum{holder=\"ddl\"} 4.5
kimmy_write_lock_held_seconds_count{holder=\"ddl\"} 5
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"1\"} 4
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"5\"} 4
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"30\"} 4
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"300\"} 5
kimmy_write_lock_held_seconds_bucket{holder=\"index_build\",le=\"+Inf\"} 6
kimmy_write_lock_held_seconds_sum{holder=\"index_build\"} 6
kimmy_write_lock_held_seconds_count{holder=\"index_build\"} 6
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"5\"} 5
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"30\"} 5
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"300\"} 6
kimmy_write_lock_held_seconds_bucket{holder=\"index_drop\",le=\"+Inf\"} 7
kimmy_write_lock_held_seconds_sum{holder=\"index_drop\"} 7.5
kimmy_write_lock_held_seconds_count{holder=\"index_drop\"} 7
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"5\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"30\"} 6
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"300\"} 7
kimmy_write_lock_held_seconds_bucket{holder=\"drop\",le=\"+Inf\"} 8
kimmy_write_lock_held_seconds_sum{holder=\"drop\"} 9
kimmy_write_lock_held_seconds_count{holder=\"drop\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"5\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"30\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"300\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"replication\",le=\"+Inf\"} 9
kimmy_write_lock_held_seconds_sum{holder=\"replication\"} 10.5
kimmy_write_lock_held_seconds_count{holder=\"replication\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"0.001\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"0.01\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"0.1\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"1\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"5\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"30\"} 8
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"300\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"repair\",le=\"+Inf\"} 10
kimmy_write_lock_held_seconds_sum{holder=\"repair\"} 12
kimmy_write_lock_held_seconds_count{holder=\"repair\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"0.01\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"0.1\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"1\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"5\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"30\"} 9
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"300\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"retention\",le=\"+Inf\"} 11
kimmy_write_lock_held_seconds_sum{holder=\"retention\"} 13.5
kimmy_write_lock_held_seconds_count{holder=\"retention\"} 11
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"0.1\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"1\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"5\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"30\"} 10
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"300\"} 11
kimmy_write_lock_held_seconds_bucket{holder=\"expiry\",le=\"+Inf\"} 12
kimmy_write_lock_held_seconds_sum{holder=\"expiry\"} 15
kimmy_write_lock_held_seconds_count{holder=\"expiry\"} 12
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"1\"} 11
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"5\"} 11
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"30\"} 11
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"300\"} 12
kimmy_write_lock_held_seconds_bucket{holder=\"embedding\",le=\"+Inf\"} 13
kimmy_write_lock_held_seconds_sum{holder=\"embedding\"} 16.5
kimmy_write_lock_held_seconds_count{holder=\"embedding\"} 13
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"5\"} 12
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"30\"} 12
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"300\"} 13
kimmy_write_lock_held_seconds_bucket{holder=\"durability\",le=\"+Inf\"} 14
kimmy_write_lock_held_seconds_sum{holder=\"durability\"} 18
kimmy_write_lock_held_seconds_count{holder=\"durability\"} 14
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"5\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"30\"} 13
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"300\"} 14
kimmy_write_lock_held_seconds_bucket{holder=\"rewind\",le=\"+Inf\"} 15
kimmy_write_lock_held_seconds_sum{holder=\"rewind\"} 19.5
kimmy_write_lock_held_seconds_count{holder=\"rewind\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"0.001\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"0.01\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"0.1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"1\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"5\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"30\"} 0
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"300\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"violations\",le=\"+Inf\"} 16
kimmy_write_lock_held_seconds_sum{holder=\"violations\"} 21
kimmy_write_lock_held_seconds_count{holder=\"violations\"} 16
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"0.001\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"0.01\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"0.1\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"1\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"5\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"30\"} 15
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"300\"} 16
kimmy_write_lock_held_seconds_bucket{holder=\"summary\",le=\"+Inf\"} 17
kimmy_write_lock_held_seconds_sum{holder=\"summary\"} 22.5
kimmy_write_lock_held_seconds_count{holder=\"summary\"} 17
# HELP kimmy_write_lock_held_component_seconds_total Seconds holds of the storage writer spent, by holder and by what the holding thread was doing. read, write, sync: inside the database file's page reads and page writes, and inside what makes a commit durable: its append to the commit log, or a sync of the database file. cpu: on the CPU outside those - B-tree work over cached pages, encoding, index keys, bookkeeping. off_cpu: the rest - off the CPU outside any file call, which is scheduler delay or a wait on a lock inside the storage engine. The five add up to kimmy_write_lock_held_seconds_sum. off_cpu is a residual, so anything the other four fail to capture lands there too; read it beside kimmy_write_lock_held_write_estimated_seconds_total. cpu and off_cpu leave out holds counted in kimmy_write_lock_held_cpu_unmeasured_total.
# TYPE kimmy_write_lock_held_component_seconds_total counter
kimmy_write_lock_held_component_seconds_total{holder=\"write\",component=\"read\"} 0.101
kimmy_write_lock_held_component_seconds_total{holder=\"write\",component=\"write\"} 0.102
kimmy_write_lock_held_component_seconds_total{holder=\"write\",component=\"sync\"} 0.103
kimmy_write_lock_held_component_seconds_total{holder=\"write\",component=\"cpu\"} 0.104
kimmy_write_lock_held_component_seconds_total{holder=\"write\",component=\"off_cpu\"} 0.105
kimmy_write_lock_held_component_seconds_total{holder=\"bulk\",component=\"read\"} 0.201
kimmy_write_lock_held_component_seconds_total{holder=\"bulk\",component=\"write\"} 0.202
kimmy_write_lock_held_component_seconds_total{holder=\"bulk\",component=\"sync\"} 0.203
kimmy_write_lock_held_component_seconds_total{holder=\"bulk\",component=\"cpu\"} 0.204
kimmy_write_lock_held_component_seconds_total{holder=\"bulk\",component=\"off_cpu\"} 0.205
kimmy_write_lock_held_component_seconds_total{holder=\"ddl\",component=\"read\"} 0.301
kimmy_write_lock_held_component_seconds_total{holder=\"ddl\",component=\"write\"} 0.302
kimmy_write_lock_held_component_seconds_total{holder=\"ddl\",component=\"sync\"} 0.303
kimmy_write_lock_held_component_seconds_total{holder=\"ddl\",component=\"cpu\"} 0.304
kimmy_write_lock_held_component_seconds_total{holder=\"ddl\",component=\"off_cpu\"} 0.305
kimmy_write_lock_held_component_seconds_total{holder=\"index_build\",component=\"read\"} 0.401
kimmy_write_lock_held_component_seconds_total{holder=\"index_build\",component=\"write\"} 0.402
kimmy_write_lock_held_component_seconds_total{holder=\"index_build\",component=\"sync\"} 0.403
kimmy_write_lock_held_component_seconds_total{holder=\"index_build\",component=\"cpu\"} 0.404
kimmy_write_lock_held_component_seconds_total{holder=\"index_build\",component=\"off_cpu\"} 0.405
kimmy_write_lock_held_component_seconds_total{holder=\"index_drop\",component=\"read\"} 0.501
kimmy_write_lock_held_component_seconds_total{holder=\"index_drop\",component=\"write\"} 0.502
kimmy_write_lock_held_component_seconds_total{holder=\"index_drop\",component=\"sync\"} 0.503
kimmy_write_lock_held_component_seconds_total{holder=\"index_drop\",component=\"cpu\"} 0.504
kimmy_write_lock_held_component_seconds_total{holder=\"index_drop\",component=\"off_cpu\"} 0.505
kimmy_write_lock_held_component_seconds_total{holder=\"drop\",component=\"read\"} 0.601
kimmy_write_lock_held_component_seconds_total{holder=\"drop\",component=\"write\"} 0.602
kimmy_write_lock_held_component_seconds_total{holder=\"drop\",component=\"sync\"} 0.603
kimmy_write_lock_held_component_seconds_total{holder=\"drop\",component=\"cpu\"} 0.604
kimmy_write_lock_held_component_seconds_total{holder=\"drop\",component=\"off_cpu\"} 0.605
kimmy_write_lock_held_component_seconds_total{holder=\"replication\",component=\"read\"} 0.701
kimmy_write_lock_held_component_seconds_total{holder=\"replication\",component=\"write\"} 0.702
kimmy_write_lock_held_component_seconds_total{holder=\"replication\",component=\"sync\"} 0.703
kimmy_write_lock_held_component_seconds_total{holder=\"replication\",component=\"cpu\"} 0.704
kimmy_write_lock_held_component_seconds_total{holder=\"replication\",component=\"off_cpu\"} 0.705
kimmy_write_lock_held_component_seconds_total{holder=\"repair\",component=\"read\"} 0.801
kimmy_write_lock_held_component_seconds_total{holder=\"repair\",component=\"write\"} 0.802
kimmy_write_lock_held_component_seconds_total{holder=\"repair\",component=\"sync\"} 0.803
kimmy_write_lock_held_component_seconds_total{holder=\"repair\",component=\"cpu\"} 0.804
kimmy_write_lock_held_component_seconds_total{holder=\"repair\",component=\"off_cpu\"} 0.805
kimmy_write_lock_held_component_seconds_total{holder=\"retention\",component=\"read\"} 0.901
kimmy_write_lock_held_component_seconds_total{holder=\"retention\",component=\"write\"} 0.902
kimmy_write_lock_held_component_seconds_total{holder=\"retention\",component=\"sync\"} 0.903
kimmy_write_lock_held_component_seconds_total{holder=\"retention\",component=\"cpu\"} 0.904
kimmy_write_lock_held_component_seconds_total{holder=\"retention\",component=\"off_cpu\"} 0.905
kimmy_write_lock_held_component_seconds_total{holder=\"expiry\",component=\"read\"} 1.001
kimmy_write_lock_held_component_seconds_total{holder=\"expiry\",component=\"write\"} 1.002
kimmy_write_lock_held_component_seconds_total{holder=\"expiry\",component=\"sync\"} 1.003
kimmy_write_lock_held_component_seconds_total{holder=\"expiry\",component=\"cpu\"} 1.004
kimmy_write_lock_held_component_seconds_total{holder=\"expiry\",component=\"off_cpu\"} 1.005
kimmy_write_lock_held_component_seconds_total{holder=\"embedding\",component=\"read\"} 1.101
kimmy_write_lock_held_component_seconds_total{holder=\"embedding\",component=\"write\"} 1.102
kimmy_write_lock_held_component_seconds_total{holder=\"embedding\",component=\"sync\"} 1.103
kimmy_write_lock_held_component_seconds_total{holder=\"embedding\",component=\"cpu\"} 1.104
kimmy_write_lock_held_component_seconds_total{holder=\"embedding\",component=\"off_cpu\"} 1.105
kimmy_write_lock_held_component_seconds_total{holder=\"durability\",component=\"read\"} 1.201
kimmy_write_lock_held_component_seconds_total{holder=\"durability\",component=\"write\"} 1.202
kimmy_write_lock_held_component_seconds_total{holder=\"durability\",component=\"sync\"} 1.203
kimmy_write_lock_held_component_seconds_total{holder=\"durability\",component=\"cpu\"} 1.204
kimmy_write_lock_held_component_seconds_total{holder=\"durability\",component=\"off_cpu\"} 1.205
kimmy_write_lock_held_component_seconds_total{holder=\"rewind\",component=\"read\"} 1.301
kimmy_write_lock_held_component_seconds_total{holder=\"rewind\",component=\"write\"} 1.302
kimmy_write_lock_held_component_seconds_total{holder=\"rewind\",component=\"sync\"} 1.303
kimmy_write_lock_held_component_seconds_total{holder=\"rewind\",component=\"cpu\"} 1.304
kimmy_write_lock_held_component_seconds_total{holder=\"rewind\",component=\"off_cpu\"} 1.305
kimmy_write_lock_held_component_seconds_total{holder=\"violations\",component=\"read\"} 1.401
kimmy_write_lock_held_component_seconds_total{holder=\"violations\",component=\"write\"} 1.402
kimmy_write_lock_held_component_seconds_total{holder=\"violations\",component=\"sync\"} 1.403
kimmy_write_lock_held_component_seconds_total{holder=\"violations\",component=\"cpu\"} 1.404
kimmy_write_lock_held_component_seconds_total{holder=\"violations\",component=\"off_cpu\"} 1.405
kimmy_write_lock_held_component_seconds_total{holder=\"summary\",component=\"read\"} 1.501
kimmy_write_lock_held_component_seconds_total{holder=\"summary\",component=\"write\"} 1.502
kimmy_write_lock_held_component_seconds_total{holder=\"summary\",component=\"sync\"} 1.503
kimmy_write_lock_held_component_seconds_total{holder=\"summary\",component=\"cpu\"} 1.504
kimmy_write_lock_held_component_seconds_total{holder=\"summary\",component=\"off_cpu\"} 1.505
# HELP kimmy_write_lock_held_phase_seconds_total Seconds holds of the storage writer spent, by holder and by where in the transaction. work: from taking the writer to asking to commit, the whole hold of one that aborted. counts: writing the collections' live document counts, once per transaction. commit: the append to the commit log and the storage engine's commit, to letting go. The three add up to kimmy_write_lock_held_seconds_sum.
# TYPE kimmy_write_lock_held_phase_seconds_total counter
kimmy_write_lock_held_phase_seconds_total{holder=\"write\",phase=\"work\"} 0.111
kimmy_write_lock_held_phase_seconds_total{holder=\"write\",phase=\"counts\"} 0.112
kimmy_write_lock_held_phase_seconds_total{holder=\"write\",phase=\"commit\"} 0.113
kimmy_write_lock_held_phase_seconds_total{holder=\"bulk\",phase=\"work\"} 0.211
kimmy_write_lock_held_phase_seconds_total{holder=\"bulk\",phase=\"counts\"} 0.212
kimmy_write_lock_held_phase_seconds_total{holder=\"bulk\",phase=\"commit\"} 0.213
kimmy_write_lock_held_phase_seconds_total{holder=\"ddl\",phase=\"work\"} 0.311
kimmy_write_lock_held_phase_seconds_total{holder=\"ddl\",phase=\"counts\"} 0.312
kimmy_write_lock_held_phase_seconds_total{holder=\"ddl\",phase=\"commit\"} 0.313
kimmy_write_lock_held_phase_seconds_total{holder=\"index_build\",phase=\"work\"} 0.411
kimmy_write_lock_held_phase_seconds_total{holder=\"index_build\",phase=\"counts\"} 0.412
kimmy_write_lock_held_phase_seconds_total{holder=\"index_build\",phase=\"commit\"} 0.413
kimmy_write_lock_held_phase_seconds_total{holder=\"index_drop\",phase=\"work\"} 0.511
kimmy_write_lock_held_phase_seconds_total{holder=\"index_drop\",phase=\"counts\"} 0.512
kimmy_write_lock_held_phase_seconds_total{holder=\"index_drop\",phase=\"commit\"} 0.513
kimmy_write_lock_held_phase_seconds_total{holder=\"drop\",phase=\"work\"} 0.611
kimmy_write_lock_held_phase_seconds_total{holder=\"drop\",phase=\"counts\"} 0.612
kimmy_write_lock_held_phase_seconds_total{holder=\"drop\",phase=\"commit\"} 0.613
kimmy_write_lock_held_phase_seconds_total{holder=\"replication\",phase=\"work\"} 0.711
kimmy_write_lock_held_phase_seconds_total{holder=\"replication\",phase=\"counts\"} 0.712
kimmy_write_lock_held_phase_seconds_total{holder=\"replication\",phase=\"commit\"} 0.713
kimmy_write_lock_held_phase_seconds_total{holder=\"repair\",phase=\"work\"} 0.811
kimmy_write_lock_held_phase_seconds_total{holder=\"repair\",phase=\"counts\"} 0.812
kimmy_write_lock_held_phase_seconds_total{holder=\"repair\",phase=\"commit\"} 0.813
kimmy_write_lock_held_phase_seconds_total{holder=\"retention\",phase=\"work\"} 0.911
kimmy_write_lock_held_phase_seconds_total{holder=\"retention\",phase=\"counts\"} 0.912
kimmy_write_lock_held_phase_seconds_total{holder=\"retention\",phase=\"commit\"} 0.913
kimmy_write_lock_held_phase_seconds_total{holder=\"expiry\",phase=\"work\"} 1.011
kimmy_write_lock_held_phase_seconds_total{holder=\"expiry\",phase=\"counts\"} 1.012
kimmy_write_lock_held_phase_seconds_total{holder=\"expiry\",phase=\"commit\"} 1.013
kimmy_write_lock_held_phase_seconds_total{holder=\"embedding\",phase=\"work\"} 1.111
kimmy_write_lock_held_phase_seconds_total{holder=\"embedding\",phase=\"counts\"} 1.112
kimmy_write_lock_held_phase_seconds_total{holder=\"embedding\",phase=\"commit\"} 1.113
kimmy_write_lock_held_phase_seconds_total{holder=\"durability\",phase=\"work\"} 1.211
kimmy_write_lock_held_phase_seconds_total{holder=\"durability\",phase=\"counts\"} 1.212
kimmy_write_lock_held_phase_seconds_total{holder=\"durability\",phase=\"commit\"} 1.213
kimmy_write_lock_held_phase_seconds_total{holder=\"rewind\",phase=\"work\"} 1.311
kimmy_write_lock_held_phase_seconds_total{holder=\"rewind\",phase=\"counts\"} 1.312
kimmy_write_lock_held_phase_seconds_total{holder=\"rewind\",phase=\"commit\"} 1.313
kimmy_write_lock_held_phase_seconds_total{holder=\"violations\",phase=\"work\"} 1.411
kimmy_write_lock_held_phase_seconds_total{holder=\"violations\",phase=\"counts\"} 1.412
kimmy_write_lock_held_phase_seconds_total{holder=\"violations\",phase=\"commit\"} 1.413
kimmy_write_lock_held_phase_seconds_total{holder=\"summary\",phase=\"work\"} 1.511
kimmy_write_lock_held_phase_seconds_total{holder=\"summary\",phase=\"counts\"} 1.512
kimmy_write_lock_held_phase_seconds_total{holder=\"summary\",phase=\"commit\"} 1.513
# HELP kimmy_write_lock_held_io_bytes_total Bytes holds of the storage writer read from and wrote to the database file, by holder; what is appended to the commit log is not in it. Beside the read and write components: more bytes is more pages, and the same bytes in more seconds is slower pages.
# TYPE kimmy_write_lock_held_io_bytes_total counter
kimmy_write_lock_held_io_bytes_total{holder=\"write\",io=\"read\"} 1001
kimmy_write_lock_held_io_bytes_total{holder=\"write\",io=\"write\"} 1002
kimmy_write_lock_held_io_bytes_total{holder=\"bulk\",io=\"read\"} 2001
kimmy_write_lock_held_io_bytes_total{holder=\"bulk\",io=\"write\"} 2002
kimmy_write_lock_held_io_bytes_total{holder=\"ddl\",io=\"read\"} 3001
kimmy_write_lock_held_io_bytes_total{holder=\"ddl\",io=\"write\"} 3002
kimmy_write_lock_held_io_bytes_total{holder=\"index_build\",io=\"read\"} 4001
kimmy_write_lock_held_io_bytes_total{holder=\"index_build\",io=\"write\"} 4002
kimmy_write_lock_held_io_bytes_total{holder=\"index_drop\",io=\"read\"} 5001
kimmy_write_lock_held_io_bytes_total{holder=\"index_drop\",io=\"write\"} 5002
kimmy_write_lock_held_io_bytes_total{holder=\"drop\",io=\"read\"} 6001
kimmy_write_lock_held_io_bytes_total{holder=\"drop\",io=\"write\"} 6002
kimmy_write_lock_held_io_bytes_total{holder=\"replication\",io=\"read\"} 7001
kimmy_write_lock_held_io_bytes_total{holder=\"replication\",io=\"write\"} 7002
kimmy_write_lock_held_io_bytes_total{holder=\"repair\",io=\"read\"} 8001
kimmy_write_lock_held_io_bytes_total{holder=\"repair\",io=\"write\"} 8002
kimmy_write_lock_held_io_bytes_total{holder=\"retention\",io=\"read\"} 9001
kimmy_write_lock_held_io_bytes_total{holder=\"retention\",io=\"write\"} 9002
kimmy_write_lock_held_io_bytes_total{holder=\"expiry\",io=\"read\"} 10001
kimmy_write_lock_held_io_bytes_total{holder=\"expiry\",io=\"write\"} 10002
kimmy_write_lock_held_io_bytes_total{holder=\"embedding\",io=\"read\"} 11001
kimmy_write_lock_held_io_bytes_total{holder=\"embedding\",io=\"write\"} 11002
kimmy_write_lock_held_io_bytes_total{holder=\"durability\",io=\"read\"} 12001
kimmy_write_lock_held_io_bytes_total{holder=\"durability\",io=\"write\"} 12002
kimmy_write_lock_held_io_bytes_total{holder=\"rewind\",io=\"read\"} 13001
kimmy_write_lock_held_io_bytes_total{holder=\"rewind\",io=\"write\"} 13002
kimmy_write_lock_held_io_bytes_total{holder=\"violations\",io=\"read\"} 14001
kimmy_write_lock_held_io_bytes_total{holder=\"violations\",io=\"write\"} 14002
kimmy_write_lock_held_io_bytes_total{holder=\"summary\",io=\"read\"} 15001
kimmy_write_lock_held_io_bytes_total{holder=\"summary\",io=\"write\"} 15002
# HELP kimmy_write_lock_held_write_estimated_seconds_total Seconds of page writes, inside holds of the storage writer, whose CPU time was estimated from a sample rather than read. The most by which cpu and off_cpu in kimmy_write_lock_held_component_seconds_total can be misattributed between each other, in either direction; 0 for a hold of 32 page writes or fewer, which is measured exactly.
# TYPE kimmy_write_lock_held_write_estimated_seconds_total counter
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"write\"} 0.121
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"bulk\"} 0.221
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"ddl\"} 0.321
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"index_build\"} 0.421
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"index_drop\"} 0.521
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"drop\"} 0.621
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"replication\"} 0.721
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"repair\"} 0.821
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"retention\"} 0.921
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"expiry\"} 1.021
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"embedding\"} 1.121
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"durability\"} 1.221
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"rewind\"} 1.321
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"violations\"} 1.421
kimmy_write_lock_held_write_estimated_seconds_total{holder=\"summary\"} 1.521
# HELP kimmy_write_lock_held_overcounted_total Holds of the storage writer whose measured components came to more than the hold, past the clocks' tolerance: something was counted twice. Should read 0; it cannot see a component that was missed, which lands in off_cpu instead.
# TYPE kimmy_write_lock_held_overcounted_total counter
kimmy_write_lock_held_overcounted_total{holder=\"write\"} 61
kimmy_write_lock_held_overcounted_total{holder=\"bulk\"} 62
kimmy_write_lock_held_overcounted_total{holder=\"ddl\"} 63
kimmy_write_lock_held_overcounted_total{holder=\"index_build\"} 64
kimmy_write_lock_held_overcounted_total{holder=\"index_drop\"} 65
kimmy_write_lock_held_overcounted_total{holder=\"drop\"} 66
kimmy_write_lock_held_overcounted_total{holder=\"replication\"} 67
kimmy_write_lock_held_overcounted_total{holder=\"repair\"} 68
kimmy_write_lock_held_overcounted_total{holder=\"retention\"} 69
kimmy_write_lock_held_overcounted_total{holder=\"expiry\"} 70
kimmy_write_lock_held_overcounted_total{holder=\"embedding\"} 71
kimmy_write_lock_held_overcounted_total{holder=\"durability\"} 72
kimmy_write_lock_held_overcounted_total{holder=\"rewind\"} 73
kimmy_write_lock_held_overcounted_total{holder=\"violations\"} 74
kimmy_write_lock_held_overcounted_total{holder=\"summary\"} 75
# HELP kimmy_write_lock_held_cpu_unmeasured_total Holds of the storage writer, of any holder, whose thread CPU time could not be read, so they are not in the cpu and off_cpu components. Rises on every hold on a platform without a per-thread CPU clock; 0 on Linux and macOS.
# TYPE kimmy_write_lock_held_cpu_unmeasured_total counter
kimmy_write_lock_held_cpu_unmeasured_total 99
# HELP kimmy_storage_bytes Size of the database file on disk. The commit log beside it (kimmy_commit_log_size_bytes) is not in it.
# TYPE kimmy_storage_bytes gauge
kimmy_storage_bytes 47
# HELP kimmy_storage_cache_max_bytes The size of the page cache this store was opened with, in bytes: storage.cache_bytes where it is set, else an eighth of the memory the process may use and at least 256 MiB.
# TYPE kimmy_storage_cache_max_bytes gauge
kimmy_storage_cache_max_bytes 9105
# HELP kimmy_store_repairs_total What this process had to repair when it opened a store that was not closed: rolled_back=\"false\" kept every commit, and applied from the commit log those that only the log had; rolled_back=\"true\" found a last commit that was not whole, which nobody was told had succeeded unless the disk lost or damaged it, and discarded it. At most one per process. A repair after a clean shutdown means a damaged store.
# TYPE kimmy_store_repairs_total counter
kimmy_store_repairs_total{rolled_back=\"false\"} 1401
kimmy_store_repairs_total{rolled_back=\"true\"} 1402
# HELP kimmy_oplog_entries Entries in the oplog now, read from the count the table keeps. What an open that walks the oplog reads, with their bytes.
# TYPE kimmy_oplog_entries gauge
kimmy_oplog_entries 1301
# HELP kimmy_epoch_origins Origins (node and epoch) in this member's own version vector.
# TYPE kimmy_epoch_origins gauge
kimmy_epoch_origins 1305
# HELP kimmy_oplog_verified_entries Oplog entries read by the walk that last verified the version vector, at an open or a rewind. 0 with no record, and then the next open walks.
# TYPE kimmy_oplog_verified_entries gauge
kimmy_oplog_verified_entries 1302
# HELP kimmy_oplog_verified_logical_bytes Key and value bytes that walk read: logical bytes, not bytes of the file. 0 with no record.
# TYPE kimmy_oplog_verified_logical_bytes gauge
kimmy_oplog_verified_logical_bytes 1303
# HELP kimmy_oplog_verified_walk_seconds How long that walk took. 0 with no record.
# TYPE kimmy_oplog_verified_walk_seconds gauge
kimmy_oplog_verified_walk_seconds 1.304
# HELP kimmy_vector_index_cache_bytes Estimated bytes of HNSW graphs and packed vectors held in memory across vector collections, those being read or packed now among them. Bounded by vector.index_cache.max_bytes; a graph larger than the whole budget is held anyway.
# TYPE kimmy_vector_index_cache_bytes gauge
kimmy_vector_index_cache_bytes 48
# HELP kimmy_vector_index_cache_max_bytes The bound of the HNSW graphs and packed vectors held in memory, in bytes: vector.index_cache.max_bytes where it is set, else an eighth of the memory the process may use and at least 512 MiB. 0 is no bound.
# TYPE kimmy_vector_index_cache_max_bytes gauge
kimmy_vector_index_cache_max_bytes 9106
# HELP kimmy_vector_graphs_stale HNSW graphs served while they are rebuilt: adopted from a snapshot that was behind the store, or from one a previous process saved and a builder has not yet judged. Rises at the first start of 0.52.0 with the collections searched and falls as the rebuilds land; a graph evicted meanwhile is counted by kimmy_vector_graph_builds_pending.
# TYPE kimmy_vector_graphs_stale gauge
kimmy_vector_graphs_stale 1501
# HELP kimmy_vector_graph_builds_pending HNSW builds queued or running, one per collection: what kimmy_vector_graphs_stale counts and also a collection with no graph at all, answered by exact scans until its build lands, and an adopted graph evicted while its rebuild waited. Roll the next member once both read 0.
# TYPE kimmy_vector_graph_builds_pending gauge
kimmy_vector_graph_builds_pending 1503
# HELP kimmy_vector_graph_unreached_sample The highest score among the HNSW graphs this process built and holds: of the 128 stored vectors each build asks to find themselves, how many did not at the build check's search effort. 8 or more is logged as a warning; every vector is linked, so it is a collection that is hard to search, not one that lost data.
# TYPE kimmy_vector_graph_unreached_sample gauge
kimmy_vector_graph_unreached_sample 1502
# HELP kimmy_process_resident_bytes Resident memory of this process as the kernel reports it (VmRSS in /proc/self/status) - the figure a container memory limit is enforced against. Holds storage.cache_bytes, the HNSW graphs, and whatever heap the allocator keeps for reuse after a burst, which is why it does not follow the two byte gauges above down. 0 where /proc is not available.
# TYPE kimmy_process_resident_bytes gauge
kimmy_process_resident_bytes 49
# HELP kimmy_process_resident_peak_bytes The most resident memory this process has had at any moment since it started, as this process has seen it (the kernel's VmHWM, and every VmRSS read, whichever is larger) - what a container limit was reached by, readable after the current figure has come back down. 0 where /proc is not available.
# TYPE kimmy_process_resident_peak_bytes gauge
kimmy_process_resident_peak_bytes 50
# HELP kimmy_up Always 1; presence indicates the node is serving.
# TYPE kimmy_up gauge
kimmy_up 1
# HELP kimmy_uptime_seconds Seconds since this process started serving.
# TYPE kimmy_uptime_seconds gauge
kimmy_uptime_seconds 0
# HELP kimmy_task_retries_total Times a supervised background task retried its work in place after a transient failure, by task. A task whose count rises while nothing else changes is retrying for ever: alive, and doing no work. For the embedding worker, read it beside kimmy_task_progress_age_seconds, which rises through a retry that never succeeds.
# TYPE kimmy_task_retries_total counter
kimmy_task_retries_total{task=\"cert_reloader\"} 0
kimmy_task_retries_total{task=\"drop_purger\"} 0
kimmy_task_retries_total{task=\"embedding_worker\"} 0
kimmy_task_retries_total{task=\"jwks_refresher\"} 0
kimmy_task_retries_total{task=\"membership\"} 0
kimmy_task_retries_total{task=\"membership_alone_announce\"} 0
kimmy_task_retries_total{task=\"membership_announce\"} 0
kimmy_task_retries_total{task=\"membership_inbound\"} 0
kimmy_task_retries_total{task=\"membership_timer\"} 0
kimmy_task_retries_total{task=\"replication\"} 0
kimmy_task_retries_total{task=\"replication_server\"} 0
kimmy_task_retries_total{task=\"retention_collector\"} 0
kimmy_task_retries_total{task=\"session_invalidator\"} 0
kimmy_task_retries_total{task=\"stage_abandoner\"} 0
kimmy_task_retries_total{task=\"stall_probe\"} 0
kimmy_task_retries_total{task=\"summary_worker\"} 0
kimmy_task_retries_total{task=\"ttl_expiry\"} 0
kimmy_task_retries_total{task=\"vector_index_invalidator\"} 0
kimmy_task_retries_total{task=\"webhook_dispatcher\"} 0
# HELP kimmy_task_progress_age_seconds Seconds since a background writer last completed its work, computed when this page is read: a completed replication round, a stall-probe wake, a dispatcher pass, an embedding flush or idle turn. Since the process started before the first, never 0. Alert on this, and read the gauges a writer sets only while its age is fresh: a dead, stuck or retrying writer leaves them at their last value. A writer this node does not run has no row.
# TYPE kimmy_task_progress_age_seconds gauge
kimmy_task_progress_age_seconds{task=\"drop_purger\"} 89
kimmy_task_progress_age_seconds{task=\"embedding_worker\"} 87
kimmy_task_progress_age_seconds{task=\"replication\"} 81
kimmy_task_progress_age_seconds{task=\"stall_probe\"} 83
kimmy_task_progress_age_seconds{task=\"summary_worker\"} 88
kimmy_task_progress_age_seconds{task=\"ttl_expiry\"} 99
kimmy_task_progress_age_seconds{task=\"webhook_dispatcher\"} 85
kimmy_task_progress_age_seconds{task=\"yield_evaluator\"} 99
# HELP kimmy_runtime_stall_seconds Worst delay a 250 ms timer on the async runtime saw since the last scrape. Above a few tens of milliseconds, something blocked a worker thread - the storage lock or an fsync - and peers may have marked this node down.
# TYPE kimmy_runtime_stall_seconds gauge
kimmy_runtime_stall_seconds 0
# HELP kimmy_requests_total HTTP requests handled.
# TYPE kimmy_requests_total counter
kimmy_requests_total 10
# HELP kimmy_responses_total HTTP responses by status class.
# TYPE kimmy_responses_total counter
kimmy_responses_total{class=\"2xx\"} 2
kimmy_responses_total{class=\"4xx\"} 3
kimmy_responses_total{class=\"5xx\"} 4
# HELP kimmy_api_refused_total API refusals answered to a client, by code: `stage_collection` (400: a schema change addressed to a hidden staging copy of a replacing `$out`), `swap_in_progress` (503: a write or a vector change to a name whose replacing `$out` is in flight on this member; retry) and `clock_ahead` (503: a schema change refused because this member's own stamps would be refused by the rest of the cluster; retry on another member). Counted where the answer leaves this member, over HTTP and over MCP, so an error that was built and never answered does not count. Every other refusal is not counted here. This member's own count: not part of any state, and not replicated.
# TYPE kimmy_api_refused_total counter
kimmy_api_refused_total{code=\"stage_collection\"} 120
kimmy_api_refused_total{code=\"swap_in_progress\"} 121
kimmy_api_refused_total{code=\"clock_ahead\"} 122
# HELP kimmy_authz_denied_total Operations refused by RBAC.
# TYPE kimmy_authz_denied_total counter
kimmy_authz_denied_total 1
# HELP kimmy_auth_failures_total Rejected credentials and tokens.
# TYPE kimmy_auth_failures_total counter
kimmy_auth_failures_total 1
# HELP kimmy_rate_limited_total Requests refused by a rate limit.
# TYPE kimmy_rate_limited_total counter
kimmy_rate_limited_total 1
# HELP kimmy_rate_limited_principal_total Authenticated requests refused by the per-principal rate limit. Also counted in kimmy_rate_limited_total; the difference is the login limiter.
# TYPE kimmy_rate_limited_principal_total counter
kimmy_rate_limited_principal_total 5
# HELP kimmy_backups_total Backups served.
# TYPE kimmy_backups_total counter
kimmy_backups_total 1
# HELP kimmy_ttl_expired_total Documents deleted by a TTL index.
# TYPE kimmy_ttl_expired_total counter
kimmy_ttl_expired_total 11
# HELP kimmy_ttl_skipped_total Expiry candidates refused because the document was refreshed before the delete.
# TYPE kimmy_ttl_skipped_total counter
kimmy_ttl_skipped_total 12
# HELP kimmy_ttl_skipped_filter_total Expiry candidates a TTL index held that its partial filter, evaluated as find evaluates it, did not select when the delete re-read the document, and were not deleted. A document moved out of the filter while the pass ran, or one the index should never have held. Should fall to near zero once partial-index membership agrees with the filter; until then each one is a document expiry used to delete.
# TYPE kimmy_ttl_skipped_filter_total counter
kimmy_ttl_skipped_filter_total 93
# HELP kimmy_index_unkeyed_total Documents stored under an index that could not key them - arrays at two of a compound index's paths, or more than 1000 keys - and are rechecked on every scan of that index instead. Each one is logged at warning naming the index and the document; the index listing reports how many stand under each index as `unkeyed`.
# TYPE kimmy_index_unkeyed_total counter
kimmy_index_unkeyed_total 26
# HELP kimmy_index_unkeyed_refusals_total Local writes and index creates refused with 400 because an index on this member could not key a document - arrays at two of a compound index's paths, or more than 1000 keys. Counted on the member that refused it, since start; a replicated write is never refused and counts in kimmy_index_unkeyed_total.
# TYPE kimmy_index_unkeyed_refusals_total counter
kimmy_index_unkeyed_refusals_total 27
# HELP kimmy_webhook_deliveries_total Webhook delivery attempts by outcome.
# TYPE kimmy_webhook_deliveries_total counter
kimmy_webhook_deliveries_total{outcome=\"delivered\"} 2
kimmy_webhook_deliveries_total{outcome=\"failed\"} 1
# HELP kimmy_webhook_events_total Change events pushed to endpoints.
# TYPE kimmy_webhook_events_total counter
kimmy_webhook_events_total 27
# HELP kimmy_webhook_dead_lettered_total Change events written to a dead-letter collection after reaching maxAttempts consecutive delivery failures.
# TYPE kimmy_webhook_dead_lettered_total counter
kimmy_webhook_dead_lettered_total 1511
# HELP kimmy_webhook_dropped_total Change events dropped after reaching maxAttempts consecutive delivery failures with no deadLetterCollection.
# TYPE kimmy_webhook_dropped_total counter
kimmy_webhook_dropped_total 1512
# HELP kimmy_webhook_subscriptions Registered subscriptions by state, counted from this node's registry when this page is read.
# TYPE kimmy_webhook_subscriptions gauge
kimmy_webhook_subscriptions{state=\"active\"} 15
kimmy_webhook_subscriptions{state=\"unreadable\"} 38
# HELP kimmy_webhook_subscriptions_stalled Active subscriptions this node delivers whose events are held up now, by cause, counted when this page is read; one can count under both.
# TYPE kimmy_webhook_subscriptions_stalled gauge
kimmy_webhook_subscriptions_stalled{cause=\"waiting\"} 1506
kimmy_webhook_subscriptions_stalled{cause=\"unreachable\"} 1507
# HELP kimmy_webhook_backlog_seconds Age of the oldest undelivered event, across subscriptions this node owns, as of the dispatcher's last pass; kimmy_task_progress_age_seconds says how old that is.
# TYPE kimmy_webhook_backlog_seconds gauge
kimmy_webhook_backlog_seconds 17
# HELP kimmy_durable_cursor_lag_seconds Maximum lag in seconds across active durable cursors on this member, to the millisecond: age of the oldest undelivered entry behind any non-invalidated durable cursor, bounded per scrape. 0 when no durable cursors exist or all are caught up.
# TYPE kimmy_durable_cursor_lag_seconds gauge
kimmy_durable_cursor_lag_seconds 4.25
# HELP kimmy_cluster_members Peers this node's SWIM membership currently considers alive, counted when this page is read. 0 with clustering off.
# TYPE kimmy_cluster_members gauge
kimmy_cluster_members 18
# HELP kimmy_replication_lag_seconds Seconds this node trails its peers, to the millisecond: the most over every peer of the age of the newest entry this node has witnessed from an origin that peer holds newer entries of. Computed when read, against this node's witnessed vector now and the vector each peer advertised at the start of its last round, successful or not, so a peer whose rounds keep failing still counts, and the reading grows with the clock until the entries arrive by any route. 0 once every peer's advertised entries are here; a peer membership no longer lists as live does not count. 0 when clustering is off.
# TYPE kimmy_replication_lag_seconds gauge
kimmy_replication_lag_seconds 19.25
# HELP kimmy_sync_failures_total Anti-entropy rounds against a peer that failed, any cause: unreachable, refused, or a batch this node could not apply. Rising with kimmy_replication_lag_seconds rising too is a peer whose rounds fail while it holds entries this node lacks.
# TYPE kimmy_sync_failures_total counter
kimmy_sync_failures_total 23
# HELP kimmy_sync_peers_backing_off Peers this node is currently backing off from after failed rounds. 0 when every peer answered its last round or clustering is off.
# TYPE kimmy_sync_peers_backing_off gauge
kimmy_sync_peers_backing_off 24
# HELP kimmy_sync_ddl_refused_total Replicated schema changes this node could not apply to its own data and skipped - an index its peers hold and it does not. Each one is logged at warning with the reason.
# TYPE kimmy_sync_ddl_refused_total counter
kimmy_sync_ddl_refused_total 25
# HELP kimmy_sync_ddl_declined_total Replicated index drops this node declined as older than the index standing under the name here, and had not already recorded. A drop applied when it was current leaves a tombstone, so a re-served window carrying it past the recreation it preceded is a replay and is not counted. What is counted is a drop this member has never seen - a member whose clock ran ahead when it created the index, which is now the only member still holding it; drop it directly on that member.
# TYPE kimmy_sync_ddl_declined_total counter
kimmy_sync_ddl_declined_total 36
# HELP kimmy_sync_ddl_applied_total Replicated schema changes this node applied, by how they arrived: pull, a window this node pulled from a peer; push, a window a peer pushed to confirm a change it made (ADR-140). Counted per entry applied, not per entry received: a refused, declined or skipped entry is not counted here, and neither is a replayed drop this node had already recorded or a change for a collection dropped here, which no outcome series counts. Nor is a change whose entry this node already held as sent, which is not applied again and whose append commits nothing (a kind's own writes are unchanged); it is counted in kimmy_sync_ddl_held_total. A burst of N index changes on one member should read about N on each other member, summed over both labels; compare the increase over a burst, not the total.
# TYPE kimmy_sync_ddl_applied_total counter
kimmy_sync_ddl_applied_total{via=\"pull\"} 89
kimmy_sync_ddl_applied_total{via=\"push\"} 97
# HELP kimmy_sync_ddl_held_total Replicated schema changes a window carried that this node already held, entry and all, by how they arrived: pull or push, as for kimmy_sync_ddl_applied_total. Not applied again: the append of the entry commits nothing, though a kind's own writes are unchanged (a drop of an index already gone still records its tombstone). Windows overlap by design - a pull that read this node's position before a push landed, a third member relaying what the origin pushed - and this is how much; for an index create it costs a read, not a commit.
# TYPE kimmy_sync_ddl_held_total counter
kimmy_sync_ddl_held_total{via=\"pull\"} 48
kimmy_sync_ddl_held_total{via=\"push\"} 58
# HELP kimmy_sync_serve_failures_total Replication connections a peer opened to this node that ended in an error on this side, by reason. io: reading or writing the connection failed mid-exchange. It is a lower bound for peers that gave up waiting: a peer that closes cleanly after this node answered is seen as an ordinary close, so the pushing side's kimmy_ddl_confirmations_total{outcome=\"failed\"} and {outcome=\"timeout\"} are the reliable signal for abandoned pushes. timeout: a bounded wait ran out mid-exchange: the handshake, a frame that began and stopped arriving, or an answer the peer stopped reading. malformed: a frame this node could not read or would not accept. local: this node's own storage failed answering the peer, a read to serve it or a write applying a window it pushed; a pushed entry this node cannot decode is malformed. unauthenticated: the peer failed the shared-secret proof, or hung up on reading this node's - a member with a different cluster_secret, or one shutting down or giving up mid-handshake, so a burst during a rolling restart is expected. fault: the peer reported a fault of its own; binding: the TLS session gave no channel binding. A kimmyd member produces neither once its handshake completes. release: this node refused the peer at the handshake because it runs another release (a different cluster protocol), so every member must run one. idle: the connection sent no request for the idle bound (300 s): a dialler that died without closing it, or one busy locally for longer (an index build), so an alert on timeout does not fire for it. A clean close between requests is not counted, and neither is a TLS handshake that never completes, which anything that can reach the port can cause. Each is also logged, naming the peer, at WARN, or at INFO for idle.
# TYPE kimmy_sync_serve_failures_total counter
kimmy_sync_serve_failures_total{reason=\"io\"} 140
kimmy_sync_serve_failures_total{reason=\"timeout\"} 141
kimmy_sync_serve_failures_total{reason=\"malformed\"} 142
kimmy_sync_serve_failures_total{reason=\"local\"} 143
kimmy_sync_serve_failures_total{reason=\"unauthenticated\"} 144
kimmy_sync_serve_failures_total{reason=\"fault\"} 145
kimmy_sync_serve_failures_total{reason=\"binding\"} 146
kimmy_sync_serve_failures_total{reason=\"release\"} 147
kimmy_sync_serve_failures_total{reason=\"idle\"} 148
# HELP kimmy_accept_errors_total Accept errors that were a listener's own, by listener: the process or host is out of file descriptors, buffers or memory, so new connections are refused until it clears. A client whose connection went away before it was accepted is not counted. cluster: the replication listener; http: the client-facing listener. Both back off after an error, and both are logged, so a steady rise on both at once is descriptor exhaustion for the whole process.
# TYPE kimmy_accept_errors_total counter
kimmy_accept_errors_total{listener=\"cluster\"} 150
kimmy_accept_errors_total{listener=\"http\"} 151
# HELP kimmy_ddl_confirmations_total Schema-change confirmations on a member, one per member per index create or drop this node made (ADR-140), by how each ended (ADR-191). confirmed: the member took the change and did not refuse it. refused: it could not apply it, or declined a drop older than the index it holds. The rest are pending, and anti-entropy carries the change: timeout, the request's deadline passed first; failed, the push errored or timed out; unreached, the member is more than a batch behind or below the retention horizon; purging, it is still purging a drop of the name; stopped_unknown, its batch stopped earlier at a collection it lacks; other_member, a different node answered at the address; task_ended, the push task panicked or was aborted; backoff, the member did not answer the last push and is not pushed to for a while; cancelled, the request went away before an answer, with its client. clock_refused, its batch stopped at a replicated entry whose clock is past its max_clock_skew_secs, and applies once the entry is due.
# TYPE kimmy_ddl_confirmations_total counter
kimmy_ddl_confirmations_total{outcome=\"confirmed\"} 120
kimmy_ddl_confirmations_total{outcome=\"refused\"} 121
kimmy_ddl_confirmations_total{outcome=\"timeout\"} 122
kimmy_ddl_confirmations_total{outcome=\"failed\"} 123
kimmy_ddl_confirmations_total{outcome=\"unreached\"} 124
kimmy_ddl_confirmations_total{outcome=\"purging\"} 125
kimmy_ddl_confirmations_total{outcome=\"stopped_unknown\"} 126
kimmy_ddl_confirmations_total{outcome=\"other_member\"} 127
kimmy_ddl_confirmations_total{outcome=\"task_ended\"} 128
kimmy_ddl_confirmations_total{outcome=\"backoff\"} 129
kimmy_ddl_confirmations_total{outcome=\"cancelled\"} 130
kimmy_ddl_confirmations_total{outcome=\"clock_refused\"} 131
# HELP kimmy_ddl_confirm_pushes_total Windows pushed to members to confirm schema changes (ADR-191). At most one is in flight per member, and each carries everything queued for it, so in a burst this rises far slower than kimmy_ddl_confirmations_total.
# TYPE kimmy_ddl_confirm_pushes_total counter
kimmy_ddl_confirm_pushes_total 137
# HELP kimmy_replay_total The restored-member replay (ADR-212): pages of a restored member's own writes that a peer holds, by way and result. inbound: a peer that contacted this member served them; outbound: this member asked on a connection it dialled. served: a page this member sent to a peer that asked; applied: a page carrying this member's own entries applied here (an empty page is not counted); refused: a page that was not what was asked for; ack_timeout: the acknowledgement did not come, so the contact ended (the ordinary pull and push happen at the next one); stalled: a page named a collection this member lacks or is purging and was not applied, which clears itself once an ordinary round brings the collection; kept_failed_local and kept_failed_entry: what was kept of a peer's replay behind a write of this member's own could not be applied, on this member's own storage or on what the entry is, once for each failed try, and it stays kept and is tried again. A restored member that rises on outbound but never on inbound cannot be dialled, which is the case inbound exists for.
# TYPE kimmy_replay_total counter
kimmy_replay_total{via=\"inbound\",result=\"served\"} 160
kimmy_replay_total{via=\"inbound\",result=\"applied\"} 161
kimmy_replay_total{via=\"inbound\",result=\"refused\"} 162
kimmy_replay_total{via=\"inbound\",result=\"ack_timeout\"} 163
kimmy_replay_total{via=\"inbound\",result=\"stalled\"} 164
kimmy_replay_total{via=\"inbound\",result=\"kept_failed_local\"} 165
kimmy_replay_total{via=\"inbound\",result=\"kept_failed_entry\"} 166
kimmy_replay_total{via=\"outbound\",result=\"served\"} 170
kimmy_replay_total{via=\"outbound\",result=\"applied\"} 171
kimmy_replay_total{via=\"outbound\",result=\"refused\"} 172
kimmy_replay_total{via=\"outbound\",result=\"ack_timeout\"} 173
kimmy_replay_total{via=\"outbound\",result=\"stalled\"} 174
kimmy_replay_total{via=\"outbound\",result=\"kept_failed_local\"} 175
kimmy_replay_total{via=\"outbound\",result=\"kept_failed_entry\"} 176
# HELP kimmy_sync_ddl_relogged_total Schema changes a snapshot restore appended to this node's oplog so that it can serve them onward. Not an error: 0 on a member that never caught up by snapshot, and one per index definition a snapshot restored where it did not already hold the entry.
# TYPE kimmy_sync_ddl_relogged_total counter
kimmy_sync_ddl_relogged_total 91
# HELP kimmy_sync_horizon_state_held_total Pulls this node refused because the window would have crossed history it holds only as the state a snapshot gave it, not because retention removed it (ADR-224). The member asking is told BeyondHorizon; it asks another member first and takes a snapshot only if none can serve it. Not an error: 0 on a member that never caught up by a whole-database snapshot, and a few after one while members behind its grant ask it first.
# TYPE kimmy_sync_horizon_state_held_total counter
kimmy_sync_horizon_state_held_total 92
# HELP kimmy_sync_unsendable_total Asks of a peer this node could not answer with what was asked for, because an oplog entry, or a document with its merge state on a page of a snapshot, is larger than a frame between members (ADR-311). The peer receives nothing more from this node until retention has removed the entry, or the document is deleted. The log names it. 0 in a healthy cluster: no write that would leave such an entry is accepted.
# TYPE kimmy_sync_unsendable_total counter
kimmy_sync_unsendable_total 93
# HELP kimmy_sync_divergent_collections Collections a periodic cross-member check currently finds disagreeing with a peer - held there and not here, held by both with a different document count, or (0.48.0) held by both with a different set of (id, stamp) pairs, which kimmy_sync_digest_divergent_collections attributes, or (0.49.0) held by both with different index or vector definitions, which kimmy_sync_definition_divergent_collections attributes; nothing repairs either - confirmed on two checks running. 0 on a converged cluster. Moves for a divergence that leaves every other sync series reading healthy, because nothing about it fails a round.
# TYPE kimmy_sync_divergent_collections gauge
kimmy_sync_divergent_collections 5
# HELP kimmy_sync_divergence_checks_total Contacts with a peer in which the cross-member divergence check above ran, and rounds that did not run it - completed with the pull truncated by the batch cap, or failed. kimmy_sync_divergent_collections reading 0 is evidence that the peers agree only while ran is rising; ran flat while skipped rises means nothing looked, which a bare 0 cannot say. A round that failed is counted in kimmy_sync_failures_total and here as skipped, so ran plus skipped is every round attempted.
# TYPE kimmy_sync_divergence_checks_total counter
kimmy_sync_divergence_checks_total{outcome=\"ran\"} 32
kimmy_sync_divergence_checks_total{outcome=\"skipped\"} 34
# HELP kimmy_sync_divergence_count_probes_total Checked contacts in which the document-count half of the check compared the probed collection's count against the peer's, and checked contacts in which it was deferred because one member was behind the other and still catching up. compared flat while ran rises means no document count has been compared against any peer, whatever the gauge reads. A member that is behind but whose position has not moved for 3 consecutive checked contacts and 60 seconds is compared regardless, so a member whose replication has stopped is not deferred for as long as it stays stopped.
# TYPE kimmy_sync_divergence_count_probes_total counter
kimmy_sync_divergence_count_probes_total{outcome=\"compared\"} 63
kimmy_sync_divergence_count_probes_total{outcome=\"deferred\"} 67
# HELP kimmy_sync_digest_divergent_collections Collections the cut digest currently finds disagreeing with a peer: the two members hold different (id, stamp) sets for them once what each had not yet processed is set aside, seen on two compared checks running. Also counted in kimmy_sync_divergent_collections, which this attributes. Repaired by the document repair unless cluster.divergence_repair is off (kimmy_sync_digest_repairs_total); a finding that stands after it is a divergence the repair does not change. Compare (id, stamp) of the collection on both members before wiping either (operations.md, The divergence check).
# TYPE kimmy_sync_digest_divergent_collections gauge
kimmy_sync_digest_divergent_collections 7
# HELP kimmy_sync_divergence_digest_probes_total Collections the cut digest looked at, by outcome. compared: both sides' digests were taken at one cut, with the keys either side had not yet processed set aside, and compared; the gauge reading 0 means the members agree only while this rises. unanswered: a checked contact whose peer returned no digest (a build before it). probed: a contact asked with the cut alone, to learn whether the peer answers digests. deferred, by reason: not compared, and none is silent. bare_tombstone: a tombstone no oplog entry stands behind sits above the cut on either side. horizon: the oplog above the cut cannot be read in full here. database_tombstone: a database drop is recorded for the collection's database and the cut does not yet cover it, or the collection is not newer than the drop. moved: a write landed between the plan and the comparison. uncovered_cap: more uncovered keys than a request or an answer carries. budget: the scan or the point reads that subtract uncovered keys spent their wall time or their bytes (expected when the tail is cold). busy: the peer was already answering a digest probe, counted once for each collection planned. incarnation: this side or the peer holds a drop tombstone for the collection that the cut does not yet cover, so a member may still hold the life it ended, or the collection is not newer than the drop. self_check_busy: a self-check was running or over its budget. error: this side failed to plan or to compare, and the contact went on without the digest. malformed: an entry of the peer's answer did not decode and was dropped. corrected: a mismatch was this node's own row drifting from its records, corrected and not reported. A collection busy on the peer that the contact's rotation does not name is not answered and not counted; the rotation names it another contact. Deferrals are reported, not graded; compared must be above 0 for each live pair.
# TYPE kimmy_sync_divergence_digest_probes_total counter
kimmy_sync_divergence_digest_probes_total{outcome=\"compared\"} 113
kimmy_sync_divergence_digest_probes_total{outcome=\"unanswered\"} 115
kimmy_sync_divergence_digest_probes_total{outcome=\"probed\"} 117
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"bare_tombstone\"} 122
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"horizon\"} 124
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"database_tombstone\"} 126
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"moved\"} 128
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"uncovered_cap\"} 130
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"budget\"} 132
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"busy\"} 134
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"incarnation\"} 136
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"self_check_busy\"} 138
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"error\"} 140
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"malformed\"} 142
kimmy_sync_divergence_digest_probes_total{outcome=\"deferred\",reason=\"corrected\"} 144
# HELP kimmy_sync_digest_drift_total Kept digest rows a self-check found disagreeing with the records they summarise, and corrected, since the process started. A healthy node reads 0; a rising value is a bug in the digest's maintenance and is logged at ERROR.
# TYPE kimmy_sync_digest_drift_total counter
kimmy_sync_digest_drift_total 9
# HELP kimmy_sync_digest_repairs_total Document repairs of a confirmed cut-digest finding, by outcome: the end of a repair, or the gate that refused to plan one. applied: a repair ran to its end; whether it worked is judged at the next compared digest and counted in kimmy_sync_digest_repair_judgements_total. too_large: the collection holds more live documents than cluster.repair_max_documents and is left to the operator. abandoned: three rounds in a row applied nothing. transient: a peer error, a stop, a drop, a whole-database pull taking the peer over, or a cancellation; changes nothing but the cooldown. skipped_count_repair: a count repair of the collection is queued, active or cooling. disabled: cluster.divergence_repair is off.
# TYPE kimmy_sync_digest_repairs_total counter
kimmy_sync_digest_repairs_total{outcome=\"applied\"} 202
kimmy_sync_digest_repairs_total{outcome=\"too_large\"} 204
kimmy_sync_digest_repairs_total{outcome=\"abandoned\"} 206
kimmy_sync_digest_repairs_total{outcome=\"transient\"} 208
kimmy_sync_digest_repairs_total{outcome=\"skipped_count_repair\"} 210
kimmy_sync_digest_repairs_total{outcome=\"disabled\"} 212
# HELP kimmy_sync_digest_repair_judgements_total What the loop guard made of a document repair, at the first compared digest after it ended. effective: the digests matched. ineffective: they differed, and the repair backs off (5 min, 15 min, 45 min, 2 h 15 min, 6 h). unjudged: no compared digest arrived within the deadline. recurring: the finding cleared and recurred more than three times in an hour and the collection was stopped, and an ERROR is logged.
# TYPE kimmy_sync_digest_repair_judgements_total counter
kimmy_sync_digest_repair_judgements_total{result=\"effective\"} 222
kimmy_sync_digest_repair_judgements_total{result=\"ineffective\"} 224
kimmy_sync_digest_repair_judgements_total{result=\"unjudged\"} 226
kimmy_sync_digest_repair_judgements_total{result=\"recurring\"} 228
# HELP kimmy_sync_digest_repair_rows_total Rows of the pages a document repair pulled, by result. applied: rows that won last-writer-wins and were written. created: young lost inserts written. left: live rows this member held nothing for and the repair did not write (the operator rule in operations.md decides). left_tombstone: tombstone rows this member held nothing for. superseded: rows that addressed a life this member has buried.
# TYPE kimmy_sync_digest_repair_rows_total counter
kimmy_sync_digest_repair_rows_total{result=\"applied\"} 242
kimmy_sync_digest_repair_rows_total{result=\"created\"} 244
kimmy_sync_digest_repair_rows_total{result=\"left\"} 246
kimmy_sync_digest_repair_rows_total{result=\"left_tombstone\"} 248
kimmy_sync_digest_repair_rows_total{result=\"superseded\"} 250
# HELP kimmy_sync_digest_repair_stopped_collections Collections whose document repair the loop guard has stopped for recurring (more than three clear-and-recur episodes in an hour). A stop lasts six hours or until the collection has had no confirmed finding for an hour.
# TYPE kimmy_sync_digest_repair_stopped_collections gauge
kimmy_sync_digest_repair_stopped_collections 32
# HELP kimmy_sync_divergence_repair_enabled 1 when cluster.divergence_repair is on, 0 when this member only detects.
# TYPE kimmy_sync_divergence_repair_enabled gauge
kimmy_sync_divergence_repair_enabled 1
# HELP kimmy_gc_tombstone_horizon_seconds The collected-through horizon, as a Unix time in seconds: the cutoff of the last retention pass that removed a tombstone, or this build's reset at open (a start after an upgrade, a rollback or a restore resets it to the start time). It moves only when a pass removes something, so a member that collects nothing holds it indefinitely; it is not now minus retention. A document repair writes a row only when the row is newer than the larger of this member's horizon and the sender's. A fast clock pins it ahead until real time passes it.
# TYPE kimmy_gc_tombstone_horizon_seconds gauge
kimmy_gc_tombstone_horizon_seconds 1700000002
# HELP kimmy_sync_definition_repairs_total Definition repairs of a confirmed definition finding, by outcome: the end of a repair, or the gate that refused to plan one. applied: the repair pulled the first page of the peer's snapshot of the collection and applied it; whether it worked is judged at the next compared definition digest (kimmy_sync_definition_repair_judgements_total), and what it did with each index is in kimmy_sync_definition_repair_indexes_total. too_large: the collection holds more live documents than cluster.repair_max_index_documents. abandoned: three rounds in a row applied nothing. transient: a peer error, a stop, a drop, a whole-database pull taking the peer over, or a cancellation. disabled: cluster.divergence_repair is off.
# TYPE kimmy_sync_definition_repairs_total counter
kimmy_sync_definition_repairs_total{outcome=\"applied\"} 262
kimmy_sync_definition_repairs_total{outcome=\"too_large\"} 264
kimmy_sync_definition_repairs_total{outcome=\"abandoned\"} 266
kimmy_sync_definition_repairs_total{outcome=\"transient\"} 268
kimmy_sync_definition_repairs_total{outcome=\"disabled\"} 272
# HELP kimmy_sync_definition_repair_judgements_total What the loop guard made of a definition repair, at the first compared definition digest after it ended. effective: the digests matched. ineffective: they differed. explained: this build refused a definition the repair applied, so a refusal hint covers the difference; not effective, and the finding stops being repaired. unjudged: no compared definition digest arrived within the deadline.
# TYPE kimmy_sync_definition_repair_judgements_total counter
kimmy_sync_definition_repair_judgements_total{result=\"effective\"} 282
kimmy_sync_definition_repair_judgements_total{result=\"ineffective\"} 284
kimmy_sync_definition_repair_judgements_total{result=\"explained\"} 286
kimmy_sync_definition_repair_judgements_total{result=\"unjudged\"} 288
# HELP kimmy_sync_definition_repair_indexes_total What a definition repair did with the indexes of the page it applied, by result. built: a plain index this member lacked was built. refused: this build cannot apply the definition (also counted in kimmy_sync_ddl_refused_total). rival: the name is held here under a different definition. unique, ttl: not built, because building a unique index can refuse documents and a TTL index deletes them. history: the index belongs to a life this member buried. tombstoned: this member dropped the index after it was made. ambiguous: the index is at or below the collected-through horizon, so a drop this member made may have been collected. gone: the collection is gone here. too_large: the collection holds more live documents than cluster.repair_max_index_documents.
# TYPE kimmy_sync_definition_repair_indexes_total counter
kimmy_sync_definition_repair_indexes_total{result=\"built\"} 302
kimmy_sync_definition_repair_indexes_total{result=\"refused\"} 304
kimmy_sync_definition_repair_indexes_total{result=\"rival\"} 306
kimmy_sync_definition_repair_indexes_total{result=\"unique\"} 308
kimmy_sync_definition_repair_indexes_total{result=\"ttl\"} 310
kimmy_sync_definition_repair_indexes_total{result=\"history\"} 312
kimmy_sync_definition_repair_indexes_total{result=\"tombstoned\"} 314
kimmy_sync_definition_repair_indexes_total{result=\"ambiguous\"} 316
kimmy_sync_definition_repair_indexes_total{result=\"gone\"} 318
kimmy_sync_definition_repair_indexes_total{result=\"too_large\"} 320
# HELP kimmy_sync_definition_divergent_collections Collections the definition digest currently finds disagreeing with a peer: the two members hold different index or vector definitions for them, seen on two compared checks running. Also counted in kimmy_sync_divergent_collections, which this attributes. Repaired by the definition repair unless cluster.divergence_repair is off (kimmy_sync_definition_repairs_total), for a missing plain index only; every other difference stands. Read the indexes of the collection on both members (GET /v1/db/{db}/coll/{coll}/indexes) and compare the definition the WARN names, including expireAfterSeconds and unique, before recreating anything (operations.md, The definition digest).
# TYPE kimmy_sync_definition_divergent_collections gauge
kimmy_sync_definition_divergent_collections 5
# HELP kimmy_sync_divergence_definition_probes_total Collections the definition digest looked at, by outcome. compared: both sides' digests of the collection's index and vector definitions were taken at one cut and compared; the gauge reading 0 means the members agree only while this rises. explained: the digests differed and a valid refusal hint on one side covers every differing definition, a refusal this member or the peer remembers (the hint outlives a restart; kimmy_sync_ddl_refused_total does not), so the difference is known; never counted as compared; read GET /v1/db/{db}/coll/{coll}/indexes on both members to see it. unanswered: a checked contact whose peer returned no definition digest (a build before it). deferred, by reason: not compared, and none is silent. incarnation: this side or the peer holds a drop tombstone for the collection that the cut does not yet cover, or the collection is not newer than the drop. database_tombstone: the same for the collection's database. definition_above_cut: an index or vector configuration of the collection was made or dropped above the cut, so it is in motion. horizon: the cut is below what retention removed, so no collection can be judged on either side. error: this side failed to compute or to compare, and the contact went on without it. malformed: an entry of the peer's answer did not decode, or carried a digest of the wrong width. format: the peer's answer is of another format of the digest (a roll across a change of what is hashed), so no collection is compared with it until both run the same. Deferrals are reported, not graded; compared must be above 0 for each live pair.
# TYPE kimmy_sync_divergence_definition_probes_total counter
kimmy_sync_divergence_definition_probes_total{outcome=\"compared\"} 143
kimmy_sync_divergence_definition_probes_total{outcome=\"explained\"} 145
kimmy_sync_divergence_definition_probes_total{outcome=\"unanswered\"} 147
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"incarnation\"} 152
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"database_tombstone\"} 154
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"definition_above_cut\"} 156
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"horizon\"} 158
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"error\"} 160
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"malformed\"} 162
kimmy_sync_divergence_definition_probes_total{outcome=\"deferred\",reason=\"format\"} 164
# HELP kimmy_sync_divergence_check_age_seconds Seconds since the last contact, with any peer, in which the cross-member divergence check ran, computed when this page is read. Before the first such contact, seconds since the process started, never 0; 0 on a node without clustering, so alert on it only where kimmy_task_progress_age_seconds has a replication row. Above a few multiples of cluster.sync_interval_secs, kimmy_sync_divergent_collections is holding a value nothing has re-examined, whether the rounds are failing or the loop itself is stuck - look at kimmy_sync_failures_total, kimmy_sync_peers_backing_off and kimmy_write_lock_wait_seconds.
# TYPE kimmy_sync_divergence_check_age_seconds gauge
kimmy_sync_divergence_check_age_seconds 71
# HELP kimmy_sync_entries_skipped_total Replicated entries a sync round left rather than took. unknown_collection: batches stopped at an entry for a collection this node has no record of - neither holding it nor a tombstone for it - because its creation was witnessed here without being applied, or has aged out of the peer's oplog; one per stopped batch, the window is re-served from the same place every round, and the round plans a snapshot from the peer to bring the collection. A collection dropped here is history instead and stops nothing. beyond_advertised: entries above the vector the peer advertised before serving the window, left for the next round, which asks for them from the right position; ordinary and rare on a busy cluster. A hole of either kind reads 0 on kimmy_replication_lag_seconds; this and kimmy_sync_divergent_collections are what move. purge_pending: batches stopped at a replicated creation, and snapshot pages that would create a collection, of a name whose earlier collection this node's drop purger is still removing (ADR-189); nothing is missing, so no snapshot is planned and a repair waiting on one is not abandoned, the window or page is asked for again from the same place until the purge is done, and nothing stamped after the creation is taken meanwhile, so kimmy_sync_divergence_check_age_seconds rises by design. clock_refused: batches stopped at an entry of a field collection, and snapshot pages stopped at a document, whose clock is more than max_clock_skew_secs ahead of this node's (U1); nothing is missing, so no repair is planned, nothing stamped after it is taken meanwhile, and the window or page is asked for again from the same place and applies once the entry is due; see kimmy_sync_clock_refused_total for the origin.
# TYPE kimmy_sync_entries_skipped_total counter
kimmy_sync_entries_skipped_total{reason=\"unknown_collection\"} 73
kimmy_sync_entries_skipped_total{reason=\"beyond_advertised\"} 75
kimmy_sync_entries_skipped_total{reason=\"purge_pending\"} 78
kimmy_sync_entries_skipped_total{reason=\"clock_refused\"} 82
# HELP kimmy_sync_clock_refused_total Replicated entries and snapshot documents of any collection this node refused until due because their clock is more than max_clock_skew_secs ahead of its own (U1), by the origin (node id) that sent them. One per stopped batch or page, counted once its commit is final; at most 64 origins are named and the rest are summed under origin=\"other\", because the label comes from a peer's stamp. A refused entry is neither applied nor witnessed and applies once it is due: a rising value names a member whose clock is ahead of this one by more than the bound, or a write from the future.
# TYPE kimmy_sync_clock_refused_total counter
kimmy_sync_clock_refused_total{origin=\"01010101010101010101010101010101\"} 94
kimmy_sync_clock_refused_total{origin=\"other\"} 95
# HELP kimmy_register_waiting_for_stage Replicated bindings of a swap's stage (`$out`, ADR-272) that stopped a sync batch because the stage's creation is not held here, by the origin (node id) that sent the binding. One per stopped batch, counted once its transaction aborted; at most 64 origins are named and the rest are summed under origin=\"other\". Nothing is lost: the batch stops at the binding, is asked for again from the same place, and goes on once the creation arrives, in the same round. A value that keeps rising for one origin names a member whose stage creation never reaches this node.
# TYPE kimmy_register_waiting_for_stage counter
kimmy_register_waiting_for_stage{origin=\"02020202020202020202020202020202\"} 96
kimmy_register_waiting_for_stage{origin=\"other\"} 97
# HELP kimmy_register_resolve_fallback_total Resolutions of a swapped name that found the stored visibility row stale or missing, and answered from the register's events instead: the row named a collection this member does not hold, the newest event in effect is not the one the row was decided against, or the name has events and no row. The answer is right and slower until the next settle pass rewrites the row. Expected to read 0 on every member, except one that took a name's events with no stage row to name them from (a fresh joiner of such a member), which counts one per resolve of the name until the name's next event: a value that rises otherwise names a transaction that changed what a name serves without running the pass for it. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_register_resolve_fallback_total counter
kimmy_register_resolve_fallback_total 8261
# HELP kimmy_snapshot_join_restarts_total Whole-database snapshots this member restarted from their first page. A snapshot's last page found a stage the sender buried after the first page read it, by an event the first page's grant does not cover, so the member held the stage partly filled and its own tests could not bury it; the last page was not applied and the snapshot asked again from page one, whose grant covers the event. A stage restarts a snapshot once, so the restarts of one snapshot are bounded by the stages the sender buries while it runs. Expected to read 0 on a quiet cluster; a value that keeps rising names a sender that swaps a name faster than a snapshot of it is read. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_snapshot_join_restarts_total counter
kimmy_snapshot_join_restarts_total 8262
# HELP kimmy_snapshot_listed_stages_left_total Stages a snapshot's last page listed as not alive at the sender that this member left standing, or holds none of, and did not restart the snapshot for: no event above the grant says why the sender buried them (a plain drop of a hidden collection, or a stage that already restarted this snapshot), and this member's own tests do not bury them. The snapshot completes; the stage row is kept, with no collection and no tombstone. Expected to read 0. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_snapshot_listed_stages_left_total counter
kimmy_snapshot_listed_stages_left_total 8263
# HELP kimmy_register_life_burials_total Standing lives the register buried, by the route that buried them (ADR-272 decision 6). A member that dropped a name, or met its drop, before it knew of a swap may make the name again; when the swap's stage, created below that drop, reaches it, the drop is the swap's, as it is on every member that knew of the swap first, and the life it made is buried with its documents. The route `seed` is the member meeting the stage after the drop (the drop it holds as a tombstone becomes a logical drop of the name over the life); the route `drop` is the member holding the stage first and meeting the drop after the life was made. Both are the loss the ADR names, lost and reported: the count and the warning that carries the drop's stamp and the life's creation are the report. A life made after a database's drop is never buried this way. Expected to read 0 on a cluster whose members all know of a swap before a client makes its name again; a value that rises names a name made again by a member the swap had not reached. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_register_life_burials_total counter
kimmy_register_life_burials_total{by=\"seed\"} 8264
kimmy_register_life_burials_total{by=\"drop\"} 8265
# HELP kimmy_register_hidden_creations_total Creations of a collection that this member took from a peer and whose name the register then hides: the name answers NOT FOUND here for the collection just made, because a drop of the name that is in effect here (a logical drop of a swapped name, or the drop a database drop writes beside it) is above it, while a member that did not meet the swap in this order serves the collection (ADR-272 decision 5). The disagreement does not heal by itself. It is counted where the creation is taken, with a warning that names the collection, the creation's stamp and the event that hides it; a collection made on this member is not counted, and a snapshot page cannot make one. Expected 0: a value above 0 is a member that answers NOT FOUND for a name another member serves.
# TYPE kimmy_register_hidden_creations_total counter
kimmy_register_hidden_creations_total 8267
# HELP kimmy_sync_reserved_names_refused_total Creations of a collection that this member refused because the name is one the atomic `$out` swap reserves and nothing makes it the swap's: a name that carries `.__stg.` and a creation with no stage's information, or one that carries `.__rc.` and no parseable recreation stamp. A client cannot make either name, so one that arrives, in a replicated entry or in a snapshot page's definition, is from a member whose own check was bypassed; it would stand as a hidden collection the register knows nothing of. It is refused where it arrives, with a warning that names the collection and where it came from, and what follows it in the window or the page goes on. Expected to read 0. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_sync_reserved_names_refused_total counter
kimmy_sync_reserved_names_refused_total 8266
# HELP kimmy_snapshot_documents_skipped_total Documents a snapshot page carried that this member skipped because it holds no collection for them and has no tombstone to say the collection is gone, by `within_grant`: `true` when the document's stamp is at or below the snapshot's grant (nothing will serve it again: a physical of a swapped name this member never held, or a vector shadow whose parent was buried, are the known cases), `false` when it is above the grant (the entries route serves it). The page still applies. Expected to read 0 on a join; a value that rises names a snapshot whose documents arrived without their collection. This member's own count. Not part of any state, and not replicated.
# TYPE kimmy_snapshot_documents_skipped_total counter
kimmy_snapshot_documents_skipped_total{within_grant=\"true\"} 8241
kimmy_snapshot_documents_skipped_total{within_grant=\"false\"} 8242
# HELP kimmy_snapshot_register_carry_bytes The size, in bytes, of this member's swap register carry, computed directly from its register tables (events in effect, stage rows, post-drop rows, and their names rows) on every member without waiting for a snapshot, and refreshed at start, on each retention pass and when a snapshot is built (a scrape reads the value last measured). The named budget is 63 MiB (about 180,000 swaps cluster-wide at about 365 bytes each). Warnings at a quarter and at half of that budget are each logged at most once an hour. A member cannot join by snapshot while the swap register's carry exceeds one page (63 MiB): the join is refused until the register is paged. This member's own measure, not part of any state and not replicated.
# TYPE kimmy_snapshot_register_carry_bytes gauge
kimmy_snapshot_register_carry_bytes 8251
# HELP kimmy_snapshot_pull_age_seconds Age in seconds of each held whole-database snapshot pull, from the commit of its first page, by peer. Present only while a whole-database pull is held; survives restart. An old pull whose age keeps rising is landing pages without completing.
# TYPE kimmy_snapshot_pull_age_seconds gauge
# HELP kimmy_clock_hlc_lead_seconds How far this member's logical clock leads its own physical clock, in whole seconds rounded up; 0 when it does not. A gauge, read at scrape. Replication cannot push it past max_clock_skew_secs, so a value above that is a member whose own clock ran ahead: every other member holds back its entries, and its schema changes and replacing $out requests are refused with 503 clock_ahead, until the lead is gone. Fix the clock; if the lead is long, wipe the member and rejoin it.
# TYPE kimmy_clock_hlc_lead_seconds gauge
kimmy_clock_hlc_lead_seconds 7001
# HELP kimmy_clock_own_stamps_refused_seconds How long, in whole seconds rounded up, a live peer is still known to refuse this member's entries because their clock is past that peer's max_clock_skew_secs, on this member's clock; 0 when none does. A gauge, read at scrape. It is set when a peer's answer to a push says it stopped at an entry of this member for its clock, and ends when a later push to that peer went through or the time passes. While it is above 0 this member's schema changes and replacing $out requests are refused with 503 clock_ahead. A peer whose clock is behind is the usual cause: check the clocks.
# TYPE kimmy_clock_own_stamps_refused_seconds gauge
kimmy_clock_own_stamps_refused_seconds 7002
# HELP kimmy_sync_held_marks_released_total Entries this node held as state - written by a snapshot page, a carried delete or a scoped repair, above the vector it advertises - that arrived in a sync window served contiguously from its position and were released: the mark removed and both vectors raised over the entry. One per entry, counted when the batch commits. The release path itself: the beyond_advertised reason of kimmy_sync_entries_skipped_total rises on a peer while these entries are held and also for the ordinary race, and only this tells the two apart.
# TYPE kimmy_sync_held_marks_released_total counter
kimmy_sync_held_marks_released_total 53
# HELP kimmy_sync_held_marks Entries this node holds as state rather than history - written by a snapshot page, a carried delete or a scoped repair above the vector it advertises - and still waiting to arrive in a sync window contiguous from its position, which releases them. A gauge, read at scrape. Non-zero is not a fault: a member caught up by snapshot holds entries until they arrive as history. Non-zero and not falling over many rounds is a member whose peers are not serving those entries, and each pull names them to its peers as spans until they are.
# TYPE kimmy_sync_held_marks gauge
kimmy_sync_held_marks 54
# HELP kimmy_sync_repair_rounds_total Sync rounds spent on the count half's repair against a peer (the document and definition repairs have their own series): re-serving its oplog from the earlier of the divergent collection's creation and its incarnation floor, or pulling its snapshot, after the divergence check confirmed a collection against it or a batch stopped at a collection this node lacks. Rising is a repair under way; it stops when the repair reaches the peer's tail.
# TYPE kimmy_sync_repair_rounds_total counter
kimmy_sync_repair_rounds_total 77
# HELP kimmy_sync_count_repair_outcomes_total Count-repair outcomes of special dispositions. hidden_physical_refused: count-repair fallbacks on a held hidden physical collection (stage or recreation) refused without sending a scoped snapshot; the finding stays in kimmy_sync_divergent_collections.
# TYPE kimmy_sync_count_repair_outcomes_total counter
kimmy_sync_count_repair_outcomes_total{result=\"hidden_physical_refused\"} 80
# HELP kimmy_sync_register_holes Distinct register physical collection ids that the existence half learned this member lacks while already covered past their creation, and still holds no record of. Expected 0; falls as soon as a record arrives by any route.
# TYPE kimmy_sync_register_holes gauge
kimmy_sync_register_holes 19
# HELP kimmy_sync_register_stops Pairs of (peer, collection id) whose replication currently stands stopped at an entry into a missing register physical created within this member's coverage. Expected 0; falls when a record arrives or when the peer leaves a non-empty member list.
# TYPE kimmy_sync_register_stops gauge
kimmy_sync_register_stops 21
# HELP kimmy_sync_register_answer_above_vector_total Scoped register physical answers whose creation stamp sat above this member's witnessed vector; counted apart and not remembered as a hole.
# TYPE kimmy_sync_register_answer_above_vector_total counter
kimmy_sync_register_answer_above_vector_total 82
# HELP kimmy_register_findings_total Confirmed register divergences found by the register detector, including confirmations that record state-held rows without queuing a repair because the peer held the fact parked.
# TYPE kimmy_register_findings_total counter
kimmy_register_findings_total 811
# HELP kimmy_register_repair_failed_total Pending register repairs that did not discharge on a whole-database pull, including the non-fault race where a collection is dropped between confirmation and the pull.
# TYPE kimmy_register_repair_failed_total counter
kimmy_register_repair_failed_total 822
# HELP kimmy_register_peer_lacks_total Register detector exchanges where the peer lacked a covered register fact that this member held; the peer runs its own detector.
# TYPE kimmy_register_peer_lacks_total counter
kimmy_register_peer_lacks_total 833
# HELP kimmy_register_not_compared_total Register detector exchanges whose drop part was not compared because the peer's tombstone horizon sat above the asked drop bound.
# TYPE kimmy_register_not_compared_total counter
kimmy_register_not_compared_total 844
# HELP kimmy_register_state_compared_total Databases whose applied register state hash was compared at an equal cut by the observe-only state check.
# TYPE kimmy_register_state_compared_total counter
kimmy_register_state_compared_total 855
# HELP kimmy_register_state_differs_total Databases whose applied register state hash differed at an equal cut in the observe-only state check on two comparisons in a row with one peer; a first difference is only a suspect. Expected 0; plans no repair.
# TYPE kimmy_register_state_differs_total counter
kimmy_register_state_differs_total 866
# HELP kimmy_register_state_skipped_busy_total State checks this member did not run because it was applying a change that can alter the applied register state (a window or batch holding a schema change, a snapshot pull including one a restart left part way through, or a local database drop) while it hashed, as asker or as answerer. Rising under schema-change load is expected; rising with nothing applying points at a snapshot pull left unfinished.
# TYPE kimmy_register_state_skipped_busy_total counter
kimmy_register_state_skipped_busy_total 8232
# HELP kimmy_sync_reset_ticks_total Sync ticks scheduled by a reset rather than by cluster.sync_interval_secs: the previous tick ended a peer's contact still draining and this one resumed it at once instead of waiting out the rest of the interval. Rising steadily, tick after tick, is a peer with a backlog deep enough to fill every tick's budget; it stops once that peer catches up or the contact instead hits the pull ceiling, which is never resumed this way.
# TYPE kimmy_sync_reset_ticks_total counter
kimmy_sync_reset_ticks_total 1
# HELP kimmy_cluster_push_notify_sent_total Best-effort push-notify wake-up hints sent to peers after local commits.
# TYPE kimmy_cluster_push_notify_sent_total counter
kimmy_cluster_push_notify_sent_total 138
# HELP kimmy_cluster_push_notify_coalesced_total Local commits or in-flight push-notify hints coalesced rather than sent individually.
# TYPE kimmy_cluster_push_notify_coalesced_total counter
kimmy_cluster_push_notify_coalesced_total 139
# HELP kimmy_cluster_push_notify_woke_pull_total Replication pull ticks woken early by an inbound Notify hint ahead of this member's witnessed watermark.
# TYPE kimmy_cluster_push_notify_woke_pull_total counter
kimmy_cluster_push_notify_woke_pull_total 140
# HELP kimmy_sync_pulled_entries_total Entries sync pulls carried from peers, whatever became of each - applied, superseded, a schema change or left for a later window. Divide the growth of kimmy_sync_pull_seconds_sum{phase=\"apply\"} by the growth of this for what applying one entry costs, whatever size the batches were.
# TYPE kimmy_sync_pulled_entries_total counter
kimmy_sync_pulled_entries_total 1105
# HELP kimmy_sync_entry_wait_ahead_total Sync pulls whose oldest entry this node lacked carried a timestamp later than this node's clock read when the batch arrived, so its wait could not be taken and is not in kimmy_sync_entry_wait_seconds. A peer's clock, or one its stamps witnessed, runs ahead of this node's; rising steadily is clock skew between members, and the wait histogram is under-reading by the pulls counted here.
# TYPE kimmy_sync_entry_wait_ahead_total counter
kimmy_sync_entry_wait_ahead_total 117
# HELP kimmy_sync_contacts_total Contacts with a peer in a sync tick, by how they ended. caught_up: the last pull did not come back truncated, so nothing more could be pulled at once. budget: a pull came back truncated and the next would not have fitted in what was left of cluster.sync_interval_secs, so a backlog was carried into the next tick. ceiling: truncated with time left, after the most pulls one contact may make. failed: a pull failed. budget rising is a backlog outliving a tick; kimmy_sync_pull_seconds says whether the tick's time went to the peer serving, to waiting for this node's writer, or to applying.
# TYPE kimmy_sync_contacts_total counter
kimmy_sync_contacts_total{ended=\"caught_up\"} 111
kimmy_sync_contacts_total{ended=\"budget\"} 112
kimmy_sync_contacts_total{ended=\"ceiling\"} 113
kimmy_sync_contacts_total{ended=\"failed\"} 114
# HELP kimmy_tls_reloads_total Certificate reload attempts by outcome. A failed reload leaves the certificate already in use serving.
# TYPE kimmy_tls_reloads_total counter
kimmy_tls_reloads_total{outcome=\"ok\"} 20
kimmy_tls_reloads_total{outcome=\"failed\"} 1
# HELP kimmy_jwks_refresh_total Attempts to refresh the OIDC provider's signing keys, by outcome. A failed refresh leaves the key set already in use verifying.
# TYPE kimmy_jwks_refresh_total counter
kimmy_jwks_refresh_total{outcome=\"ok\"} 22
kimmy_jwks_refresh_total{outcome=\"failed\"} 1
# HELP kimmy_embed_documents_total Documents whose vectors this node wrote.
# TYPE kimmy_embed_documents_total counter
kimmy_embed_documents_total 301
# HELP kimmy_embed_chunks_total Provider inputs embedded - the closest proxy for provider spend.
# TYPE kimmy_embed_chunks_total counter
kimmy_embed_chunks_total 302
# HELP kimmy_embed_deferred_total Foreign-written documents held for a later re-check.
# TYPE kimmy_embed_deferred_total counter
kimmy_embed_deferred_total 303
# HELP kimmy_embed_skipped_not_owned_total Documents dropped un-embedded because another node owns embedding - the duplicate provider calls this counts replacing is the 3x amplification measured in the August 2026 load test.
# TYPE kimmy_embed_skipped_not_owned_total counter
kimmy_embed_skipped_not_owned_total 304
# HELP kimmy_embed_skipped_no_shadow_total Documents and scans skipped because a collection is configured for vectors and its shadow collection is not on this node. Should read 0; rising means a configuration without the collection its vectors are stored in.
# TYPE kimmy_embed_skipped_no_shadow_total counter
kimmy_embed_skipped_no_shadow_total 305
# HELP kimmy_embed_removed_text_not_sent_total Embeddings the worker did not ask the provider for because the text was made from what a drop of the collection removed. The document gets a vector when what is stored of it is clean.
# TYPE kimmy_embed_removed_text_not_sent_total counter
kimmy_embed_removed_text_not_sent_total 307
# HELP kimmy_vector_source_refusals_total Vector chunks this member refused, from a client or a peer, because they were made from what a drop of their collection removed.
# TYPE kimmy_vector_source_refusals_total counter
kimmy_vector_source_refusals_total 8401
# HELP kimmy_vector_client_vectors_removed_total Documents whose client-written vectors this member removed because they were made from what a drop of the collection removed. Each has no vector until its client writes one again.
# TYPE kimmy_vector_client_vectors_removed_total counter
kimmy_vector_client_vectors_removed_total 8402
# HELP kimmy_vector_rows_aside Vector records this member holds aside: records from another member, of a document of merge policy field, that name a life of the document this member has not heard of, or that rank below the stored set and name a life it does not. Each is stored once its lives are heard of, refused and named, or collected. It can be non-zero at rest: where two lives of a document both stand, the lower set stays aside. It holds at most one set per list of lives of a document, and only until the winning set goes, a set naming both lives is stored, the lives end, or the collection goes.
# TYPE kimmy_vector_rows_aside gauge
kimmy_vector_rows_aside 8403
# HELP kimmy_vector_aside_total Vector records this member held aside, and what became of them: held when one went aside, stored when its lives were heard of and the door stored it, refused when it was refused and named, collected when it was removed without being stored, by the retention pass (its collection gone, history, or its lives never heard of) or by a drop's purge.
# TYPE kimmy_vector_aside_total counter
kimmy_vector_aside_total{outcome=\"held\"} 8404
kimmy_vector_aside_total{outcome=\"stored\"} 8405
kimmy_vector_aside_total{outcome=\"refused\"} 8406
kimmy_vector_aside_total{outcome=\"collected\"} 8407
# HELP kimmy_vector_aside_unreadable_total Rows of the vector side, records held aside or the documents that name them, that did not decode and were skipped, counted each time a read skips one, since start. Expected 0: a non-zero value means a damaged side row was skipped. The record it held is neither stored nor collected by time; a drop of its collection removes it. Each skip is logged at WARN.
# TYPE kimmy_vector_aside_unreadable_total counter
kimmy_vector_aside_unreadable_total 8408
# HELP kimmy_embed_failures_total Failed provider calls, including each retry, and calls whose endpoint lookup failed before any request was made. Climbing while embed_documents stays flat is a provider outage.
# TYPE kimmy_embed_failures_total counter
kimmy_embed_failures_total 306
# HELP kimmy_embed_provider_errors_total Provider calls that failed before a response, by what failed: connect (DNS, TCP, TLS), timeout, reset (the far side closed an open connection), other.
# TYPE kimmy_embed_provider_errors_total counter
kimmy_embed_provider_errors_total{kind=\"connect\"} 311
kimmy_embed_provider_errors_total{kind=\"timeout\"} 312
kimmy_embed_provider_errors_total{kind=\"reset\"} 313
kimmy_embed_provider_errors_total{kind=\"other\"} 314
# HELP kimmy_embed_provider_requests_total Embedding provider calls answered, documents and search queries alike - compare with the provider's own request count.
# TYPE kimmy_embed_provider_requests_total counter
kimmy_embed_provider_requests_total 0
# HELP kimmy_embed_provider_tokens_total Input tokens the embedding provider reported billing for - the number a metered provider's invoice is made of. Zero for providers that report none.
# TYPE kimmy_embed_provider_tokens_total counter
kimmy_embed_provider_tokens_total 0
# HELP kimmy_summary_provider_requests_total Completed outbound LLM chat-completion calls made by the summary worker.
# TYPE kimmy_summary_provider_requests_total counter
kimmy_summary_provider_requests_total 321
# HELP kimmy_summary_provider_input_tokens_total Prompt/input tokens reported by the summary LLM provider.
# TYPE kimmy_summary_provider_input_tokens_total counter
kimmy_summary_provider_input_tokens_total 322
# HELP kimmy_summary_provider_output_tokens_total Completion/output tokens reported by the summary LLM provider.
# TYPE kimmy_summary_provider_output_tokens_total counter
kimmy_summary_provider_output_tokens_total 323
# HELP kimmy_summary_updates_total Summary documents committed to shadow collections, by compaction kind: incremental or full.
# TYPE kimmy_summary_updates_total counter
kimmy_summary_updates_total{kind=\"incremental\"} 324
kimmy_summary_updates_total{kind=\"full\"} 325
# HELP kimmy_summary_deletes_total Summary documents deleted because their source group became empty.
# TYPE kimmy_summary_deletes_total counter
kimmy_summary_deletes_total 326
# HELP kimmy_summary_hierarchical_folds_total Invocations of bounded hierarchical tree folding when formatted inputs exceeded max_input_chars.
# TYPE kimmy_summary_hierarchical_folds_total counter
kimmy_summary_hierarchical_folds_total 327
# HELP kimmy_summary_failures_total Summary compaction failures classified as retryable or permanent.
# TYPE kimmy_summary_failures_total counter
kimmy_summary_failures_total{class=\"retryable\"} 328
kimmy_summary_failures_total{class=\"permanent\"} 329
# HELP kimmy_summary_provider_errors_total Outbound summary provider calls that failed before a response, by transport error kind: connect, timeout, reset, other.
# TYPE kimmy_summary_provider_errors_total counter
kimmy_summary_provider_errors_total{kind=\"connect\"} 330
kimmy_summary_provider_errors_total{kind=\"timeout\"} 331
kimmy_summary_provider_errors_total{kind=\"reset\"} 332
kimmy_summary_provider_errors_total{kind=\"other\"} 333
# HELP kimmy_summary_skipped_not_owned_total Source oplog entries skipped by the summary worker because another member owns the collection.
# TYPE kimmy_summary_skipped_not_owned_total counter
kimmy_summary_skipped_not_owned_total 334
# HELP kimmy_summary_skipped_ungrouped_total Source documents skipped because group_by was absent, null, or not a valid document id.
# TYPE kimmy_summary_skipped_ungrouped_total counter
kimmy_summary_skipped_ungrouped_total 335
# HELP kimmy_summary_rate_limited_total Summary compaction attempts delayed by a collection's max_calls_per_minute rate limit.
# TYPE kimmy_summary_rate_limited_total counter
kimmy_summary_rate_limited_total 336
# HELP kimmy_summary_deferred_partition_total Summary compaction batches deferred because this member lacks majority visibility under summary.require_majority.
# TYPE kimmy_summary_deferred_partition_total counter
kimmy_summary_deferred_partition_total 337
# HELP kimmy_summary_majority_blocked Whether outbound summary LLM calls are currently paused by the majority-visibility spend guard (1 when blocked, 0 otherwise).
# TYPE kimmy_summary_majority_blocked gauge
kimmy_summary_majority_blocked 1
# HELP kimmy_summary_stale_groups Groups currently marked stale by this node's summary worker after repeated retryable failures.
# TYPE kimmy_summary_stale_groups gauge
kimmy_summary_stale_groups 338
# HELP kimmy_request_duration_seconds End-to-end request latency. Health and metrics routes are excluded, so scrapes do not crowd the buckets the real traffic lands in.
# TYPE kimmy_request_duration_seconds histogram
kimmy_request_duration_seconds_bucket{le=\"0.0001\"} 1
kimmy_request_duration_seconds_bucket{le=\"0.00025\"} 1
kimmy_request_duration_seconds_bucket{le=\"0.0005\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.001\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.0025\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.005\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.01\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.025\"} 2
kimmy_request_duration_seconds_bucket{le=\"0.05\"} 3
kimmy_request_duration_seconds_bucket{le=\"0.1\"} 3
kimmy_request_duration_seconds_bucket{le=\"1\"} 3
kimmy_request_duration_seconds_bucket{le=\"10\"} 3
kimmy_request_duration_seconds_bucket{le=\"+Inf\"} 3
kimmy_request_duration_seconds_sum 0.03049
kimmy_request_duration_seconds_count 3
# HELP kimmy_backup_duration_seconds How long a backup took to produce: the walk of the whole store and its spill to disk, before any of it was sent. Follows the store's size and whether the file is in page cache.
# TYPE kimmy_backup_duration_seconds histogram
kimmy_backup_duration_seconds_bucket{le=\"1\"} 0
kimmy_backup_duration_seconds_bucket{le=\"5\"} 0
kimmy_backup_duration_seconds_bucket{le=\"15\"} 0
kimmy_backup_duration_seconds_bucket{le=\"30\"} 0
kimmy_backup_duration_seconds_bucket{le=\"60\"} 1
kimmy_backup_duration_seconds_bucket{le=\"120\"} 1
kimmy_backup_duration_seconds_bucket{le=\"300\"} 1
kimmy_backup_duration_seconds_bucket{le=\"600\"} 1
kimmy_backup_duration_seconds_bucket{le=\"1800\"} 1
kimmy_backup_duration_seconds_bucket{le=\"3600\"} 1
kimmy_backup_duration_seconds_bucket{le=\"+Inf\"} 1
kimmy_backup_duration_seconds_sum 42
kimmy_backup_duration_seconds_count 1
# HELP kimmy_sync_pull_seconds Where a sync pull's time went, by phase, one observation per pull of a peer's oplog. serve: from asking the peer for a window to holding it - the peer walking its oplog and the wire. wait: applying the window, waiting for this node's single writer behind whatever else was writing. apply: applying the window less that wait - every entry's work, the commits and their appends to the commit log. The three add up to the pull, and each is a different fix. A snapshot page is not a pull and is not observed here.
# TYPE kimmy_sync_pull_seconds histogram
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.001\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.005\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.01\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.025\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.05\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.1\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.25\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.5\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"1\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"2.5\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"5\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"10\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"30\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"60\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"300\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"900\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"+Inf\"} 2
kimmy_sync_pull_seconds_sum{phase=\"serve\"} 0.011
kimmy_sync_pull_seconds_count{phase=\"serve\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.001\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.005\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.01\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.025\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.05\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.1\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.25\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.5\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"1\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"2.5\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"5\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"10\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"30\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"60\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"300\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"900\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"+Inf\"} 2
kimmy_sync_pull_seconds_sum{phase=\"wait\"} 45.04
kimmy_sync_pull_seconds_count{phase=\"wait\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.001\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.005\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.01\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.025\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.05\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.1\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.25\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.5\"} 0
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"1\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"2.5\"} 1
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"5\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"10\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"30\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"60\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"300\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"900\"} 2
kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"+Inf\"} 2
kimmy_sync_pull_seconds_sum{phase=\"apply\"} 3.7
kimmy_sync_pull_seconds_count{phase=\"apply\"} 2
# HELP kimmy_sync_entry_wait_seconds How long the oldest entry a sync pull carried that this node lacked had waited when the pull arrived: from its origin's timestamp to this node's clock. The time an entry spends before any pull takes it - waiting for the next tick, or behind a backlog - which kimmy_sync_pull_seconds does not see. Crosses member clocks, so skew shifts it; a wait that would be negative is counted in kimmy_sync_entry_wait_ahead_total instead.
# TYPE kimmy_sync_entry_wait_seconds histogram
kimmy_sync_entry_wait_seconds_bucket{le=\"0.1\"} 0
kimmy_sync_entry_wait_seconds_bucket{le=\"0.25\"} 0
kimmy_sync_entry_wait_seconds_bucket{le=\"0.5\"} 0
kimmy_sync_entry_wait_seconds_bucket{le=\"1\"} 0
kimmy_sync_entry_wait_seconds_bucket{le=\"2\"} 1
kimmy_sync_entry_wait_seconds_bucket{le=\"5\"} 1
kimmy_sync_entry_wait_seconds_bucket{le=\"10\"} 1
kimmy_sync_entry_wait_seconds_bucket{le=\"30\"} 1
kimmy_sync_entry_wait_seconds_bucket{le=\"60\"} 2
kimmy_sync_entry_wait_seconds_bucket{le=\"300\"} 2
kimmy_sync_entry_wait_seconds_bucket{le=\"3600\"} 2
kimmy_sync_entry_wait_seconds_bucket{le=\"+Inf\"} 2
kimmy_sync_entry_wait_seconds_sum 46.5
kimmy_sync_entry_wait_seconds_count 2
# HELP kimmy_sync_served_windows_total Windows of this node's oplog walked for peers that pulled from it, including one too large for a frame that the peer is asked to take in fewer entries.
# TYPE kimmy_sync_served_windows_total counter
kimmy_sync_served_windows_total 1201
# HELP kimmy_sync_served_entries_total Entries the windows this node served to peers carried.
# TYPE kimmy_sync_served_entries_total counter
kimmy_sync_served_entries_total 1202
# HELP kimmy_sync_serve_passed_entries_total Entries the walks behind served windows examined and did not serve, mostly because the pulling peer already held them. A walk costs what it examines: this plus kimmy_sync_served_entries_total.
# TYPE kimmy_sync_serve_passed_entries_total counter
kimmy_sync_serve_passed_entries_total 1203
# HELP kimmy_sync_serve_walk_read_seconds_total Seconds the walks behind served windows spent reading pages of the storage file its cache did not hold: the serving load on this node's disk.
# TYPE kimmy_sync_serve_walk_read_seconds_total counter
kimmy_sync_serve_walk_read_seconds_total 3.3
# HELP kimmy_sync_serve_walk_read_bytes_total Bytes the walks behind served windows read from the storage file.
# TYPE kimmy_sync_serve_walk_read_bytes_total counter
kimmy_sync_serve_walk_read_bytes_total 1204
# HELP kimmy_sync_serve_walk_seconds How long this node took to walk its oplog for one window served to a peer, the wire not included.
# TYPE kimmy_sync_serve_walk_seconds histogram
kimmy_sync_serve_walk_seconds_bucket{le=\"0.0001\"} 3
kimmy_sync_serve_walk_seconds_bucket{le=\"0.001\"} 3
kimmy_sync_serve_walk_seconds_bucket{le=\"0.005\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.01\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.025\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.05\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.1\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.25\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"0.5\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"1\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"5\"} 1193
kimmy_sync_serve_walk_seconds_bucket{le=\"30\"} 1200
kimmy_sync_serve_walk_seconds_bucket{le=\"+Inf\"} 1201
kimmy_sync_serve_walk_seconds_sum 2.5
kimmy_sync_serve_walk_seconds_count 1201
# HELP kimmy_sync_serve_walk_path_total Windows this node served, by the kind of request that asked (serve: a peer's pull; push: the push a schema change's confirmation makes) and the path that read them. keys: from the keys of the arrival index, reading a body only for an entry served or withheld, which is what a request that names what the peer holds takes. linear: the whole oplog, which a request that names nothing held always takes. fallback_length, fallback_missing_body and fallback_error: the key walk found the oplog and its arrival index disagreeing (a different number of rows; a key with no body; or an index or body that could not be read), and the linear walk answered instead. A nonzero fallback is a bug or damage and is logged.
# TYPE kimmy_sync_serve_walk_path_total counter
kimmy_sync_serve_walk_path_total{path=\"keys\",walk=\"serve\"} 300
kimmy_sync_serve_walk_path_total{path=\"linear\",walk=\"serve\"} 301
kimmy_sync_serve_walk_path_total{path=\"fallback_length\",walk=\"serve\"} 302
kimmy_sync_serve_walk_path_total{path=\"fallback_missing_body\",walk=\"serve\"} 303
kimmy_sync_serve_walk_path_total{path=\"fallback_error\",walk=\"serve\"} 304
kimmy_sync_serve_walk_path_total{path=\"keys\",walk=\"push\"} 310
kimmy_sync_serve_walk_path_total{path=\"linear\",walk=\"push\"} 311
kimmy_sync_serve_walk_path_total{path=\"fallback_length\",walk=\"push\"} 312
kimmy_sync_serve_walk_path_total{path=\"fallback_missing_body\",walk=\"push\"} 313
kimmy_sync_serve_walk_path_total{path=\"fallback_error\",walk=\"push\"} 314
# HELP kimmy_violations_table_ready 1 when the unique-violations table is complete through the oplog's tail and /violations reads it; 0 while it is being completed after an open that found it behind (an older build wrote in between, or it is new), when /violations walks the oplog instead.
# TYPE kimmy_violations_table_ready gauge
kimmy_violations_table_ready 1
# HELP kimmy_violations_backfill_rows_total Oplog rows the background pass that completes the unique-violations table has read, since start.
# TYPE kimmy_violations_backfill_rows_total counter
kimmy_violations_backfill_rows_total 1401
# HELP kimmy_violations_walk_path_total /violations calls, by how they were answered: table, from the unique-violations table; oplog, by walking the retained oplog, which is what a call takes until the table is ready.
# TYPE kimmy_violations_walk_path_total counter
kimmy_violations_walk_path_total{path=\"table\"} 1402
kimmy_violations_walk_path_total{path=\"oplog\"} 1403
# HELP kimmy_validation_warnings_total Writes accepted although they fail their collection's validator, because its validationAction is warn. Counted on the member that accepted the write, since start; each is also logged at warning with the collection and the reason, at most one line a second per collection.
# TYPE kimmy_validation_warnings_total counter
kimmy_validation_warnings_total 1601
# HELP kimmy_validation_refusals_total Writes refused because they fail their collection's validator and its validationAction is error (validation_failed). Counted on the member that refused the write, since start.
# TYPE kimmy_validation_refusals_total counter
kimmy_validation_refusals_total 1602
# HELP kimmy_validator_unparseable_total Stored validators this build could not parse, each counted when first read. The collection is not validated until its validator is replaced or removed, and the cause is logged at error: a build that changed the $jsonSchema dialect under a stored validator.
# TYPE kimmy_validator_unparseable_total counter
kimmy_validator_unparseable_total 1603
# HELP kimmy_aggregate_memory_limit_refusals_total Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 413 because what they held passed aggregate.memory_limit_bytes. The message names what held the memory. Counted on the member that refused, since start.
# TYPE kimmy_aggregate_memory_limit_refusals_total counter
kimmy_aggregate_memory_limit_refusals_total 1611
# HELP kimmy_aggregate_memory_pool_refusals_total Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 503 because the node's pool of aggregation memory (aggregate.memory_pool_bytes) was held by other requests. Counted on the member that refused, since start.
# TYPE kimmy_aggregate_memory_pool_refusals_total counter
kimmy_aggregate_memory_pool_refusals_total 1612
# HELP kimmy_aggregate_memory_pool_used_bytes The BSON bytes of the pool of aggregation memory reserved by running aggregations and by what finds, writes and filtered vector searches hold now: the keys of an index range, the documents a write matches, the ids a filter admits.
# TYPE kimmy_aggregate_memory_pool_used_bytes gauge
kimmy_aggregate_memory_pool_used_bytes 1613
# HELP kimmy_request_body_memory_refusals_total Requests refused with 503 because the bodies of other requests had the memory that parsing and answering theirs, or the update of a very large document, takes. Counted on the member that refused, since start.
# TYPE kimmy_request_body_memory_refusals_total counter
kimmy_request_body_memory_refusals_total 1614
# HELP kimmy_request_body_memory_held_bytes The memory held for the bodies of the requests that are parsed or answered now, as worked out from what is in them, and for updates of very large documents: at most the figure in the startup log. A small body holds nothing.
# TYPE kimmy_request_body_memory_held_bytes gauge
kimmy_request_body_memory_held_bytes 1615
# HELP kimmy_page_memory_refusals_total Finds of a large page and updates of a very large document refused with 503 because other pages and such updates had the memory. Counted on the member that refused, since start.
# TYPE kimmy_page_memory_refusals_total counter
kimmy_page_memory_refusals_total 1616
# HELP kimmy_page_memory_held_bytes The memory held for the pages of documents that are written or sent now, and for the updates of very large documents: at most the figure in the startup log. A page of 1 MiB or less holds nothing.
# TYPE kimmy_page_memory_held_bytes gauge
kimmy_page_memory_held_bytes 1617
# HELP kimmy_page_memory_taken_back_total Pages of documents that were ended before their end because their clients had not read for 30 s and another request needed the memory, since start.
# TYPE kimmy_page_memory_taken_back_total counter
kimmy_page_memory_taken_back_total 1618
# HELP kimmy_commit_log_uncovered_bytes Bytes of the commit log that no durable checkpoint covers yet: what a start after a crash would have to apply. It rises to a few MiB between checkpoints and falls with each. From three eighths of kimmy_commit_log_size_bytes on, writes are held back, and from three quarters on they wait for room.
# TYPE kimmy_commit_log_uncovered_bytes gauge
kimmy_commit_log_uncovered_bytes 1701
# HELP kimmy_commit_log_size_bytes Size of the commit log's ring of files, kimmy.wal beside the database file, allocated at the first start and never larger.
# TYPE kimmy_commit_log_size_bytes gauge
kimmy_commit_log_size_bytes 1702
# HELP kimmy_commit_log_applied_at_start Commits that only the commit log held when this process opened the store, and that it applied to the database file. 0 after a clean stop.
# TYPE kimmy_commit_log_applied_at_start gauge
kimmy_commit_log_applied_at_start 1704
# HELP kimmy_commit_log_direct_writes 1 when appends go to the disk past the page cache, 0 when the filesystem refuses that and each append is written and then synced with fdatasync.
# TYPE kimmy_commit_log_direct_writes gauge
kimmy_commit_log_direct_writes 1
# HELP kimmy_commit_log_append_seconds How long one append to the commit log took until the disk had it: the part of a commit that is the disk's. The count is the appends that succeeded; a commit made durable in the database file instead is not in it.
# TYPE kimmy_commit_log_append_seconds histogram
kimmy_commit_log_append_seconds_bucket{le=\"0.0001\"} 1
kimmy_commit_log_append_seconds_bucket{le=\"0.00025\"} 1
kimmy_commit_log_append_seconds_bucket{le=\"0.0005\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.001\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.0025\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.005\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.01\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.05\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"0.25\"} 3
kimmy_commit_log_append_seconds_bucket{le=\"1\"} 4
kimmy_commit_log_append_seconds_bucket{le=\"+Inf\"} 5
kimmy_commit_log_append_seconds_sum 4.25
kimmy_commit_log_append_seconds_count 5
# HELP kimmy_commit_log_wait_seconds_total Seconds writes took for the commit log or a checkpoint beyond their own append, by cause. crowded: a transaction let time pass before it took the writer, because the disk was behind with what was committed. memory: a write to the database file waited because the most that may be held in memory was held. no_room: commits made durable in the database file because the log was full or the disk had no room for all of the database file. barrier: an index drop or a large index build had the disk take what was committed so far, before it took the writer.
# TYPE kimmy_commit_log_wait_seconds_total counter
kimmy_commit_log_wait_seconds_total{cause=\"crowded\"} 1.25
kimmy_commit_log_wait_seconds_total{cause=\"barrier\"} 2.25
kimmy_commit_log_wait_seconds_total{cause=\"no_room\"} 3.25
kimmy_commit_log_wait_seconds_total{cause=\"memory\"} 5.25
# HELP kimmy_checkpoint_seconds How long a checkpoint took, from its commit until the database file held it durably. No client waits for one. The count is the checkpoints made.
# TYPE kimmy_checkpoint_seconds histogram
kimmy_checkpoint_seconds_bucket{le=\"0.005\"} 0
kimmy_checkpoint_seconds_bucket{le=\"0.01\"} 3
kimmy_checkpoint_seconds_bucket{le=\"0.025\"} 3
kimmy_checkpoint_seconds_bucket{le=\"0.05\"} 3
kimmy_checkpoint_seconds_bucket{le=\"0.1\"} 3
kimmy_checkpoint_seconds_bucket{le=\"0.25\"} 3
kimmy_checkpoint_seconds_bucket{le=\"1\"} 3
kimmy_checkpoint_seconds_bucket{le=\"5\"} 3
kimmy_checkpoint_seconds_bucket{le=\"15\"} 3
kimmy_checkpoint_seconds_bucket{le=\"60\"} 3
kimmy_checkpoint_seconds_bucket{le=\"+Inf\"} 4
kimmy_checkpoint_seconds_sum 90.5
kimmy_checkpoint_seconds_count 4
# HELP kimmy_checkpoint_failures_total Checkpoints that failed. A storage error stops the process (exit 70), so anything but 0 is the last this process has to say.
# TYPE kimmy_checkpoint_failures_total counter
kimmy_checkpoint_failures_total 1703
# HELP kimmy_checkpoint_held_bytes Bytes of the database file held in memory until a checkpoint is durable, 256 MiB at most, and less on a member with less than 2 GiB of memory. Part of the process's memory, outside storage.cache_bytes.
# TYPE kimmy_checkpoint_held_bytes gauge
kimmy_checkpoint_held_bytes 1705
# HELP kimmy_storage_blocks_missing 1 while the disk had no room to allocate all of the database file: every commit is then made durable in that file, which is slower, and a write fails when the disk is full. Free space on the volume. 0 otherwise, also on a filesystem that cannot allocate ahead.
# TYPE kimmy_storage_blocks_missing gauge
kimmy_storage_blocks_missing 1
# HELP kimmy_ownership_peers Live peers by how this member sees them: eligible to own work by the block they last sent (within its lease); ineligible_catching_up (the catching-up marker is set, which no class overrides); ineligible_yielding (at least one class given up); unknown (no block held from the peer's current process: an older version, one not yet heard, or one this member dropped on SWIM down or its own rejoin; an unknown peer is no longer a candidate for webhooks or embeddings); stale (a block past its lease with no fresh one, which keeps saying what it last said). Each member reports its own view, and views differ while blocks converge.
# TYPE kimmy_ownership_peers gauge
kimmy_ownership_peers{state=\"eligible\"} 1501
kimmy_ownership_peers{state=\"ineligible_catching_up\"} 1502
kimmy_ownership_peers{state=\"ineligible_yielding\"} 1503
kimmy_ownership_peers{state=\"unknown\"} 1504
kimmy_ownership_peers{state=\"stale\"} 1505
# HELP kimmy_yield_unconfirmed_peers Live peers that have not confirmed this member's yield of the class: those that do not echo the block back and those whose echo is below the generation that set the bit. A member that yields a class keeps owning it until every live peer has echoed the block that says so and the live set has held still for a lease; a peer that never does keeps it owning, and is named in a WARN. Always 0 while no class yields.
# TYPE kimmy_yield_unconfirmed_peers gauge
kimmy_yield_unconfirmed_peers{class=\"ttl\"} 1511
kimmy_yield_unconfirmed_peers{class=\"webhooks\"} 1512
kimmy_yield_unconfirmed_peers{class=\"embeddings\"} 1513
kimmy_yield_unconfirmed_peers{class=\"summaries\"} 1514
# HELP kimmy_owner_class_state How this member's own class of owned work stands, one-hot over ok (owns work in the class and does it), idle (owns none, nothing wrong), suspect (bad evidence now, not yet enough to yield: out of target eligibility at once) and stalled (enough bad evidence to yield it, by its cause: local for an overdue class or failing cycles, runtime for the runtime's stalls, probation for a start after an unclean end). Only the stalled series carries a cause label. The state last decided, not read at the scrape: kimmy_task_progress_age_seconds{task=\"yield_evaluator\"} says how old that is.
# TYPE kimmy_owner_class_state gauge
kimmy_owner_class_state{class=\"ttl\",state=\"ok\"} 0
kimmy_owner_class_state{class=\"ttl\",state=\"idle\"} 0
kimmy_owner_class_state{class=\"ttl\",state=\"suspect\"} 1
kimmy_owner_class_state{class=\"ttl\",state=\"stalled\",cause=\"local\"} 0
kimmy_owner_class_state{class=\"ttl\",state=\"stalled\",cause=\"runtime\"} 0
kimmy_owner_class_state{class=\"ttl\",state=\"stalled\",cause=\"probation\"} 0
kimmy_owner_class_state{class=\"webhooks\",state=\"ok\"} 0
kimmy_owner_class_state{class=\"webhooks\",state=\"idle\"} 0
kimmy_owner_class_state{class=\"webhooks\",state=\"suspect\"} 0
kimmy_owner_class_state{class=\"webhooks\",state=\"stalled\",cause=\"local\"} 0
kimmy_owner_class_state{class=\"webhooks\",state=\"stalled\",cause=\"runtime\"} 1
kimmy_owner_class_state{class=\"webhooks\",state=\"stalled\",cause=\"probation\"} 0
kimmy_owner_class_state{class=\"embeddings\",state=\"ok\"} 1
kimmy_owner_class_state{class=\"embeddings\",state=\"idle\"} 0
kimmy_owner_class_state{class=\"embeddings\",state=\"suspect\"} 0
kimmy_owner_class_state{class=\"embeddings\",state=\"stalled\",cause=\"local\"} 0
kimmy_owner_class_state{class=\"embeddings\",state=\"stalled\",cause=\"runtime\"} 0
kimmy_owner_class_state{class=\"embeddings\",state=\"stalled\",cause=\"probation\"} 0
kimmy_owner_class_state{class=\"summaries\",state=\"ok\"} 0
kimmy_owner_class_state{class=\"summaries\",state=\"idle\"} 1
kimmy_owner_class_state{class=\"summaries\",state=\"suspect\"} 0
kimmy_owner_class_state{class=\"summaries\",state=\"stalled\",cause=\"local\"} 0
kimmy_owner_class_state{class=\"summaries\",state=\"stalled\",cause=\"runtime\"} 0
kimmy_owner_class_state{class=\"summaries\",state=\"stalled\",cause=\"probation\"} 0
# HELP kimmy_owner_class_owned Items of the class this member owned at its last owner check: owned subscriptions, owned embedding collections, TTL collections it expires. 0 while the class is yielded or gated, and the last value it had while its task is stuck (a stalled class does not update it). Read it beside the state: a negative test that nothing owned work proves nothing. For embeddings the count is set by the worker's loop, so while a provider call is held it lags until the call ends; the class is judged by its heartbeat meanwhile.
# TYPE kimmy_owner_class_owned gauge
kimmy_owner_class_owned{class=\"ttl\"} 1601
kimmy_owner_class_owned{class=\"webhooks\"} 1602
kimmy_owner_class_owned{class=\"embeddings\"} 1603
kimmy_owner_class_owned{class=\"summaries\"} 1604
# HELP kimmy_yielding Whether this member advertises that it yields the class (0 or 1): the bit its peers read. Advertised, not effective: this member keeps owning the class until every live peer has echoed the block that says so, which kimmy_yield_unconfirmed_peers counts.
# TYPE kimmy_yielding gauge
kimmy_yielding{class=\"ttl\"} 0
kimmy_yielding{class=\"webhooks\"} 1
kimmy_yielding{class=\"embeddings\"} 0
kimmy_yielding{class=\"summaries\"} 0
# HELP kimmy_yield_transitions_total Times this member changed what it yields: yield (set the bit), reclaim (took the class back after good ticks) and withdraw (took it back while still stalled, for the shared-fault latch or the tie-break). A fault that follows the data costs one yield and one withdraw, then today's behaviour.
# TYPE kimmy_yield_transitions_total counter
kimmy_yield_transitions_total{class=\"ttl\",direction=\"yield\"} 1703
kimmy_yield_transitions_total{class=\"ttl\",direction=\"reclaim\"} 1704
kimmy_yield_transitions_total{class=\"ttl\",direction=\"withdraw\"} 1705
kimmy_yield_transitions_total{class=\"webhooks\",direction=\"yield\"} 1714
kimmy_yield_transitions_total{class=\"webhooks\",direction=\"reclaim\"} 1715
kimmy_yield_transitions_total{class=\"webhooks\",direction=\"withdraw\"} 1716
kimmy_yield_transitions_total{class=\"embeddings\",direction=\"yield\"} 1725
kimmy_yield_transitions_total{class=\"embeddings\",direction=\"reclaim\"} 1726
kimmy_yield_transitions_total{class=\"embeddings\",direction=\"withdraw\"} 1727
kimmy_yield_transitions_total{class=\"summaries\",direction=\"yield\"} 1736
kimmy_yield_transitions_total{class=\"summaries\",direction=\"reclaim\"} 1737
kimmy_yield_transitions_total{class=\"summaries\",direction=\"withdraw\"} 1738
# HELP kimmy_yield_suppressed Why a stalled class is not yielding (0 or 1 per reason): switched_off (KIMMY_OWNERSHIP_YIELD=off), shared_fault (two members are stalled locally in the class: the latch), no_target (no fresh, responsive peer is ok or idle in it) and cap (the class's yielders are at the cap). At most one is 1, the first that applies in that order.
# TYPE kimmy_yield_suppressed gauge
kimmy_yield_suppressed{class=\"ttl\",reason=\"switched_off\"} 0
kimmy_yield_suppressed{class=\"ttl\",reason=\"shared_fault\"} 0
kimmy_yield_suppressed{class=\"ttl\",reason=\"no_target\"} 0
kimmy_yield_suppressed{class=\"ttl\",reason=\"cap\"} 0
kimmy_yield_suppressed{class=\"webhooks\",reason=\"switched_off\"} 0
kimmy_yield_suppressed{class=\"webhooks\",reason=\"shared_fault\"} 0
kimmy_yield_suppressed{class=\"webhooks\",reason=\"no_target\"} 1
kimmy_yield_suppressed{class=\"webhooks\",reason=\"cap\"} 0
kimmy_yield_suppressed{class=\"embeddings\",reason=\"switched_off\"} 0
kimmy_yield_suppressed{class=\"embeddings\",reason=\"shared_fault\"} 0
kimmy_yield_suppressed{class=\"embeddings\",reason=\"no_target\"} 0
kimmy_yield_suppressed{class=\"embeddings\",reason=\"cap\"} 0
kimmy_yield_suppressed{class=\"summaries\",reason=\"switched_off\"} 0
kimmy_yield_suppressed{class=\"summaries\",reason=\"shared_fault\"} 0
kimmy_yield_suppressed{class=\"summaries\",reason=\"no_target\"} 0
kimmy_yield_suppressed{class=\"summaries\",reason=\"cap\"} 0
# HELP kimmy_yield_observations_total What each evaluator tick counted a class as: good (owned work and made progress), bad (overdue, a failing cycle, or the runtime stalled), idle (owns nothing and nothing is wrong), neutral (gated, switched off, stopping, or nothing to say) and void (the tick judged nothing because a pause of the whole process delayed it). A rise in good, idle or neutral beside a rise in ticks is what says a quiet cluster was really watched.
# TYPE kimmy_yield_observations_total counter
kimmy_yield_observations_total{class=\"ttl\",verdict=\"good\"} 1706
kimmy_yield_observations_total{class=\"ttl\",verdict=\"bad\"} 1707
kimmy_yield_observations_total{class=\"ttl\",verdict=\"idle\"} 1708
kimmy_yield_observations_total{class=\"ttl\",verdict=\"neutral\"} 1709
kimmy_yield_observations_total{class=\"ttl\",verdict=\"void\"} 1710
kimmy_yield_observations_total{class=\"webhooks\",verdict=\"good\"} 1717
kimmy_yield_observations_total{class=\"webhooks\",verdict=\"bad\"} 1718
kimmy_yield_observations_total{class=\"webhooks\",verdict=\"idle\"} 1719
kimmy_yield_observations_total{class=\"webhooks\",verdict=\"neutral\"} 1720
kimmy_yield_observations_total{class=\"webhooks\",verdict=\"void\"} 1721
kimmy_yield_observations_total{class=\"embeddings\",verdict=\"good\"} 1728
kimmy_yield_observations_total{class=\"embeddings\",verdict=\"bad\"} 1729
kimmy_yield_observations_total{class=\"embeddings\",verdict=\"idle\"} 1730
kimmy_yield_observations_total{class=\"embeddings\",verdict=\"neutral\"} 1731
kimmy_yield_observations_total{class=\"embeddings\",verdict=\"void\"} 1732
kimmy_yield_observations_total{class=\"summaries\",verdict=\"good\"} 1739
kimmy_yield_observations_total{class=\"summaries\",verdict=\"bad\"} 1740
kimmy_yield_observations_total{class=\"summaries\",verdict=\"idle\"} 1741
kimmy_yield_observations_total{class=\"summaries\",verdict=\"neutral\"} 1742
kimmy_yield_observations_total{class=\"summaries\",verdict=\"void\"} 1743
# HELP kimmy_yield_evaluator_ticks_total Ticks the yield evaluator has made, one every five seconds. Never rises while it is frozen for a stop, and stops rising if the evaluator thread is wedged, which kimmy_task_progress_age_seconds{task=\"yield_evaluator\"} shows and which makes this member advertise every class as unknown.
# TYPE kimmy_yield_evaluator_ticks_total counter
kimmy_yield_evaluator_ticks_total 1699
# HELP kimmy_yield_faults_total Faults counted against a class by its own heartbeat, by kind: local (the storage engine, the registry, a list: this member's health, and the only kind that counts towards yielding), remote (a failed delivery or provider call: an endpoint's, never this member's) and config (a policy refusal, a missing key: this node's configuration). A local success in the same cycle masks local failures for yielding; they stay visible here.
# TYPE kimmy_yield_faults_total counter
kimmy_yield_faults_total{class=\"ttl\",kind=\"local\"} 1700
kimmy_yield_faults_total{class=\"ttl\",kind=\"remote\"} 1701
kimmy_yield_faults_total{class=\"ttl\",kind=\"config\"} 1702
kimmy_yield_faults_total{class=\"webhooks\",kind=\"local\"} 1711
kimmy_yield_faults_total{class=\"webhooks\",kind=\"remote\"} 1712
kimmy_yield_faults_total{class=\"webhooks\",kind=\"config\"} 1713
kimmy_yield_faults_total{class=\"embeddings\",kind=\"local\"} 1722
kimmy_yield_faults_total{class=\"embeddings\",kind=\"remote\"} 1723
kimmy_yield_faults_total{class=\"embeddings\",kind=\"config\"} 1724
kimmy_yield_faults_total{class=\"summaries\",kind=\"local\"} 1733
kimmy_yield_faults_total{class=\"summaries\",kind=\"remote\"} 1734
kimmy_yield_faults_total{class=\"summaries\",kind=\"config\"} 1735
# HELP kimmy_runtime_responsive Whether this member's async runtime has not stalled for the last six judged evaluator ticks (0 or 1): quick to 0, slow to 1. Only a responsive member is a target for a peer's yield.
# TYPE kimmy_runtime_responsive gauge
kimmy_runtime_responsive 1
# HELP kimmy_writer_wedged Whether the single writer has been held past the wedge bound (0 or 1): one hold, of a holder whose length is bounded by nature (an index build or drop is never judged), for longer than 60 s. While 1 this member can do no write, its classes that own work count it against them, and no peer hands it work. Read at the last judged evaluator tick; a paused process leaves it as it was.
# TYPE kimmy_writer_wedged gauge
kimmy_writer_wedged 1
# HELP kimmy_writer_hold_age_seconds How long the hold that has the single writer had lasted at the last judged evaluator tick, in seconds: 0 when the writer was free or held by an index build or drop, which are not judged.
# TYPE kimmy_writer_hold_age_seconds gauge
kimmy_writer_hold_age_seconds 61.5
# HELP kimmy_ownership_yield_enabled Whether this member may set its own yield bits (1), or KIMMY_OWNERSHIP_YIELD=off is set (0). Off, it still judges, advertises its states, honours its peers' bits and can be a target.
# TYPE kimmy_ownership_yield_enabled gauge
kimmy_ownership_yield_enabled 0
# HELP kimmy_yield_probation Whether this start began in probation (0 or 1), set at start: the previous run ended storage_failed or task_died, or unclean or storage_not_closed with low free space, a short run or a second non-clean end in a row. In probation every class starts stalled and yields from the first block, and leaves by the ordinary reclaim.
# TYPE kimmy_yield_probation gauge
kimmy_yield_probation 1
# HELP kimmy_ownership_facts_undecodable_total Blocks a peer sent about itself that did not decode and were treated as none. A peer whose blocks never decode looks exactly like an older version that sends none, so this and the WARN naming the peer are how they are told apart. Should stay 0.
# TYPE kimmy_ownership_facts_undecodable_total counter
kimmy_ownership_facts_undecodable_total 1531
# HELP kimmy_catching_up Whether this member knows it is behind (ADR-202), its restore guard holds it or it is halted, one-hot over the reason, so exactly one series is 1: none; seeded_empty (it created its store in a cluster it has seeds for); restored (it was restored from a backup, or a peer holds writes it made and it no longer does); snapshot (a peer's oplog no longer covers it, and a whole-database snapshot is under way); unknown (the marker is set and either no peer that could say has been reached for cluster.catch_up_wait_secs, or a member the cluster lists live has not answered the replay of this member's own origin past that wait; it serves, with owner work still off); restore_guard (its mistaken-restore guard holds it, a restore not yet let in, whether or not it is marked: ADR-274); halted (this host is halted, ADR-274: it serves only its probes and this page until it is recovered), which covers every other. While any reason but none holds, no expiry, embedding or webhook work runs here, and requests are refused except when unknown.
# TYPE kimmy_catching_up gauge
kimmy_catching_up{reason=\"none\"} 0
kimmy_catching_up{reason=\"seeded_empty\"} 0
kimmy_catching_up{reason=\"restored\"} 1
kimmy_catching_up{reason=\"snapshot\"} 0
kimmy_catching_up{reason=\"unknown\"} 0
kimmy_catching_up{reason=\"restore_guard\"} 0
kimmy_catching_up{reason=\"halted\"} 0
# HELP kimmy_spent_lives_waits_for Nodes this member waits for before it drops the spent lives of merge states (ADR-321), by reason: older_build (a member of a build before 0.76.0), knows_older_build (a member that said last that it knows one), not_heard (a member that has not said yet what it can or holds), never_met (a node that wrote within the join retention and that this process does not know), unnamed (1 while there may be one that it cannot name: fewer members were met than cluster.expected_members or the seeds say, a seed was not resolved, the store could not say who wrote to it, membership is off, or a restore is held by its guard). All 0 once it drops them, and on a node without a cluster. GET /v1/topology names the nodes.
# TYPE kimmy_spent_lives_waits_for gauge
kimmy_spent_lives_waits_for{reason=\"older_build\"} 1541
kimmy_spent_lives_waits_for{reason=\"knows_older_build\"} 1542
kimmy_spent_lives_waits_for{reason=\"not_heard\"} 1543
kimmy_spent_lives_waits_for{reason=\"never_met\"} 1544
kimmy_spent_lives_waits_for{reason=\"unnamed\"} 1
# HELP kimmy_ttl_collections Collections this member holds a TTL index on, by how their expiry stands from this member's view: owned (this member expires it), owed_elsewhere (another member does), unowned_no_holder (no member is known to hold the index and be able to expire it: an operator or index-definition problem), unowned_catching_up (every member known to hold it is catching up: a transient, and the expiry waits). Each member reports its own view, so aggregate with max across members.
# TYPE kimmy_ttl_collections gauge
kimmy_ttl_collections{state=\"owned\"} 1521
kimmy_ttl_collections{state=\"owed_elsewhere\"} 1522
kimmy_ttl_collections{state=\"unowned_no_holder\"} 1523
kimmy_ttl_collections{state=\"unowned_catching_up\"} 1524
";

        // The read is taken at a moment placed ahead of the clock, so the
        // instants the helper records relative to it are safely after any
        // epoch `Instant` might count from.
        // The page cache's series, only in a build with its statistics: they
        // sit after `kimmy_storage_bytes`, and are absent otherwise.
        let cache = "\
# HELP kimmy_storage_cache_bytes Bytes the storage engine's page cache holds now: the read cache and the write buffer together, filled by reads and by commits. Bounded by storage.cache_bytes, softly: it can briefly exceed it, and can count a page twice after a non-durable commit. It is not released on a timer, so it settles at the busiest period's level, and it is most of a node's resident memory.
# TYPE kimmy_storage_cache_bytes gauge
kimmy_storage_cache_bytes 9101
# HELP kimmy_storage_cache_evictions_total Pages the storage engine's page cache gave up, since the database was opened: read-cache pages dropped to make room, and write-buffer pages written out early once a transaction's writes pass half of storage.cache_bytes. Rising with reads while kimmy_storage_cache_bytes sits at the bound means the working set is larger than the cache; rising with a large bulk write is the write buffer spilling.
# TYPE kimmy_storage_cache_evictions_total counter
kimmy_storage_cache_evictions_total 9102
# HELP kimmy_storage_cache_reads_total Page reads the storage engine served from its page cache (hit) or from the file (miss), since the database was opened.
# TYPE kimmy_storage_cache_reads_total counter
kimmy_storage_cache_reads_total{result=\"hit\"} 9103
kimmy_storage_cache_reads_total{result=\"miss\"} 9104
";
        let expected = if cfg!(feature = "storage-cache-metrics") {
            expected.replacen(
                "kimmy_storage_bytes 47\n",
                &format!("kimmy_storage_bytes 47\n{cache}"),
                1,
            )
        } else {
            expected.to_string()
        };
        let now = Instant::now() + Duration::from_secs(100);
        assert_eq!(every_counter_distinct(now).render_with_at(&distinct_readings(), now), expected);
    }

    #[test]
    fn the_snapshot_reads_the_same_atomics_the_render_does() {
        // The bridge's whole claim (ADR-070) is that there is one source of
        // truth per counter. A snapshot that drifted from the render would be
        // the duplication this was written to avoid, arrived at by accident —
        // so every field is checked against the text a scrape would see.
        let now = Instant::now() + Duration::from_secs(100);
        let m = every_counter_distinct(now);
        let readings = distinct_readings();
        // Both at one instant: the check's age is computed at the read
        // (ADR-154), and two reads a second boundary apart would disagree
        // by one without either being wrong.
        let s = m.snapshot_with_at(&readings, now);
        let out = m.render_with_at(&readings, now);

        let expect = |line: &str| {
            assert!(out.contains(line), "the render disagrees with the snapshot: {line}\n{out}")
        };
        expect(&format!("kimmy_databases {}\n", s.databases));
        expect(&format!("kimmy_collections {}\n", s.collections));
        expect(&format!("kimmy_unique_violations {}\n", s.unique_violations));
        expect(&format!("kimmy_commits {}\n", s.commits));
        expect(&format!("kimmy_fsyncs {}\n", s.fsyncs));
        expect(&format!("kimmy_commits_grouped_total {}\n", s.commits_grouped));
        expect(&format!("kimmy_write_lock_wait_timeouts_total {}\n", s.write_lock_wait_timeouts));
        expect(&format!(
            "kimmy_write_lock_held_seconds_max {}\n",
            s.write_lock_held_max_us as f64 / 1e6
        ));
        for holder in kimmy_storage::WriterHolder::ALL {
            let row = holder.slot();
            let label = holder.label();
            expect(&format!(
                "kimmy_write_lock_held_seconds_sum{{holder=\"{label}\"}} {}\n",
                s.write_lock_held_us[row] as f64 / 1e6
            ));
            expect(&format!(
                "kimmy_write_lock_held_seconds_count{{holder=\"{label}\"}} {}\n",
                s.write_lock_holds[row]
            ));
        }
        expect(&format!("kimmy_oplog_entries {}\n", s.oplog_entries));
        expect(&format!("kimmy_epoch_origins {}\n", s.epoch_origins));
        expect(&format!("kimmy_oplog_verified_entries {}\n", s.oplog_verified.rows));
        expect(&format!("kimmy_oplog_verified_logical_bytes {}\n", s.oplog_verified.logical_bytes));
        expect(&format!(
            "kimmy_oplog_verified_walk_seconds {}\n",
            s.oplog_verified.elapsed_ms as f64 / 1e3
        ));
        expect(&format!("kimmy_storage_bytes {}\n", s.storage_bytes));
        expect(&format!(
            "kimmy_store_repairs_total{{rolled_back=\"false\"}} {}\n",
            s.store_repairs.kept
        ));
        expect(&format!(
            "kimmy_store_repairs_total{{rolled_back=\"true\"}} {}\n",
            s.store_repairs.rolled_back
        ));
        if cfg!(feature = "storage-cache-metrics") {
            expect(&format!("kimmy_storage_cache_bytes {}\n", s.storage_cache.used_bytes));
            expect(&format!("kimmy_storage_cache_evictions_total {}\n", s.storage_cache.evictions));
            expect(&format!(
                "kimmy_storage_cache_reads_total{{result=\"hit\"}} {}\n",
                s.storage_cache.read_hits
            ));
            expect(&format!(
                "kimmy_storage_cache_reads_total{{result=\"miss\"}} {}\n",
                s.storage_cache.read_misses
            ));
        } else {
            let rest = out.replace("kimmy_storage_cache_max_bytes", "");
            assert!(!rest.contains("kimmy_storage_cache"), "absent without the feature: {out}");
        }
        expect(&format!("kimmy_storage_cache_max_bytes {}\n", s.storage_cache_max_bytes));
        expect(&format!("kimmy_vector_index_cache_bytes {}\n", s.vector_index_cache_bytes));
        expect(&format!("kimmy_vector_index_cache_max_bytes {}\n", s.vector_index_cache_max_bytes));
        expect(&format!("kimmy_vector_graphs_stale {}\n", s.vector_graphs_stale));
        expect(&format!("kimmy_vector_graph_builds_pending {}\n", s.vector_graph_builds_pending));
        expect(&format!(
            "kimmy_vector_graph_unreached_sample {}\n",
            s.vector_graph_unreached_sample
        ));
        expect(&format!("kimmy_process_resident_bytes {}\n", s.process_resident_bytes));
        expect(&format!("kimmy_process_resident_peak_bytes {}\n", s.process_resident_peak_bytes));
        expect(&format!("kimmy_uptime_seconds {}\n", s.uptime_secs));
        expect(&format!("kimmy_requests_total {}\n", s.requests));
        expect(&format!("kimmy_responses_total{{class=\"2xx\"}} {}\n", s.responses_2xx));
        expect(&format!("kimmy_responses_total{{class=\"4xx\"}} {}\n", s.responses_4xx));
        expect(&format!("kimmy_responses_total{{class=\"5xx\"}} {}\n", s.responses_5xx));
        expect(&format!("kimmy_out_swaps_total {}\n", s.out_swaps));
        for (slot, kind) in kimmy_storage::OUT_LOSS_KINDS.iter().enumerate() {
            expect(&format!(
                "kimmy_out_loss_records_total{{kind=\"{kind}\"}} {}\n",
                s.out_loss_records[slot]
            ));
        }
        for (slot, reason) in kimmy_storage::OUT_LOSS_DROP_REASONS.iter().enumerate() {
            expect(&format!(
                "kimmy_out_loss_records_dropped_total{{reason=\"{reason}\"}} {}\n",
                s.out_loss_dropped[slot]
            ));
        }
        for (slot, cause) in kimmy_storage::OUT_BURIAL_CAUSES.iter().enumerate() {
            expect(&format!(
                "kimmy_out_buried_total{{cause=\"{cause}\"}} {}\n",
                s.out_buried[slot]
            ));
        }
        for (slot, table) in kimmy_storage::REGISTER_COMPACTED_TABLES.iter().enumerate() {
            expect(&format!(
                "kimmy_register_compacted_total{{table=\"{table}\"}} {}\n",
                s.register_compacted[slot]
            ));
        }
        expect(&format!(
            "kimmy_out_vector_config_discarded_total {}\n",
            s.out_vector_config_discarded
        ));
        expect(&format!(
            "kimmy_append_only_replicated_mutation_total {}\n",
            s.append_only_replicated_mutations
        ));
        for (slot, what) in kimmy_storage::OUT_TARGET_CHANGE_KINDS.iter().enumerate() {
            expect(&format!(
                "kimmy_out_target_changed_total{{what=\"{what}\"}} {}\n",
                s.out_target_changed[slot]
            ));
        }
        expect(&format!("kimmy_out_unbound_stages {}\n", s.out_unbound_stages));
        expect(&format!(
            "kimmy_out_oldest_unbound_stage_age_seconds {}\n",
            s.out_oldest_unbound_stage_age_seconds
        ));
        expect(&format!("kimmy_out_unbound_stage_bytes {}\n", s.out_unbound_stage_bytes));
        for (slot, label) in kimmy_storage::LIFE_BURIAL_LABELS.iter().enumerate() {
            expect(&format!(
                "kimmy_register_life_burials_total{{by=\"{label}\"}} {}\n",
                s.register_life_burials[slot]
            ));
        }
        expect(&format!("kimmy_register_hidden_creations_total {}\n", s.register_hidden_creations));
        expect(&format!(
            "kimmy_sync_reserved_names_refused_total {}\n",
            s.sync_reserved_names_refused
        ));
        for (slot, label) in kimmy_storage::SNAPSHOT_SKIP_LABELS.iter().enumerate() {
            expect(&format!(
                "kimmy_snapshot_documents_skipped_total{{within_grant=\"{label}\"}} {}\n",
                s.snapshot_documents_skipped[slot]
            ));
        }
        expect(&format!(
            "kimmy_snapshot_register_carry_bytes {}\n",
            s.snapshot_register_carry_bytes
        ));
        for (slot, code) in REFUSED_CODES.iter().enumerate() {
            expect(&format!(
                "kimmy_api_refused_total{{code=\"{}\"}} {}\n",
                code.as_str(),
                s.api_refused[slot]
            ));
        }
        expect(&format!("kimmy_authz_denied_total {}\n", s.authz_denied));
        expect(&format!("kimmy_auth_failures_total {}\n", s.auth_failures));
        expect(&format!("kimmy_rate_limited_total {}\n", s.rate_limited));
        expect(&format!("kimmy_rate_limited_principal_total {}\n", s.rate_limited_principal));
        expect(&format!("kimmy_backups_total {}\n", s.backups));
        expect(&format!("kimmy_ttl_expired_total {}\n", s.ttl_expired));
        expect(&format!("kimmy_ttl_skipped_total {}\n", s.ttl_skipped));
        expect(&format!("kimmy_ttl_skipped_filter_total {}\n", s.ttl_skipped_filter));
        expect(&format!("kimmy_index_unkeyed_total {}\n", s.index_unkeyed));
        expect(&format!("kimmy_index_unkeyed_refusals_total {}\n", s.index_unkeyed_refusals));
        expect(&format!(
            "kimmy_webhook_deliveries_total{{outcome=\"delivered\"}} {}\n",
            s.webhook_delivered
        ));
        expect(&format!(
            "kimmy_webhook_deliveries_total{{outcome=\"failed\"}} {}\n",
            s.webhook_failed
        ));
        expect(&format!("kimmy_webhook_events_total {}\n", s.webhook_events));
        expect(&format!("kimmy_webhook_dead_lettered_total {}\n", s.webhook_dead_lettered));
        expect(&format!("kimmy_webhook_dropped_total {}\n", s.webhook_dropped));
        expect(&format!("kimmy_webhook_subscriptions{{state=\"active\"}} {}\n", s.webhook_active));
        expect(&format!(
            "kimmy_webhook_subscriptions{{state=\"unreadable\"}} {}\n",
            s.webhook_unreadable
        ));
        expect(&format!(
            "kimmy_webhook_subscriptions_stalled{{cause=\"waiting\"}} {}\n",
            s.webhook_waiting
        ));
        expect(&format!(
            "kimmy_webhook_subscriptions_stalled{{cause=\"unreachable\"}} {}\n",
            s.webhook_unreachable
        ));
        expect(&format!("kimmy_webhook_backlog_seconds {}\n", s.webhook_backlog_secs));
        expect(&format!(
            "kimmy_durable_cursor_lag_seconds {}\n",
            s.durable_cursor_lag_ms as f64 / 1e3
        ));
        expect(&format!("kimmy_cluster_members {}\n", s.cluster_members));
        expect(&format!("kimmy_replication_lag_seconds {}\n", s.replication_lag_ms as f64 / 1e3));
        for (i, writer) in PROGRESS_WRITERS.into_iter().enumerate() {
            let Some(age) = s.task_progress_age_secs[i] else { continue };
            expect(&format!("kimmy_task_progress_age_seconds{{task=\"{writer}\"}} {age}\n"));
        }
        expect(&format!("kimmy_sync_failures_total {}\n", s.sync_failures));
        expect(&format!("kimmy_sync_peers_backing_off {}\n", s.sync_peers_backing_off));
        expect(&format!("kimmy_sync_ddl_refused_total {}\n", s.sync_ddl_refused));
        expect(&format!("kimmy_sync_ddl_declined_total {}\n", s.sync_ddl_declined));
        expect(&format!(
            "kimmy_sync_ddl_applied_total{{via=\"pull\"}} {}\n",
            s.sync_ddl_applied_pull
        ));
        expect(&format!(
            "kimmy_sync_ddl_applied_total{{via=\"push\"}} {}\n",
            s.sync_ddl_applied_push
        ));
        expect(&format!("kimmy_sync_ddl_held_total{{via=\"pull\"}} {}\n", s.sync_ddl_held_pull));
        expect(&format!("kimmy_sync_ddl_held_total{{via=\"push\"}} {}\n", s.sync_ddl_held_push));
        for reason in kimmy_cluster::ServeFailure::ALL {
            expect(&format!(
                "kimmy_sync_serve_failures_total{{reason=\"{}\"}} {}\n",
                reason.label(),
                s.sync_serve_failures[reason.slot()]
            ));
        }
        for listener in kimmy_cluster::AcceptListener::ALL {
            expect(&format!(
                "kimmy_accept_errors_total{{listener=\"{}\"}} {}\n",
                listener.label(),
                s.accept_errors[listener.slot()]
            ));
        }
        for outcome in kimmy_cluster::ConfirmOutcome::ALL {
            expect(&format!(
                "kimmy_ddl_confirmations_total{{outcome=\"{}\"}} {}\n",
                outcome.label(),
                s.ddl_confirmations[outcome.slot()]
            ));
        }
        expect(&format!("kimmy_ddl_confirm_pushes_total {}\n", s.ddl_confirm_pushes));
        for (row, via) in s.replay.iter().zip(["inbound", "outbound"]) {
            for result in kimmy_cluster::ReplayResult::ALL {
                expect(&format!(
                    "kimmy_replay_total{{via=\"{via}\",result=\"{}\"}} {}\n",
                    result.label(),
                    row[result as usize]
                ));
            }
        }
        expect(&format!("kimmy_sync_ddl_relogged_total {}\n", s.sync_ddl_relogged));
        expect(&format!("kimmy_sync_horizon_state_held_total {}\n", s.sync_horizon_state_held));
        expect(&format!("kimmy_sync_unsendable_total {}\n", s.sync_unsendable));
        expect(&format!("kimmy_sync_divergent_collections {}\n", s.sync_divergent_collections));
        expect(&format!(
            "kimmy_sync_divergence_checks_total{{outcome=\"ran\"}} {}\n",
            s.sync_divergence_checks
        ));
        expect(&format!(
            "kimmy_sync_divergence_checks_total{{outcome=\"skipped\"}} {}\n",
            s.sync_divergence_skips
        ));
        expect(&format!(
            "kimmy_sync_divergence_count_probes_total{{outcome=\"compared\"}} {}\n",
            s.sync_divergence_count_compared
        ));
        expect(&format!(
            "kimmy_sync_divergence_count_probes_total{{outcome=\"deferred\"}} {}\n",
            s.sync_divergence_count_deferred
        ));
        expect(&format!(
            "kimmy_sync_digest_divergent_collections {}\n",
            s.sync_digest_divergent_collections
        ));
        expect(&format!(
            "kimmy_sync_divergence_digest_probes_total{{outcome=\"compared\"}} {}\n",
            s.sync_digest_compared
        ));
        expect(&format!(
            "kimmy_sync_divergence_digest_probes_total{{outcome=\"unanswered\"}} {}\n",
            s.sync_digest_unanswered
        ));
        expect(&format!(
            "kimmy_sync_divergence_digest_probes_total{{outcome=\"probed\"}} {}\n",
            s.sync_digest_probed
        ));
        for reason in kimmy_storage::Defer::ALL {
            expect(&format!(
                "kimmy_sync_divergence_digest_probes_total{{outcome=\"deferred\",reason=\"{}\"}} {}\n",
                reason.label(),
                s.sync_digest_deferred[reason.index()]
            ));
        }
        expect(&format!("kimmy_sync_digest_drift_total {}\n", s.sync_digest_drift));
        for outcome in kimmy_cluster::DigestRepairOutcome::ALL {
            expect(&format!(
                "kimmy_sync_digest_repairs_total{{outcome=\"{}\"}} {}\n",
                outcome.label(),
                s.sync_digest_repairs[outcome.index()]
            ));
        }
        for result in kimmy_cluster::Judgement::ALL {
            expect(&format!(
                "kimmy_sync_digest_repair_judgements_total{{result=\"{}\"}} {}\n",
                result.label(),
                s.sync_digest_repair_judgements[result.index()]
            ));
        }
        for result in kimmy_cluster::RowResult::ALL {
            expect(&format!(
                "kimmy_sync_digest_repair_rows_total{{result=\"{}\"}} {}\n",
                result.label(),
                s.sync_digest_repair_rows[result.index()]
            ));
        }
        expect(&format!(
            "kimmy_sync_digest_repair_stopped_collections {}\n",
            s.sync_digest_repair_stopped_collections
        ));
        expect(&format!(
            "kimmy_sync_divergence_repair_enabled {}\n",
            s.sync_divergence_repair_enabled
        ));
        expect(&format!("kimmy_gc_tombstone_horizon_seconds {}\n", s.gc_tombstone_horizon_seconds));
        for outcome in kimmy_cluster::DigestRepairOutcome::DEFINITION {
            expect(&format!(
                "kimmy_sync_definition_repairs_total{{outcome=\"{}\"}} {}\n",
                outcome.label(),
                s.sync_definition_repairs[outcome.index()]
            ));
        }
        for result in kimmy_cluster::DefinitionJudgement::ALL {
            expect(&format!(
                "kimmy_sync_definition_repair_judgements_total{{result=\"{}\"}} {}\n",
                result.label(),
                s.sync_definition_repair_judgements[result.index()]
            ));
        }
        for (slot, label) in kimmy_storage::DEFINITION_RESULTS.iter().enumerate() {
            expect(&format!(
                "kimmy_sync_definition_repair_indexes_total{{result=\"{label}\"}} {}\n",
                s.sync_definition_repair_indexes[slot]
            ));
        }
        expect(&format!(
            "kimmy_sync_divergence_check_age_seconds {}\n",
            s.sync_divergence_check_age_secs
        ));
        expect(&format!(
            "kimmy_sync_entries_skipped_total{{reason=\"unknown_collection\"}} {}\n",
            s.sync_entries_skipped_unknown_collection
        ));
        expect(&format!(
            "kimmy_sync_entries_skipped_total{{reason=\"beyond_advertised\"}} {}\n",
            s.sync_entries_skipped_beyond_advertised
        ));
        expect(&format!(
            "kimmy_sync_entries_skipped_total{{reason=\"purge_pending\"}} {}\n",
            s.sync_entries_skipped_purge_pending
        ));
        expect(&format!(
            "kimmy_sync_entries_skipped_total{{reason=\"clock_refused\"}} {}\n",
            s.sync_entries_skipped_clock_refused
        ));
        expect(&format!("kimmy_sync_held_marks_released_total {}\n", s.sync_held_marks_released));
        expect(&format!("kimmy_sync_held_marks {}\n", s.sync_held_marks));
        expect(&format!("kimmy_clock_hlc_lead_seconds {}\n", s.clock_hlc_lead_seconds));
        expect(&format!(
            "kimmy_clock_own_stamps_refused_seconds {}\n",
            s.own_stamps_refused_seconds
        ));
        expect(&format!("kimmy_sync_repair_rounds_total {}\n", s.sync_repair_rounds));
        expect(&format!(
            "kimmy_sync_count_repair_outcomes_total{{result=\"hidden_physical_refused\"}} {}\n",
            s.sync_count_repair_hidden_refused
        ));
        expect(&format!("kimmy_sync_register_holes {}\n", s.sync_register_holes));
        expect(&format!("kimmy_sync_register_stops {}\n", s.sync_register_stops));
        expect(&format!(
            "kimmy_sync_register_answer_above_vector_total {}\n",
            s.sync_register_answer_above_vector
        ));
        expect(&format!("kimmy_register_findings_total {}\n", s.register_findings));
        expect(&format!("kimmy_register_repair_failed_total {}\n", s.register_repair_failed));
        expect(&format!("kimmy_register_peer_lacks_total {}\n", s.register_peer_lacks));
        expect(&format!("kimmy_register_not_compared_total {}\n", s.register_not_compared));
        expect(&format!("kimmy_register_state_compared_total {}\n", s.register_state_compared));
        expect(&format!("kimmy_register_state_differs_total {}\n", s.register_state_differs));
        expect(&format!(
            "kimmy_register_state_skipped_busy_total {}\n",
            s.register_state_skipped_busy
        ));
        expect(&format!("kimmy_sync_reset_ticks_total {}\n", s.sync_reset_ticks));
        expect(&format!("kimmy_cluster_push_notify_sent_total {}\n", s.cluster_push_notify_sent));
        expect(&format!(
            "kimmy_cluster_push_notify_coalesced_total {}\n",
            s.cluster_push_notify_coalesced
        ));
        expect(&format!(
            "kimmy_cluster_push_notify_woke_pull_total {}\n",
            s.cluster_push_notify_woke_pull
        ));
        expect(&format!("kimmy_sync_pulled_entries_total {}\n", s.sync_pulls.entries));
        expect(&format!("kimmy_sync_entry_wait_ahead_total {}\n", s.sync_pulls.entry_wait_ahead));
        for end in kimmy_cluster::ContactEnd::ALL {
            expect(&format!(
                "kimmy_sync_contacts_total{{ended=\"{}\"}} {}\n",
                end.label(),
                s.sync_pulls.contacts[end.slot()]
            ));
        }
        for (phase, h) in [
            ("serve", s.sync_pulls.serve),
            ("wait", s.sync_pulls.wait),
            ("apply", s.sync_pulls.apply),
        ] {
            expect(&format!(
                "kimmy_sync_pull_seconds_sum{{phase=\"{phase}\"}} {}\n",
                h.sum_us as f64 / 1e6
            ));
            expect(&format!("kimmy_sync_pull_seconds_count{{phase=\"{phase}\"}} {}\n", h.count));
        }
        expect(&format!(
            "kimmy_sync_entry_wait_seconds_sum {}\n",
            s.sync_pulls.entry_wait.sum_us as f64 / 1e6
        ));
        expect(&format!("kimmy_sync_entry_wait_seconds_count {}\n", s.sync_pulls.entry_wait.count));
        expect(&format!("kimmy_tls_reloads_total{{outcome=\"ok\"}} {}\n", s.tls_reloads_ok));
        expect(&format!(
            "kimmy_tls_reloads_total{{outcome=\"failed\"}} {}\n",
            s.tls_reloads_failed
        ));
        expect(&format!("kimmy_jwks_refresh_total{{outcome=\"ok\"}} {}\n", s.jwks_refresh_ok));
        expect(&format!(
            "kimmy_jwks_refresh_total{{outcome=\"failed\"}} {}\n",
            s.jwks_refresh_failed
        ));
        expect(&format!("kimmy_validation_warnings_total {}\n", s.validation_warnings));
        expect(&format!("kimmy_validation_refusals_total {}\n", s.validation_refusals));
        expect(&format!("kimmy_validator_unparseable_total {}\n", s.validators_unparseable));
        expect(&format!(
            "kimmy_aggregate_memory_limit_refusals_total {}\n",
            s.aggregate_limit_refusals
        ));
        expect(&format!(
            "kimmy_aggregate_memory_pool_refusals_total {}\n",
            s.aggregate_pool_refusals
        ));
        expect(&format!(
            "kimmy_aggregate_memory_pool_used_bytes {}\n",
            s.aggregate_pool_used_bytes
        ));
        expect(&format!("kimmy_request_body_memory_refusals_total {}\n", s.request_body_refusals));
        expect(&format!("kimmy_request_body_memory_held_bytes {}\n", s.request_body_held_bytes));
        expect(&format!("kimmy_page_memory_refusals_total {}\n", s.page_memory_refusals));
        expect(&format!("kimmy_page_memory_held_bytes {}\n", s.page_memory_held_bytes));
        expect(&format!("kimmy_page_memory_taken_back_total {}\n", s.page_memory_taken_back));
        let log = s.commit_log;
        expect(&format!("kimmy_commit_log_uncovered_bytes {}\n", log.uncovered_bytes));
        expect(&format!("kimmy_commit_log_size_bytes {}\n", log.size_bytes));
        expect(&format!("kimmy_commit_log_applied_at_start {}\n", log.applied_at_open));
        expect(&format!("kimmy_commit_log_direct_writes {}\n", u64::from(log.direct)));
        for (series, timings) in [
            ("kimmy_commit_log_append_seconds", log.appends),
            ("kimmy_checkpoint_seconds", log.checkpoints),
        ] {
            expect(&format!("{series}_sum {}\n", timings.sum_us as f64 / 1e6));
            expect(&format!("{series}_count {}\n", timings.count));
        }
        for why in kimmy_storage::LogWait::ALL {
            expect(&format!(
                "kimmy_commit_log_wait_seconds_total{{cause=\"{}\"}} {}\n",
                why.label(),
                log.waited_us[why.slot()] as f64 / 1e6
            ));
        }
        expect(&format!("kimmy_checkpoint_failures_total {}\n", log.checkpoint_failures));
        expect(&format!("kimmy_checkpoint_held_bytes {}\n", log.held_bytes));
        expect(&format!("kimmy_storage_blocks_missing {}\n", u64::from(log.blocks_missing)));

        expect(&format!("kimmy_embed_documents_total {}\n", s.embed_documents_embedded));
        expect(&format!("kimmy_embed_chunks_total {}\n", s.embed_chunks_embedded));
        expect(&format!("kimmy_embed_deferred_total {}\n", s.embed_deferred));
        expect(&format!("kimmy_embed_skipped_not_owned_total {}\n", s.embed_skipped_not_owned));
        expect(&format!("kimmy_embed_skipped_no_shadow_total {}\n", s.embed_skipped_no_shadow));
        expect(&format!(
            "kimmy_embed_removed_text_not_sent_total {}\n",
            s.embed_removed_text_not_sent
        ));
        expect(&format!("kimmy_vector_source_refusals_total {}\n", s.vector_source_refusals));
        expect(&format!(
            "kimmy_vector_client_vectors_removed_total {}\n",
            s.vector_client_vectors_removed
        ));
        expect(&format!("kimmy_vector_rows_aside {}\n", s.vector_rows_aside));
        for (outcome, n) in kimmy_storage::vector_aside::ASIDE_OUTCOMES.iter().zip(s.vector_aside) {
            expect(&format!("kimmy_vector_aside_total{{outcome=\"{outcome}\"}} {n}\n"));
        }
        expect(&format!("kimmy_vector_aside_unreadable_total {}\n", s.vector_aside_unreadable));
        expect(&format!("kimmy_embed_failures_total {}\n", s.embed_failures));
        expect(&format!("kimmy_embed_provider_requests_total {}\n", s.embed_provider_requests));
        expect(&format!("kimmy_embed_provider_tokens_total {}\n", s.embed_provider_tokens));
        expect(&format!("kimmy_summary_provider_requests_total {}\n", s.summary.provider_requests));
        expect(&format!(
            "kimmy_summary_provider_input_tokens_total {}\n",
            s.summary.provider_input_tokens
        ));
        expect(&format!(
            "kimmy_summary_provider_output_tokens_total {}\n",
            s.summary.provider_output_tokens
        ));
        expect(&format!(
            "kimmy_summary_updates_total{{kind=\"incremental\"}} {}\n",
            s.summary.updates_incremental
        ));
        expect(&format!(
            "kimmy_summary_updates_total{{kind=\"full\"}} {}\n",
            s.summary.updates_full
        ));
        expect(&format!("kimmy_summary_deletes_total {}\n", s.summary.deletes));
        expect(&format!(
            "kimmy_summary_hierarchical_folds_total {}\n",
            s.summary.hierarchical_folds
        ));
        expect(&format!(
            "kimmy_summary_failures_total{{class=\"retryable\"}} {}\n",
            s.summary.failures_retryable
        ));
        expect(&format!(
            "kimmy_summary_failures_total{{class=\"permanent\"}} {}\n",
            s.summary.failures_permanent
        ));
        for (kind, failures) in
            kimmy_summary::TransportKind::ALL.iter().zip(s.summary.transport_errors)
        {
            expect(&format!(
                "kimmy_summary_provider_errors_total{{kind=\"{}\"}} {failures}\n",
                kind.as_str()
            ));
        }
        expect(&format!("kimmy_summary_skipped_not_owned_total {}\n", s.summary.skipped_not_owned));
        expect(&format!("kimmy_summary_skipped_ungrouped_total {}\n", s.summary.skipped_ungrouped));
        expect(&format!("kimmy_summary_rate_limited_total {}\n", s.summary.rate_limited));
        expect(&format!(
            "kimmy_summary_deferred_partition_total {}\n",
            s.summary.deferred_partition
        ));
        expect(&format!("kimmy_summary_majority_blocked {}\n", s.summary.majority_blocked));
        expect(&format!("kimmy_summary_stale_groups {}\n", s.summary.stale_groups));
        for (kind, n) in ["connect", "timeout", "reset", "other"].iter().zip(s.embed_transport) {
            expect(&format!("kimmy_embed_provider_errors_total{{kind=\"{kind}\"}} {n}\n"));
        }
        expect(&format!("kimmy_request_duration_seconds_count {}\n", s.latency_count));
        expect(&format!(
            "kimmy_backup_duration_seconds_sum {}\n",
            s.backup_duration_sum_us as f64 / 1e6
        ));

        for holder in kimmy_storage::WriterHolder::ALL {
            let (row, label) = (holder.slot(), holder.label());
            let d = &s.write_lock_hold;
            for c in kimmy_storage::HoldComponent::ALL {
                expect(&format!(
                    "kimmy_write_lock_held_component_seconds_total{{holder=\"{label}\",component=\"{}\"}} {}\n",
                    c.label(),
                    d.component_ns[row][c.slot()] as f64 / 1e9
                ));
            }
            for p in kimmy_storage::HoldPhase::ALL {
                expect(&format!(
                    "kimmy_write_lock_held_phase_seconds_total{{holder=\"{label}\",phase=\"{}\"}} {}\n",
                    p.label(),
                    d.phase_ns[row][p.slot()] as f64 / 1e9
                ));
            }
            expect(&format!(
                "kimmy_write_lock_held_io_bytes_total{{holder=\"{label}\",io=\"read\"}} {}\n",
                d.read_bytes[row]
            ));
            expect(&format!(
                "kimmy_write_lock_held_io_bytes_total{{holder=\"{label}\",io=\"write\"}} {}\n",
                d.write_bytes[row]
            ));
            expect(&format!(
                "kimmy_write_lock_held_write_estimated_seconds_total{{holder=\"{label}\"}} {}\n",
                d.write_estimated_ns[row] as f64 / 1e9
            ));
            expect(&format!(
                "kimmy_write_lock_held_overcounted_total{{holder=\"{label}\"}} {}\n",
                d.overcounted[row]
            ));
        }
        expect(&format!(
            "kimmy_write_lock_held_cpu_unmeasured_total {}\n",
            s.write_lock_hold.cpu_unmeasured
        ));
        expect(&format!("kimmy_sync_served_windows_total {}\n", s.sync_serve.windows));
        expect(&format!("kimmy_sync_served_entries_total {}\n", s.sync_serve.entries));
        expect(&format!("kimmy_sync_serve_passed_entries_total {}\n", s.sync_serve.passed));
        expect(&format!(
            "kimmy_sync_serve_walk_read_seconds_total {}\n",
            s.sync_serve.read_ns as f64 / 1e9
        ));
        expect(&format!("kimmy_sync_serve_walk_read_bytes_total {}\n", s.sync_serve.read_bytes));
        expect(&format!(
            "kimmy_sync_serve_walk_seconds_sum {}\n",
            s.sync_serve.walk_sum_us as f64 / 1e6
        ));
        expect(&format!("kimmy_sync_serve_walk_seconds_count {}\n", s.sync_serve.windows));
        for state in kimmy_cluster::PeerState::ALL {
            expect(&format!(
                "kimmy_ownership_peers{{state=\"{}\"}} {}\n",
                state.label(),
                s.ownership.peers[state.slot()]
            ));
        }
        for class in kimmy_cluster::OwnerClass::ALL {
            expect(&format!(
                "kimmy_yield_unconfirmed_peers{{class=\"{}\"}} {}\n",
                class.label(),
                s.ownership.unconfirmed[class as usize]
            ));
        }
        expect(&format!("kimmy_ownership_facts_undecodable_total {}\n", s.ownership.undecodable));
        for (slot, reason) in kimmy_cluster::catchup::STATES.into_iter().enumerate() {
            expect(&format!(
                "kimmy_catching_up{{reason=\"{reason}\"}} {}\n",
                u8::from(s.ownership.catching_up == slot)
            ));
        }
        for state in crate::ownership::TtlState::ALL {
            expect(&format!(
                "kimmy_ttl_collections{{state=\"{}\"}} {}\n",
                state.label(),
                s.ownership.ttl_collections[state.slot()]
            ));
        }
        for walk in kimmy_storage::ServeWalk::ALL {
            for path in kimmy_storage::WalkPath::ALL {
                expect(&format!(
                    "kimmy_sync_serve_walk_path_total{{path=\"{}\",walk=\"{}\"}} {}\n",
                    path.label(),
                    walk.label(),
                    s.sync_serve.paths[walk.slot()][path.slot()]
                ));
            }
        }
        expect(&format!("kimmy_violations_table_ready {}\n", u8::from(s.violations.ready)));
        expect(&format!("kimmy_violations_backfill_rows_total {}\n", s.violations.backfilled_rows));
        expect(&format!(
            "kimmy_violations_walk_path_total{{path=\"table\"}} {}\n",
            s.violations.calls_from_table
        ));
        expect(&format!(
            "kimmy_violations_walk_path_total{{path=\"oplog\"}} {}\n",
            s.violations.calls_from_oplog
        ));

        expect(&format!("kimmy_embed_documents_total {}\n", s.embed_documents_embedded));
        expect(&format!("kimmy_embed_chunks_total {}\n", s.embed_chunks_embedded));
        expect(&format!("kimmy_embed_deferred_total {}\n", s.embed_deferred));
        expect(&format!("kimmy_embed_skipped_not_owned_total {}\n", s.embed_skipped_not_owned));
        expect(&format!("kimmy_embed_skipped_no_shadow_total {}\n", s.embed_skipped_no_shadow));
        expect(&format!(
            "kimmy_embed_removed_text_not_sent_total {}\n",
            s.embed_removed_text_not_sent
        ));
        expect(&format!("kimmy_vector_source_refusals_total {}\n", s.vector_source_refusals));
        expect(&format!(
            "kimmy_vector_client_vectors_removed_total {}\n",
            s.vector_client_vectors_removed
        ));
        expect(&format!("kimmy_vector_rows_aside {}\n", s.vector_rows_aside));
        for (outcome, n) in kimmy_storage::vector_aside::ASIDE_OUTCOMES.iter().zip(s.vector_aside) {
            expect(&format!("kimmy_vector_aside_total{{outcome=\"{outcome}\"}} {n}\n"));
        }
        expect(&format!("kimmy_vector_aside_unreadable_total {}\n", s.vector_aside_unreadable));
        expect(&format!("kimmy_embed_failures_total {}\n", s.embed_failures));
        for (kind, failures) in kimmy_vector::TransportKind::ALL.iter().zip(s.embed_transport) {
            expect(&format!(
                "kimmy_embed_provider_errors_total{{kind=\"{}\"}} {failures}\n",
                kind.as_str()
            ));
        }
        // Process-global (`kimmy_vector::provider_totals`), not from
        // `vector_counters`: both surfaces already read it directly, so
        // this only needs to agree with itself, not with a fixed value.
        expect(&format!("kimmy_embed_provider_requests_total {}\n", s.embed_provider_requests));
        expect(&format!("kimmy_embed_provider_tokens_total {}\n", s.embed_provider_tokens));
        expect(&format!("kimmy_summary_provider_requests_total {}\n", s.summary.provider_requests));
        expect(&format!(
            "kimmy_summary_provider_input_tokens_total {}\n",
            s.summary.provider_input_tokens
        ));
        expect(&format!(
            "kimmy_summary_provider_output_tokens_total {}\n",
            s.summary.provider_output_tokens
        ));
        expect(&format!(
            "kimmy_summary_updates_total{{kind=\"incremental\"}} {}\n",
            s.summary.updates_incremental
        ));
        expect(&format!(
            "kimmy_summary_updates_total{{kind=\"full\"}} {}\n",
            s.summary.updates_full
        ));
        expect(&format!("kimmy_summary_deletes_total {}\n", s.summary.deletes));
        expect(&format!(
            "kimmy_summary_hierarchical_folds_total {}\n",
            s.summary.hierarchical_folds
        ));
        expect(&format!(
            "kimmy_summary_failures_total{{class=\"retryable\"}} {}\n",
            s.summary.failures_retryable
        ));
        expect(&format!(
            "kimmy_summary_failures_total{{class=\"permanent\"}} {}\n",
            s.summary.failures_permanent
        ));
        for (kind, failures) in
            kimmy_summary::TransportKind::ALL.iter().zip(s.summary.transport_errors)
        {
            expect(&format!(
                "kimmy_summary_provider_errors_total{{kind=\"{}\"}} {failures}\n",
                kind.as_str()
            ));
        }
        expect(&format!("kimmy_summary_skipped_not_owned_total {}\n", s.summary.skipped_not_owned));
        expect(&format!("kimmy_summary_skipped_ungrouped_total {}\n", s.summary.skipped_ungrouped));
        expect(&format!("kimmy_summary_rate_limited_total {}\n", s.summary.rate_limited));
        expect(&format!(
            "kimmy_summary_deferred_partition_total {}\n",
            s.summary.deferred_partition
        ));
        expect(&format!("kimmy_summary_majority_blocked {}\n", s.summary.majority_blocked));
        expect(&format!("kimmy_summary_stale_groups {}\n", s.summary.stale_groups));

        // Not a rendered series of its own — the histogram prints it in seconds
        // — but the bridge reports microseconds, so the conversion is the thing
        // that can silently be wrong.
        assert_eq!(s.latency_sum_us, 90 + 400 + 30_000);
    }

    #[test]
    fn a_live_replication_lag_source_reaches_both_the_snapshot_and_the_render() {
        // A minimal, focused regression test for exactly the gap that let
        // 0.41.0 render 0 forever while the snapshot read the source
        // correctly: a source installed, and both surfaces checked against
        // it directly, not against each other.
        let m = Metrics::default();
        m.compute_replication_lag_with(std::sync::Arc::new(|| 12_345));
        let now = Instant::now();
        let readings = StorageReadings::default();

        assert_eq!(
            m.snapshot_with_at(&readings, now).replication_lag_ms,
            12_345,
            "the snapshot must read the installed source, not the seeded fallback"
        );
        let out = m.render_with_at(&readings, now);
        assert!(
            out.contains("kimmy_replication_lag_seconds 12.345\n"),
            "the render must read the installed source, not the seeded fallback: {out}"
        );
    }

    #[test]
    fn statuses_land_in_the_right_class() {
        let m = Metrics::default();
        for status in [200, 201, 204] {
            m.record_request(status);
        }
        for status in [400, 403, 429] {
            m.record_request(status);
        }
        m.record_request(500);
        m.record_request(304);

        let out = m.render();
        assert!(out.contains("kimmy_requests_total 8"), "{out}");
        assert!(out.contains("class=\"2xx\"} 3"), "{out}");
        assert!(out.contains("class=\"4xx\"} 3"), "{out}");
        assert!(out.contains("class=\"5xx\"} 1"), "{out}");
    }

    #[test]
    fn the_lag_gauge_reads_to_the_millisecond() {
        // ADR-175: the loop divided milliseconds by a thousand into an integer
        // before this ever saw them, so every reading was a whole second,
        // truncated, and an effect of a few seconds could not be read.
        let m = Metrics::default();
        m.compute_replication_lag_with(std::sync::Arc::new(|| 6_384));
        let out = m.render();
        assert!(out.contains("kimmy_replication_lag_seconds 6.384\n"), "{out}");
        assert_eq!(m.snapshot().replication_lag_ms, 6_384, "the bridge reads the same value");
    }

    #[test]
    fn each_ticks_pulls_land_in_their_own_phase_label_and_bucket() {
        // Three phases and four contact ends share one shape, so a phase or
        // a label rendered from its neighbour's row compiles and reads
        // plausibly. Every value here differs from every other, and two
        // ticks must add rather than replace.
        let m = Metrics::default();
        let tick = |serve, wait, apply, contacts| kimmy_cluster::RoundReport {
            pulls: pulls_observed([serve, wait, apply], 10, Some(700), 0, contacts),
            ..Default::default()
        };
        m.record_sync_round(&tick(2, 30, 400, [1, 2, 3, 4]));
        m.record_sync_round(&tick(2, 30, 400, [10, 20, 30, 40]));

        let out = m.render();
        for line in [
            "kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.005\"} 2\n",
            "kimmy_sync_pull_seconds_bucket{phase=\"serve\",le=\"0.001\"} 0\n",
            "kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.025\"} 0\n",
            "kimmy_sync_pull_seconds_bucket{phase=\"wait\",le=\"0.05\"} 2\n",
            "kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.25\"} 0\n",
            "kimmy_sync_pull_seconds_bucket{phase=\"apply\",le=\"0.5\"} 2\n",
            "kimmy_sync_pull_seconds_sum{phase=\"serve\"} 0.004\n",
            "kimmy_sync_pull_seconds_sum{phase=\"wait\"} 0.06\n",
            "kimmy_sync_pull_seconds_sum{phase=\"apply\"} 0.8\n",
            "kimmy_sync_pull_seconds_count{phase=\"apply\"} 2\n",
            "kimmy_sync_pulled_entries_total 20\n",
            "kimmy_sync_entry_wait_seconds_bucket{le=\"0.5\"} 0\n",
            "kimmy_sync_entry_wait_seconds_bucket{le=\"1\"} 2\n",
            "kimmy_sync_entry_wait_seconds_sum 1.4\n",
            "kimmy_sync_contacts_total{ended=\"caught_up\"} 11\n",
            "kimmy_sync_contacts_total{ended=\"budget\"} 22\n",
            "kimmy_sync_contacts_total{ended=\"ceiling\"} 33\n",
            "kimmy_sync_contacts_total{ended=\"failed\"} 44\n",
        ] {
            assert!(out.contains(line), "missing {line:?} in:\n{out}");
        }
    }

    #[test]
    fn the_render_is_parseable_prometheus_text() {
        // Every series needs its HELP and TYPE, and every sample line must be
        // `name value`. A scrape failing on a malformed line loses the whole
        // endpoint, not just the bad series.
        let m = Metrics::default();
        m.record_request(403);
        let out = m.render();

        let mut samples = 0;
        for line in out.lines() {
            if line.starts_with('#') {
                assert!(
                    line.starts_with("# HELP ") || line.starts_with("# TYPE "),
                    "unexpected comment: {line}"
                );
                continue;
            }
            let value = line.rsplit(' ').next().expect("a value");
            // f64 rather than u64: the histogram's `_sum` is in seconds.
            assert!(value.parse::<f64>().is_ok(), "not a numeric sample: {line}");
            samples += 1;
        }
        // 57 scalar sample lines plus three histograms: the latency one's 12
        // buckets, +Inf, sum and count; the writer wait's 8 buckets, +Inf,
        // sum and count (ADR-151); and the writer hold's 7 buckets, +Inf,
        // sum and count for each of the twelve holders (ADR-159); and the
        // backup duration's 10 buckets, +Inf, sum and count (ADR-170). Since
        // ADR-175, six more scalars (pulled entries, clock-ahead pulls, four
        // contact ends), the pull histogram's 16 buckets, +Inf, sum and count
        // for each of three phases, and the entry wait's 11 buckets, +Inf,
        // sum and count. Since ADR-176, for each of the twelve holders five
        // components, three phases, two byte counts, the estimate's bound and
        // the over-count; one scalar for unmeasured CPU; five serve scalars;
        // and the serve walk's 12 buckets, +Inf, sum and count. Since
        // ADR-178, one scalar for embedding skipped for want of a shadow;
        // since ADR-180, one for schema changes a snapshot restore re-logged;
        // since ADR-181, one for expiry declined by the partial filter;
        // since ADR-184, one retry counter per supervised task; since
        // ADR-195, one for sync ticks a reset scheduled; and since ADR-224,
        // one for pulls refused for a hole a snapshot left. (ADR-185's one,
        // for documents an index held because its partial filter could not
        // decide them, went with ADR-238.)
        assert_eq!(
            samples,
            // For whom the spent lives of merge states wait (`kimmy_spent_lives_waits_for`).
            5
            // Webhook give-up counters (`kimmy_webhook_dead_lettered_total`,
            // `kimmy_webhook_dropped_total`).
            + 2
            // Durable cursor lag gauge (`kimmy_durable_cursor_lag_seconds`).
            + 1
            // Push-notify counters (`kimmy_cluster_push_notify_sent_total`,
            // `kimmy_cluster_push_notify_coalesced_total`,
            // `kimmy_cluster_push_notify_woke_pull_total`).
            + 3
            // Since U1, the skipped-entries series for `clock_refused` and the one `origin="other"`
            // sample of `kimmy_sync_clock_refused_total` that exists before any origin is named.
            + 2
            // `kimmy_sync_unsendable_total` (ADR-311).
            + 1
            // `kimmy_request_body_memory_refusals_total` and
            // `kimmy_request_body_memory_held_bytes` (ADR-319).
            + 2
            // `kimmy_page_memory_refusals_total`, `kimmy_page_memory_held_bytes` and
            // `kimmy_page_memory_taken_back_total` (ADR-322).
            + 3
            // `kimmy_sync_register_holes`, `kimmy_sync_register_stops`,
            // `kimmy_sync_register_answer_above_vector_total`, and
            // `kimmy_sync_count_repair_outcomes_total{result="hidden_physical_refused"}`.
            + 4
            // Register detector counters (`kimmy_register_findings_total`,
            // `kimmy_register_repair_failed_total`, `kimmy_register_peer_lacks_total`,
            // `kimmy_register_not_compared_total`, `kimmy_register_state_compared_total`,
            // `kimmy_register_state_differs_total`, `kimmy_register_state_skipped_busy_total`).
            + 7
            // Since ADR-272, the one `origin="other"` sample of `kimmy_register_waiting_for_stage`.
            + 1
            // Since ADR-272 (Q6.6, the resolve row), the scalar `kimmy_register_resolve_fallback_total`.
            + 1
            // Since ADR-272, the scalars `kimmy_snapshot_join_restarts_total` and
            // `kimmy_snapshot_listed_stages_left_total`.
            + 2
            // Since ADR-272 (decision 6), the two `by` samples of `kimmy_register_life_burials_total`.
            + kimmy_storage::LIFE_BURIAL_LABELS.len()
            // Since ADR-272 (decision 5), the scalar `kimmy_register_hidden_creations_total`.
            + 1
            // Since ADR-272, the scalar `kimmy_sync_reserved_names_refused_total`.
            + 1
            // Since ADR-272 (Q6.6, C2c), the two `within_grant` samples of `kimmy_snapshot_documents_skipped_total`.
            + kimmy_storage::SNAPSHOT_SKIP_LABELS.len()
            // Since ADR-272 (Q6.6, C2d), the gauge `kimmy_snapshot_register_carry_bytes`.
            + 1
            // Swap register compaction counters (`kimmy_register_compacted_total{table}`).
            + kimmy_storage::REGISTER_COMPACTED_TABLES.len()
            // Since ADR-272 (decision 15), the three unbound-stage gauges (`kimmy_out_unbound_stages`,
            // `kimmy_out_oldest_unbound_stage_age_seconds`, `kimmy_out_unbound_stage_bytes`).
            + 3
            // Replicated non-insert mutations applied to append-only collections (`kimmy_append_only_replicated_mutation_total`).
            + 1
            // Since Q7 Step 4, `kimmy_loss_records_refused_total` and its six reasons.
            + 6
            // Since Q7 Step 4 (C8), `kimmy_conflicts_resolved_total` and its six kinds.
            + 6
            // Since U1's guard on schema changes, `kimmy_clock_hlc_lead_seconds` and
            // `kimmy_clock_own_stamps_refused_seconds`.
            + 2
            // Since Q7 Step 1, `kimmy_epoch_origins`.
            // The commit log and its checkpoints: seven scalars (`kimmy_storage_blocks_missing` is one), the time writes
            // waited by cause, and the append and the checkpoint histogram, each its buckets, +Inf, sum and count.
            + 7
            + kimmy_storage::LogWait::COUNT
            + kimmy_storage::LOG_APPEND_BUCKETS_US.len() + 3
            + kimmy_storage::CHECKPOINT_BUCKETS_US.len() + 3
            + 1 + 108 + 6 + 17
                + 3 * 19
                + 14
                + 10 * kimmy_storage::WriterHolder::COUNT
                + 12 * kimmy_storage::WriterHolder::COUNT
                + 1
                + 5
                + 15
                // Since ADR-184, one per supervised task: the label set is
                // `kimmy_task::TASKS`, so this counts the tasks rather than a
                // number written twice.
                + kimmy_task::TASKS.len()
                // Since ADR-187, one progress age per background writer, with
                // no startup behind this render to leave any out.
                + PROGRESS_WRITERS.len()
                // A third subscription state, for records that do not decode, was counted here; `invalidated`
                // is removed, so the two states are `active` and `unreadable`, and nothing is added. ADR-189:
                // batches stopped at a creation waiting for the drop purger, a third reason for a skipped
                // entry.
                + 1
                // Replicated schema changes applied, pulled and pushed.
                + 2
                // And those already held, pulled and pushed.
                + 2
                // API refusals answered to a client, by code (ADR-272, decision 7).
                + REFUSED_CODES.len()
                // The swap count, and the burials and loss records of swaps by cause and kind (ADR-272; Q6.5, C2).
                + 1
                + kimmy_storage::OUT_LOSS_KINDS.len()
                + kimmy_storage::OUT_BURIAL_CAUSES.len()
                // The loss records of a swap's `field` cells that were not kept, by reason.
                + kimmy_storage::OUT_LOSS_DROP_REASONS.len()
                // The vector configurations discarded for a swapped name (ADR-272, decision 12; Q6.5-4).
                + 1
                // Replacing `$out` target-changed refusals, by what changed (ADR-272).
                + kimmy_storage::OUT_TARGET_CHANGE_KINDS.len()
                // Vectors made from what a drop removed (ADR-231): not sent to be made, refused, and a client's removed.
                + 3
                // The vector records held aside, what became of them, by outcome, and the rows skipped (ADR-287).
                + 1
                + kimmy_storage::vector_aside::ASIDE_OUTCOMES.len()
                + 1
                // Summary worker series (ADR-290): 14 series / 19 sample lines.
                + 19
                // Peer connections this node failed to serve, by reason.
                + kimmy_cluster::ServeFailure::COUNT
                // Accept errors a listener had, by listener.
                + kimmy_cluster::AcceptListener::COUNT
                // The oplog now, and the walk that last verified the version
                // vector: entries, logical bytes and seconds (ADR-173's
                // addendum of 2026-09-26).
                + 4
                // The repair at the open, kept and rolled back (ADR-204).
                + 2
                // Schema-change confirmations by outcome, and the pushes
                // made for them (ADR-191).
                + kimmy_cluster::ConfirmOutcome::COUNT
                // The restored-member replay, by way and result (ADR-212).
                + 2 * kimmy_cluster::ReplayResult::ALL.len()
                // The most that the page cache and the cache of the vector graphs may take (ADR-316).
                + 2
                // The storage engine's page cache: its fill, its evictions,
                // and its reads hit and missed; only with its statistics.
                + if cfg!(feature = "storage-cache-metrics") { 4 } else { 0 }
                // Windows served, by kind of request and by the path that
                // read them (ADR-197).
                + kimmy_storage::ServeWalk::COUNT * kimmy_storage::WalkPath::COUNT
                // The unique-violations table: ready, backfill rows, and the
                // two ways a call is answered (ADR-200).
                + 4
                // The collection validator's warnings and refusals, and the
                // stored validators that did not parse (ADR-257).
                + 3
                // Local writes an index refused because it could not key the
                // document (ADR-258).
                + 1
                // The aggregations refused for their own limit and for the pool,
                // and the pool's bytes in use (ADR-269).
                + 3
                // Peers by state, and the peers a yielding class waits on
                // (ADR-201).
                + kimmy_cluster::PeerState::ALL.len()
                + kimmy_cluster::OwnerClass::ALL.len()
                + 1
                + crate::ownership::TtlState::ALL.len()
                + 1
                // One-hot over the catching-up marker's states (ADR-202).
                + kimmy_cluster::catchup::STATES.len()
                // The yield evaluator's series (ADR-213), for the owner classes:
                // the class state's three plain states and three causes of
                // stalled, owned, yielding, three transitions, four suppression
                // reasons, five verdicts and three fault kinds; then the ticks, the
                // responsive flag, the off switch and probation.
                + kimmy_cluster::OwnerClass::ALL.len() * (3 + 3 + 1 + 1 + 3 + 4 + 5 + 3)
                + 4
                // And the writer's wedge flag and the age of the hold it judges
                // (ADR-220).
                + 2
                // Pulls refused for a hole a snapshot left (ADR-224).
                + 1
                // The definition digest (B3 half 2): its gauge, three outcomes
                // and one line per deferral reason.
                + 1
                + 3
                + kimmy_storage::DefinitionDefer::ALL.len()
                // The document repair (repair design section 15.2): its outcomes,
                // judgements and rows, the stopped gauge and the switch.
                + kimmy_cluster::DigestRepairOutcome::ALL.len()
                + kimmy_cluster::Judgement::ALL.len()
                + kimmy_cluster::RowResult::ALL.len()
                + 1
                + 1
                // The collected-through horizon.
                + 1
                // And the definition repair's: outcomes, judgements and index results.
                + kimmy_cluster::DigestRepairOutcome::DEFINITION.len()
                + kimmy_cluster::DefinitionJudgement::ALL.len()
                + kimmy_storage::DEFINITION_RESULTS.len()
                // The HNSW graphs served while rebuilt, the builds queued or
                // running, and the highest sampled unreached score among the
                // graphs built here (ADR-245).
                + 3
                // The webhook subscriptions whose events are held up, by its two causes.
                + 2,
            "expected one sample per series: {out}"
        );
    }

    #[test]
    fn latency_buckets_are_cumulative_and_the_sum_is_in_seconds() {
        let m = Metrics::default();
        m.record_latency(Duration::from_micros(200)); // ≤ 250µs
        m.record_latency(Duration::from_micros(200));
        m.record_latency(Duration::from_millis(3)); // ≤ 5ms
        let out = m.render();

        // Cumulative: the 250µs bucket holds 2, everything from 5ms up holds
        // all 3 — a non-cumulative render would break every Prometheus
        // quantile function silently.
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"0.00025\"} 2"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"0.001\"} 2"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"0.005\"} 3"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"+Inf\"} 3"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_count 3"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_sum 0.0034"), "{out}");
    }

    #[test]
    fn an_observation_above_every_bound_reaches_only_inf() {
        let m = Metrics::default();
        m.record_latency(Duration::from_secs(60));
        let out = m.render();
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"10\"} 0"), "{out}");
        assert!(out.contains("kimmy_request_duration_seconds_bucket{le=\"+Inf\"} 1"), "{out}");
    }

    #[test]
    fn the_specific_counters_track_their_statuses() {
        let m = Metrics::default();
        m.record_request(401);
        m.record_request(403);
        m.record_request(403);
        m.record_request(429);

        let out = m.render();
        assert!(out.contains("kimmy_auth_failures_total 1"), "{out}");
        assert!(out.contains("kimmy_authz_denied_total 2"), "{out}");
        assert!(out.contains("kimmy_rate_limited_total 1"), "{out}");
        assert!(out.contains("class=\"4xx\"} 4"), "all four are client errors too: {out}");
    }

    #[test]
    fn counters_start_at_zero_rather_than_being_absent() {
        // A counter that only appears after its first event makes a dashboard
        // show "no data" instead of "nothing has gone wrong yet".
        let out = Metrics::default().render();
        assert!(out.contains("kimmy_authz_denied_total 0"), "{out}");
        assert!(out.contains("kimmy_rate_limited_total 0"), "{out}");
        assert!(out.contains("kimmy_rate_limited_principal_total 0"), "{out}");
    }

    #[test]
    fn a_principal_refusal_is_its_own_series_and_part_of_the_total() {
        // The two are recorded from different places — the total from the
        // status, the split from the extractor — so the relationship an
        // operator relies on (split ≤ total) is one the two call sites have
        // to keep, and this is what holds them to it.
        let m = Metrics::default();
        m.record_principal_rate_limited();
        m.record_request(429);
        m.record_request(429);

        let out = m.render();
        assert!(out.contains("kimmy_rate_limited_total 2"), "{out}");
        assert!(out.contains("kimmy_rate_limited_principal_total 1"), "{out}");
    }

    #[test]
    fn each_runtime_stall_reader_clears_only_its_own_high_water_mark() {
        // The stall gauge is the only series here whose read *clears* what it
        // read, and it has two readers on unrelated schedules: the `/metrics`
        // render and the OTLP bridge. With one mark between them, whichever
        // read first would take the value and leave the other reporting a
        // window it never measured — and on a deployment whose telemetry only
        // leaves through a collector, nothing would ever clear the `/metrics`
        // mark, so the bridged gauge would latch at the worst stall ever seen.
        //
        // Both directions are asserted, because a single mark passes a test
        // that only ever reads one surface.
        let m = Metrics::default();
        m.record_runtime_stall(std::time::Duration::from_micros(1_500));

        // The bridge reads first. It gets the stall, and clears only its own.
        assert_eq!(m.take_runtime_stall_otlp_us(), 1_500);
        assert_eq!(m.take_runtime_stall_otlp_us(), 0, "the bridge's own mark did not clear");
        assert!(
            m.render().contains("kimmy_runtime_stall_seconds 0.0015"),
            "the bridge's read consumed the value /metrics had not yet reported"
        );
        assert!(
            m.render().contains("kimmy_runtime_stall_seconds 0\n"),
            "the /metrics mark did not clear on its own read"
        );

        // And the other way round: /metrics reads first.
        m.record_runtime_stall(std::time::Duration::from_micros(2_500));
        assert!(m.render().contains("kimmy_runtime_stall_seconds 0.0025"));
        assert_eq!(
            m.take_runtime_stall_otlp_us(),
            2_500,
            "a /metrics scrape consumed the stall the bridge had not yet reported"
        );

        // The mark is a maximum, not a last-value, on each surface
        // independently.
        m.record_runtime_stall(std::time::Duration::from_micros(9_000));
        m.record_runtime_stall(std::time::Duration::from_micros(400));
        assert_eq!(m.take_runtime_stall_otlp_us(), 9_000);
    }

    #[test]
    fn a_pushed_window_counts_what_it_applied_as_pushed_and_the_rest_where_a_pull_would() {
        // Applied, not received: the refusal, the decline and the skips are
        // on their own series and not under `via="push"`, and nothing lands
        // under `via="pull"`.
        let m = Metrics::default();
        m.record_pushed(&kimmy_storage::SyncOutcome {
            ddl: 2,
            ddl_held: 3,
            ddl_refused: 1,
            ddl_declined: 1,
            unknown_collection: 1,
            deferred: 1,
            purge_pending: 1,
            clock_refused: 1,
            ..Default::default()
        });
        let s = m.snapshot();
        assert_eq!(s.sync_ddl_applied_push, 2);
        assert_eq!(s.sync_ddl_applied_pull, 0);
        assert_eq!((s.sync_ddl_held_push, s.sync_ddl_held_pull), (3, 0));
        assert_eq!((s.sync_ddl_refused, s.sync_ddl_declined), (1, 1));
        assert_eq!(
            (
                s.sync_entries_skipped_unknown_collection,
                s.sync_entries_skipped_beyond_advertised,
                s.sync_entries_skipped_purge_pending,
                s.sync_entries_skipped_clock_refused
            ),
            (1, 1, 1, 1)
        );
    }

    /// U1: a pulled round's stops and a pushed window's stops land on one skipped-entries series, and the engine's
    /// per-origin count is rendered by origin, with `origin="other"` present before anything is refused.
    #[test]
    fn clock_stops_are_counted_on_the_skipped_series_and_by_origin() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(
            empty.contains("kimmy_sync_clock_refused_total{origin=\"other\"} 0\n"),
            "the series exists before anything is refused"
        );
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            entries_skipped_clock_refused: 3,
            ..Default::default()
        });
        m.record_pushed(&kimmy_storage::SyncOutcome { clock_refused: 2, ..Default::default() });
        let readings = StorageReadings {
            clock_refusals: vec![("ab".to_string(), 4), ("other".to_string(), 6)],
            ..Default::default()
        };
        let out = m.render_with(&readings);
        assert!(
            out.contains("kimmy_sync_entries_skipped_total{reason=\"clock_refused\"} 5\n"),
            "a round's and a push's clock stops are on the skipped series: {out}"
        );
        assert!(out.contains("kimmy_sync_clock_refused_total{origin=\"ab\"} 4\n"));
        assert!(out.contains("kimmy_sync_clock_refused_total{origin=\"other\"} 6\n"));
        assert!(!out.contains("kimmy_sync_clock_refused_total{origin=\"other\"} 0\n"));
    }

    /// ADR-272: the bindings that waited for their stage's creation are rendered by origin, with `origin="other"` present at zero
    /// before any, and the snapshot carries their sum for the OTLP bridge.
    #[test]
    fn bindings_waiting_for_their_stage_are_counted_by_origin_and_summed_for_the_bridge() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(
            empty.contains("kimmy_register_waiting_for_stage{origin=\"other\"} 0\n"),
            "the series exists before anything waits"
        );
        assert!(empty.contains("# TYPE kimmy_register_waiting_for_stage counter\n"));
        let readings = StorageReadings {
            register_waiting: vec![("ab".to_string(), 4), ("other".to_string(), 6)],
            ..Default::default()
        };
        let out = m.render_with(&readings);
        assert!(out.contains("kimmy_register_waiting_for_stage{origin=\"ab\"} 4\n"));
        assert!(out.contains("kimmy_register_waiting_for_stage{origin=\"other\"} 6\n"));
        assert!(!out.contains("kimmy_register_waiting_for_stage{origin=\"other\"} 0\n"));
        assert_eq!(
            m.snapshot_with(&readings).register_waiting_for_stage,
            10,
            "the bridge reads the sum"
        );
    }

    /// ADR-272: a resolution that found the stored visibility row stale renders as a plain counter, present at 0, and reaches the snapshot
    /// the OTLP bridge reads.
    #[test]
    fn stale_resolve_rows_are_a_plain_counter_present_at_zero() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(empty.contains("# TYPE kimmy_register_resolve_fallback_total counter\n"));
        assert!(empty.contains("kimmy_register_resolve_fallback_total 0\n"));
        let readings = StorageReadings { register_resolve_fallbacks: 4, ..Default::default() };
        assert!(m.render_with(&readings).contains("kimmy_register_resolve_fallback_total 4\n"));
        assert_eq!(m.snapshot_with(&readings).register_resolve_fallback, 4);
    }

    /// ADR-272 (decision 5): a creation the register hid renders as a plain counter, present at 0, and reaches the snapshot the OTLP bridge
    /// reads.
    #[test]
    fn hidden_creations_are_a_plain_counter_present_at_zero() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(empty.contains("# TYPE kimmy_register_hidden_creations_total counter\n"));
        assert!(empty.contains("kimmy_register_hidden_creations_total 0\n"));
        let readings = StorageReadings { register_hidden_creations: 3, ..Default::default() };
        assert!(m.render_with(&readings).contains("kimmy_register_hidden_creations_total 3\n"));
        assert_eq!(m.snapshot_with(&readings).register_hidden_creations, 3);
    }

    /// ADR-272: a refused creation under a reserved name renders as a plain counter, present at 0, and reaches the snapshot the OTLP bridge
    /// reads.
    #[test]
    fn reserved_name_refusals_are_a_plain_counter_present_at_zero() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(empty.contains("# TYPE kimmy_sync_reserved_names_refused_total counter\n"));
        assert!(empty.contains("kimmy_sync_reserved_names_refused_total 0\n"));
        let readings = StorageReadings { sync_reserved_names_refused: 3, ..Default::default() };
        assert!(m.render_with(&readings).contains("kimmy_sync_reserved_names_refused_total 3\n"));
        assert_eq!(m.snapshot_with(&readings).sync_reserved_names_refused, 3);
    }

    /// ADR-272 (decision 6): a standing life the register buried renders as a counter per route, each present at 0, and reaches the
    /// snapshot the OTLP bridge reads.
    #[test]
    fn the_life_burials_are_a_counter_per_route_present_at_zero() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(empty.contains("# TYPE kimmy_register_life_burials_total counter\n"));
        for by in kimmy_storage::LIFE_BURIAL_LABELS {
            let line = format!("kimmy_register_life_burials_total{{by=\"{by}\"}} 0\n");
            assert!(empty.contains(&line), "no `{line}` at rest");
        }
        assert_eq!(
            empty.matches("kimmy_register_life_burials_total{").count(),
            2,
            "the two routes and no other"
        );
        let readings = StorageReadings {
            register_life_burials: vec![("seed", 2), ("drop", 5)],
            ..Default::default()
        };
        let page = m.render_with(&readings);
        assert!(page.contains("kimmy_register_life_burials_total{by=\"seed\"} 2\n"));
        assert!(page.contains("kimmy_register_life_burials_total{by=\"drop\"} 5\n"));
        assert_eq!(m.snapshot_with(&readings).register_life_burials, [2, 5]);
    }

    /// ADR-272: a snapshot restarted from its first page, and a listed stage a snapshot left standing, render as plain
    /// counters present at 0, and reach the snapshot the OTLP bridge reads.
    #[test]
    fn the_snapshot_restart_counters_are_plain_counters_present_at_zero() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        for series in
            ["kimmy_snapshot_join_restarts_total", "kimmy_snapshot_listed_stages_left_total"]
        {
            assert!(empty.contains(&format!("# TYPE {series} counter\n")), "{series} has its type");
            assert!(empty.contains(&format!("{series} 0\n")), "{series} is present at 0");
        }
        let readings = StorageReadings {
            snapshot_join_restarts: 3,
            snapshot_listed_stages_left: 5,
            ..Default::default()
        };
        let page = m.render_with(&readings);
        assert!(page.contains("kimmy_snapshot_join_restarts_total 3\n"));
        assert!(page.contains("kimmy_snapshot_listed_stages_left_total 5\n"));
        let snapshot = m.snapshot_with(&readings);
        assert_eq!(snapshot.snapshot_join_restart, 3);
        assert_eq!(snapshot.snapshot_listed_stage_left, 5);
    }

    #[test]
    fn the_pushed_gauges_render_what_was_pushed() {
        // Each of these is *set* from somewhere else — the replication
        // loop's tick report, the dispatcher, the certificate reloader —
        // rather than computed live at the read the way the lag gauge is
        // (see `a_live_replication_lag_source_reaches_both_the_snapshot_and_the_render`
        // and `the_lag_gauge_reads_to_the_millisecond` for that one).
        let m = Metrics::default();
        let now = Instant::now() + Duration::from_secs(100);
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 1,
            backing_off: 1,
            ddl_applied: 0,
            ddl_held: 0,
            ddl_refused: 0,
            ddl_declined: 0,
            divergent_collections: 0,
            divergence_checks: 4,
            divergence_skips: 0,
            divergence_count_compared: 2,
            divergence_count_deferred: 1,
            digest_compared: 0,
            digest_unanswered: 0,
            digest_probed: 0,
            digest_deferred: [0; 12],
            digest_divergent_collections: 0,
            digest_drift_total: 0,
            repair: kimmy_cluster::RepairCounts::default(),
            digest_repair_stopped: 0,
            repair_enabled: false,
            tombstone_horizon_secs: 0,
            definition_compared: 0,
            definition_explained: 0,
            definition_unanswered: 0,
            definition_deferred: [0; 7],
            definition_divergent_collections: 0,
            divergence_last_check: Some(now - Duration::from_secs(30)),
            last_completed_round: None,
            entries_skipped_unknown_collection: 0,
            entries_skipped_beyond_advertised: 0,
            entries_skipped_purge_pending: 0,
            entries_skipped_clock_refused: 0,
            repair_rounds: 0,
            reset: false,
            early_retry: false,
            peers_known: 0,
            discoveries: 0,
            opened: true,
            pulls: kimmy_cluster::PullReport::default(),
            register_holes: 0,
            register_stops: 0,
            register_answer_above_vector: 0,
            count_repair_hidden_refused: 0,
            register_detector: Default::default(),
        });
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 2,
            backing_off: 0,
            ddl_applied: 7,
            ddl_held: 0,
            ddl_refused: 3,
            ddl_declined: 0,
            divergent_collections: 6,
            divergence_checks: 0,
            divergence_skips: 5,
            divergence_count_compared: 0,
            divergence_count_deferred: 4,
            digest_compared: 0,
            digest_unanswered: 0,
            digest_probed: 0,
            digest_deferred: [0; 12],
            digest_divergent_collections: 0,
            digest_drift_total: 0,
            repair: kimmy_cluster::RepairCounts::default(),
            digest_repair_stopped: 0,
            repair_enabled: false,
            tombstone_horizon_secs: 0,
            definition_compared: 0,
            definition_explained: 0,
            definition_unanswered: 0,
            definition_deferred: [0; 7],
            definition_divergent_collections: 0,
            divergence_last_check: Some(now - Duration::from_secs(8)),
            last_completed_round: None,
            entries_skipped_unknown_collection: 0,
            entries_skipped_beyond_advertised: 0,
            entries_skipped_purge_pending: 0,
            entries_skipped_clock_refused: 0,
            repair_rounds: 0,
            reset: false,
            early_retry: false,
            peers_known: 0,
            discoveries: 0,
            opened: true,
            pulls: kimmy_cluster::PullReport::default(),
            register_holes: 0,
            register_stops: 0,
            register_answer_above_vector: 0,
            count_repair_hidden_refused: 0,
            register_detector: Default::default(),
        });
        m.record_ddl_applied_push(11);
        m.record_tls_reload(true);
        m.record_tls_reload(false);
        m.record_tls_reload(false);
        m.record_jwks_refresh(true);
        m.record_jwks_refresh(true);
        m.record_jwks_refresh(false);

        let out = m.render_at(now);
        // The failure signals are pushed per tick: counters accumulate across
        // ticks, the backoff level is the latest tick's (ADR-123).
        assert!(out.contains("kimmy_sync_failures_total 3"), "{out}");
        assert!(out.contains("kimmy_sync_peers_backing_off 0"), "{out}");
        assert!(out.contains("kimmy_sync_ddl_refused_total 3"), "{out}");
        assert!(out.contains("kimmy_sync_ddl_applied_total{via=\"pull\"} 7"), "{out}");
        assert!(out.contains("kimmy_sync_ddl_applied_total{via=\"push\"} 11"), "{out}");
        assert!(
            out.contains("kimmy_sync_divergent_collections 6"),
            "a level, not accumulated: {out}"
        );
        // And the two counters that say whether that level was arrived at by
        // looking (ADR-135). Counters, so they accumulate across the ticks
        // the gauge above replaces: four contacts checked, five skipped.
        assert!(
            out.contains("kimmy_sync_divergence_checks_total{outcome=\"ran\"} 4"),
            "a counter, not a level: {out}"
        );
        assert!(
            out.contains("kimmy_sync_divergence_checks_total{outcome=\"skipped\"} 5"),
            "a counter, not a level: {out}"
        );
        // The count half's pair accumulates too, and the age is computed
        // at the read from the latest tick's instant (ADR-145, ADR-154): a
        // check thirty seconds before the read at the first tick, eight
        // before it at the second, and the gauge says eight.
        assert!(
            out.contains("kimmy_sync_divergence_count_probes_total{outcome=\"compared\"} 2"),
            "a counter, not a level: {out}"
        );
        assert!(
            out.contains("kimmy_sync_divergence_count_probes_total{outcome=\"deferred\"} 5"),
            "a counter, not a level: {out}"
        );
        assert!(
            out.contains("kimmy_sync_divergence_check_age_seconds 8"),
            "a level, not accumulated: {out}"
        );
        assert!(out.contains("kimmy_tls_reloads_total{outcome=\"ok\"} 1"), "{out}");
        assert!(out.contains("kimmy_tls_reloads_total{outcome=\"failed\"} 2"), "{out}");
        // A node that stops being able to reach its identity provider keeps
        // serving until the provider rotates, so the failed count is the only
        // warning there is (ADR-064).
        assert!(out.contains("kimmy_jwks_refresh_total{outcome=\"ok\"} 2"), "{out}");
        assert!(out.contains("kimmy_jwks_refresh_total{outcome=\"failed\"} 1"), "{out}");
    }

    /// **An age before the first completion is the time since the process
    /// started, never 0** (ADR-187). This is the load-bearing detail: 0 is
    /// what a writer that finished a moment ago reads, so a member that had
    /// never checked anything reported the freshest possible reading, and
    /// read it most confidently when it knew least. It is also the
    /// "simplification" most likely to be made again.
    #[test]
    fn an_age_before_the_first_completion_is_the_time_since_start_never_zero() {
        let m = Metrics::default();
        // A tick in which every round failed: it reports, and nothing in it
        // completed or checked.
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 1,
            divergence_skips: 1,
            ..Default::default()
        });
        let later = m.started + Duration::from_secs(90);
        let out = m.render_at(later);
        assert!(out.contains("kimmy_sync_divergence_check_age_seconds 90\n"), "{out}");
        for writer in PROGRESS_WRITERS {
            let row = format!("kimmy_task_progress_age_seconds{{task=\"{writer}\"}} 90\n");
            assert!(out.contains(&row), "{writer}: {out}");
        }
        let snapshot = m.snapshot_with_at(&StorageReadings::default(), later);
        assert_eq!(snapshot.sync_divergence_check_age_secs, 90);
        assert_eq!(snapshot.task_progress_age_secs, [Some(90); PROGRESS_WRITERS.len()]);
    }

    /// Each writer's age resets when that writer completes, and only that
    /// writer's: a completion recorded under the wrong name would leave a dead
    /// writer reading fresh.
    #[test]
    fn each_writer_resets_its_own_age_and_no_other() {
        let m = Metrics::default();
        let later = m.started + Duration::from_secs(90);
        let ages = |m: &Metrics| m.snapshot_with_at(&StorageReadings::default(), later);
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            last_completed_round: Some(later - Duration::from_secs(4)),
            ..Default::default()
        });
        assert_eq!(
            ages(&m).task_progress_age_secs,
            [Some(90), Some(90), Some(4), Some(90), Some(90), Some(90), Some(90), Some(90)],
            "only replication's, in {PROGRESS_WRITERS:?}"
        );
        // Stamped with the clock, which is 90 s short of `later`.
        m.record_runtime_stall(Duration::ZERO);
        m.set_webhook_backlog(0);
        let got = ages(&m).task_progress_age_secs;
        let slot = |writer| got[progress_slot(writer)];
        assert_eq!(slot("drop_purger"), Some(90), "the drop purger made no progress: {got:?}");
        assert_eq!(slot("embedding_worker"), Some(90), "nor the embedding worker: {got:?}");
        assert_eq!(slot("replication"), Some(4), "{got:?}");
        assert!(slot("stall_probe").is_some_and(|a| a < 90), "the stall probe woke: {got:?}");
        assert!(
            slot("webhook_dispatcher").is_some_and(|a| a < 90),
            "the dispatcher completed a pass: {got:?}"
        );
    }

    /// A writer with nothing new to report keeps ageing: two reads, no writes
    /// between them, two different ages. An age stored at the write, rather
    /// than subtracted at the read, is frozen with the gauges it qualifies.
    #[test]
    fn an_age_rises_between_reads_when_nothing_is_written() {
        let m = Metrics::default();
        let at = m.started + Duration::from_secs(10);
        m.record_sync_round(&kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            last_completed_round: Some(at),
            ..Default::default()
        });
        let age = |now| {
            m.snapshot_with_at(&StorageReadings::default(), now).task_progress_age_secs
                [progress_slot("replication")]
        };
        assert_eq!(age(at + Duration::from_secs(5)), Some(5));
        assert_eq!(age(at + Duration::from_secs(500)), Some(500));
    }

    /// Only the writers this node runs have a row, fixed once (ADR-187): no
    /// clustering means no replication loop, and a row for it would climb for
    /// ever or read 0, and both are lies.
    #[test]
    fn a_writer_this_node_does_not_run_has_no_row() {
        let m = Metrics::default();
        m.fix_progress_writers(&["stall_probe", "session_invalidator", "webhook_dispatcher"]);
        // A second call, as a restart of the fixing code would make, changes
        // nothing: the label set is the same on every scrape.
        m.fix_progress_writers(&PROGRESS_WRITERS);
        let out = m.render();
        let rows: Vec<&str> =
            out.lines().filter(|l| l.starts_with("kimmy_task_progress_age_seconds{")).collect();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert!(rows[0].starts_with("kimmy_task_progress_age_seconds{task=\"stall_probe\"}"));
        assert!(
            rows[1].starts_with("kimmy_task_progress_age_seconds{task=\"webhook_dispatcher\"}")
        );
        let later = m.started + Duration::from_secs(90);
        let snapshot = m.snapshot_with_at(&StorageReadings::default(), later);
        for writer in ["drop_purger", "embedding_worker", "replication"] {
            assert_eq!(snapshot.task_progress_age_secs[progress_slot(writer)], None, "{writer}");
        }
        // And with no replication loop there is no divergence check to age: a
        // standalone node's age reads 0, not the time since it started, or
        // the documented alert would fire on it for ever.
        assert_eq!(snapshot.sync_divergence_check_age_secs, 0);
    }

    #[test]
    fn every_progress_writer_is_a_supervised_task_or_thread() {
        for writer in PROGRESS_WRITERS {
            assert!(
                kimmy_task::TASKS.contains(&writer) || kimmy_task::THREADS.contains(&writer),
                "{writer} is supervised under no name"
            );
        }
    }

    /// The age is computed when it is read, not when the loop pushed it
    /// (ADR-154). Under ADR-145 the loop computed the age at the end of its
    /// tick and this type stored the number, so a loop whose tick did not
    /// end — stuck behind the single writer for over an hour, in the round
    /// that found this — left the age reading the same number on every
    /// scrape: the series that exists to say the gauge is stale was frozen
    /// with the gauge. Now the loop reports the instant of the check and
    /// every render and snapshot subtracts it from its own clock, so the
    /// age rises through a stuck tick exactly as it rises through a run of
    /// failed rounds, and a scrape needs nothing from the loop to read it.
    ///
    /// The stuck loop is simulated by what it is: a check is recorded, and
    /// `record_sync_round` is never called again.
    #[test]
    fn the_check_age_is_computed_when_it_is_read_so_a_stuck_loop_cannot_freeze_it() {
        let m = Metrics::default();
        let checked = Instant::now();
        let tick = |at: Option<Instant>| kimmy_cluster::RoundReport {
            digest_asks: Vec::new(),
            repairs_planned: Vec::new(),
            failed: 0,
            backing_off: 0,
            ddl_applied: 0,
            ddl_held: 0,
            ddl_refused: 0,
            ddl_declined: 0,
            divergent_collections: 0,
            divergence_checks: usize::from(at == Some(checked)),
            divergence_skips: 0,
            divergence_count_compared: 0,
            divergence_count_deferred: 0,
            digest_compared: 0,
            digest_unanswered: 0,
            digest_probed: 0,
            digest_deferred: [0; 12],
            digest_divergent_collections: 0,
            digest_drift_total: 0,
            repair: kimmy_cluster::RepairCounts::default(),
            digest_repair_stopped: 0,
            repair_enabled: false,
            tombstone_horizon_secs: 0,
            definition_compared: 0,
            definition_explained: 0,
            definition_unanswered: 0,
            definition_deferred: [0; 7],
            definition_divergent_collections: 0,
            divergence_last_check: at,
            last_completed_round: None,
            entries_skipped_unknown_collection: 0,
            entries_skipped_beyond_advertised: 0,
            entries_skipped_purge_pending: 0,
            entries_skipped_clock_refused: 0,
            repair_rounds: 0,
            reset: false,
            early_retry: false,
            peers_known: 0,
            discoveries: 0,
            opened: true,
            pulls: kimmy_cluster::PullReport::default(),
            register_holes: 0,
            register_stops: 0,
            register_answer_above_vector: 0,
            count_repair_hidden_refused: 0,
            register_detector: Default::default(),
        };
        let age_in = |out: &str| -> u64 {
            out.lines()
                .find_map(|l| l.strip_prefix("kimmy_sync_divergence_check_age_seconds "))
                .and_then(|v| v.parse().ok())
                .unwrap_or_else(|| panic!("no age line: {out}"))
        };

        // The tick that ran the check reports its instant, and a read at
        // that instant says the reading is fresh.
        m.record_sync_round(&tick(Some(checked)));
        assert_eq!(age_in(&m.render_at(checked)), 0, "just checked");

        // The loop's next tick starts and never ends. Nothing is pushed for
        // ninety seconds, then for an hour; the age is what a scrape at each
        // moment computes, and it rises. Under ADR-145 every one of these
        // reads would have said 0.
        let ninety = checked + Duration::from_secs(90);
        assert_eq!(age_in(&m.render_at(ninety)), 90, "the render computes the age at the read");
        assert_eq!(
            m.snapshot_with_at(&StorageReadings::default(), ninety).sync_divergence_check_age_secs,
            90,
            "the snapshot the OTLP bridge exports carries the same computed age"
        );
        let hour = checked + Duration::from_secs(3_600);
        assert_eq!(age_in(&m.render_at(hour)), 3_600, "and keeps rising while nothing is pushed");

        // A tick that completed without a check — every round failed, say —
        // carries the old instant, and the age goes on rising from it.
        m.record_sync_round(&tick(Some(checked)));
        let later = hour + Duration::from_secs(5);
        assert_eq!(age_in(&m.render_at(later)), 3_605, "a tick without a check resets nothing");

        // A check resets it, and the reset is the loop's to make: a fresh
        // instant, and the age is measured from there.
        let rechecked = later;
        m.record_sync_round(&tick(Some(rechecked)));
        assert_eq!(age_in(&m.render_at(rechecked)), 0, "a check resets the age");
        assert_eq!(age_in(&m.render_at(rechecked + Duration::from_secs(12))), 12);
    }
    #[test]
    fn resident_memory_is_read_from_the_two_status_lines_in_bytes() {
        // The shape the kernel prints: a tab after the colon, right-aligned
        // digits, the unit always kB. Order and surrounding lines are the
        // kernel's business, so the fixture carries neighbours.
        let status = "Name:\tkimmyd\nVmPeak:\t 2233104 kB\nVmSize:\t 2101972 kB\n\
                      VmHWM:\t 2097152 kB\nVmRSS:\t  696320 kB\nRssAnon:\t  690000 kB\n\
                      Threads:\t9\n";
        let m = ProcessMemory::parse(status);
        assert_eq!(m.resident_bytes, 696_320 * 1024);
        assert_eq!(m.peak_resident_bytes, 2_097_152 * 1024);

        // `VmSize` and `VmPeak` share a prefix character run with nothing
        // here, but `RssAnon` and `VmRSS` must not be confused: the match is
        // on the field name at the start of the line, not on a substring.
        let m = ProcessMemory::parse("RssAnon:\t 1 kB\nVmRSSx:\t 2 kB\n");
        assert_eq!(m, ProcessMemory::default());
    }

    #[test]
    fn a_missing_or_malformed_line_reads_as_zero_and_leaves_the_other_field() {
        // A kernel that stopped printing one of the two, or a line that is
        // not a number, must not take the other reading with it. Zero is
        // what the HELP text promises for "not available".
        let m = ProcessMemory::parse("VmRSS:\t 12 kB\n");
        assert_eq!(m, ProcessMemory { resident_bytes: 12 * 1024, peak_resident_bytes: 0 });
        let m = ProcessMemory::parse("VmRSS:\t lots kB\nVmHWM:\t 3 kB\n");
        assert_eq!(m, ProcessMemory { resident_bytes: 0, peak_resident_bytes: 3 * 1024 });
        assert_eq!(ProcessMemory::parse(""), ProcessMemory::default());
    }

    /// The kernel's `VmHWM` read lower than an earlier reading's `VmRSS` on a
    /// real node (round 0500: 249360384 then 248778752, ten seconds apart, no
    /// restart). The gauge is the most this process has seen.
    #[test]
    fn a_peak_the_kernel_reports_lower_than_one_already_seen_does_not_make_the_gauge_fall() {
        use std::sync::atomic::AtomicU64;
        let seen = AtomicU64::new(0);
        let status =
            |rss_kb: u64, hwm_kb: u64| format!("VmHWM:\t {hwm_kb} kB\nVmRSS:\t {rss_kb} kB\n");
        let first_kb = 249_360_384 / 1024;
        let second_kb = 248_778_752 / 1024;
        let first = ProcessMemory::fold(ProcessMemory::parse(&status(first_kb, first_kb)), &seen);
        let raw = ProcessMemory::parse(&status(second_kb, second_kb));
        assert!(
            raw.peak_resident_bytes < first.peak_resident_bytes,
            "premise: the kernel's peak fell"
        );
        let second = ProcessMemory::fold(raw, &seen);
        assert_eq!(second.peak_resident_bytes, 249_360_384, "the gauge fell with the kernel's");
        assert_eq!(second.resident_bytes, 248_778_752, "the current figure is the kernel's");
    }

    /// The peak is never below the current figure, whatever the kernel's mark
    /// says: the mark is updated lazily, and the current size can pass it.
    #[test]
    fn the_peak_is_never_below_the_current_figure() {
        use std::sync::atomic::AtomicU64;
        let seen = AtomicU64::new(0);
        let raw = ProcessMemory::parse("VmHWM:\t 100 kB\nVmRSS:\t 300 kB\n");
        let m = ProcessMemory::fold(raw, &seen);
        assert_eq!(m.peak_resident_bytes, 300 * 1024);
        assert!(m.peak_resident_bytes >= m.resident_bytes);
        // A mark above the current size is the peak.
        let high = AtomicU64::new(0);
        let m =
            ProcessMemory::fold(ProcessMemory::parse("VmHWM:\t 700 kB\nVmRSS:\t 200 kB\n"), &high);
        assert_eq!(m.peak_resident_bytes, 700 * 1024);
        // And a kernel that prints no mark at all.
        let m = ProcessMemory::fold(ProcessMemory::parse("VmRSS:\t 500 kB\n"), &seen);
        assert_eq!(m.peak_resident_bytes, 500 * 1024);
        // Nothing seen stays zero: a platform without /proc.
        let none = AtomicU64::new(0);
        assert_eq!(ProcessMemory::fold(ProcessMemory::default(), &none), ProcessMemory::default());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_live_reading_is_non_zero_on_linux_and_the_peak_is_at_least_the_current() {
        // The claim the two series make: on the target the release binary
        // ships for, the numbers are the kernel's and not the placeholder.
        let m = ProcessMemory::read();
        assert!(m.resident_bytes > 0, "{m:?}");
        assert!(m.peak_resident_bytes >= m.resident_bytes, "{m:?}");
        // And it does not fall between readings, as the process's own lives.
        let again = ProcessMemory::read();
        assert!(again.peak_resident_bytes >= m.peak_resident_bytes, "{m:?} then {again:?}");
        // Recorded in the process-wide maximum the next reading is folded into.
        assert!(PEAK_SEEN.load(std::sync::atomic::Ordering::Relaxed) >= again.peak_resident_bytes);
    }

    #[test]
    fn the_api_refused_series_render_at_zero_for_every_code_before_any_refusal() {
        // From the fixed array and never from what has been seen, as `kimmy_loss_records_refused_total` is: a series that appears
        // only once it has moved cannot be told apart from one that does not exist.
        let page = Metrics::default().render_with(&StorageReadings::default());
        for code in ["stage_collection", "swap_in_progress", "clock_ahead"] {
            let line = format!("kimmy_api_refused_total{{code=\"{code}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        assert_eq!(
            page.matches("kimmy_api_refused_total{").count(),
            3,
            "three series and no `other`"
        );
    }

    #[test]
    fn the_swap_burial_and_loss_series_render_at_zero_for_every_label_before_anything_happened() {
        // From the fixed arrays and never from what has been seen: a series that appears only once it has moved cannot be told apart from
        // one that does not exist, and the two that nothing feeds yet (`orphan`, the loss records) must read 0, not be absent.
        let page = Metrics::default().render_with(&StorageReadings::default());
        assert!(
            page.contains("kimmy_out_swaps_total 0\n"),
            "no `kimmy_out_swaps_total 0` in the page at rest"
        );
        for kind in kimmy_storage::OUT_LOSS_KINDS {
            let line = format!("kimmy_out_loss_records_total{{kind=\"{kind}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        for reason in kimmy_storage::OUT_LOSS_DROP_REASONS {
            let line = format!("kimmy_out_loss_records_dropped_total{{reason=\"{reason}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        for cause in kimmy_storage::OUT_BURIAL_CAUSES {
            let line = format!("kimmy_out_buried_total{{cause=\"{cause}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        for table in kimmy_storage::REGISTER_COMPACTED_TABLES {
            let line = format!("kimmy_register_compacted_total{{table=\"{table}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        assert!(
            page.contains("kimmy_out_vector_config_discarded_total 0\n"),
            "no `kimmy_out_vector_config_discarded_total 0` in the page at rest"
        );
        assert!(
            page.contains("kimmy_append_only_replicated_mutation_total 0\n"),
            "no `kimmy_append_only_replicated_mutation_total 0` in the page at rest"
        );
        for what in kimmy_storage::OUT_TARGET_CHANGE_KINDS {
            let line = format!("kimmy_out_target_changed_total{{what=\"{what}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        assert!(
            page.contains("kimmy_out_unbound_stages 0\n"),
            "no `kimmy_out_unbound_stages 0` in the page at rest"
        );
        assert!(
            page.contains("kimmy_out_oldest_unbound_stage_age_seconds 0\n"),
            "no `kimmy_out_oldest_unbound_stage_age_seconds 0` in the page at rest"
        );
        assert!(
            page.contains("kimmy_out_unbound_stage_bytes 0\n"),
            "no `kimmy_out_unbound_stage_bytes 0` in the page at rest"
        );
        for label in kimmy_storage::SNAPSHOT_SKIP_LABELS {
            let line =
                format!("kimmy_snapshot_documents_skipped_total{{within_grant=\"{label}\"}} 0\n");
            assert!(page.contains(&line), "no `{line}` in the page at rest");
        }
        assert_eq!(
            page.matches("kimmy_snapshot_documents_skipped_total{").count(),
            2,
            "the two values of the label and no other"
        );
        assert!(
            page.contains("kimmy_snapshot_register_carry_bytes 0\n"),
            "no `kimmy_snapshot_register_carry_bytes 0` in the page at rest"
        );
        assert_eq!(
            page.matches("kimmy_out_buried_total{").count(),
            4,
            "the four causes and no `other`"
        );
        assert_eq!(
            page.matches("kimmy_register_compacted_total{").count(),
            3,
            "the three compacted register tables and no `other`"
        );
        assert_eq!(
            page.matches("kimmy_out_loss_records_total{").count(),
            2,
            "the two kinds and no `other`"
        );
        assert_eq!(
            page.matches("kimmy_out_loss_records_dropped_total{").count(),
            2,
            "the two reasons and no `other`"
        );
        assert_eq!(
            page.matches("kimmy_out_target_changed_total{").count(),
            3,
            "the three causes and no `other`"
        );
    }

    #[test]
    fn a_refusal_counts_under_its_own_code_and_no_other_code_counts_at_all() {
        let m = Metrics::default();
        for (slot, code) in REFUSED_CODES.iter().enumerate() {
            m.record_refused(*code);
            let seen = m.snapshot().api_refused;
            let mut want = [0u64; REFUSED_CODES.len()];
            want[slot] = 1;
            assert_eq!(
                seen,
                want,
                "{}: one refusal moves its own series by one and nothing else",
                code.as_str()
            );
            m.api_refused[slot].store(0, Ordering::Relaxed);
        }
        // every code that is not one of the three, whatever its status: counted nowhere
        for code in crate::error::ErrorCode::ALL {
            if REFUSED_CODES.contains(&code) {
                continue;
            }
            m.record_refused(code);
        }
        assert_eq!(
            m.snapshot().api_refused,
            [0; REFUSED_CODES.len()],
            "a code outside the three (a 503 `writer_busy`, a 400 `bad_request`, ...) moves none of them"
        );
    }

    #[test]
    fn snapshot_pull_age_renders_only_when_held_and_bridges_max() {
        let m = Metrics::default();
        let empty = m.render_with(&StorageReadings::default());
        assert!(empty.contains("# TYPE kimmy_snapshot_pull_age_seconds gauge\n"));
        assert!(
            !empty.contains("kimmy_snapshot_pull_age_seconds{"),
            "no sample line when no whole-database pull is held: {empty}"
        );
        assert_eq!(m.snapshot_with(&StorageReadings::default()).snapshot_pull_max_age_secs, 0);

        let readings = StorageReadings {
            snapshot_pull_ages_ms: vec![
                ("peer-a".to_string(), 12_500),
                ("peer-b".to_string(), 47_900),
            ],
            ..Default::default()
        };
        let rendered = m.render_with(&readings);
        assert!(rendered.contains("kimmy_snapshot_pull_age_seconds{peer=\"peer-a\"} 12.5\n"));
        assert!(rendered.contains("kimmy_snapshot_pull_age_seconds{peer=\"peer-b\"} 47.9\n"));
        assert_eq!(m.snapshot_with(&readings).snapshot_pull_max_age_secs, 47);
    }
}
