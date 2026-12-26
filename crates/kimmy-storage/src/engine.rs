//! The storage engine.

use kimmy_core::{Epoch, Origin};
use std::path::Path;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(test)]
use kimmy_core::vector_meta;
use kimmy_core::{
    CollectionId, DocId, Error as CoreError, Hlc, HlcClock, NodeId, OpKind, OplogEntry, Stamp,
};
use parking_lot::{Condvar, Mutex};
use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata};
use tokio::sync::broadcast;
use tracing::{debug, info, warn};

use crate::codec;
use crate::error::{Result, StorageError};
use crate::expiry::ExpiryCursor;
use crate::meta::{CollectionMeta, DatabaseMeta};
use crate::replicated_tables::ReplicatedTables;
use crate::tables;

/// How many change events are buffered per subscriber before it is considered
/// too slow. A lagging subscriber is told to resubscribe rather than being
/// allowed to stall writers.
const EVENT_BUFFER: usize = 1024;

/// Whether [`Engine::collections`] reports a vector shadow collection that
/// stands beside its parent in the same database.
///
/// `Hidden` is the ADR-138 rule: a shadow whose parent is present is the
/// owning member's lifecycle lag, not a divergence, so the cross-member
/// existence check leaves it out; an orphaned shadow — parent gone — is
/// residue and stays in under either value. `Included` hides nothing. The
/// ids `Hidden` removes are exactly the ones a vector index is keyed by, so
/// anything reconciling the index cache must ask for `Included`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PairedShadows {
    /// Leave out a shadow whose parent is present (ADR-138).
    Hidden,
    /// Report every collection there is.
    Included,
}

/// The repairs redb made when an engine opened its store, after an unclean
/// stop, by outcome: at most one in all, since a process opens its store once
/// (ADR-204). `kimmy_store_repairs_total{rolled_back}`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RepairsAtOpen {
    /// Repairs that kept every commit.
    pub kept: u64,
    /// Repairs that rolled back the latest commit, which failed verification.
    pub rolled_back: u64,
}

/// Why a swap's physical was buried, in the order `kimmy_out_buried_total{cause}` renders them: `bound_out` (a later event of the name
/// became visible and the loser rule buried it), `doomed` (a stage that can never be visible, buried with the event that proves it),
/// `orphan` (a stage its creator abandoned, `AbandonStage`) and `drop` (a drop of the name or of its database).
pub const OUT_BURIAL_CAUSES: [&str; 4] = ["bound_out", "doomed", "orphan", "drop"];
/// The values of the `table` label of `kimmy_register_compacted_total`, in the order it renders them:
/// `events` (`REGISTER`), `stages` (`REGISTER_STAGES`), and `names` (`REGISTER_NAMES`).
pub const REGISTER_COMPACTED_TABLES: [&str; 3] = ["events", "stages", "names"];
/// The values of the `within_grant` label of `kimmy_snapshot_documents_skipped_total`, in the order it
/// renders them: whether the stamp of a document a snapshot page carried and this member skipped is at
/// or below the snapshot's grant.
pub const SNAPSHOT_SKIP_LABELS: [&str; 2] = ["true", "false"];
/// The values of the `by` label of `kimmy_register_life_burials_total`, in the order it renders them: the route by which the register buried
/// a life a member made over a drop of its name (ADR-272, decision 6): `seed` (the seed from the identity's tombstone, when a stage created
/// below the drop is met after the life) and `drop` (a replicated drop that takes effect as a logical drop over a life made after it).
pub const LIFE_BURIAL_LABELS: [&str; 2] = ["seed", "drop"];
/// Why the settle pass buried a physical: the slot of its cause in [`OUT_BURIAL_CAUSES`]. Read from the pass, never stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuryCause {
    /// The loser rule: a later event of the name is visible and this physical is not the one it serves.
    BoundOut = 0,
    /// A stage no event can make visible, buried with the event that proves it.
    Doomed = 1,
    /// A stage its creator abandoned before any binding of it (`AbandonStage`), buried at the abandon's stamp.
    Orphan = 2,
    /// A logical drop of the name is visible, or a database's drop buried a stage whole.
    Drop = 3,
}

/// The kinds of loss record of a swap, in the order `kimmy_out_loss_records_total{kind}` renders them. `snapshot_delete` is reserved.
pub const OUT_LOSS_KINDS: [&str; 2] = ["late_write", "snapshot_delete"];

/// Why a loss record of a swap's `field` cell was not kept, in the order `kimmy_out_loss_records_dropped_total{reason}` renders them:
/// `outranked` (its document's window of `K` leaves it out, so it was refused where it entered, or was never made) and `evicted` (a
/// record the window prefers entered a full window and it was one it no longer keeps). The counter counts judgements: a key judged
/// again, by another route, is counted again.
pub const OUT_LOSS_DROP_REASONS: [&str; 2] = ["outranked", "evicted"];

/// What an open reads, or makes, of who this member is; see `Engine::load_identity`.
struct Identity {
    node_id: NodeId,
    epoch: Epoch,
    /// This open minted the epoch.
    minted: bool,
    /// The epoch is the one the store was founded with.
    founding_epoch: bool,
}

/// A point at which a test can make this engine's storage fail
/// ([`Engine::fail_next_for_test`]).
#[cfg(any(test, feature = "test-hooks"))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailPoint {
    /// A snapshot page's apply, before anything of the page is written.
    SnapshotPageApply,
    /// A snapshot page's apply, after the page is committed and its progress moved.
    SnapshotPageAfterCommit,
    /// [`Engine::apply_batch`]: what a replay of this member's own origin applies with.
    BatchApply,
    /// A read of the witnessed vector.
    WitnessedRead,
    /// [`Engine::persist_met_a_peer`]'s write, before anything of it is written.
    MetPeerWrite,
    /// [`Engine::own_parked_events`]: the read of this member's own parked stamps.
    ParkedStampsRead,
    /// The read of a collection's changes held under a mark, at or below its removal's time.
    HeldStampsRead,
    /// The post-grant database tombstone sweep after a whole-database snapshot commits.
    PostGrantDatabaseSweep,
    /// The mint of an abandon, before anything of it is written ([`Engine::abandon_out_stage`] and the abandon a refused bind mints).
    OutStageAbandon,
}

/// What an armed fault's error says.
#[cfg(any(test, feature = "test-hooks"))]
pub const ARMED_FAULT: &str = "a fault a test armed";

pub struct Engine {
    /// Which commits are flushed, and the last flushed state for the consumers of the oplog (ADR-303). Before `db`,
    /// so that a snapshot it keeps is let go first.
    pub(crate) flushed_reads: crate::flushed_reads::FlushedReads,
    db: Database,
    /// Whether the storage has hit an I/O error, shared with the backend that
    /// records it (ADR-188).
    health: std::sync::Arc<crate::health::StorageHealth>,
    node_id: NodeId,
    /// This member's epoch, minted at the open that found none (`tables::META_EPOCH`). With
    /// the node it is the origin of every local write.
    epoch: Epoch,
    /// Where a replay of this node's own origin asks a peer from (ADR-202), read
    /// when the store was opened, before this run wrote anything: see
    /// [`Engine::own_position_at_open`].
    own_position_at_open: Hlc,
    /// The repair redb made when this engine opened the store, if it made one
    /// (ADR-204).
    repairs_at_open: RepairsAtOpen,
    /// Guards the HLC. Every write takes this briefly to mint a stamp, so it
    /// must never be held across a redb commit.
    clock: Mutex<HlcClock>,
    events: broadcast::Sender<Arc<OplogEntry>>,
    /// Collections buried without an entry of their own, one notice per burial
    /// or per sweep (ADR-229): what ends a collection-scope change stream and
    /// makes the vector cache forget a graph when no `DropCollection` entry
    /// will say so.
    pub(crate) buried: broadcast::Sender<Arc<crate::database_tombstone::Buried>>,
    /// The last `(tombstone, generation)` each database was swept at, so a
    /// page or a redelivered entry that changes nothing costs no walk of its
    /// collections (ADR-229). Written only after a sweep succeeds.
    pub(crate) swept: Mutex<std::collections::HashMap<String, (Stamp, u64)>>,
    /// Bumped by every commit that can change which collections a database
    /// holds: a schema change that writes metadata alone, a creation or a
    /// burial. The sweep's memo is valid only at the generation it was made at.
    pub(crate) collections_generation: std::sync::atomic::AtomicU64,
    /// The name of each standing collection by its id, seeded once at [`Engine::open_with`] from
    /// `tables::COLLECTIONS` and kept by commits under the writer. Every lookup of a collection by id goes through
    /// it ([`Engine::collection_by_id`]), and [`Engine::create_collection_in_txn`] checks for 64-bit id hash
    /// collisions with it; both read one row of `tables::COLLECTIONS` and none of the others.
    pub(crate) collection_names: crate::collection_names::CollectionNames,
    /// Bumped once a commit that can change what the register says of a collection has landed: one that
    /// settled a swapped name (a stage's creation, a binding, an abandon, a logical drop, a recreation),
    /// changed the catalogue or buried a physical; and by every burial notice ([`Self::send_buried`]). What
    /// a database or cluster stream keeps of the register (`watch::Served`) is valid only at the generation
    /// it was read at, read before the read.
    pub(crate) register_generation: std::sync::atomic::AtomicU64,
    /// Bumped whenever a collection's vectors change.
    ///
    /// An in-memory vector index is built from a snapshot and cannot see later
    /// writes. Counting vectors to detect that would be O(n) per query, and a
    /// count misses the case where one document is deleted and another added.
    /// A counter is exact and free.
    vector_generations: Mutex<std::collections::HashMap<CollectionId, u64>>,
    /// Per-collection `DOCS` write generation, bumped on commit for every collection whose `DOCS`
    /// table was written or removed in the transaction.
    docs_generations: Mutex<std::collections::HashMap<CollectionId, u64>>,
    /// For a collection absent here, the coverage of the scoped pages that left it
    /// absent from a sender holding no life of it (ADR-236 item 4). A definition that
    /// coverage names is one its sender processed and holds no life for: history here,
    /// as it is there, whoever serves it (`Engine::answered_by_a_page`). Kept in memory:
    /// after a restart a stop at such a definition asks for the page again, once.
    pub(crate) answered_absent:
        Mutex<std::collections::HashMap<CollectionId, kimmy_core::VersionVector>>,
    /// For a collection id whose scoped snapshot answered that the name is swapped (identity),
    /// the sender's coverage. Read by the gone arm of `judge_document` before `Step::Unknown`.
    /// Never populated for stage or recreation physicals. Kept in memory only.
    pub(crate) answered_name_swapped:
        Mutex<std::collections::HashMap<CollectionId, kimmy_core::VersionVector>>,
    /// Test hook: override the chunk size (rows per transaction) used by chunked register carry
    /// apply on the last page of a whole-database snapshot. `0` means use the default chunk size.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) register_apply_chunk_for_test: std::sync::atomic::AtomicUsize,
    /// Test hook: how many staged version rows each chunk of a grant's merge of the carried versions held, in order.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) staged_version_chunks_for_test: Mutex<Vec<usize>>,
    /// Where the database file lives, kept so that size can be reported
    /// without the caller having to remember what it opened.
    path: std::path::PathBuf,
    /// Unique constraints broken by merging replicated writes, since start.
    ///
    /// A counter rather than only a log line so the condition is visible on the
    /// metrics endpoint without anyone having to be watching a stream when it
    /// happens — see [ADR-020](../../../docs/decisions.md).
    unique_violations: std::sync::atomic::AtomicU64,
    /// Documents filed under an index's unkeyed run, since start: stored,
    /// but with no key the index could derive for them, so every scan of that
    /// index rechecks them (ADR-139). Replicated writes, backfills and a
    /// rewind count here, because they file them (a local write is refused,
    /// ADR-258, and counts in `unkeyed_refusals`); a client sees
    /// the standing number per index as `unkeyed` on the listing, and this is
    /// the rate, for the metrics endpoint.
    unkeyed_writes: std::sync::atomic::AtomicU64,
    /// Local writes and creates refused because an index on this member could
    /// not key what they would store, since start. The replicated path never
    /// refuses and counts in `unkeyed_writes` instead.
    unkeyed_refusals: std::sync::atomic::AtomicU64,
    /// Entries a snapshot restore appended behind the schema it restored, so
    /// that this node can serve them onward (ADR-180), since start. Counted
    /// after the commit that made each one durable, here rather than on the
    /// page's result: a page can fail after its definitions committed, and a
    /// count carried on a result that is never returned would be lost.
    ddl_relogged: std::sync::atomic::AtomicU64,
    /// Windows this node refused a peer because they would have crossed history it
    /// holds only as a snapshot's state (ADR-224), since start. Counted by the
    /// listener when it answers, not by the check, which push and replay also ask.
    state_held_refusals: std::sync::atomic::AtomicU64,
    /// Vector chunks refused because they were made from what their parent
    /// collection's bound had ended (ADR-231).
    vector_source_refusals: std::sync::atomic::AtomicU64,
    /// Documents whose client-written vectors were removed for having been made
    /// from what a drop removed (ADR-231).
    client_vectors_removed: std::sync::atomic::AtomicU64,
    /// A digest probe is being answered: one at a time (B3 design 2.6).
    pub(crate) digest_probe_busy: std::sync::atomic::AtomicBool,
    /// A digest self-check is running: one at a time (B3 design 2.7).
    pub(crate) digest_check_busy: std::sync::atomic::AtomicBool,
    /// Kept digest rows a self-check found disagreeing with their records.
    pub(crate) digest_drift: std::sync::atomic::AtomicU64,
    /// Fail the digest plan or comparison that is this many calls away (1 is the
    /// next) with a storage error, for the test that a digest-only fault must
    /// not fail the contact (B3).
    pub(crate) digest_fail_in: std::sync::atomic::AtomicU32,
    /// Fail the definition probe after this many calls (a test hook; 0 is off).
    pub(crate) definition_fail_in: std::sync::atomic::AtomicU32,
    /// Fail the next refusal-hint write (a test hook).
    pub(crate) hint_write_fails: std::sync::atomic::AtomicBool,
    /// The faults a test has armed, one entry for each call that is to fail.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) armed_faults: Mutex<Vec<FailPoint>>,
    /// Durable write transactions committed, since start.
    ///
    /// redb has a single writer and every commit is an fsync, so the number of
    /// commits a piece of work costs is the thing that decides what a write is
    /// worth — not how much of it is CPU. Counting them makes "an insert is one
    /// commit" a property of a running node rather than a claim in a comment,
    /// which is what M11 task 1 needed: the daemon was paying two commits per
    /// insert where a bare engine paid one, and nothing said so.
    commits: std::sync::atomic::AtomicU64,
    /// How far ahead of this member's physical clock a replicated entry or state of a `field`
    /// collection may be, in milliseconds (U1, `storage.max_clock_skew_secs`). Set from
    /// configuration at startup; a local setting, not replicated.
    pub(crate) max_clock_skew_ms: std::sync::atomic::AtomicU64,
    /// How long after a burial by the register the purger leaves the buried physical's rows alone, in milliseconds
    /// (`server.request_timeout_secs`, ADR-272 decision 5): what a request that resolved the name before the burial may still read.
    /// Local to this member, never replicated. Zero removes nothing from the purger's schedule.
    purge_deferral_ms: std::sync::atomic::AtomicU64,
    /// The join retention `R`, in milliseconds, a `field` collection created HERE takes at creation: this
    /// member's tombstone retention. Local configuration, read at creation only; the collection carries its
    /// own value from then on, which is what every member uses.
    /// Default join retention for newly created `field` collections.
    default_join_retention_ms: std::sync::atomic::AtomicU64,
    /// Wakes the embedding worker when a chunk stored over a tombstone marks a document's cleanup
    /// due in [`tables::VECTOR_CLEANUP_DUE`].
    vector_cleanup_wake: tokio::sync::Notify,
    /// The records [`tables::VECTOR_ASIDE`] holds, as the last commit left it (`crate::vector_aside`): read at open
    /// and moved by each commit that holds or takes one. While it is zero, a write notes no document for promotion.
    aside_rows: std::sync::atomic::AtomicI64,
    /// The rows [`tables::VECTOR_ASIDE_DOCS`] holds, as the last commit left it: read at open and moved by each
    /// commit that inserts or removes one. Checked alongside `aside_rows` in `collection_range_is_empty`.
    aside_docs_rows: std::sync::atomic::AtomicI64,
    /// True while a commit that inserts into `VECTOR_ASIDE` or `VECTOR_ASIDE_DOCS` is between `txn.commit()` and
    /// updating `aside_rows`/`aside_docs_rows`, so a concurrent `collection_range_is_empty` takes the slow path.
    aside_inserting: std::sync::atomic::AtomicBool,
    /// What became of the records held aside since this member opened (`kimmy_vector_aside_total`), moved by each
    /// commit once it has landed.
    pub(crate) aside_counts: crate::vector_aside::Counts,
    /// The rows of the side that did not decode and were skipped, since this member opened.
    pub(crate) aside_unreadable: std::sync::atomic::AtomicU64,
    /// Where the retention pass's walk of the side resumes: the last row it visited, or `None` to start from the top.
    /// In memory, as `gc_scan_cursor` is.
    pub(crate) aside_scan_cursor: parking_lot::Mutex<Option<(u64, Vec<u8>)>>,
    /// Test-only: a commit offers nothing aside to the door, so a test can see the retention pass promote.
    #[cfg(test)]
    pub(crate) promotion_at_commit_off: std::sync::atomic::AtomicBool,
    /// Test-only: a retention pass over the side begins a pull once it has walked this many chunks (0: never), so a
    /// test can see each chunk read the pulls again.
    #[cfg(test)]
    pub(crate) aside_chunks_before_a_pull: std::sync::atomic::AtomicUsize,
    /// `K` and the cut a `field` collection created HERE takes at creation (`storage.loss_records_per_document`,
    /// `storage.loss_value_cut_bytes`): local configuration, read at creation only, like `R`.
    default_loss_cap: std::sync::atomic::AtomicU32,
    default_loss_cut: std::sync::atomic::AtomicU32,
    /// What U1 has refused since start, by the origin that sent it (capped, the rest under
    /// `other`).
    clock_refusals: Mutex<crate::clock_bound::RefusalCounts>,
    /// Bindings that waited for their stage's creation, by the origin that sent them (ADR-272).
    register_waiting: Mutex<crate::clock_bound::RefusalCounts>,
    /// The peers that said they are refusing this origin's entries for their clock, with the time, on this member's
    /// clock, at which each says they are due (b2, [`crate::own_clock`]).
    pub(crate) own_refusals: Mutex<crate::own_clock::PeerRefusals>,
    /// Milliseconds added to this engine's physical clock for the U1 check, so a test can make
    /// a stamp far-future or due without waiting. Per engine: no other engine and no other test
    /// sees it. Exists only in test builds and under `test-hooks`.
    #[cfg(any(test, feature = "test-hooks"))]
    clock_offset_ms: std::sync::atomic::AtomicI64,
    /// The physical clock U1 reads, held at one value (0 = not held); test builds and `test-hooks` only.
    clock_frozen_ms: std::sync::atomic::AtomicU64,
    /// The parsed validators and their counters (ADR-257).
    pub(crate) validators: crate::validator::ValidatorState,
    /// Documents a `multi: true` filtered write commits per transaction
    /// (ADR-086). Set from configuration at startup; the storage default
    /// stands for a bare engine.
    multi_chunk_docs: std::sync::atomic::AtomicUsize,
    /// Whether a test has lifted the caps of a client write (ADR-250), to store a row
    /// a peer could have carried that no client could write.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) caps_lifted_for_test: std::sync::atomic::AtomicBool,
    /// A test's room for a snapshot page's rows (`snapshot::SNAPSHOT_PAGE_BYTES`);
    /// 0 for the real one.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) snapshot_room_for_test: std::sync::atomic::AtomicUsize,
    /// A test's budget for a whole snapshot page, its other parts counted against
    /// it (`snapshot::SNAPSHOT_PAGE_BYTES`); 0 for the real one.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) snapshot_page_bytes_for_test: std::sync::atomic::AtomicUsize,
    /// The stages this member has restarted a whole-database join for, by the sender it was joining from: a stage that
    /// already restarted a join does not restart it again, so the restarts of a join are bounded by the stages that caused one whatever
    /// the sender does. In memory only, and forgotten when the join completes.
    pub(crate) snapshot_restarted:
        Mutex<std::collections::HashMap<NodeId, std::collections::BTreeSet<CollectionId>>>,
    /// The snapshot pulls this process is in the middle of, by sender and scope (ADR-272): set before the first row of a page is judged,
    /// cleared when the pull completes or is forgotten (`forget_snapshot_progress`). The collector of the options rows leaves every row alone while
    /// one is registered. In memory only: a pull a restart interrupts begins again at page one.
    pub(crate) pulls_in_flight: Mutex<std::collections::HashSet<(NodeId, Option<CollectionId>)>>,
    /// Retention's memo of the collection tombstones it kept because the log held an entry of the collection (ADR-275, B1): by
    /// collection id, the newest such entry it saw. A kept tombstone is not looked for in the log again while that entry is at or
    /// above the oplog's cutoff, which the pass has not collected. In memory only: a start walks the log again at its first pass.
    pub(crate) kept_tombstones: Mutex<std::collections::HashMap<u64, Hlc>>,
    /// Whole-database joins this member restarted since start (`kimmy_snapshot_join_restarts_total`).
    pub(crate) snapshot_join_restarts: std::sync::atomic::AtomicU64,
    /// Stages a join's last page listed as not alive that this member left standing or held none of, and did not restart for
    /// (`kimmy_snapshot_listed_stages_left_total`).
    pub(crate) snapshot_listed_stages_left: std::sync::atomic::AtomicU64,
    /// Creations under a reserved name with nothing to make it the swap's that this member refused since start
    /// (`kimmy_sync_reserved_names_refused_total`).
    pub(crate) sync_reserved_names_refused: std::sync::atomic::AtomicU64,
    /// Creations taken from a peer whose name the register then hid since start (`kimmy_register_hidden_creations_total`).
    pub(crate) register_hidden_creations: std::sync::atomic::AtomicU64,
    /// Standing lives the register buried since start, by the route that buried them, in the order of [`LIFE_BURIAL_LABELS`]
    /// (`kimmy_register_life_burials_total{by}`, ADR-272, decision 6).
    pub(crate) register_life_burials: [std::sync::atomic::AtomicU64; 2],
    /// A test's hook on the page reader of this member as a SENDER: called at the start of every `snapshot_page`, with the cursor the
    /// page is asked after, before anything of the page is read. Lets a test do to the sender what a client does
    /// between two pages of a join (bury a stage).
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) snapshot_reader_hook_for_test:
        Mutex<Option<Arc<crate::snapshot::SnapshotReaderHook>>>,
    /// Armed by a test, for one use: the next collection a snapshot page restores is answered as gone from under it.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) overtake_next_page_restore: std::sync::atomic::AtomicBool,
    /// Armed by a test, for one use: the next validator a replicated creation carries for a collection already held is refused.
    #[cfg(test)]
    pub(crate) refuse_the_next_adopted_validator: std::sync::atomic::AtomicBool,
    /// How a commit becomes durable (ADR-088, ADR-291). `None` is `durable`:
    /// every commit fsyncs before it returns (`Engine::open` starts here;
    /// `kimmyd` defaults to `coalesced`). `Some` is `coalesced`: uncontended
    /// and wave-tail commits upgrade inline to `Durability::Immediate` (carrying
    /// any pending non-durable commits in the same transaction), while contended
    /// commits skip their own fsync and wait at the shared barrier up to the
    /// window cap.
    coalescer: Mutex<Option<Coalescer>>,
    /// Wakes committers waiting at the barrier; beside the mutex rather than
    /// inside it so a wait can re-acquire the lock it released.
    coalesce_woken: Condvar,
    /// Writers currently queued on or holding `writer_gate` for a `WriteTxn`
    /// (ADR-291). Incremented before locking `writer_gate` in `begin_write_as`
    /// and decremented after releasing `writer_gate` via `ActiveWriterGuard`.
    /// `flush_now` does not touch this counter so the barrier leader can tell
    /// whether any other writer is still active or queued.
    active_writers: std::sync::atomic::AtomicUsize,
    /// Whether multi-writer single-transaction group commit (`WriteCombiner`, ADR-295) is active:
    /// `true` only under adaptive `DurabilityClass::Coalesced` (`!force_full_window`), `false`
    /// under `DurabilityClass::Durable` or `set_durability_fixed_window`.
    combiner_enabled: std::sync::atomic::AtomicBool,
    /// Multi-writer single-transaction group commit queue and leader state (ADR-295).
    combiner: crate::combiner::WriteCombiner,
    /// Test builds only: flushes started, numbered as each takes the writer,
    /// and the highest such number among flushes that succeeded. A coalesced
    /// commit notes the first at its commit, under the writer; if it is
    /// acknowledged while the second is not above that, no flush that
    /// started after it had landed, and `durability_violations` counts it.
    #[cfg(test)]
    flush_starts: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    flushed_start: std::sync::atomic::AtomicU64,
    #[cfg(test)]
    durability_violations: std::sync::atomic::AtomicU64,
    /// Commits that reached the disk with their own fsync, or the shared
    /// fsync of a barrier flush — the number of times the disk was asked to
    /// make something durable.
    fsyncs: std::sync::atomic::AtomicU64,
    /// Commits that skipped their own fsync and were made durable by a
    /// barrier flush shared with others (ADR-088).
    grouped_commits: std::sync::atomic::AtomicU64,
    /// Loss records not kept, by reason (`kimmy_loss_records_refused_total{reason}`, `LossRefusal`): per member, since
    /// start, in no state and no digest.
    loss_refused: [std::sync::atomic::AtomicU64; 6],
    /// `conflictResolved` events this member has made, by kind (`kimmy_conflicts_resolved_total{kind}`, `LossKind::ALL`): one for each
    /// loss entry of its own it minted, added by the commit that stored it, so a transaction that did not commit adds none. Per member,
    /// since start, in no state and no digest.
    conflicts_resolved: [std::sync::atomic::AtomicU64; 6],
    /// Swaps this member applied live (`kimmy_out_swaps_total`, ADR-272): a binding that took effect in a committed transaction and was
    /// the event the name answered from when the pass ended. Per member, since start, in no state and no digest.
    out_swaps: std::sync::atomic::AtomicU64,
    /// Replicated vector configurations (and removals of one) this member discarded because a replacing `$out` has swapped the name
    /// (`kimmy_out_vector_config_discarded_total`, ADR-272, decision 12): one per delivery. Per member, since start, in no state and no digest.
    out_vector_config_discarded: std::sync::atomic::AtomicU64,
    /// Replicated non-insert mutations (`Update` or `Replace`) applied to an `append_only` collection
    /// (`kimmy_append_only_replicated_mutation_total`): e.g. from a concurrent creation race before options converged.
    /// Per member, since start, in no state and no digest.
    append_only_replicated_mutations: std::sync::atomic::AtomicU64,
    /// [`Self::records_commits`].
    records_commits: std::sync::atomic::AtomicBool,
    /// The second store that every commit of this engine is replayed into and compared with, in a test that asks for it.
    #[cfg(any(test, feature = "test-hooks"))]
    capture_check: Option<crate::capture::equivalence::Check>,
    /// The applies in flight that can change the applied register state the observe-only state check hashes
    /// ([`crate::register_detector::ApplyFence`]). In memory only.
    register_apply_fence: crate::register_detector::ApplyFence,
    /// State checks this member did not run because such an apply was in flight while it hashed
    /// (`kimmy_register_state_skipped_busy_total`). Per member, since start, in no state and no digest.
    state_skipped_busy: std::sync::atomic::AtomicU64,
    /// Index backfills run on this engine, counted where one starts, whatever transaction it runs in: what a test reads to assert that a
    /// build ran, or that none did. Per instance, so parallel tests do not share it. Test builds and `test-hooks` only.
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) index_builds: std::sync::atomic::AtomicU64,
    /// Burials of a swap's physicals by cause (`kimmy_out_buried_total{cause}`, [`OUT_BURIAL_CAUSES`]): added by the commit that
    /// finished them, never by the settle pass, which can still abort. Per member, since start, in no state and no digest.
    out_buried: [std::sync::atomic::AtomicU64; 4],
    /// Swap register rows compacted by table (`kimmy_register_compacted_total{table}`, [`REGISTER_COMPACTED_TABLES`]):
    /// `events`, `stages`, `names`. Per member, since start, in no state and no digest.
    register_compacted: [std::sync::atomic::AtomicU64; 3],
    /// How many times the abandon's mint has asked, under the writer, whether it may abandon a stage
    /// ([`Engine::abandon_rechecks`]).
    abandon_rechecks: std::sync::atomic::AtomicU64,
    /// The stages this run has made, by database and physical name: each is its own `$out`'s to bind or abandon, and never the
    /// restart scan's ([`Engine::stage_made_this_run`]). A stage whose `$out` ends without settling it is handed to the scan
    /// ([`PendingBind`]'s drop, [`Engine::subscribe_stage_orphans`]).
    stage_book: Arc<StageBook>,
    /// The mark's lock (`crate::collection_mark`): a marking commit's mint-to-commit and an open's read-to-mint.
    pub(crate) mark_lock: parking_lot::Mutex<()>,
    /// Wakes every open stream to read again when a mark rises (plan 1.5).
    pub(crate) marked: broadcast::Sender<()>,
    /// Loss records of a swap minted on this member (`kimmy_out_loss_records_total{kind}`, [`OUT_LOSS_KINDS`]): moved by the commit of
    /// a transaction that minted one ([`WriteTxn::note_out_loss_minted`]). `snapshot_delete` is reserved.
    out_loss_records: [std::sync::atomic::AtomicU64; 2],
    /// Loss records of a swap's `field` cells this member did not keep (`kimmy_out_loss_records_dropped_total{reason}`,
    /// [`OUT_LOSS_DROP_REASONS`]): moved by the commit of a transaction that refused or evicted one ([`WriteTxn::note_out_loss_dropped`]),
    /// once per judgement.
    out_loss_dropped: [std::sync::atomic::AtomicU64; 2],
    /// Replacing `$out` swaps refused because the target changed while the pipeline ran
    /// (`kimmy_out_target_changed_total{what}`, [`crate::OUT_TARGET_CHANGE_KINDS`]). Incremented
    /// only on the `409 out_target_changed` abandon commit, never on `503 swap_in_progress`.
    out_target_changed: [std::sync::atomic::AtomicU64; 3],
    /// The queue for the single writer (ADR-151). Taken before redb's own
    /// writer lock, held for the life of the [`WriteTxn`], and released when
    /// the transaction commits, aborts or is dropped. Two things redb's lock
    /// does not give: a wait a caller can bound, and a hand-over — a path
    /// that takes and releases the writer in a tight loop is made to give it
    /// to the thread at the head of the queue, at most once a millisecond,
    /// rather than winning every time against a thread that was woken and
    /// had to race for it. The hand-over is the gate's own rule
    /// (`gate_cell`) and not the mutex's: since `parking_lot` 0.13 a mutex
    /// hands over only when it is asked to.
    writer_gate: WriterGate,
    /// Which hold has the writer, and since when, for the yield evaluator
    /// (ADR-220).
    writer_hold: Arc<crate::writer_hold::WriterHoldWord>,
    /// How long callers waited for the writer, as a histogram over
    /// [`WRITER_WAIT_BUCKETS_US`]; `count` and `sum` beside it.
    writer_wait_buckets: [std::sync::atomic::AtomicU64; WRITER_WAIT_BUCKETS_US.len()],
    writer_wait_count: std::sync::atomic::AtomicU64,
    writer_wait_sum_us: std::sync::atomic::AtomicU64,
    /// Writes that gave up waiting for the writer inside their budget.
    writer_wait_timeouts: std::sync::atomic::AtomicU64,
    /// Set once the node's drain deadline has passed (ADR-192): a request
    /// that has already committed part of itself stops before its next
    /// transaction rather than keeping the process alive to finish.
    stopping: std::sync::atomic::AtomicBool,
    /// Set once the node has stopped taking writes for good, at the end of
    /// its shutdown: every write transaction, first or later, is refused.
    /// See [`Engine::close_writes`].
    writes_closed: std::sync::atomic::AtomicBool,
    /// The newest epoch of each node this member has recorded (ADR-274), in memory: a handshake
    /// updates it and reads it without the writer, and the table [`tables::EPOCH_NEWEST`] is its
    /// durable copy, loaded at the end of an open.
    pub(crate) newest_epochs: Mutex<std::collections::BTreeMap<NodeId, Epoch>>,
    /// Rows raised and not yet written: written by the next write transaction this member commits
    /// (any holder), or at once by the best-effort write that raised them when the writer is free.
    /// A crash loses them, and a handshake relearns them: the table is a grow-only fact relearned
    /// from any peer, unlike the halt, whose row is durable.
    pub(crate) epochs_pending: Mutex<std::collections::BTreeMap<NodeId, Epoch>>,
    pub(crate) epochs_pending_flag: std::sync::atomic::AtomicBool,
    /// Whether the epoch is the one the store was founded with; see
    /// [`Engine::is_founding_epoch`]. Set at the open and never changed.
    pub(crate) founding_epoch: bool,
    /// What runs at the first handshake with another node; see
    /// [`Engine::before_first_met_a_peer`].
    pub(crate) before_met: Mutex<Option<Box<dyn Fn() -> bool + Send>>>,
    /// This epoch's host has completed a handshake with another node (ADR-274); see
    /// [`Engine::has_met_a_peer`]. The second flag says the row is written, so it is written once.
    pub(crate) met_peer: std::sync::atomic::AtomicBool,
    pub(crate) met_peer_written: std::sync::atomic::AtomicBool,
    /// Set when this host is halted (D13 containment, ADR-274): every write transaction and every
    /// flush is refused, as with `writes_closed`, and read under the writer gate in the same two
    /// places. The halt's row is durable and this is its mirror: **set first, then the gate is
    /// taken, then the row is committed** ([`Engine::halt`]), so a writer queued on the gate cannot
    /// commit after the halt. Loaded at the end of an open.
    halted_flag: std::sync::atomic::AtomicBool,
    /// What the halt knows of why: set with [`Self::halted_flag`], and read by readiness and the
    /// refusal's text.
    halt_info: Mutex<Option<crate::containment::Halt>>,
    /// The halt as a watch, for what is open when it lands (a change stream's pump): `true` from
    /// the halt on, and at an open that finds the halt row. Set by [`Engine::halt`] and by an open
    /// that finds the row.
    halt_watch: tokio::sync::watch::Sender<bool>,
    /// Set at the node's stop signal, for reads that walk: see
    /// [`Engine::stop_walks`].
    walks_stopping: std::sync::atomic::AtomicBool,
    /// Run once, the next time a request that has committed begins another
    /// transaction; see [`Engine::before_next_continuing_write`].
    #[cfg(any(test, feature = "test-hooks"))]
    continuing_hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Rows left before the walks stop; 0 for never. See
    /// [`Engine::stop_walks_after_rows`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) stop_after_rows: std::sync::atomic::AtomicU64,
    /// The same, for the drain's deadline: see
    /// [`Engine::set_stopping_after_rows`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) stopping_after_rows: std::sync::atomic::AtomicU64,
    /// `KIMMY_TEST_STOP=slow_apply:<ms>`: how long each peer batch's apply
    /// waits, inside its storage step, before it starts; 0 for none. See
    /// [`Engine::slow_peer_applies`].
    test_apply_delay_ms: std::sync::atomic::AtomicU64,
    /// Run once, inside the next change stream's resolve of where it starts;
    /// see [`Engine::during_next_watch_resolve`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) watch_resolve_hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Run once, inside the next replay read of any change stream; see
    /// [`Engine::during_next_replay_read`].
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) replay_read_hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fail_next_replay_read: std::sync::atomic::AtomicBool,
    /// How many times a bind has read its target again under the writer to compare it with the stage's snapshot, since start. A
    /// bind that is refused before it reads its target does not count. For the tests of what a bind compared.
    bind_rechecks: std::sync::atomic::AtomicU64,
    /// Run once, inside the next `begin_out_stage`, after the stage exists and before it returns: a definition made here is made
    /// while the job runs. See [`Engine::after_next_out_stage_made`].
    #[cfg(any(test, feature = "test-hooks"))]
    after_out_stage_hook: parking_lot::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Entries held as state that a window released, since start (ADR-169's
    /// addendum). Added only after the run that released them commits.
    held_marks_released: std::sync::atomic::AtomicU64,
    /// Documents a snapshot page carried that this member skipped, for want of a collection to put them
    /// in (`kimmy_snapshot_documents_skipped_total{within_grant}`, [`SNAPSHOT_SKIP_LABELS`]). Per
    /// member, since start.
    snapshot_documents_skipped: [std::sync::atomic::AtomicU64; 2],
    /// Size of the swap register carry and independent hourly warning trackers
    /// (`kimmy_snapshot_register_carry_bytes`, quarter and half of [`crate::register_limit()`]).
    pub(crate) register_carry_state: crate::register_carry::RegisterCarryState,
    /// Who this member's alive unbound stages are and the bytes each holds, as last measured (ADR-272, decision 15): what the
    /// three gauges read, so that a scrape measures nothing.
    pub(crate) unbound_stages: crate::unbound_stages::UnboundStagesState,
    /// Resolutions of a swapped name that found the stored visibility row stale and computed the answer from the events
    /// (`kimmy_register_resolve_fallback_total`). Expected 0.
    pub(crate) register_resolve_fallbacks: std::sync::atomic::AtomicU64,
    /// The longest any one transaction has held the writer, since start.
    writer_hold_max_us: std::sync::atomic::AtomicU64,
    /// How long the writer was held, as a histogram over
    /// [`WRITER_HOLD_BUCKETS_US`] **per holder** (ADR-159); `count` and
    /// `sum` beside it, also per holder. The maximum above says how bad the
    /// worst hold was; this says what was holding it.
    writer_hold_buckets:
        [[std::sync::atomic::AtomicU64; WRITER_HOLD_BUCKETS_US.len()]; WriterHolder::COUNT],
    writer_hold_count: [std::sync::atomic::AtomicU64; WriterHolder::COUNT],
    writer_hold_sum_us: [std::sync::atomic::AtomicU64; WriterHolder::COUNT],
    /// What the holds above were made of, per holder (ADR-176).
    hold_counters: crate::hold_meter::HoldCounters,
    /// What serving peers' windows cost this node (ADR-176).
    serve_counters: crate::hold_meter::ServeCounters,
    /// The unique-violations table's state in process (ADR-200).
    violations: crate::violations_table::ViolationsState,
    /// Where the retention pass's tombstone scan resumes next pass
    /// (ADR-151): the last document key it visited, or `None` to start from
    /// the top. The scan visits a bounded number of documents per pass.
    gc_scan_cursor: parking_lot::Mutex<Option<(u64, Vec<u8>)>>,
    /// Where the retention pass's scan of the vector collections for empty sets resumes next pass: the last row it
    /// visited, or `None` to start from the top. In memory, as `gc_scan_cursor` is.
    empty_set_scan_cursor: parking_lot::Mutex<Option<(u64, Vec<u8>)>>,
    /// Where each TTL index's expiry scan resumes next pass (ADR-181): the
    /// last `(index key, document key)` it examined, by `(collection id,
    /// index id)`. Absent to start from the front of the expired range. In
    /// memory, as `gc_scan_cursor` is: a restart starts from the front, which
    /// costs one extra cycle, not a wedge. Ownership moving away does not
    /// clear it, so a cursor is used again if ownership returns, at the same
    /// cost at most. A drop of the index or its collection forgets it, and so
    /// does building an index under the name.
    expiry_cursors: parking_lot::Mutex<std::collections::HashMap<(u64, u32), ExpiryCursor>>,
    /// The drop purger's queue, wake and counters (ADR-189).
    pub(crate) purges: crate::purge::Purges,
}

/// The commits that the check of a test build has not read whole yet ([`crate::capture::equivalence`]).
#[cfg(any(test, feature = "test-hooks"))]
impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(check) = &self.capture_check
            && !std::thread::panicking()
        {
            check.last(&self.db);
        }
    }
}

/// Upper bounds of the writer-wait histogram, in microseconds.
///
/// One millisecond is what a wait costs when the writer is free and another
/// commit's fsync is finishing; the top bucket is the request timeout's
/// default. Everything between is where a client write sits while a long
/// transaction — a bulk, a repair, a retention pass — holds the writer.
pub const WRITER_WAIT_BUCKETS_US: [u64; 8] =
    [1_000, 5_000, 25_000, 100_000, 500_000, 1_000_000, 5_000_000, 30_000_000];

/// Rows a drop removes per write transaction while it clears what a collection
/// held (ADR-158).
///
/// Each chunk is one commit and the writer is released between chunks, so a
/// drop of any size holds it for one chunk's removal at a time. A thousand,
/// which is what the retention pass removes per commit and what a `multi: true`
/// write commits at a time (ADR-151, ADR-086): the same bound on the same
/// writer, and one number an operator can hold in their head beats three that
/// each need their own explanation. Rows rather than bytes, because the purge
/// removes by key and never materialises a document, so a byte bound would mean
/// reading values the work does not otherwise need.
pub const DROP_PURGE_CHUNK: usize = 1_000;

/// A transaction that held the writer longer than this is logged at WARN,
/// naming its [`WriterHolder`], when it lets go. Five seconds is more than a
/// bulk of ten thousand documents costs and a small fraction of the request
/// timeout a client write is waiting under.
pub const WRITER_HOLD_WARN: std::time::Duration = std::time::Duration::from_secs(5);

/// Upper bounds of the writer-hold histogram, in microseconds (ADR-159).
///
/// A hold is not a wait, and the two do not want the same table. One
/// millisecond is a transaction that wrote nothing and aborted, which costs
/// no fsync; ten is an ordinary durable commit, measured at ~3.4 ms. A
/// hundred milliseconds and a second are where a batch sits — a bulk, a
/// sync run, a chunk of a retention removal. Five seconds is
/// [`WRITER_HOLD_WARN`], so the bucket and the log line agree and a count
/// can be reconciled against the lines. Thirty is the request timeout's
/// default: above it every client write that queued behind the hold has
/// already been refused. Five minutes separates a bad hold from a write
/// outage — the retention passes ADR-151 measured ran ten to twelve.
pub const WRITER_HOLD_BUCKETS_US: [u64; 7] =
    [1_000, 10_000, 100_000, 1_000_000, 5_000_000, 30_000_000, 300_000_000];

/// Why [`Engine::close`] could not prove the store closed cleanly. Each
/// means the next open repairs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NotClosed {
    /// A backend call failed, possibly the close's own (ADR-188).
    StorageFailed(crate::health::StorageFailure),
    /// The close left the header's recovery-required flag set: redb had
    /// latched a need for repair, such as a write transaction dropped while
    /// its thread panicked.
    RecoveryRequired,
    /// The header could not be read back after the close.
    Unreadable(String),
}

impl std::fmt::Display for NotClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotClosed::StorageFailed(failure) => write!(
                f,
                "the storage close failed: the backend's {} call failed: {}",
                failure.call, failure.error
            ),
            NotClosed::RecoveryRequired => f.write_str(
                "the storage close left the database marked as needing recovery, so a write \
                 transaction was abandoned mid-way, most likely by a panic",
            ),
            NotClosed::Unreadable(error) => {
                write!(f, "the database header could not be read back after the close: {error}")
            }
        }
    }
}

impl std::error::Error for NotClosed {}

/// What kind of work a transaction holding the single writer is doing
/// (ADR-159).
///
/// Every path that takes the writer names one where it opens its
/// transaction, so the hold histogram can say *what* held it and not only
/// for how long. The set is closed and small because it is a metric label,
/// and it names **the work rather than who asked for it**: a collection
/// drop costs the same hold whether a client issued it or a peer's entry
/// carried it, and it is the drop an operator is hunting. The two holders
/// that exist only because of replication — a batch of a peer's entries and
/// a page of its snapshot — are named for that, because there is nothing
/// else they are.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WriterHolder {
    /// One document, from a client: an insert, a replace, an update, a
    /// delete, a find-and-modify.
    Write,
    /// Many documents in one transaction: a bulk insert, a chunk of a
    /// multi-document update, a scoped batch.
    Bulk,
    /// A schema change that writes metadata alone — a database or
    /// collection created, a vector configuration settled, a tombstone
    /// recorded. Costs the same whatever the collection holds.
    Ddl,
    /// Creating an index: every document of the collection is read and
    /// filed under the new definition in the transaction that creates it.
    IndexBuild,
    /// Dropping an index: every entry of it is removed in the one transaction
    /// that drops it, so the hold scales with the index, as an index build's
    /// does. Apart from [`WriterHolder::Drop`], which is a collection's purge
    /// in chunks and so bounded (ADR-220).
    IndexDrop,
    /// The destructive half of a drop: one chunk of a collection's purge
    /// (ADR-158), or an index drop, which is still one transaction. **Not**
    /// the burial that precedes a collection's purge — that writes metadata
    /// alone and is [`WriterHolder::Ddl`]. Also what a creation pays when it
    /// finishes the residue of an earlier drop, and what the sweep at
    /// [`Engine::open`] pays: the holder names the work, not who asked.
    Drop,
    /// Applying a peer's entries — one run of an anti-entropy batch
    /// (ADR-119), or the entry a replicated schema change is recorded from.
    Replication,
    /// Applying a page of a peer's snapshot, repairing a divergence
    /// (ADR-152).
    Repair,
    /// The retention pass, removing what its scans already found (ADR-151).
    /// Never the scans themselves, which take no writer at all.
    Retention,
    /// A TTL index's delete.
    Expiry,
    /// The embedding worker: vectors written, its position checkpointed.
    Embedding,
    /// The shared fsync of the coalescing barrier (ADR-088) — the one hold
    /// that is an fsync and nothing else, and the one that was invisible
    /// before this histogram, because it takes the gate without opening a
    /// counted transaction.
    Durability,
    /// Rewinding the database to a point in time. Reads zero on any node
    /// that serves: it runs only under `kimmyd restore --until`, which
    /// exits before anything can scrape it. Here so that the set is the
    /// whole set of what takes the writer, rather than the part of it a
    /// scrape happens to see.
    Rewind,
    /// The pass that completes the unique-violations table (ADR-200): the
    /// short write that records what a scan of the oplog found. Never the scan
    /// itself, which is a read.
    Violations,
    /// The summary worker: summary documents written or deleted, its position checkpointed.
    Summary,
}

impl WriterHolder {
    /// Every holder, in the order the histogram renders them, which is the
    /// order they are declared in.
    pub const ALL: [Self; Self::COUNT] = [
        Self::Write,
        Self::Bulk,
        Self::Ddl,
        Self::IndexBuild,
        Self::IndexDrop,
        Self::Drop,
        Self::Replication,
        Self::Repair,
        Self::Retention,
        Self::Expiry,
        Self::Embedding,
        Self::Durability,
        Self::Rewind,
        Self::Violations,
        Self::Summary,
    ];

    /// How many there are; the width of every per-holder array.
    pub const COUNT: usize = 15;

    /// The word a metric label and a log line name this holder by.
    ///
    /// What an operator already reads in the logs and the operations guide,
    /// never the name of a function: `retention` is the pass ADR-151
    /// describes, `repair` is the round `kimmy_sync_repair_rounds_total`
    /// counts.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Write => "write",
            Self::Bulk => "bulk",
            Self::Ddl => "ddl",
            Self::IndexBuild => "index_build",
            Self::IndexDrop => "index_drop",
            Self::Drop => "drop",
            Self::Replication => "replication",
            Self::Repair => "repair",
            Self::Retention => "retention",
            Self::Expiry => "expiry",
            Self::Embedding => "embedding",
            Self::Durability => "durability",
            Self::Rewind => "rewind",
            Self::Violations => "violations",
            Self::Summary => "summary",
        }
    }

    /// Its row in the per-holder arrays; `ALL[h.slot()] == h`.
    pub const fn slot(self) -> usize {
        self as usize
    }

    /// Whether a hold by this holder has no bound: it scales with the data it
    /// works on and is judged by nothing but its own end (ADR-220). The yield
    /// evaluator does not read such a hold as a wedge, which is a gap the ADR
    /// states: a build or an index drop that never ends is not detected.
    pub const fn is_unbounded(self) -> bool {
        matches!(self, Self::IndexBuild | Self::IndexDrop | Self::Rewind)
    }
}

mod gate_cell {
    use std::time::{Duration, Instant};

    /// At most one hand-over in this time.
    const HAND_OVER_EVERY: Duration = Duration::from_millis(1);

    /// The queue for the single writer (ADR-151): a mutex that hands over to
    /// the thread at the head of its queue by a rule of its own, and that, in a
    /// test build, counts how many times it was taken and offered.
    ///
    /// The rule: a release gives the writer straight to the first parked thread
    /// when [`HAND_OVER_EVERY`] or more has passed since the last hand-over that
    /// a thread took, and otherwise frees it, so that a woken thread has to race
    /// for it. A hold of that length or longer therefore always ends in an offer.
    /// The time of that last hand-over is the mutex's own data ([`Turn`]), so
    /// only the thread that holds the writer reads or writes it. The rule is in
    /// [`GateGuard`]'s drop, which is the only way the writer is let go, so no
    /// path can leave it out.
    ///
    /// In a module of its own so that its fields are private to it: the mutex
    /// cannot be reached from the rest of `engine.rs` except through `lock` and
    /// `try_lock_for`, which count, and `self.writer_gate.gate.lock()` does not
    /// compile.
    pub(super) struct WriterGate {
        gate: parking_lot::Mutex<Turn>,
        #[cfg(test)]
        acquired: std::sync::atomic::AtomicU64,
        #[cfg(test)]
        offered: std::sync::atomic::AtomicU64,
    }

    /// What the gate's mutex guards.
    struct Turn {
        /// When the last hand-over that a thread took was made, or when the gate
        /// was, before the first.
        last: Instant,
        /// How many times the writer has been taken. A release that made an
        /// offer asks it whether a thread has had the writer since.
        takes: u64,
    }

    impl WriterGate {
        pub(super) fn new() -> Self {
            Self {
                gate: parking_lot::Mutex::new(Turn { last: Instant::now(), takes: 0 }),
                #[cfg(test)]
                acquired: std::sync::atomic::AtomicU64::new(0),
                #[cfg(test)]
                offered: std::sync::atomic::AtomicU64::new(0),
            }
        }

        pub(super) fn lock(&self) -> GateGuard<'_> {
            self.took(self.gate.lock())
        }

        pub(super) fn try_lock_for(&self, cap: Duration) -> Option<GateGuard<'_>> {
            Some(self.took(self.gate.try_lock_for(cap)?))
        }

        #[cfg(test)]
        pub(super) fn try_lock(&self) -> Option<GateGuard<'_>> {
            Some(self.took(self.gate.try_lock()?))
        }

        /// How many times the gate has been taken.
        #[cfg(test)]
        pub(super) fn acquired(&self) -> u64 {
            self.acquired.load(std::sync::atomic::Ordering::SeqCst)
        }

        /// How many releases of the gate offered it to the head of the queue,
        /// whether or not a thread was there to take it.
        #[cfg(test)]
        pub(super) fn offered(&self) -> u64 {
            self.offered.load(std::sync::atomic::Ordering::SeqCst)
        }

        #[inline]
        fn took<'a>(&'a self, mut held: parking_lot::MutexGuard<'a, Turn>) -> GateGuard<'a> {
            held.takes = held.takes.wrapping_add(1);
            #[cfg(test)]
            self.acquired.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            GateGuard {
                held: Some(held),
                #[cfg(test)]
                gate: self,
            }
        }
    }

    /// The writer, held. Dropping it is the only way to let go of the writer,
    /// and the drop applies the rule ([`WriterGate`]). It gives nothing out, so
    /// the mutex's own guard cannot be released some other way.
    #[must_use = "the writer is let go as soon as this is dropped"]
    pub(crate) struct GateGuard<'a> {
        /// `None` only inside the drop.
        held: Option<parking_lot::MutexGuard<'a, Turn>>,
        #[cfg(test)]
        gate: &'a WriterGate,
    }

    #[cfg(test)]
    impl GateGuard<'_> {
        /// When the last hand-over that a thread took was made.
        pub(super) fn last_hand_over(&self) -> Instant {
            self.held.as_ref().expect("held until the drop").last
        }
    }

    /// Whether a release at `now` offers the writer to the head of the queue,
    /// where `last` is the time of the last hand-over that a thread took.
    ///
    /// -> for an offer, what `last` was, with `last` moved to `now`; `None` for
    /// a plain release, with `last` as it was.
    pub(super) fn offer(last: &mut Instant, now: Instant) -> Option<Instant> {
        if now.saturating_duration_since(*last) < HAND_OVER_EVERY {
            return None;
        }
        Some(std::mem::replace(last, now))
    }

    impl Drop for GateGuard<'_> {
        fn drop(&mut self) {
            let Some(mut held) = self.held.take() else { return };
            let takes = held.takes;
            let Some(before) = offer(&mut held.last, Instant::now()) else {
                // Too soon after the last hand-over: `held` is dropped here,
                // which frees the writer.
                return;
            };
            #[cfg(test)]
            self.gate.offered.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mutex = parking_lot::MutexGuard::mutex(&held);
            parking_lot::MutexGuard::unlock_fair(held);
            #[cfg(test)]
            super::writer_seam::offered();
            // An offer that no thread took is not counted as a hand-over: a
            // waiter that was awake between two sleeps would otherwise miss it
            // and wait a whole period for the next. Nobody took it if the writer
            // is free now and has not been taken since, which the count says: a
            // thread that was handed the writer may have let go of it again
            // already. Not [`WriterGate::took`], because this is no hold.
            if let Some(mut turn) = mutex.try_lock()
                && turn.takes == takes
            {
                turn.last = before;
            }
        }
    }
}

use gate_cell::{GateGuard, WriterGate};

/// The writer-hold histogram, as a scrape reads it (ADR-159).
///
/// One row per [`WriterHolder`], in [`WriterHolder::ALL`] order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriterHoldSnapshot {
    /// Holds in each bucket of [`WRITER_HOLD_BUCKETS_US`], **not**
    /// cumulative, per holder.
    pub buckets: [[u64; WRITER_HOLD_BUCKETS_US.len()]; WriterHolder::COUNT],
    /// Holds per holder, which is the histogram's `+Inf` bucket.
    pub count: [u64; WriterHolder::COUNT],
    /// Microseconds the writer was held by each holder, since start.
    pub sum_us: [u64; WriterHolder::COUNT],
}

/// A burial made inside a transaction and not yet committed; see
/// [`Engine::bury_in_txn`].
pub(crate) struct Burial {
    /// Dependent shadows buried with the collection.
    shadows: Vec<String>,
    /// Every id buried, whose rows are the purger's once committed.
    buried: Vec<CollectionId>,
    /// The entry to publish once committed, for a local drop.
    logged: Option<OplogEntry>,
}

/// Whether a write transaction continues a request that has already
/// committed one (ADR-192).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Continuing {
    No,
    Yes,
    /// Called by [`crate::combiner::WriteCombiner`]'s leader: honors `write_wait_budget()`
    /// like `No`, but skips incrementing `active_writers` because every enqueued combiner
    /// caller already holds its own [`ActiveWriterGuard`].
    Combiner,
}

tokio::task_local! {
    /// The longest the current task is prepared to wait for the writer.
    static WRITE_WAIT_DEADLINE: std::time::Instant;
}

/// Test-only: run something when this thread is about to wait for the writer, after everything it does ahead of
/// that wait. For a test that holds the writer and must know another thread has got that far. And the same for the
/// moment between a release's offer of the writer and its look at whether a thread took it.
#[cfg(test)]
pub(crate) mod writer_seam {
    use std::cell::RefCell;

    type Ahead = Box<dyn FnOnce()>;

    thread_local! {
        static AHEAD: RefCell<Option<Ahead>> = const { RefCell::new(None) };
        static OFFERED: RefCell<Option<Ahead>> = const { RefCell::new(None) };
    }

    pub(crate) fn run_before_the_next_wait(f: impl FnOnce() + 'static) {
        AHEAD.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn reached() {
        if let Some(f) = AHEAD.with(|c| c.borrow_mut().take()) {
            f();
        }
    }

    /// Run `f` when this thread has next offered the writer to the queue as it let go of it, before it looks whether
    /// a thread took the offer.
    pub(crate) fn run_after_the_next_offer(f: impl FnOnce() + 'static) {
        OFFERED.with(|c| *c.borrow_mut() = Some(Box::new(f)));
    }

    pub(super) fn offered() {
        if let Some(f) = OFFERED.with(|c| c.borrow_mut().take()) {
            f();
        }
    }
}

/// Run `f` with every write it opens bounded to waiting for the writer until `budget` from
/// now (ADR-151).
///
/// The budget is a **deadline**, read at each write: a write that comes after other work
/// (a request's slow body, an earlier write of the same request) waits for what is left of
/// it, not a fresh `budget`, so one request is bounded as a whole by the time it was given.
///
/// A write that cannot take the writer inside the budget fails with
/// [`StorageError::WriterBusy`] rather than blocking, having written nothing.
/// The request path sets this to `server.request_timeout_secs`, so a client
/// sees the documented `503 timeout` instead of a hang: the timeout
/// middleware cannot abandon a handler that is blocked inside
/// [`blocking`], because the future never yields while it waits. Background
/// work — replication, retention, TTL, the embedding worker — sets no budget
/// and waits as long as it takes.
pub async fn with_write_wait_budget<F: std::future::Future>(
    budget: std::time::Duration,
    f: F,
) -> F::Output {
    WRITE_WAIT_DEADLINE.scope(std::time::Instant::now() + budget, f).await
}

/// What is left of the budget the current task set, if any.
pub(crate) fn write_wait_budget() -> Option<std::time::Duration> {
    WRITE_WAIT_DEADLINE
        .try_with(|deadline| deadline.saturating_duration_since(std::time::Instant::now()))
        .ok()
}

/// An exclusive hold of the writer; see [`Engine::hold_writer`].
pub struct WriterHold<'a> {
    /// `None` once let go, which happens *before* the hold is recorded —
    /// the order [`WriteTxn::release`] takes and states its reason for.
    gate: Option<GateGuard<'a>>,
    engine: &'a Engine,
    held_from: std::time::Instant,
    holder: WriterHolder,
    /// What the hold is made of (ADR-176), metered from `held_from`.
    meter: Option<crate::hold_meter::Scope>,
    /// When the hold's commit began, if it made one: the end of its `work`
    /// phase. A hold that commits nothing is all `work`.
    commit_from: Option<std::time::Instant>,
}

impl WriterHold<'_> {
    fn new<'a>(engine: &'a Engine, gate: GateGuard<'a>, holder: WriterHolder) -> WriterHold<'a> {
        engine.writer_hold.publish(holder);
        WriterHold {
            gate: Some(gate),
            engine,
            held_from: std::time::Instant::now(),
            holder,
            meter: Some(crate::hold_meter::Scope::hold()),
            commit_from: None,
        }
    }
}

impl Drop for WriterHold<'_> {
    fn drop(&mut self) {
        // Let go first, then record, as `WriteTxn::release` does. What
        // follows the release is a handful of atomics and, past
        // `WRITER_HOLD_WARN`, a log call; small, but it is not work the
        // next writer in the queue should be waiting through, and two
        // paths that release the same gate should not do it in two orders.
        if self.gate.is_some() {
            // Cleared while the gate is still held (ADR-220): the next writer
            // publishes its own word after this one is gone.
            self.engine.writer_hold.clear();
            drop(self.gate.take());
            let released = std::time::Instant::now();
            let from = self.held_from;
            let commit_from = self.commit_from.unwrap_or(released);
            self.engine.record_writer_hold(
                released - from,
                self.holder,
                self.meter.take(),
                [commit_from - from, std::time::Duration::ZERO, released - commit_from],
            );
        }
    }
}

/// The writer-wait histogram, as a scrape reads it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriterWaitSnapshot {
    /// Waits in each bucket of [`WRITER_WAIT_BUCKETS_US`], **not**
    /// cumulative.
    pub buckets: [u64; WRITER_WAIT_BUCKETS_US.len()],
    pub count: u64,
    pub sum_us: u64,
}

/// How a commit becomes durable (ADR-088).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DurabilityClass {
    /// Every commit fsyncs before it returns. The default, and what every
    /// release before 0.12 did.
    Durable,
    /// A commit is written without its own fsync and then **waits** for the
    /// next shared fsync, which runs once per `commit_coalesce_ms` window and
    /// covers every commit that arrived during it. Durable when the call
    /// returns, exactly as `Durable`; what changes is that N concurrent
    /// writers pay one fsync rather than N.
    Coalesced,
}

impl DurabilityClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Durable => "durable",
            Self::Coalesced => "coalesced",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "durable" => Some(Self::Durable),
            "coalesced" => Some(Self::Coalesced),
            _ => None,
        }
    }
}

/// Run a blocking storage step without holding a tokio worker hostage.
///
/// redb has a single writer: `begin_write` waits for whoever holds the lock,
/// and `commit` ends in an fsync. Both are fine on a thread of their own and
/// ruinous on an async worker — a handful of concurrent writers pin every
/// worker of the runtime, and nothing else that needs one runs: peers' TLS
/// handshakes time out, `/metrics` hangs, SWIM probes go unanswered and the
/// member is marked down by its peers. Measured on a three-member cluster on
/// 2026-08-28 with bulk inserts spread across members: 5 s handshake timeouts
/// on every pair, a 10 s `/metrics` stall, membership flapping for 30 s.
///
/// `block_in_place` tells the runtime this worker is about to block, so it
/// moves the worker's queued tasks elsewhere and carries on; the blocking
/// step then runs inline with no thread hop and no `Send` bound. Off a
/// multi-thread runtime — the CLI, a `current_thread` test, a plain thread —
/// there is nothing to yield to and the closure simply runs.
pub fn blocking<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

thread_local! {
    /// What [`metered_writer_wait`] has gathered on this thread so far, or
    /// `None` outside one.
    static WRITER_WAIT_METER: std::cell::Cell<Option<std::time::Duration>> =
        const { std::cell::Cell::new(None) };
}

/// Run `f` and say how long it spent waiting for the single writer, across
/// every time it took it (ADR-175).
///
/// The engine-wide wait histogram (ADR-151) cannot answer that for one
/// caller: every writer on the node lands in it, so a replicated batch that
/// queued behind a client's bulk and a client's bulk that queued behind the
/// batch are the same observation. A thread-local rather than a field on the
/// transaction, because a batch takes the writer from more places than one —
/// each run, each schema change it records, and the shared flush a coalesced
/// commit waits on — and every one of them waits at the same gate. The storage
/// work under `f` is synchronous, and [`blocking`] runs its closure on the
/// thread it was called from, so every wait `f` makes happens on this thread.
///
/// Nested calls each see their own waits, and the outer one sees the inner
/// one's too.
pub fn metered_writer_wait<T>(f: impl FnOnce() -> T) -> (T, std::time::Duration) {
    /// Puts the enclosing meter back, with this one's waits added, however
    /// `f` ends — a panic unwinding through it included, so a thread that
    /// survives the panic does not go on metering into a scope that is gone.
    struct Restore(Option<std::time::Duration>);
    impl Drop for Restore {
        fn drop(&mut self) {
            let inner = WRITER_WAIT_METER.with(|m| m.get()).unwrap_or_default();
            WRITER_WAIT_METER.with(|m| m.set(self.0.map(|outer| outer + inner)));
        }
    }

    let restore = Restore(WRITER_WAIT_METER.with(|m| m.replace(Some(std::time::Duration::ZERO))));
    let value = f();
    let waited = WRITER_WAIT_METER.with(|m| m.get()).unwrap_or_default();
    drop(restore);
    (value, waited)
}

/// Add a wait for the writer to the meter this thread is running under, if
/// any.
pub(crate) fn meter_writer_wait(waited: std::time::Duration) {
    WRITER_WAIT_METER.with(|m| {
        if let Some(sofar) = m.get() {
            m.set(Some(sofar + waited));
        }
    });
}

/// A reading of the storage engine's page cache: see [`Engine::cache_reading`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheReading {
    /// Bytes held: the read cache and the write buffer together.
    pub used_bytes: u64,
    /// Pages dropped to make room, since open.
    pub evictions: u64,
    /// Page reads served from the cache, and those that went to the file,
    /// since open.
    pub read_hits: u64,
    pub read_misses: u64,
}

/// The shared-fsync barrier behind [`DurabilityClass::Coalesced`].
///
/// No background thread and no handle to the engine: the committers
/// themselves run it. The first committer to arrive after a flush becomes
/// the *leader*, waits adaptively until either no other writers are active or
/// queued (`active_writers == 0`) or `window` elapses as a latency cap
/// (ADR-291), then performs one durable commit and wakes everyone whose commit
/// it covered. Later arrivals during the wait are *followers* and only wait.
/// A committer always waits for a flush that started after its own commit,
/// which is what makes "durable when the call returns" hold.
///
/// **Coverage is decided under the writer gate, on both sides.** A committer
/// takes its ticket while it still holds the gate, after its commit has
/// landed; a flush reads the highest ticket issued once it holds the gate,
/// before its own commit. So a flush covers exactly the commits that landed
/// before it, and a commit that lands after it takes a higher ticket. The
/// barrier once read the count at the end instead, after the flush had let
/// go of the gate, and a commit landing in that gap was marked covered by a
/// flush that finished before it: acknowledged durable with nothing making it
/// so. That was present from 0.12.0 through 0.38.0.
struct Coalescer {
    window: std::time::Duration,
    /// When `true` (test helper only), the leader waits out the full `window`
    /// even when `active_writers == 0`. Always `false` in production.
    force_full_window: bool,
    /// Tells a ticket from a barrier replaced by [`Engine::set_durability`]
    /// apart from one of this barrier.
    generation: u64,
    /// Tickets issued: commits that landed and wait on a flush. Issued under
    /// the writer gate.
    issued: u64,
    /// Every ticket at or below this is covered by a flush that succeeded.
    flushed: u64,
    /// The last failed flush: the highest ticket it covered, and its error.
    /// Final for those tickets, unless a later flush succeeded over them
    /// (`flushed` is checked first): see [`Engine::wait_for_flush`]. Only
    /// the last is kept; an earlier one's tickets are below it, and answered
    /// by the same rule.
    failed: Option<(u64, String)>,
    leader_running: bool,
}

impl Coalescer {
    fn new(window: std::time::Duration) -> Self {
        Self::with_mode(window, false)
    }

    fn new_fixed_window(window: std::time::Duration) -> Self {
        Self::with_mode(window, true)
    }

    fn with_mode(window: std::time::Duration, force_full_window: bool) -> Self {
        static GENERATION: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Self {
            window,
            force_full_window,
            generation: GENERATION.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            issued: 0,
            flushed: 0,
            failed: None,
            leader_running: false,
        }
    }
}

/// A committer's place at the barrier: which barrier, and which ticket.
#[derive(Clone, Copy, Debug)]
struct Ticket {
    generation: u64,
    number: u64,
}

/// What a flush covered: every ticket up to `covered` of the barrier
/// `generation`, or nothing at all when there was no barrier.
#[derive(Clone, Copy, Debug)]
struct Coverage {
    generation: Option<u64>,
    covered: u64,
}

/// A committer leading its barrier's flush. If the leader unwinds before its
/// bookkeeping, this hands the leadership back and wakes the waiters, one of
/// whom leads next. Left set, `leader_running` would make every later commit
/// on the barrier wait for a flush nobody runs.
struct Leading<'a> {
    engine: &'a Engine,
    generation: u64,
    done: bool,
}

impl Drop for Leading<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let mut guard = self.engine.coalescer.lock();
        if let Some(c) = guard.as_mut()
            && c.generation == self.generation
        {
            c.leader_running = false;
        }
        drop(guard);
        self.engine.coalesce_woken.notify_all();
    }
}

/// RAII tracker for an active or queued `WriteTxn` (ADR-291).
///
/// Created before locking the writer gate in [`Engine::begin_write_as`] and
/// dropped strictly after the writer gate is released so that when the last
/// writer drains (`active_writers` transitions `1 -> 0`), a coalescer leader
/// woken by `notify_all()` immediately finds the writer gate free.
pub(crate) struct ActiveWriterGuard<'a> {
    engine: &'a Engine,
}

impl Drop for ActiveWriterGuard<'_> {
    fn drop(&mut self) {
        if self.engine.active_writers.fetch_sub(1, std::sync::atomic::Ordering::AcqRel) == 1 {
            // Lock and drop `coalescer` before notify_all to prevent lost wakeups
            // with a leader checking `active_writers` under `coalescer.lock()`.
            let _guard = self.engine.coalescer.lock();
            drop(_guard);
            self.engine.coalesce_woken.notify_all();
        }
    }
}

/// A write transaction that counts itself when it commits, and makes itself
/// durable the way the engine's durability class says (ADR-088).
///
/// Aborts are not counted, deliberately: an abort does not fsync, and the
/// question this exists to answer is how many times a write path reaches the
/// disk. Derefs to the transaction that opens its tables
/// ([`crate::capture::Txn`]), and never to redb's own.
type PendingBurial = (String, String, Burial, BuryCause, BuryCause, bool);

pub(crate) struct WriteTxn<'a> {
    /// `None` only once `commit` or `abort` has taken it; `Drop` handles the
    /// transaction that was neither, which redb aborts.
    txn: Option<crate::capture::Txn>,
    engine: &'a Engine,
    /// Whether this transaction was opened without its own fsync and must
    /// wait at the barrier after committing.
    coalesced: bool,
    /// When `Some(ops)`, this transaction is a combined multi-writer batch of `ops` logical
    /// commits (`WriteCombiner`, ADR-295): commits inline with `Durability::Immediate`,
    /// carries any prior non-durable barrier tickets, and records `ops` commits, `1` fsync,
    /// and `ops - 1` grouped commits.
    combined_ops: Option<u64>,
    /// The place in the writer queue (ADR-151). `None` once released, which
    /// `commit` does before waiting at the coalescing barrier — the flush
    /// leader takes the gate for its own transaction.
    gate: Option<GateGuard<'a>>,
    /// Declared after `gate` so that even on drop/unwind, `gate` releases
    /// before `active_writers` decrements (ADR-291).
    active_writer: Option<ActiveWriterGuard<'a>>,
    /// When the writer was taken, for the hold measurement.
    held_from: std::time::Instant,
    /// What the hold is made of (ADR-176), metered from `held_from` to the
    /// release.
    meter: Option<crate::hold_meter::Scope>,
    /// Where the hold's phases end (ADR-176): the commit asked for, and the
    /// live counts flushed. Unset for a transaction that never committed,
    /// whose whole hold is `work`.
    commit_from: Option<std::time::Instant>,
    counted_at: Option<std::time::Instant>,
    /// What this transaction is doing, declared by the path that opened it
    /// (ADR-159), so a long hold names its cause and the hold histogram can
    /// be split by it.
    holder: WriterHolder,
    /// The documents named by the rows of vector collections that other members wrote and this transaction stored, as
    /// (database, collection, `_id`), each once: [`Self::commit`] judges each one's set after the last row, and leaves
    /// the mark where it is stale. Judged row by row, a set part-way in would mark at every row.
    replicated_vector_rows: parking_lot::Mutex<std::collections::BTreeSet<(String, String, DocId)>>,
    /// Non-empty chunks of a vector collection stored in this transaction: [`Self::commit`] checks
    /// whether this member holds a tombstone of each source document and marks cleanup due in
    /// [`tables::VECTOR_CLEANUP_DUE`] in the same commit.
    replicated_vector_chunks:
        parking_lot::Mutex<std::collections::BTreeSet<(String, String, DocId)>>,
    /// Shadow collections whose vector generation must advance as soon as this
    /// transaction's `redb` commit lands (before releasing `writer_gate` and
    /// before any coalesced `wait_for_flush`), covering `write_batch`,
    /// replicated shadow writes, sweeps, and door removals.
    vector_generation_bumps: parking_lot::Mutex<std::collections::BTreeSet<CollectionId>>,
    /// The documents, as (collection id, key), whose stored record this transaction wrote while the side held a record
    /// or this transaction held one: [`Self::commit`] offers the records aside of each to the door
    /// (`crate::vector_aside`, AS-2). Noted by every write of the documents table ([`crate::live_count::put_record`]).
    states_written: parking_lot::Mutex<std::collections::BTreeSet<(u64, Vec<u8>)>>,
    /// How many records this transaction put on the side less those it took off, and whether it touched the side at
    /// all: the engine's count moves by it once the commit has landed.
    aside_rows: std::sync::atomic::AtomicI64,
    aside_docs_rows: std::sync::atomic::AtomicI64,
    aside_touched: std::sync::atomic::AtomicBool,
    /// What became of the records aside this transaction held, stored, refused or collected: the engine's counts move by
    /// it once the commit has landed, and an abort or a failed commit counts nothing.
    aside_outcomes: crate::vector_aside::Counts,
    /// The vector rows this transaction removed, by document, for [`Self::commit`] to name in one removal record each,
    /// after the last row (`crate::vector_removal`).
    vector_removals: parking_lot::Mutex<crate::vector_removal::Pending>,
    /// The collections, as (database, name), in which this transaction changed what a read returns with no new arrival
    /// naming the changed document (R2: a page's state, a change delivered again): [`Self::commit`] raises
    /// their mark's `applied` last, just before the inner commit, under the mark's lock (`crate::collection_mark`).
    state_applied: parking_lot::Mutex<std::collections::BTreeSet<(String, String)>>,
    /// The collections, as (database, name), that a webhook must be told to read again for, and a change stream is
    /// told of by an entry or not at all: [`Self::commit`] raises their mark's `webhook` time with the `applied` one
    /// (see [`Self::note_for_webhooks`] for the two causes).
    for_webhooks_noted: parking_lot::Mutex<std::collections::BTreeSet<(String, String)>>,
    /// This member's witnessed vector as it stood before this transaction raised it (NR-27): read once, by
    /// [`Self::snapshot_witnessed`] where a run of entries opens the transaction, or else at its first use
    /// ([`Self::witnessed_before`]), which a single entry's apply asks before it raises anything.
    witnessed_before: parking_lot::Mutex<Option<kimmy_core::VersionVector>>,
    /// What this transaction owes the live-count tables, gathered as it writes
    /// and written once by [`Self::commit`] before the inner commit (ADR-174).
    ///
    /// Here rather than on each write path because the commit is the one point
    /// every path passes through, which is what keeps the count and the mark
    /// in the same transaction as the records that moved them — without every
    /// path having to remember. Behind a mutex because the write paths hold a
    /// shared reference to the transaction, not an exclusive one; it is never
    /// contended, since the writer gate means one thread owns this.
    live_counts: parking_lot::Mutex<crate::live_count::Pending>,
    /// The loss entries of its own this transaction minted, by kind (`LossKind::index`): added to the engine's counters by
    /// [`Self::commit`] once the inner commit has succeeded, and by nothing else, so an aborted or dropped transaction adds none.
    loss_minted: parking_lot::Mutex<[u64; 6]>,
    /// The swap loss records this transaction minted (ADR-272, decision 8): added to `kimmy_out_loss_records_total{kind="late_write"}`
    /// by [`Self::commit`] once the inner commit has succeeded, and by nothing else, so an aborted or dropped transaction adds none.
    out_loss_minted: std::sync::atomic::AtomicU64,
    /// The swap loss records of `field` cells this transaction refused or evicted, by reason ([`OUT_LOSS_DROP_REASONS`]): added to
    /// `kimmy_out_loss_records_dropped_total` by [`Self::commit`] once the inner commit has succeeded, and by nothing else.
    out_loss_dropped: [std::sync::atomic::AtomicU64; 2],
    /// Whether this transaction minted a swap entry where it could not ask for its own flush: a mint inside the commit's settle pass
    /// holds the transaction by a shared reference. [`Self::commit`] flushes it on its own then ([`Self::commits_flushed`]).
    flush_owed: std::sync::atomic::AtomicBool,
    /// The entries of a swap's loss records this transaction wrote, its records minted and its observations of records that entered
    /// this member's state: published by [`Self::commit`] once the inner commit has succeeded, and by nothing else.
    out_loss_written: parking_lot::Mutex<Vec<OplogEntry>>,
    /// Member-local `CollectionReplaced` observations written when a binding took effect and became
    /// visible in this transaction: published by [`Self::commit`] once the inner commit has
    /// succeeded, and by nothing else.
    collection_replaced_written: parking_lot::Mutex<Vec<OplogEntry>>,
    /// The bound-out burials the register made in this transaction (ADR-272, decision 5): finished by [`Self::commit`] once the
    /// inner commit has succeeded (their entry, if any, published; the rows handed to the purger; each announced once, under the buried
    /// physical's name), and by nothing else.
    burials: parking_lot::Mutex<Vec<PendingBurial>>,
    /// The swaps the settle passes of this transaction saw take effect (`kimmy_out_swaps_total`): added to the engine's count by
    /// [`Self::commit`] once the inner commit has succeeded, and by nothing else, so an aborted or dropped transaction adds none.
    swaps: parking_lot::Mutex<u64>,
    /// What the joins of this transaction's flips leave for after the commit (ADR-272, rule 3): the violations their index builds found,
    /// the `unkeyedDocument` entries they appended and how many documents they filed unkeyed. Taken by [`Self::commit`] once the inner
    /// commit has succeeded, and by nothing else, so a transaction that aborts reports and counts none.
    pub(crate) joined: parking_lot::Mutex<crate::join::JoinedPost>,
    /// Register events that just took effect in this transaction (by `(db, logical)`), so the commit's settle pass counts a swap
    /// when a binding just took effect and became visible. Snapshot carries never note here so a join counts no swap.
    took_effect: parking_lot::Mutex<
        std::collections::BTreeMap<(String, String), std::collections::BTreeSet<Stamp>>,
    >,
    /// Whether any call to [`Engine::settle_noted_names_in_txn`] during this transaction changed collection metadata or
    /// buried a physical, so [`Self::commit`] still bumps `collections_generation` when a caller settled early.
    settled_changed: std::sync::atomic::AtomicBool,
    /// Whether any call to [`Engine::settle_noted_names_in_txn`] during this transaction settled a swapped
    /// name, so that [`Self::commit`] bumps `register_generation` though nothing of the catalogue changed (a
    /// binding that buries nothing).
    settled_a_name: std::sync::atomic::AtomicBool,
    /// When set (during bounded prefix chunk apply of a paged register carry), burials written by
    /// `settle_register_from_fold_in_txn` hold purges indefinitely (`u64::MAX` in `PURGE_NOT_BEFORE`)
    /// until released by `Engine::release_carry_purge_holds_in_txn` in the grant transaction.
    hold_purge: std::sync::atomic::AtomicBool,
    /// The collections whose row this transaction wrote and left standing, for `Engine::collection_names`: announced
    /// before the inner commit and settled after it, while the writer lock is still held.
    collections_written:
        parking_lot::Mutex<std::collections::HashMap<CollectionId, crate::collection_names::Kept>>,
    /// The collections whose row this transaction removed, taken from `Engine::collection_names` once the inner commit
    /// has landed, while the writer lock is still held.
    collections_removed: parking_lot::Mutex<std::collections::HashSet<CollectionId>>,
    /// Logical `(db, logical)` names whose unbound-stage set may have changed in this transaction
    /// (settled swapped names, created stages, buried stages): refreshed per name after commit
    /// instead of rescanning the whole catalogue.
    unbound_stages_touched: parking_lot::Mutex<std::collections::BTreeSet<(String, String)>>,
    /// Replicated non-insert mutations applied to an `append_only` collection in this transaction;
    /// flushed into `Engine::append_only_replicated_mutations` once the commit lands.
    append_only_replicated_mutations: std::sync::atomic::AtomicU64,
    /// Whether a client write has changed a table through this transaction since the flag was last
    /// taken ([`Self::take_mutated`]). Raised by the shared writers of index entries, documents and
    /// the oplog just before their first change, so a combined wave can tell a request that was
    /// refused with nothing written from one that failed part way (ADR-301).
    mutated: std::sync::atomic::AtomicBool,
    /// Asked for by a small window of a peer's documents: visible before it is flushed ([`Self::show_early`]).
    show_early: bool,
    /// An entry appended here is not a document change another member made: a schema change, an observation or
    /// a write of this member's own (of any of its epochs), a snapshot's row.
    not_only_documents: std::sync::atomic::AtomicBool,
    /// The call that began this transaction, for the report of [`crate::capture::equivalence`].
    #[cfg(any(test, feature = "test-hooks"))]
    begun_at: &'static std::panic::Location<'static>,
}

impl WriteTxn<'_> {
    /// Note that this transaction is about to change a table (see [`Self::take_mutated`]).
    pub(crate) fn note_mutation(&self) {
        self.mutated.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether anything was changed since the last call, and forget it.
    pub(crate) fn take_mutated(&self) -> bool {
        self.mutated.swap(false, std::sync::atomic::Ordering::Relaxed)
    }

    /// Mark this transaction as a combined multi-writer batch of `ops` logical commits
    /// (`WriteCombiner`, ADR-295).
    pub(crate) fn set_combined_inline(&mut self, ops: u64) {
        debug_assert!(ops >= 1, "an empty combined batch must abort instead of committing");
        self.combined_ops = Some(ops);
    }

    /// Update the holder attribution for this transaction while holding the writer gate.
    pub(crate) fn set_holder(&mut self, holder: WriterHolder) {
        if self.holder != holder {
            self.holder = holder;
            self.engine.writer_hold.publish(holder);
        }
    }

    /// Make this transaction's commit flush to the disk on its own, whatever the durability class (ADR-272, ADR-088): it does not
    /// wait at the coalescing barrier, and it is visible to a reader, and so to a peer, only once it is durable. Every local commit
    /// that mints one of a swap's kinds (a stage's creation, a binding, an abandon, the drop or the recreation of a swapped name,
    /// a database's drop, a loss record) asks for it: a peer could otherwise hold a swap entry that this member then loses in a crash, and a member
    /// that lost its own entry goes on writing under the same epoch above it. An immediate commit also carries every earlier
    /// coalesced commit to the disk.
    pub(crate) fn commits_flushed(&mut self) {
        if self.coalesced {
            self.txn
                .as_mut()
                .expect("a transaction is flushed before it is committed")
                .set_durability(redb::Durability::Immediate)
                .expect("an immediate commit is always allowed");
            self.coalesced = false;
        }
    }

    /// Ask for this transaction to be visible to document reads as soon as it lands, with the flush after (ADR-303).
    /// For a small window of document writes made by other members, which hold them: a crash before the flush takes
    /// them back here and catch-up brings them again. [`Self::commit`] grants it only where the transaction did
    /// nothing else ([`Self::wrote_only_documents`]), and the call still returns after the flush.
    pub(crate) fn show_early(&mut self) {
        self.show_early = true;
    }

    /// Whether all this transaction did was store document changes of other members: no schema change, burial or
    /// swap, no observation or loss record of this member's own, no mark raised, no record taken from the side, no
    /// vector row.
    fn wrote_only_documents(&self) -> bool {
        use std::sync::atomic::Ordering::Relaxed;
        !self.not_only_documents.load(Relaxed)
            && !self.settled_changed.load(Relaxed)
            && !self.settled_a_name.load(Relaxed)
            && !self.flush_owed.load(Relaxed)
            && !self.hold_purge.load(Relaxed)
            && !self.aside_touched.load(Relaxed)
            && self.aside_docs_rows.load(Relaxed) == 0
            && self.out_loss_minted.load(Relaxed) == 0
            && self.out_loss_dropped.iter().all(|dropped| dropped.load(Relaxed) == 0)
            && self.loss_minted.lock().iter().all(|minted| *minted == 0)
            && self.burials.lock().is_empty()
            && *self.swaps.lock() == 0
            && self.out_loss_written.lock().is_empty()
            && self.collection_replaced_written.lock().is_empty()
            && self.collections_written.lock().is_empty()
            && self.collections_removed.lock().is_empty()
            && self.unbound_stages_touched.lock().is_empty()
            && self.vector_generation_bumps.lock().is_empty()
    }

    /// Record that the row `meta` was written to `tables::COLLECTIONS` in this transaction.
    pub(crate) fn note_collection_written(&self, meta: &CollectionMeta) {
        self.collections_removed.lock().remove(&meta.id);
        self.collections_written.lock().insert(meta.id, crate::collection_names::Kept::of(meta));
    }

    /// Record that `id` was removed from `tables::COLLECTIONS` in this transaction.
    pub(crate) fn note_collection_id_removed(&self, id: CollectionId) {
        self.collections_written.lock().remove(&id);
        self.collections_removed.lock().insert(id);
    }

    /// Record that `(db, logical)` may have gained, lost, bound, or buried an unbound stage in this transaction.
    pub(crate) fn note_unbound_stage_logical(&self, db: &str, logical: &str) {
        self.unbound_stages_touched.lock().insert((db.to_string(), logical.to_string()));
    }

    /// Record a replicated non-insert mutation applied to an `append_only` collection in this transaction.
    pub(crate) fn note_append_only_replicated_mutation(&self) {
        self.append_only_replicated_mutations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Hold every burial's purge in this transaction at `u64::MAX` in `PURGE_NOT_BEFORE` until the
    /// snapshot grant transaction releases carry-held purges.
    pub(crate) fn set_hold_purge(&self) {
        self.hold_purge.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    /// Record that the register event at `stamp` just took effect for `(db, logical)` in this transaction, so the settle pass
    /// counts a swap if that event is the visible binding.
    pub(crate) fn note_register_effect(&self, db: &str, logical: &str, stamp: Stamp) {
        self.took_effect
            .lock()
            .entry((db.to_string(), logical.to_string()))
            .or_default()
            .insert(stamp);
    }

    /// Discard any register effects noted in this transaction so snapshot grant settlement never
    /// counts a live swap or emits a live `CollectionReplaced` observation.
    pub(crate) fn clear_register_effects(&self) {
        self.took_effect.lock().clear();
    }
    /// Note that this transaction changed what a read of `db.collection` returns with no new arrival naming the
    /// document (R2): its mark's `applied` is raised at the commit.
    pub(crate) fn note_state_applied(&self, db: &str, collection: &str) {
        self.state_applied.lock().insert((db.to_string(), collection.to_string()));
    }

    /// Note that a webhook must be told to read `db.collection` again: its mark's `webhook` time is raised at the
    /// commit. Two causes, and a change stream does not read this time:
    /// - this transaction gave back, as a new `field` entry, a write that this member's witnessed vector had covered
    ///   before (a repair by replay): a stream is handed the entry and told by it, and a token this member issued
    ///   covers the write, so a receiver that keeps one skips the entry wherever it arrives;
    /// - retention removed a document change that a snapshot page had left held above the cap, which this member never
    ///   sent and no token this member issued covers (`gc.rs`, `remove_oplog_entries`): no entry offers it any more,
    ///   and the documents hold it. The cost: a receiver that another member already sent the change to is told once
    ///   more.
    pub(crate) fn note_for_webhooks(&self, db: &str, collection: &str) {
        self.for_webhooks_noted.lock().insert((db.to_string(), collection.to_string()));
    }

    /// Read this member's witnessed vector now, before anything in this transaction raises it, as
    /// [`Self::witnessed_before`]'s answer. Called where a run of entries opens its transaction: an entry of the run
    /// raises the vector, and a later entry of the run asks what it stood at before the run.
    pub(crate) fn snapshot_witnessed(&self) -> Result<()> {
        let mut held = self.witnessed_before.lock();
        if held.is_none() {
            *held = Some(self.read_witnessed()?);
        }
        Ok(())
    }

    /// This member's witnessed vector as it stood before this transaction raised it (NR-27): the snapshot a
    /// run took when it opened the transaction, or, for a transaction that took none, the vector read at this first
    /// ask, which a single entry's apply makes before its append raises anything.
    ///
    /// **Why the lazy first ask is right** (the 4d-3 cure review's NIT A): every production transaction that applies
    /// more than one replicated entry is either a sync run, which snapshots at its open (`sync.rs`, `run_txn`), or a
    /// snapshot page, whose documents apply at `Position::Hold`, which raises no vector, and whose grant is absorbed
    /// after its documents and deletes. So in a transaction with no snapshot, nothing has raised the witnessed vector
    /// before the first ask. A new route that applies several entries in one transaction, with a position that raises
    /// the vector, must call [`Self::snapshot_witnessed`] when it opens.
    pub(crate) fn witnessed_before(&self) -> Result<kimmy_core::VersionVector> {
        self.snapshot_witnessed()?;
        Ok(self.witnessed_before.lock().clone().expect("read just above"))
    }

    /// [`Self::witnessed_before`], of one origin.
    pub(crate) fn witnessed_before_of(&self, origin: Origin) -> Result<Hlc> {
        self.snapshot_witnessed()?;
        Ok(self.witnessed_before.lock().as_ref().expect("read just above").get(origin))
    }

    fn read_witnessed(&self) -> Result<kimmy_core::VersionVector> {
        let table = self.open_table(tables::OPLOG_WITNESSED)?;
        let mut out = kimmy_core::VersionVector::new();
        for row in table.iter()? {
            let (node, hlc) = row?;
            out.insert(decode_origin(node.value())?, decode_hlc(hlc.value())?);
        }
        Ok(out)
    }

    /// Note that this transaction stored a row of the vector collection of `db.collection` that another member wrote,
    /// naming the document `source` ([`Self::replicated_vector_rows`]).
    pub(crate) fn note_a_replicated_vector_row(&self, db: &str, collection: &str, source: DocId) {
        self.replicated_vector_rows.lock().insert((db.to_string(), collection.to_string(), source));
    }

    /// Note that this transaction stored a non-empty chunk of the vector collection of
    /// `db.collection`, naming `source` ([`Self::replicated_vector_chunks`]).
    pub(crate) fn note_a_replicated_vector_chunk(&self, db: &str, collection: &str, source: DocId) {
        self.replicated_vector_chunks.lock().insert((
            db.to_string(),
            collection.to_string(),
            source,
        ));
    }

    /// Note that this transaction mutated vectors of `shadow`, so its
    /// `vector_generation` bumps immediately after redb's own commit
    /// succeeds, before releasing `writer_gate` and before `wait_for_flush`.
    pub(crate) fn note_vector_generation(&self, shadow: CollectionId) {
        self.vector_generation_bumps.lock().insert(shadow);
    }

    /// Note that this transaction removed rows of the vector collection `shadow` at a door, so that its generation moves
    /// when the commit has landed: the index cache reads the generation to notice a change.
    pub(crate) fn note_vector_rows_removed(&self, shadow: CollectionId) {
        self.note_vector_generation(shadow);
    }

    /// The engine this transaction writes.
    pub(crate) fn engine(&self) -> &Engine {
        self.engine
    }

    /// Whether a write of a document's stored record must be noted for promotion: the side holds a record, or this
    /// transaction put one there. One load on every write of the documents table, and nothing more while the side is
    /// empty, which is the state at rest.
    pub(crate) fn watches_the_side(&self) -> bool {
        self.aside_touched.load(std::sync::atomic::Ordering::Relaxed)
            || self.engine.aside_rows.load(std::sync::atomic::Ordering::Relaxed) > 0
    }

    /// Note that this transaction wrote the stored record at `key` of `collection` ([`Self::states_written`]).
    pub(crate) fn note_state_written(&self, collection: u64, key: &[u8]) {
        #[cfg(test)]
        crate::vector_aside::side_work::note();
        self.states_written.lock().insert((collection, key.to_vec()));
    }

    /// The documents noted by [`Self::note_state_written`], taken.
    pub(crate) fn take_states_written(&self) -> std::collections::BTreeSet<(u64, Vec<u8>)> {
        std::mem::take(&mut *self.states_written.lock())
    }

    /// Note that this transaction moved the side's count by `delta` records.
    pub(crate) fn note_aside_rows(&self, delta: i64) {
        self.aside_touched.store(true, std::sync::atomic::Ordering::Relaxed);
        self.aside_rows.fetch_add(delta, std::sync::atomic::Ordering::Relaxed);
    }

    /// Note that this transaction moved [`tables::VECTOR_ASIDE_DOCS`]'s row count by `delta`.
    pub(crate) fn note_aside_docs_rows(&self, delta: i64) {
        self.aside_docs_rows.fetch_add(delta, std::sync::atomic::Ordering::Relaxed);
    }

    /// Note what became of one record aside in this transaction ([`Self::aside_outcomes`]).
    pub(crate) fn note_aside_outcome(&self, outcome: crate::vector_aside::Outcome) {
        self.aside_outcomes.note(outcome, 1);
    }

    /// The pending removal records of this transaction (`crate::vector_removal`).
    pub(crate) fn vector_removals(&self) -> &parking_lot::Mutex<crate::vector_removal::Pending> {
        &self.vector_removals
    }

    /// Let go of the writer and record how long it was held.
    fn release(&mut self) {
        if self.gate.is_some() {
            // Cleared while the gate is still held (ADR-220).
            self.engine.writer_hold.clear();
            self.engine.flushed_reads.held_by_this_thread(false);
            drop(self.gate.take());
            // Decrement `active_writers` after `gate` is free so a woken
            // coalescer leader acquires the writer gate immediately (ADR-291).
            drop(self.active_writer.take());
            let released = std::time::Instant::now();
            let from = self.held_from;
            let commit_from = self.commit_from.unwrap_or(released);
            let counted_at = self.counted_at.unwrap_or(commit_from);
            self.engine.record_writer_hold(
                released - from,
                self.holder,
                self.meter.take(),
                [commit_from - from, counted_at - commit_from, released - counted_at],
            );
        } else {
            drop(self.active_writer.take());
        }
    }

    /// What this transaction owes the live-count tables, for the write paths
    /// to add to as they go.
    pub(crate) fn live_counts(&self) -> &parking_lot::Mutex<crate::live_count::Pending> {
        &self.live_counts
    }

    /// Note a loss entry of this member's own of `kind`, minted in this transaction.
    pub(crate) fn note_loss_minted(&self, kind: kimmy_core::merge_state::LossKind) {
        self.loss_minted.lock()[kind.index()] += 1;
    }

    /// [`Self::commits_flushed`], for a mint that holds the transaction by a shared reference: the commit flushes on its own, after
    /// its settle pass, whose mints are owed the same.
    pub(crate) fn owe_commits_flushed(&self) {
        self.flush_owed.store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Note a swap's loss record this member minted in this transaction: the commit counts it once it has landed and publishes its
    /// entry.
    pub(crate) fn note_out_loss_minted(&self, entry: OplogEntry) {
        self.out_loss_minted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.out_loss_written.lock().push(entry);
    }

    /// Note a swap's loss record of a `field` cell that this transaction refused at its window, or evicted from it: the commit counts it
    /// once it has landed. The counter counts judgements: a key refused again, by another route or another pull, is counted again, and a
    /// row evicted is counted when it is evicted, not each time its entry is seen after.
    pub(crate) fn note_out_loss_dropped(&self, dropped: crate::out_loss::Dropped) {
        self.out_loss_dropped[dropped.index()].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Note an entry about a swap's loss record this transaction wrote, for the commit to publish once it has landed.
    pub(crate) fn note_out_loss_written(&self, entry: OplogEntry) {
        self.out_loss_written.lock().push(entry);
    }

    /// Note a member-local `CollectionReplaced` observation this transaction wrote, for the commit
    /// to publish once it has landed.
    pub(crate) fn note_collection_replaced(&self, entry: OplogEntry) {
        self.collection_replaced_written.lock().push(entry);
    }

    pub(crate) fn commit(self) -> Result<()> {
        self.commit_holding(None)
    }

    /// [`Self::commit`], for a caller that raised a mark in this transaction and holds the mark's lock. The commit lets the
    /// lock go once it has landed, before it waits for a flush. A caller that
    /// held it until this returned would wait for a flush that needs the writer, while the holder of the writer waits
    /// for the lock.
    pub(crate) fn commit_holding(
        mut self,
        marked: Option<crate::collection_mark::MarkGuard<'_>>,
    ) -> Result<()> {
        // The one span in this crate, at the one place a write reaches the
        // disk. `commits_are_counted_at_one_chokepoint` already proves this is
        // the only such place, so the span inherits that proof: redb has a
        // single writer and every commit is an fsync, which makes this the
        // segment of a trace that shows what a write *cost* rather than how
        // much of it was CPU.
        //
        // Plain `tracing`, with no OpenTelemetry dependency in this crate. The
        // binary's `tracing-opentelemetry` layer converts it if an operator
        // configured a collector, and if none is configured this is the same
        // disabled-span check every other `tracing` call site already pays.
        let _span = tracing::info_span!("storage.commit").entered();
        // The records aside whose lives this transaction made heard of go to the door first (AS-2): what they store and
        // remove is still work for the marks and the removal records below.
        self.engine.promote_aside_in(&self)?;
        let aside_moved = self.aside_rows.load(std::sync::atomic::Ordering::Relaxed);
        let aside_docs_moved = self.aside_docs_rows.load(std::sync::atomic::Ordering::Relaxed);
        let aside_outcomes = self.aside_outcomes.read();
        // Still work: it reads documents and vectors and writes the marks, after every row the transaction stores.
        let rows = std::mem::take(&mut *self.replicated_vector_rows.lock());
        for (db, collection, source) in &rows {
            self.engine.mark_if_a_replicated_row_left_the_set_stale_in_txn(
                &self, db, collection, source,
            )?;
        }
        let chunks = std::mem::take(&mut *self.replicated_vector_chunks.lock());
        let mut cleanup_marked = false;
        for (db, collection, source) in &chunks {
            if self.engine.mark_cleanup_due_if_tombstone_in_txn(&self, db, collection, source)? {
                cleanup_marked = true;
            }
        }
        // The removal records: after the last row of the transaction, and before the marks they owe are taken.
        crate::vector_removal::flush(&self)?;
        // The mark of each collection whose read this transaction changed with no arrival of its own:
        // last, before the inner commit, under the mark's lock, which is held until the commit has landed.
        let owed: Vec<(String, String)> =
            std::mem::take(&mut *self.state_applied.lock()).into_iter().collect();
        // A collection whose `applied` time rises in this commit needs no `webhook` time beside it: a webhook reads the
        // later of the two.
        let noted: Vec<(String, String)> = std::mem::take(&mut *self.for_webhooks_noted.lock())
            .into_iter()
            .filter(|collection| !owed.contains(collection))
            .collect();
        let marking = match owed.is_empty() && noted.is_empty() {
            true => marked,
            false => {
                // A caller's lock is used where it handed one over: a promotion above can owe a mark no caller foresaw.
                let held = marked.unwrap_or_else(|| self.engine.lock_the_mark());
                crate::collection_mark::raise(
                    self.engine,
                    &self,
                    &held,
                    &owed,
                    crate::collection_mark::Raise::Applied,
                )?;
                crate::collection_mark::raise(
                    self.engine,
                    &self,
                    &held,
                    &noted,
                    crate::collection_mark::Raise::Webhook,
                )?;
                Some(held)
            }
        };
        #[cfg(test)]
        crate::hold_meter::test_hooks::at_phase(crate::hold_meter::Phase::Work);
        self.commit_from = Some(std::time::Instant::now());
        #[cfg(test)]
        crate::hold_meter::test_hooks::at_phase(crate::hold_meter::Phase::Counts);
        // Every swapped name this transaction touched is settled in it through the register function: its marks, register drop rows,
        // burials, post-drop row, definition floor, and visibility row commit with the facts they were computed from.
        let settled_changed = self.engine.settle_noted_names_in_txn(&self)?
            || self.settled_changed.load(std::sync::atomic::Ordering::Relaxed);
        // A swap mint made where the transaction was held by a shared reference, the settle pass's included: flushed on its own
        if self.flush_owed.load(std::sync::atomic::Ordering::Relaxed) {
            self.commits_flushed();
        }
        let mut txn = self.txn.take().expect("a transaction is taken once");
        // The live counts and their mark, once for the whole transaction and
        // inside it (ADR-174's addendum). Before the inner commit, so this is
        // the same commit as the records that moved them and a failure here
        // fails the write rather than leaving a landed batch miscounted.
        crate::containment::flush_pending_epochs(self.engine, &txn)?;
        let docs_touched = {
            let pending = self.live_counts.lock();
            crate::live_count::flush(&txn, &pending)?;
            pending.touched_collections()
        };
        // The last row is written. Nothing reads the record of them yet but the check of a test build.
        let captured = txn.take_captured();
        #[cfg(any(test, feature = "test-hooks"))]
        let landing = self.engine.landing(captured, self.begun_at);
        #[cfg(not(any(test, feature = "test-hooks")))]
        drop(captured);
        self.counted_at = Some(std::time::Instant::now());
        #[cfg(test)]
        crate::hold_meter::test_hooks::at_phase(crate::hold_meter::Phase::Commit);
        let engine = self.engine;
        let coalesced = self.coalesced;
        let combined_ops = self.combined_ops;
        // Landed without its own flush even when no other writer is there, so that it is visible for the length of
        // the flush that follows. What reads the oplog does not see it until then (`crate::flushed_reads`).
        let early = self.show_early
            && marking.is_none()
            && rows.is_empty()
            && chunks.is_empty()
            && self.wrote_only_documents();
        let is_write = self.holder == WriterHolder::Write;
        // The standing lives this transaction buried by a seed or a replicated drop: counted and reported once the inner commit has landed,
        // and by nothing else
        let life_burials = crate::register::take_life_burials();
        // A burial or a definition-floor raise by the register changes the catalogue from a window or a grant, which are not DDL transactions
        let changes_collections =
            self.holder == WriterHolder::Ddl || !self.burials.lock().is_empty() || settled_changed;
        let changes_register =
            changes_collections || self.settled_a_name.load(std::sync::atomic::Ordering::Relaxed);
        // The fsync (or the wait at the barrier) is the blocking part; see
        // [`blocking`] for why it must not happen on an async worker.
        blocking(move || {
            enum InlineFlush {
                Solo,
                Carry { generation: u64, covered: u64 },
            }
            // Inline durable commit (ADR-291 addendum, ADR-295):
            // - A `WriteCombiner` batch (`combined_ops.is_some()`) ALWAYS commits inline with
            //   `Durability::Immediate` in one transaction, carrying any prior non-durable
            //   coalescer tickets `<= c.issued` along.
            // - Otherwise, under adaptive `coalesced` (`!force_full_window`) when no other writer
            //   is active or queued (`active_writers == 1`), upgrade inline to
            //   `Durability::Immediate` to avoid double-transaction CoW write amplification.
            let inline_flush = if combined_ops.is_some() {
                if coalesced {
                    txn.set_durability(redb::Durability::Immediate)
                        .expect("an immediate commit is always allowed");
                }
                let guard = engine.coalescer.lock();
                match guard.as_ref() {
                    Some(c) if c.issued > c.flushed => {
                        Some(InlineFlush::Carry { generation: c.generation, covered: c.issued })
                    }
                    _ => Some(InlineFlush::Solo),
                }
            } else if coalesced
                && !early
                && engine.active_writers.load(std::sync::atomic::Ordering::Acquire) == 1
            {
                let guard = engine.coalescer.lock();
                if let Some(c) = guard.as_ref()
                    && !c.force_full_window
                {
                    txn.set_durability(redb::Durability::Immediate)
                        .expect("an immediate commit is always allowed");
                    if c.issued > c.flushed {
                        Some(InlineFlush::Carry { generation: c.generation, covered: c.issued })
                    } else {
                        Some(InlineFlush::Solo)
                    }
                } else {
                    None
                }
            } else {
                None
            };
            #[cfg(test)]
            let inline_flush_started = match inline_flush {
                Some(InlineFlush::Carry { .. }) => {
                    Some(engine.flush_starts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1)
                }
                _ => None,
            };
            let aside_adding = aside_moved > 0 || aside_docs_moved > 0;
            let append_only_mutations =
                self.append_only_replicated_mutations.load(std::sync::atomic::Ordering::Relaxed);
            if aside_adding {
                engine.aside_inserting.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            // Read while the writer is still held, so the flag is this
            // commit's: commits are serialized by the writer.
            engine.health.begin_commit();
            // Before any reader can see a row this commit writes, its name is there to find it by
            // (`crate::collection_names`, the invariant). What a failed commit announced stays: it finds nothing.
            engine.collection_names.announce(&self.collections_written.lock());
            if coalesced && inline_flush.is_none() {
                engine.flushed_reads.landing(&engine.db, &engine.collection_names);
            }
            let committed = crate::health::committing(is_write, || {
                if coalesced && inline_flush.is_none() {
                    txn.commit()
                } else {
                    engine.flushed_reads.flushing(|| txn.commit())
                }
            });
            let synced = engine.health.synced();
            // Cleared again once read, so the flag is only ever this commit's.
            engine.health.begin_commit();
            if let Err(e) = committed {
                if aside_adding {
                    engine.aside_inserting.store(false, std::sync::atomic::Ordering::Release);
                }
                return Err(if synced {
                    StorageError::OutcomeUnknown(e.to_string())
                } else {
                    e.into()
                });
            }
            #[cfg(any(test, feature = "test-hooks"))]
            if let Some(landing) = landing {
                landing.landed(&engine.db);
            }
            engine
                .commits
                .fetch_add(combined_ops.unwrap_or(1), std::sync::atomic::Ordering::Relaxed);
            if append_only_mutations != 0 {
                engine
                    .append_only_replicated_mutations
                    .fetch_add(append_only_mutations, std::sync::atomic::Ordering::Relaxed);
            }
            if !docs_touched.is_empty() {
                let mut gens = engine.docs_generations.lock();
                for id in docs_touched {
                    *gens.entry(CollectionId(id)).or_insert(0) += 1;
                }
            }
            #[cfg(any(test, feature = "test-hooks"))]
            crate::register_detector::commit_hooks::after_commit();
            // Moved once the inner commit has landed, when what it held and took off the side is visible: the gauge and
            // the counts say what a reader sees. A commit that fails before it lands moves neither. A coalesced commit
            // that has landed moves both, and can still answer `OutcomeUnknown` below, when the flush that was to make
            // it durable fails: the storage has failed then, and a reopen counts the side again from the table
            // (ADR-188).
            if aside_moved != 0 {
                engine.aside_rows.fetch_add(aside_moved, std::sync::atomic::Ordering::Release);
            }
            if aside_docs_moved != 0 {
                engine
                    .aside_docs_rows
                    .fetch_add(aside_docs_moved, std::sync::atomic::Ordering::Release);
            }
            if aside_adding {
                engine.aside_inserting.store(false, std::sync::atomic::Ordering::Release);
            }
            engine.aside_counts.add(aside_outcomes);
            // Bump vector generations immediately after redb commits, before
            // releasing `writer_gate` and before any coalesced `wait_for_flush`,
            // so concurrent readers can never observe new shadow rows under an
            // old generation or miss a bump on `OutcomeUnknown`.
            for shadow in std::mem::take(&mut *self.vector_generation_bumps.lock()) {
                engine.bump_vector_generation(shadow);
            }
            if cleanup_marked {
                engine.vector_cleanup_wake.notify_waiters();
            }
            // The mark's commit has landed: its lock is let go. The open streams are told below, once it is flushed.
            let marked = marking.is_some();
            drop(marking);
            // What this commit tells of itself is told once it is flushed (ADR-303): the entries it publishes, in order,
            // and the burials that have none. A stream reads nothing that is not flushed, so one woken before would find
            // nothing and wait on, with nothing left to wake it; and one ended by a notice would have been told what a
            // crash could still take back.
            let mut told = Vec::new();
            let mut buried_told = Vec::new();
            // The inner commit landed: the burials the register made are finished (published, handed to the purger)
            for (db, name, burial, cause, told_as, count_as_swap) in
                std::mem::take(&mut *self.burials.lock())
            {
                // The register's own burial: one with an entry would publish it here, before the flush.
                debug_assert!(burial.logged.is_none(), "a burial of the register mints no entry");
                let ids = engine.finish_burial(&db, &name, burial);
                // ... and announced, under the name of the physical that was buried and with the ids that went with it: a replicated
                // burial mints no entry, so this is all the vector cache and a stream of the collection are told. The cause it is
                // announced with is this member's own, as the count's is; it is the count's but for a name made again.
                crate::database_tombstone::Notify::Collect(&mut buried_told)
                    .buried_with_cause(engine, &db, &name, &ids, told_as);
                if count_as_swap {
                    engine.out_buried[cause as usize]
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            }
            // ... and what the joins of their flips found: published and counted now, the violations reported once the writer is let go
            let joined = std::mem::take(&mut *self.joined.lock());
            if joined.unkeyed_count > 0 {
                engine.count_unkeyed(joined.unkeyed_count);
            }
            if !joined.unkeyed.is_empty() {
                told.extend(joined.unkeyed);
            }
            let join_violations = joined.violations;
            // ... and the swaps their passes saw take effect, counted once, by the commit that made them
            let swaps = std::mem::take(&mut *self.swaps.lock());
            if swaps > 0 {
                engine.out_swaps.fetch_add(swaps, std::sync::atomic::Ordering::Relaxed);
            }
            // ... and the lives they buried by a seed or by a replicated drop (lost and reported, ADR-272, decision 6), counted by route and
            // warned of with both stamps
            for burial in &life_burials {
                engine.register_life_burials[burial.by as usize]
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                warn!(
                    db = %burial.db,
                    collection = %burial.logical,
                    by = LIFE_BURIAL_LABELS[burial.by as usize],
                    asker = burial.asker,
                    dropped = ?burial.dropped,
                    life_created = ?burial.life_created,
                    "a stage of this name was created below a drop of it, and this member's life of the name is buried by the drop, as it is on \
                     every member that knew of the swap"
                );
            }
            // The inner commit landed: the loss entries this transaction minted are events this member has made.
            for (kind, minted) in self.loss_minted.lock().iter().enumerate() {
                if *minted > 0 {
                    engine.conflicts_resolved[kind]
                        .fetch_add(*minted, std::sync::atomic::Ordering::Relaxed);
                }
            }
            // ... and so are the swap loss records it minted, which are published with the observations of records that entered
            // this member's state
            let out_loss_minted = self.out_loss_minted.load(std::sync::atomic::Ordering::Relaxed);
            if out_loss_minted > 0 {
                engine.out_loss_records[0]
                    .fetch_add(out_loss_minted, std::sync::atomic::Ordering::Relaxed);
            }
            for (reason, dropped) in self.out_loss_dropped.iter().enumerate() {
                let dropped = dropped.load(std::sync::atomic::Ordering::Relaxed);
                if dropped > 0 {
                    engine.out_loss_dropped[reason]
                        .fetch_add(dropped, std::sync::atomic::Ordering::Relaxed);
                }
            }
            if changes_collections {
                engine.collections_generation.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            // Only now that the inner commit has landed, and still under the writer (`crate::collection_names`).
            engine.collection_names.settle(
                std::mem::take(&mut *self.collections_removed.lock()),
                std::mem::take(&mut *self.collections_written.lock()),
            );
            #[cfg(test)]
            engine.collection_names.assert_is_the_catalogue(&engine.db);
            if changes_register {
                engine.register_generation.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            let unbound_touched = std::mem::take(&mut *self.unbound_stages_touched.lock());
            let collection_replaced_written =
                std::mem::take(&mut *self.collection_replaced_written.lock());
            told.extend(collection_replaced_written);
            let out_loss_written = std::mem::take(&mut *self.out_loss_written.lock());
            told.extend(out_loss_written);
            // A commit by a class task is a local success and a beat (ADR-213).
            crate::class_step::commit_ok();
            // Record inline durable flush coverage (or take a barrier ticket)
            // **before** the writer is let go: a waiting leader must observe
            // `c.flushed >= ticket.number` before `active_writers` drops to 0,
            // and a barrier flush reads `c.issued` under the writer so every
            // non-durable commit that landed is either covered by the next
            // flush or holds a ticket no earlier flush can claim.
            let ticket = match inline_flush {
                Some(InlineFlush::Solo) => {
                    engine.fsyncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    None
                }
                Some(InlineFlush::Carry { generation, covered }) => {
                    engine.fsyncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    #[cfg(test)]
                    if let Some(started) = inline_flush_started {
                        engine
                            .flushed_start
                            .fetch_max(started, std::sync::atomic::Ordering::SeqCst);
                    }
                    let mut guard = engine.coalescer.lock();
                    if let Some(c) = guard.as_mut()
                        && c.generation == generation
                    {
                        c.flushed = c.flushed.max(covered);
                    }
                    drop(guard);
                    engine.coalesce_woken.notify_all();
                    None
                }
                None if coalesced => engine.issue_ticket(),
                None => None,
            };
            #[cfg(test)]
            let landed_after = engine.flush_starts.load(std::sync::atomic::Ordering::SeqCst);
            // The writer is free from here: what follows is the barrier,
            // whose leader opens a transaction of its own (ADR-088).
            self.release();
            // The violations a join's build found are reported now: durable, and the writer free, because recording one is a transaction
            // of its own. The index is committed, so a failure is logged and never fails the flip, which is not delivered again.
            for (coll, violations) in join_violations {
                if let Err(e) = engine.report_index_backfill_violations(&coll, &violations) {
                    tracing::error!(
                        db = %coll.db,
                        collection = %coll.name,
                        error = %e,
                        "could not record the violations of an index built by a flip's join; the index stands"
                    );
                }
            }
            #[cfg(test)]
            barrier_hooks::reach(barrier_hooks::Point::Released);
            if inline_flush.is_some() {
                // Already durably synced inline and accounted for above. For a combined
                // multi-writer transaction of `ops` logical commits, `ops - 1` skipped
                // their own fsync and shared this commit's single fsync (ADR-295).
                if let Some(ops) = combined_ops
                    && ops > 1
                {
                    engine.grouped_commits.fetch_add(ops - 1, std::sync::atomic::Ordering::Relaxed);
                }
            } else if coalesced {
                engine.grouped_commits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                // This commit is visible and not yet durable; a flush that
                // was to make it durable failed. Whether its pages reached
                // the disk is not known, whatever the flush got to.
                engine
                    .wait_for_flush(ticket)
                    .map_err(|e| StorageError::OutcomeUnknown(e.to_string()))?;
                #[cfg(test)]
                if engine.flushed_start.load(std::sync::atomic::Ordering::SeqCst) <= landed_after {
                    engine.durability_violations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            } else {
                engine.fsyncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            // Flushed: the streams are woken to read the mark, and what was written of the commit's own.
            if marked {
                engine.wake_for_a_mark();
            }
            for collection in buried_told {
                engine.send_buried(vec![collection]);
            }
            engine.publish(told);
            // The commit touched a swapped name or a stage, durable and with the writer let go: refresh only the touched
            // logical names (their bounded `{logical}.__stg.` prefix ranges) rather than scanning the whole catalogue
            // (ADR-272, decision 15). Plain collection DDL touches nothing here. The bytes each stage holds are kept, not
            // measured again.
            if !unbound_touched.is_empty() {
                engine.refresh_unbound_stages_for_names_or_warn(
                    &unbound_touched,
                    crate::walk::WalkScope::Background,
                    "after a commit that changed the register",
                );
            }
            Ok(())
        })
    }

    pub(crate) fn abort(mut self) -> std::result::Result<(), redb::StorageError> {
        let txn = self.txn.take().expect("a transaction is taken once");
        let result = txn.abort();
        self.release();
        result
    }
}

/// The error a waiter gets from a failed flush that covered its commit: the
/// leader's own, as text, since a `CommitError` is not `Clone`.
fn flush_failed(error: &str) -> redb::CommitError {
    redb::CommitError::Storage(redb::StorageError::Io(std::io::Error::other(format!(
        "the shared flush covering this commit failed: {error}"
    ))))
}

/// A test-only point in the barrier, for the test that a commit landing
/// between a flush and its bookkeeping is not taken as covered by it.
#[cfg(test)]
pub(crate) mod barrier_hooks {
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(crate) enum Point {
        /// The leader's flush has committed and let go of the writer, and
        /// the leader has not yet recorded what it covered.
        FlushedBeforeBookkeeping,
        /// A commit that was its own flush is visible, and not counted as flushed yet.
        VisibleNotCounted,
        /// A durable commit is about to make its last sync.
        Syncing,
        /// The disk has answered that sync, and the commit has not returned.
        Synced,
        /// A committer has let go of the writer and not yet reached the
        /// barrier.
        Released,
        /// The leader has recorded its flush and woken the waiters, and has
        /// not yet gone round again.
        AfterBookkeeping,
    }

    type Hook = Box<dyn FnOnce()>;

    thread_local! {
        static HOOKS: RefCell<Vec<(Point, Hook)>> = const { RefCell::new(Vec::new()) };
    }

    /// Run `f` the first time this thread reaches `point`. One hook per
    /// point; several points may be armed at once.
    pub(crate) fn at(point: Point, f: impl FnOnce() + 'static) {
        HOOKS.with(|h| {
            let mut h = h.borrow_mut();
            h.retain(|(at, _)| *at != point);
            h.push((point, Box::new(f)));
        });
    }

    pub(crate) fn reach(point: Point) {
        let hook = HOOKS.with(|h| {
            let mut h = h.borrow_mut();
            let i = h.iter().position(|(at, _)| *at == point)?;
            Some(h.remove(i).1)
        });
        if let Some(f) = hook {
            f();
        }
    }
}

impl Drop for WriteTxn<'_> {
    fn drop(&mut self) {
        // A transaction dropped on an error path: redb aborts it, and the
        // writer is let go after that, never before.
        drop(self.txn.take());
        self.release();
    }
}

impl std::ops::Deref for WriteTxn<'_> {
    type Target = crate::capture::Txn;

    fn deref(&self) -> &Self::Target {
        self.txn.as_ref().expect("a transaction is taken only by commit or abort")
    }
}

/// Test-only ways to make the definition check answer as it does in the field.
///
/// The bound exists for a check that can fail for ever, and the input that made
/// that happen is fixed — so without a way to force the failure, the bound would
/// be untestable code guarding against something nothing can now produce.
#[cfg(test)]
pub(crate) mod definition_hooks {
    use std::cell::Cell;

    thread_local! {
        static NEVER: Cell<bool> = const { Cell::new(false) };
    }

    /// Make every definition check on this thread answer "changed".
    pub(crate) fn never_matches(on: bool) {
        NEVER.with(|n| n.set(on));
    }

    pub(crate) fn never() -> bool {
        NEVER.with(|n| n.get())
    }

    /// Run `change` with every definition check on this thread answering
    /// "changed", and require the error the bound gives, naming
    /// `collection` (`db.name`) and the attempts it made.
    ///
    /// The hook is reset on every way out, a panic included, so one test
    /// cannot leave it set for the next on the same thread.
    pub(crate) fn assert_exhausted<T>(collection: &str, change: impl FnOnce() -> crate::Result<T>) {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                never_matches(false);
            }
        }
        never_matches(true);
        let reset = Reset;
        let outcome = change();
        drop(reset);
        let Err(err) = outcome else {
            panic!("a check that never passes must end in the bound's error, and this succeeded");
        };
        let msg = err.to_string();
        assert!(msg.contains(collection), "the error names {collection}: {msg}");
        assert!(
            msg.contains(&format!("after {} attempts", crate::Engine::MAX_DEFINITION_RETRIES)),
            "and is the bound's, after every attempt it allows: {msg}"
        );
    }
}

/// What an open is asked beyond a path: a builder, so that the opens that need
/// nothing extra (a hundred test call sites among them) are untouched.
#[derive(Clone, Debug, Default)]
pub struct OpenOptions {
    cache_bytes: Option<usize>,
    force_rebuild: Option<&'static str>,
    /// The epoch a mint must be strictly above (D13 containment, ADR-274): a restore into a halted
    /// host's directory passes the newer epoch the marker names. Read at the mint, which starts
    /// above it whatever the clock says.
    epoch_floor: Option<Epoch>,
}

impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// A bound on redb's page cache, as [`Engine::open_with_cache`] takes.
    pub fn cache_bytes(mut self, bytes: usize) -> Self {
        self.cache_bytes = Some(bytes);
        self
    }

    /// Rebuild the live counts and the digests whatever their marks say,
    /// because the start cannot show the previous run left them current. The
    /// reason is logged with the rebuild.
    pub fn force_rebuild(mut self, why: &'static str) -> Self {
        self.force_rebuild = Some(why);
        self
    }

    /// The epoch a mint at this open must start strictly above (witness, then tick): the newer
    /// epoch a halted host was told of. No effect on an open that finds an epoch row.
    pub fn epoch_floor(mut self, floor: Epoch) -> Self {
        self.epoch_floor = Some(floor);
        self
    }
}

impl Engine {
    /// Open or create the database at `path`.
    ///
    /// Node identity lives in the database file rather than beside it, so that
    /// copying or restoring the file carries the identity with it. Identity
    /// must survive restarts: it is the tiebreak half of every write's stamp.
    pub fn open(path: &Path) -> Result<Self> {
        Self::open_with_cache(path, None)
    }

    /// Open with a bound on redb's page cache.
    ///
    /// The cache is where a node's resident memory goes: redb keeps up to
    /// this many bytes of pages and evicts only for room, never on a timer,
    /// so after a burst of reads a node sits at whatever the burst filled —
    /// measured on a three-member cluster at 460–590 MiB per member with
    /// every collection dropped and nothing to do. `None` is redb's own
    /// default (1 GiB). The daemon sets this from `storage.cache_bytes`.
    pub fn open_with_cache(path: &Path, cache_bytes: Option<usize>) -> Result<Self> {
        Self::open_as(path, cache_bytes, &crate::format::BuildVersions::ours())
    }

    /// [`Self::open_with_cache`], as a build with `build`'s versions: the
    /// store is checked before anything opens it for writing, and refused,
    /// untouched, if a newer build wrote it (ADR-190). The versions are a
    /// parameter so a test can be an older build.
    pub fn open_as(
        path: &Path,
        cache_bytes: Option<usize>,
        build: &crate::format::BuildVersions,
    ) -> Result<Self> {
        let cleared = crate::format::check_before_open_with(path, build)?;
        Self::open_cleared(path, cache_bytes, cleared)
    }

    /// Open as [`Self::open_with_cache`] does, with what else the caller asks
    /// of this open (B3 design 2.1).
    pub fn open_with(path: &Path, options: &OpenOptions) -> Result<Self> {
        let cleared =
            crate::format::check_before_open_with(path, &crate::format::BuildVersions::ours())?;
        Self::open_cleared_forced(
            path,
            options.cache_bytes,
            cleared,
            options.force_rebuild,
            options.epoch_floor,
        )
    }

    /// The read-write open, which only a [`crate::format::Cleared`] reaches.
    pub(crate) fn open_cleared(
        path: &Path,
        cache_bytes: Option<usize>,
        cleared: crate::format::Cleared,
    ) -> Result<Self> {
        Self::open_cleared_forced(path, cache_bytes, cleared, None, None)
    }

    /// [`Self::open_cleared`], with the live counts and the digests rebuilt
    /// whatever their marks say if `force_rebuild` names a reason.
    pub(crate) fn open_cleared_forced(
        path: &Path,
        cache_bytes: Option<usize>,
        cleared: crate::format::Cleared,
        force_rebuild: Option<&'static str>,
        epoch_floor: Option<Epoch>,
    ) -> Result<Self> {
        // Through a backend that meters what it is asked for, so a hold can
        // say how much of it was the disk (ADR-176). Opened exactly as
        // `Builder::create` opens it.
        crate::open_progress::set_open_phase(crate::open_progress::OpenPhase::Opening);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        // redb also calls the repair callback when it lays out a brand-new
        // file, so a repair is reported only for a file that held a database.
        let existing = file.metadata()?.len() > 0;
        let health = std::sync::Arc::new(crate::health::StorageHealth::default());
        #[cfg(test)]
        if let Some(call) = crate::hold_meter::test_hooks::ARM_AT_OPEN.with(|a| a.take()) {
            health.arm(call);
        }
        // The store's lock is taken here, before anything is written, and
        // held until redb closes the backend ([`crate::store_lock`]). What the
        // check read is read again under it, and only then is anything
        // written: the sidecar first, then whatever redb's open writes.
        let locked = file.try_clone()?;
        let already_open = |e: redb::DatabaseError| match e {
            redb::DatabaseError::DatabaseAlreadyOpen => crate::format::in_use(path),
            e => e.into(),
        };
        let inner = redb::backends::FileBackend::new(file);
        let lock = crate::store_lock::StoreLock::take(&locked, &inner).map_err(already_open)?;
        let grant = lock.grant();
        let kept = std::sync::Arc::new(crate::flushed_reads::Kept::default());
        let ordered = crate::checkpoint_sync::OrderedFile::new(
            crate::checkpoint_sync::RealFile::new(inner, locked.try_clone()?),
            std::sync::Arc::clone(&health),
            crate::checkpoint_sync::LIMITS,
        );
        let backend = crate::hold_meter::MeteredBackend::new(
            std::sync::Arc::clone(&ordered),
            lock,
            std::sync::Arc::clone(&health),
            std::sync::Arc::downgrade(&kept),
        );
        cleared.confirm_under_lock(path, &locked)?;
        drop(locked);
        #[cfg(test)]
        crate::store_lock::test_hooks::before_sidecar_write(path);
        let sidecar_written = match cleared.sidecar_before_open() {
            Some(sidecar) => {
                crate::format::write_sidecar(path, &sidecar)?;
                true
            }
            None => false,
        };
        let mut builder = Database::builder();
        if let Some(bytes) = cache_bytes {
            builder.set_cache_size(bytes);
        }
        // redb repairs a file the last process did not close cleanly, before
        // the open returns, and says nothing: the start just looks slow. About
        // 0.4 s per GiB of file, measured (ADR-188), so on a large store it is
        // the part of the start worth a line.
        let repairing = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        // And whether the repair rolled back the latest commit: redb calls
        // back at 0.3 when the primary commit slot failed verification and the
        // secondary was promoted, discarding that commit (redb 4.3,
        // `db.rs:1471-1480`). Without this a rollback at the open was silent.
        let rolled_back = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let opened = std::time::Instant::now();
        {
            let repairing = std::sync::Arc::clone(&repairing);
            let rolled_back = std::sync::Arc::clone(&rolled_back);
            let path = path.display().to_string();
            builder.set_repair_callback(move |session| {
                if existing && (session.progress() - 0.3).abs() < 1e-9 {
                    rolled_back.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                if existing && !repairing.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    crate::open_progress::set_open_phase(
                        crate::open_progress::OpenPhase::Repairing,
                    );
                    warn!(
                        path = %path,
                        "repairing the database after an unclean stop, before serving; this \
                         takes about 0.4 s per GiB of file"
                    );
                }
                debug!(progress = session.progress(), "database repair");
            });
        }
        // The one read-write open of a store, behind the check (ADR-190).
        // A panic in redb's open is a damaged store, refused like its errors
        // (`format::after_panicked_open`); the backend, and with it the lock,
        // is dropped as it unwinds.
        #[cfg(test)]
        let started = std::time::Instant::now();
        #[allow(clippy::disallowed_methods)]
        let open = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            builder.create_with_backend(backend)
        }));
        #[cfg(test)]
        crate::format::redb_time::add(started.elapsed());
        let db = match open {
            Ok(open) => open.map_err(|e| cleared.after_failed_open(path, e, sidecar_written))?,
            Err(panic) => {
                return Err(cleared.after_panicked_open(path, &*panic, sidecar_written));
            }
        };
        // redb opens unlocked when it never asks for the lock; the backend
        // holds it regardless, but a redb that stopped asking has changed how
        // it locks, and the store is not used until the backend is changed
        // to match.
        if !grant.granted() {
            drop(db);
            return Err(StorageError::Database(format!(
                "redb opened {} without asking the storage backend for its lock; this build's \
                 locking does not match its redb (ADR-190)",
                path.display()
            )));
        }
        let repairs_at_open = match (
            repairing.load(std::sync::atomic::Ordering::Relaxed),
            rolled_back.load(std::sync::atomic::Ordering::Relaxed),
        ) {
            (false, _) => RepairsAtOpen::default(),
            (true, false) => {
                warn!(
                    elapsed_ms = opened.elapsed().as_millis() as u64,
                    rolled_back = false,
                    "database repaired after an unclean stop"
                );
                RepairsAtOpen { kept: 1, rolled_back: 0 }
            }
            (true, true) => {
                warn!(
                    elapsed_ms = opened.elapsed().as_millis() as u64,
                    rolled_back = true,
                    "database repaired after an unclean stop, rolling back its latest commit, \
                     which failed verification: the commit the stop interrupted, or damage to \
                     it. A commit a client was told had succeeded is not lost this way unless \
                     the disk lost it; if the previous run ended cleanly, the store is damaged \
                     (see operations.md, \"Checking a store\")"
                );
                RepairsAtOpen { kept: 0, rolled_back: 1 }
            }
        };
        if repairs_at_open != RepairsAtOpen::default() {
            crate::open_progress::set_open_phase(crate::open_progress::OpenPhase::Opening);
        }

        // A newer schema or redb is refused before the ensure-tables commit,
        // not after it. The check before the open already refused every store
        // it could read; this makes the order structural, and it is what stops
        // a dirty store with no sidecar that a newer redb wrote.
        crate::migrate::refuse_other_schema(&db, path, &cleared.build)?;

        // A store of the previous release's schema is upgraded here, before any
        // other commit of this open: the sidecar is raised to this build's schema
        // first, so the build that wrote the store refuses it from then on, and
        // one transaction runs every step and records the schema (ADR-286).
        {
            let build = cleared.build.clone();
            crate::migrate::upgrade(&db, path, &cleared.build, &|schema| {
                crate::format::raise_schema(path, schema, &build)
            })?;
        }

        // This build may write to the store, and the upgrade has had the space it asked for.
        ordered.allocate_holes()?;

        // Ensure every table exists up front so that read transactions never
        // have to handle a missing table.
        // A store with no late-from table judges the writes of every swapped name again once it is open: a fresh or upgraded one,
        // or a store restored from a backup predating `T_OUT_LATE_FROM` (ADR-272, decision 8).
        let judge_late_at_open = {
            use redb::{ReadableDatabase as _, TableHandle as _};
            let name = tables::OUT_LATE_FROM.name();
            !db.begin_read()?.list_tables()?.any(|held| held.name() == name)
        };
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        {
            {
                // The redb that writes this store, recorded in the first commit
                // that makes META and before the schema: a store this build wrote
                // therefore never holds a schema without it, whichever commit a
                // stop falls after. `refuse_other_schema` has just run, so what
                // reaches here records this build's minor or nothing.
                let mut meta = txn.open_table(tables::META)?;
                if meta.get(crate::format::META_REDB_VERSION)?.is_none() {
                    let ours = format!("{}.{}", cleared.build.redb.0, cleared.build.redb.1);
                    meta.insert(crate::format::META_REDB_VERSION, ours.as_bytes())?;
                    // A store with no redb recorded is a fresh one (a restore records it before the store is
                    // opened): it has no loss entries to park, so `LOSS_PENDING` counts as built from its first
                    // commit, and no later commit is spent on it (the rebuild below is for a restored store).
                    meta.insert(crate::tables::META_LOSS_PENDING_BUILT, [1u8].as_slice())?;
                }
            }
            let _ = txn.open_table(tables::DATABASES)?;
            let _ = txn.open_table(tables::COLLECTIONS)?;
            let _ = txn.open_table(tables::DOCS)?;
            let _ = txn.open_table(tables::INDEX_ENTRIES)?;
            let _ = txn.open_table(tables::OPLOG)?;
            let _ = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let _ = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            let _ = txn.open_table(tables::OPLOG_VERSIONS)?;
            let _ = txn.open_table(tables::OPLOG_WITNESSED)?;
            let _ = txn.open_table(tables::OPLOG_FIGURE)?;
            let _ = txn.open_table(tables::VECTOR_REMOVALS)?;
            crate::ended_marks::open_tables(&txn)?;
            let _ = txn.open_table(tables::INDEXES_DROPPED)?;
            let _ = txn.open_table(tables::OPLOG_COLLECTED)?;
            let _ = txn.open_table(tables::OPLOG_HELD)?;
            let _ = txn.open_table(tables::OPLOG_UNAPPLIED)?;
            let _ = txn.open_table(tables::LIVE_COUNTS)?;
            let _ = txn.open_table(tables::LIVE_COUNTS_THROUGH)?;
            let _ = txn.open_table(tables::LIVE_DIGESTS)?;
            let _ = txn.open_table(tables::LIVE_DIGESTS_THROUGH)?;
            let _ = txn.open_table(tables::MISSING_THROUGH)?;
            let _ = txn.open_table(tables::LOSS_PENDING)?;
            crate::register::open_tables(&txn)?;
            let _ = txn.open_table(tables::PURGE_NOT_BEFORE)?;
            let _ = txn.open_table(tables::VECTOR_CLEANUP_DUE)?;
            let _ = txn.open_table(tables::VECTOR_ASIDE)?;
            let _ = txn.open_table(tables::VECTOR_ASIDE_DOCS)?;
            let _ = txn.open_table(tables::OUT_LATE_FROM)?;
            let _ = txn.open_table(tables::REGISTER_REPAIR_RECORDS)?;
            // The first write of a start that decided the rebuild is forced:
            // from here the store says "rebuild required" whatever any exit
            // marker says (B3 design 2.1, layer 2).
            if force_rebuild.is_some() {
                crate::live_walk::force_marks_deleted(&txn)?;
            }
            // Created with the others, so reading the record never meets a
            // missing table (`crate::verified`).
            let _ = txn.open_table(tables::VECTOR_VERIFIED)?;
            // The violations table, with the others so a read never meets it
            // missing (ADR-200).
            let _ = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            // The tombstone horizon's reset, in this commit and before the sidecar is
            // brought to this build (design 13.1): a store the evidence cannot vouch
            // for, or with no key, starts at this start's time, never lower than it was.
            crate::tombstone_horizon::reset_at_open(
                &txn,
                cleared.horizon_is_untrusted(),
                kimmy_core::Hlc::new(physical_now_ms(), 0),
            )?;
        }
        txn.commit()?;
        #[cfg(test)]
        if crate::hold_meter::test_hooks::STOP_OPEN_AFTER.with(|s| s.get()) == Some("tables") {
            return Err(StorageError::Database("stopped after the tables".into()));
        }

        // A fresh store is stamped with this build's schema.
        let build = cleared.build.clone();
        crate::migrate::run(&db, path, build.schema, &|schema| {
            crate::format::raise_schema(path, schema, &build)
        })?;
        #[cfg(test)]
        if crate::hold_meter::test_hooks::STOP_OPEN_AFTER.with(|s| s.get()) == Some("schema") {
            return Err(StorageError::Database("stopped after the schema".into()));
        }
        // The redb that last opened this store for writing, in the store too,
        // so a clean store whose sidecar is gone is still refused by an older
        // redb's build.
        crate::migrate::record_redb_version(&db, &build, path)?;
        crate::format::reconcile_after_open(path, crate::migrate::stored_version(&db)?, &build);

        // The arrival index is derived from the oplog, so a database written
        // before it existed — or by a build that did not maintain it — is
        // repaired rather than refused. That is why adding it needed no format
        // version bump: there is no state here that the oplog does not already
        // determine.
        Self::rebuild_arrival_index_if_stale(&db)?;
        Self::verify_version_vector_at_open(&db)?;
        Self::seed_collected_if_untracked(&db)?;
        // After the arrival index, whose end the counts' mark is compared
        // against: a repaired index appends positions, and the counts are
        // rebuilt with it (ADR-174). One walk rebuilds the counts and the
        // digests, in chunks that commit and honour a stop (B3).
        crate::live_walk::run(&db, force_rebuild)?;

        // Nothing but a cfg set by hand stands between the benchmark control
        // and a person, which is not enough. Such a build keeps no live
        // counts: nothing here is corrupted on disk — the mark is never written,
        // so a later ordinary start rebuilds — but *this* process serves an
        // empty count table, and the divergence check reads that as a
        // divergence on every contact.
        #[cfg(kimmy_bench_no_live_counts)]
        tracing::error!(
            "this build was compiled with `--cfg kimmy_bench_no_live_counts`: it does not keep the live \
             document counts, and the cross-member divergence check will report differences \
             that do not exist. It is a benchmark control and must never serve traffic."
        );

        let resumed = Self::resume_hlc(&db)?;
        let mut clock = HlcClock::resuming_from(resumed);
        // After the clock resumed, so a minted epoch starts at or above every stamp the store
        // holds. A first open, a restored store and a rewound one all find no row and mint.
        let Identity { node_id, epoch, minted, founding_epoch } =
            Self::load_identity(&db, &mut clock, epoch_floor)?;
        // No entry of an epoch is older than its start: a peer that has never witnessed this
        // origin asks for it from there (`VersionVector::behind`), and a write stamped below it
        // would never be asked for. A kept epoch may have been minted on a clock ahead of this
        // one (a moved data directory, a boot before the clock was stepped forward, a restore on
        // another host) with nothing written under it since, so the store's stamps are all below
        // its start: resume at or above it. The row is this member's own mint, never a value a
        // restore carried (a restore skips it).
        clock.witness(epoch.start_hlc());

        if resumed != Hlc::ZERO {
            debug!(hlc = %resumed, "resumed logical clock from the oplog tail");
        }

        let (events, _) = broadcast::channel(EVENT_BUFFER);

        info!(node = %node_id, path = %path.display(), "storage engine open");

        // Read before anything of this run can write under this origin. A start that kept its
        // epoch and has written under it asks from its own position under it. A start whose
        // epoch has written nothing yet (the open that minted it after a restore, a rewind or on
        // a new store, and any later open before the first write, such as the first real start
        // after `kimmyd restore`) lost writes it may have made under any earlier epoch of this
        // node, so it asks from the lowest position of them: that over-asks, never under-asks,
        // and an entry already held is dropped by the replay's `has_oplog_entry`. Read from the
        // store at every such open, so it does not depend on the minting open's floor reaching
        // the floor file. With no earlier epoch, a kept epoch asks from its start, since no entry
        // of it is older.
        let positions = Self::read_versions(&db, tables::OPLOG_VERSIONS)?;
        let current = Origin::new(node_id, epoch);
        let own_position_at_open = if positions.iter().any(|(origin, _)| origin == current) {
            positions.get(current)
        } else {
            positions
                .iter()
                .filter(|(origin, _)| origin.node == node_id)
                .map(|(_, hlc)| hlc)
                .min()
                .unwrap_or(if minted { Hlc::ZERO } else { epoch.start_hlc() })
        };
        let (aside_rows_raw, aside_docs_rows_raw) = crate::vector_aside::rows_at_open(&db)?;
        let aside_rows_at_open = i64::try_from(aside_rows_raw).unwrap_or(i64::MAX);
        let aside_docs_rows_at_open = i64::try_from(aside_docs_rows_raw).unwrap_or(i64::MAX);
        let collection_names = {
            let txn = db.begin_read()?;
            crate::collection_names::CollectionNames::load(&txn.open_table(tables::COLLECTIONS)?)?
        };
        #[cfg(any(test, feature = "test-hooks"))]
        let capture_check = crate::capture::equivalence::Check::asked_for();
        let engine = Self {
            db,
            health,
            node_id,
            epoch,
            own_position_at_open,
            repairs_at_open,
            clock: Mutex::new(clock),
            events,
            buried: broadcast::channel(EVENT_BUFFER).0,
            swept: Mutex::new(Default::default()),
            collections_generation: std::sync::atomic::AtomicU64::new(0),
            collection_names,
            register_generation: std::sync::atomic::AtomicU64::new(0),
            vector_generations: Mutex::new(Default::default()),
            docs_generations: Mutex::new(Default::default()),
            answered_absent: Mutex::new(Default::default()),
            answered_name_swapped: Mutex::new(Default::default()),
            #[cfg(any(test, feature = "test-hooks"))]
            register_apply_chunk_for_test: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            staged_version_chunks_for_test: Mutex::new(Vec::new()),
            path: path.to_path_buf(),
            unique_violations: std::sync::atomic::AtomicU64::new(0),
            unkeyed_writes: std::sync::atomic::AtomicU64::new(0),
            unkeyed_refusals: std::sync::atomic::AtomicU64::new(0),
            ddl_relogged: std::sync::atomic::AtomicU64::new(0),
            state_held_refusals: std::sync::atomic::AtomicU64::new(0),
            vector_source_refusals: std::sync::atomic::AtomicU64::new(0),
            client_vectors_removed: std::sync::atomic::AtomicU64::new(0),
            digest_probe_busy: std::sync::atomic::AtomicBool::new(false),
            digest_check_busy: std::sync::atomic::AtomicBool::new(false),
            digest_drift: std::sync::atomic::AtomicU64::new(0),
            digest_fail_in: std::sync::atomic::AtomicU32::new(0),
            definition_fail_in: std::sync::atomic::AtomicU32::new(0),
            hint_write_fails: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            armed_faults: Mutex::new(Vec::new()),
            bind_rechecks: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            after_out_stage_hook: parking_lot::Mutex::new(None),
            commits: std::sync::atomic::AtomicU64::new(0),
            purge_deferral_ms: std::sync::atomic::AtomicU64::new(0),
            max_clock_skew_ms: std::sync::atomic::AtomicU64::new(
                crate::clock_bound::DEFAULT_MAX_CLOCK_SKEW_MS,
            ),
            default_join_retention_ms: std::sync::atomic::AtomicU64::new(
                crate::field_write::DEFAULT_JOIN_RETENTION_MS,
            ),
            vector_cleanup_wake: tokio::sync::Notify::new(),
            flushed_reads: crate::flushed_reads::FlushedReads::new(kept),
            aside_rows: std::sync::atomic::AtomicI64::new(aside_rows_at_open),
            aside_docs_rows: std::sync::atomic::AtomicI64::new(aside_docs_rows_at_open),
            aside_inserting: std::sync::atomic::AtomicBool::new(false),
            aside_counts: Default::default(),
            aside_unreadable: std::sync::atomic::AtomicU64::new(0),
            aside_scan_cursor: parking_lot::Mutex::new(None),
            #[cfg(test)]
            promotion_at_commit_off: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            aside_chunks_before_a_pull: std::sync::atomic::AtomicUsize::new(0),
            default_loss_cap: std::sync::atomic::AtomicU32::new(
                kimmy_core::LossLimits::DEFAULT.cap.into(),
            ),
            default_loss_cut: std::sync::atomic::AtomicU32::new(
                kimmy_core::LossLimits::DEFAULT.cut_bytes,
            ),
            clock_refusals: Mutex::new(Default::default()),
            register_waiting: Mutex::new(Default::default()),
            own_refusals: Mutex::new(Default::default()),
            #[cfg(any(test, feature = "test-hooks"))]
            clock_offset_ms: std::sync::atomic::AtomicI64::new(0),
            clock_frozen_ms: std::sync::atomic::AtomicU64::new(0),
            validators: Default::default(),
            multi_chunk_docs: std::sync::atomic::AtomicUsize::new(
                crate::modify::DEFAULT_MULTI_CHUNK_DOCS,
            ),
            #[cfg(any(test, feature = "test-hooks"))]
            caps_lifted_for_test: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            snapshot_room_for_test: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            snapshot_page_bytes_for_test: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            snapshot_reader_hook_for_test: Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            overtake_next_page_restore: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            refuse_the_next_adopted_validator: std::sync::atomic::AtomicBool::new(false),
            coalescer: Mutex::new(None),
            coalesce_woken: Condvar::new(),
            active_writers: std::sync::atomic::AtomicUsize::new(0),
            combiner_enabled: std::sync::atomic::AtomicBool::new(false),
            combiner: crate::combiner::WriteCombiner::new(),
            #[cfg(test)]
            flush_starts: Default::default(),
            #[cfg(test)]
            flushed_start: Default::default(),
            #[cfg(test)]
            durability_violations: Default::default(),
            fsyncs: std::sync::atomic::AtomicU64::new(0),
            grouped_commits: std::sync::atomic::AtomicU64::new(0),
            loss_refused: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            conflicts_resolved: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            out_swaps: std::sync::atomic::AtomicU64::new(0),
            out_vector_config_discarded: std::sync::atomic::AtomicU64::new(0),
            append_only_replicated_mutations: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            records_commits: std::sync::atomic::AtomicBool::new(capture_check.is_some()),
            #[cfg(not(any(test, feature = "test-hooks")))]
            records_commits: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            capture_check,
            register_apply_fence: crate::register_detector::ApplyFence::default(),
            state_skipped_busy: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            index_builds: std::sync::atomic::AtomicU64::new(0),
            out_buried: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            register_compacted: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            abandon_rechecks: std::sync::atomic::AtomicU64::new(0),
            stage_book: Arc::new(StageBook::new()),
            out_loss_records: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            out_loss_dropped: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            out_target_changed: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            writer_gate: WriterGate::new(),
            writer_hold: Arc::new(crate::writer_hold::WriterHoldWord::new()),
            writer_wait_buckets: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            writer_wait_count: std::sync::atomic::AtomicU64::new(0),
            writer_wait_sum_us: std::sync::atomic::AtomicU64::new(0),
            writer_wait_timeouts: std::sync::atomic::AtomicU64::new(0),
            stopping: std::sync::atomic::AtomicBool::new(false),
            writes_closed: std::sync::atomic::AtomicBool::new(false),
            newest_epochs: Mutex::new(std::collections::BTreeMap::new()),
            epochs_pending: Mutex::new(std::collections::BTreeMap::new()),
            epochs_pending_flag: std::sync::atomic::AtomicBool::new(false),
            founding_epoch,
            before_met: Mutex::new(None),
            met_peer: std::sync::atomic::AtomicBool::new(false),
            met_peer_written: std::sync::atomic::AtomicBool::new(false),
            halted_flag: std::sync::atomic::AtomicBool::new(false),
            halt_info: Mutex::new(None),
            halt_watch: tokio::sync::watch::channel(false).0,
            walks_stopping: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            continuing_hook: parking_lot::Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            stop_after_rows: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            stopping_after_rows: std::sync::atomic::AtomicU64::new(0),
            test_apply_delay_ms: std::sync::atomic::AtomicU64::new(0),
            #[cfg(any(test, feature = "test-hooks"))]
            watch_resolve_hook: parking_lot::Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            replay_read_hook: parking_lot::Mutex::new(None),
            #[cfg(any(test, feature = "test-hooks"))]
            fail_next_replay_read: std::sync::atomic::AtomicBool::new(false),
            held_marks_released: std::sync::atomic::AtomicU64::new(0),
            mark_lock: parking_lot::Mutex::new(()),
            marked: broadcast::channel(EVENT_BUFFER).0,
            snapshot_documents_skipped: Default::default(),
            register_carry_state: crate::register_carry::RegisterCarryState::new(),
            unbound_stages: crate::unbound_stages::UnboundStagesState::default(),
            register_resolve_fallbacks: std::sync::atomic::AtomicU64::new(0),
            snapshot_restarted: Mutex::new(std::collections::HashMap::new()),
            pulls_in_flight: Mutex::new(std::collections::HashSet::new()),
            kept_tombstones: Mutex::new(std::collections::HashMap::new()),
            snapshot_join_restarts: std::sync::atomic::AtomicU64::new(0),
            snapshot_listed_stages_left: std::sync::atomic::AtomicU64::new(0),
            register_life_burials: Default::default(),
            sync_reserved_names_refused: std::sync::atomic::AtomicU64::new(0),
            register_hidden_creations: std::sync::atomic::AtomicU64::new(0),
            writer_hold_max_us: std::sync::atomic::AtomicU64::new(0),
            writer_hold_buckets: std::array::from_fn(|_| {
                std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0))
            }),
            writer_hold_count: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            writer_hold_sum_us: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            hold_counters: Default::default(),
            serve_counters: Default::default(),
            violations: Default::default(),
            gc_scan_cursor: parking_lot::Mutex::new(None),
            empty_set_scan_cursor: parking_lot::Mutex::new(None),
            expiry_cursors: Default::default(),
            purges: Default::default(),
        };

        // A drop a restart interrupted is announced here and finished by the
        // drop purger once the node serves, not before it binds (ADR-158's
        // second addendum, ADR-189). Finishing it here held a start for as
        // long as the drop had left, and a restart part-way through a large
        // purge is exactly when a node is most wanted back.
        engine.announce_owed_purges()?;

        // The loss records parked for documents that have no row, rebuilt from the oplog when this store has not
        // built them: a restore carries the entries and not the table.
        engine.rebuild_loss_pending_if_needed()?;

        // Whether the violations table is complete: after the reports above, so
        // the tail it is compared with includes them (ADR-200).
        if Self::decide_violations_ready(engine.db())? {
            engine.violations.set_ready();
        }

        // Populate the swap register carry gauge at startup and warn immediately
        // if the opened store is already past the quarter or half threshold. A store
        // that cannot be measured still opens; the gauge reads 0 until a later
        // retention pass or snapshot measures it.
        if let Err(error) = engine.refresh_register_carry_at(physical_now_ms()) {
            warn!(%error, "could not measure the swap register at open; its size reads 0 until the next retention pass");
        }

        // Who the unbound stages are, for the gauges: the collections table and a point read of each stage's row, never a stage's
        // documents. A stage after a crash during a large `$out` can hold millions of them, and a member must not read them all
        // before it starts: the one-time background pass right after start (and each retention pass) measures their bytes. A store
        // that cannot be measured still opens, and reads no stage until a retention pass or a commit that touches a stage measures it.
        engine.refresh_unbound_stages_or_warn(crate::walk::WalkScope::Background, false, "at open");

        // Last, so that the open's own transactions above (the rebuild of the loss records goes
        // through `begin_write`) are not refused by a halt that was in force when the store was
        // closed (ADR-274).
        engine.load_halt_row()?;
        // The swap loss records that wait for a physical this member no longer holds enter its state: a burial does it in its own
        // transaction, and this is for a store whose burial did not (a restored one's). A store that opens halted writes nothing.
        if engine.halted().is_none() {
            engine.promote_waiting_out_loss_at_open()?;
            if judge_late_at_open {
                engine.judge_late_writes_at_open()?;
            }
        }
        engine.load_newest_epochs()?;
        engine.load_met_peer()?;

        Ok(engine)
    }

    /// How long callers have waited for the writer, since start (ADR-151).
    pub fn writer_wait(&self) -> WriterWaitSnapshot {
        use std::sync::atomic::Ordering::Relaxed;
        WriterWaitSnapshot {
            buckets: std::array::from_fn(|slot| self.writer_wait_buckets[slot].load(Relaxed)),
            count: self.writer_wait_count.load(Relaxed),
            sum_us: self.writer_wait_sum_us.load(Relaxed),
        }
    }

    /// Writes that gave up waiting for the writer inside their budget, since
    /// start (ADR-151).
    pub fn writer_wait_timeouts(&self) -> u64 {
        self.writer_wait_timeouts.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Entries this node held as state (ADR-160) that arrived in a window
    /// contiguous from its position and were released, since start (ADR-169's
    /// addendum). One per entry: a mark is released once, and a re-delivery
    /// of an entry already released finds no mark. Counted when the run that
    /// released them commits, so a rolled-back release is not counted.
    pub fn held_marks_released(&self) -> u64 {
        self.held_marks_released.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Documents a snapshot page carried that this member skipped since start, by `within_grant`, in
    /// the order of [`SNAPSHOT_SKIP_LABELS`] (`kimmy_snapshot_documents_skipped_total`).
    pub fn snapshot_documents_skipped(&self) -> Vec<(&'static str, u64)> {
        use std::sync::atomic::Ordering::Relaxed;
        SNAPSHOT_SKIP_LABELS
            .iter()
            .zip(&self.snapshot_documents_skipped)
            .map(|(label, count)| (*label, count.load(Relaxed)))
            .collect()
    }

    /// The budget the swap register's carry is warned against: [`crate::register_limit()`],
    /// or a test's page-budget override when set.
    pub(crate) fn register_carry_limit(&self) -> usize {
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let set = self.snapshot_page_bytes_for_test.load(std::sync::atomic::Ordering::Relaxed);
            if set != 0 {
                return set;
            }
        }
        crate::register_carry::register_limit()
    }

    /// Re-measure the swap register carry directly from storage without copying
    /// row bytes, update `kimmy_snapshot_register_carry_bytes`, and evaluate the
    /// quarter and half warnings as of `now_ms`.
    pub fn refresh_register_carry_at(&self, now_ms: u64) -> Result<u64> {
        let txn = self.db().begin_read()?;
        let measure = crate::register_carry::measure_register_carry_in(&txn)?;
        self.register_carry_state.note_measured();
        self.register_carry_state.record(
            measure.bytes,
            measure.stage_rows,
            measure.events,
            self.register_carry_limit(),
            now_ms,
        );
        Ok(measure.bytes as u64)
    }

    /// The size, in bytes, of this member's swap register carry as last measured
    /// (`kimmy_snapshot_register_carry_bytes`). It reads the stored value and
    /// never measures: a measurement walks the whole register, which only grows,
    /// so a scrape must not pay for it. The value is refreshed when the store is
    /// opened, on every retention pass and whenever a snapshot is built; use
    /// [`Self::refresh_register_carry_at`] to measure now.
    pub fn snapshot_register_carry_bytes(&self) -> u64 {
        self.register_carry_state.bytes()
    }

    /// How many times the register's tables have been measured in full since
    /// start: at open, on retention passes and on a direct refresh, never on a
    /// scrape or a read of [`Self::snapshot_register_carry_bytes`].
    pub fn register_carry_measurements(&self) -> u64 {
        self.register_carry_state.measurements()
    }

    /// Resolutions of a swapped name since start that found the stored visibility row stale and answered from the register's events
    /// (`kimmy_register_resolve_fallback_total`). Expected 0.
    pub fn register_resolve_fallbacks(&self) -> u64 {
        self.register_resolve_fallbacks.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Creations of a collection under a name this build reserves that a peer sent or a snapshot carried, with no stage's information or
    /// no recreation's stamp to make the name its own, and that this member refused (`kimmy_sync_reserved_names_refused_total`).
    /// Expected 0.
    pub fn sync_reserved_names_refused(&self) -> u64 {
        self.sync_reserved_names_refused.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Refuse the creation of `name` in `db` if the name carries a mark the swap reserves and nothing that makes it the swap's (a stage
    /// with no stage's information, a recreation with no stamp): counted and warned of, loudly, and the caller goes on with what is
    /// behind it. `from` says where it arrived. Whether it was refused.
    pub(crate) fn refuse_a_reserved_name_of_no_swap(
        &self,
        db: &str,
        name: &str,
        has_stage_info: bool,
        from: &'static str,
    ) -> bool {
        let Some(why) = kimmy_core::reserved_name_without_its_marks(name, has_stage_info) else {
            return false;
        };
        self.sync_reserved_names_refused.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        warn!(
            db = %db,
            collection = %name,
            from,
            "refused the creation of a collection under a name this build reserves for the atomic `$out` swap, which is not the swap's: {why}"
        );
        true
    }

    /// Standing lives the register has buried since start, by the route that buried them, in the order of [`LIFE_BURIAL_LABELS`]
    /// (`kimmy_register_life_burials_total{by}`): a life made over a drop of its name that a stage created below the drop turned out
    /// to be the swap's (`seed`), and a life made after a replicated drop that the drop then buried (`drop`). Lost and reported (ADR-272,
    /// decision 6); expected 0 on a cluster whose members all know of every swap before they re-create a name.
    pub fn register_life_burials(&self) -> Vec<(&'static str, u64)> {
        use std::sync::atomic::Ordering::Relaxed;
        LIFE_BURIAL_LABELS
            .iter()
            .zip(&self.register_life_burials)
            .map(|(label, count)| (*label, count.load(Relaxed)))
            .collect()
    }

    /// Creations of a collection that this member took from a peer and that its register hides: the name answers NOT FOUND for the
    /// collection just made, because an event of the name in effect here (a logical drop) is above it
    /// (`kimmy_register_hidden_creations_total`, ADR-272, decision 5). A member that answers so while another serves the collection
    /// has counted it here. Expected 0.
    pub fn register_hidden_creations(&self) -> u64 {
        self.register_hidden_creations.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A creation of `name` in `db`, stamped `created`, that this member has just taken: if the register hides it (the name answers
    /// NOT FOUND for the collection just made, because an event of the name in effect here is above it), count it and warn, with the
    /// stamp of the newest logical drop of the name, the event that hides it. `from` says where the creation arrived.
    ///
    /// A name no client can address (a stage's, a recreation's) is never asked, and a name with no event in effect is served as the
    /// collection it is, so neither reads more than the table's first row. The reading is a diagnosis: one that fails is logged and
    /// the creation, which is made, stands.
    pub(crate) fn report_a_creation_the_register_hides(
        &self,
        db: &str,
        name: &str,
        created: Hlc,
        from: &'static str,
    ) {
        if kimmy_core::is_hidden_name(name) {
            return;
        }
        // Whether it is hidden, and the stamp of the newest logical drop of the name
        let read = || -> Result<(bool, Option<Stamp>)> {
            let txn = self.db.begin_read()?;
            if !crate::register::has_events_in_effect(&txn, db, name)? {
                return Ok((false, None));
            }
            match Self::resolve_computed(&txn, db, name) {
                Ok(_) => Ok((false, None)),
                Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => {
                    Ok((true, crate::register::newest_logical_drop_read(&txn, db, name)?.0))
                }
                Err(e) => Err(e),
            }
        };
        match read() {
            Ok((false, _)) => {}
            Ok((true, hidden_by)) => {
                self.register_hidden_creations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                warn!(
                    db = %db,
                    collection = %name,
                    created = ?created,
                    hidden_by = ?hidden_by,
                    from,
                    "took the creation of a collection that the register hides: the name answers NOT FOUND here, and members that did \
                     not meet the swap in this order serve it"
                );
            }
            Err(e) => warn!(
                db = %db,
                collection = %name,
                error = %e,
                "could not tell whether the register hides a creation just taken"
            ),
        }
    }

    /// Total warnings the swap register carry's size has raised since start
    /// (quarter and half of [`crate::register_limit()`], each at most once an hour).
    pub fn register_carry_warnings(&self) -> u64 {
        self.register_carry_state.warnings_total()
    }

    /// Quarter-threshold warnings raised by the swap register carry since start.
    pub fn register_carry_quarter_warnings(&self) -> u64 {
        self.register_carry_state.quarter_warnings()
    }

    /// Half-threshold warnings raised by the swap register carry since start.
    pub fn register_carry_half_warnings(&self) -> u64 {
        self.register_carry_state.half_warnings()
    }

    /// Count one page document skipped for want of a collection ([`Self::snapshot_documents_skipped`]).
    pub(crate) fn count_snapshot_document_skipped(&self, within_grant: bool) {
        let slot = usize::from(!within_grant);
        self.snapshot_documents_skipped[slot].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Add `n` committed releases to [`Self::held_marks_released`].
    pub(crate) fn count_held_marks_released(&self, n: u64) {
        self.held_marks_released.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// The longest any one transaction has held the writer, since start.
    pub fn writer_hold_max(&self) -> std::time::Duration {
        std::time::Duration::from_micros(
            self.writer_hold_max_us.load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// What every hold since start was made of, per holder (ADR-176).
    pub fn writer_hold_decomposition(&self) -> crate::hold_meter::HoldDecomposition {
        self.hold_counters.snapshot()
    }

    /// What serving peers' windows has cost this node, since start (ADR-176).
    pub fn serve_cost(&self) -> crate::hold_meter::ServeSnapshot {
        self.serve_counters.snapshot()
    }

    pub(crate) fn serve_counters(&self) -> &crate::hold_meter::ServeCounters {
        &self.serve_counters
    }

    pub(crate) fn violations(&self) -> &crate::violations_table::ViolationsState {
        &self.violations
    }

    /// How long each holder has held the writer, since start (ADR-159).
    pub fn writer_hold(&self) -> WriterHoldSnapshot {
        use std::sync::atomic::Ordering::Relaxed;
        WriterHoldSnapshot {
            buckets: std::array::from_fn(|holder| {
                std::array::from_fn(|slot| self.writer_hold_buckets[holder][slot].load(Relaxed))
            }),
            count: std::array::from_fn(|holder| self.writer_hold_count[holder].load(Relaxed)),
            sum_us: std::array::from_fn(|holder| self.writer_hold_sum_us[holder].load(Relaxed)),
        }
    }

    /// The gate, taken raw if it is free and with no hold built on it: the way a
    /// test asks what a reader would find the instant it is let go (ADR-220).
    #[cfg(test)]
    pub(crate) fn try_raw_gate_for_test(&self) -> Option<GateGuard<'_>> {
        self.writer_gate.try_lock()
    }

    /// How many times the writer gate has been taken, by any path: a test's way
    /// to ask whether every acquisition was one something measured
    /// (`every_acquisition_of_the_writer_gate_is_a_measured_hold`).
    #[cfg(test)]
    pub(crate) fn writer_gate_acquisitions(&self) -> u64 {
        self.writer_gate.acquired()
    }

    /// How many releases of the writer gate offered it to the head of its
    /// queue, by any path: a test's way to ask whether every release applied
    /// the gate's rule (`every_way_of_letting_go_of_the_writer_offers_it`).
    #[cfg(test)]
    pub(crate) fn writer_gate_offers(&self) -> u64 {
        self.writer_gate.offered()
    }

    /// The word that says which hold has the writer, and since when. Cloned
    /// into the yield evaluator's inputs, which read it without the engine
    /// (ADR-220).
    pub fn writer_hold_word(&self) -> Arc<crate::writer_hold::WriterHoldWord> {
        Arc::clone(&self.writer_hold)
    }

    /// Take the writer as `holder` and hold it until the guard is dropped
    /// (ADR-151).
    ///
    /// Every write on this engine waits behind the hold, exactly as behind
    /// a transaction; a caller with a budget gives up inside it. For a test
    /// that needs the writer busy, and for nothing on a request path — so
    /// the holder it is given is the one whose hold it is standing in for.
    /// It writes nothing, and so does not check whether the engine is closed
    /// to writes (ADR-192).
    pub fn hold_writer(&self, holder: WriterHolder) -> WriterHold<'_> {
        let waited_from = std::time::Instant::now();
        let gate = blocking(|| self.writer_gate.lock());
        let waited = waited_from.elapsed();
        self.record_writer_wait(waited);
        meter_writer_wait(waited);
        WriterHold::new(self, gate, holder)
    }

    pub(crate) fn record_writer_wait(&self, waited: std::time::Duration) {
        use std::sync::atomic::Ordering::Relaxed;
        let us = u64::try_from(waited.as_micros()).unwrap_or(u64::MAX);
        if let Some(slot) = WRITER_WAIT_BUCKETS_US.iter().position(|upper| us <= *upper) {
            self.writer_wait_buckets[slot].fetch_add(1, Relaxed);
        }
        self.writer_wait_count.fetch_add(1, Relaxed);
        self.writer_wait_sum_us.fetch_add(us, Relaxed);
    }

    pub(crate) fn record_writer_wait_timeout(&self) {
        self.writer_wait_timeouts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn enter_active_writer(&self) -> ActiveWriterGuard<'_> {
        self.active_writers.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        ActiveWriterGuard { engine: self }
    }

    pub(crate) fn combiner_enabled(&self) -> bool {
        self.combiner_enabled.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn combiner(&self) -> &crate::combiner::WriteCombiner {
        &self.combiner
    }

    pub(crate) fn is_writes_closed(&self) -> bool {
        self.writes_closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn is_halted(&self) -> bool {
        self.halted_flag.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Record a hold that has just been let go: its length and holder
    /// (ADR-159), and what it was made of (ADR-176) — `meter` is the scope
    /// that metered it, finished here, after the release, and `phases` its
    /// `work`, `counts` and `commit` spans.
    fn record_writer_hold(
        &self,
        held: std::time::Duration,
        holder: WriterHolder,
        meter: Option<crate::hold_meter::Scope>,
        phases: [std::time::Duration; crate::hold_meter::Phase::COUNT],
    ) {
        use std::sync::atomic::Ordering::Relaxed;
        if let Some(meter) = meter {
            let (metered, cpu) = meter.finish();
            let hold = crate::hold_meter::decompose(&metered, held, cpu);
            #[cfg(test)]
            crate::hold_meter::test_hooks::LAST_HOLD.with(|h| {
                h.set(Some(crate::hold_meter::test_hooks::LastHold {
                    holder,
                    meter: metered,
                    cpu_over_hold: cpu,
                    held,
                    decomposed: hold,
                }))
            });
            self.hold_counters.record(holder, &hold, phases);
        }
        let us = u64::try_from(held.as_micros()).unwrap_or(u64::MAX);
        self.writer_hold_max_us.fetch_max(us, Relaxed);
        let row = holder.slot();
        if let Some(slot) = WRITER_HOLD_BUCKETS_US.iter().position(|upper| us <= *upper) {
            self.writer_hold_buckets[row][slot].fetch_add(1, Relaxed);
        }
        self.writer_hold_count[row].fetch_add(1, Relaxed);
        self.writer_hold_sum_us[row].fetch_add(us, Relaxed);
        if held >= WRITER_HOLD_WARN {
            warn!(
                held_ms = held.as_millis() as u64,
                holder = holder.label(),
                "a transaction held the single writer for longer than {} s; every other \
                 write on this node waited behind it",
                WRITER_HOLD_WARN.as_secs()
            );
        }
    }

    /// Where the retention pass's tombstone scan resumes (ADR-151).
    pub(crate) fn gc_scan_cursor(&self) -> Option<(u64, Vec<u8>)> {
        self.gc_scan_cursor.lock().clone()
    }

    pub(crate) fn set_gc_scan_cursor(&self, cursor: Option<(u64, Vec<u8>)>) {
        *self.gc_scan_cursor.lock() = cursor;
    }

    /// Where the scan of the vector collections for empty sets resumes.
    pub(crate) fn empty_set_scan_cursor(&self) -> Option<(u64, Vec<u8>)> {
        self.empty_set_scan_cursor.lock().clone()
    }

    pub(crate) fn set_empty_set_scan_cursor(&self, cursor: Option<(u64, Vec<u8>)>) {
        *self.empty_set_scan_cursor.lock() = cursor;
    }

    /// Where the expiry scan of `(collection, index)` resumes (ADR-181).
    pub(crate) fn expiry_cursor(&self, at: (u64, u32)) -> Option<ExpiryCursor> {
        self.expiry_cursors.lock().get(&at).cloned()
    }

    pub(crate) fn set_expiry_cursor(&self, at: (u64, u32), cursor: Option<ExpiryCursor>) {
        let mut cursors = self.expiry_cursors.lock();
        match cursor {
            Some(cursor) => cursors.insert(at, cursor),
            None => cursors.remove(&at),
        };
    }

    /// Forget where the expiry scans of `collection` resume: of `index` when
    /// it is given, of every index on it when not (ADR-181).
    ///
    /// For where an index or a collection is removed or replaced. Ids are
    /// derived from names, so a cursor left behind is not only a leak: the
    /// next index or collection of the same name lands on it, and its first
    /// pass starts after a position in an index that no longer exists.
    ///
    /// Three callers, not two: the collection drop, the index drop, and
    /// building an index, because an index can also go without a drop. A
    /// peer's later definition of the name supersedes it inside the build,
    /// under the same id (ADR-132), and neither drop runs.
    pub(crate) fn forget_expiry_cursors(&self, collection: CollectionId, index: Option<u32>) {
        self.expiry_cursors
            .lock()
            .retain(|&(c, i), _| c != collection.0 || index.is_some_and(|index| index != i));
    }

    /// The first I/O error the storage returned, if it has returned one
    /// (ADR-188). From then on every read and write fails with redb's
    /// `PreviousIo` until the database is reopened, so a node that sees this
    /// can no longer serve and a restart is what recovers it.
    pub fn storage_failed(&self) -> Option<&crate::health::StorageFailure> {
        self.health.failed()
    }

    /// What to do when the storage first fails: called once, on the thread
    /// that hit the error, and at once if it already has. The first call
    /// wins; returns whether this one was installed.
    ///
    /// **It must not touch this engine.** It can run inside a write
    /// transaction that holds the writer, and redb answers nothing but
    /// `PreviousIo` from then on.
    pub fn on_storage_failure(
        &self,
        reaction: Box<dyn Fn(&crate::health::StorageFailure) + Send + Sync>,
    ) -> bool {
        self.health.on_failure(reaction)
    }

    /// Stop every request that commits in more than one transaction before
    /// its next one (ADR-192). The daemon calls this when its drain deadline
    /// passes, not at the signal: a request that can finish inside the drain
    /// is let finish. Irreversible for this engine's life.
    pub fn set_stopping(&self) {
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// The node's stop signal has arrived: a walk of the store that serves
    /// no request should end rather than hold the engine open past the
    /// stop. Called beside every announcement of the stop. Irreversible for
    /// this engine's life. Every [`crate::WalkScope::Background`] walk reads
    /// it, before each row (`walk::open_walk_table`).
    pub fn stop_walks(&self) {
        self.walks_stopping.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Lift both stops, and the stops armed to come after so many rows: for a
    /// test that stops the same engine's walks again at another row. No
    /// engine that serves is ever un-stopped.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn lift_stops_for_test(&self) {
        use std::sync::atomic::Ordering;
        self.walks_stopping.store(false, Ordering::SeqCst);
        self.stopping.store(false, Ordering::SeqCst);
        self.stop_after_rows.store(0, Ordering::SeqCst);
        self.stopping_after_rows.store(0, Ordering::SeqCst);
    }

    /// `KIMMY_TEST_STOP=panic_in_write`: open a write transaction and panic
    /// inside it. redb drops its transaction while unwinding and latches a
    /// need for repair, which a clean close then refuses to record. In the
    /// shipped binary, like the other test switches, so that a real node's
    /// stop can be tested against it.
    #[doc(hidden)]
    pub fn panic_inside_a_write(&self) -> Result<()> {
        let _txn = self.begin_write(WriterHolder::Write)?;
        panic!("a panic inside a write transaction, on purpose (KIMMY_TEST_STOP=panic_in_write)");
    }

    /// `KIMMY_TEST_STOP=slow_apply:<ms>`: each peer batch's apply waits
    /// `delay` inside its storage step, before it takes the writer, and says
    /// so. So that a test of a real node can stop it while a replication
    /// round is inside a step, which is where a 0.40.1 stop panicked. In the
    /// shipped binary, like the other test switches.
    #[doc(hidden)]
    pub fn slow_peer_applies(&self, delay: std::time::Duration) {
        let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.test_apply_delay_ms.store(ms, std::sync::atomic::Ordering::SeqCst);
    }

    /// The wait [`Self::slow_peer_applies`] set, taken in a peer batch's
    /// apply.
    pub(crate) fn test_apply_delay(&self) {
        let ms = self.test_apply_delay_ms.load(std::sync::atomic::Ordering::SeqCst);
        if ms > 0 {
            tracing::info!(
                ms,
                "a slowed apply of a peer's batch, on purpose (KIMMY_TEST_STOP=slow_apply)"
            );
            std::thread::sleep(std::time::Duration::from_millis(ms));
        }
    }

    /// Apply `entry` as held state, as a snapshot page's document is
    /// (`Position::Hold`): in the oplog with a mark on it, not in position.
    /// For another crate's test of what a pull does with held marks
    /// (ADR-172, ADR-194).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn apply_held_for_test(&self, coll: &CollectionMeta, entry: &OplogEntry) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Replication)?;
        self.apply_remote_in_txn(&txn, coll, entry, Position::Hold)?;
        txn.commit()?;
        Ok(())
    }

    /// Whether [`Self::stop_walks`] has been called.
    pub fn walks_stopping(&self) -> bool {
        self.walks_stopping.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Close the store, and prove it closed cleanly: with this engine the
    /// last owner of redb's `Database`, dropping it runs redb's close on this
    /// thread, which records the allocator state and clears the header's
    /// recovery-required flag. Then this reads the flag back from the file,
    /// and the storage's health.
    ///
    /// An `Err` means the next open repairs the store: redb latched a need
    /// for repair (a write transaction dropped mid-panic, or an abort that
    /// failed), or a backend call failed, the close's own included.
    ///
    /// Take the engine out of its last `Arc` with `Arc::into_inner` to call
    /// this: a close that another thread's drop may be running is one
    /// nothing can wait for.
    pub fn close(self) -> std::result::Result<(), NotClosed> {
        let health = std::sync::Arc::clone(&self.health);
        let path = self.path.clone();
        drop(self);
        if let Some(failure) = health.failed() {
            return Err(NotClosed::StorageFailed(failure.clone()));
        }
        match crate::format::closed_cleanly(&path) {
            Ok(true) => Ok(()),
            Ok(false) => Err(NotClosed::RecoveryRequired),
            Err(e) => Err(NotClosed::Unreadable(e.to_string())),
        }
    }

    /// Run `hook` once, on the request's own thread, the next time a request
    /// that has already committed begins another transaction (ADR-192):
    /// between two chunks of a `multi` write, or two burials of a database
    /// drop. For tests over HTTP, which cannot reach the storage crate's own
    /// race hooks.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn before_next_continuing_write(&self, hook: impl FnOnce() + Send + 'static) {
        *self.continuing_hook.lock() = Some(Box::new(hook));
    }

    /// Run `hook` once, on the resolving thread, inside the next
    /// [`Engine::watch`]'s resolve of where the stream starts: where a resume
    /// walks the arrival index. For tests of what that walk holds while it
    /// runs, which a small store cannot make slow.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn during_next_watch_resolve(&self, hook: impl FnOnce() + Send + 'static) {
        *self.watch_resolve_hook.lock() = Some(Box::new(hook));
    }

    /// Run `hook` once, on the reading thread, inside the next replay read of
    /// any change stream: [`crate::watch::ChangeStream::next`]'s batch read.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn during_next_replay_read(&self, hook: impl FnOnce() + Send + 'static) {
        *self.replay_read_hook.lock() = Some(Box::new(hook));
    }

    /// Fail the next change-stream replay batch read once with a storage error.
    /// For testing how stream consumers recover when a storage read fails mid-stream.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn fail_next_replay_read(&self) {
        self.fail_next_replay_read.store(true, std::sync::atomic::Ordering::Release);
    }

    /// Refuse every write transaction from now on, and wait up to `cap` for
    /// the one holding the writer, if any, to end. Returns whether it ended.
    ///
    /// The last thing a shutdown does to the engine before it records a clean
    /// exit (ADR-192). A request still running after the drain — its
    /// connection outlives the server that accepted it — can otherwise begin
    /// and commit a write after the exit marker says the run ended cleanly.
    /// Once this returns `true` no transaction is open and none can begin, so
    /// nothing the marker describes can change after it. `false` means one
    /// was still open at the cap: the caller must not record a clean exit.
    ///
    /// Under `coalesced` durability, commits that landed and wait on the
    /// barrier are made durable here, by a last flush run while the writer
    /// is held, and their committers are answered before this returns. A
    /// leader woken after it finds the writes closed and flushes nothing: a
    /// flush after the proof would be a commit after the marker. `false`
    /// too when that last flush fails, since what it covered is then not
    /// known to be on disk.
    pub fn close_writes(&self, cap: std::time::Duration) -> bool {
        self.stopping.store(true, std::sync::atomic::Ordering::SeqCst);
        self.writes_closed.store(true, std::sync::atomic::Ordering::SeqCst);
        self.combiner.notify_all();
        // Taking the writer proves no transaction holds it; the flag above,
        // read under the writer by every `begin_write` and by a barrier's
        // flush, keeps it that way.
        let Some(gate) = blocking(|| self.writer_gate.try_lock_for(cap)) else {
            return false;
        };
        let pending = self.coalescer.lock().as_ref().is_some_and(|c| c.flushed < c.issued);
        if !pending {
            return true;
        }
        let result = self.flush_holding(gate);
        let mut guard = self.coalescer.lock();
        let ok = result.is_ok();
        if let Some(c) = guard.as_mut() {
            let (coverage, failure) = match &result {
                Ok(coverage) => (coverage, None),
                Err((coverage, e)) => (coverage, Some(e)),
            };
            if coverage.generation == Some(c.generation) {
                match failure {
                    None => c.flushed = c.flushed.max(coverage.covered),
                    Some(e) => c.failed = Some((coverage.covered, e.to_string())),
                }
            }
        }
        drop(guard);
        self.coalesce_woken.notify_all();
        ok
    }

    /// Halt this host: it was told that `told`, a newer epoch of its own node, exists (D13
    /// containment, ADR-274). **The order is the order of [`Self::close_writes`]**: the mirror
    /// first, then the writer gate, then the halt row (naming this member's own epoch) in one
    /// durable transaction. A transaction that held the gate before the halt took it has finished;
    /// one queued behind it reads the flag under the gate and is refused; the flush leader that was
    /// asleep through the halt finds the flag in `flush_now` and commits nothing. The halt's own
    /// transaction is also a flush: it carries every earlier coalesced commit to the disk and does
    /// the barrier's bookkeeping.
    ///
    /// A halt that is already in force for `told` or a newer epoch changes nothing. If the row's
    /// commit fails the mirror stays set and the failure is returned: the host refuses writes until
    /// it restarts and is then told again.
    pub fn halt(&self, told: Epoch) -> Result<()> {
        self.halt_for(Some(told))
    }

    /// [`Self::halt`] for the mistaken-restore guard, which found this node live at another address
    /// and has no newer epoch to name (the row's told epoch is absent).
    pub fn halt_by_guard(&self) -> Result<()> {
        self.halt_for(None)
    }

    fn halt_for(&self, told: Option<Epoch>) -> Result<()> {
        let halt = {
            let mut info = self.halt_info.lock();
            let told = match (info.and_then(|h| h.told), told) {
                (Some(held), Some(told)) => Some(held.max(told)),
                (held, told) => held.or(told),
            };
            if info.is_some_and(|h| h.told == told) {
                return Ok(());
            }
            let halt = crate::containment::Halt { halted: self.epoch, told };
            *info = Some(halt);
            halt
        };
        self.halted_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        self.combiner.notify_all();
        self.halt_watch.send_replace(true);
        let waited_from = std::time::Instant::now();
        let gate = blocking(|| self.writer_gate.lock());
        meter_writer_wait(waited_from.elapsed());
        let row = halt.to_row();
        let result = self.flush_holding_with(gate, Some((tables::META_HALT, row.as_slice())));
        {
            let mut guard = self.coalescer.lock();
            if let Some(c) = guard.as_mut() {
                let (coverage, failure) = match &result {
                    Ok(coverage) => (coverage, None),
                    Err((coverage, e)) => (coverage, Some(e)),
                };
                if coverage.generation == Some(c.generation) {
                    match failure {
                        None => c.flushed = c.flushed.max(coverage.covered),
                        Some(e) => c.failed = Some((coverage.covered, e.to_string())),
                    }
                }
            }
        }
        self.coalesce_woken.notify_all();
        match result {
            Ok(_) => {
                warn!(
                    epoch = %self.epoch.to_hex(),
                    told = ?halt.told.map(|t| t.to_hex()),
                    "this host is halted"
                );
                Ok(())
            }
            Err((_, e)) => {
                tracing::error!(
                    error = %e,
                    "the halt's row could not be committed: this host refuses writes until restart"
                );
                Err(StorageError::Database(e.to_string()))
            }
        }
    }

    /// A watch on the halt: reads `false` until this host is halted and `true` from then on, so a
    /// long-lived reader (a change stream's pump) is woken when the halt lands (D13 containment,
    /// ADR-274). A reader that subscribes reads the current value, and so sees a halt that is
    /// already in force.
    pub fn halt_watch(&self) -> tokio::sync::watch::Receiver<bool> {
        self.halt_watch.subscribe()
    }

    /// The halt this host is in, if any: `None` when it was never halted, and `None` when the
    /// store's halt row names another epoch (a backup of a halted host, restored).
    ///
    /// Checks [`Self::halted_flag`] with `Acquire` first so the common unhalted
    /// HTTP hot path (`catching_up_gate`) avoids locking [`Self::halt_info`] on
    /// every request (ADR-293).
    pub fn halted(&self) -> Option<crate::containment::Halt> {
        if !self.halted_flag.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        *self.halt_info.lock()
    }

    /// The refusal of a write on a halted host: the text says why and what to do.
    fn halted_refusal(&self) -> StorageError {
        let why = self.halted().map_or_else(|| "this host is halted".to_string(), |h| h.reason());
        StorageError::Halted(why)
    }

    /// Load the halt row at the end of an open: in force only when it names this store's own epoch.
    fn load_halt_row(&self) -> Result<()> {
        let row = {
            let txn = self.db.begin_read()?;
            let meta = txn.open_table(tables::META)?;
            meta.get(tables::META_HALT)?.map(|v| v.value().to_vec())
        };
        if let Some(halt) = row.as_deref().and_then(crate::containment::Halt::from_row)
            && halt.halted == self.epoch
        {
            *self.halt_info.lock() = Some(halt);
            self.halted_flag.store(true, std::sync::atomic::Ordering::SeqCst);
            self.halt_watch.send_replace(true);
            warn!(
                epoch = %self.epoch.to_hex(),
                "this store was halted by a newer epoch of its node and starts halted"
            );
        }
        Ok(())
    }

    /// Whether a continuing request must stop: the drain deadline passed, or
    /// the storage has failed (ADR-188), in which case the next transaction
    /// could only fail and the process is about to stop.
    pub fn is_stopping(&self) -> bool {
        self.stop_reason().is_some()
    }

    /// Why a continuing request must stop, if it must; see
    /// [`Self::is_stopping`].
    pub fn stop_reason(&self) -> Option<crate::StopReason> {
        if self.storage_failed().is_some() {
            Some(crate::StopReason::StorageFailed)
        } else if self.stopping.load(std::sync::atomic::Ordering::SeqCst) {
            Some(crate::StopReason::DrainDeadline)
        } else {
            None
        }
    }

    /// `KIMMY_TEST_FAIL_STORAGE`: fail the next backend `call` (`read`,
    /// `write`, `sync_data`, `set_len` or `len`) once, with EIO. Returns
    /// whether `call` names one. For tests of a real node; the daemon arms it
    /// on the first request its front answers 200.
    pub fn arm_test_storage_failure(&self, call: &str) -> bool {
        self.health.arm(call)
    }

    /// Whether `call` names a backend call for [`Self::arm_test_storage_failure`],
    /// asked without arming it, so that a daemon can refuse a bad name at its
    /// start and arm later.
    pub fn names_a_test_storage_failure(call: &str) -> bool {
        crate::health::StorageHealth::names_a_switch(call)
    }

    pub fn node_id(&self) -> NodeId {
        self.node_id
    }

    /// The epoch this member writes under, minted at the open that found none.
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The origin this member writes under: its node and its epoch.
    pub fn origin(&self) -> Origin {
        Origin::new(self.node_id, self.epoch)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What the storage engine's page cache holds and how it is doing, from
    /// redb's own counters: the cache that `storage.cache_bytes` bounds, and
    /// the largest single user of a node's memory.
    ///
    /// `used_bytes` is the read cache **and** the write buffer together: pages
    /// read from the file and kept, and pages a transaction wrote that have
    /// not yet reached it. The counters are since the database was opened.
    ///
    /// Only with the `cache-metrics` feature: without it redb reports zeros,
    /// which would read as an empty cache, so the method does not exist.
    #[cfg(feature = "cache-metrics")]
    pub fn cache_reading(&self) -> CacheReading {
        use redb::ReadableDatabase;
        let stats = self.db.cache_stats();
        CacheReading {
            used_bytes: stats.used_bytes() as u64,
            evictions: stats.evictions(),
            read_hits: stats.read_hits(),
            read_misses: stats.read_misses(),
        }
    }

    /// Size of the database file on disk, or zero if it cannot be read.
    ///
    /// Zero rather than an error: this exists for a metrics endpoint, and a
    /// gauge that fails the whole scrape because one `stat` did is worse than a
    /// gauge that reads zero.
    pub fn storage_bytes(&self) -> u64 {
        std::fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0)
    }

    /// How many times this collection's vectors have changed, whether the
    /// change was written here or arrived by replication.
    ///
    /// Resets to zero on restart, which is correct: an in-memory index does
    /// not survive one either.
    pub fn vector_generation(&self, collection: CollectionId) -> u64 {
        self.vector_generations.lock().get(&collection).copied().unwrap_or(0)
    }

    /// How many merged writes have broken a unique constraint since start.
    pub fn unique_violations(&self) -> u64 {
        self.unique_violations.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many documents have been filed unkeyed under an index since start.
    pub fn unkeyed_writes(&self) -> u64 {
        self.unkeyed_writes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many local writes an index refused since start because it could
    /// not key the document (400).
    pub fn unkeyed_refusals(&self) -> u64 {
        self.unkeyed_refusals.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many schema changes a snapshot restore has appended to this node's
    /// oplog since start, so that it can serve them onward (ADR-180).
    pub fn ddl_relogged(&self) -> u64 {
        self.ddl_relogged.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wait until a commit marks a document's vector cleanup due.
    pub fn wait_vector_cleanup_due(&self) -> tokio::sync::futures::Notified<'_> {
        self.vector_cleanup_wake.notified()
    }

    /// The join retention `R` a `field` collection created on this member takes (its tombstone retention),
    /// in milliseconds.
    pub fn default_join_retention_ms(&self) -> u64 {
        self.default_join_retention_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set the join retention a `field` collection created on this member takes, from its tombstone
    /// retention. Read at creation only: a collection carries its own `R` from then on.
    pub fn set_default_join_retention(&self, retention: std::time::Duration) {
        let ms = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX).max(1);
        self.default_join_retention_ms.store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// Loss records not kept since start, by reason, in the order of [`crate::LossRefusal::ALL`]: refused on arrival (`cap`,
    /// `floor`, `horizon`, `oversize`, `invalid`) and `evicted`, held ones a newer record displaced.
    pub fn loss_records_refused(&self) -> Vec<(&'static str, u64)> {
        crate::LossRefusal::ALL
            .iter()
            .map(|r| {
                (r.label(), self.loss_refused[r.index()].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    /// `conflictResolved` events this member has made since start, by kind, in the order of [`kimmy_core::merge_state::LossKind::ALL`]
    /// (`retiredWriter` is reserved and stays 0). One for each loss entry of its own that a committed transaction stored.
    pub fn conflicts_resolved(&self) -> Vec<(&'static str, u64)> {
        kimmy_core::merge_state::LossKind::ALL
            .iter()
            .map(|k| {
                (
                    k.as_str(),
                    self.conflicts_resolved[k.index()].load(std::sync::atomic::Ordering::Relaxed),
                )
            })
            .collect()
    }

    /// Index backfills this engine has run (see the field). Test builds and `test-hooks` only.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn index_builds_for_tests(&self) -> u64 {
        self.index_builds.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Swaps this member applied live since start (`kimmy_out_swaps_total`): one for each binding that took effect on this member
    /// and was the visible event when the pass ended. A snapshot join counts none, a binding that is stored and not visible counts
    /// none, and the count is this member's own: two members can differ.
    pub fn out_swaps(&self) -> u64 {
        self.out_swaps.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Replicated vector configurations this member discarded because a replacing `$out` has swapped the name
    /// (`kimmy_out_vector_config_discarded_total`): one for each delivery, a configuration and a removal alike. This member's own count.
    pub fn out_vector_config_discarded(&self) -> u64 {
        self.out_vector_config_discarded.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Replicated non-insert mutations (`Update` or `Replace`) applied to an `append_only` collection since start
    /// (`kimmy_append_only_replicated_mutation_total`). This member's own count.
    pub fn append_only_replicated_mutations(&self) -> u64 {
        self.append_only_replicated_mutations.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// State checks this member did not run because an apply that can change the applied register state was in flight while it
    /// hashed (`kimmy_register_state_skipped_busy_total`): one per ask or answer. This member's own count.
    pub fn state_skipped_busy(&self) -> u64 {
        self.state_skipped_busy.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn record_state_skipped_busy(&self) {
        self.state_skipped_busy.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// The fence the observe-only state check reads ([`crate::register_detector::ApplyFence`]).
    pub(crate) fn register_apply_fence(&self) -> &crate::register_detector::ApplyFence {
        &self.register_apply_fence
    }

    /// One replicated vector configuration discarded for a swapped name, counted where the arm consumes it: per delivery.
    pub(crate) fn record_vector_config_discarded(&self) {
        self.out_vector_config_discarded.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// One burial of a swap's physical, made by a commit that has landed: the only way a burial reaches `kimmy_out_buried_total` outside
    /// the transaction's own list, for a burial that is made in a transaction of its own.
    pub(crate) fn count_out_burial(&self, cause: BuryCause) {
        self.out_buried[cause as usize].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Burials of a swap's physicals since start, by cause, in the order of [`OUT_BURIAL_CAUSES`].
    pub fn out_buried(&self) -> Vec<(&'static str, u64)> {
        OUT_BURIAL_CAUSES
            .iter()
            .enumerate()
            .map(|(slot, cause)| {
                (*cause, self.out_buried[slot].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    /// Record swap register rows compacted in a committed retention pass (`events`, `stages`, `names`).
    pub(crate) fn record_register_compacted(&self, events: usize, stages: usize, names: usize) {
        use std::sync::atomic::Ordering::Relaxed;
        self.register_compacted[0].fetch_add(events as u64, Relaxed);
        self.register_compacted[1].fetch_add(stages as u64, Relaxed);
        self.register_compacted[2].fetch_add(names as u64, Relaxed);
    }

    /// Swap register rows compacted since start, by table, in the order of [`REGISTER_COMPACTED_TABLES`].
    pub fn register_compacted(&self) -> Vec<(&'static str, u64)> {
        REGISTER_COMPACTED_TABLES
            .iter()
            .enumerate()
            .map(|(slot, table)| {
                (*table, self.register_compacted[slot].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    /// Loss records of a swap minted on this member since start, by kind, in the order of [`OUT_LOSS_KINDS`].
    pub fn out_loss_records(&self) -> Vec<(&'static str, u64)> {
        OUT_LOSS_KINDS
            .iter()
            .enumerate()
            .map(|(slot, kind)| {
                (*kind, self.out_loss_records[slot].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    /// Loss records of a swap's `field` cells this member did not keep since start, by reason, in the order of
    /// [`OUT_LOSS_DROP_REASONS`].
    pub fn out_loss_dropped(&self) -> Vec<(&'static str, u64)> {
        OUT_LOSS_DROP_REASONS
            .iter()
            .enumerate()
            .map(|(slot, reason)| {
                (*reason, self.out_loss_dropped[slot].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    /// Replacing `$out` swaps refused because the target changed while the job ran, since start,
    /// in the order of [`crate::OUT_TARGET_CHANGE_KINDS`].
    pub fn out_target_changed(&self) -> Vec<(&'static str, u64)> {
        crate::OUT_TARGET_CHANGE_KINDS
            .iter()
            .enumerate()
            .map(|(slot, what)| {
                (*what, self.out_target_changed[slot].load(std::sync::atomic::Ordering::Relaxed))
            })
            .collect()
    }

    pub(crate) fn count_loss_refusals(&self, refused: &crate::loss_pending::Refusals) {
        for r in crate::LossRefusal::ALL {
            let n = refused.get(r);
            if n > 0 {
                self.loss_refused[r.index()].fetch_add(n, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }

    /// The loss limits a `field` collection created on this member takes.
    pub fn default_loss_limits(&self) -> kimmy_core::LossLimits {
        use std::sync::atomic::Ordering::Relaxed;
        kimmy_core::LossLimits {
            cap: self.default_loss_cap.load(Relaxed) as u16,
            cut_bytes: self.default_loss_cut.load(Relaxed),
        }
    }

    /// Set the loss limits a `field` collection created on this member takes (`4..=64` records, `64..=4096` bytes).
    /// Read at creation only: a collection carries its own from then on. A value outside the bounds is refused and
    /// nothing changes.
    pub fn set_default_loss_limits(&self, limits: kimmy_core::LossLimits) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        if !limits.is_valid() {
            return Err(StorageError::Core(CoreError::Unsupported(format!(
                "loss limits outside their bounds: {} records (4..=64) and a cut of {} bytes (64..=4096)",
                limits.cap, limits.cut_bytes
            ))));
        }
        self.default_loss_cap.store(limits.cap.into(), Relaxed);
        self.default_loss_cut.store(limits.cut_bytes, Relaxed);
        Ok(())
    }

    /// The bound U1 holds a replicated `field` entry or state to (`storage.max_clock_skew_secs`).
    pub fn clock_bound(&self) -> crate::clock_bound::ClockBound {
        crate::clock_bound::ClockBound {
            skew_ms: self.max_clock_skew_ms.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    /// Leave the rows of a physical the register buried alone for `deferral` after the burial (`server.request_timeout_secs`): a
    /// request that resolved the name before the burial finishes reading what it resolved (ADR-272, decision 5). Set from
    /// configuration at startup; zero (the engine's default) does not defer. The instant is this member's own wall clock plus
    /// the deferral, recorded locally, and is never a protocol constant: no other member reads it.
    pub fn set_purge_deferral(&self, deferral: std::time::Duration) {
        let ms = u64::try_from(deferral.as_millis()).unwrap_or(u64::MAX);
        self.purge_deferral_ms.store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// The deferral [`Self::set_purge_deferral`] set, in milliseconds.
    pub(crate) fn purge_deferral_ms(&self) -> u64 {
        self.purge_deferral_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set the bound U1 holds a replicated `field` entry or state to. Set from configuration at
    /// startup; the configuration refuses zero, so a zero here is clamped to one millisecond
    /// rather than refusing every entry from a peer whose clock is a tick ahead.
    pub fn set_max_clock_skew(&self, skew: std::time::Duration) {
        let ms = u64::try_from(skew.as_millis()).unwrap_or(u64::MAX).max(1);
        self.max_clock_skew_ms.store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// This member's physical clock as U1 reads it: [`physical_now_ms`], and in a test build or
    /// under `test-hooks` plus this engine's own offset ([`Self::set_clock_offset_for_tests`]).
    pub fn clock_bound_now_ms(&self) -> u64 {
        if let Some(frozen) = self.clock_frozen() {
            return frozen;
        }
        physical_now_ms().saturating_add_signed(self.clock_offset())
    }

    /// The physical clock U1 reads when a test holds it still ([`Self::freeze_clock_bound_for_tests`]).
    #[cfg(any(test, feature = "test-hooks"))]
    fn clock_frozen(&self) -> Option<u64> {
        match self.clock_frozen_ms.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            ms => Some(ms),
        }
    }

    #[cfg(not(any(test, feature = "test-hooks")))]
    fn clock_frozen(&self) -> Option<u64> {
        None
    }

    /// Hold the physical clock U1 judges a stamp against at `ms`, or let it run again with `None`: a stamp exactly
    /// the bound ahead of a clock that moves while the test runs is a coin toss, and the boundary is what a test of
    /// the bound is about. Only the bound's clock is held; the logical clock still mints from the real one.
    /// Test builds and `test-hooks` only.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn freeze_clock_bound_for_tests(&self, ms: Option<u64>) {
        // The name is in the message so that a binary that carries the hook says so in its strings: CI checks that the
        // shipped server does not (as it does for the lab hook's switch).
        tracing::debug!(
            hook = "freeze_clock_bound_for_tests",
            ?ms,
            "the clock bound is held still"
        );
        self.clock_frozen_ms.store(ms.unwrap_or(0), std::sync::atomic::Ordering::Relaxed);
    }

    /// Answer, once, as though the next collection a snapshot page restores went while its definitions were being
    /// restored: the page then stops (`SnapshotApplied::overtaken`). The product's own way there is a drop that commits
    /// inside the page, which another crate's test has no way to time. Test builds and `test-hooks` only.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn overtake_the_next_page_restore_for_tests(&self) {
        // The name is in the message so that a binary that carries the hook says so in its strings: CI checks that the
        // shipped server does not.
        tracing::debug!(
            hook = "overtake_the_next_page_restore_for_tests",
            "the next collection a snapshot page restores is answered as gone"
        );
        self.overtake_next_page_restore.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// This engine's offset of the U1 clock: the test offset in a test build or under
    /// `test-hooks`, and nothing otherwise.
    #[cfg(any(test, feature = "test-hooks"))]
    fn clock_offset(&self) -> i64 {
        self.clock_offset_ms.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(not(any(test, feature = "test-hooks")))]
    fn clock_offset(&self) -> i64 {
        0
    }

    /// Move this engine's physical clock, as U1 reads it, by `ms` (negative: back, so stamps made
    /// from the real clock are ahead of it). Per engine, so no other engine and no other test in
    /// the binary is affected. Test builds and `test-hooks` only: it is not a configuration knob.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_clock_offset_for_tests(&self, ms: i64) {
        self.clock_offset_ms.store(ms, std::sync::atomic::Ordering::Relaxed);
    }

    /// Make document `id`'s stored record unreadable, as a damaged store holds one (WH-17; the write of FS-10): a live
    /// record under the document's own stamp whose header decodes and whose body is not a BSON document. Answers the
    /// record it replaced, for [`Self::put_record_back_for_tests`]; `None`, writing nothing, where no live document
    /// stands. Test builds and `test-hooks` only: no product path reaches it.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn make_record_unreadable_for_tests(
        &self,
        coll: &CollectionMeta,
        id: &kimmy_core::DocId,
    ) -> Result<Option<Vec<u8>>> {
        let Some(stamp) = self.document_stamp(coll, id)? else {
            return Ok(None);
        };
        let record = crate::codec::encode_doc_record(&kimmy_core::DocRecord::live(
            stamp,
            b"not a bson document".to_vec(),
        ));
        self.put_raw_record_for_tests(coll, id, &record)
    }

    /// Put back the record [`Self::make_record_unreadable_for_tests`] replaced. Test builds and `test-hooks` only.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn put_record_back_for_tests(
        &self,
        coll: &CollectionMeta,
        id: &kimmy_core::DocId,
        raw: &[u8],
    ) -> Result<()> {
        self.put_raw_record_for_tests(coll, id, raw).map(|_| ())
    }

    /// Write `raw` as document `id`'s stored record, as it stands, in one write; answers the record it replaced.
    #[cfg(any(test, feature = "test-hooks"))]
    fn put_raw_record_for_tests(
        &self,
        coll: &CollectionMeta,
        id: &kimmy_core::DocId,
        raw: &[u8],
    ) -> Result<Option<Vec<u8>>> {
        let key = crate::docs::doc_key(id)?;
        let txn = self.begin_write(crate::WriterHolder::Replication)?;
        let replaced = {
            let mut docs = txn.open_table(crate::tables::DOCS)?;
            let replaced = docs.get((coll.id.0, key.as_slice()))?.map(|old| old.value().to_vec());
            crate::live_count::put_record(&txn, &mut docs, coll.id.0, &key, raw)?;
            replaced
        };
        txn.commit()?;
        Ok(replaced)
    }

    /// Count `n` refusals U1 made of entries or states from `origin`.
    pub fn count_clock_refused(&self, origin: &kimmy_core::Origin, n: u64) {
        self.clock_refusals.lock().add(origin, n);
    }

    /// What U1 has refused since start, by the origin's node id in hex, at most 64 named and the
    /// rest summed under `other`: `kimmy_sync_clock_refused_total{origin}`.
    pub fn clock_refusals(&self) -> Vec<(String, u64)> {
        self.clock_refusals.lock().snapshot()
    }

    /// Count one binding that stopped a window because its stage's creation is not held here (ADR-272), under the origin that
    /// sent it.
    pub fn count_register_waiting(&self, origin: &kimmy_core::Origin) {
        self.register_waiting.lock().add(origin, 1);
    }

    /// How many bindings stopped a window waiting for their stage's creation, by origin
    /// (`kimmy_register_waiting_for_stage`).
    pub fn register_waiting_for_stage(&self) -> Vec<(String, u64)> {
        self.register_waiting.lock().snapshot()
    }

    /// A peer's vector as this member may believe it: [`crate::ClockBound::clamp_vector`] at this
    /// member's physical clock. A component past the bound is lowered to it and an origin minted
    /// past it is left out; either is counted under the origin that sent it
    /// (`kimmy_sync_clock_refused_total`) and said once, and what the peer claimed beyond the
    /// bound is believed once the clock has caught up and the peer is asked again, as an entry
    /// refused until due is.
    pub fn clamp_peer_vector(
        &self,
        vector: &kimmy_core::VersionVector,
    ) -> kimmy_core::VersionVector {
        let clamped = self.clock_bound().clamp_vector(self.clock_bound_now_ms(), vector);
        self.say_clamped(&clamped);
        clamped.vector
    }

    /// [`Self::clamp_peer_vector`] for the two vectors one frame carries (a peer's servable and
    /// witnessed ones): counted and said once for the frame, under the first origin either names.
    pub fn clamp_peer_vectors(
        &self,
        first: &kimmy_core::VersionVector,
        second: &kimmy_core::VersionVector,
    ) -> (kimmy_core::VersionVector, kimmy_core::VersionVector) {
        let (bound, now) = (self.clock_bound(), self.clock_bound_now_ms());
        let (mut first, second) = (bound.clamp_vector(now, first), bound.clamp_vector(now, second));
        let stop = first.stop.take().or_else(|| second.stop.clone());
        let changed = first.changed + second.changed;
        self.say_clamped(&crate::clock_bound::Clamped {
            vector: kimmy_core::VersionVector::new(),
            stop,
            changed,
        });
        (first.vector, second.vector)
    }

    /// A replay position a peer asks after, as this member may believe it: `None` when it is past the
    /// clock bound (or its epoch was minted past it), counted and said as a vector's claim is. The
    /// peer asks again, and the replay is served once the position is due.
    pub fn believed_replay_from(&self, asked: Option<Stamp>) -> Option<Stamp> {
        let asked = asked?;
        // The position's epoch is a sentinel (the largest, "every epoch of the node": `replay_after`), not a
        // minted one, so only its time is held to the bound.
        let time = Stamp::new(asked.hlc, asked.node, kimmy_core::Epoch::ZERO);
        let Some(stop) = self.clock_bound().check_stamp(self.clock_bound_now_ms(), &time) else {
            return Some(asked);
        };
        self.say_clamped(&crate::clock_bound::Clamped {
            vector: kimmy_core::VersionVector::new(),
            stop: Some(stop),
            changed: 1,
        });
        None
    }

    fn say_clamped(&self, clamped: &crate::clock_bound::Clamped) {
        let Some(stop) = &clamped.stop else { return };
        self.count_clock_refused(&stop.origin, 1);
        warn!(
            origin = %stop.origin.node,
            reason = %stop.reason,
            stamp = ?stop.stamp,
            due_in_ms = stop.due_in_ms,
            components = clamped.changed,
            "a peer's clock claim is more than max_clock_skew_secs ahead of this member's; it was \
             believed only up to the bound (an origin minted past it was left out, a replay position \
             past it was not served), and the rest is believed once it is due"
        );
    }

    /// How many windows this node has refused a peer since start because they
    /// would have crossed history it holds only as the state a snapshot gave it
    /// (ADR-224). A refusal for retention is not counted here.
    pub fn state_held_refusals(&self) -> u64 {
        self.state_held_refusals.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many vector chunks this node has refused since start because they
    /// were made from a document of a life their collection's drop ended,
    /// or from cells a floor has taken (ADR-231): from a local write, an
    /// entry or a snapshot page. A refusal is no error to its writer.
    pub fn vector_source_refusals(&self) -> u64 {
        self.vector_source_refusals.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many documents this node has removed a client's vectors from since
    /// start because they were made from what a drop removed (ADR-231). Each
    /// has no vector until its client writes one again.
    pub fn client_vectors_removed(&self) -> u64 {
        self.client_vectors_removed.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn count_client_vectors_removed(&self) {
        self.client_vectors_removed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn count_vector_source_refusals(&self, chunks: usize) {
        self.vector_source_refusals.fetch_add(chunks as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Where this store lives, for a test that closes the engine and opens it
    /// again.
    #[cfg(test)]
    pub(crate) fn db_path_for_test(&self) -> std::path::PathBuf {
        self.path.clone()
    }

    /// Count one refusal [`Self::state_held_refusals`] counts: the listener's, when
    /// it answers a pull `BeyondHorizon` for a hole.
    pub fn note_state_held_refusal(&self) {
        self.state_held_refusals.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Pages of the file in use, those a later flush is to free among them.
    #[cfg(test)]
    pub(crate) fn allocated_pages_for_test(&self) -> u64 {
        let _gate = self.writer_gate.lock();
        let txn = self.db.begin_write().unwrap();
        let pages = txn.stats().unwrap().allocated_pages();
        txn.abort().unwrap();
        pages
    }

    /// How many durable write transactions have committed since start.
    ///
    /// One per unit of work is the expectation. Anything that turns one
    /// client-visible write into two commits doubles what that write costs,
    /// and this is where that shows up.
    pub fn commits(&self) -> u64 {
        self.commits.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many documents a `multi: true` filtered write commits per
    /// transaction (ADR-086).
    pub fn multi_chunk_docs(&self) -> usize {
        self.multi_chunk_docs.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Set the chunk size. Clamped to `1..=MAX_CANDIDATES`: zero would never
    /// advance, and more than the cap would hold the writer for longer than
    /// `find_and_modify` is allowed to.
    pub fn set_multi_chunk_docs(&self, docs: usize) {
        let docs = docs.clamp(1, crate::modify::MAX_CANDIDATES);
        self.multi_chunk_docs.store(docs, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn count_unique_violation(&self) {
        self.unique_violations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn count_unkeyed_refusal(&self) {
        self.unkeyed_refusals.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn count_unkeyed(&self, n: u64) {
        self.unkeyed_writes.fetch_add(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// What has to follow the commit of an entry a snapshot restore appended
    /// (ADR-180): counted, the origin's clock folded into this node's, and
    /// published, as `sync::apply_ddl` does for one that arrived in a window.
    pub(crate) fn relogged(&self, entry: OplogEntry) {
        self.ddl_relogged.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.witness(&entry.stamp);
        self.publish(vec![entry]);
    }

    /// Record that a collection's vectors have changed.
    ///
    /// Called after the change is committed, never before, by every path that
    /// writes a shadow collection: `put_vectors` and `delete_vectors` for a
    /// local write, and `report_remote_write` for one that arrived by
    /// replication. Bumping before the commit would let a build read the new
    /// generation against the old data and be served as fresh for it.
    pub(crate) fn bump_vector_generation(&self, collection: CollectionId) {
        *self.vector_generations.lock().entry(collection).or_insert(0) += 1;
    }

    /// Current `DOCS` write generation for `collection`, bumped on every committed transaction
    /// that wrote or removed a `DOCS` row for that collection.
    pub(crate) fn docs_generation(&self, collection: CollectionId) -> u64 {
        self.docs_generations.lock().get(&collection).copied().unwrap_or(0)
    }

    /// Subscribe to the live change feed.
    ///
    /// This is only half of a change stream: on its own it starts at "now" and
    /// misses anything already written. [`crate::watch`] combines it with an
    /// oplog replay to deliver a gap-free sequence.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<OplogEntry>> {
        self.events.subscribe()
    }

    /// Notices of collections buried without an entry of their own (ADR-229):
    /// a sweep under a database's tombstone, a snapshot page's drop, a
    /// replicated drop. One notice per burial, or per sweep, naming every
    /// collection it buried.
    ///
    /// Subscribe **before** checking that a collection exists, as for
    /// [`Self::subscribe`]: a notice sent between the check and the
    /// subscription is lost, and the stream or cache waiting on it is left
    /// holding a collection that is gone.
    pub fn subscribe_buried(&self) -> broadcast::Receiver<Arc<crate::database_tombstone::Buried>> {
        self.buried.subscribe()
    }

    /// This member's identity: its node id and its epoch, each the stored row or else a new one,
    /// and whether the epoch is the one the store was founded with.
    ///
    /// The open that generates the node id and mints the epoch founds the store (ADR-274): no
    /// other host has run this node, and the founding row names that epoch. A restore does not
    /// carry the row and a rewind clears the epoch it names, so neither is a founding. **One
    /// transaction**: with the node id committed alone, an open stopped before the epoch would
    /// leave a store whose next open mints for a node id it did not generate, and so is taken for
    /// a restore.
    fn load_identity(
        db: &Database,
        clock: &mut HlcClock,
        floor: Option<Epoch>,
    ) -> Result<Identity> {
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        let identity = {
            let mut meta = txn.open_table(tables::META)?;
            let (node_id, generated) = Self::node_id_in(&mut meta)?;
            #[cfg(test)]
            if crate::hold_meter::test_hooks::STOP_OPEN_AFTER.with(|s| s.get()) == Some("node_id") {
                return Err(StorageError::Database("stopped after the node id".into()));
            }
            let (epoch, minted) = Self::epoch_in(&mut meta, clock, floor)?;
            if generated && minted {
                meta.insert(tables::META_FOUNDING_EPOCH, epoch.0.as_slice())?;
            }
            // A rewind left its row empty, because only this open knows the origin the store goes on
            // under. It is written where the row is there and empty, whether or not this open minted
            // the epoch, and never again: a later epoch is not a rewind.
            if meta.get(tables::META_REWIND_ORIGIN)?.is_some_and(|row| row.value().is_empty()) {
                let origin = Origin::new(node_id, epoch);
                meta.insert(tables::META_REWIND_ORIGIN, origin.to_bytes().as_slice())?;
            }
            let founding_epoch = meta
                .get(tables::META_FOUNDING_EPOCH)?
                .is_some_and(|row| row.value() == epoch.0.as_slice());
            Identity { node_id, epoch, minted, founding_epoch }
        };
        txn.commit()?;
        Ok(identity)
    }

    /// The node id: the row if the store has one, else a fresh one, written to it. The flag says
    /// it was generated.
    fn node_id_in(
        meta: &mut crate::capture::Table<'_, &'static str, &'static [u8]>,
    ) -> Result<(NodeId, bool)> {
        // Read guards borrow the table, so copy out what we need before
        // any insert.
        let stored = meta.get(tables::META_NODE_ID)?.map(|v| <[u8; 16]>::try_from(v.value()));

        match stored {
            Some(bytes) => {
                let bytes =
                    bytes.map_err(|_| StorageError::Corrupt("node id is not 16 bytes".into()))?;
                Ok((NodeId::from_bytes(bytes), false))
            }
            None => {
                let id = NodeId::generate();
                meta.insert(tables::META_NODE_ID, id.to_bytes().as_slice())?;
                info!(node = %id, "generated a new node identity");
                Ok((id, true))
            }
        }
    }

    /// This member's epoch: the row if the store has one, else a fresh one, written to it. The
    /// flag says it was minted.
    ///
    /// The start HLC is a tick of `clock`, which resumed from the store's stamps, so it is at or
    /// above every stamp the store holds; the other 64 bits come from the operating system. The
    /// mint reads no value from the store: a row is read back only as this member's own earlier
    /// mint, and a restore does not carry it (`backup.rs`).
    fn epoch_in(
        meta: &mut crate::capture::Table<'_, &'static str, &'static [u8]>,
        clock: &mut HlcClock,
        floor: Option<Epoch>,
    ) -> Result<(Epoch, bool)> {
        let found = meta.get(tables::META_EPOCH)?.map(|v| <[u8; Epoch::LEN]>::try_from(v.value()));
        let (epoch, minted) = match found {
            Some(bytes) => (
                Epoch(bytes.map_err(|_| StorageError::Corrupt("epoch is not 18 bytes".into()))?),
                false,
            ),
            None => {
                // A floor (the newer epoch a halted host was told of, ADR-274) is witnessed before
                // the tick, so the start is strictly above it whatever the clock says; at an equal
                // start the order would be the random bytes', and a re-restore would lose half the
                // time (finding 11).
                if let Some(floor) = floor {
                    clock.witness(floor.start_hlc());
                }
                let start = clock.tick(physical_now_ms());
                let epoch = Epoch::generate(start);
                meta.insert(tables::META_EPOCH, epoch.0.as_slice())?;
                info!(epoch = %epoch.to_hex(), %start, "minted a new epoch");
                if let Some(gap) = epoch_start_gap_ms(start, physical_now_ms()) {
                    warn!(
                        epoch = %epoch.to_hex(),
                        %start,
                        ahead_ms = gap,
                        "the new epoch starts {gap} ms ahead of this member's clock, more than the default \
                         storage.max_clock_skew_secs: the store holds a stamp that far ahead (an entry of a \
                         document collection, which the bound does not hold, or a clock that ran ahead), and \
                         the epoch is minted above every stamp the store holds so that it orders above every \
                         epoch this node has had. A peer holds an origin whose epoch starts past its bound \
                         until it is due, so this member's writes of a field collection wait there until then"
                    );
                }
                (epoch, true)
            }
        };
        Ok((epoch, minted))
    }

    /// Rebuild the arrival index if it does not cover the oplog exactly.
    ///
    /// Cheap to check — three counts — and only pays the rebuild when something
    /// is actually wrong: a database written before the index existed, or one
    /// an older build appended to after this one had created it. Comparing
    /// counts rather than contents is enough because the index is only ever
    /// written alongside an oplog append and collected alongside an oplog
    /// removal, so a length mismatch is the only way it can diverge.
    ///
    /// History from before the index existed is ordered by stamp, which is
    /// correct: everything written before it was locally originated, and for
    /// local writes arrival order *is* stamp order. Positions already issued
    /// are never renumbered.
    fn rebuild_arrival_index_if_stale(db: &Database) -> Result<()> {
        {
            let txn = db.begin_read()?;
            let oplog = txn.open_table(tables::OPLOG)?;
            let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            // `len()` is the count redb keeps in each table's root header,
            // read without visiting a page of the table. This used to be
            // `iter().count()` on both, which walked the whole oplog and the
            // whole index through the page cache on every open — at a 4 GiB
            // file, the oplog twice over before the node served anything
            // (ADR-153's investigation; the third walk, the version vector's,
            // is recorded there as the one that remains, and since ADR-173's
            // addendum of 2026-09-26 it runs once per verification).
            //
            // Both halves of the index: a change stream's resume reads the
            // stamp half on its own (`Engine::first_arrival_beyond`), so a
            // stamp half that lost rows would move where a stream starts.
            let entries = oplog.len()?;
            let positions_whole = entries == arrival.len()?;
            if positions_whole && entries == by_stamp.len()? {
                return Ok(());
            }
            // Only the stamp half is short: it is rebuilt from the positions,
            // which stay as they are. Renumbering from the oplog would move
            // every position this member's tokens name (ADR-173), for a
            // repair that needs none of them to move.
            if positions_whole {
                drop((oplog, arrival, by_stamp, txn));
                return Self::rebuild_stamp_half_from_positions(db);
            }
        }

        Self::repair_arrival_index_from_oplog(db)
    }

    /// Repair the arrival index against the oplog **without renumbering**.
    ///
    /// Every position whose stamp is still in the oplog is kept where it is:
    /// a position is what a change stream's token names (`resume_point`
    /// resumes at the position of the stamp it holds, plus one), and an entry
    /// relayed from a peer arrives after higher-stamped local ones, so a
    /// renumbering in stamp order would move it below a token that had already
    /// passed it and the stream would skip it. A position whose stamp is gone
    /// from the oplog, or a second position naming a stamp, is dropped.
    ///
    /// **A stamp with no position row takes the position the stamp half still
    /// names for it**, when that position is free: either half alone can be
    /// the one that lost the row, and the other still knows where the entry
    /// arrived. Only a stamp neither half knows takes the next position, past
    /// the highest ever issued (a dropped position is never reused), in stamp
    /// order: on a store that predates the index that is every entry, from 0,
    /// which is correct because everything written before the index existed
    /// was local, where arrival order is stamp order. The stamp half is then
    /// rebuilt from the positions. One transaction: a failure leaves the index
    /// as it was.
    ///
    /// Memory: the surviving stamps, 26 bytes a row, held sorted for the merge
    /// with the oplog. A repair path, run when damage is found, never in
    /// normal operation.
    fn repair_arrival_index_from_oplog(db: &Database) -> Result<()> {
        let stamp_key = |bytes: &[u8]| -> Result<[u8; codec::STAMP_LEN]> {
            <[u8; codec::STAMP_LEN]>::try_from(bytes)
                .map_err(|_| StorageError::Corrupt("an arrival index key is not a stamp".into()))
        };
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        let (kept, dropped, recovered, appended) = {
            let oplog = txn.open_table(tables::OPLOG)?;
            let mut arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;

            // Past the highest position either half has ever named, and past
            // every position ever removed (fault 18): the rows alone cannot
            // say what a removal of the last ones gave out.
            let mut next = crate::arrival_high_water::next_position(
                arrival.last()?.map(|(seq, _)| seq.value()),
                &txn.open_table(tables::META)?,
            )?;
            for row in by_stamp.iter()? {
                let (key, seq) = row?;
                // A stray key for an entry the oplog no longer holds names no
                // position anything can resume at.
                if oplog.get(key.value())?.is_some() {
                    next = next.max(seq.value() + 1);
                }
            }
            let mut surviving: Vec<([u8; codec::STAMP_LEN], u64)> = Vec::new();
            let mut strays: Vec<u64> = Vec::new();
            for row in arrival.iter()? {
                let (seq, stamp) = row?;
                if oplog.get(stamp.value())?.is_some() {
                    surviving.push((stamp_key(stamp.value())?, seq.value()));
                } else {
                    strays.push(seq.value());
                }
            }
            // Positions ascend, so the sort is stable on them: of two positions
            // naming one stamp, the first is kept.
            surviving.sort_by_key(|row| row.0);
            let mut kept = 0u64;
            let mut stamps: Vec<[u8; codec::STAMP_LEN]> = Vec::with_capacity(surviving.len());
            for (stamp, seq) in surviving {
                if stamps.last() == Some(&stamp) {
                    strays.push(seq);
                } else {
                    stamps.push(stamp);
                    kept += 1;
                }
            }
            let dropped = strays.len() as u64;
            // A stray was given out like any position: it is not given again.
            if let Some(&highest) = strays.iter().max() {
                crate::arrival_high_water::raise(&txn, highest)?;
            }
            // Removed first, so a position a stray held is free for the stamp
            // half to hand back.
            for seq in strays {
                arrival.remove(seq)?;
            }

            let (mut recovered, mut appended) = (0u64, 0u64);
            for row in oplog.iter()? {
                let (key, _) = row?;
                if stamps.binary_search_by(|have| have.as_slice().cmp(key.value())).is_ok() {
                    continue;
                }
                let named = by_stamp.get(key.value())?.map(|seq| seq.value());
                match named {
                    Some(seq) if seq < next && arrival.get(seq)?.is_none() => {
                        arrival.insert(seq, key.value())?;
                        recovered += 1;
                    }
                    _ => {
                        arrival.insert(next, key.value())?;
                        next += 1;
                        appended += 1;
                    }
                }
            }

            Self::clear_stamp_half(&mut by_stamp)?;
            for row in arrival.iter()? {
                let (seq, key) = row?;
                by_stamp.insert(key.value(), seq.value())?;
            }
            (kept, dropped, recovered, appended)
        };
        txn.commit()?;

        info!(
            kept,
            dropped,
            recovered,
            appended,
            "repaired the oplog arrival index, keeping every position"
        );
        Ok(())
    }

    /// Empty the arrival index's stamp half, a batch at a time.
    fn clear_stamp_half(
        by_stamp: &mut crate::capture::Table<'_, &'static [u8], u64>,
    ) -> Result<()> {
        loop {
            let batch: Vec<Vec<u8>> = by_stamp
                .iter()?
                .take(crate::index::CLEAR_BATCH)
                .map(|row| Ok(row?.0.value().to_vec()))
                .collect::<Result<_>>()?;
            if batch.is_empty() {
                return Ok(());
            }
            let mut gone = 0;
            for key in &batch {
                #[cfg(test)]
                if crate::index::clear_hooks::keeps("the arrival index by stamp") {
                    continue;
                }
                gone += usize::from(by_stamp.remove(key.as_slice())?.is_some());
            }
            crate::index::ensure_removed(batch.len(), gone, "the arrival index by stamp")?;
        }
    }

    /// Rebuild the stamp half of the arrival index from its positions, which
    /// are kept: every position this member has issued a token for still names
    /// the entry it named.
    fn rebuild_stamp_half_from_positions(db: &Database) -> Result<()> {
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        let rebuilt = {
            let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
            let mut by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            Self::clear_stamp_half(&mut by_stamp)?;
            let mut rebuilt = 0u64;
            for row in arrival.iter()? {
                let (seq, key) = row?;
                by_stamp.insert(key.value(), seq.value())?;
                rebuilt += 1;
            }
            rebuilt
        };
        txn.commit()?;
        info!(entries = rebuilt, "rebuilt the oplog arrival index's stamp half from its positions");
        Ok(())
    }

    /// Raise the version vector to cover every oplog entry this node appended
    /// in position — everything in the oplog except the entries it holds as
    /// state (ADR-160).
    ///
    /// **Only ever raises.** The vector was derived state when the oplog was
    /// the sole way to gain coverage; a snapshot transfer grants coverage of
    /// entries this node will never hold, so the oplog is now a *lower bound*
    /// on what has been seen rather than the whole truth. Recomputing from it
    /// would silently undo a completed snapshot and send the node back to
    /// asking for history it has already been given another way.
    ///
    /// What it still does is repair a vector that has fallen behind: a database
    /// written before the vector existed, or one an older build appended to.
    pub(crate) fn rebuild_version_vector_if_stale(
        db: &Database,
    ) -> Result<(bool, crate::verified::VerifiedWalk, bool)> {
        let started = std::time::Instant::now();
        let mut walk = crate::verified::VerifiedWalk::default();
        // Whether the arrival index's keys are the oplog's, read in step with
        // it: the two counts agree when a row is missing from one and a stray
        // stands in the other, and only reading both says so (ADR-197).
        let mut arrival_differs = false;
        let mut actual = kimmy_core::VersionVector::new();
        {
            let txn = db.begin_read()?;
            let oplog = txn.open_table(tables::OPLOG)?;
            // The entries this node appended as STATE rather than as history,
            // which it must not raise its position over: it holds the document
            // but cannot serve a contiguous window containing it. ADR-160.
            //
            // `?`, not `.ok()`. `redb::TableError` has seven variants and only
            // one of them is "no such table": the rest include `Storage(Io)`
            // and `Storage(Corrupted)`, and swallowing those would turn a
            // database reporting damage into "nothing is held" -- silently
            // restoring the pre-ADR-160 behaviour on precisely the node least
            // entitled to it. The table is created eagerly in `open_with_cache`
            // above, before this runs, so a database from an older build finds
            // it here EMPTY rather than missing, which produces the same "count
            // every entry" answer without hiding anything. A restored backup
            // finds the marks the restore re-derived (ADR-244): a store an
            // older build restored finds it empty, and is raised over what its
            // source held as state.
            let held = txn.open_table(tables::OPLOG_HELD)?;
            // Hoisted: after one retention pass the table exists on every
            // node, including ones that have never taken a snapshot, so
            // without this every open would pay a lookup per oplog row on the
            // walk ADR-153 measured as the dominant cost of opening a large
            // database. Empty is the overwhelmingly common case.
            let any_held = !held.is_empty()?;
            let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
            let mut arrival = by_stamp.iter()?;
            crate::open_progress::set_open_phase_of(
                crate::open_progress::OpenPhase::Verifying,
                oplog.len()?,
            );
            for row in oplog.iter()? {
                let (key, value) = row?;
                match arrival.next().transpose()? {
                    Some((other, _)) if other.value() == key.value() => {}
                    _ => arrival_differs = true,
                }
                walk.rows += 1;
                if walk.rows % 8192 == 0 {
                    crate::open_progress::set_open_done(walk.rows);
                    // A stop asked for during the open abandons this walk, which
                    // only leaves the version vector unverified, so the next
                    // start walks again. Nothing is recorded, and the vector is
                    // not raised.
                    if crate::open_progress::open_stop_requested() {
                        return Ok((false, walk, false));
                    }
                }
                walk.logical_bytes += (key.value().len() + value.value().len()) as u64;
                if any_held && held.get(key.value())?.is_some() {
                    continue;
                }
                actual.observe(codec::decode_oplog_key(key.value())?);
            }
            if arrival.next().is_some() {
                arrival_differs = true;
            }
        }
        walk.elapsed_ms = started.elapsed().as_millis() as u64;

        let mut stored = Self::read_versions(db, tables::OPLOG_VERSIONS)?;
        let before = stored.clone();
        stored.merge(&actual);

        // A database written before the witnessed vector existed has an empty
        // one. Seeding it from the servable vector is the safe lower bound:
        // the next sync round re-fetches once, witnesses what it processes,
        // and goes quiet (ADR-054).
        let mut witnessed = Self::read_versions(db, tables::OPLOG_WITNESSED)?;
        let witnessed_before = witnessed.clone();
        witnessed.merge(&stored);

        let raised = stored != before || witnessed != witnessed_before;
        // **The figure** takes the raise as the version vector does, from every row it
        // was raised over, an observation's excepted: the KIND of each such row is read, and of no other.
        let raised_at: Vec<kimmy_core::Origin> = stored
            .iter()
            .filter(|(origin, hlc)| *hlc > before.get(*origin))
            .map(|(origin, _)| origin)
            .collect();
        let mut real = kimmy_core::VersionVector::new();
        let figure_rows = {
            let txn = db.begin_read()?;
            if !raised_at.is_empty() {
                let oplog = txn.open_table(tables::OPLOG)?;
                let held = txn.open_table(tables::OPLOG_HELD)?;
                for row in oplog.iter()? {
                    let (key, value) = row?;
                    let stamp = codec::decode_oplog_key(key.value())?;
                    if !raised_at.contains(&stamp.origin())
                        || stamp.hlc <= before.get(stamp.origin())
                        || held.get(key.value())?.is_some()
                    {
                        continue;
                    }
                    let (kind, _) = codec::decode_oplog_kind_and_collection(value.value())?;
                    if !kind.is_local_observation() {
                        real.observe(stamp);
                    }
                }
            }
            Self::figure_rows_in(&txn)?
        };
        // The raise and the record in one transaction: the record says I
        // holds, and it does only once the raise has landed.
        let schema = Self::current_schema(db)?;
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        if raised {
            let mut figure = txn.open_table(tables::OPLOG_FIGURE)?;
            for origin in &raised_at {
                let was = figure_rows.get(origin).copied().unwrap_or(before.get(*origin));
                let now = was.max(real.get(*origin));
                if now < stored.get(*origin) {
                    figure.insert(origin.to_bytes().as_slice(), now.to_bytes().as_slice())?;
                } else {
                    figure.remove(origin.to_bytes().as_slice())?;
                }
            }
            drop(figure);
            let mut versions = txn.open_table(tables::OPLOG_VERSIONS)?;
            for (origin, hlc) in stored.iter() {
                versions.insert(origin.to_bytes().as_slice(), hlc.to_bytes().as_slice())?;
            }
            let mut seen = txn.open_table(tables::OPLOG_WITNESSED)?;
            for (origin, hlc) in witnessed.iter() {
                seen.insert(origin.to_bytes().as_slice(), hlc.to_bytes().as_slice())?;
            }
        }
        // Not when the walk found the arrival index damaged: the caller repairs
        // it first and records after (`verify_version_vector_at_open`).
        if !arrival_differs {
            crate::verified::write(&txn, schema, &walk)?;
        }
        // A failure before the raise commits, for the test that the record
        // cannot land without the raise it describes.
        #[cfg(test)]
        if crate::verified::test_support::fails_before_the_raise_commits() {
            return Err(StorageError::Database(
                "a failure injected before the raise commits".into(),
            ));
        }
        txn.commit()?;

        if raised {
            info!(
                nodes = stored.len(),
                "raised the version vector to cover the oplog entries appended in position"
            );
        }
        Ok((raised, walk, arrival_differs))
    }

    /// Check the version vector against the oplog at open, unless the record
    /// says it already covers it (ADR-173's addendum of 2026-09-26).
    ///
    /// The walk reads every oplog entry, keys and values: about 30 s per GB
    /// read on a cold page cache on the lab host (round 0420). On a store where
    /// invariant I holds it raises nothing, and every writer of every build
    /// that can open the store keeps I, so once a walk has written the record
    /// the next opens skip it. `KIMMY_VERIFY_OPLOG_AT_OPEN=1` walks anyway.
    ///
    /// What a skip gives up: the walk decoded every oplog key, so an
    /// undecodable one failed the open. Skipped, it surfaces at the first read
    /// that reaches it.
    /// Beside the vector, the walk reads the arrival index's keys in step with
    /// the oplog's (ADR-197): the two counts agree when a row is missing from
    /// one and a stray stands in the other, and only reading both says so. **A
    /// difference is repaired in this open**: both arrival tables are rebuilt
    /// from the oplog, and only then is the record written, so a store that
    /// was found damaged is never recorded verified while it is.
    fn verify_version_vector_at_open(db: &Database) -> Result<()> {
        let schema = Self::current_schema(db)?;
        if !crate::verified::forced()
            && let Some(walk) = crate::verified::read_db(db, schema)?
        {
            // `rows`, `logical_bytes` and `walk_ms` are what the last walk
            // read and took, which may be long ago: a store loaded since it
            // still says what it held then, 0 for one verified empty.
            // `oplog_entries` is what it holds now, from the table's own
            // count.
            // Only for the line: a count that cannot be read is said, and
            // the line goes without it, rather than failing the open.
            let oplog_entries = (|| -> Result<u64> {
                use redb::{ReadableDatabase, ReadableTableMetadata};
                Ok(db.begin_read()?.open_table(tables::OPLOG)?.len()?)
            })();
            match oplog_entries {
                Ok(oplog_entries) => info!(
                    rows = walk.rows,
                    logical_bytes = walk.logical_bytes,
                    walk_ms = walk.elapsed_ms,
                    oplog_entries,
                    "skipped the oplog walk: the version vector is verified"
                ),
                Err(error) => {
                    warn!(%error, "could not count the oplog's entries for the start's line");
                    info!(
                        rows = walk.rows,
                        logical_bytes = walk.logical_bytes,
                        walk_ms = walk.elapsed_ms,
                        "skipped the oplog walk: the version vector is verified"
                    );
                }
            }
            return Ok(());
        }
        let (raised, walk, arrival_differs) = Self::rebuild_version_vector_if_stale(db)?;
        // A stop asked for during the open ended the walk, which leaves the vector
        // unverified and the next start walking again: nothing was checked, and
        // nothing is said to have been.
        if crate::open_progress::open_stop_requested() {
            info!("the verification walk was ended by a stop; the next start walks again");
            return Ok(());
        }
        info!(
            elapsed_ms = walk.elapsed_ms,
            rows = walk.rows,
            logical_bytes = walk.logical_bytes,
            raised,
            "checked the version vector against the oplog"
        );
        if arrival_differs {
            warn!(
                "the oplog and its arrival index hold different sets of keys although their \
                 counts agree; repairing the index from the oplog before this node serves. \
                 This is a bug or damage"
            );
            Self::repair_arrival_index_from_oplog(db)?;
            // Only now: the record says the vector is verified, and a crash before
            // the repair leaves it unwritten, so the next open walks again.
            #[cfg(test)]
            if crate::verified::test_support::fails_after_the_arrival_repair() {
                return Err(StorageError::Database(
                    "a failure injected after the arrival repair commits".into(),
                ));
            }
            let txn = crate::capture::Unlogged::new(db.begin_write()?);
            crate::verified::write(&txn, Self::current_schema(db)?, &walk)?;
            txn.commit()?;
        }
        Ok(())
    }

    /// The store's schema version, as the record is keyed by it.
    fn current_schema(db: &Database) -> Result<u8> {
        Ok(crate::migrate::stored_version(db)?.unwrap_or(crate::migrate::SCHEMA_VERSION))
    }

    /// The schema the verified record is keyed by, for a caller that writes the record
    /// in a transaction of its own (`rewind_to`).
    pub(crate) fn schema_for_record(db: &Database) -> Result<u8> {
        Self::current_schema(db)
    }

    /// Lower both version vectors after a rewind to `until`, in the rewind's own
    /// transaction, and write the verified record there (ADR-243).
    ///
    /// **The only lowering.** `rebuild_version_vector_if_stale` merges, so it can
    /// only raise: the vectors are authoritative, because a snapshot grants
    /// coverage the oplog never held and an entry processed without an append is
    /// witnessed without one (ADR-054).
    ///
    /// The rewind removed every entry stamped after `until`, so coverage above
    /// `until` comes down: left high, the node would claim history it no longer
    /// holds, no peer would send that range again, and it would be permanently
    /// missing writes while looking caught up. Coverage at or below `until` stays,
    /// with one exception. Rebuilding the vectors from the oplog, as 0.51 and
    /// earlier did, lowered all of it: an origin whose entries retention had
    /// collected, this member's own among them, fell below what the member had
    /// collected or out of the vectors altogether, so no peer that lacked a
    /// collected entry was told so, and no page of this member's could vouch for
    /// its own collected drop.
    ///
    /// **The exception is a document the rewind put back to an earlier entry, or
    /// removed.** The member can cover a write of that document it never appended,
    /// judged against a write the rewind discarded: one a snapshot's grant covers
    /// while the page carried the later write. (A write that lost last-writer-wins
    /// in a window or a push is appended, marked, and counts as `kept` below, so
    /// the rewind's fold reads it where it can: above the highest state-held
    /// stamp of any origin and above the horizon, or at or below either over a
    /// live anchor,
    /// ADR-275. Where the fold passes it over, the document ends absent or the
    /// rewind is refused: ADR-246's shape.) The document now holds an older entry,
    /// or nothing, and the coverage
    /// would keep every peer from sending the judged write again. So when `floor`
    /// is given, each entry is also bounded by `max(floor, kept, collected)`,
    /// `kept` being the newest entry of that origin the rewind keeps that is not
    /// held and `collected` the newest entry of it retention removed: the member
    /// asks again for what it may have judged above the floor, never claims less
    /// than an entry it keeps, and never less than what retention collected, even
    /// when the restored entry arrived after a retention pass with a stamp below
    /// it. `floor` is the lowest stamp among the entries the rewind restored, and
    /// no higher than the oplog horizon when it removed a document: a removed
    /// document holds nothing, so any write of it above the horizon may be one it
    /// judged, and a re-fetch below the horizon could bring back an insert whose
    /// delete retention collected (ADR-246).
    ///
    /// Each vector's entry for origin `X` becomes `min(V[X], until)`, and also at
    /// most `max(floor, kept[X], collected[X])` when a document was restored or
    /// removed. That keeps every invariant the vectors carry. Every kept entry is
    /// at or below `until`, at or below `kept[X]`, and was at or below the servable
    /// vector or held, so invariant I holds. Both vectors take the same bounds, so
    /// witnessed stays at least servable. Nothing is raised, so no held entry is
    /// claimed (ADR-160). And every collected entry of `X` is at or below
    /// `collected[X]`, and at or below the horizon, which is at or below `until`,
    /// so it stays covered.
    pub(crate) fn lower_vectors_in(
        txn: &crate::capture::Txn,
        schema: u8,
        until: Hlc,
        floor: Option<Hlc>,
    ) -> Result<usize> {
        #[cfg(test)]
        if crate::rewind::test_support::fails_the_lowering() {
            return Err(StorageError::Database("a failure injected in the lowering".into()));
        }
        let started = std::time::Instant::now();
        let mut walk = crate::verified::VerifiedWalk::default();
        let mut kept = kimmy_core::VersionVector::new();
        // What the rewind keeps, observations apart, so that the figure is lowered as the
        // version vector would be had this member appended none. The KIND is read for this member's own rows alone: no
        // other member's observation is ever in this log.
        let mut kept_real = kimmy_core::VersionVector::new();
        let mut kept_observed = kimmy_core::VersionVector::new();
        let own: Option<NodeId> = {
            let meta = txn.open_table(tables::META)?;
            let stored = meta.get(tables::META_NODE_ID)?;
            stored
                .and_then(|bytes| <[u8; 16]>::try_from(bytes.value()).ok())
                .map(NodeId::from_bytes)
        };
        {
            // What the record says the last walk read: the oplog the rewind left.
            // The entries held as state are not counted as kept: the vector does
            // not cover them (ADR-160).
            let oplog = txn.open_table(tables::OPLOG)?;
            let held = txn.open_table(tables::OPLOG_HELD)?;
            let any_held = !held.is_empty()?;
            for row in oplog.iter()? {
                let (key, value) = row?;
                walk.rows += 1;
                walk.logical_bytes += (key.value().len() + value.value().len()) as u64;
                if any_held && held.get(key.value())?.is_some() {
                    continue;
                }
                let stamp = codec::decode_oplog_key(key.value())?;
                kept.observe(stamp);
                if Some(stamp.node) == own
                    && codec::decode_oplog_kind_and_collection(value.value())?
                        .0
                        .is_local_observation()
                {
                    kept_observed.observe(stamp);
                } else {
                    kept_real.observe(stamp);
                }
            }
        }
        // Per origin, the newest entry retention removed: the bound is never below it.
        let mut collected = kimmy_core::VersionVector::new();
        {
            let table = txn.open_table(tables::OPLOG_COLLECTED)?;
            for row in table.iter()? {
                let (node, hlc) = row?;
                collected.insert(decode_origin(node.value())?, decode_hlc(hlc.value())?);
            }
        }
        // **The figure**, lowered from what it was by the rewind's own rule, with what the rewind keeps of real
        // entries; and where it would still rest on an observation the rewind kept (above every real entry kept, every
        // one retention removed, and every grant's top), it comes down to the highest of those. Worked out from the
        // vectors as they stood, before either is lowered below.
        {
            let held_by_grant = {
                let meta = txn.open_table(tables::META)?;
                let mut out = kimmy_core::VersionVector::new();
                for row in
                    meta.range(tables::META_STATE_HELD_PREFIX..tables::META_STATE_HELD_END)?
                {
                    let (key, value) = row?;
                    if let Some(origin) = key
                        .value()
                        .strip_prefix(tables::META_STATE_HELD_PREFIX)
                        .and_then(|origin| origin.parse::<Origin>().ok())
                    {
                        out.insert(origin, decode_hlc(value.value())?);
                    }
                }
                out
            };
            let versions: Vec<(Origin, Hlc)> = {
                let table = txn.open_table(tables::OPLOG_VERSIONS)?;
                let mut out = Vec::new();
                for row in table.iter()? {
                    let (node, hlc) = row?;
                    out.push((decode_origin(node.value())?, decode_hlc(hlc.value())?));
                }
                out
            };
            let mut figure = txn.open_table(tables::OPLOG_FIGURE)?;
            for (origin, before) in versions {
                let key = origin.to_bytes();
                let was = match figure.get(key.as_slice())? {
                    Some(at) => decode_hlc(at.value())?.min(before),
                    None => before,
                };
                let real =
                    kept_real.get(origin).max(collected.get(origin)).max(held_by_grant.get(origin));
                let mut version = before.min(until);
                let mut at = was.min(until);
                if let Some(floor) = floor {
                    version = version.min(floor.max(kept.get(origin)).max(collected.get(origin)));
                    at = at.min(floor.max(kept_real.get(origin)).max(collected.get(origin)));
                }
                let observed = kept_observed.get(origin);
                if observed > real && observed <= at {
                    at = real;
                }
                if at < version {
                    figure.insert(key.as_slice(), at.to_bytes().as_slice())?;
                } else {
                    figure.remove(key.as_slice())?;
                }
            }
        }
        let mut lowered = 0usize;
        // **Both** vectors. If witnessed stayed high, the node would believe it had
        // already seen the entries the rewind removed and would never ask for them
        // again: permanently missing writes while looking caught up, the very
        // failure this function exists to prevent (ADR-054).
        for table in [tables::OPLOG_VERSIONS, tables::OPLOG_WITNESSED] {
            let mut vector = txn.open_table(table)?;
            let mut lower = Vec::new();
            for row in vector.iter()? {
                let (node, hlc) = row?;
                let origin = decode_origin(node.value())?;
                let before = decode_hlc(hlc.value())?;
                let mut after = before.min(until);
                if let Some(floor) = floor {
                    after = after.min(floor.max(kept.get(origin)).max(collected.get(origin)));
                }
                if after < before {
                    lower.push((origin, after));
                }
            }
            for (origin, after) in lower {
                vector.insert(origin.to_bytes().as_slice(), after.to_bytes().as_slice())?;
                lowered += 1;
            }
        }
        walk.elapsed_ms = started.elapsed().as_millis() as u64;
        // Invariant I held before the rewind (the open verified it, and every
        // writer keeps it), and the lowering keeps it, as above. So the rewind
        // records it, as a walk at open would, and the next open skips the walk.
        crate::verified::write(txn, schema, &walk)?;
        info!(lowered, %until, ?floor, "lowered the version vectors to the rewind's target");
        Ok(lowered)
    }

    fn read_versions(
        db: &Database,
        table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    ) -> Result<kimmy_core::VersionVector> {
        let txn = db.begin_read()?;
        Self::read_versions_in(&txn, table)
    }

    /// [`Self::read_versions`] inside a read transaction the caller holds.
    pub(crate) fn read_versions_in(
        txn: &redb::ReadTransaction,
        table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    ) -> Result<kimmy_core::VersionVector> {
        let versions = txn.open_table(table)?;
        let mut out = kimmy_core::VersionVector::new();
        for row in versions.iter()? {
            let (node, hlc) = row?;
            out.insert(decode_origin(node.value())?, decode_hlc(hlc.value())?);
        }
        Ok(out)
    }

    /// **The figure** (ADR-282): the version vector with each of this member's origins at
    /// the figure, where [`tables::OPLOG_FIGURE`] holds one, so that it stands on no observation. What a shown event
    /// with no record standing adds to H (A1), and what a snapshot page advertises (A2).
    pub(crate) fn figure_vector_in(
        txn: &redb::ReadTransaction,
    ) -> Result<kimmy_core::VersionVector> {
        let versions = Self::read_versions_in(txn, tables::OPLOG_VERSIONS)?;
        let rows = Self::figure_rows_in(txn)?;
        Ok(versions
            .iter()
            .filter_map(|(origin, hlc)| {
                let at = rows.get(&origin).copied().unwrap_or(hlc).min(hlc);
                (at > Hlc::ZERO).then_some((origin, at))
            })
            .collect())
    }

    /// [`Self::figure_vector_in`] in a read of its own, of flushed commits only: a member tells another nothing a
    /// crash could take back (ADR-303).
    pub fn figure_vector(&self) -> Result<kimmy_core::VersionVector> {
        let txn = self.consumer_read()?;
        Self::figure_vector_in(&txn)
    }

    /// [`Self::figure_vector`] of the newest state, for what this member holds of a peer's own writes when it replays them to
    /// that peer. Never told to a peer.
    pub fn newest_figure_vector(&self) -> Result<kimmy_core::VersionVector> {
        let txn = self.newest_read()?;
        Self::figure_vector_in(&txn)
    }

    /// **The witnessed figure** (ADR-282): the witnessed vector with each of this member's
    /// origins at the figure where [`tables::OPLOG_FIGURE`] holds one and nothing above
    /// [`tables::OPLOG_VERSIONS`] was witnessed, so that it stands on no local observation.
    ///
    /// Always at or above [`Self::figure_vector_in`]: every origin with no figure row has
    /// `witnessed >= versions` (ADR-054), and every origin with a figure row has either
    /// `witnessed == versions` (yielding `figure`) or `witnessed > versions >= figure`
    /// (yielding `witnessed`).
    pub(crate) fn witnessed_figure_in(
        txn: &redb::ReadTransaction,
    ) -> Result<kimmy_core::VersionVector> {
        let witnessed = Self::read_versions_in(txn, tables::OPLOG_WITNESSED)?;
        let rows = Self::figure_rows_in(txn)?;
        if rows.is_empty() {
            return Ok(witnessed);
        }
        let versions = Self::read_versions_in(txn, tables::OPLOG_VERSIONS)?;
        Ok(witnessed
            .iter()
            .filter_map(|(origin, hlc)| {
                let at = match rows.get(&origin) {
                    Some(&fig) if hlc <= versions.get(origin) => fig.min(hlc),
                    _ => hlc,
                };
                (at > Hlc::ZERO).then_some((origin, at))
            })
            .collect())
    }

    /// [`Self::witnessed_figure_in`] in a read of its own, of flushed commits only, as [`Self::figure_vector`]'s is.
    pub fn witnessed_figure(&self) -> Result<kimmy_core::VersionVector> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(FailPoint::WitnessedRead)?;
        let txn = self.consumer_read()?;
        Self::witnessed_figure_in(&txn)
    }

    /// The rows of [`tables::OPLOG_FIGURE`]: none where the table is not there yet.
    fn figure_rows_in(
        txn: &redb::ReadTransaction,
    ) -> Result<std::collections::BTreeMap<Origin, Hlc>> {
        let table = match txn.open_table(tables::OPLOG_FIGURE) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Default::default()),
            Err(e) => return Err(e.into()),
        };
        let mut rows = std::collections::BTreeMap::new();
        for row in table.iter()? {
            let (origin, hlc) = row?;
            rows.insert(decode_origin(origin.value())?, decode_hlc(hlc.value())?);
        }
        Ok(rows)
    }

    /// When this collection was ended, as recorded in `DROP_FACTS` and `ENDED_MARKS`.
    pub fn collection_dropped_at(&self, id: CollectionId) -> Result<Option<Stamp>> {
        self.ended_at(id)
    }

    /// When `id` was ended: the derived answer ([`crate::ended_marks::ended_at`]) over `DROP_FACTS` and `ENDED_MARKS`.
    pub fn ended_at(&self, id: CollectionId) -> Result<Option<Stamp>> {
        let txn = self.db.begin_read()?;
        crate::ended_marks::ended_at(&txn, id)
    }

    /// The floor of `id` as a reader asks it: [`crate::ended_marks::floor_at`].
    pub(crate) fn floor_of_id(
        &self,
        id: CollectionId,
    ) -> Result<Option<crate::ended_marks::Floor>> {
        let txn = self.db.begin_read()?;
        crate::ended_marks::floor_at(&txn, id)
    }

    /// Every id this member holds an end for: [`crate::ended_marks::ended_ids`].
    pub(crate) fn ended_ids(&self) -> Result<Vec<(CollectionId, Stamp)>> {
        let txn = self.db.begin_read()?;
        crate::ended_marks::ended_ids(&txn)
    }

    /// Every collection drop end this node holds, derived from `DROP_FACTS` and `ENDED_MARKS`.
    pub fn collections_dropped(&self) -> Result<Vec<(CollectionId, Stamp)>> {
        self.ended_ids()
    }

    /// The indexes dropped, by collection and derived index id, with the stamp of
    /// each drop (`INDEXES_DROPPED`, ADR-123): those of `scope`'s collection alone, or
    /// of every collection.
    ///
    /// Bounded by `tombstone_retention_secs` as the collection tombstones are
    /// (`gc.rs` collects both on the same window), which is what makes it
    /// affordable to put on a snapshot page (ADR-225).
    pub fn indexes_dropped(
        &self,
        scope: Option<CollectionId>,
    ) -> Result<Vec<(CollectionId, u32, Stamp)>> {
        let txn = self.db.begin_read()?;
        let dropped = txn.open_table(tables::INDEXES_DROPPED)?;
        let mut out = Vec::new();
        for row in dropped.iter()? {
            let (key, raw) = row?;
            let (collection, index_id) = key.value();
            if scope.is_some_and(|scope| scope.0 != collection) {
                continue;
            }
            out.push((CollectionId(collection), index_id, codec::decode_oplog_key(raw.value())?));
        }
        Ok(out)
    }

    /// Record that a collection was dropped at `stamp`, if that is newer.
    pub(crate) fn record_collection_drop(&self, id: CollectionId, stamp: Stamp) -> Result<()> {
        self.record_collection_drop_as(id, stamp, crate::ended_marks::Cause::Drop, None)
    }

    /// [`Self::record_collection_drop`] for a `cause`, with the names of the collection (and so of its shadow) where the caller has them.
    pub(crate) fn record_collection_drop_as(
        &self,
        id: CollectionId,
        stamp: Stamp,
        cause: crate::ended_marks::Cause,
        names: Option<(&str, &str)>,
    ) -> Result<()> {
        // Read first, outside the writer. A tombstone this node already holds
        // at or above `stamp` is the common case on the route ADR-162 added --
        // a whole-database snapshot replays the sender's whole tombstone list
        // on every page -- and taking the single writer to decide that nothing
        // needs writing costs the receiver an fsync per tombstone per page.
        // ADR-152's rule is that a page a member already holds must not cost
        // one, and this is inside that promise.
        if let Some(existing) = self.ended_at(id)?
            && stamp <= existing
        {
            return Ok(());
        }
        #[cfg(test)]
        crate::writer_reread_tests::between_the_check_and_the_writer();
        let txn = self.begin_write(WriterHolder::Ddl)?;
        let wrote = crate::ended_marks::record_collection_drop_in(
            &txn,
            crate::ended_marks::cause_of_id(cause, id, names),
            id,
            crate::ended_marks::names_of_id(id, names),
            &stamp,
        )?;
        // Nothing written, nothing committed -- the same rule the snapshot
        // page itself follows.
        if wrote {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    /// Record a batch of peers' collection tombstones in one transaction.
    ///
    /// The per-tombstone [`Self::record_collection_drop`] is right for the one
    /// drop a scoped page or a replicated entry carries. A whole-database
    /// snapshot page carries the sender's whole list (ADR-162), and the first
    /// page of a catch-up has every one of them to record: taking the writer
    /// and fsyncing per tombstone makes that hundreds of thousands of commits,
    /// each one taking the writer away from live traffic.
    ///
    /// Callers pass only tombstones they have already established are newer
    /// than what is held; this re-establishes it under the writer, as the
    /// single version does, because that check was made outside it.
    pub(crate) fn record_collection_drops(&self, stamps: &[(CollectionId, Stamp)]) -> Result<()> {
        self.record_collection_drops_as(stamps, crate::ended_marks::Cause::Drop, None)
    }

    /// [`Self::record_collection_drops`] for a `cause`; `names` are the database and collection of the first id of the batch, when the
    /// batch is a collection and its vector shadow.
    pub(crate) fn record_collection_drops_as(
        &self,
        stamps: &[(CollectionId, Stamp)],
        cause: crate::ended_marks::Cause,
        names: Option<(&str, &str)>,
    ) -> Result<()> {
        if stamps.is_empty() {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Ddl)?;
        let mut wrote = false;
        for (id, stamp) in stamps {
            wrote |= crate::ended_marks::record_collection_drop_in(
                &txn,
                crate::ended_marks::cause_of_id(cause, *id, names),
                *id,
                crate::ended_marks::names_of_id(*id, names),
                stamp,
            )?;
        }
        // Nothing written, nothing committed -- the rule ADR-152 sets and
        // `record_collection_drop` follows one tombstone at a time.
        if wrote {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(())
    }

    /// When an index on this collection was dropped, if a tombstone still
    /// records it.
    ///
    /// `None` means never dropped or already collected, indistinguishably, as
    /// for [`Self::collection_dropped_at`]. `index_id` is the id derived from
    /// the index name, which is what both the create and the drop entry can
    /// compute (ADR-123).
    pub fn index_dropped_at(
        &self,
        collection: CollectionId,
        index_id: u32,
    ) -> Result<Option<Stamp>> {
        let txn = self.db.begin_read()?;
        let dropped = txn.open_table(tables::INDEXES_DROPPED)?;
        match dropped.get((collection.0, index_id))? {
            Some(raw) => Ok(Some(codec::decode_oplog_key(raw.value())?)),
            None => Ok(None),
        }
    }

    /// Record that an index was dropped at `stamp`, if that is newer, in the
    /// caller's transaction.
    ///
    /// In-transaction because a local drop records its tombstone in the same
    /// transaction that removes the entries and mints the drop entry: there
    /// must be no instant in which the index is gone with no record that it
    /// was dropped, exactly as `drop_collection_inner` keeps for collections.
    pub(crate) fn record_index_drop_in_txn(
        txn: &crate::capture::Txn,
        collection: CollectionId,
        index_id: u32,
        stamp: Stamp,
    ) -> Result<()> {
        let mut dropped = txn.open_table(tables::INDEXES_DROPPED)?;
        let newer = match dropped.get((collection.0, index_id))? {
            Some(existing) => stamp > codec::decode_oplog_key(existing.value())?,
            None => true,
        };
        if newer {
            dropped.insert((collection.0, index_id), codec::oplog_key(&stamp).as_slice())?;
        }
        Ok(())
    }

    /// [`Self::record_index_drop_in_txn`] in a transaction of its own, for the
    /// replicated path when there is nothing else to write: a drop for an
    /// index this node does not hold, or for a collection it no longer has.
    pub(crate) fn record_index_drop(
        &self,
        collection: CollectionId,
        index_id: u32,
        stamp: Stamp,
    ) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Ddl)?;
        Self::record_index_drop_in_txn(&txn, collection, index_id, stamp)?;
        txn.commit()?;
        Ok(())
    }

    /// Per origin, the highest stamp a whole-database snapshot granted this node
    /// over history it holds as state and has no oplog entries for (ADR-224).
    ///
    /// A peer asking for a window that begins below one of these, at that origin,
    /// cannot be served a contiguous one: the entries between are not here. One
    /// maximum per origin, so it is conservative: a peer behind this node's own
    /// prefix of the origin is refused too, though the prefix could be served.
    /// Empty on a node that never took a whole-database snapshot.
    pub fn state_held(&self) -> Result<kimmy_core::VersionVector> {
        let txn = self.db.begin_read()?;
        Self::state_held_in(&txn)
    }

    /// [`Self::state_held`] in a read transaction the caller holds.
    pub(crate) fn state_held_in(txn: &redb::ReadTransaction) -> Result<kimmy_core::VersionVector> {
        let meta = txn.open_table(tables::META)?;
        let mut out = kimmy_core::VersionVector::new();
        for row in meta.range(tables::META_STATE_HELD_PREFIX..tables::META_STATE_HELD_END)? {
            let (key, value) = row?;
            let origin = key
                .value()
                .strip_prefix(tables::META_STATE_HELD_PREFIX)
                .and_then(|origin| origin.parse::<Origin>().ok())
                .ok_or_else(|| StorageError::Corrupt("a state_held key is not an origin".into()))?;
            out.insert(origin, decode_hlc(value.value())?);
        }
        Ok(out)
    }

    /// Record that a grant to `stamp` raises this node's servable vector over
    /// history it holds no entries for, if it does: the grant is above the
    /// servable vector now, in the caller's transaction. Only ever raises.
    pub(crate) fn record_state_held_in_txn(
        txn: &crate::capture::Txn,
        stamp: &Stamp,
    ) -> Result<bool> {
        let servable = {
            let versions = txn.open_table(tables::OPLOG_VERSIONS)?;
            let current = versions.get(stamp.origin().to_bytes().as_slice())?;
            match current {
                Some(current) => decode_hlc(current.value())?,
                None => Hlc::ZERO,
            }
        };
        if stamp.hlc <= servable {
            return Ok(false);
        }
        Self::record_state_held_at_in_txn(txn, stamp.origin(), stamp.hlc)
    }

    /// Record that this node holds writes of `origin` up to `hlc` as state and not as entries, in the
    /// caller's transaction: a peer behind that point is sent to a snapshot, not served a window that
    /// lacks them. The row is keyed by the origin's node and epoch, as the version vectors are, and only
    /// ever raised. Unlike [`Self::record_state_held_in_txn`] this does not ask whether the servable
    /// vector is below `hlc`: a state applied as state (a page document, a carried delete) can hold
    /// writes the servable vector already claims, and there is no entry for them either way.
    pub(crate) fn record_state_held_at_in_txn(
        txn: &crate::capture::Txn,
        origin: Origin,
        hlc: Hlc,
    ) -> Result<bool> {
        let key = format!("{}{}", tables::META_STATE_HELD_PREFIX, origin);
        let mut meta = txn.open_table(tables::META)?;
        let higher = match meta.get(key.as_str())? {
            Some(held) => hlc > decode_hlc(held.value())?,
            None => true,
        };
        if higher {
            meta.insert(key.as_str(), hlc.to_bytes().as_slice())?;
        }
        Ok(higher)
    }

    /// Record coverage granted by a snapshot.
    ///
    /// Merged rather than replaced, so writes this node made that the sender
    /// never saw are not claimed to be forgotten. A transaction of its own;
    /// a snapshot's final page records it inside the page's transaction
    /// through [`Self::absorb_version_vector_in_txn`] instead (ADR-152).
    pub fn absorb_version_vector(&self, granted: &kimmy_core::VersionVector) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Replication)?;
        Self::absorb_version_vector_in_txn(&txn, granted)?;
        txn.commit()?;
        Ok(())
    }

    /// [`Self::absorb_version_vector`] inside a transaction the caller owns.
    ///
    /// Both vectors: a snapshot hands over state, which is the strongest
    /// form of having processed everything behind it. Raising only the
    /// servable vector would leave the node still asking for the history the
    /// snapshot replaced. Each origin only ever moves up, as every movement
    /// of a version vector does; the witnessed vector stands at or above the
    /// servable one by construction (ADR-054), so raising both by `granted`
    /// is the merge the first form of this computed by reading the tables.
    /// Returns whether anything moved, so a caller can let a transaction go
    /// rather than commit one that wrote nothing.
    pub(crate) fn absorb_version_vector_in_txn(
        txn: &WriteTxn<'_>,
        granted: &kimmy_core::VersionVector,
    ) -> Result<bool> {
        let mut raised = false;
        for (origin, hlc) in granted.iter() {
            let stamp = Stamp::new(hlc, origin.node, origin.epoch);
            // What this raises the servable vector over, and has no entries for,
            // is a hole in what this node can serve (ADR-224): recorded before
            // the raise, in the same transaction, from the vector as it stood.
            raised |= Self::record_state_held_in_txn(txn, &stamp)?;
            // A grant is of entries a peer served or advertised, never of an observation (A2).
            note_figure(txn, &stamp, false)?;
            raised |= raise_version(txn, tables::OPLOG_VERSIONS, &stamp)?;
            raised |= raise_version(txn, tables::OPLOG_WITNESSED, &stamp)?;
        }
        raised |= Self::release_held_under(txn, granted)?;
        Ok(raised)
    }

    /// Marks naming an oplog entry this node no longer holds (ADR-160).
    ///
    /// The invariant every remover of an oplog row has to keep: retention only
    /// removes a mark alongside the entry it names, so a mark left behind by
    /// any OTHER remover can never be collected afterwards. Zero, always --
    /// an orphan here is the one growth path nothing bounds.
    #[cfg(test)]
    pub(crate) fn held_orphans(&self) -> Result<usize> {
        let txn = self.db.begin_read()?;
        let held = txn.open_table(tables::OPLOG_HELD)?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let mut orphans = 0;
        for row in held.iter()? {
            let (key, _) = row?;
            if oplog.get(key.value())?.is_none() {
                orphans += 1;
            }
        }
        Ok(orphans)
    }

    /// Record where a snapshot pull with `peer` stands, in the transaction the
    /// page is already writing. ADR-161.
    ///
    /// `peer` is a key and nothing else here: the bytes are written and read
    /// back and never interpreted, the same way `OPLOG_VERSIONS` is keyed by a
    /// node id. What a peer *is* stays in the cluster layer.
    /// A scoped pull does not displace a whole-database one, and neither
    /// displaces a row belonging to the other's scope on the way out — see
    /// [`Self::stored_snapshot_scope`] for why the row is one per peer and
    /// what decides which pull owns it.
    pub(crate) fn persist_snapshot_progress_in_txn(
        txn: &crate::capture::Txn,
        peer: NodeId,
        progress: &crate::snapshot::SnapshotProgress,
    ) -> Result<(crate::snapshot::CursorLiveReasons, Option<u64>)> {
        let mut table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
        if progress.scope().is_some() && Self::stored_snapshot_scope(&table, peer)? == Some(None) {
            // A repair of one collection does not cost a whole-database pull
            // its place. Both are in flight against this peer, the row holds
            // one, and the one worth thousands of pages outranks the one worth
            // a few.
            return Ok((progress.live_reasons().clone(), progress.begin_ms()));
        }
        let mut to_store = progress.clone();
        // For every whole-database cursor write (`pages >= 1`), treat disk's stored live reasons
        // and `begin_ms` as authoritative so concurrent `attach_*` / `mark_*` commits and grant-time
        // record discharges are never overwritten or resurrected by a stale in-memory progress, and
        // ordinary whole pulls stamp `begin_ms` on their first persisted page. Never inherit
        // `existing.carried_facts`, so a restarted page-1 pull never leaks carry notes from a prior
        // attempt.
        if to_store.scope().is_none() {
            let existing = table
                .get(peer.to_bytes().as_slice())?
                .and_then(|raw| {
                    serde_json::from_slice::<crate::snapshot::SnapshotProgress>(raw.value()).ok()
                })
                .filter(|p| p.scope().is_none());
            if let Some(existing) = existing {
                to_store.live_reasons_mut().by_refusal |= existing.live_reasons().by_refusal;
                to_store.live_reasons_mut().register_record_ids =
                    existing.live_reasons().register_record_ids.clone();
                to_store.live_reasons_mut().count_repair_hidden_collection = existing
                    .live_reasons()
                    .count_repair_hidden_collection
                    .or(to_store.live_reasons().count_repair_hidden_collection);
                if let Some(earlier) = existing.begin_ms() {
                    to_store.set_begin_ms(earlier);
                }
            }
            if to_store.begin_ms().is_none() {
                to_store.set_begin_ms(physical_now_ms());
            }
        }
        let synced = (to_store.live_reasons().clone(), to_store.begin_ms());
        let encoded = serde_json::to_vec(&to_store)?;
        table.insert(peer.to_bytes().as_slice(), encoded.as_slice())?;
        Ok(synced)
    }

    /// The scope of the pull recorded for `peer`: `None` for no row at all,
    /// `Some(None)` for a whole-database pull, `Some(Some(id))` for a repair
    /// of one collection.
    ///
    /// # Why the row is one per peer
    ///
    /// Because the thing that reads it is: `PeerStalls` holds one
    /// `SnapshotProgress` per peer and `resume_snapshots` inserts by peer, so
    /// a second row for the same peer could only be resolved arbitrarily.
    /// The persisted row mirrors that model rather than inventing a second
    /// one.
    ///
    /// What it must not do is let either pull silently take the other's place.
    /// The in-memory half already knew this — `PeerStalls::snapshot_forgotten`
    /// removes a pull only when the scope matches — and the persisted half did
    /// not, so a scoped repair completing against a peer cleared a
    /// whole-database pull's cursor and the next start began again at page
    /// one. ADR-165.
    ///
    /// An undecodable row reads as no row, so it is overwritten and removed
    /// freely: it is a resume hint, the worst a lost one costs is a snapshot
    /// that starts again, and `snapshots_to_resume` already drops what it
    /// cannot read.
    fn stored_snapshot_scope(
        table: &impl redb::ReadableTable<&'static [u8], &'static [u8]>,
        peer: NodeId,
    ) -> Result<Option<Option<CollectionId>>> {
        let Some(raw) = table.get(peer.to_bytes().as_slice())? else { return Ok(None) };
        let stored: std::result::Result<crate::snapshot::SnapshotProgress, _> =
            serde_json::from_slice(raw.value());
        Ok(stored.ok().map(|progress| progress.scope()))
    }

    /// Forget the snapshot pull with `peer` **scoped to `scope`**. -> whether
    /// there was one to forget.
    ///
    /// The answer is what tells the caller whether anything was written, which
    /// is what decides whether the transaction commits at all -- a completed
    /// snapshot that never persisted a cursor must not cost an fsync to clear
    /// a row that is not there. A row belonging to a pull of a different scope
    /// is not one to forget, and reads the same way: nothing written.
    pub(crate) fn forget_snapshot_progress_in_txn(
        txn: &crate::capture::Txn,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> Result<bool> {
        // What the pull staged of the carry goes with it (ADR-272), whether or not a cursor was stored.
        let staged = crate::snapshot::clear_carry_stage(txn, peer, scope)?;
        let mut table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
        match Self::stored_snapshot_scope(&table, peer)? {
            // No row, or one this pull does not own.
            None => return Ok(staged),
            Some(stored) if stored != scope => return Ok(staged),
            Some(_) => {}
        }
        Ok(table.remove(peer.to_bytes().as_slice())?.is_some() || staged)
    }

    /// Whether a snapshot pull with `peer` scoped to `scope` is recorded,
    /// without opening a write transaction. Used to decide whether clearing
    /// one is worth a transaction of its own.
    pub(crate) fn snapshot_progress_recorded(
        &self,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> Result<bool> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(false) };
        Ok(Self::stored_snapshot_scope(&table, peer)? == Some(scope))
    }

    /// Whether a stored snapshot progress row for `(peer, scope)` holds carried register fact
    /// notes that a zero-write restarted page 1 must clear on disk.
    pub(crate) fn snapshot_progress_has_carried_facts(
        &self,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> Result<bool> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(false) };
        let Some(raw) = table.get(peer.to_bytes().as_slice())? else { return Ok(false) };
        let Ok(stored) = serde_json::from_slice::<crate::snapshot::SnapshotProgress>(raw.value())
        else {
            return Ok(false);
        };
        Ok(stored.scope() == scope && !stored.carried_facts().is_empty())
    }

    /// Whether any pending register repair record stands in `REGISTER_REPAIR_RECORDS`.
    pub(crate) fn has_pending_register_repair_records(&self) -> Result<bool> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::REGISTER_REPAIR_RECORDS) else {
            return Ok(false);
        };
        Ok(table.first()?.is_some())
    }

    /// Clear a recorded snapshot pull with `peer` scoped to `scope`, and what it staged of the carry, in a transaction of its own. For
    /// a final page that wrote nothing, which has no page transaction to ride in, and for the cluster layer, which forgets a pull it has
    /// abandoned (ADR-272: the retention pass collects no options row while a pull is stored, so a pull nobody resumes must not
    /// stay stored).
    pub fn forget_snapshot_progress(
        &self,
        peer: NodeId,
        scope: Option<CollectionId>,
    ) -> Result<()> {
        let txn = self.begin_write(WriterHolder::Repair)?;
        let existed = Self::forget_snapshot_progress_in_txn(&txn, peer, scope)?;
        if existed {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        self.pulls_in_flight.lock().remove(&(peer, scope));
        Ok(())
    }

    /// Forget every pull recorded with `peer`, whatever its scope, with what it staged of the carry, in a transaction of its own: for a
    /// peer the cluster no longer lists. An undecodable row goes too (it reads as no row elsewhere, and would stay for ever).
    pub fn forget_snapshot_pulls_of(&self, peer: NodeId) -> Result<bool> {
        let txn = self.begin_write(WriterHolder::Repair)?;
        let stored = {
            let table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
            Self::stored_snapshot_scope(&table, peer)?
        };
        let mut wrote = false;
        if let Some(Some(scope)) = stored {
            wrote |= Self::forget_snapshot_progress_in_txn(&txn, peer, Some(scope))?;
        }
        wrote |= Self::forget_snapshot_progress_in_txn(&txn, peer, None)?;
        {
            let mut table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
            wrote |= table.remove(peer.to_bytes().as_slice())?.is_some();
        }
        if wrote {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        self.pulls_in_flight.lock().retain(|(held, _)| *held != peer);
        Ok(wrote)
    }

    /// The peers a snapshot pull is recorded with, undecodable rows included: what the cluster layer judges against the members it
    /// lists. A read, no writer.
    pub fn snapshot_pull_peers(&self) -> Result<Vec<NodeId>> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(Vec::new()) };
        let mut peers = Vec::new();
        for row in table.iter()? {
            let (key, _) = row?;
            if let Ok(bytes) = <[u8; 16]>::try_from(key.value()) {
                peers.push(NodeId::from_bytes(bytes));
            }
        }
        Ok(peers)
    }

    /// Every snapshot pull this node was part-way through when it stopped, by
    /// peer. Read once at startup; the cluster layer decides what to do with
    /// them.
    ///
    /// A record that cannot be decoded is dropped with a warning rather than
    /// failing the open. It is an optimisation -- the worst a lost record
    /// costs is a snapshot that starts again -- and a node that will not start
    /// because it cannot read a resume hint is a worse failure than the one
    /// the hint avoids.
    pub fn snapshots_to_resume(&self) -> Result<Vec<(NodeId, crate::snapshot::SnapshotProgress)>> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(Vec::new()) };
        let mut out = Vec::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let Ok(bytes) = <[u8; 16]>::try_from(key.value()) else {
                warn!("a recorded snapshot pull has an unreadable peer key; ignored");
                continue;
            };
            let peer = NodeId::from_bytes(bytes);
            match serde_json::from_slice(value.value()) {
                Ok(progress) => out.push((peer, progress)),
                Err(e) => {
                    warn!(%peer, error = %e, "a recorded snapshot pull could not be read; it will start again")
                }
            }
        }
        Ok(out)
    }

    /// Read the stored snapshot progress cursor for one peer, if any.
    pub fn snapshot_progress_for(
        &self,
        peer: NodeId,
    ) -> Result<Option<crate::snapshot::SnapshotProgress>> {
        let txn = self.db.begin_read()?;
        let Ok(table) = txn.open_table(tables::SNAPSHOT_PROGRESS) else { return Ok(None) };
        let Some(raw) = table.get(peer.to_bytes().as_slice())? else { return Ok(None) };
        Ok(serde_json::from_slice(raw.value()).ok())
    }

    /// Persist a live-reason mutation on `peer`'s whole-database cursor row in a commit of its own,
    /// creating a page-0 whole-database cursor row (with `begin_ms`) if none exists yet so the
    /// reason survives a restart even before any page writes.
    fn update_whole_cursor_reasons(
        &self,
        peer: NodeId,
        mutate: impl FnOnce(&mut crate::snapshot::SnapshotProgress) -> bool,
    ) -> Result<bool> {
        let txn = self.begin_write(WriterHolder::Repair)?;
        let mut table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
        let mut progress = match table.get(peer.to_bytes().as_slice())? {
            Some(raw) => {
                match serde_json::from_slice::<crate::snapshot::SnapshotProgress>(raw.value()) {
                    Ok(existing) if existing.scope().is_none() => existing,
                    _ => crate::snapshot::SnapshotProgress::whole_database(),
                }
            }
            None => crate::snapshot::SnapshotProgress::whole_database(),
        };
        if progress.begin_ms().is_none() {
            progress.set_begin_ms(physical_now_ms());
        }
        let changed = mutate(&mut progress);
        if changed {
            let encoded = serde_json::to_vec(&progress)?;
            table.insert(peer.to_bytes().as_slice(), encoded.as_slice())?;
        }
        drop(table);
        if changed {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        Ok(changed)
    }

    /// Record that `peer`'s whole-database pull was begun by an ordinary `BeyondHorizon` wire
    /// refusal. Written in its own commit so the flag survives a restart before any page writes.
    pub fn mark_snapshot_progress_by_refusal(&self, peer: NodeId) -> Result<bool> {
        self.update_whole_cursor_reasons(peer, |progress| {
            if progress.live_reasons().by_refusal {
                return false;
            }
            progress.live_reasons_mut().by_refusal = true;
            true
        })
    }

    /// Attach pending register repair record IDs to `peer`'s whole-database cursor row in a
    /// commit of its own.
    pub fn attach_snapshot_progress_register_records(
        &self,
        peer: NodeId,
        record_ids: &[u64],
    ) -> Result<bool> {
        self.update_whole_cursor_reasons(peer, |progress| {
            let mut changed = false;
            for id in record_ids {
                if !progress.live_reasons().register_record_ids.contains(id) {
                    progress.live_reasons_mut().register_record_ids.push(*id);
                    changed = true;
                }
            }
            if changed {
                progress.live_reasons_mut().register_record_ids.sort_unstable();
            }
            changed
        })
    }

    /// Attach a hidden-physical count-repair collection id to `peer`'s whole-database cursor row
    /// in a commit of its own.
    pub fn attach_snapshot_progress_count_hidden(
        &self,
        peer: NodeId,
        id: CollectionId,
    ) -> Result<bool> {
        self.update_whole_cursor_reasons(peer, |progress| {
            if progress.live_reasons().count_repair_hidden_collection == Some(id) {
                return false;
            }
            progress.live_reasons_mut().count_repair_hidden_collection = Some(id);
            true
        })
    }

    /// Remove every discharged register repair record ID from every stored cursor row in
    /// `SNAPSHOT_PROGRESS` inside the discharging grant's transaction. Returns how many cursor
    /// rows were modified.
    pub(crate) fn remove_discharged_records_from_cursors_in_txn(
        txn: &crate::capture::Txn,
        discharged: &[u64],
    ) -> Result<usize> {
        if discharged.is_empty() {
            return Ok(0);
        }
        let mut table = txn.open_table(tables::SNAPSHOT_PROGRESS)?;
        let mut updates: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for row in table.iter()? {
            let (key, value) = row?;
            let Ok(mut progress) =
                serde_json::from_slice::<crate::snapshot::SnapshotProgress>(value.value())
            else {
                continue;
            };
            let before = progress.live_reasons().register_record_ids.len();
            progress.live_reasons_mut().register_record_ids.retain(|id| !discharged.contains(id));
            if progress.live_reasons().register_record_ids.len() != before {
                updates.push((key.value().to_vec(), serde_json::to_vec(&progress)?));
            }
        }
        let count = updates.len();
        for (key, value) in updates {
            table.insert(key.as_slice(), value.as_slice())?;
        }
        Ok(count)
    }

    /// How many entries this node holds as state rather than as history
    /// (ADR-160). Not zero on a settled node in general -- see the note on
    /// `OPLOG_HELD` for the two cases that leave marks behind a completed
    /// transfer.
    #[cfg(test)]
    pub(crate) fn held_len(&self) -> Result<usize> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(tables::OPLOG_HELD)?.iter()?.count())
    }

    /// How many entries this node holds as state (ADR-160), for the
    /// `kimmy_sync_held_marks` gauge.
    ///
    /// The count redb keeps in the table's root, read without visiting a row,
    /// so a scrape costs the same however many marks a member holds. Not
    /// split by origin: that would be a walk of the table on every scrape.
    pub fn held_marks(&self) -> Result<u64> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(tables::OPLOG_HELD)?.len()?)
    }

    /// Entries in the oplog now, for the `kimmy_oplog_entries` gauge: the
    /// count redb keeps in the table's root, read without visiting a row.
    pub fn oplog_entries(&self) -> Result<u64> {
        let txn = self.db.begin_read()?;
        Ok(txn.open_table(tables::OPLOG)?.len()?)
    }

    /// What the walk that last verified the version vector found, when the
    /// record counts: the open skips the walk while it does
    /// (`crate::verified`). One `get`.
    pub fn version_vector_verified(&self) -> Result<Option<crate::verified::VerifiedWalk>> {
        crate::verified::read_db(&self.db, Self::current_schema(&self.db)?)
    }

    /// Drop the state marks (ADR-160) on every entry `granted` now covers.
    /// -> whether anything was released.
    ///
    /// A snapshot document is held out of the position because the node cannot
    /// serve a contiguous window containing it. The grant is precisely the
    /// statement that it now can: the sender served this node a vector it
    /// stands behind, and every stamp at or below it is covered however the
    /// document arrived. So the mark has done its job and must go, in the same
    /// transaction that adopts the coverage.
    ///
    /// It matters more than it looks, and not for the obvious reason: a stale
    /// mark cannot lower a vector that already covers the stamp, because the
    /// open-time rebuild merges and never lowers. What it can do is withhold a
    /// raise in the one case the rebuild exists for — a stored vector lost or
    /// disagreeing with the oplog (ADR-054's repair). A node repaired in that
    /// state with marks still on covered entries would come back under-claiming
    /// what it can serve, permanently. Releasing them here is what keeps the
    /// rebuild able to re-derive the coverage it is there to re-derive.
    ///
    /// The table is NOT bounded by "a snapshot in flight" -- see the note on
    /// `OPLOG_HELD` -- so the covered keys are gathered and removed a batch at
    /// a time, resuming after the last key examined. Gathering them all first
    /// would put an allocation proportional to a repaired collection inside
    /// the final page's write transaction.
    ///
    /// **Not redb's `retain`**, which this used to be: on a snapshot's final
    /// page releasing 19,968 marks it grew the file from 17 to 145 MiB inside
    /// the transaction, while every page before it grew nothing. See
    /// `index::clear_index_entries` for what `retain` costs.
    fn release_held_under(txn: &WriteTxn<'_>, granted: &kimmy_core::VersionVector) -> Result<bool> {
        use std::ops::Bound;
        let mut released = false;
        let mut after: Option<Vec<u8>> = None;
        loop {
            // reopened for each batch: a record entered below opens the tables of the register's answer, among them this one
            let mut held = txn.open_table(tables::OPLOG_HELD)?;
            let mut covered: Vec<Vec<u8>> = Vec::new();
            let mut last = None;
            let mut exhausted = true;
            {
                let from = match &after {
                    Some(key) => Bound::Excluded(key.as_slice()),
                    None => Bound::Unbounded,
                };
                for row in held.range((from, Bound::Unbounded))? {
                    let (key, _) = row?;
                    let key = key.value();
                    last = Some(key.to_vec());
                    // A key this build cannot read is kept. Dropping it would
                    // silently raise the position over whatever it named.
                    let Ok(stamp) = codec::decode_oplog_key(key) else {
                        continue;
                    };
                    // `get` answers `Hlc::ZERO` for an origin the grant does
                    // not mention, so such an entry is covered only if its own
                    // stamp is ZERO — which no real entry's is, since
                    // `HlcClock::tick` never mints one. An unmentioned origin
                    // therefore keeps its marks, which is the conservative
                    // half.
                    if stamp.hlc <= granted.get(stamp.origin()) {
                        covered.push(key.to_vec());
                        if covered.len() == crate::index::CLEAR_BATCH {
                            exhausted = false;
                            break;
                        }
                    }
                }
            }
            for key in &covered {
                held.remove(key.as_slice())?;
            }
            drop(held);
            // A binding among them that was only information takes effect in this transaction (build item (a)).
            let stamps: Vec<Stamp> =
                covered.iter().filter_map(|key| codec::decode_oplog_key(key).ok()).collect();
            // A binding or drop among them that was only information took effect: note its effect so the settle pass buries what it
            // supersedes and counts any swap it made visible.
            for (db, logical, released) in crate::register::release_covered(txn, &stamps)? {
                txn.note_register_effect(&db, &logical, released);
            }
            // Each entry is read once: a held database drop that had no `REGISTER_INFO` row when it arrived (e.g. `Position::Hold`
            // before a stage in that database arrived) must still settle every swapped name in its database once released, and a swap's
            // loss record that was only information enters this member's state once the marks are released, as one a window releases
            // does (ADR-272, decisions 3 and 8).
            let mut records: Vec<OplogEntry> = Vec::new();
            if !covered.is_empty() {
                let oplog = txn.open_table(tables::OPLOG)?;
                for key in &covered {
                    let Some(raw) = oplog.get(key.as_slice())? else { continue };
                    let Ok(entry) = codec::decode_oplog_entry(key.as_slice(), raw.value()) else {
                        continue;
                    };
                    match entry.kind {
                        OpKind::OutLossRecord => records.push(entry),
                        OpKind::DropCollection => {
                            if let Some(body) = &entry.body
                                && let Ok(target) =
                                    bson::deserialize_from_slice::<kimmy_core::CollectionRef>(body)
                                && target.name == kimmy_core::DATABASE_DROP_NAME
                            {
                                crate::ended_marks::note_id(kimmy_core::database_drop_id(
                                    &target.db,
                                ));
                            }
                        }
                        _ => {}
                    }
                }
            }
            for entry in &records {
                crate::out_loss::enter_in_txn(txn, &crate::out_loss::Record::of_entry(entry)?)?;
            }
            released |= !covered.is_empty();
            if exhausted {
                break;
            }
            after = last;
        }
        Ok(released)
    }

    /// The highest `Hlc` retention has removed from the oplog.
    ///
    /// [`Hlc::ZERO`] when nothing has ever been collected, which reads
    /// naturally: every peer is at or above it, so every peer can be served
    /// incrementally.
    pub fn oplog_collected_through(&self) -> Result<Hlc> {
        Self::read_collected_through(&self.db)
    }

    fn read_collected_through(db: &Database) -> Result<Hlc> {
        let txn = db.begin_read()?;
        let meta = txn.open_table(tables::META)?;
        match meta.get(tables::META_OPLOG_COLLECTED_THROUGH)? {
            Some(raw) => Ok(codec::decode_oplog_key(raw.value())?.hlc),
            None => Ok(Hlc::ZERO),
        }
    }

    /// Per origin, the highest `Hlc` retention has removed from the oplog.
    ///
    /// [`Self::oplog_collected_through`] split by origin, and the record a
    /// peer's coverage is compared against to decide whether it lacks
    /// anything this node can no longer serve: `theirs.get(origin)` below
    /// this vector's entry for that origin means at least one collected
    /// entry is missing there; at or above it, nothing of that origin has
    /// been removed that the peer does not hold. An origin absent from the
    /// vector has had nothing collected — which reads as [`Hlc::ZERO`], the
    /// same way an empty version vector does.
    pub fn oplog_collected(&self) -> Result<kimmy_core::VersionVector> {
        Self::read_versions(&self.db, tables::OPLOG_COLLECTED)
    }

    /// Raw rows of `META` under [`tables::META_OPLOG_COLLECTED_FIGURE_PREFIX`].
    fn read_collected_figure_rows_in(
        txn: &redb::ReadTransaction,
    ) -> Result<std::collections::BTreeMap<Origin, Hlc>> {
        let meta = txn.open_table(tables::META)?;
        let mut out = std::collections::BTreeMap::new();
        for row in meta.range(
            tables::META_OPLOG_COLLECTED_FIGURE_PREFIX..tables::META_OPLOG_COLLECTED_FIGURE_END,
        )? {
            let (key, value) = row?;
            let origin = key
                .value()
                .strip_prefix(tables::META_OPLOG_COLLECTED_FIGURE_PREFIX)
                .and_then(|origin| origin.parse::<Origin>().ok())
                .ok_or_else(|| {
                    StorageError::Corrupt("an oplog_collected_figure key is not an origin".into())
                })?;
            out.insert(origin, decode_hlc(value.value())?);
        }
        Ok(out)
    }

    /// Per origin, the highest **non-observation (replicated)** `Hlc` retention has removed from
    /// the oplog, read inside `txn`.
    ///
    /// Uses `META`'s `oplog_collected_figure:<origin>` rows (maintained by `gc::remove_oplog_entries`
    /// and seeded at open by `seed_collected_if_untracked`). Any origin present in `OPLOG_COLLECTED`
    /// without a recorded row falls back conservatively to `min(OPLOG_COLLECTED[origin], figure[origin])`.
    pub(crate) fn oplog_collected_figure_in(
        txn: &redb::ReadTransaction,
    ) -> Result<kimmy_core::VersionVector> {
        let recorded = Self::read_collected_figure_rows_in(txn)?;
        let collected = Self::read_versions_in(txn, tables::OPLOG_COLLECTED)?;
        let mut out = kimmy_core::VersionVector::new();
        for (origin, hlc) in &recorded {
            if *hlc > Hlc::ZERO {
                out.insert(*origin, *hlc);
            }
        }
        let mut figure: Option<kimmy_core::VersionVector> = None;
        for (origin, coll_hlc) in collected.iter() {
            if !recorded.contains_key(&origin) {
                let fig = match &figure {
                    Some(fig) => fig,
                    None => figure.insert(Self::figure_vector_in(txn)?),
                };
                let at = coll_hlc.min(fig.get(origin));
                if at > Hlc::ZERO {
                    out.insert(origin, at);
                }
            }
        }
        Ok(out)
    }

    /// [`Self::oplog_collected_figure_in`] in a read of its own.
    pub fn oplog_collected_figure(&self) -> Result<kimmy_core::VersionVector> {
        let txn = self.db.begin_read()?;
        Self::oplog_collected_figure_in(&txn)
    }

    /// Raise `oplog_collected_figure:<origin>` in `meta` to `hlc` (never lowering it).
    pub(crate) fn raise_collected_figure_in_meta(
        meta: &mut crate::capture::Table<&str, &[u8]>,
        origin: Origin,
        hlc: Hlc,
    ) -> Result<()> {
        let key = format!("{}{}", tables::META_OPLOG_COLLECTED_FIGURE_PREFIX, origin);
        let higher = match meta.get(key.as_str())? {
            Some(current) => hlc > decode_hlc(current.value())?,
            None => true,
        };
        if higher {
            meta.insert(key.as_str(), hlc.to_bytes().as_slice())?;
        }
        Ok(())
    }

    /// Record `oplog_collected_figure:<origin> = Hlc::ZERO` when absent, marking that retention
    /// has collected only local observations (no replicated entries) for `origin`.
    pub(crate) fn note_collected_observation_only_in_meta(
        meta: &mut crate::capture::Table<&str, &[u8]>,
        origin: Origin,
    ) -> Result<()> {
        let key = format!("{}{}", tables::META_OPLOG_COLLECTED_FIGURE_PREFIX, origin);
        if meta.get(key.as_str())?.is_none() {
            meta.insert(key.as_str(), Hlc::ZERO.to_bytes().as_slice())?;
        }
        Ok(())
    }

    /// Give every held origin the coarse horizon when the per-origin record
    /// cannot vouch for what was collected.
    ///
    /// The per-origin table is written by the same retention pass that moves
    /// the coarse horizon, so on a database only this build has collected
    /// from, the highest entry in the table *is* the horizon. A horizon above
    /// the table — a database an earlier build collected from, or one an
    /// earlier build ran against between two runs of this one — means
    /// entries were removed that the table never saw, from origins it cannot
    /// name. Every origin the node holds is raised to the horizon then, which
    /// is exactly the coarse answer the horizon alone gave: a peer whose
    /// coverage of any origin sits below it is told it is beyond it. Above
    /// that point the record is exact, so the seeding costs nothing that was
    /// not already being paid, and the cost ends once every origin has
    /// written again and been collected once more.
    ///
    /// Only raises, like every other movement of a version table. Origins
    /// the node learns of later need no seeding: nothing of theirs was held
    /// here to collect before they were known.
    pub(crate) fn seed_collected_if_untracked(db: &Database) -> Result<()> {
        let horizon = Self::read_collected_through(db)?;
        let mut collected = Self::read_versions(db, tables::OPLOG_COLLECTED)?;
        let needs_collected_seed = horizon > Hlc::ZERO
            && !collected.iter().map(|(_, hlc)| hlc).max().is_some_and(|max| max >= horizon);

        let (recorded_figure, figure) = {
            let rtxn = db.begin_read()?;
            (Self::read_collected_figure_rows_in(&rtxn)?, Self::figure_vector_in(&rtxn)?)
        };

        let held = if needs_collected_seed {
            Self::read_versions(db, tables::OPLOG_VERSIONS)?
        } else {
            kimmy_core::VersionVector::new()
        };
        if needs_collected_seed {
            for (node, _) in held.iter() {
                if collected.get(node) < horizon {
                    collected.insert(node, horizon);
                }
            }
        }
        let missing_figure: Vec<(Origin, Hlc)> = collected
            .iter()
            .filter(|(origin, _)| !recorded_figure.contains_key(origin))
            .map(|(origin, coll_hlc)| (origin, coll_hlc.min(figure.get(origin))))
            .collect();

        if !needs_collected_seed && missing_figure.is_empty() {
            return Ok(());
        }

        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        let mut seeded = 0usize;
        {
            if needs_collected_seed {
                let mut table = txn.open_table(tables::OPLOG_COLLECTED)?;
                for (node, _) in held.iter() {
                    let current = match table.get(node.to_bytes().as_slice())? {
                        Some(raw) => decode_hlc(raw.value())?,
                        None => Hlc::ZERO,
                    };
                    if current < horizon {
                        table.insert(node.to_bytes().as_slice(), horizon.to_bytes().as_slice())?;
                        seeded += 1;
                    }
                }
            }
            if !missing_figure.is_empty() {
                let mut meta = txn.open_table(tables::META)?;
                for (origin, hlc) in &missing_figure {
                    let key = format!("{}{}", tables::META_OPLOG_COLLECTED_FIGURE_PREFIX, origin);
                    if meta.get(key.as_str())?.is_none() {
                        meta.insert(key.as_str(), hlc.to_bytes().as_slice())?;
                    }
                }
            }
        }
        txn.commit()?;

        if seeded > 0 {
            info!(
                origins = seeded,
                horizon = %horizon,
                "seeded the per-origin retention record from the coarse horizon"
            );
        }
        Ok(())
    }

    /// The oldest stamp still in the oplog, if any.
    ///
    /// A peer asking from a point below this cannot be served incrementally:
    /// the history it is missing has been collected.
    pub fn oldest_retained(&self) -> Result<Option<Stamp>> {
        let txn = self.db.begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        match oplog.first()? {
            Some((key, _)) => Ok(Some(codec::decode_oplog_key(key.value())?)),
            None => Ok(None),
        }
    }

    /// What this node holds, summarized per originating node.
    ///
    /// The half of anti-entropy a peer needs in order to work out what to send. Of flushed commits only, as every
    /// vector this member is known by to its peers is (ADR-303).
    pub fn version_vector(&self) -> Result<kimmy_core::VersionVector> {
        Self::read_versions_in(&*self.consumer_read()?, tables::OPLOG_VERSIONS)
    }

    /// What this node has **processed**, per origin — appended or not.
    ///
    /// This is what "am I behind a peer" and "how far behind" must be asked
    /// against. [`Self::version_vector`] answers a different question — what
    /// this node can *serve* — and is what a peer receives. Conflating them
    /// made every cluster re-request the same entries forever (ADR-054).
    pub fn witnessed_vector(&self) -> Result<kimmy_core::VersionVector> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(FailPoint::WitnessedRead)?;
        Self::read_versions_in(&*self.consumer_read()?, tables::OPLOG_WITNESSED)
    }

    /// Make the next `times` calls at `point` answer an I/O error, as a full disk would
    /// (a test hook).
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn fail_next_for_test(&self, point: FailPoint, times: usize) {
        self.armed_faults.lock().extend(std::iter::repeat_n(point, times));
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub(crate) fn fail_if_armed(&self, point: FailPoint) -> Result<()> {
        let mut armed = self.armed_faults.lock();
        let Some(at) = armed.iter().position(|held| *held == point) else { return Ok(()) };
        armed.remove(at);
        Err(StorageError::Io(std::io::Error::new(std::io::ErrorKind::StorageFull, ARMED_FAULT)))
    }

    /// This node's side of a divergence count probe (ADR-168): the witnessed
    /// vector, and the live count of collection `id`, read in **one** read
    /// transaction.
    ///
    /// The gate judges the count against the vector, and it is sound only
    /// while the vector cannot name an entry the count missed. Read as two
    /// calls, that held because the caller read the vector first, an order
    /// kept by a comment. Read from one snapshot, the two describe the same
    /// state and there is no order to keep. The count is `None` when this node
    /// holds no collection under `id`, as [`Self::count_by_id`] answers.
    ///
    /// A walk of the collection's records, so a caller on the async runtime
    /// runs it under [`blocking`] (ADR-153).
    pub fn count_probe_reading(
        &self,
        id: CollectionId,
    ) -> Result<(kimmy_core::VersionVector, Option<u64>)> {
        let txn = self.db.begin_read()?;
        let witnessed = Self::read_versions_in(&txn, tables::OPLOG_WITNESSED)?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let mut held = false;
        for row in collections.iter()? {
            let (_, value) = row?;
            let meta: CollectionMeta = serde_json::from_slice(value.value())?;
            if meta.id == id {
                held = true;
                break;
            }
        }
        if !held {
            return Ok((witnessed, None));
        }
        Ok((witnessed, Some(crate::live_count::live_count(&txn, id)?)))
    }

    /// The live documents of collection `id`, counted in `txn` by walking each
    /// record's header (`codec::doc_record_is_live`).
    ///
    /// What the kept count (ADR-174) is checked against. The probe no longer
    /// walks: it reads `live_count::live_count`.
    #[cfg(test)]
    pub(crate) fn live_count_in(txn: &redb::ReadTransaction, id: CollectionId) -> Result<u64> {
        let docs = txn.open_table(tables::DOCS)?;
        let mut count = 0u64;
        for row in docs.range(doc_range(id))? {
            let (_, value) = row?;
            if codec::doc_record_is_live(value.value())? {
                count += 1;
            }
        }
        Ok(count)
    }

    /// Raise the witnessed vector to cover a whole batch, in one transaction.
    ///
    /// Only ever raises, like every other movement of a version vector: a
    /// lowering would send the node back to asking for history it has already
    /// processed.
    pub fn absorb_witnessed(&self, seen: &kimmy_core::VersionVector) -> Result<()> {
        if seen.is_empty() {
            return Ok(());
        }
        let txn = self.begin_write(WriterHolder::Replication)?;
        Self::absorb_witnessed_in_txn(&txn, seen)?;
        txn.commit()?;
        Ok(())
    }

    /// [`Self::absorb_witnessed`] inside a transaction the caller owns.
    ///
    /// A sync batch raises its witnessed vector in the same transaction that
    /// holds the batch's last run of documents, so a DDL-free batch is one
    /// commit rather than one plus one (ADR-119). Same rule as the wrapper:
    /// an origin only ever moves up.
    ///
    /// Purely a raise: whether any of it was *this batch's own* progress on
    /// an origin other than this node's current one is `SyncOutcome::coverage_raised`'s
    /// question, answered separately by comparing this batch's own witnessed
    /// vector against `mine` — not by anything this function returns.
    pub(crate) fn absorb_witnessed_in_txn(
        txn: &crate::capture::Txn,
        seen: &kimmy_core::VersionVector,
    ) -> Result<()> {
        for (origin, hlc) in seen.iter() {
            raise_origin_version(txn, tables::OPLOG_WITNESSED, origin, hlc)?;
        }
        Ok(())
    }

    /// Record that a stamp has been processed, whatever came of it.
    ///
    /// Durable, unlike [`Self::witness`], which only nudges the in-memory
    /// clock: a hole that survived a restart would restart the re-sync loop
    /// with it.
    pub fn witness_processed(&self, stamp: &Stamp) -> Result<()> {
        self.witness(stamp);
        let txn = self.begin_write(WriterHolder::Replication)?;
        raise_version(&txn, tables::OPLOG_WITNESSED, stamp)?;
        txn.commit()?;
        Ok(())
    }

    /// Where the logical clock resumes: the highest stamp this store has seen, which is
    /// the oplog's tail **or** a stamp a version vector names.
    ///
    /// The oplog alone is not enough. A completed snapshot raises both vectors over
    /// everything its sender covered (ADR-152), stamps of changes it applied as state
    /// (a vector configuration's, ADR-226) among them, and those have no entry here;
    /// the clock had folded them in while the process ran (`witness`), and a restart
    /// that resumed from the oplog tail alone would mint the next change below one
    /// already standing.
    ///
    /// **And the removal records'** times (`crate::vector_removal`): a removal has no entry, and its record is minted after the
    /// last row of its transaction, so the record's time is the highest stamp the removal left.
    ///
    /// **And the rewinds' records.** A rewind removes every entry above its target and
    /// lowers both vectors to it (ADR-243), so neither the tail nor a vector names what
    /// it discarded. A member whose clock led its wall clock would otherwise resume
    /// below it: its next writes stamped inside the discarded range, where a stamp
    /// can be the very stamp of a discarded entry.
    fn resume_hlc(db: &Database) -> Result<Hlc> {
        let tail = Self::last_oplog_hlc(db)?;
        let named = [tables::OPLOG_VERSIONS, tables::OPLOG_WITNESSED]
            .into_iter()
            .map(|table| Self::read_versions(db, table))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flat_map(|versions| versions.iter().map(|(_, hlc)| hlc).collect::<Vec<_>>())
            .max()
            .unwrap_or(Hlc::ZERO);
        Ok(tail
            .max(named)
            .max(Self::metadata_high_water(db)?)
            .max(crate::vector_removal::newest_time(db)?)
            .max(crate::rewind::rewound_high_water(db)?))
    }

    /// The highest stamp the stored metadata carries: each collection's `created`,
    /// incarnation floor, vector- and validator-change stamps, indexes' creation stamps and the times of its mark, and
    /// the collection and index drop tombstones.
    ///
    /// A snapshot restores these with its sender's stamps and folds them into the
    /// clock as it goes, but they have no entry in this oplog, and the vectors that
    /// would name them are raised only when a whole-database snapshot completes. A
    /// scoped restore grants none, so a restart soon after one would resume the
    /// clock below a floor or a tombstone this member holds, and its next write would
    /// be judged history by every peer (ADR-233). O(collections + tombstones), read
    /// once at open beside the oplog tail.
    fn metadata_high_water(db: &Database) -> Result<Hlc> {
        let txn = db.begin_read()?;
        let mut high = Hlc::ZERO;
        if let Ok(collections) = txn.open_table(tables::COLLECTIONS) {
            for row in collections.iter()? {
                let (_, value) = row?;
                // An unreadable row is not this function's to refuse the open for.
                let Ok(meta) = serde_json::from_slice::<CollectionMeta>(value.value()) else {
                    continue;
                };
                high = high.max(meta.created);
                high = high.max(meta.floor_in_force().unwrap_or(Hlc::ZERO));
                high = high.max(meta.vector_changed.map_or(Hlc::ZERO, |stamp| stamp.hlc));
                high = high.max(meta.validator_changed.map_or(Hlc::ZERO, |stamp| stamp.hlc));
                // The mark's times have no entry either, and a new chain's `opened` must be minted above them:
                // a clock resumed below its own mark would refuse that chain's tokens.
                high = high.max(meta.mark.latest().unwrap_or(Hlc::ZERO));
                high = high.max(meta.mark.webhook.unwrap_or(Hlc::ZERO));
                for index in &meta.indexes {
                    high = high.max(index.created.map_or(Hlc::ZERO, |stamp| stamp.hlc));
                }
            }
        }
        high = high.max(crate::ended_marks::high_water(&txn)?);
        if let Ok(dropped) = txn.open_table(tables::INDEXES_DROPPED) {
            for row in dropped.iter()? {
                let (_, value) = row?;
                if let Ok(stamp) = codec::decode_oplog_key(value.value()) {
                    high = high.max(stamp.hlc);
                }
            }
        }
        Ok(high)
    }

    /// The highest stamp in the oplog, used to resume the logical clock.
    ///
    /// Without this, a restart would mint stamps below ones already written,
    /// and a document updated after the restart could lose to its own older
    /// version under last-writer-wins.
    fn last_oplog_hlc(db: &Database) -> Result<Hlc> {
        let txn = db.begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        match oplog.last()? {
            Some((key, _)) => Ok(codec::decode_oplog_key(key.value())?.hlc),
            None => Ok(Hlc::ZERO),
        }
    }

    /// Where a replay of this node's own origin asks a peer from (ADR-202), read
    /// when the store was opened, before this run's first write: the position
    /// under the current epoch once anything was written under it; before that,
    /// the lowest position under this node's earlier epochs, or, with none, the
    /// epoch's start (`Hlc::ZERO` at the open that minted a new store's first).
    pub fn own_position_at_open(&self) -> Hlc {
        self.own_position_at_open
    }

    /// The repair redb made when this engine opened the store: one, by whether
    /// it kept every commit or rolled back the latest, or none (ADR-204).
    pub fn repairs_at_open(&self) -> RepairsAtOpen {
        self.repairs_at_open
    }

    /// Whether the oplog holds the entry with this stamp, whatever it says.
    pub fn has_oplog_entry(&self, stamp: &Stamp) -> Result<bool> {
        let key = crate::codec::oplog_key(stamp);
        let txn = self.db().begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        Ok(oplog.get(key.as_slice())?.is_some())
    }

    /// A stamp for a change this member makes now, **above** `floor` whatever the clock
    /// says: the standing stamp of the thing it changes. A restart that lost a stamp
    /// the clock had folded in, or a clock set back, would otherwise mint a change
    /// below the one it replaces, and a stamp that moves backwards is a change a
    /// later, older one can overwrite (ADR-226).
    pub(crate) fn next_stamp_above(&self, floor: Option<Stamp>) -> Stamp {
        let stamp = self.next_stamp();
        match floor {
            Some(floor) if stamp <= floor => {
                self.witness(&floor);
                self.next_stamp()
            }
            _ => stamp,
        }
    }

    /// Move the local clock past `stamp`, so that a write made from here on is
    /// stamped above it whatever the wall clock says. What a replay of this
    /// node's own origin does with every stamp it reads (ADR-202): after a
    /// rollback the wall clock can sit behind the writes that were lost, and a
    /// new write stamped below one of them would lose to it under
    /// last-writer-wins.
    pub fn advance_clock_past(&self, stamp: &Stamp) {
        self.witness(stamp);
    }

    /// Mint the next stamp for a local write.
    pub(crate) fn next_stamp(&self) -> Stamp {
        let hlc = self.clock.lock().tick(physical_now_ms());
        Stamp::new(hlc, self.node_id, self.epoch)
    }

    /// The wall component of the last time the clock handed out or witnessed: how far this member's logical clock has
    /// gone ([`Engine::clock_lead_ms`]).
    pub fn logical_clock_wall_ms(&self) -> u64 {
        self.clock.lock().last().wall_ms
    }

    /// The last time the clock handed out, for a test that a path mints
    /// nothing.
    #[cfg(test)]
    pub(crate) fn clock_last(&self) -> kimmy_core::Hlc {
        self.clock.lock().last()
    }

    /// Fold a stamp observed from a peer into the local clock.
    pub(crate) fn witness(&self, stamp: &Stamp) {
        self.clock.lock().witness(stamp.hlc);
    }

    /// [`Self::witness`] for a time that arrives without its origin (a
    /// collection's `created` on a snapshot page).
    pub(crate) fn witness_hlc(&self, hlc: kimmy_core::Hlc) {
        self.clock.lock().witness(hlc);
    }

    pub(crate) fn db(&self) -> &Database {
        &self.db
    }

    /// Whether the expiry pass holds the writer now, for a test that asks where a check was made.
    #[cfg(test)]
    pub(crate) fn writer_held_by_expiry(&self) -> bool {
        self.writer_hold.reading().is_some_and(|hold| hold.holder == WriterHolder::Expiry)
    }

    /// Whether the rows of each commit are recorded ([`crate::capture`]). Nothing reads the record yet, so this is
    /// `false` in every build that ships.
    pub(crate) fn records_commits(&self) -> bool {
        self.records_commits.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Record the rows of each commit from here on, or stop.
    #[cfg(test)]
    pub(crate) fn record_commits(&self, record: bool) {
        self.records_commits.store(record, std::sync::atomic::Ordering::Relaxed);
    }

    /// Check what each commit records from here on, and keep the differences for [`Self::capture_check`].
    #[cfg(test)]
    pub(crate) fn check_captures(&mut self) {
        self.capture_check = Some(crate::capture::equivalence::Check::new(false));
        self.record_commits(true);
    }

    #[cfg(test)]
    pub(crate) fn capture_check(&self) -> &crate::capture::equivalence::Check {
        self.capture_check.as_ref().expect("this test checks captures")
    }

    pub(crate) fn recorded(&self, txn: redb::WriteTransaction) -> crate::capture::Txn {
        match self.records_commits() {
            true => crate::capture::Txn::recording(txn, crate::capture::recorder::Recorder::new()),
            false => crate::capture::Txn::new(txn),
        }
    }

    /// The check of what a commit recorded, if this engine makes one ([`crate::capture::equivalence`]).
    #[cfg(any(test, feature = "test-hooks"))]
    fn landing(
        &self,
        captured: Option<crate::capture::Captured>,
        begun_at: &'static std::panic::Location<'static>,
    ) -> Option<crate::capture::equivalence::Landing<'_>> {
        Some(self.capture_check.as_ref()?.landing(&self.db, captured?, begun_at))
    }

    /// Begin a counted write transaction, held as `holder`.
    ///
    /// Every write an open engine performs goes through here rather than
    /// through [`Database::begin_write`] directly, so that [`Engine::commits`]
    /// counts the engine's durable commits rather than the paths somebody
    /// remembered to instrument — `commits_are_counted_at_one_chokepoint`
    /// fails if a new one appears. The three commits that legitimately do not
    /// pass through here all happen where there is no `Engine` yet to count
    /// them: opening the database, migrating it, and restoring a backup into a
    /// fresh file.
    ///
    /// `holder` is a parameter rather than something read from the ambient
    /// span, so that a new write path cannot be added without naming what it
    /// is: the attribution is a compile error to omit, which is the only way
    /// it stays complete (ADR-159).
    #[cfg_attr(any(test, feature = "test-hooks"), track_caller)]
    pub(crate) fn begin_write(&self, holder: WriterHolder) -> Result<WriteTxn<'_>> {
        self.begin_write_as(holder, Continuing::No)
    }

    /// Begin a write transaction on behalf of [`crate::combiner::WriteCombiner`]'s leader.
    /// Honors `write_wait_budget()` without double-counting `active_writers`.
    #[cfg_attr(any(test, feature = "test-hooks"), track_caller)]
    pub(crate) fn begin_write_for_combiner(&self, holder: WriterHolder) -> Result<WriteTxn<'_>> {
        self.begin_write_as(holder, Continuing::Combiner)
    }

    /// Begin a later transaction of a request that has already committed one
    /// (ADR-192).
    ///
    /// It waits for the writer with no budget, as the background writers do:
    /// giving up now would leave the request half done and answered as if
    /// nothing had happened. A plain `lock()` rather than a timed wait in
    /// slices, because a timed-out waiter rejoins the queue at its tail and
    /// can be passed over indefinitely. Once it holds the writer it checks
    /// [`Self::is_stopping`], and refuses with [`StorageError::Stopping`],
    /// having written nothing, if the node is past its drain deadline.
    #[cfg_attr(any(test, feature = "test-hooks"), track_caller)]
    pub(crate) fn begin_write_continuing(&self, holder: WriterHolder) -> Result<WriteTxn<'_>> {
        self.begin_write_as(holder, Continuing::Yes)
    }

    #[cfg_attr(any(test, feature = "test-hooks"), track_caller)]
    pub(crate) fn begin_write_as(
        &self,
        holder: WriterHolder,
        continuing: Continuing,
    ) -> Result<WriteTxn<'_>> {
        #[cfg(any(test, feature = "test-hooks"))]
        if continuing == Continuing::Yes {
            let hook = self.continuing_hook.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let budget = match continuing {
            Continuing::No | Continuing::Combiner => write_wait_budget(),
            Continuing::Yes => None,
        };
        #[cfg(test)]
        writer_seam::reached();
        let waited_from = std::time::Instant::now();
        // Waiting for the writer is the other blocking step. The queue is
        // this engine's gate (ADR-151), which a caller can wait at for a
        // bounded time; redb's own lock behind it is then uncontended.
        // The class's phase is `WriterGate` for the wait, and its age is
        // re-stamped after (ADR-213): a legitimate long hold elsewhere is not a
        // stall of the class waiting behind it.
        // Track active/queued write transactions BEFORE locking the gate so a
        // coalescer leader sees queued writers, and declare the guard before
        // `gate` so any early return drops `gate` before decrementing (ADR-291).
        // Combiner leaders already hold an `ActiveWriterGuard` from enqueue.
        let active_writer = if continuing == Continuing::Combiner {
            None
        } else {
            Some(self.enter_active_writer())
        };
        let gate = crate::class_step::around_gate(|| {
            blocking(|| match budget {
                Some(budget) => self.writer_gate.try_lock_for(budget),
                None => Some(self.writer_gate.lock()),
            })
        });
        let waited = waited_from.elapsed();
        self.record_writer_wait(waited);
        meter_writer_wait(waited);
        let Some(gate) = gate else {
            self.writer_wait_timeouts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            warn!(
                waited_ms = waited.as_millis() as u64,
                caller = holder.label(),
                "a write gave up waiting for the single writer; another transaction held it \
                 for the whole wait"
            );
            return Err(StorageError::WriterBusy { waited });
        };
        if self.writes_closed.load(std::sync::atomic::Ordering::SeqCst) {
            drop(gate);
            let reason = self.stop_reason().unwrap_or(crate::StopReason::DrainDeadline);
            return Err(StorageError::Stopping(reason));
        }
        // A halted host begins no transaction (ADR-274): read under the gate, so a writer that
        // queued before the halt took the gate finds the flag the halt set first.
        if self.halted_flag.load(std::sync::atomic::Ordering::SeqCst) {
            drop(gate);
            return Err(self.halted_refusal());
        }
        if continuing == Continuing::Yes
            && let Some(reason) = self.stop_reason()
        {
            drop(gate);
            return Err(StorageError::Stopping(reason));
        }
        let mut txn = self.recorded(blocking(|| self.db.begin_write())?);
        // Counted here rather than at any one caller, so the guard that a
        // window of documents already held opens no write transaction is an
        // allowlist: a new replication write path is counted by existing here,
        // not by remembering to call something.
        #[cfg(test)]
        if holder == WriterHolder::Replication {
            crate::sync::race_hooks::replication_write_opened();
        }
        let coalesced = self.coalescer.lock().is_some();
        if coalesced {
            // No persistent savepoints exist in this engine, so the one
            // reason redb refuses a reduced durability cannot apply.
            txn.set_durability(redb::Durability::None)
                .expect("no persistent savepoint was touched in a fresh transaction");
        }
        self.writer_hold.publish(holder);
        self.flushed_reads.held_by_this_thread(true);
        // a writer begins with no life burial noted: one a transaction that did not commit left is not this one's
        crate::register::forget_life_burials();
        crate::ended_marks::forget_noted();
        Ok(WriteTxn {
            txn: Some(txn),
            engine: self,
            coalesced,
            combined_ops: None,
            gate: Some(gate),
            active_writer,
            held_from: std::time::Instant::now(),
            meter: Some(crate::hold_meter::Scope::hold()),
            commit_from: None,
            counted_at: None,
            holder,
            replicated_vector_rows: Default::default(),
            replicated_vector_chunks: Default::default(),
            vector_generation_bumps: Default::default(),
            states_written: Default::default(),
            aside_rows: std::sync::atomic::AtomicI64::new(0),
            aside_docs_rows: std::sync::atomic::AtomicI64::new(0),
            aside_touched: std::sync::atomic::AtomicBool::new(false),
            aside_outcomes: Default::default(),
            vector_removals: Default::default(),
            state_applied: Default::default(),
            for_webhooks_noted: Default::default(),
            witnessed_before: Default::default(),
            live_counts: Default::default(),
            loss_minted: Default::default(),
            out_loss_minted: std::sync::atomic::AtomicU64::new(0),
            out_loss_dropped: std::array::from_fn(|_| std::sync::atomic::AtomicU64::new(0)),
            flush_owed: std::sync::atomic::AtomicBool::new(false),
            out_loss_written: Default::default(),
            collection_replaced_written: Default::default(),
            burials: Default::default(),
            swaps: Default::default(),
            joined: Default::default(),
            took_effect: Default::default(),
            settled_changed: std::sync::atomic::AtomicBool::new(false),
            settled_a_name: std::sync::atomic::AtomicBool::new(false),
            hold_purge: std::sync::atomic::AtomicBool::new(false),
            collections_written: Default::default(),
            collections_removed: Default::default(),
            unbound_stages_touched: Default::default(),
            append_only_replicated_mutations: std::sync::atomic::AtomicU64::new(0),
            mutated: std::sync::atomic::AtomicBool::new(false),
            show_early: false,
            not_only_documents: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-hooks"))]
            begun_at: std::panic::Location::caller(),
        })
    }

    /// Writers active or queued.
    #[cfg(test)]
    pub(crate) fn active_writers_for_test(&self) -> usize {
        self.active_writers.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The records the side holds, as the last commit left them (`crate::vector_aside`).
    pub(crate) fn aside_rows(&self) -> u64 {
        u64::try_from(self.aside_rows.load(std::sync::atomic::Ordering::Relaxed)).unwrap_or(0)
    }

    /// The durability class this engine commits under (ADR-088).
    pub fn durability(&self) -> DurabilityClass {
        if self.coalescer.lock().is_some() {
            DurabilityClass::Coalesced
        } else {
            DurabilityClass::Durable
        }
    }

    /// Choose how commits become durable. `window` is the maximum coalescing
    /// wait cap under contention and is ignored for `Durable` (ADR-088,
    /// ADR-291). Set once at startup; switching while writes are in flight is
    /// safe but pointless. Each transaction reads the class when it opens, and
    /// a committer whose barrier has been replaced flushes for itself. A leader
    /// of the old barrier records what its flush covered only on the barrier it
    /// read that coverage from.
    pub fn set_durability(&self, class: DurabilityClass, window: std::time::Duration) {
        let mut coalescer = self.coalescer.lock();
        *coalescer = match class {
            DurabilityClass::Durable => None,
            DurabilityClass::Coalesced => Some(Coalescer::new(window)),
        };
        self.combiner_enabled
            .store(class == DurabilityClass::Coalesced, std::sync::atomic::Ordering::Release);
        drop(coalescer);
        self.combiner.set_window(match class {
            DurabilityClass::Durable => None,
            DurabilityClass::Coalesced => Some(window),
        });
        self.coalesce_woken.notify_all();
    }

    /// Test-only helper: install a `Coalesced` barrier whose leader always
    /// waits out the full `window` even when `active_writers == 0` (pre-ADR-291
    /// behavior), for deterministic barrier-race tests.
    #[doc(hidden)]
    pub fn set_durability_fixed_window(&self, window: std::time::Duration) {
        let mut coalescer = self.coalescer.lock();
        *coalescer = Some(Coalescer::new_fixed_window(window));
        self.combiner_enabled.store(false, std::sync::atomic::Ordering::Release);
        drop(coalescer);
        self.combiner.set_window(None);
        self.coalesce_woken.notify_all();
    }

    /// Times the disk was asked to make something durable: one per commit
    /// under `durable`, one per barrier flush under `coalesced`.
    pub fn fsyncs(&self) -> u64 {
        self.fsyncs.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Commits made durable by a shared barrier flush rather than their own
    /// fsync (ADR-088). Zero under `durable`.
    pub fn grouped_commits(&self) -> u64 {
        self.grouped_commits.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A ticket for a commit that has just landed, taken while its
    /// transaction still holds the writer; `None` if the class is no longer
    /// `coalesced`.
    fn issue_ticket(&self) -> Option<Ticket> {
        let mut guard = self.coalescer.lock();
        let c = guard.as_mut()?;
        c.issued += 1;
        Some(Ticket { generation: c.generation, number: c.issued })
    }

    /// Wait until a barrier flush that started after this commit has landed,
    /// running the flush if nobody else is.
    ///
    /// **A failed flush** is final for every ticket it covered, unless a
    /// later flush succeeded over them, which is checked first: such a flush
    /// did sync their pages, so success is then the true answer. Otherwise
    /// those committers get its error and do not try again: their pages were
    /// written before a flush that failed, so whether they reached the disk is
    /// not known. A ticket it did not cover — a commit that landed after the
    /// failed flush took the writer — is not failed by it: that commit's
    /// durability is decided by a flush of its own, which this waiter runs or
    /// joins. Under redb a failed flush is an I/O error, which latches every
    /// later operation to `PreviousIo`, so no later flush can in fact succeed
    /// in the same process; the rule does not depend on that, and a success
    /// here is never a wrong answer.
    fn wait_for_flush(&self, ticket: Option<Ticket>) -> std::result::Result<(), redb::CommitError> {
        // Declared before `guard` so that on any unwind while `guard` is held,
        // `guard` drops (releasing `coalescer`) BEFORE `Leading::drop` re-locks it.
        let mut leading: Option<Leading<'_>> = None;
        let mut guard = self.coalescer.lock();
        loop {
            let Some(c) = guard.as_mut() else {
                // The class changed to `durable` between open and commit:
                // nothing will flush for us, so flush ourselves.
                drop(guard);
                return self.flush_now(None).map(|_| ()).map_err(|(_, e)| e);
            };
            let Some(ticket) = ticket.filter(|t| t.generation == c.generation) else {
                // Issued by a barrier since replaced, whose count this one
                // does not share: a flush of our own is the one that covers
                // it.
                drop(guard);
                return self.flush_now(None).map(|_| ()).map_err(|(_, e)| e);
            };
            if c.flushed >= ticket.number {
                return Ok(());
            }
            if let Some((through, error)) = &c.failed
                && *through >= ticket.number
            {
                return Err(flush_failed(error));
            }
            if c.leader_running {
                self.coalesce_woken.wait(&mut guard);
                continue;
            }

            // Leader: wait adaptively until no other writers are active/queued
            // (`active_writers == 0`), the barrier is replaced/closed/halted,
            // or `window` elapses as a latency cap (ADR-291), then flush.
            // Every ticket issued before the flush holds the writer is covered
            // by it, this one included.
            c.leader_running = true;
            let window = c.window;
            let force_full = c.force_full_window;
            let leading_gen = c.generation;
            let _ = leading.insert(Leading { engine: self, generation: leading_gen, done: false });
            let deadline = std::time::Instant::now().checked_add(window);
            loop {
                let still_active_barrier = guard
                    .as_ref()
                    .is_some_and(|c| c.generation == leading_gen && c.flushed < ticket.number);
                if !still_active_barrier
                    || self.writes_closed.load(std::sync::atomic::Ordering::SeqCst)
                    || self.halted_flag.load(std::sync::atomic::Ordering::SeqCst)
                {
                    break;
                }
                if !force_full
                    && self.active_writers.load(std::sync::atomic::Ordering::Acquire) == 0
                {
                    break;
                }
                if let Some(d) = deadline {
                    if self.coalesce_woken.wait_until(&mut guard, d).timed_out() {
                        break;
                    }
                } else {
                    self.coalesce_woken.wait(&mut guard);
                }
            }
            // If `set_durability` replaced or cleared our barrier while we
            // waited, disarm `leading` and let the outer loop run a single
            // self-flush instead of flushing once here and again on the next
            // iteration.
            if guard.as_ref().is_none_or(|c| c.generation != leading_gen) {
                if let Some(mut l) = leading.take() {
                    l.done = true;
                }
                continue;
            }
            // If an inline wave-tail commit (or `close_writes` / `halt`)
            // already flushed through our ticket while we waited, release
            // leadership and wake any later waiters instead of opening a
            // redundant barrier flush.
            if let Some(c) = guard.as_mut()
                && c.flushed >= ticket.number
            {
                c.leader_running = false;
                if let Some(mut l) = leading.take() {
                    l.done = true;
                }
                drop(guard);
                self.coalesce_woken.notify_all();
                return Ok(());
            }
            drop(guard);
            let result = self.flush_now(Some(leading_gen));
            #[cfg(test)]
            barrier_hooks::reach(barrier_hooks::Point::FlushedBeforeBookkeeping);
            guard = self.coalescer.lock();
            if let Some(c) = guard.as_mut() {
                // What the flush covered is a count of the barrier it was read
                // from, and means nothing to another: a barrier installed
                // since by `set_durability` numbers its tickets from 1 again.
                let (coverage, failure) = match &result {
                    Ok(coverage) => (coverage, None),
                    Err((coverage, e)) => (coverage, Some(e)),
                };
                if coverage.generation == Some(c.generation) {
                    match failure {
                        None => c.flushed = c.flushed.max(coverage.covered),
                        Some(e) => c.failed = Some((coverage.covered, e.to_string())),
                    }
                }
                if c.generation == leading_gen {
                    c.leader_running = false;
                }
            }
            if let Some(mut l) = leading.take() {
                l.done = true;
            }
            self.coalesce_woken.notify_all();
            #[cfg(test)]
            barrier_hooks::reach(barrier_hooks::Point::AfterBookkeeping);
            if let Err((_, e)) = result {
                return Err(e);
            }
        }
    }

    /// Wait until `flushed` answers yes, for a reader that found a commit visible and not durable
    /// ([`Self::consumer_read`]): at the barrier with the committers, and by a flush of its own where the barrier has
    /// nothing to wait for (the commit has landed and not taken its ticket, or the barrier was replaced).
    pub(crate) fn flush_what_landed(&self, flushed: impl Fn() -> bool) -> Result<()> {
        if flushed() {
            return Ok(());
        }
        let newest = self
            .coalescer
            .lock()
            .as_ref()
            .map(|c| Ticket { generation: c.generation, number: c.issued });
        self.wait_for_flush(newest)?;
        if !flushed() {
            self.flush_now(None).map_err(|(_, e)| e)?;
        }
        Ok(())
    }

    /// One durable commit that also carries every earlier non-durable one to
    /// the disk. Writes a marker so the transaction is never empty — an
    /// empty commit is one redb could reasonably skip, and the point here is
    /// the fsync.
    ///
    /// -> the highest ticket it covered, and the barrier that ticket count
    /// belongs to, read once it holds the writer: every commit with a ticket
    /// at or below it landed before this flush's own commit, and every later
    /// one takes a higher ticket. On failure, the same with the error.
    fn flush_now(
        &self,
        skip_if_flushed_gen: Option<u64>,
    ) -> std::result::Result<Coverage, (Coverage, redb::CommitError)> {
        // The leader's own transaction queues like any other (ADR-151); the
        // committer it flushes for released the gate before it began to wait.
        // The gate is held for exactly as long as it always was — to the end
        // of this function — and is now wrapped so that the hold is recorded
        // (ADR-159). This is the one path that takes the writer without
        // opening a counted transaction, which is why it was the one hold
        // nothing measured at all: not mislabelled, absent.
        let waited_from = std::time::Instant::now();
        let gate = blocking(|| self.writer_gate.lock());
        meter_writer_wait(waited_from.elapsed());
        // Closed, or halted (ADR-274): the flush that finds either flag commits nothing, and a
        // halt's own flush covered every ticket issued before it (`halt`), none can have been
        // issued since.
        if self.writes_closed.load(std::sync::atomic::Ordering::SeqCst)
            || self.halted_flag.load(std::sync::atomic::Ordering::SeqCst)
        {
            // Closed (ADR-192): `close_writes` ran the last flush under the
            // writer, and no ticket can have been issued since. Commit
            // nothing, and report what that flush made durable.
            drop(gate);
            let c = self.coalescer.lock();
            // No barrier at all: the class changed under a waiting commit,
            // which no last flush covered.
            let (generation, flushed, issued) =
                c.as_ref().map_or((None, 0, 1), |c| (Some(c.generation), c.flushed, c.issued));
            let coverage = Coverage { generation, covered: flushed };
            return if flushed >= issued {
                Ok(coverage)
            } else {
                Err((
                    coverage,
                    redb::CommitError::Storage(redb::StorageError::Io(std::io::Error::other(
                        "the storage was closed to writes before this commit was flushed",
                    ))),
                ))
            };
        }
        // If a writer acquired `writer_gate` ahead of this leader and flushed
        // every ticket issued on `generation` inline, skip opening a redundant
        // `META` transaction. Only applies when `skip_if_flushed_gen` matches
        // the current barrier; self-flushes for cleared/replaced barriers pass
        // `None` and always commit.
        if let Some(generation) = skip_if_flushed_gen {
            let already_flushed = {
                let guard = self.coalescer.lock();
                guard.as_ref().and_then(|c| {
                    (c.generation == generation && c.issued <= c.flushed)
                        .then_some(Coverage { generation: Some(c.generation), covered: c.flushed })
                })
            };
            if let Some(coverage) = already_flushed {
                drop(gate);
                return Ok(coverage);
            }
        }
        self.flush_holding(gate)
    }

    /// [`Self::flush_now`] once the writer is held.
    fn flush_holding(
        &self,
        gate: GateGuard<'_>,
    ) -> std::result::Result<Coverage, (Coverage, redb::CommitError)> {
        self.flush_holding_with(gate, None)
    }

    /// A flush that also writes `row` into `META` in its own durable transaction: the halt's row
    /// ([`Engine::halt`]).
    fn flush_holding_with(
        &self,
        gate: GateGuard<'_>,
        row: Option<(&str, &[u8])>,
    ) -> std::result::Result<Coverage, (Coverage, redb::CommitError)> {
        let mut gate = WriterHold::new(self, gate, WriterHolder::Durability);
        // Read with the writer held, and before this flush's own commit:
        // every ticket up to here belongs to a commit that has landed, and
        // no commit can land until this flush lets go.
        let covered =
            self.coalescer.lock().as_ref().map_or(Coverage { generation: None, covered: 0 }, |c| {
                Coverage { generation: Some(c.generation), covered: c.issued }
            });
        #[cfg(test)]
        let started = self.flush_starts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        let io = |e: String| {
            redb::CommitError::Storage(redb::StorageError::Io(std::io::Error::other(e)))
        };
        let txn = blocking(|| self.db.begin_write()).map_err(|e| (covered, io(e.to_string())))?;
        let mut txn = self.recorded(txn);
        txn.set_durability(redb::Durability::Immediate).expect("Immediate is always permitted");
        {
            let mut meta =
                txn.open_table(tables::META).map_err(|e| (covered, io(e.to_string())))?;
            let n = self.fsyncs.load(std::sync::atomic::Ordering::Relaxed);
            meta.insert("durability_flush", n.to_be_bytes().as_slice())
                .map_err(|e| (covered, io(e.to_string())))?;
            if let Some((key, value)) = row {
                meta.insert(key, value).map_err(|e| (covered, io(e.to_string())))?;
            }
        }
        let captured = txn.take_captured();
        #[cfg(any(test, feature = "test-hooks"))]
        let landing = self.landing(captured, std::panic::Location::caller());
        #[cfg(not(any(test, feature = "test-hooks")))]
        drop(captured);
        gate.commit_from = Some(std::time::Instant::now());
        self.flushed_reads.flushing(|| txn.commit()).map_err(|e| (covered, e))?;
        #[cfg(any(test, feature = "test-hooks"))]
        if let Some(landing) = landing {
            landing.landed(&self.db);
        }
        self.fsyncs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        #[cfg(test)]
        self.flushed_start.fetch_max(started, std::sync::atomic::Ordering::SeqCst);
        drop(gate);
        Ok(covered)
    }

    /// Publish committed events to live subscribers.
    ///
    /// Called only *after* a successful commit. Publishing before the commit
    /// would let a subscriber observe a change that then rolled back.
    pub(crate) fn publish(&self, entries: Vec<OplogEntry>) {
        for entry in entries {
            // An error here just means nobody is listening.
            let _ = self.events.send(Arc::new(entry));
        }
    }

    // -----------------------------------------------------------------------
    // Databases
    // -----------------------------------------------------------------------

    pub fn create_database(&self, name: &str) -> Result<DatabaseMeta> {
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        CoreError::validate_name(name)?;
        let txn = self.begin_write(WriterHolder::Ddl)?;
        {
            let mut dbs = txn.open_table(tables::DATABASES)?;
            if dbs.get(name)?.is_some() {
                // Creating an existing database is a no-op, matching Mongo's
                // implicit-creation feel rather than erroring.
                let existing = dbs.get(name)?.expect("checked above");
                let parsed: DatabaseMeta = serde_json::from_slice(existing.value())?;
                drop(existing);
                drop(dbs);
                txn.abort()?;
                return Ok(parsed);
            }
            // Minted under the writer (ADR-148), and only once the database is
            // known to be new: a create that finds it there is not an event, so
            // it does not tick the clock.
            let stamp = self.next_stamp();
            let meta = DatabaseMeta { name: name.to_string(), created: stamp.hlc };
            dbs.insert(name, serde_json::to_vec(&meta)?.as_slice())?;
            drop(dbs);
            txn.commit()?;
            Ok(meta)
        }
    }

    pub fn list_databases(&self) -> Result<Vec<DatabaseMeta>> {
        let txn = self.db.begin_read()?;
        let dbs = txn.open_table(tables::DATABASES)?;
        let mut out = Vec::new();
        for entry in dbs.iter()? {
            let (_, value) = entry?;
            out.push(serde_json::from_slice(value.value())?);
        }
        Ok(out)
    }

    pub fn database_exists(&self, name: &str) -> Result<bool> {
        let txn = self.db.begin_read()?;
        let dbs = txn.open_table(tables::DATABASES)?;
        Ok(dbs.get(name)?.is_some())
    }

    /// Drop a database and every collection in it.
    ///
    /// Each drop is its own replicated entry, and the last one removes the
    /// database row on every member. A vector shadow goes with its parent in
    /// the parent's transaction; a shadow with no parent (ADR-138) is dropped
    /// on its own afterwards, so nothing in the database survives the answer.
    pub fn drop_database(&self, name: &str) -> Result<bool> {
        // Its witness lands with the first commit and its burials after it: no state check hashes until it is done.
        let _fence = self.register_apply_fence().enter();
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        // Answer "did it exist" up front: dropping the last collection removes
        // the row, so the removal below finds nothing on the common path.
        let existed = self.database_exists(name)?;
        // The drop's tombstone goes first, in a commit of its own (ADR-229): from
        // it nothing can recreate the database here, whatever a peer sends while
        // the burials below run, and it replicates to the members that never
        // held a collection this one does. It is the request's first commit, so
        // what follows continues it (ADR-192).
        let head_stamp = if existed { Some(self.record_database_drop(name)?) } else { None };
        let head_landed = head_stamp.is_some();
        // S-db: a stop a test armed lands here, the record committed and nothing buried, answered as a stop at the first
        // burial's writer would be.
        #[cfg(any(test, feature = "test-hooks"))]
        if head_landed && crate::drop_seams::the_database_drop_stops_here() {
            return Err(Self::partly_dropped(
                &[],
                head_landed,
                None,
                StorageError::Stopping(crate::StopReason::DrainDeadline),
            ));
        }
        // A drop of several collections is several commits. Once one has
        // landed the request is part done, and it keeps going (ADR-192): the
        // later burials wait for the writer with no budget, and a failure
        // after the first is answered with what was dropped.
        let mut dropped: Vec<String> = Vec::new();
        let bury = |dropped: &mut Vec<String>, collection: &str| -> Result<()> {
            let continuing =
                if dropped.is_empty() && !head_landed { Continuing::No } else { Continuing::Yes };
            #[cfg(test)]
            if !dropped.is_empty() {
                crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::BetweenBurials);
            }
            match self.bury_collection_for(
                name,
                collection,
                head_stamp,
                continuing,
                crate::database_tombstone::Notify::Each,
                crate::ended_marks::Cause::Database,
            ) {
                Ok(Some(_)) => {
                    dropped.push(collection.to_string());
                    Ok(())
                }
                Ok(None) => Ok(()),
                Err(e) => Err(Self::partly_dropped(dropped, head_landed, Some(collection), e)),
            }
        };
        // 3-pass sweep matching `database_tombstone.rs` (ADR-290):
        // Pass 1: non-shadows (each buries its paired .__vectors, .__summaries, and .__summaries.__vectors).
        for collection in &self.list_collections(name)? {
            if kimmy_core::summary_meta::is_any_shadow(&collection.name) {
                continue;
            }
            if head_stamp.is_some_and(|head| collection.created > head.hlc) {
                continue;
            }
            bury(&mut dropped, &collection.name)?;
        }

        // Pass 2: orphaned summary shadows (each buries its paired .__summaries.__vectors atomically).
        let orphaned_summaries = self
            .list_collections(name)
            .map_err(|e| Self::partly_dropped(&dropped, head_landed, None, e))?;
        for orphan in orphaned_summaries {
            if !kimmy_core::summary_meta::is_shadow(&orphan.name) {
                continue;
            }
            if head_stamp.is_some_and(|head| orphan.created > head.hlc) {
                continue;
            }
            bury(&mut dropped, &orphan.name)?;
        }

        // Pass 3: any remaining orphaned shadows (e.g. orphaned .__vectors).
        let orphans = self
            .list_collections(name)
            .map_err(|e| Self::partly_dropped(&dropped, head_landed, None, e))?;
        for orphan in orphans {
            if head_stamp.is_some_and(|head| orphan.created > head.hlc) {
                continue;
            }
            bury(&mut dropped, &orphan.name)?;
        }

        // A database with no collections (the row exists, nothing else) still
        // has a row to remove. Decided under the writer, and only while the
        // database holds no collection: a create that landed since the last
        // burial made the row again, implicitly, and removing it would orphan
        // that collection. Usually the last burial already removed it, and
        // this commits nothing.
        let continuing =
            if dropped.is_empty() && !head_landed { Continuing::No } else { Continuing::Yes };
        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::BeforeRowRemoval);
        let remove_row = || -> Result<()> {
            let txn = self.begin_write_as(WriterHolder::Ddl, continuing)?;
            let empty = {
                let collections = txn.open_table(tables::COLLECTIONS)?;
                collections.range((name, "")..=(name, "\u{10FFFF}"))?.next().is_none()
            };
            let removed = empty && {
                let mut dbs = txn.open_table(tables::DATABASES)?;
                dbs.remove(name)?.is_some()
            };
            if removed { txn.commit() } else { Ok(txn.abort()?) }
        };
        remove_row().map_err(|e| Self::partly_dropped(&dropped, head_landed, None, e))?;
        Ok(existed)
    }

    /// A database drop's failure: the error itself before the first burial
    /// committed, and after it what was dropped (ADR-192). `failing` is the
    /// collection whose burial failed; if its commit's outcome is unknown, it
    /// is in doubt.
    fn partly_dropped(
        dropped: &[String],
        head_landed: bool,
        failing: Option<&str>,
        e: StorageError,
    ) -> StorageError {
        // The tombstone's commit counts: after it the request has changed the
        // cluster whether or not a collection has been buried yet (ADR-229), and
        // an answer of "nothing happened" would be false.
        if dropped.is_empty() && !head_landed {
            return e;
        }
        let in_doubt = match (&e, failing) {
            (StorageError::OutcomeUnknown(_), Some(name)) => Some(name.to_string()),
            _ => None,
        };
        StorageError::PartiallyApplied {
            applied: crate::Applied::DropDatabase { dropped: dropped.to_vec(), in_doubt },
            cause: Box::new(e),
        }
    }

    // -----------------------------------------------------------------------
    // Collections
    // -----------------------------------------------------------------------

    pub fn create_collection(&self, db: &str, name: &str) -> Result<CollectionMeta> {
        CoreError::refuse_stage_name(name)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        CoreError::validate_name(db)?;
        CoreError::validate_name(name)?;
        // The informational run of the whole suite with the helper creating `field` collections
        // (Q7 S2c, W10): `KIMMY_TEST_HELPER_POLICY=field`. Test builds only; never gating.
        #[cfg(any(test, feature = "test-hooks"))]
        if std::env::var("KIMMY_TEST_HELPER_POLICY").is_ok_and(|v| v == "field") {
            return self.create_collection_with_policy(
                db,
                name,
                kimmy_core::MergePolicy::Field,
                None,
            );
        }
        self.create_collection_unchecked(db, name)
    }

    /// Create a collection whose name would fail user-facing validation.
    ///
    /// The `__` prefix is reserved precisely so that users cannot create
    /// collections that collide with internal ones — which means the internal
    /// ones have to be created through a path that skips that check.
    pub fn create_system_collection(&self, db: &str, name: &str) -> Result<CollectionMeta> {
        match self.get_collection(db, name) {
            Ok(existing) => Ok(existing),
            Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => {
                #[cfg(test)]
                crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::SystemCreate);
                match self.create_collection_unchecked(db, name) {
                    // Checked outside the writer, so two callers can both find
                    // it absent: two applies of one `ConfigureVectors` creating
                    // its shadow, or two requests setting up the same system
                    // collection. The second finds it here, and wants what it
                    // would have had a moment earlier: the collection.
                    Err(StorageError::Core(CoreError::CollectionExists { .. })) => {
                        #[cfg(test)]
                        crate::sync::race_hooks::absorbed(
                            crate::sync::race_hooks::Race::SystemCreate,
                        );
                        // Buried again before this read, it is gone for a
                        // reason this caller did not see: fail with that, not
                        // with `CollectionNotFound`, which a replicated
                        // `ConfigureVectors` reads as its *parent* missing.
                        self.get_collection(db, name).map_err(|e| match e {
                            StorageError::Core(CoreError::CollectionNotFound { .. }) => {
                                StorageError::Transaction(format!(
                                    "{db}.{name} was created and dropped again while this node \
                                     was creating it; retry"
                                ))
                            }
                            other => other,
                        })
                    }
                    created => created,
                }
            }
            Err(e) => Err(e),
        }
    }

    fn create_collection_unchecked(&self, db: &str, name: &str) -> Result<CollectionMeta> {
        Ok(self
            .create_collection_inner(db, name, true, None, &|_| false)?
            .expect("a creation that judges nothing history always creates"))
    }

    /// Create a collection with an explicit merge policy and, optionally, a validator (ADR-257).
    /// The policy is fixed for the collection's life; system and shadow names are always
    /// `document` whatever is asked. [`Engine::create_collection`] (the helper for internal
    /// and test use) creates `document` collections; the HTTP route defaults to
    /// [`kimmy_core::MergePolicy::DEFAULT`] and calls this.
    ///
    /// A `field` collection takes its join retention `R` from this member's tombstone retention
    /// ([`Self::set_default_join_retention`]) at creation: it is carried by the creation entry and the
    /// snapshot page, fixed for the collection's life, and every other member holds this value and never
    /// its own.
    pub fn create_collection_with_policy(
        &self,
        db: &str,
        name: &str,
        policy: kimmy_core::MergePolicy,
        validator: Option<kimmy_core::ValidatorSpec>,
    ) -> Result<CollectionMeta> {
        self.create_collection_with_options(db, name, policy, validator, false)
    }

    /// Create a collection with explicit merge policy, optional validator, and `append_only` mode.
    pub fn create_collection_with_options(
        &self,
        db: &str,
        name: &str,
        policy: kimmy_core::MergePolicy,
        validator: Option<kimmy_core::ValidatorSpec>,
        append_only: bool,
    ) -> Result<CollectionMeta> {
        CoreError::refuse_stage_name(name)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        CoreError::validate_name(db)?;
        CoreError::validate_name(name)?;
        if let Some(spec) = &validator {
            crate::validator::check_validator_spec(spec)?;
        }
        Ok(self
            .create_collection_marked(
                db,
                name,
                true,
                None,
                &|_| false,
                None,
                None,
                validator.as_ref().map(|spec| (spec, None)),
                policy,
                (policy.fixed_for(name) == kimmy_core::MergePolicy::Field)
                    .then(|| self.default_join_retention_ms()),
                (policy.fixed_for(name) == kimmy_core::MergePolicy::Field)
                    .then(|| self.default_loss_limits()),
                None,
                append_only,
            )?
            .expect("a creation that judges nothing history always creates"))
    }

    /// Create a swap's stage (ADR-272): the hidden physical collection a replacing `$out` writes into before it binds
    /// the logical name to it. It is an ordinary `CreateCollection` entry whose body also carries the stage's deadline
    /// (`stage`), made and replicated as a collection is; the stage inherits the target's merge policy, which the
    /// caller passes, and a policy that differs from the target's is refused. The creation carries what the target holds
    /// here when the job begins: its index definitions with their own stamps, its validator with its stamp, and for a
    /// `field` target its `R` and `K`. With no target the stage is made with none and this member's defaults. `physical` must be a stage's name ([`kimmy_core::is_stage_name`]), which the system path does not
    /// validate (it can exceed a client's 120 bytes) and no client can reach.
    ///
    /// A stage's name is unique for all time: the register keeps a stage's row for good, its stage standing or buried, and a name it
    /// keeps one for is refused here. Whatever makes stages (the replacing `$out`) must choose a name never used before, not merely one
    /// no collection holds now.
    ///
    /// Like every schema change this fails closed (`503`) while this member's own stamps would be refused.
    pub fn create_stage(
        &self,
        db: &str,
        physical: &str,
        policy: kimmy_core::MergePolicy,
        deadline: Hlc,
    ) -> Result<CollectionMeta> {
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        CoreError::validate_name(db)?;
        if !kimmy_core::is_stage_name(physical) {
            return Err(CoreError::Unsupported(format!(
                "{physical} is not a stage's name (it carries {})",
                kimmy_core::STAGE_NAME_MARK
            ))
            .into());
        }
        // The target is what the name serves here when the job begins: the stage is made with its definitions (each index with
        // its own stamp, none of its index tombstones, the validator with its stamp) and, for a `field` target, its `R` and `K`. A change
        // of the target made after this read is the bind's to judge (the target comparison before the binding).
        let logical = kimmy_core::swap::logical_of_stage(physical)
            .expect("a stage's name names its logical one");
        let target = match self.resolve(db, logical) {
            Ok(resolved) => Some(resolved.meta),
            Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => None,
            Err(e) => return Err(e),
        };
        if target.as_ref().is_some_and(|t| t.append_only) {
            return Err(StorageError::OutTargetAppendOnly {
                db: db.to_string(),
                logical: logical.to_string(),
            });
        }
        if target.as_ref().is_some_and(|t| t.summary.is_some()) {
            return Err(StorageError::OutTargetHasSummaries {
                db: db.to_string(),
                logical: logical.to_string(),
            });
        }
        if let Some(target) = &target
            && target.merge_policy != policy
        {
            return Err(CoreError::Unsupported(format!(
                "the stage {db}.{physical} is made {policy:?} and its target {db}.{logical} is {:?}: a stage takes its target's policy",
                target.merge_policy
            ))
            .into());
        }
        let field = policy.fixed_for(physical) == kimmy_core::MergePolicy::Field;
        let (join_retention_ms, loss_limits) = match &target {
            Some(target) if field => (target.join_retention_ms, target.loss_limits),
            _ => (
                field.then(|| self.default_join_retention_ms()),
                field.then(|| self.default_loss_limits()),
            ),
        };
        let validator = target.as_ref().and_then(|target| {
            target.validator.as_ref().map(|spec| (spec, target.validator_changed))
        });
        let indexes = target.as_ref().map(|target| target.indexes.clone()).unwrap_or_default();
        // a stage this run makes is its own `$out`'s to bind or abandon, never the restart scan's: noted before it is minted, so that
        // no pass of the scan finds it unnoted. A creation refused is no stage of this run's: the note goes, so that a stage of the name
        // an earlier run made and never bound stays the scan's
        let noted = (db.to_string(), physical.to_string());
        let fresh = self.stage_book.note(&noted.0, &noted.1);
        let created = self.create_collection_marked(
            db,
            physical,
            true,
            None,
            &|_| false,
            None,
            None,
            validator,
            policy,
            join_retention_ms,
            loss_limits,
            Some(StageArg { info: kimmy_core::StageInfo { deadline }, created: None, indexes }),
            false,
        );
        if created.is_err() && fresh {
            self.stage_book.settle(&noted.0, &noted.1);
        }
        Ok(created?.expect("a creation that judges nothing history always creates"))
    }

    /// Every creation of a `field` collection carries its join retention `R`, whichever route made it: a
    /// local one takes this member's default, a replicated one (an entry, a snapshot page) the creator's. One
    /// that carries none is not a valid creation and is refused here, before anything is written, so that no
    /// `field` collection is ever held without one.
    fn require_join_retention(
        db: &str,
        name: &str,
        policy: kimmy_core::MergePolicy,
        join_retention_ms: Option<u64>,
        loss_limits: Option<kimmy_core::LossLimits>,
    ) -> Result<()> {
        if policy == kimmy_core::MergePolicy::Field && join_retention_ms.is_none() {
            return Err(StorageError::Corrupt(format!(
                "the field collection {db}.{name} holds no join retention"
            )));
        }
        // The same for the loss limits (Step 4): every creation of a field collection carries them, inside the
        // bounds, so no collection is held without them and no member caps or cuts differently.
        if policy == kimmy_core::MergePolicy::Field {
            match loss_limits {
                None => {
                    return Err(StorageError::Corrupt(format!(
                        "the field collection {db}.{name} holds no loss limits"
                    )));
                }
                Some(limits) if !limits.is_valid() => {
                    return Err(StorageError::Corrupt(format!(
                        "the field collection {db}.{name} carries loss limits outside their bounds: {} records, a cut of {} bytes",
                        limits.cap, limits.cut_bytes
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(())
    }

    /// Make the definition of the collection `db.name`, when this member holds it, follow the options row of its id (ADR-272): the
    /// row is the final answer for the name's options (the later creation by `(Hlc, policy text)`, and a tie to the greater encoding of the
    /// whole row, `register::options_rise`), and the definition is compared with it EVERY time a creation is seen, never tied to the row
    /// having risen: the row commits first (`note_creation_seen`), so a delivery that stopped after it and is offered again raises nothing,
    /// and an adoption tied to the rise would be lost for good. What the definition takes is the policy, `R`, `K` and the policy stamp; a
    /// vector shadow keeps its stamp (its row's `at` is the constant `Hlc::ZERO`), and a stage keeps its own creation. A creation judged
    /// history under a drop adopts through here too. Converting the records written under the policy that lost is not done here (D3).
    /// Returns the definition as it stands, or `None` when the collection is not held.
    pub(crate) fn follow_the_options_row(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<CollectionMeta>> {
        let id = CollectionId::derive(db, name);
        for _ in 0..Self::MAX_DEFINITION_RETRIES {
            let row = {
                let txn = self.db.begin_read()?;
                crate::register::base_options_of(&txn, id)?
            };
            let mut meta = match self.get_collection(db, name) {
                Ok(meta) => meta,
                Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => return Ok(None),
                Err(e) => return Err(e),
            };
            let Some(row) = row else {
                return Ok(Some(meta));
            };
            let held = crate::register::BaseOptions::of_meta(&meta);
            if (
                held.at,
                held.merge_policy,
                held.join_retention_ms,
                held.loss_limits,
                held.append_only,
            ) == (
                row.at,
                row.merge_policy,
                row.join_retention_ms,
                row.loss_limits,
                row.append_only,
            ) {
                return Ok(Some(meta));
            }
            Self::require_join_retention(
                db,
                name,
                row.merge_policy,
                row.join_retention_ms,
                row.loss_limits,
            )?;
            let read = meta.clone();
            meta.merge_policy = row.merge_policy;
            if !kimmy_core::summary_meta::is_any_shadow(name) {
                meta.merge_policy_at = Some(row.at);
            }
            // R, K, and append_only follow the creation that wins, as the policy does.
            meta.join_retention_ms = row.join_retention_ms;
            meta.loss_limits = row.loss_limits;
            meta.append_only = row.append_only;
            let txn = self.begin_write(WriterHolder::Ddl)?;
            if !Self::definition_is(&txn, &read)? {
                txn.abort()?;
                continue;
            }
            Self::put_collection_meta(&txn, &meta)?;
            txn.commit()?;
            info!(db, collection = name, policy = %row.merge_policy, "took the options of the later creation");
            return Ok(Some(meta));
        }
        Err(Self::retries_exhausted_error(db, name))
    }

    /// `log = false` when applying a replicated creation. See
    /// `create_index_inner` for why a replicated change must not mint an entry.
    ///
    /// `history` judges the collection's tombstone, if it has one, **under the
    /// writer**: true means this creation is of a life that drop ended, and
    /// nothing is created (`None`). A caller that arrives with a creation from
    /// elsewhere checks its tombstone before calling, to answer cheaply, but
    /// that check is not under the writer: the drop can land between it and
    /// here, and a creation older than it then resurrected the collection the
    /// drop had just removed (ADR-148). A local creation passes `|_| false`.
    pub(crate) fn create_collection_inner(
        &self,
        db: &str,
        name: &str,
        log: bool,
        origin: Option<Hlc>,
        history: &dyn Fn(Stamp) -> bool,
    ) -> Result<Option<CollectionMeta>> {
        self.create_collection_marked(
            db,
            name,
            log,
            origin,
            history,
            None,
            None,
            None,
            kimmy_core::MergePolicy::Document,
            None,
            None,
            None,
            false,
        )
    }

    /// Create a collection **with its validator, in one transaction** (ADR-257).
    ///
    /// The metadata is written with the validator set and the `CreateCollection` entry
    /// carries it, so the collection is never durable here without the validator it
    /// was created with, no insert can land between the two, and a member applying the
    /// entry creates both in one transaction. The validator is stamped with the
    /// creation's own stamp. A schema that does not parse is refused before anything
    /// is written.
    pub fn create_collection_with_validator(
        &self,
        db: &str,
        name: &str,
        validator: kimmy_core::ValidatorSpec,
    ) -> Result<CollectionMeta> {
        CoreError::refuse_stage_name(name)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        CoreError::validate_name(db)?;
        CoreError::validate_name(name)?;
        crate::validator::check_validator_spec(&validator)?;
        Ok(self
            .create_collection_marked(
                db,
                name,
                true,
                None,
                &|_| false,
                None,
                None,
                Some((&validator, None)),
                kimmy_core::MergePolicy::Document,
                None,
                None,
                None,
                false,
            )?
            .expect("a creation that judges nothing history always creates"))
    }

    /// Create a collection in a single `WriterHolder::Ddl` transaction, optionally carrying a
    /// sender floor, creation policy stamp, validator, merge options, or stage metadata.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_collection_marked(
        &self,
        db: &str,
        name: &str,
        log: bool,
        origin: Option<Hlc>,
        history: &dyn Fn(Stamp) -> bool,
        sender_floor: Option<Hlc>,
        policy_at: Option<Hlc>,
        validator: Option<(&kimmy_core::ValidatorSpec, Option<Stamp>)>,
        policy: kimmy_core::MergePolicy,
        join_retention_ms: Option<u64>,
        loss_limits: Option<kimmy_core::LossLimits>,
        stage: Option<StageArg>,
        append_only: bool,
    ) -> Result<Option<CollectionMeta>> {
        // A creation over a dropped life's rows is refused inside the
        // transaction, below: see `create_collection_in_txn` (ADR-189).

        let mut txn = self.begin_write(WriterHolder::Ddl)?;
        // A stage this member makes is a swap's mint: its commit is flushed on its own (`WriteTxn::commits_flushed`). A stage that
        // arrived from another member (`created` is its entry's stamp) is applied, not minted
        if stage.as_ref().is_some_and(|stage| stage.created.is_none()) {
            txn.commits_flushed();
            // A stage's name is made once: one the register keeps a row for, its stage standing or buried, is refused, so that a
            // stage's creation is never minted twice and no binding or abandon of the first can be read as the second's.
            if crate::register::stage_row(&txn, CollectionId::derive(db, name))?.is_some() {
                txn.abort()?;
                return Err(CoreError::Unsupported(format!(
                    "the stage {db}.{name} was made before: a stage's name is made once"
                ))
                .into());
            }
        }
        // A client's creation of a name that has register events is a recreate (decision 6; Q6.4 item 1c): a new physical collection
        // named by its own event and a `Create` event of the logical name, in this one transaction
        if log
            && origin.is_none()
            && stage.is_none()
            && crate::register::has_events_in(&txn, db, name)?
        {
            return self.recreate_swapped_name(
                txn,
                db,
                name,
                validator,
                policy,
                join_retention_ms,
                loss_limits,
                append_only,
            );
        }
        // The stamp is minted *after* the writer is held, never before
        // (ADR-148), and after the checks that can end the creation without
        // one: `create_collection_in_txn` calls the closure once the collection
        // is certain to be made, so a creation that finds the collection there,
        // or is history, does not tick the clock. A stamp minted while another
        // transaction holds the writer sorts below the entries that transaction
        // commits first, and a peer that reads this node's vector and window in
        // that interval witnesses past the stamp without ever being served the
        // entry it will belong to. Under the writer, stamp order is commit
        // order: the oplog this node serves is contiguous for its own origin,
        // which is what makes its advertised vector a promise a peer can
        // trust. `create_collection_in_txn` takes the mint from its caller for
        // that reason: a caller that mints one mints it with the writer held,
        // and a replicated shadow takes its configuration entry's stamp.
        let mint = || self.next_stamp();
        match self.create_collection_in_txn(
            &txn,
            db,
            name,
            log,
            origin,
            history,
            mint,
            validator,
            policy,
            join_retention_ms,
            loss_limits,
            stage,
            append_only,
        ) {
            Ok(InTxn::Created(mut meta, logged)) => {
                let stage_info = meta.stage.map(|kept| kept.info);
                let mut changed = false;
                // The floor a snapshot page names, adopted with the creation, so a member
                // that takes the life by snapshot can pass the evidence on: its own pages
                // then bury the life before this one elsewhere (ADR-235). The floor is the
                // greater of the receiver's own tombstone's (`create_collection_in_txn`
                // took it) and the page's, and only a floor below the life it belongs to.
                // The caller has held the floor to what the sender's coverage names.
                if let Some(floor) = sender_floor
                    && floor < meta.created
                    && meta.incarnation_floor.is_none_or(|own| own < floor)
                {
                    meta.incarnation_floor = Some(floor);
                    changed = true;
                }
                // The creation's policy stamp, when the creation is a page's: the page's own, and not `created`, which for a life a
                // drop re-dated is the drop's successor, an invented stamp above the creation's. Set here, in the creation's own transaction,
                // so no stop leaves the collection standing with the other.
                if let Some(at) = policy_at {
                    if meta.merge_policy_at != Some(at) {
                        meta.merge_policy_at = Some(at);
                        changed = true;
                    }
                    // And the options row of the creation, in this same transaction: a stop between the creation's commit and a row written
                    // after it would leave a collection standing with no row, which a page applied again never fixes (the collection is
                    // held). Rise-only, so a no-op when the route already wrote it at the top (a stamp the sender's coverage names).
                    crate::register::note_base_options(
                        &txn,
                        &crate::register::BaseOptions::of_creation(
                            db,
                            name,
                            at,
                            policy,
                            join_retention_ms,
                            loss_limits,
                            stage_info,
                            append_only,
                        ),
                    )?;
                }
                if changed {
                    Self::put_collection_meta(&txn, &meta)?;
                    // The floor adopted above can stand over a held shadow too.
                    self.owe_a_held_shadow_in_txn(&txn, &meta)?;
                }
                txn.commit()?;
                if let Some(entry) = logged {
                    self.publish(vec![entry]);
                }
                self.finish_what_a_held_shadow_owes(db, name)?;
                info!(db, collection = name, id = %meta.id, "created collection");
                Ok(Some(*meta))
            }
            Ok(InTxn::Exists) => {
                txn.abort()?;
                Err(CoreError::CollectionExists {
                    db: db.to_string(),
                    collection: name.to_string(),
                }
                .into())
            }
            Ok(InTxn::History) => {
                txn.abort()?;
                Ok(None)
            }
            Err(e) => {
                txn.abort()?;
                Err(e)
            }
        }
    }

    /// The base options of a creation from elsewhere, kept for the name's id when they rise: the creation was SEEN, whatever
    /// becomes of it (judged history, adopted by a collection standing, or made), and the options it fixed are a fact of the name. One
    /// helper for every route: the entries route calls it with the entry's stamp, the page route with the page's policy stamp held to its
    /// sender's coverage. Read first in a read transaction, so the writer is taken only for a rise. It holds no transaction of its own
    /// across the call. A failed write returns its error in place of the creation's own outcome (including `CollectionExists`), so the
    /// batch or page that met the creation is retried, never applied without its row.
    pub(crate) fn note_creation_seen(&self, options: &crate::register::BaseOptions) -> Result<()> {
        let rises = {
            let txn = self.db.begin_read()?;
            crate::register::base_options_would_rise(&txn, options)?
        };
        if rises {
            let txn = self.begin_write(WriterHolder::Ddl)?;
            crate::register::note_base_options(&txn, options)?;
            txn.commit()?;
        }
        Ok(())
    }

    /// The body of [`Self::create_collection_inner`] inside a transaction the
    /// caller holds and commits, so a collection that exists for another's
    /// sake is created in the same commit as the change it serves: a vector
    /// shadow with its parent's configuration. Nothing is published; the
    /// caller publishes the entry, if one is logged, once it commits. Any
    /// remains of a dropped life under the name must be purged before the
    /// caller takes the writer, as `create_collection_inner` does.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_collection_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        name: &str,
        log: bool,
        origin: Option<Hlc>,
        history: &dyn Fn(Stamp) -> bool,
        mint: impl FnOnce() -> Stamp,
        validator: Option<(&kimmy_core::ValidatorSpec, Option<Stamp>)>,
        policy: kimmy_core::MergePolicy,
        join_retention_ms: Option<u64>,
        loss_limits: Option<kimmy_core::LossLimits>,
        stage: Option<StageArg>,
        append_only: bool,
    ) -> Result<InTxn> {
        // System collections and vector shadows are `document` and never append-only, whatever was asked.
        let policy = policy.fixed_for(name);
        let append_only = kimmy_core::append_only_fixed_for(append_only, name);
        Self::require_join_retention(db, name, policy, join_retention_ms, loss_limits)?;
        let id = CollectionId::derive(db, name);
        let (meta, stamp) = {
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            if collections.get((db, name))?.is_some() {
                return Ok(InTxn::Exists);
            }

            // If this creation follows a drop of the same id — a recreate —
            // the drop's stamp becomes the new incarnation's floor: replicated
            // entries stamped at or before it belong to the previous life and
            // must not enter the replacement, however their stamps sort
            // against the drop itself. A creation with no drop floor behind it
            // carries no floor: two nodes deriving the same id independently
            // is normal convergence, not reincarnation, and flooring there
            // would make whichever node created second silently discard the
            // first one's documents.
            //
            // Presence-first via `ended_marks::floor_at`: an id ended by the
            // register (`Floor::Ended`) is history unconditionally before any
            // purge-pending check, and `Floor::Ended` is never stored as an
            // incarnation floor.
            let own_drop_floor = match crate::ended_marks::floor_at(txn, id)? {
                Some(crate::ended_marks::Floor::Ended) => return Ok(InTxn::History),
                Some(crate::ended_marks::Floor::At(hlc)) => {
                    if history(Stamp::new(hlc, NodeId::from_bytes([0; 16]), Epoch::ZERO)) {
                        return Ok(InTxn::History);
                    }
                    Some(hlc)
                }
                None => None,
            };
            // Two-sided `buried_here` for compacted swap physicals: `collections.get((db, name))`
            // is already `None` above, so an `OUT_LATE_FROM` row on `id` (or on its absent base
            // parent for a vector shadow) means the physical was permanently buried and compacted.
            if crate::out_loss::has_late_from_write(txn, id)?
                || kimmy_core::summary_meta::parent_chain(name).into_iter().any(|parent| {
                    collections.get((db, parent)).ok().flatten().is_none()
                        && crate::out_loss::has_late_from_write(
                            txn,
                            CollectionId::derive(db, parent),
                        )
                        .unwrap_or(false)
                })
            {
                return Ok(InTxn::History);
            }
            // The database's drop is a tombstone of its own (ADR-229): a
            // creation from elsewhere that the database's drop covers is
            // history, by one comparison of the origin's `Hlc` against the
            // drop's, on every route. A local creation always mints after
            // what this node has seen, so it stands.
            if !log
                && let Some(created) = origin
                && self.database_refusal(db, created)?.is_some()
            {
                return Ok(InTxn::History);
            }
            let database_dropped = self.database_dropped_at(db)?;
            let incarnation_floor = [own_drop_floor, database_dropped.map(|stamp| stamp.hlc)]
                .into_iter()
                .flatten()
                .max();

            // **A vector shadow is never made below its parent's bound (ADR-231):** the later of the parent's floor in
            // force, the drop record under the parent's id and the database's, read where the parent stands or where
            // only a record is held. Without it a new shadow took no floor from its parent, and took in the dropped
            // life's vector rows from a member that was behind: search answered with text the client had deleted. A
            // shadow from elsewhere made at or before the bound is of a life the drop ended, and is not made.
            let mut parent_bound = None;
            for ancestor in kimmy_core::summary_meta::parent_chain(name) {
                let bound = crate::vector_source::bound_in(txn, &collections, db, ancestor)?;
                parent_bound = crate::ended_marks::later_floor(parent_bound, bound);
            }
            let parent_floor = match parent_bound {
                // Parent ended by the register: refuse the shadow as history and never store `Hlc::MAX` as a floor.
                Some(crate::ended_marks::Floor::Ended) => return Ok(InTxn::History),
                Some(crate::ended_marks::Floor::At(bound)) => {
                    if !log
                        && let Some(created) = origin
                        && created <= bound
                    {
                        return Ok(InTxn::History);
                    }
                    Some(bound)
                }
                None => None,
            };
            let incarnation_floor = incarnation_floor.max(parent_floor);

            // A shadow from elsewhere whose parent (or ancestor) this node has buried
            // since the shadow was created is a life that drop ended, though
            // the shadow holds no tombstone of its own: a node that never held
            // the shadow buries none.
            if !log
                && let Some(created) = origin
                && kimmy_core::summary_meta::parent_chain(name).into_iter().any(|base| {
                    collections.get((db, base)).ok().flatten().is_none()
                        && crate::ended_marks::ended_at(txn, CollectionId::derive(db, base))
                            .ok()
                            .flatten()
                            .is_some_and(|buried| created <= buried.hlc)
                })
            {
                return Ok(InTxn::History);
            }

            // And one whose parent (or ancestor) NAME is swapped here: the swap discarded the
            // parent's vector/summary configuration, so the shadow has no parent to serve. Judged
            // under the writer, walking `parent_chain` with the catalogue already open (a table
            // opened twice in a write transaction is an error in redb).
            if !log && origin.is_some() {
                for base in kimmy_core::summary_meta::parent_chain(name) {
                    if collections.get((db, base))?.is_none()
                        && crate::register::is_swapped_with(txn, &collections, db, base)?
                    {
                        return Ok(InTxn::History);
                    }
                }
            }

            // The derivation is a 64-bit hash, so a collision is possible in
            // principle. Checked rather than trusted, because the failure would
            // be two unrelated collections quietly sharing storage — refusing
            // to create the second one is recoverable, merging them is not.
            // Looked up in O(1) from the in-memory `collection_names` (plus
            // pending changes in this transaction) and verified by a single
            // point read of `COLLECTIONS` on hit, rather than scanning and
            // deserialising the whole catalogue on every create.
            let candidate = txn
                .collections_written
                .lock()
                .get(&id)
                .map(|kept| Arc::clone(kept.name()))
                .or_else(|| {
                    if txn.collections_removed.lock().contains(&id) {
                        None
                    } else {
                        self.collection_names.name_of(id)
                    }
                })
                .filter(|other| other.0 != db || other.1 != name);
            if let Some(other) = candidate
                && let (other_db, other_name) = &*other
                && let Some(raw) = collections.get((other_db.as_str(), other_name.as_str()))?
            {
                let other: CollectionMeta = serde_json::from_slice(raw.value())?;
                if other.id == id {
                    return Err(StorageError::Corrupt(format!(
                        "collection id for {db}.{name} collides with {other_db}.{other_name}; rename one of them"
                    )));
                }
            }

            // What a drop left under this id is the drop purger's to remove
            // (ADR-158, ADR-189). Created over it, the new incarnation would
            // inherit a life that has ended: documents answering queries under
            // ids this collection never wrote. So the creation is refused while
            // any remain, and asks for this id to be purged next. It does not
            // remove them itself, which takes as long as the dropped collection
            // was large and held whoever asked — a client's request, or a
            // replication round — for all of it. Judged here, under the writer
            // and after `history`, so a creation that is history creates
            // nothing and waits on nothing, and no collection stands under the
            // id (the collision check above). Two seeks.
            let docs = txn.open_table(tables::DOCS)?;
            let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
            if docs.range(doc_range(id))?.next().is_some()
                || indexes.range(index_range(id))?.next().is_some()
            {
                self.prioritise_purge(id);
                return Err(StorageError::CollectionPurging {
                    db: db.to_string(),
                    name: name.to_string(),
                    id,
                });
            }

            // Every check that ends the creation without a write is behind us:
            // the stamp is minted here, once, for the write that follows. It is minted
            // **above the floor the life takes**, on every route (ADR-236), as a local
            // drop is minted above the life it buries: a tombstone this member
            // recorded without witnessing it (a scoped page's drop its sender's
            // coverage did not name) can stand above the clock. A local creation below
            // its own floor is history on every other member, its writes with it; and
            // a life installed from elsewhere (a page, an entry) over a floor the clock
            // trails took this member's next write into it below the floor, history on
            // every other member too. So the clock passes the floor at install, as
            // ADR-233's witnesses and its restart rule pass it.
            let stamp = match (mint(), incarnation_floor) {
                (stamp, Some(floor)) if stamp.hlc <= floor => {
                    self.next_stamp_above(Some(Stamp::new(floor, self.node_id, self.epoch)))
                }
                (stamp, _) => stamp,
            };

            // `created` is the stamp of the create that produced this
            // incarnation *at its origin* — for a replicated create, the
            // entry's stamp rather than this node's clock at apply time. A
            // replayed drop is judged against it, and a local clock would
            // misjudge a legitimate drop stamped just before a late apply.
            let mut meta =
                CollectionMeta::new(id, db, name, origin.unwrap_or(stamp.hlc), incarnation_floor);
            meta.merge_policy = policy;
            meta.append_only = append_only;
            meta.merge_policy_at = Some(origin.unwrap_or(stamp.hlc));
            // R is the creator's, carried by the creation: a `field` collection created here takes this
            // member's default (its caller passed it), one created from an entry or a page takes the value
            // that came with it, and never this member's own.
            meta.join_retention_ms =
                join_retention_ms.filter(|_| policy == kimmy_core::MergePolicy::Field);
            meta.loss_limits = loss_limits.filter(|_| policy == kimmy_core::MergePolicy::Field);
            // What a stage's creation carries of its target is judged by the floor this life takes, as the sweep of a drop met after the
            // stage judges it: one stamped at or below the floor (the database's drop, a drop of this id) is of a life that ended, and the
            // stage is not made with it. So a member that met the drop first and one that met the stage first hold the same definitions.
            // A logical drop of the name is not judged here: a hidden stage keeps its copy under one on every route (this entry, met
            // before the drop or after it, and a page, which judges a stage no binding names as the entry does), and the flip that makes
            // the stage visible floors the copy at the drop on every member.
            let carried_floor = stage.as_ref().and(incarnation_floor);
            let ended = |at: Stamp| carried_floor.is_some_and(|floor| at.hlc <= floor);
            let validator = validator.filter(|(_, at)| !ended(at.unwrap_or(stamp)));
            // A stage's creation (its stamp and deadline) is fixed for the life (ADR-272), and the register keeps it for longer
            // than the collection lives.
            if let Some(arg) = stage {
                meta.stage = Some(kimmy_core::StageMeta {
                    created: arg.created.unwrap_or(stamp),
                    info: arg.info,
                });
                // The target's definitions, made with the stage: it is empty, so they build over nothing, and every staged row keeps
                // them. Whether an indexed field has held an array is this collection's own observation, which starts fresh.
                meta.indexes = arg
                    .indexes
                    .into_iter()
                    .filter(|index| !index.created.is_some_and(ended))
                    .map(|index| kimmy_core::IndexMeta { multikey: false, ..index })
                    .collect();
            }
            if let Some(kept) = &meta.stage {
                crate::register::write_stage_row(txn, db, name, kept)?;
            }
            // A validator the collection is created with is written with it, stamped
            // by the creation that carries it (the entry's stamp from elsewhere, this
            // creation's own here), so no state holds the collection without it.
            if let Some((spec, at)) = validator {
                meta.validator = Some(spec.clone());
                meta.validator_changed = Some(at.unwrap_or(stamp));
            }
            collections.insert((db, name), serde_json::to_vec(&meta)?.as_slice())?;
            // A name dropped and created again derives the same id: the new
            // incarnation starts with no digest row, so the old one's highest
            // stamps do not make it look busy (B3 design 2.1).
            crate::live_digest::reset(txn, id)?;
            txn.note_collection_written(&meta);
            if let Some(logical) = kimmy_core::swap::logical_of_stage(name) {
                txn.note_unbound_stage_logical(db, logical);
            }
            // A collection arrives: the stored visibility row of its name may no longer be what the name serves (a stage whose binding is
            // in effect, made alive after it), so it goes, and the pass writes it again where it runs (ADR-272; Q6.6, the resolve row)
            crate::register::forget_visible_row(txn, db, name)?;
            // The base options a LOCAL creation fixed, kept for the name's id: what a later fact that names the collection by
            // id needs to make it again once it is gone. A creation from elsewhere is kept by its route, with the creation's own `Hlc`
            // (the entry's stamp, or the page's policy stamp held to its sender's coverage), through `note_creation_seen`: `origin` is a
            // page's `created` there, which sits too low after a later creation and too high after a re-dated life.
            if origin.is_none() {
                crate::register::note_base_options(
                    txn,
                    &crate::register::BaseOptions::of_meta(&meta),
                )?;
            }
            // A life created over its database's tombstone takes a tombstone of its
            // own at the database's drop, with its shadow's, which is what the
            // database's sweep gives every life it leaves standing (ADR-229 item 4).
            // One rule for the table, whichever this member had first, the creation
            // or the drop (ADR-236): the floor above refuses the same things, but the
            // tombstone is what the existence half reads and a whole page carries.
            if let Some(at) = database_dropped {
                let mut ids = vec![id];
                for shadow in kimmy_core::summary_meta::dependent_shadow_names(name) {
                    ids.push(CollectionId::derive(db, &shadow));
                }
                for id in ids {
                    let _ = crate::ended_marks::record_collection_drop_in(
                        txn,
                        crate::ended_marks::Cause::Database,
                        id,
                        None,
                        &at,
                    )?;
                }
            }
            (meta, stamp)
        };

        // A collection made with a bound over a vector shadow this member already holds writes what the shadow owes
        // of it here, in the commit that makes the collection (ADR-231).
        self.owe_a_held_shadow_in_txn(txn, &meta)?;

        // Databases are created implicitly by their first collection.
        {
            let mut dbs = txn.open_table(tables::DATABASES)?;
            if dbs.get(db)?.is_none() {
                let db_meta = DatabaseMeta { name: db.to_string(), created: stamp.hlc };
                dbs.insert(db, serde_json::to_vec(&db_meta)?.as_slice())?;
            }
        }

        let logged = if log {
            let entry = ddl_entry(
                stamp,
                OpKind::CreateCollection,
                meta.id,
                &kimmy_core::CollectionCreate {
                    db: db.to_string(),
                    name: name.to_string(),
                    merge_policy: policy,
                    validator: validator.map(|(spec, _)| spec.clone()),
                    join_retention_ms: meta.join_retention_ms,
                    loss_limits: meta.loss_limits,
                    stage: meta.stage.map(|kept| kept.info),
                    // a stage's definitions, and its validator's own stamp, ride in its creation; an ordinary creation's bytes are
                    // what they always were
                    indexes: if meta.stage.is_some() { meta.indexes.clone() } else { Vec::new() },
                    validator_changed: meta.stage.and(meta.validator_changed),
                    append_only: meta.append_only,
                },
            )?;
            append_oplog(txn, &entry)?;
            Some(entry)
        } else {
            None
        };
        Ok(InTxn::Created(Box::new(meta), logged))
    }

    /// The bound-out burial (ADR-272, decision 5; Q6.4 item 1), in the transaction in which a register event of `logical` took
    /// effect: the physicals the visible event leaves behind are buried, unconditionally (never `drop_keeping_later_writes`, which
    /// leaves a zombie physical named exactly like the logical name) and only when the visible physical is alive here
    /// ([`kimmy_core::register_state::Timeline::burials`]). It is every member's own judgement of the same events, so it mints no
    /// drop entry; the burial is finished (the rows handed to the purger) when the transaction commits.
    /// The register events of `logical` in effect, and the readiness of the identity and of every physical they name, as the
    /// writer sees them.
    pub(crate) fn register_view_in_txn(
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
    ) -> Result<(
        kimmy_core::register_state::Timeline,
        std::collections::HashMap<String, kimmy_core::register_state::Ready>,
    )> {
        use kimmy_core::register_state::Ready;
        let timeline = crate::register::timeline(txn, db, logical)?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let mut ready: std::collections::HashMap<String, Ready> = Default::default();
        for physical in std::iter::once(logical)
            .chain(timeline.events().iter().filter_map(|(_, event)| event.physical()))
        {
            let alive = collections.get((db, physical))?.is_some();
            ready.insert(physical.to_string(), if alive { Ready::Alive } else { Ready::Buried });
        }
        Ok((timeline, ready))
    }

    /// The collections a client can name in `db`, as the names clients use (decision 15; Q6.4 item 1d): every collection that is not
    /// hidden, and for each hidden physical (a stage, a recreation) the logical name it answers to, once the register makes it
    /// visible, under that name. A stage that is not the visible physical of its name, and one that has been buried out, are not
    /// listed. Each is the collection's own metadata, named by the logical name.
    pub fn list_logical_collections(&self, db: &str) -> Result<Vec<CollectionMeta>> {
        let mut out = Vec::new();
        for collection in self.list_collections(db)? {
            if !kimmy_core::is_hidden_name(&collection.name) {
                out.push(collection);
                continue;
            }
            let logical = kimmy_core::swap::logical_of_stage(&collection.name)
                .or_else(|| kimmy_core::logical_of_recreation(&collection.name))
                .map(str::to_string);
            let Some(logical) = logical else { continue };
            let logical = logical.as_str();
            // listed only if the register makes it the physical the name answers from
            match self.resolve(db, logical) {
                Ok(resolved) if resolved.physical == collection.name => {
                    let mut meta = collection;
                    meta.name = logical.to_string();
                    out.push(meta);
                }
                Ok(_) | Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(out)
    }

    /// The local create of a name that has register events, under the writer `txn` holds (decision 6; Q6.4 item 1c): refused as
    /// any create of a name that answers is; otherwise a NEW physical collection named by its own event
    /// ([`kimmy_core::recreation_name`]), born at its stamp, ONE `CreateCollection` entry for it, and the `Create` event of the
    /// logical name put in effect and settled, in one commit. The stamp is minted above everything the register holds.
    #[allow(clippy::too_many_arguments)]
    fn recreate_swapped_name(
        &self,
        mut txn: WriteTxn<'_>,
        db: &str,
        name: &str,
        validator: Option<(&kimmy_core::ValidatorSpec, Option<Stamp>)>,
        policy: kimmy_core::MergePolicy,
        join_retention_ms: Option<u64>,
        loss_limits: Option<kimmy_core::LossLimits>,
        append_only: bool,
    ) -> Result<Option<CollectionMeta>> {
        use kimmy_core::register_state::Ready;
        // a recreation is a swap's mint
        txn.commits_flushed();
        let (timeline, ready) = Self::register_view_in_txn(&txn, db, name)?;
        let visible = timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried));
        if visible.physical(name).is_some_and(|p| ready.get(p) == Some(&Ready::Alive)) {
            txn.abort()?;
            return Err(CoreError::CollectionExists {
                db: db.to_string(),
                collection: name.to_string(),
            }
            .into());
        }
        let stamp = self.next_stamp_above(timeline.events().last().map(|(stamp, _)| *stamp));
        let physical = kimmy_core::recreation_name(name, &stamp);
        match self.create_collection_in_txn(
            &txn,
            db,
            &physical,
            true,
            None,
            &|_| false,
            || stamp,
            validator,
            policy,
            join_retention_ms,
            loss_limits,
            None,
            append_only,
        )? {
            InTxn::Created(meta, logged) => {
                crate::register::put(
                    &txn,
                    db,
                    name,
                    stamp,
                    kimmy_core::RegisterEvent::Create { physical: physical.clone() },
                )?;
                let _ = self.settle_noted_names_in_txn(&txn)?;
                let meta = {
                    let collections = txn.open_table(tables::COLLECTIONS)?;
                    match collections.get((db, physical.as_str()))? {
                        Some(raw) => serde_json::from_slice::<CollectionMeta>(raw.value())?,
                        None => *meta,
                    }
                };
                txn.commit()?;
                if let Some(entry) = logged {
                    self.publish(vec![entry]);
                }
                self.finish_what_a_held_shadow_owes(db, &meta.name)?;
                info!(db, collection = name, id = %meta.id, "recreated collection");
                Ok(Some(meta))
            }
            InTxn::Exists | InTxn::History => {
                txn.abort()?;
                Err(StorageError::Corrupt(format!(
                    "the physical {physical} of a recreate of {db}.{name} was found, or judged history, at its own stamp"
                )))
            }
        }
    }

    /// The local drop of a name that was swapped (decision 6; Q6.4 item 1b): ONE `DropCollection` entry addressed to the
    /// logical name, a logical drop put in effect through the register's one door and settled in the same commit, so the
    /// physical the name serves goes, whichever it is, and the entry says so on every other member. `None`, having written
    /// nothing, when the name was never swapped here (the ordinary drop is the caller's); `Some(false)` when the name serves
    /// nothing.
    fn drop_swapped_name(&self, db: &str, name: &str) -> Result<Option<bool>> {
        {
            let txn = self.db.begin_read()?;
            if !crate::register::is_swapped(&txn, db, name)? {
                return Ok(None);
            }
        }
        use kimmy_core::register_state::{Ready, Visible};
        let mut txn = self.begin_write_as(WriterHolder::Ddl, Continuing::No)?;
        // the drop of a swapped name is a swap's mint
        txn.commits_flushed();
        if !crate::register::is_swapped_in(&txn, db, name)? {
            txn.abort()?;
            return Ok(None);
        }
        let (timeline, ready) = Self::register_view_in_txn(&txn, db, name)?;
        let visible = timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried));
        if matches!(visible, Visible::Dropped { .. })
            || visible.physical(name).is_none_or(|p| ready.get(p) != Some(&Ready::Alive))
        {
            txn.abort()?;
            return Ok(Some(false));
        }
        // above everything the name's register holds and above the life it ends (ADR-226, ADR-236)
        let created = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let served = visible.physical(name).unwrap_or(name);
            match collections.get((db, served))? {
                Some(v) => {
                    let meta: CollectionMeta = serde_json::from_slice(v.value())?;
                    Some(Stamp::new(meta.created, self.node_id, self.epoch))
                }
                None => None,
            }
        };
        let floor =
            timeline.events().last().map(|(stamp, _)| *stamp).into_iter().chain(created).max();
        let stamp = self.next_stamp_above(floor);
        crate::register::put(&txn, db, name, stamp, kimmy_core::RegisterEvent::LogicalDrop)?;
        let entry = ddl_entry(
            stamp,
            OpKind::DropCollection,
            CollectionId::derive(db, name),
            &kimmy_core::CollectionRef::new(db, name),
        )?;
        append_oplog(&txn, &entry)?;
        txn.commit()?;
        self.publish(vec![entry]);
        info!(db, collection = name, "dropped the swapped name");
        Ok(Some(true))
    }

    /// Abandon the stage `physical` of `db` (`AbandonStage`, ADR-272 decision 9): a stage this member made under its current origin, that
    /// stands here (an abandon this member kept would have buried it), and that no binding known here names, in effect or parked. A stage
    /// of an earlier epoch is never this origin's, so a member restored, rewound or wiped and rejoined abandons none of them. All of it is
    /// asked again here, under the writer, whatever the caller read before: a binding can arrive between the two. The entry is minted above the
    /// stage's creation and flushed before it is visible; in its own transaction the stage's row keeps it, and the commit's settle pass
    /// buries the stage (`kimmy_out_buried_total{cause="orphan"}`). Answers whether it abandoned the stage.
    ///
    /// `may_run` is the caller's gate (the replay of this origin settled, no catching-up marker, no guard hold), read here under the
    /// writer immediately before the mint: a shut gate abandons nothing, and neither does a member whose own stamps peers would refuse
    /// ([`Self::own_stamps_refusal`]), as it makes no schema change a client asks for. What remains is the time between that read and the commit, in
    /// which a tick can set the marker or the guard can hold the member without the writer; anything a pull or the replay applies takes
    /// the writer, so it lands after the abandon, as it would had it arrived a moment later.
    pub fn abandon_stage_of_this_origin(
        &self,
        db: &str,
        physical: &str,
        may_run: &dyn Fn() -> bool,
    ) -> Result<bool> {
        let Some(logical) = kimmy_core::swap::logical_of_stage(physical) else {
            return Err(CoreError::Unsupported(format!(
                "{physical} is not a stage's name (it carries no {})",
                kimmy_core::STAGE_NAME_MARK
            ))
            .into());
        };
        let id = CollectionId::derive(db, physical);
        let mut txn = self.begin_write_as(WriterHolder::Ddl, Continuing::No)?;
        // an abandon is a swap's mint
        txn.commits_flushed();
        self.abandon_rechecks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(row) = crate::register::stage_row_named(&txn, id)? else {
            txn.abort()?;
            return Ok(false);
        };
        let standing = txn.open_table(tables::COLLECTIONS)?.get((db, physical))?.is_some();
        let bound = |timeline: kimmy_core::register_state::Timeline| {
            timeline.earliest_binding_of(physical).is_some()
        };
        // a member whose own stamps peers would refuse mints no abandon, as it makes no schema change a client asks for: the peers
        // would hold it back
        if !may_run()
            || self.own_stamps_refusal().is_some()
            || row.meta.created.origin() != self.origin()
            || !standing
            || bound(crate::register::timeline(&txn, db, logical)?)
            || bound(crate::register::parked(&txn, db, logical)?)
        {
            txn.abort()?;
            return Ok(false);
        }
        let entry = self.abandon_stage_in_txn(&mut txn, db, logical, physical, row.meta.created)?;
        txn.commit()?;
        self.stage_book.settle(db, physical);
        self.publish(vec![entry]);
        info!(
            db,
            stage = physical,
            "abandoned a stage of this member's origin that no binding names"
        );
        Ok(true)
    }

    /// Mint an `AbandonStage` inside an already-open write transaction, ensuring the commit is
    /// flushed. Returns the oplog entry for the caller to publish after committing.
    fn abandon_stage_in_txn(
        &self,
        txn: &mut WriteTxn<'_>,
        db: &str,
        logical: &str,
        physical: &str,
        stage_created: Stamp,
    ) -> Result<OplogEntry> {
        txn.commits_flushed();
        #[cfg(any(test, feature = "test-hooks"))]
        self.fail_if_armed(FailPoint::OutStageAbandon)?;
        let stamp = self.next_stamp_above(Some(stage_created));
        crate::register::note_abandon(txn, db, physical, stamp)?;
        let entry = ddl_entry(
            stamp,
            OpKind::AbandonStage,
            CollectionId::derive(db, logical),
            &kimmy_core::StageAbandon { db: db.to_string(), physical: physical.to_string() },
        )?;
        append_oplog(txn, &entry)?;
        Ok(entry)
    }

    /// How many binds have read their target under the writer to compare it with the stage's snapshot, since start.
    pub fn bind_target_rechecks(&self) -> u64 {
        self.bind_rechecks.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Run `hook` once, in the next [`Engine::begin_out_stage`], after the stage exists and before it returns, outside any
    /// transaction. A change made by the hook is one made while the job runs: the stage's snapshot of the target is already taken.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn after_next_out_stage_made(&self, hook: impl FnOnce() + Send + 'static) {
        *self.after_out_stage_hook.lock() = Some(Box::new(hook));
    }

    /// Start a replacing `$out` staging collection and return the move-only [`PendingBind`] token
    /// that authorizes binding or abandoning it.
    pub fn begin_out_stage(
        &self,
        db: &str,
        logical: &str,
        policy: kimmy_core::MergePolicy,
        deadline: Hlc,
        target_existed_at_start: bool,
    ) -> Result<PendingBind> {
        CoreError::refuse_stage_name(logical)?;
        let stamp = self.next_stamp();
        let physical = kimmy_core::stage_name(logical, &stamp);
        let stage_meta = self.create_stage(db, &physical, policy, deadline)?;
        #[cfg(any(test, feature = "test-hooks"))]
        {
            let hook = self.after_out_stage_hook.lock().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        Ok(PendingBind {
            db: db.to_string(),
            logical: logical.to_string(),
            physical,
            stage_meta,
            target_existed_at_start,
            book: Arc::clone(&self.stage_book),
            settled: false,
        })
    }

    /// Abandon an in-flight replacing `$out` stage before binding (for example, when filling the
    /// stage fails or the request is cut short). Consumes the [`PendingBind`] token by value.
    ///
    /// A stage this call cannot abandon here (the writer is busy, this member's own stamps are
    /// refused, the mint failed) is not settled: the token's drop hands it to the scan that abandons
    /// the stages of this member's origin, which does it as soon as this member may mint again.
    pub fn abandon_out_stage(&self, mut pending: PendingBind) -> Result<bool> {
        let abandoned = self.abandon_stage_of_this_origin(&pending.db, &pending.physical, &|| true);
        pending.settled = matches!(abandoned, Ok(true));
        abandoned
    }

    /// Bind a replacing `$out`'s staging collection to its logical name in one flushed
    /// transaction, or abandon it in that same transaction if the target changed, gained vectors,
    /// has a parked logical drop or recreation, or the stage's deadline has passed.
    ///
    /// Consumes [`PendingBind`] by value so no caller can bind a stage twice. A writer that stays
    /// busy is waited for while the stage's own deadline stands: no bind can be valid after it. Where
    /// the bind ends without binding or abandoning (the writer never freed, this member's own stamps
    /// refused, an error), the stage is not settled and the token's drop hands it to the scan.
    pub fn bind_out_stage(&self, mut pending: PendingBind) -> Result<Stamp> {
        let deadline_ms = pending
            .stage_meta
            .stage
            .map_or(0, |stage| stage.info.effective_deadline(&stage.created).wall_ms);
        let mut settled = false;
        let bound = loop {
            let attempt = self.bind_out_stage_inner(
                &pending.db,
                &pending.logical,
                &pending.physical,
                pending.target_existed_at_start,
                &mut settled,
            );
            if matches!(attempt, Err(StorageError::WriterBusy { .. }))
                && physical_now_ms() < deadline_ms
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
                continue;
            }
            break attempt;
        };
        if matches!(bound, Err(StorageError::WriterBusy { .. })) {
            // the deadline passed with the writer busy: no bind can be valid now, so the stage is abandoned if the writer is free
            // for it, and handed to the scan if it is not
            settled = matches!(
                self.abandon_stage_of_this_origin(&pending.db, &pending.physical, &|| true),
                Ok(true)
            );
        }
        pending.settled = settled;
        bound
    }

    /// Test-only entry into [`Self::bind_out_stage_inner`] without a [`PendingBind`] token, so
    /// tests can exercise the runtime single-binding guard against a stage that was already bound
    /// or abandoned.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn bind_out_stage_raw_for_test(
        &self,
        db: &str,
        logical: &str,
        physical: &str,
        target_existed_at_start: bool,
    ) -> Result<Stamp> {
        self.bind_out_stage_inner(db, logical, physical, target_existed_at_start, &mut false)
    }

    fn bind_out_stage_inner(
        &self,
        db: &str,
        logical: &str,
        physical: &str,
        target_existed_at_start: bool,
        settled: &mut bool,
    ) -> Result<Stamp> {
        CoreError::validate_name(db)?;
        CoreError::refuse_stage_name(logical)?;
        self.refuse_ddl_if_own_stamps_would_be_refused()?;
        if kimmy_core::swap::logical_of_stage(physical) != Some(logical) {
            return Err(StorageError::Corrupt(format!(
                "stage `{physical}` does not belong to logical collection `{db}`.`{logical}`"
            )));
        }

        let stage_id = CollectionId::derive(db, physical);
        let mut txn = self.begin_write_as(WriterHolder::Ddl, Continuing::No)?;
        txn.commits_flushed();

        // Re-check clock health under the writer before writing any register event.
        if let Err(e) = self.refuse_ddl_if_own_stamps_would_be_refused() {
            txn.abort()?;
            return Err(e);
        }

        // Single-binding runtime guard: refuse without abandoning if the stage does not belong to
        // this origin, is no longer alive, or already has a binding in effect or parked.
        let stage_row = crate::register::stage_row_named(&txn, stage_id)?;
        let stage_meta: Option<CollectionMeta> = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            match collections.get((db, physical))? {
                Some(v) => Some(serde_json::from_slice(v.value())?),
                None => None,
            }
        };
        let timeline = crate::register::timeline(&txn, db, logical)?;
        let parked = crate::register::parked(&txn, db, logical)?;
        let already_bound = timeline.earliest_binding_of(physical).is_some()
            || parked.earliest_binding_of(physical).is_some();

        // A refusal that is an ordinary event comes before the single-binding guard, which refuses what only a bug of the executor
        // can reach: a stage this member made, never bound and never abandoned, whose deadline has passed here (a peer whose clock is
        // ahead bound above it and buried it, or this member's own clock ran past it) is the deadline's refusal, whether or not the stage
        // still stands. The stage is abandoned where it stands; a buried one has nothing left to abandon.
        let bind_stamp = self.next_stamp_above(stage_row.as_ref().map(|row| row.meta.created));
        if let Some(row) = &stage_row
            && row.meta.created.origin() == self.origin()
            && !already_bound
            && row.abandoned.is_none()
            && !kimmy_core::register_state::valid_binding(
                &bind_stamp,
                &row.meta.created,
                &row.meta.info,
            )
        {
            if stage_meta.is_some() {
                let entry =
                    self.abandon_stage_in_txn(&mut txn, db, logical, physical, row.meta.created)?;
                txn.commit()?;
                self.publish(vec![entry]);
            } else {
                txn.abort()?;
            }
            self.stage_book.settle(db, physical);
            *settled = true;
            return Err(CoreError::DeadlineExceeded.into());
        }

        let (stage_row, stage_meta) = match (stage_row, stage_meta) {
            (Some(row), Some(meta))
                if row.meta.created.origin() == self.origin()
                    && !already_bound
                    && row.abandoned.is_none() =>
            {
                (row, meta)
            }
            // A database drop during the job buries both the target and the stage without
            // setting `abandoned` or binding the stage. That is a 409 `dropped` target change,
            // not a single-binding guard violation.
            (Some(row), None)
                if row.meta.created.origin() == self.origin()
                    && !already_bound
                    && row.abandoned.is_none()
                    && target_existed_at_start
                    && Self::resolve_visible_in_write(&txn, db, logical, &timeline)?.is_none() =>
            {
                txn.abort()?;
                self.out_target_changed[crate::OutTargetChange::Dropped.index()]
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.stage_book.settle(db, physical);
                *settled = true;
                return Err(StorageError::OutTargetChanged {
                    db: db.to_string(),
                    logical: logical.to_string(),
                    what: crate::OutTargetChange::Dropped,
                    detail: "the target database was dropped while the $out ran".into(),
                });
            }
            (row, meta) => {
                txn.abort()?;
                let why = if already_bound {
                    format!("a second binding of stage `{db}`.`{physical}` was attempted")
                } else if row.as_ref().is_some_and(|r| r.abandoned.is_some()) {
                    format!("stage `{db}`.`{physical}` was already abandoned")
                } else if row.as_ref().is_some_and(|r| r.meta.created.origin() != self.origin()) {
                    format!("stage `{db}`.`{physical}` was not created by this member's origin")
                } else if meta.is_none() {
                    format!("stage `{db}`.`{physical}` is not alive on this member")
                } else {
                    format!("stage `{db}`.`{physical}` has no stage row in the register")
                };
                #[cfg(all(debug_assertions, not(test), not(feature = "test-hooks")))]
                debug_assert!(false, "{why}");
                return Err(StorageError::Corrupt(why));
            }
        };

        // Resolve the target's currently visible physical inside this write transaction.
        let target_now = Self::resolve_visible_in_write(&txn, db, logical, &timeline)?;
        self.bind_rechecks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);

        // Vector re-check (ADR-272, decision 12): refuse and abandon if target gained vectors.
        if target_now.as_ref().is_some_and(|m| m.vector.is_some()) {
            let entry =
                self.abandon_stage_in_txn(&mut txn, db, logical, physical, stage_row.meta.created)?;
            txn.commit()?;
            self.stage_book.settle(db, physical);
            *settled = true;
            self.publish(vec![entry]);
            return Err(StorageError::OutTargetHasVectors {
                db: db.to_string(),
                logical: logical.to_string(),
            });
        }

        // Summary re-check (ADR-290): refuse and abandon if target gained summaries.
        if target_now.as_ref().is_some_and(|m| m.summary.is_some()) {
            let entry =
                self.abandon_stage_in_txn(&mut txn, db, logical, physical, stage_row.meta.created)?;
            txn.commit()?;
            self.stage_book.settle(db, physical);
            *settled = true;
            self.publish(vec![entry]);
            return Err(StorageError::OutTargetHasSummaries {
                db: db.to_string(),
                logical: logical.to_string(),
            });
        }

        // Append-only re-check: refuse and abandon if target became append_only before bind.
        if target_now.as_ref().is_some_and(|m| m.append_only) {
            let entry =
                self.abandon_stage_in_txn(&mut txn, db, logical, physical, stage_row.meta.created)?;
            txn.commit()?;
            self.stage_book.settle(db, physical);
            *settled = true;
            self.publish(vec![entry]);
            return Err(StorageError::OutTargetAppendOnly {
                db: db.to_string(),
                logical: logical.to_string(),
            });
        }

        // Check parked logical drop or parked recreation (503 swap_in_progress, abandon in-txn,
        // does not increment kimmy_out_target_changed_total).
        let parked_change = parked
            .events()
            .iter()
            .rev()
            .find(|(_, ev)| {
                matches!(
                    ev,
                    kimmy_core::RegisterEvent::LogicalDrop
                        | kimmy_core::RegisterEvent::Create { .. }
                )
            })
            .map(|(stamp, _)| *stamp);
        if let Some(event) = parked_change {
            let entry =
                self.abandon_stage_in_txn(&mut txn, db, logical, physical, stage_row.meta.created)?;
            txn.commit()?;
            self.stage_book.settle(db, physical);
            *settled = true;
            self.publish(vec![entry]);
            return Err(StorageError::NameSuperseded {
                logical: logical.to_string(),
                event,
                parked: true,
            });
        }

        // Target existence and definition comparison by content.
        let target_change: Option<(crate::OutTargetChange, String)> =
            match (target_existed_at_start, &target_now) {
                (true, None) => Some((
                    crate::OutTargetChange::Dropped,
                    "the target collection was dropped while the $out ran".into(),
                )),
                (false, Some(_)) => Some((
                    crate::OutTargetChange::Indexes,
                    "the target collection was created while the $out ran".into(),
                )),
                (true, Some(now)) => {
                    if !target_options_equal(&stage_meta, now) {
                        Some((
                            crate::OutTargetChange::Options,
                            "the target collection's options changed while the $out ran".into(),
                        ))
                    } else if !target_indexes_equal(&stage_meta.indexes, &now.indexes) {
                        Some((
                            crate::OutTargetChange::Indexes,
                            "the target collection's indexes changed while the $out ran".into(),
                        ))
                    } else {
                        None
                    }
                }
                (false, None) => None,
            };

        if let Some((what, detail)) = target_change {
            let entry =
                self.abandon_stage_in_txn(&mut txn, db, logical, physical, stage_row.meta.created)?;
            txn.commit()?;
            self.out_target_changed[what.index()]
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.stage_book.settle(db, physical);
            *settled = true;
            self.publish(vec![entry]);
            return Err(StorageError::OutTargetChanged {
                db: db.to_string(),
                logical: logical.to_string(),
                what,
                detail,
            });
        }

        // All checks passed: mint BindCollection in this flushed transaction.
        let put = crate::register::put(
            &txn,
            db,
            logical,
            bind_stamp,
            kimmy_core::RegisterEvent::Bind { physical: physical.to_string() },
        )?;
        if !put.took_effect() {
            txn.abort()?;
            return Err(StorageError::Corrupt(format!(
                "local binding of `{db}`.`{physical}` did not take effect: {put:?}"
            )));
        }
        txn.note_register_effect(db, logical, bind_stamp);
        let entry = ddl_entry(
            bind_stamp,
            OpKind::BindCollection,
            CollectionId::derive(db, logical),
            &kimmy_core::CollectionBind {
                db: db.to_string(),
                name: logical.to_string(),
                physical: physical.to_string(),
            },
        )?;
        append_oplog(&txn, &entry)?;
        txn.commit()?;
        self.stage_book.settle(db, physical);
        *settled = true;
        self.publish(vec![entry]);
        Ok(bind_stamp)
    }

    /// Resolve a logical name's currently visible physical collection inside an open write
    /// transaction, using the already-loaded timeline so no table is opened twice.
    fn resolve_visible_in_write(
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
        timeline: &kimmy_core::register_state::Timeline,
    ) -> Result<Option<CollectionMeta>> {
        use kimmy_core::register_state::Visible;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let visible =
            Self::visible_of(timeline, |physical| Ok(collections.get((db, physical))?.is_some()))?;
        let physical = match &visible {
            Visible::Identity => logical,
            Visible::Bound { physical, .. } | Visible::Created { physical, .. } => {
                physical.as_str()
            }
            Visible::Dropped { .. } => return Ok(None),
        };
        match collections.get((db, physical))? {
            Some(v) => Ok(Some(serde_json::from_slice(v.value())?)),
            None => Ok(None),
        }
    }

    /// What `timeline` makes visible, given whether each physical it names stands. Readiness is read once per physical the register
    /// names, so a read error is an error and not a silent "buried". The one place a read and a write transaction both ask.
    fn visible_of(
        timeline: &kimmy_core::register_state::Timeline,
        alive: impl Fn(&str) -> Result<bool>,
    ) -> Result<kimmy_core::register_state::Visible> {
        use kimmy_core::register_state::Ready;
        let mut ready: std::collections::HashMap<String, Ready> = Default::default();
        for (_, event) in timeline.events() {
            if let Some(physical) = event.physical() {
                let standing = if alive(physical)? { Ready::Alive } else { Ready::Buried };
                ready.insert(physical.to_string(), standing);
            }
        }
        Ok(timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried)))
    }

    /// Whether this run made the stage `physical` of `db` ([`Self::create_stage`]): such a stage is its `$out`'s to bind or abandon, and
    /// the restart scan leaves it. A stage of an earlier run, or one the replay or a pull brought back, is the scan's.
    pub fn stage_made_this_run(&self, db: &str, physical: &str) -> bool {
        self.stage_book.contains(db, physical)
    }

    /// A receiver woken whenever a replacing `$out` ends without binding or abandoning its stage, and so hands it to the scan of this
    /// member's own stages (the drop of a [`PendingBind`]).
    pub fn subscribe_stage_orphans(&self) -> tokio::sync::watch::Receiver<u64> {
        self.stage_book.orphaned.subscribe()
    }

    /// How many times [`Self::abandon_stage_of_this_origin`] has asked under the writer whether it may abandon: a caller's own read
    /// is never the one the mint decides by.
    pub fn abandon_rechecks(&self) -> u64 {
        self.abandon_rechecks.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The stages of the logical name `logical` this member holds alive, each with the deadline its creation reads as
    /// ([`kimmy_core::StageInfo::effective_deadline`]): a prefix range of the collections table, the handful of stages a name has.
    fn held_stages_in_txn(
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
    ) -> Result<Vec<(String, Hlc)>> {
        let prefix = format!("{logical}{}", kimmy_core::swap::STAGE_NAME_MARK);
        let names: Vec<String> = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let mut names = Vec::new();
            for row in collections.range((db, prefix.as_str())..=(db, "\u{10FFFF}"))? {
                let (key, _) = row?;
                let name = key.value().1;
                if !name.starts_with(&prefix) {
                    break;
                }
                names.push(name.to_string());
            }
            names
        };
        let mut held = Vec::new();
        for name in names {
            if let Some(stage) = crate::register::stage_row(txn, CollectionId::derive(db, &name))? {
                held.push((name, stage.info.effective_deadline(&stage.created)));
            }
        }
        Ok(held)
    }

    /// Settle every swapped name noted in `txn` through the register function: writes `by_register` marks, `REGISTER_DROPS`,
    /// `REGISTER`'s logical drops, buries ended physicals (joining or writing post-drop rows), raises `definition_floor` to `L*`
    /// and floors held definitions, and updates `REGISTER_VISIBLE` — all in this single transaction.
    ///
    /// Returns `true` if any collection metadata or burial changed the catalogue (so the commit bumps `collections_generation`).
    pub(crate) fn settle_noted_names_in_txn(&self, txn: &WriteTxn<'_>) -> Result<bool> {
        let names = crate::ended_marks::take_names_to_settle(txn)?;
        if names.is_empty() {
            return Ok(false);
        }
        txn.settled_a_name.store(true, std::sync::atomic::Ordering::Relaxed);
        let effects = std::mem::take(&mut *txn.took_effect.lock());
        let mut changed = false;
        for (db, logical) in names {
            txn.note_unbound_stage_logical(&db, &logical);
            let (answer, physicals, definition_floor) =
                crate::ended_marks::fold_of_what_is_held(txn, &db, &logical)?;
            crate::ended_marks::write_settled_marks_and_drops(
                txn, &db, &logical, &answer, &physicals,
            )?;
            crate::register::sync_logical_drops_from_fold(txn, &db, &logical, &answer.register)?;
            let took_effect = effects.get(&(db.clone(), logical.clone()));
            changed |= Self::settle_register_from_fold_in_txn(
                txn,
                &db,
                &logical,
                &answer,
                definition_floor,
                took_effect,
            )?;
            // the swap's loss records that wait for a physical of the name the register here has come to know, and that is not alive here
            crate::out_loss::promote_known_of(txn, &db, &logical, &answer)?;
            // the writes the events in effect make late (decision 8): each one this member holds is judged once against them
            self.judge_superseded_in(txn, &db, &logical, &answer, crate::out_loss::Judging::Event)?;
        }
        if changed {
            txn.settled_changed.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        Ok(changed)
    }

    /// Bury any local non-served physical collection whose birth was compacted on the snapshot
    /// sender (identified via the carried `OUT_LATE_FROM` rows merged at the grant) through the
    /// normal burial path (`BuryCause::BoundOut`, never `Orphan`), and promote any waiting loss
    /// records in `OUT_LOSS_PENDING` for compacted physicals that are already absent locally.
    pub(crate) fn bury_compacted_physicals_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        covered: &[(CollectionId, Stamp, String, String)],
    ) -> Result<bool> {
        use kimmy_core::register_state::Ready;
        let hold_purge = txn.hold_purge.load(std::sync::atomic::Ordering::Relaxed);
        let mut wrote = false;
        for (phys_id, superseded, db, logical) in covered {
            let found = {
                let collections = txn.open_table(tables::COLLECTIONS)?;
                let mut hit: Option<(CollectionMeta, Vec<CollectionMeta>)> = None;
                for row in collections.iter()? {
                    let (_, value) = row?;
                    let meta: CollectionMeta = serde_json::from_slice(value.value())?;
                    if meta.id == *phys_id {
                        let shadows = Self::read_dependent_shadows_in_txn(
                            &collections,
                            &meta.db,
                            &meta.name,
                        )?;
                        hit = Some((meta, shadows));
                        break;
                    }
                }
                hit
            };
            let Some((meta, shadows)) = found else {
                crate::out_loss::promote_buried_in(txn, *phys_id)?;
                continue;
            };
            let is_served = {
                let timeline = crate::register::timeline(txn, db, logical)?;
                let collections = txn.open_table(tables::COLLECTIONS)?;
                let visible = timeline.visible(|p| {
                    if collections.get((db.as_str(), p)).ok().flatten().is_some() {
                        Ready::Alive
                    } else {
                        Ready::Buried
                    }
                });
                visible.physical(logical) == Some(meta.name.as_str())
            };
            if is_served {
                continue;
            }
            let physical = meta.name.clone();
            let shadow_ids: Vec<CollectionId> = shadows.iter().map(|s| s.id).collect();
            let buried = self.bury_standing_in_txn(
                txn,
                db,
                &physical,
                meta,
                shadows,
                Some(*superseded),
                crate::ended_marks::Cause::Register,
            )?;
            // Record a durable parent-drop mark for any buried dependent shadow so `owed_purges()`
            // and retention's `owed_ids` rediscover unpurged shadow rows across restarts
            // (`OUT_LATE_FROM` carries the parent physical id itself).
            for sid in shadow_ids {
                let _ = crate::ended_marks::record_collection_drop_in(
                    txn,
                    crate::ended_marks::Cause::Parent,
                    sid,
                    None,
                    superseded,
                )?;
            }
            let deferral = self.purge_deferral_ms.load(std::sync::atomic::Ordering::Relaxed);
            if hold_purge || deferral > 0 {
                let not_before = if hold_purge {
                    u64::MAX
                } else {
                    self.clock_bound_now_ms().saturating_add(deferral)
                };
                let mut rows = txn.open_table(tables::PURGE_NOT_BEFORE)?;
                for id in &buried.buried {
                    let later = rows.get(id.0)?.is_none_or(|held| held.value() < not_before);
                    if later {
                        rows.insert(id.0, not_before)?;
                    }
                }
            }
            txn.burials.lock().push((
                db.clone(),
                physical,
                buried,
                BuryCause::BoundOut,
                BuryCause::BoundOut,
                true,
            ));
            txn.settled_changed.store(true, std::sync::atomic::Ordering::Relaxed);
            wrote = true;
        }
        Ok(wrote)
    }

    /// Two-sided `buried_here` predicate for compacted swap physicals (read transaction):
    /// true iff `(db, name)` is NOT standing in `COLLECTIONS` and either `OUT_LATE_FROM[id]` is
    /// present or `name` is a shadow (including nested `.__summaries.__vectors`) with an absent
    /// ancestor having `OUT_LATE_FROM[ancestor_id]`.
    pub(crate) fn is_compacted_buried_in_read(
        txn: &redb::ReadTransaction,
        db: &str,
        name: &str,
        id: CollectionId,
    ) -> Result<bool> {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        if collections.get((db, name))?.is_some() {
            return Ok(false);
        }
        if crate::out_loss::has_late_from_read(txn, id)? {
            return Ok(true);
        }
        for parent in kimmy_core::summary_meta::parent_chain(name) {
            if collections.get((db, parent))?.is_none()
                && crate::out_loss::has_late_from_read(txn, CollectionId::derive(db, parent))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Two-sided `buried_here` predicate for compacted swap physicals (write transaction).
    pub(crate) fn is_compacted_buried_in_write(
        txn: &crate::capture::Txn,
        db: &str,
        name: &str,
        id: CollectionId,
    ) -> Result<bool> {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        if collections.get((db, name))?.is_some() {
            return Ok(false);
        }
        drop(collections);
        if crate::out_loss::has_late_from_write(txn, id)? {
            return Ok(true);
        }
        for parent in kimmy_core::summary_meta::parent_chain(name) {
            if txn.open_table(tables::COLLECTIONS)?.get((db, parent))?.is_none()
                && crate::out_loss::has_late_from_write(txn, CollectionId::derive(db, parent))?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// [`Self::is_compacted_buried_in_read`] in a read transaction of its own.
    pub(crate) fn is_compacted_buried(
        &self,
        db: &str,
        name: &str,
        id: CollectionId,
    ) -> Result<bool> {
        let txn = self.db.begin_read()?;
        Self::is_compacted_buried_in_read(&txn, db, name, id)
    }

    /// Apply the register function's settled `answer` for `(db, logical)` in `txn`: buries every standing physical ended by
    /// `answer.dead` or `answer.superseded`, joins definitions into the visible physical or writes/floors the post-drop row,
    /// raises `definition_floor` to `definition_floor` (`L*`) and floors held definitions, and writes `REGISTER_VISIBLE`.
    fn settle_register_from_fold_in_txn(
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
        answer: &kimmy_core::register_function::Answer,
        definition_floor: Option<Hlc>,
        took_effect: Option<&std::collections::BTreeSet<Stamp>>,
    ) -> Result<bool> {
        use kimmy_core::register_function::{FoldEvent, Serves};
        use kimmy_core::register_state::{Ready, Visible};
        let hold_purge = txn.hold_purge.load(std::sync::atomic::Ordering::Relaxed);

        let mut changed = false;
        let is_alive = |physical: &str| -> Result<bool> {
            Ok(txn.open_table(tables::COLLECTIONS)?.get((db, physical))?.is_some())
        };
        let newest_event = crate::register::newest_stored_event(txn, db, logical)?;
        let visible = if answer.register.is_empty() {
            if newest_event.is_some() {
                let (timeline, mut ready) = Self::register_view_in_txn(txn, db, logical)?;
                for (physical, _) in &Self::held_stages_in_txn(txn, db, logical)? {
                    ready.entry(physical.clone()).or_insert(Ready::Alive);
                }
                for dead_physical in answer.dead.keys() {
                    ready.insert(dead_physical.clone(), Ready::Buried);
                }
                timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried))
            } else {
                Visible::Identity
            }
        } else {
            match &answer.serves {
                Serves::Stage(p) if is_alive(p)? => {
                    let stamp = answer
                        .register
                        .iter()
                        .rev()
                        .find_map(|(s, e)| match e {
                            FoldEvent::Bind { physical } if physical == p => Some(*s),
                            _ => None,
                        })
                        .unwrap_or_else(|| answer.register.last().expect("non-empty").0);
                    Visible::Bound { physical: p.clone(), stamp }
                }
                Serves::Recreation(p) if is_alive(p)? => {
                    let stamp = answer
                        .register
                        .iter()
                        .rev()
                        .find_map(|(s, e)| match e {
                            FoldEvent::Recreate { physical } if physical == p => Some(*s),
                            _ => None,
                        })
                        .unwrap_or_else(|| answer.register.last().expect("non-empty").0);
                    Visible::Created { physical: p.clone(), stamp }
                }
                Serves::Absent => {
                    Visible::Dropped { stamp: answer.register.last().expect("non-empty").0 }
                }
                Serves::Identity => Visible::Identity,
                // A stage or recreation named by the fold whose collection is not held locally yet: fall back to the newest
                // ready event in `REGISTER` whose physical is alive and not ended by `answer.dead`.
                Serves::Stage(_) | Serves::Recreation(_) => {
                    let (timeline, mut ready) = Self::register_view_in_txn(txn, db, logical)?;
                    for (physical, _) in &Self::held_stages_in_txn(txn, db, logical)? {
                        ready.entry(physical.clone()).or_insert(Ready::Alive);
                    }
                    for dead_physical in answer.dead.keys() {
                        ready.insert(dead_physical.clone(), Ready::Buried);
                    }
                    timeline.visible(|p| ready.get(p).copied().unwrap_or(Ready::Buried))
                }
            }
        };

        if let (Some(effects), Visible::Bound { stamp, .. }) = (took_effect, &visible)
            && effects.contains(stamp)
        {
            *txn.swaps.lock() += 1;
            let detail = kimmy_core::CollectionReplacedDetail {
                db: db.to_string(),
                name: logical.to_string(),
                binding_stamp: *stamp,
            };
            let entry = OplogEntry {
                // Stamp strictly above the binding itself: replicated apply commits before calling
                // `witness(&entry.stamp)`, so an own-origin replay would otherwise collide with
                // and overwrite the BindCollection row in `OPLOG`, and a remote binding ahead of
                // local wall time would otherwise sort after its own observation.
                stamp: txn.engine().next_stamp_above(Some(*stamp)),
                kind: OpKind::CollectionReplaced,
                collection: CollectionId::derive(db, logical),
                doc_id: None,
                body: Some(
                    bson::serialize_to_vec(&detail)
                        .expect("CollectionReplacedDetail serializes to BSON"),
                ),
                meta: None,
            };
            crate::engine::append_oplog(txn, &entry)?;
            txn.note_collection_replaced(entry);
        }

        let floor = definition_floor;
        let has_swap_event = answer
            .register
            .iter()
            .any(|(_, event)| matches!(event, FoldEvent::Bind { .. } | FoldEvent::Recreate { .. }));
        let mut to_bury: Vec<(String, Stamp, BuryCause, bool, bool)> = Vec::new();
        if !answer.register.is_empty()
            && !matches!(visible, Visible::Identity)
            && let Some(Some(at)) = answer.superseded.get(logical)
        {
            let cause = if matches!(visible, Visible::Dropped { .. }) {
                BuryCause::Drop
            } else {
                BuryCause::BoundOut
            };
            // A plain identity buried by a drop when the name has no swap event (only an unbound
            // stage) is not a swap burial and is not counted in `out_buried`.
            let count_as_swap = has_swap_event || cause != BuryCause::Drop;
            to_bury.push((logical.to_string(), *at, cause, true, count_as_swap));
        }
        for (physical, at) in &answer.dead {
            let has_own_event = answer.register.iter().any(|(_, event)| {
                matches!(
                    event,
                    FoldEvent::Bind { physical: p } | FoldEvent::Recreate { physical: p }
                        if p == physical
                )
            });
            // a stage the function ends at the stamp of the abandon its row keeps is the abandon's: an orphan, whatever is visible
            let abandoned =
                crate::register::stage_row_named(txn, CollectionId::derive(db, physical))?
                    .and_then(|row| row.abandoned);
            let cause = if abandoned == Some(*at) {
                BuryCause::Orphan
            } else if matches!(visible, Visible::Dropped { .. }) {
                BuryCause::Drop
            } else if !has_own_event {
                BuryCause::Doomed
            } else {
                BuryCause::BoundOut
            };
            to_bury.push((physical.clone(), *at, cause, has_own_event, true));
        }

        let mut row_written = false;
        let mut buried_dropped_stage = false;
        for (physical, at, cause, has_own_event, count_as_swap) in to_bury {
            let (meta, shadows) = {
                let collections = txn.open_table(tables::COLLECTIONS)?;
                let read = |name: &str| -> Result<Option<CollectionMeta>> {
                    collections
                        .get((db, name))?
                        .map(|v| serde_json::from_slice(v.value()).map_err(Into::into))
                        .transpose()
                };
                let Some(meta) = read(physical.as_str())? else { continue };
                let shadows = Self::read_dependent_shadows_in_txn(&collections, db, &physical)?;
                (meta, shadows)
            };
            let join_into = match (&visible, cause) {
                (
                    Visible::Bound { physical: target, .. }
                    | Visible::Created { physical: target, .. },
                    BuryCause::BoundOut,
                ) => Some(target.clone()),
                _ => None,
            };
            let dropping = cause == BuryCause::Drop && matches!(&visible, Visible::Dropped { .. });
            if dropping && meta.stage.is_some() {
                buried_dropped_stage = true;
            }
            let held = match &join_into {
                Some(_) if has_own_event => Some(Self::read_held(txn, meta.clone())?),
                _ if dropping && has_own_event => Some(Self::read_held(txn, meta.clone())?),
                _ => None,
            };
            let buried = txn.engine.bury_standing_in_txn(
                txn,
                db,
                &physical,
                meta,
                shadows,
                Some(at),
                crate::ended_marks::Cause::Register,
            )?;
            // The purger leaves its rows alone for the requests that resolved the name before the burial (decision 5); a client's own
            // drop is not deferred, and neither is a burial on a member configured with no deferral.
            // During chunked carry apply (`hold_purge`), purges are held unconditionally (`u64::MAX`) until released in the grant's transaction.
            let deferral = txn.engine.purge_deferral_ms.load(std::sync::atomic::Ordering::Relaxed);
            if hold_purge || deferral > 0 {
                let not_before = if hold_purge {
                    u64::MAX
                } else {
                    txn.engine.clock_bound_now_ms().saturating_add(deferral)
                };
                let mut rows = txn.open_table(tables::PURGE_NOT_BEFORE)?;
                for id in &buried.buried {
                    let later = rows.get(id.0)?.is_none_or(|held| held.value() < not_before);
                    if later {
                        rows.insert(id.0, not_before)?;
                    }
                }
            }
            if let (Some(into), Some(held)) = (&join_into, &held) {
                txn.engine.join_definitions_in_txn(txn, into, held, floor)?;
            }
            if dropping && let Some(held) = &held {
                let mut row = crate::register::post_row(txn, db, logical)?.unwrap_or_default();
                if let Some(floor) = floor {
                    row.floor(floor);
                }
                row_written = true;
                row.definition_floor = [row.definition_floor, held.definition_floor, floor]
                    .into_iter()
                    .flatten()
                    .max();
                row.merge(
                    &held.indexes,
                    &held.tombstones,
                    held.validator_changed.map(|changed| (&held.validator, changed)),
                    floor,
                );
                crate::register::write_post_row(txn, db, logical, &row)?;
            }
            // A collection a name made again took the place of is told as dropped, as a webhook of the name is told: the stream
            // and the webhook say one thing of one end. The count keeps its own cause, which also decides what is joined.
            let told_as =
                if cause == BuryCause::BoundOut && matches!(visible, Visible::Created { .. }) {
                    BuryCause::Drop
                } else {
                    cause
                };
            txn.burials.lock().push((
                db.to_string(),
                physical,
                buried,
                cause,
                told_as,
                count_as_swap,
            ));
            changed = true;
        }
        #[cfg(test)]
        if buried_dropped_stage {
            crate::sync::race_hooks::before_stage_burial_commit()?;
        }
        let _ = buried_dropped_stage;

        let reads_absent_for_post_row = match &visible {
            Visible::Dropped { .. } => true,
            Visible::Identity => answer.serves == Serves::Absent && !is_alive(logical)?,
            Visible::Bound { .. } | Visible::Created { .. } => false,
        };
        match &visible {
            _ if reads_absent_for_post_row && !row_written => {
                if let Some(floor) = floor {
                    let mut row = crate::register::post_row(txn, db, logical)?.unwrap_or_default();
                    let raises = row.definition_floor.is_none_or(|own| floor > own);
                    let had_items = !row.indexes.is_empty()
                        || !row.tombstones.is_empty()
                        || row.validator.is_some();
                    if raises || had_items {
                        row.floor(floor);
                        row.definition_floor =
                            Some(row.definition_floor.map_or(floor, |own| own.max(floor)));
                        crate::register::write_post_row(txn, db, logical, &row)?;
                    }
                }
            }
            Visible::Bound { physical, .. } | Visible::Created { physical, .. } => {
                if let Some(row) = crate::register::post_row(txn, db, logical)? {
                    txn.engine.join_definitions_in_txn(txn, physical, &row.into_held(db), floor)?;
                    crate::register::delete_post_row(txn, db, logical)?;
                    changed = true;
                }
                let standing: Option<CollectionMeta> = {
                    let collections = txn.open_table(tables::COLLECTIONS)?;
                    collections
                        .get((db, physical.as_str()))?
                        .map(|row| serde_json::from_slice(row.value()))
                        .transpose()?
                };
                if let Some(mut meta) = standing
                    && let Some(at) = [floor, meta.definition_floor].into_iter().flatten().max()
                {
                    if meta.definition_floor.is_none_or(|own| at > own) {
                        txn.engine.witness_hlc(at);
                        meta.definition_floor = Some(at);
                        Self::put_collection_meta(txn, &meta)?;
                        changed = true;
                    }
                    let (ended_indexes, ended_validator) =
                        txn.engine.floor_definitions_in_txn(txn, db, physical, at)?;
                    if !ended_indexes.is_empty() || ended_validator {
                        changed = true;
                    }
                }
                #[cfg(debug_assertions)]
                {
                    let collections = txn.open_table(tables::COLLECTIONS)?;
                    if let Some(raw) = collections.get((db, physical.as_str()))? {
                        let meta: CollectionMeta = serde_json::from_slice(raw.value())?;
                        debug_assert!(
                            floor.is_none_or(|f| meta.definition_floor.is_some_and(|own| own >= f)),
                            "served physical {db}.{physical} has definition_floor {:?} below drop floor {floor:?}",
                            meta.definition_floor
                        );
                        if let Some(own) = meta.definition_floor {
                            debug_assert!(
                                meta.indexes.iter().all(|i| i.created.is_some_and(|c| c.hlc > own)),
                                "served physical {db}.{physical} holds an index at or below its definition_floor {own:?}"
                            );
                            debug_assert!(
                                meta.validator.is_none()
                                    || meta.validator_changed.is_some_and(|c| c.hlc > own),
                                "served physical {db}.{physical} holds a validator at or below its definition_floor {own:?}"
                            );
                        }
                    }
                }
            }
            Visible::Dropped { .. } | Visible::Identity => {}
        }

        let newest_drop = answer
            .register
            .iter()
            .filter_map(|(stamp, event)| match event {
                FoldEvent::Drop | FoldEvent::DatabaseDrop => Some(*stamp),
                _ => None,
            })
            .chain(match &visible {
                Visible::Dropped { stamp } => Some(*stamp),
                _ => None,
            })
            .max();
        if newest_event.is_some() {
            let row = crate::register::VisibleRow::decided(&visible, newest_drop, newest_event);
            crate::register::write_visible_row(txn, db, logical, &row)?;
        } else {
            crate::register::forget_visible_row(txn, db, logical)?;
        }
        #[cfg(test)]
        crate::sync::race_hooks::after_settle()?;
        Ok(changed)
    }

    /// Run the register function settle pass for one `(db, logical)` directly in `txn` (used by unit tests and benches).
    #[cfg(test)]
    pub(crate) fn settle_register_in_txn(
        txn: &WriteTxn<'_>,
        db: &str,
        logical: &str,
        took_effect: Option<Stamp>,
    ) -> Result<()> {
        let (answer, physicals, definition_floor) =
            crate::ended_marks::fold_of_what_is_held(txn, db, logical)?;
        crate::ended_marks::write_settled_marks_and_drops(txn, db, logical, &answer, &physicals)?;
        crate::register::sync_logical_drops_from_fold(txn, db, logical, &answer.register)?;
        let took_effect = took_effect.map(|stamp| std::collections::BTreeSet::from([stamp]));
        let _ = Self::settle_register_from_fold_in_txn(
            txn,
            db,
            logical,
            &answer,
            definition_floor,
            took_effect.as_ref(),
        )?;
        Ok(())
    }

    /// Release every carry-held purge deferral (`u64::MAX`) in `PURGE_NOT_BEFORE`, replacing it
    /// with the member's normal request-timeout deferral (or removing it when deferral is 0).
    pub(crate) fn release_carry_purge_holds_in_txn(txn: &WriteTxn<'_>) -> Result<bool> {
        let mut held_ids = Vec::new();
        {
            let rows = txn.open_table(tables::PURGE_NOT_BEFORE)?;
            for row in rows.iter()? {
                let (id, until) = row?;
                if until.value() == u64::MAX {
                    held_ids.push(id.value());
                }
            }
        }
        if held_ids.is_empty() {
            return Ok(false);
        }
        let deferral = txn.engine.purge_deferral_ms.load(std::sync::atomic::Ordering::Relaxed);
        let mut rows = txn.open_table(tables::PURGE_NOT_BEFORE)?;
        for id in held_ids {
            if deferral > 0 {
                let not_before = txn.engine.clock_bound_now_ms().saturating_add(deferral);
                rows.insert(id, not_before)?;
            } else {
                rows.remove(id)?;
            }
        }
        Ok(true)
    }

    /// Whether this member holds a standing hidden physical (stage or recreation) under `id`.
    pub fn is_held_hidden_physical(&self, id: CollectionId) -> Result<bool> {
        let Some(meta) = self.collection_by_id(id)? else {
            return Ok(false);
        };
        Ok(meta.stage.is_some()
            || kimmy_core::swap::logical_of_stage(&meta.name).is_some()
            || kimmy_core::logical_of_recreation(&meta.name).is_some())
    }

    /// Whether this member holds a record of physical collection `id` (either standing or judged
    /// history at `created` by the gone arm's own read). A bare stage row or names row alone is
    /// not a record.
    pub fn has_record_of_physical(&self, id: CollectionId, created: Stamp) -> Result<bool> {
        if self.collection_by_id(id)?.is_some() {
            return Ok(true);
        }
        let txn = self.db().begin_read()?;
        if crate::ended_marks::floor_at(&txn, id)?.is_some_and(|floor| floor.covers(created.hlc)) {
            return Ok(true);
        }
        if crate::ended_marks::ended_at(&txn, id)?.is_some() {
            return Ok(true);
        }
        drop(txn);
        Ok(self.gone_plan(id, None)?.is_history_by_the_database(created.hlc))
    }

    /// Whether this member holds a record of physical collection `id` for a hidden-physical stop.
    ///
    /// When `is_loss_record` is `true`, a lower tombstone with no base-options row does not count
    /// as a record: only a standing collection in `COLLECTIONS` or a `COLLECTION_BASE_OPTIONS`
    /// row counts. When `is_loss_record` is `false`, delegates to [`Self::has_record_of_physical`].
    pub fn has_record_of_physical_for_stop(
        &self,
        id: CollectionId,
        created: Stamp,
        is_loss_record: bool,
    ) -> Result<bool> {
        if is_loss_record {
            if self.collection_by_id(id)?.is_some() {
                return Ok(true);
            }
            let txn = self.db().begin_read()?;
            return Ok(crate::register::base_options_of(&txn, id)?.is_some());
        }
        self.has_record_of_physical(id, created)
    }

    /// Test hook: set the chunk size (rows per write transaction) for chunked register carry apply.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn set_register_apply_chunk_for_test(&self, chunk: Option<usize>) {
        self.register_apply_chunk_for_test
            .store(chunk.unwrap_or(0), std::sync::atomic::Ordering::SeqCst);
    }

    /// Test hook: the size of each chunk of staged version rows a grant has merged since the last call, and forget them.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn take_staged_version_chunks_for_test(&self) -> Vec<usize> {
        std::mem::take(&mut *self.staged_version_chunks_for_test.lock())
    }

    /// A doomed burial is never taken from another member (ADR-272, decision 9). The last page of a whole-database snapshot
    /// lists the sender's stage rows whose collection is not alive there; in the transaction that records the grant, after the grant's events
    /// took effect and the carried names were settled, this asks THIS member's own tests about each one it knows the creation of (its stage row
    /// is here), holds no collection of and holds no tombstone for: the loser rule and the burial by a later event, the stage counted as
    /// held, and when either names it, this member records its own tombstone at the stamp it gives, the stamp of the event visible HERE. A
    /// stage created above the grant is not this join's, an id with no stage row here is skipped, and a stage held here is the pass's. What
    /// the member's tests do not bury is returned, for the join that must restart across a burial.
    pub(crate) fn tombstone_listed_stages_in_txn(
        txn: &WriteTxn<'_>,
        listed: &[serde_bytes::ByteBuf],
        granted: &kimmy_core::VersionVector,
    ) -> Result<ListedStages> {
        use kimmy_core::register_state::Ready;
        let mut out = ListedStages::default();
        for raw in listed {
            let Ok(raw) = <[u8; 8]>::try_from(raw.as_slice()) else { continue };
            let id = CollectionId(u64::from_be_bytes(raw));
            let Some(stage) = crate::register::stage_row_named(txn, id)? else { continue };
            if stage.meta.created.hlc > granted.get(stage.meta.created.origin()) {
                continue;
            }
            let held = txn
                .open_table(tables::COLLECTIONS)?
                .get((stage.db.as_str(), stage.physical.as_str()))?
                .is_some();
            let tombstoned = crate::ended_marks::ended_at(txn, id)?.is_some();
            let Some(logical) = kimmy_core::swap::logical_of_stage(&stage.physical) else {
                continue;
            };
            if tombstoned {
                continue;
            }
            // held here: the pass's, which keeps it (its events say so) or buries it; what is left standing is the join's to judge
            if held {
                out.held.push(id);
                continue;
            }
            // A stage whose superseding event was already compacted on the sender is permanently
            // buried via `OUT_LATE_FROM` (any standing local copy was buried before this check).
            if crate::out_loss::has_late_from_write(txn, id)? {
                continue;
            }
            // a creation this member's database drop refuses is history here, as the creation arm of a page judges it (record the
            // database mark of the stage at the database drop's stamp): the sender's burial of it needs no event
            let database_drop =
                crate::ended_marks::ended_at(txn, kimmy_core::database_drop_id(&stage.db))?;
            if let Some(dropped) =
                database_drop.filter(|dropped| stage.meta.created.hlc <= dropped.hlc)
            {
                let _ = crate::ended_marks::record_collection_drop_in(
                    txn,
                    crate::ended_marks::Cause::Database,
                    id,
                    None,
                    &dropped,
                )?;
                out.refused.push(id);
                continue;
            }
            // the pass's own inputs, built as the pass builds them (`settle_register_in_txn`): the view of the events, then each stage this
            // member holds counted alive without overriding what the view said, and the held stages' deadlines; and then, the one thing this
            // adds, the listed stage counted as held, which it is not
            let (timeline, mut ready) = Self::register_view_in_txn(txn, &stage.db, logical)?;
            let mut stages = Self::held_stages_in_txn(txn, &stage.db, logical)?;
            for (physical, _) in &stages {
                ready.entry(physical.clone()).or_insert(Ready::Alive);
            }
            ready.insert(stage.physical.clone(), Ready::Alive);
            stages.push((
                stage.physical.clone(),
                stage.meta.info.effective_deadline(&stage.meta.created),
            ));
            let lookup = |p: &str| ready.get(p).copied().unwrap_or(Ready::Buried);
            let visible = timeline.visible(lookup);
            let deadlines: Vec<(&str, Hlc)> =
                stages.iter().map(|(physical, deadline)| (physical.as_str(), *deadline)).collect();
            let buried = timeline
                .burials(&visible, lookup)
                .into_iter()
                .chain(timeline.doomed(&visible, lookup, &deadlines))
                .find(|burial| burial.physical == stage.physical);
            match buried {
                Some(burial) => {
                    let _ = crate::ended_marks::record_register_mark_in(
                        txn,
                        id,
                        Some((&stage.db, &stage.physical)),
                        &burial.at,
                    )?;
                    out.buried.push(id);
                }
                None => out.left.push(id),
            }
        }
        Ok(out)
    }

    /// The physical collection the logical name `name` resolves to on this member: the register's visible physical, or the
    /// identity (the collection of that name) when no event is in effect (ADR-272, decisions 5 and 7; Q6.4 item 0). The ONE door
    /// from a logical name to a collection that the API and the MCP use; [`Self::get_collection`] stays for physicals and for
    /// the storage's own paths. An event whose physical is not alive here is skipped for the next older visible one
    /// ([`kimmy_core::register_state::Timeline::visible`]), a logical drop in effect makes the name absent, and a name with no
    /// event is `get_collection` exactly.
    pub fn resolve(&self, db: &str, name: &str) -> Result<Resolved> {
        let txn = self.db.begin_read()?;
        self.resolve_in(&txn, db, name)
    }

    /// The stamp of the newest register event stored for `name` on this member (a binding, a recreation or a logical drop),
    /// or `None` for a name that has none: what a paged cursor's binding is judged against when the name shows no visible event.
    pub fn newest_register_event(&self, db: &str, name: &str) -> Result<Option<Stamp>> {
        let txn = self.db.begin_read()?;
        crate::register::newest_stored_event_read(&txn, db, name)
    }

    /// [`Self::resolve`] for a WRITE (ADR-272, decision 7; D10): the same resolution, refused with
    /// [`StorageError::NameSuperseded`] when this member knows of a register event that supersedes the physical the name answers
    /// from and has not made a newer one visible. A name that is absent answers as an absent collection, as it does for a read.
    /// One read transaction, so the refusal is judged against the state the resolution saw.
    pub fn resolve_for_write(&self, db: &str, name: &str) -> Result<Resolved> {
        let txn = self.db.begin_read()?;
        let resolved = self.resolve_in(&txn, db, name)?;
        match crate::register::refusal_read(&txn, db, name, &resolved.physical)? {
            Some(refusal) => Err(StorageError::NameSuperseded {
                logical: name.to_string(),
                event: refusal.event,
                parked: refusal.parked,
            }),
            None => Ok(resolved),
        }
    }

    /// The physical collection a schema change addressed to the LOGICAL name `logical` applies to (ADR-272, decision 6; Q6.5-1): the
    /// one the name answers from, resolved through the register as a read resolves it. It never answers an unbound stage or a buried
    /// identity, and a name that reads absent (a logical drop in effect) is [`CoreError::CollectionNotFound`]. A name with no
    /// register event is [`Self::get_collection`] exactly.
    ///
    /// The plain [`Self::resolve`], not [`Self::resolve_for_write`]: a schema change is not refused while a superseding event is only
    /// known ahead of its position. Rule 2 of the definition registers sends it to the physical the name answers from now, and the
    /// join at the release carries it (Q6.5-2).
    ///
    /// Every door that reads a definition, takes the writer and checks the definition unchanged calls this INSIDE its retry loop, so
    /// a flip between the read and the writer sends the retry to the new physical and not to the one that was just buried.
    pub(crate) fn definition_target(&self, db: &str, logical: &str) -> Result<CollectionMeta> {
        Ok(self.resolve(db, logical)?.meta)
    }

    /// A resolution reads the row the settle pass kept for the name when there is one that is still current (ADR-272; Q6.6, the resolve
    /// row): the physical it names is alive and the newest event of the name is the one the row was decided against. Anything else is a
    /// stale row, or a name with events and no row, and is answered by the computation from the events, which is always right, and
    /// counted (`kimmy_register_resolve_fallback_total`, expected 0). A name with no event has no row and is not a fallback.
    pub(crate) fn resolve_in(
        &self,
        txn: &redb::ReadTransaction,
        db: &str,
        name: &str,
    ) -> Result<Resolved> {
        use crate::register::VisibleKind;
        let newest = crate::register::newest_stored_event_read(txn, db, name)?;
        // No event is in effect for the name: the timeline is empty and shows the identity (`Timeline::visible`), so the identity
        // answers or the name is absent, as the computation says, without opening the register again or building a timeline. There is no
        // row either: it is read only for a name with events.
        if newest.is_none() {
            return Self::resolve_identity(txn, db, name);
        }
        let row = crate::register::visible_row_read(txn, db, name)?;
        if let Some(row) = row.filter(|row| row.newest_event == newest) {
            let not_found = || -> StorageError {
                CoreError::CollectionNotFound { db: db.to_string(), collection: name.to_string() }
                    .into()
            };
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let alive = |physical: &str| -> Result<Option<CollectionMeta>> {
                match collections.get((db, physical))? {
                    Some(v) => Ok(Some(serde_json::from_slice(v.value())?)),
                    None => Ok(None),
                }
            };
            match row.kind {
                VisibleKind::Dropped => return Err(not_found()),
                VisibleKind::Identity => {
                    // No event makes a physical visible, so the identity answers; with none, the name is absent, as the
                    // computation says. The row stays right: a collection that arrives deletes it (`forget_visible_row`)
                    return match alive(name)? {
                        Some(meta) => {
                            Ok(Resolved { physical: meta.name.clone(), meta, visible: None })
                        }
                        None => Err(not_found()),
                    };
                }
                VisibleKind::Bound | VisibleKind::Created => {
                    if let Some(meta) = alive(&row.physical)? {
                        return Ok(Resolved {
                            physical: row.physical.clone(),
                            meta,
                            visible: row.event,
                        });
                    }
                }
            }
        }
        self.register_resolve_fallbacks.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self::resolve_computed(txn, db, name)
    }

    /// The answer for a name with no event in effect: the collection of that name, or [`CoreError::CollectionNotFound`]. What
    /// [`Self::resolve_computed`] answers of an empty timeline.
    fn resolve_identity(txn: &redb::ReadTransaction, db: &str, name: &str) -> Result<Resolved> {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        match collections.get((db, name))? {
            Some(v) => {
                let meta: CollectionMeta = serde_json::from_slice(v.value())?;
                Ok(Resolved { physical: meta.name.clone(), meta, visible: None })
            }
            None => Err(CoreError::CollectionNotFound {
                db: db.to_string(),
                collection: name.to_string(),
            }
            .into()),
        }
    }

    /// The resolution computed from the name's events and the collections that are alive: the truth the stored row is a cache of.
    pub(crate) fn resolve_computed(
        txn: &redb::ReadTransaction,
        db: &str,
        name: &str,
    ) -> Result<Resolved> {
        use kimmy_core::register_state::Visible;
        let timeline = crate::register::timeline_read(txn, db, name)?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let meta_of = |physical: &str| -> Result<Option<CollectionMeta>> {
            match collections.get((db, physical))? {
                Some(v) => Ok(Some(serde_json::from_slice(v.value())?)),
                None => Ok(None),
            }
        };
        let visible =
            Self::visible_of(&timeline, |physical| Ok(collections.get((db, physical))?.is_some()))?;
        let not_found = || -> StorageError {
            CoreError::CollectionNotFound { db: db.to_string(), collection: name.to_string() }
                .into()
        };
        match &visible {
            Visible::Identity => {
                let meta = meta_of(name)?.ok_or_else(not_found)?;
                Ok(Resolved { physical: meta.name.clone(), meta, visible: None })
            }
            Visible::Bound { physical, stamp } | Visible::Created { physical, stamp } => {
                let meta = meta_of(physical)?.ok_or_else(not_found)?;
                Ok(Resolved { physical: physical.clone(), meta, visible: Some(*stamp) })
            }
            Visible::Dropped { .. } => Err(not_found()),
        }
    }

    pub fn get_collection(&self, db: &str, name: &str) -> Result<CollectionMeta> {
        Self::row_in(&self.db.begin_read()?, db, name)
    }

    /// [`Self::get_collection`] in `txn`.
    pub(crate) fn row_in(
        txn: &redb::ReadTransaction,
        db: &str,
        name: &str,
    ) -> Result<CollectionMeta> {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        match collections.get((db, name))? {
            Some(v) => Ok(serde_json::from_slice(v.value())?),
            None => Err(CoreError::CollectionNotFound {
                db: db.to_string(),
                collection: name.to_string(),
            }
            .into()),
        }
    }

    pub fn list_collections(&self, db: &str) -> Result<Vec<CollectionMeta>> {
        let txn = self.db.begin_read()?;
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let mut out = Vec::new();
        // The database name leads the key, so one collection's entries form a
        // contiguous range.
        for entry in collections.range((db, "")..=(db, "\u{10FFFF}"))? {
            let (_, value) = entry?;
            out.push(serde_json::from_slice(value.value())?);
        }
        Ok(out)
    }

    /// Every collection this node holds, across every database, shadow
    /// collections included — one read transaction over the whole
    /// `collections` table, in key order (database, then name).
    ///
    /// The one catalogue walk. [`Self::all_collection_ids`] and
    /// [`Self::live_collections`] are each a
    /// view over this rather than their own `list_databases` ×
    /// `list_collections` loop, which was a read transaction per database and
    /// had been written four times over. Metadata only: a JSON parse per
    /// collection and never a document, so it costs the same whether the
    /// collections are empty or full.
    pub fn all_collections(&self) -> Result<Vec<CollectionMeta>> {
        let txn = self.db.begin_read()?;
        Self::all_collections_in(&txn)
    }

    /// [`Self::all_collections`] in a read transaction the caller holds.
    pub(crate) fn all_collections_in(txn: &redb::ReadTransaction) -> Result<Vec<CollectionMeta>> {
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let mut out = Vec::new();
        for entry in collections.iter()? {
            let (_, value) = entry?;
            out.push(serde_json::from_slice(value.value())?);
        }
        Ok(out)
    }

    /// [`Self::all_collections`] with the ADR-138 rule applied, or not, as
    /// `paired_shadows` says. The **only** place the rule is written: the two
    /// public views that differ on it, [`Self::all_collection_ids`] and
    /// [`Self::live_collections`], differ by this one argument and nothing
    /// else.
    pub(crate) fn collections(&self, paired_shadows: PairedShadows) -> Result<Vec<CollectionMeta>> {
        let txn = self.db.begin_read()?;
        Self::collections_in(&txn, paired_shadows)
    }

    /// [`Self::collections`] in a read transaction the caller holds.
    pub(crate) fn collections_in(
        txn: &redb::ReadTransaction,
        paired_shadows: PairedShadows,
    ) -> Result<Vec<CollectionMeta>> {
        let mut all = Self::all_collections_in(txn)?;
        if paired_shadows == PairedShadows::Hidden {
            // The parent is looked for by name within the same database, which
            // is where the shadow's own name is derived from.
            let hidden: std::collections::HashSet<CollectionId> = {
                let present: std::collections::HashSet<(&str, &str)> =
                    all.iter().map(|c| (c.db.as_str(), c.name.as_str())).collect();
                all.iter()
                    .filter(|c| {
                        kimmy_core::vector_meta::base_name(&c.name)
                            .or_else(|| kimmy_core::summary_meta::base_name(&c.name))
                            .is_some_and(|base| present.contains(&(c.db.as_str(), base)))
                    })
                    .map(|c| c.id)
                    .collect()
            };
            all.retain(|c| !hidden.contains(&c.id));
        }
        Ok(all)
    }

    /// Drop a collection along with all its documents and index entries.
    pub fn drop_collection(&self, db: &str, name: &str) -> Result<bool> {
        CoreError::refuse_stage_name(name)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        // A swapped name's drop is a logical drop (decision 6; Q6.4 item 1b): the name is not the collection that carries it
        if let Some(dropped) = self.drop_swapped_name(db, name)? {
            return Ok(dropped);
        }
        self.drop_collection_inner(db, name, None)
    }

    /// `replicated` carries the originating stamp when applying a peer's drop.
    ///
    /// It decides two things at once, and they have to agree: whether to log an
    /// entry of our own (a replicated change must not — see
    /// `create_index_inner`), and **which stamp the tombstone records**. Using a
    /// fresh local stamp for a replicated drop would put the tombstone ahead of
    /// a recreation that legitimately followed it, making the name permanently
    /// unusable on that node.
    ///
    /// Two stages, and the order between them is the decision (ADR-158). The
    /// definition, the tombstone and the entry go in one short transaction;
    /// what the collection *held* is removed after it, a chunk per commit,
    /// with the writer released between chunks. So a drop of any size holds
    /// the single writer for one chunk at a time, and from the first commit
    /// the collection is gone to everything that asks about it.
    pub(crate) fn drop_collection_inner(
        &self,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
    ) -> Result<bool> {
        self.drop_collection_inner_as(db, name, replicated, crate::ended_marks::Cause::Drop)
    }

    /// [`Self::drop_collection_inner`] for a `cause`: what the drop is, to the marks it writes.
    pub(crate) fn drop_collection_inner_as(
        &self,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
        cause: crate::ended_marks::Cause,
    ) -> Result<bool> {
        Ok(self
            .bury_collection_for(
                db,
                name,
                replicated,
                Continuing::No,
                crate::database_tombstone::Notify::Each,
                cause,
            )?
            .is_some())
    }

    /// The first transaction of a drop: the definition goes, the tombstone is
    /// recorded, the entry is minted, and the database row goes with the last
    /// collection in it. `None` if there was no such collection; otherwise the
    /// ids whose documents and index entries are left to
    /// [`Self::purge_dropped_collection`].
    ///
    /// **The tombstone is recorded here, before the first chunk of the purge,
    /// and that ordering is what makes chunking safe against ADR-155.** From
    /// this commit the collection is gone to everything that asks: a client's
    /// query reads it as absent rather than as intact and short of documents,
    /// the existence half of the divergence check subtracts it, a snapshot
    /// page offering to recreate it is refused, and a peer's write addressed
    /// to it is history. A drop that removed the documents first would spend
    /// the whole of its length in the one state that re-seeds it — a
    /// collection this node still holds, missing most of what a peer holds,
    /// with no tombstone to say why — which is a count divergence to the
    /// check, a repair to anti-entropy, and the collection back from the peer
    /// that has not applied the drop yet.
    ///
    /// `pub(crate)` for the tests in the modules that own ADR-155's guards:
    /// stopping a drop after this commit is the state a drop is in for the
    /// whole of its purge, and the state a restart leaves behind, and those
    /// guards have to be exercised in it rather than only after a drop that
    /// finished.
    pub(crate) fn bury_collection(
        &self,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
    ) -> Result<Option<Vec<CollectionId>>> {
        self.bury_collection_as(
            db,
            name,
            replicated,
            Continuing::No,
            crate::database_tombstone::Notify::Each,
        )
    }

    /// [`Self::bury_collection`], taking the writer as a request that has
    /// `continuing` from an earlier commit (ADR-192): a database drop's
    /// burials after its first.
    pub(crate) fn bury_collection_as(
        &self,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
        continuing: Continuing,
        notify: crate::database_tombstone::Notify<'_>,
    ) -> Result<Option<Vec<CollectionId>>> {
        self.bury_collection_for(
            db,
            name,
            replicated,
            continuing,
            notify,
            crate::ended_marks::Cause::Drop,
        )
    }

    /// [`Self::bury_collection_as`] for a `cause`: what the drop is, to the marks it writes.
    pub(crate) fn bury_collection_for(
        &self,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
        continuing: Continuing,
        notify: crate::database_tombstone::Notify<'_>,
        cause: crate::ended_marks::Cause,
    ) -> Result<Option<Vec<CollectionId>>> {
        // Nothing to bury, answered without taking the writer. Only that: what
        // is buried is read again under the writer below.
        match self.get_collection(db, name) {
            Ok(_) => {}
            Err(StorageError::Core(CoreError::CollectionNotFound { .. })) => return Ok(None),
            Err(e) => return Err(e),
        }
        #[cfg(test)]
        crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::Burial);

        // A vector-enabled collection keeps its vectors in a shadow collection,
        // which is an ordinary collection with its own id and so is not carried
        // away by removing this one. Left behind, its chunks outlive the
        // documents they describe — and because the shadow's name is derived
        // from this one's, a collection later created with the same name adopts
        // them. They are searchable: a document from the dropped collection
        // came back from `vector_search` scoring 1.0, above the new
        // collection's own documents, with an `_id` that resolves to nothing.
        //
        // Buried in the same transaction rather than by a second call, so there
        // is no instant in which the parent is gone and its vectors are still
        // answering queries. Its chunks are then purged with the parent's
        // documents, in the same chunks and under the same guard: on the
        // measurement this change was made for, the shadow was the slower half.

        // `ddl` and not `drop`, and the split is the point of the pairing
        // (ADR-159): the holder names what the transaction writes, and this
        // one writes metadata — a definition removed, a tombstone, an entry —
        // in time that does not grow with the collection. The destructive
        // half is `purge_chunk`, and it is `drop`. Labelling the burial as a
        // drop would put an O(1) transaction in the row an operator reads to
        // find out what is churning through the writer.
        let txn = self.begin_write_as(WriterHolder::Ddl, continuing)?;
        let Some(burial) = self.bury_in_txn(&txn, db, name, replicated, cause)? else {
            txn.abort()?;
            debug!(
                db,
                collection = name,
                "the collection a drop read was buried, or buried and recreated, before the drop \
                 took the writer; nothing of what stands now is the drop's to bury"
            );
            #[cfg(test)]
            crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::Burial);
            return Ok(None);
        };
        txn.commit()?;
        // A burial that minted no entry has told nobody (ADR-229): a replicated
        // drop is announced by the entry its caller appends, but a sweep's, a
        // snapshot's and a database tombstone's are not.
        let unlogged = burial.logged.is_none();
        let ids = self.finish_burial(db, name, burial);
        if unlogged {
            notify.buried(self, db, name, &ids);
        }
        Ok(Some(ids))
    }

    /// The burial itself, inside a transaction that holds the writer: the
    /// definition (and a parent's shadow with it) removed, the tombstone
    /// recorded, the entry minted, and the database row removed with the last
    /// collection. `None`, having written nothing, when nothing of what
    /// stands under the name now is the drop's to bury. The caller commits,
    /// then hands the result to [`Self::finish_burial`].
    ///
    /// A transaction of its own for a drop, and a vector removal's own for
    /// its shadow, so that turning vectors off with `drop_vectors` is one
    /// commit (ADR-192).
    /// Read every standing dependent shadow of `(db, name)` in burial order.
    pub(crate) fn read_dependent_shadows_in_txn(
        collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
        db: &str,
        name: &str,
    ) -> Result<Vec<CollectionMeta>> {
        let mut shadows = Vec::new();
        for shadow_name in kimmy_core::summary_meta::dependent_shadow_names(name) {
            if let Some(raw) = collections.get((db, shadow_name.as_str()))? {
                shadows.push(serde_json::from_slice(raw.value())?);
            }
        }
        Ok(shadows)
    }

    pub(crate) fn bury_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        name: &str,
        replicated: Option<Stamp>,
        cause: crate::ended_marks::Cause,
    ) -> Result<Option<Burial>> {
        let standing = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let read = |n: &str| -> Result<Option<CollectionMeta>> {
                collections
                    .get((db, n))?
                    .map(|v| serde_json::from_slice(v.value()).map_err(Into::into))
                    .transpose()
            };
            match read(name)? {
                Some(current)
                    if replicated.is_none_or(|stamp| {
                        !crate::sync::aims_at_a_previous_incarnation(&current, stamp.hlc)
                    }) =>
                {
                    let shadows = Self::read_dependent_shadows_in_txn(&collections, db, name)?;
                    Some((current, shadows))
                }
                _ => None,
            }
        };
        let Some((meta, shadows)) = standing else {
            return Ok(None);
        };
        self.bury_standing_in_txn(txn, db, name, meta, shadows, replicated, cause).map(Some)
    }

    /// [`Self::bury_in_txn`] for a collection (and its dependent shadows) the caller has
    /// already read under the writer and judged the drop's to bury: the part
    /// after that judgement. A life re-dated above its drop is buried through
    /// here when the sweep leaves it empty, since the incarnation rule would
    /// turn the same drop away from it.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn bury_standing_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        db: &str,
        name: &str,
        meta: CollectionMeta,
        shadows: Vec<CollectionMeta>,
        replicated: Option<Stamp>,
        cause: crate::ended_marks::Cause,
    ) -> Result<Burial> {
        let log = replicated.is_none();
        let meta_id = meta.id;
        let stamp = match replicated {
            Some(stamp) => stamp,
            None => self.next_stamp_above(Some(Stamp::new(meta.created, self.node_id, self.epoch))),
        };
        {
            let rows = txn.open_table(tables::LIVE_DIGESTS)?;
            let highest = crate::live_digest::kept_row(&rows, meta.id.0)?
                .and_then(|row| row.maxw.values().max().copied());
            if let Some(highest) = highest.filter(|highest| *highest > stamp.hlc) {
                crate::tombstone_horizon::set_at_least_in_txn(txn, highest)?;
            }
        }
        let database_emptied = {
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            collections.remove((db, name))?;
            txn.note_collection_id_removed(meta.id);
            if let Some(logical) = kimmy_core::swap::logical_of_stage(name) {
                txn.note_unbound_stage_logical(db, logical);
            }
            for shadow in &shadows {
                collections.remove((db, shadow.name.as_str()))?;
                txn.note_collection_id_removed(shadow.id);
            }
            collections.range((db, "")..=(db, "\u{10FFFF}"))?.next().is_none()
        };
        crate::register::forget_visible_row(txn, db, name)?;
        if database_emptied {
            let mut dbs = txn.open_table(tables::DATABASES)?;
            dbs.remove(db)?;
        }
        Self::clear_refusal_hints_in(txn, meta.id)?;
        for shadow in &shadows {
            Self::clear_refusal_hints_in(txn, shadow.id)?;
        }
        let buried = {
            for id in crate::vector_source::ids_a_drop_is_recorded_under(db, name, meta.id) {
                let _ = crate::ended_marks::record_collection_drop_in(
                    txn,
                    crate::ended_marks::cause_of_id(cause, id, Some((db, name))),
                    id,
                    crate::ended_marks::names_of_id(id, Some((db, name))),
                    &stamp,
                )?;
            }
            std::iter::once(meta.id).chain(shadows.iter().map(|s| s.id)).collect()
        };

        let logged = if log {
            let entry = ddl_entry(
                stamp,
                OpKind::DropCollection,
                meta.id,
                &kimmy_core::CollectionRef::new(db, name),
            )?;
            append_oplog(txn, &entry)?;
            Some(entry)
        } else {
            None
        };
        crate::out_loss::promote_buried_in(txn, meta_id)?;
        Ok(Burial { shadows: shadows.into_iter().map(|s| s.name).collect(), buried, logged })
    }

    /// What follows a burial's commit: its entry published, expiry cursors
    /// forgotten, and the rows handed to the purger. Returns the ids buried.
    pub(crate) fn finish_burial(&self, db: &str, name: &str, burial: Burial) -> Vec<CollectionId> {
        let Burial { shadows, buried, logged } = burial;
        if let Some(entry) = logged {
            self.publish(vec![entry]);
        }
        for id in &buried {
            self.forget_expiry_cursors(*id, None);
        }
        self.hand_over_purges(&buried);

        if !shadows.is_empty() {
            info!(db, collection = name, shadows = ?shadows, "dropped collection and its shadows");
        } else {
            info!(db, collection = name, "dropped collection");
        }
        buried
    }

    /// Remove what a dropped collection held, a chunk per commit, with the
    /// writer released between chunks (ADR-158), on the caller's thread.
    /// Returns how many rows went.
    ///
    /// For tests only. While the node runs, the drop purger removes these
    /// rows ([`Self::run_drop_purger`], ADR-189), with the same chunks.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn purge_dropped_collection(&self, id: CollectionId) -> Result<usize> {
        let mut removed = 0usize;
        loop {
            if self.collection_range_is_empty(id)? {
                break;
            }
            let chunk = self.purge_chunk(id)?;
            removed += chunk;
            // Short of a full chunk means the ranges are exhausted, or that
            // the guard below turned the chunk away; both are the end of it.
            if chunk < DROP_PURGE_CHUNK {
                break;
            }
        }
        Ok(removed)
    }

    /// Make every page the backend reads take `delay` longer: `KIMMY_TEST_PAGE_READ_MS`.
    /// So that a test of a real node can have reads the cache cannot answer
    /// cost what they cost on a cold disk, which a host with a warm file cache
    /// never shows.
    pub fn set_test_page_read_delay(&self, delay: std::time::Duration) {
        self.health.set_page_read_delay(delay);
    }

    /// Read the rows the next purge chunk will remove, in a read transaction
    /// of its own, so that the pages the removal touches are in redb's cache
    /// when the chunk takes the writer.
    ///
    /// **Why:** the removal reads its keys and the pages around them. On a
    /// cold cache that is a disk read per page, inside the hold: a chunk of
    /// 1,000 rows held the single writer for as long as those reads took, and
    /// every write on the node queued behind it. Reading them here costs the
    /// purger the same time and costs nobody else any.
    ///
    /// **Nothing is decided from it.** The chunk reads its keys again under
    /// the writer, and asks there whether a collection stands under the id
    /// again (the guard in [`Self::purge_chunk`]); this read only moves pages
    /// into the cache, and an answer it got is never used. Another write may
    /// run between this read and the chunk. It changes nothing under a dead id.
    ///
    /// **A cache that cannot hold the chunk** keeps some of its pages, or none:
    /// the chunk then reads in its hold what the cache dropped, as it did before,
    /// and this read has cost the purger a second pass over the rows and nothing
    /// else. The daemon's cache is at least 8 MiB (`storage.cache_bytes` refuses
    /// less), shared between what is read and what a transaction has written
    /// and not yet flushed, and a chunk's pages are its thousand rows' size, a
    /// few hundred kilobytes for small documents. So a chunk of documents large
    /// enough that a thousand of them fill what the cache has to spare, an
    /// engine opened with a smaller cache in a test, or other readers evicting
    /// the pages in the milliseconds between this read and the chunk, meet it.
    /// When the pages are already cached this is a walk of cached pages.
    ///
    /// **A stop ends it with the stop's error**, which `purge_chunk` returns
    /// before it asks for the writer. Returning `Ok` at the stop instead would
    /// leave the chunk to take the writer, which nothing refuses until the
    /// writes close, after the HTTP drain: with a request in flight the drain
    /// runs to its deadline, and the chunk would read its cold pages in the hold.
    pub(crate) fn warm_purge_chunk(&self, id: CollectionId) -> Result<()> {
        // Walk tables: a stop is the error a row yields, so it ends the read
        // ahead and reaches the caller. Returning at the stop instead would
        // leave the chunk to take the writer, and while the HTTP drain runs
        // (a request in flight holds it to its deadline) nothing refuses the
        // writer yet: the chunk read its cold pages in the hold, and the stop
        // exited 75 with the store unclosed. A cold pass is up to a thousand
        // page reads, which a stop must not wait out.
        //
        // On a disk that seeks, a page the file cache no longer holds brings the
        // megabyte around it (`read_around`).
        let _around = crate::read_around::ReadAround::here();
        let txn = self.db.begin_read()?;
        let docs = crate::walk::open_walk_table(
            &txn,
            tables::DOCS,
            self.walk(crate::walk::WalkScope::Background),
        )?;
        let mut seen = 0usize;
        for row in docs.range(doc_range(id))?.take(DROP_PURGE_CHUNK) {
            // redb reads the leaf page when it yields an entry, so yielding
            // the row is the read: nothing of it is used.
            row?;
            seen += 1;
        }
        if seen < DROP_PURGE_CHUNK {
            let indexes = crate::walk::open_walk_table(
                &txn,
                tables::INDEX_ENTRIES,
                self.walk(crate::walk::WalkScope::Background),
            )?;
            for entry in indexes.range(index_range(id))?.take(DROP_PURGE_CHUNK - seen) {
                entry?;
            }
        }
        Ok(())
    }

    /// Whether anything is filed under a collection id at all.
    pub(crate) fn collection_range_is_empty(&self, id: CollectionId) -> Result<bool> {
        let txn = self.db.begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        if docs.range(doc_range(id))?.next().is_some() {
            return Ok(false);
        }
        let indexes = txn.open_table(tables::INDEX_ENTRIES)?;
        if indexes.range(index_range(id))?.next().is_some() {
            return Ok(false);
        }
        // The vector records held aside under its id, as a vector collection or as a parent (`vector_aside`).
        // Fast path: when neither vector-aside table holds any rows on this member (and no
        // commit inserting into them is in flight, and no unreadable side row was encountered),
        // skip opening both side tables.
        if !self.aside_inserting.load(std::sync::atomic::Ordering::Acquire)
            && self.aside_rows.load(std::sync::atomic::Ordering::Acquire) <= 0
            && self.aside_docs_rows.load(std::sync::atomic::Ordering::Acquire) <= 0
            && self.vector_aside_unreadable() == 0
        {
            return Ok(true);
        }
        Ok(!crate::vector_aside::holds_rows_of(&txn, id.0)?)
    }

    /// One chunk of a purge: at most [`DROP_PURGE_CHUNK`] rows in one
    /// transaction, documents first and index entries with whatever of the
    /// chunk they leave. The drop purger runs it (ADR-189), as do the tests'
    /// synchronous `purge_dropped_collection`.
    ///
    /// Keys are read from the front of the range and then removed, both inside
    /// the transaction — the read is bounded by the chunk, not by the size of
    /// the collection, so it is not the walk under the writer ADR-151 forbids.
    pub(crate) fn purge_chunk(&self, id: CollectionId) -> Result<usize> {
        // The whole of a drop's destructive work is here, so this is the
        // transaction `drop` counts (ADR-159) — once per chunk now rather
        // than once per drop, which is what the count of that row is for:
        // a `drop` count climbing in thousands beside a flat `ddl` is a large
        // purge in progress. Only the drop purger runs them while the node
        // serves (ADR-189); the holder names the work, not who asked.
        // A physical the register buried is left alone until its instant (decision 5): nothing is removed and nothing is read
        if self.purge_deferred_until(id)?.is_some() {
            return Ok(0);
        }
        #[cfg(any(test, feature = "test-hooks"))]
        self.purges.gate.pass()?;
        // Before the writer: see `warm_purge_chunk`.
        let warm_from = std::time::Instant::now();
        self.warm_purge_chunk(id)?;
        let warm = warm_from.elapsed();
        // The wait for the writer, and only the wait, is what the drop
        // purger's age holds through (ADR-189).
        let counters = self.purge_counters();
        counters.waiting_for_writer(true);
        let wait_from = std::time::Instant::now();
        let txn = self.begin_write(WriterHolder::Drop);
        let wait = wait_from.elapsed();
        counters.waiting_for_writer(false);
        let txn = txn?;
        let held_from = std::time::Instant::now();
        #[cfg(any(test, feature = "test-hooks"))]
        self.purges.holding_gate.pass()?;
        // While the walk of the physical's rows for the writes a swap made late is owed, nothing is removed: a mark of its own, which no
        // deferral stands for, asked under the writer so that an event that arrived while the chunk waited for it counts
        if crate::out_loss::scan_owed_in(&txn, id)? {
            txn.abort()?;
            return Ok(0);
        }
        let mut row_to_forget = false;
        let removed = {
            // A collection standing under this id means the name was created
            // again since the drop — the id is derived from the name, so a
            // recreation lands on it — and what is filed under it now belongs
            // to the new incarnation. Asked in the same transaction that does
            // the removing, so the two cannot interleave: redb has one writer,
            // and a creation either commits before this chunk sees it or after
            // this chunk has finished.
            //
            // A backstop rather than the primary mechanism: a creation is
            // refused while rows remain under the id it derives (ADR-189), so
            // no collection should stand over a purge in progress. This is
            // what keeps the new incarnation's rows safe if one ever does,
            // and `a_purge_chunk_under_a_standing_collection_removes_nothing`
            // pins it.
            let collections = txn.open_table(tables::COLLECTIONS)?;
            if collection_stands_under(&collections, id)? {
                0
            } else {
                drop(collections);
                let mut removed = 0usize;
                {
                    let mut docs = txn.open_table(tables::DOCS)?;
                    let keys: Vec<Vec<u8>> = {
                        let mut keys = Vec::new();
                        for row in docs.range(doc_range(id))?.take(DROP_PURGE_CHUNK) {
                            let (key, _) = row?;
                            keys.push(key.value().1.to_vec());
                        }
                        keys
                    };
                    for key in &keys {
                        crate::live_count::remove_record(
                            &txn,
                            &mut docs,
                            id.0,
                            key,
                            crate::vector_removal::Case::NoRecord(
                                crate::vector_removal::Why::Dropped,
                            ),
                        )?;
                    }
                    removed += keys.len();
                }
                // What was recorded of the collected entries of its documents goes with the collection, in
                // chunks like the documents (`missing.rs`).
                removed += crate::missing::remove_collection_chunk(
                    &txn,
                    id.0,
                    DROP_PURGE_CHUNK.saturating_sub(removed),
                )?;
                // The vector records held aside under its id, as a vector collection or as a parent (`vector_aside`).
                removed += crate::vector_aside::remove_collection_chunk(
                    &txn,
                    id.0,
                    DROP_PURGE_CHUNK.saturating_sub(removed),
                )?;
                // The loss records parked for its documents (`loss_pending.rs`), those of the entries stamped at or
                // below the drop: what is parked after it belongs to a collection created again under the name.
                if let Some(dropped) = self.floor_of_id(id)? {
                    removed += crate::loss_pending::remove_collection_chunk(
                        &txn,
                        id.0,
                        dropped,
                        DROP_PURGE_CHUNK.saturating_sub(removed),
                    )?;
                }
                if removed < DROP_PURGE_CHUNK {
                    let mut indexes = txn.open_table(tables::INDEX_ENTRIES)?;
                    let keys: Vec<(u32, Vec<u8>, Vec<u8>)> = {
                        let mut keys = Vec::new();
                        for row in indexes.range(index_range(id))?.take(DROP_PURGE_CHUNK - removed)
                        {
                            let (key, _) = row?;
                            let (_, index, value, doc) = key.value();
                            keys.push((index, value.to_vec(), doc.to_vec()));
                        }
                        keys
                    };
                    for (index, value, doc) in &keys {
                        indexes.remove((id.0, *index, value.as_slice(), doc.as_slice()))?;
                    }
                    removed += keys.len();
                }
                // The ranges are exhausted: the digest row of a collection
                // that is gone goes with this commit (a row of zeros and the
                // highest stamps of a life that has ended).
                if removed < DROP_PURGE_CHUNK {
                    txn.live_counts().lock().forget_digest(id.0);
                    row_to_forget = txn.open_table(tables::LIVE_DIGESTS)?.get(id.0)?.is_some();
                    // and the instant the register's burial recorded, which has done its work
                    if txn.open_table(tables::PURGE_NOT_BEFORE)?.remove(id.0)?.is_some() {
                        row_to_forget = true;
                    }
                }
                removed
            }
        };
        // Nothing removed, nothing to commit: the collection came back, or a
        // concurrent purge of the same id got there first.
        let committed = removed > 0 || row_to_forget;
        if committed {
            txn.commit()?;
        } else {
            txn.abort()?;
        }
        // The hold ends with the commit: the remake below takes the writer again, and its wait is not this chunk's.
        let held = held_from.elapsed();
        if committed {
            // The chunk that emptied the id's ranges completes the purge (P10): the one place that knows the dropped life's rows
            // are gone. A plain name whose options row is above its floor (a creation of it was seen while the rows stood, and waited
            // for this purge) is made again from the row, with no entry to offer again: the creation's life, dated by the row, unmarked.
            // The remake judges everything again under its own writer (a name that is held, swapped, a stage or a shadow, or a row at or
            // below the floor, makes nothing), and a failure of it does not fail the purge: the next entry or page asks again.
            // A read-only look first (no writer): a purge that has nothing to make, which is nearly every purge, takes no writer transaction
            // beyond its chunks (the writer is released between chunks, and a burial is one DDL transaction: tests pin both).
            if removed < DROP_PURGE_CHUNK
                && self.remake_is_wanted(id, None, None).unwrap_or(false)
                && let Err(error) = self.remake_from_the_row(id, None)
            {
                warn!(collection = %id, %error, "the purge completed, and making the collection again from its row failed");
            }
        }
        // For the purger's DEBUG and INFO lines (`purge::ChunkPhases`).
        self.purges.phases.note(warm, wait, held);
        Ok(removed)
    }

    /// Persist a modified collection definition (used when adding an index).
    /// Whether the definition standing under `read`'s name in `txn` is still
    /// exactly `read`.
    ///
    /// For a change that decides from a definition read before it took the
    /// writer and then writes that definition back under it. The read is not
    /// under the writer, so another change to the collection can commit in
    /// between, and writing the earlier copy back erased it: of two index
    /// creates only one definition survived, the other's entries orphaned.
    /// Checked once the writer is held, a changed definition sends the change
    /// back to decide again from what stands; nothing can change it after
    /// that. [`crate::index::mark_multikey`] re-reads through the transaction
    /// for the same reason.
    /// How many times a definition write-back may lose its race before the
    /// attempt is an error rather than another try.
    ///
    /// **Ten thousand, which no contention reaches.** The retry is a loop now,
    /// so it cannot overflow a stack, and the bound's only remaining job is to
    /// stop a check that can *never* pass — a bug, not a busy node. An earlier
    /// version bounded it at sixteen on the reasoning that "a real race is
    /// resolved in one or two attempts", and that reasoning was wrong: K
    /// concurrent schema changes on one collection queue at the writer gate, so
    /// the last of them loses K−1 races with nothing wrong at all. A review
    /// measured it — seventeen threads already produced errors, and thirty-two
    /// parallel index creates returned eight to ten HTTP 500s a round.
    pub(crate) const MAX_DEFINITION_RETRIES: u32 = 10_000;

    /// The error a caller gets instead of retrying for ever.
    pub(crate) fn retries_exhausted_error(db: &str, collection: &str) -> crate::StorageError {
        crate::StorageError::Transaction(format!(
            "the definition of {db}.{collection} still did not match what was read after {} \
             attempts to write it back, so the attempt was abandoned. That is a bug in this \
             build, or contention beyond anything expected",
            Self::MAX_DEFINITION_RETRIES
        ))
    }

    pub(crate) fn definition_is(txn: &crate::capture::Txn, read: &CollectionMeta) -> Result<bool> {
        #[cfg(test)]
        if definition_hooks::never() {
            return Ok(false);
        }
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let Some(standing) = collections.get((read.db.as_str(), read.name.as_str()))? else {
            return Ok(false);
        };
        // **Compared as encodings, not as trees.** `==` on a `CollectionMeta`
        // descends into a partial filter's `Document`, and `Bson`'s equality is
        // `f64`'s: `NaN != NaN`, so a filter holding one made this answer `false`
        // for a definition that had not changed at all -- and every caller
        // retried, by calling itself then, so the node overflowed its stack and
        // aborted. `IndexMeta::differences` made the same comparison on the
        // filter alone, and is fixed the same way.
        //
        // Until ADR-182 the store held relaxed JSON, where a NaN serialises to
        // `null`, so both sides came back `Null` and the check passed **by
        // accident of a lossy encoding**. Preserving the type exposed the
        // comparison; the comparison was always the defect.
        //
        // Both sides go through the same encoder, so this is reflexive for every
        // value -- including one no `PartialEq` can compare with itself -- and it
        // does not depend on the bytes a past build happened to write.
        let decoded = serde_json::from_slice::<CollectionMeta>(standing.value())?;
        Ok(serde_json::to_vec(&decoded)? == serde_json::to_vec(read)?)
    }

    pub(crate) fn put_collection_meta(txn: &WriteTxn<'_>, meta: &CollectionMeta) -> Result<()> {
        let created = {
            let mut collections = txn.open_table(tables::COLLECTIONS)?;
            // **The row's mark is never lowered by a write of the row (plan 1.2):** a writer that read the row
            // before a mark was raised, or built it from a copy, keeps the later of each time. A standing row that does
            // not decode is written over, as before.
            let standing: Option<CollectionMeta> = collections
                .get((meta.db.as_str(), meta.name.as_str()))?
                .and_then(|raw| serde_json::from_slice(raw.value()).ok());
            let joined;
            let meta = match standing {
                Some(standing) if standing.mark.joined(&meta.mark) != meta.mark => {
                    let mut kept = meta.clone();
                    kept.mark = standing.mark.joined(&meta.mark);
                    joined = kept;
                    &joined
                }
                _ => meta,
            };
            collections
                .insert(
                    (meta.db.as_str(), meta.name.as_str()),
                    serde_json::to_vec(meta)?.as_slice(),
                )?
                .is_none()
        };
        // Its name if it arrived, and what its configuration now asks of the background workers
        txn.note_collection_written(meta);
        // A write of metadata that made the collection arrive is an arrival like any other
        if created {
            crate::register::forget_visible_row(txn, &meta.db, &meta.name)?;
        }
        Ok(())
    }
}

/// What a join did with the stages a snapshot listed as not alive at its sender: the ones this member's own tests buried (it
/// recorded its own tombstone), the ones its database tombstone refuses, the ones it holds a collection of, and the ones it holds no
/// collection of that its tests do not bury.
#[derive(Debug, Default)]
pub(crate) struct ListedStages {
    pub(crate) buried: Vec<CollectionId>,
    /// Stages whose creation this member's database tombstone refuses: it recorded its own tombstone at the database drop's stamp.
    pub(crate) refused: Vec<CollectionId>,
    /// Stages this member holds a collection of (alive after the passes), listed at the sender as not alive.
    pub(crate) held: Vec<CollectionId>,
    pub(crate) left: Vec<CollectionId>,
}

/// What a logical name resolves to on a member (ADR-272, Q6.4 item 0): the collection to read or write, its physical name, and the
/// stamp of the register event that made it visible (`None` for the identity: no event in effect).
#[derive(Clone, Debug)]
pub struct Resolved {
    pub meta: CollectionMeta,
    pub physical: String,
    pub visible: Option<Stamp>,
}

/// The stages this run made that no `$out` has yet bound or abandoned, and the wake for the scan that takes the ones an `$out` left.
///
/// A stage in `made` is its `$out`'s: the scan of the stages of this member's origin leaves it. A stage leaves `made` when its `$out`
/// settles it (it bound it, or abandoned it), and also when the `$out` ends without doing either (the request was cut, the writer was
/// busy to the end, an error, a panic): that is a hand-off, and it wakes the scan, which then abandons the stage as soon as this
/// member may mint an abandon, without waiting for a restart.
pub(crate) struct StageBook {
    made: parking_lot::Mutex<std::collections::BTreeSet<(String, String)>>,
    orphaned: tokio::sync::watch::Sender<u64>,
}

impl StageBook {
    fn new() -> Self {
        Self {
            made: parking_lot::Mutex::new(std::collections::BTreeSet::new()),
            orphaned: tokio::sync::watch::channel(0).0,
        }
    }

    /// Note a stage as this run's. Answers whether it was not noted already.
    fn note(&self, db: &str, physical: &str) -> bool {
        self.made.lock().insert((db.to_string(), physical.to_string()))
    }

    fn contains(&self, db: &str, physical: &str) -> bool {
        self.made.lock().contains(&(db.to_string(), physical.to_string()))
    }

    /// The `$out` settled the stage: it is nobody's to take.
    fn settle(&self, db: &str, physical: &str) {
        self.made.lock().remove(&(db.to_string(), physical.to_string()));
    }

    /// The `$out` ended without settling the stage: the scan's now, and woken. Does no I/O.
    fn hand_off(&self, db: &str, physical: &str) {
        let had = self.made.lock().remove(&(db.to_string(), physical.to_string()));
        if had {
            self.orphaned.send_modify(|woken| *woken += 1);
        }
    }
}

impl std::fmt::Debug for StageBook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StageBook").field("made", &*self.made.lock()).finish()
    }
}

/// Move-only handle for an in-flight replacing `$out` staging collection.
///
/// Intentionally implements neither `Clone` nor `Default`: [`Engine::bind_out_stage`] and
/// [`Engine::abandon_out_stage`] consume it by value so no caller can bind a stage twice.
///
/// A handle dropped before its stage is bound or abandoned (a request cut short, an error that
/// returned early, a panic that unwound) hands the stage to the scan of this member's own stages and
/// wakes it ([`Engine::subscribe_stage_orphans`]); the drop does no I/O itself.
#[derive(Debug)]
pub struct PendingBind {
    pub(crate) db: String,
    pub(crate) logical: String,
    pub(crate) physical: String,
    pub(crate) stage_meta: CollectionMeta,
    pub(crate) target_existed_at_start: bool,
    book: Arc<StageBook>,
    /// Set by the engine once the stage is bound or abandoned: the drop then hands nothing off.
    settled: bool,
}

impl Drop for PendingBind {
    fn drop(&mut self) {
        if !self.settled {
            self.book.hand_off(&self.db, &self.physical);
        }
    }
}

impl PendingBind {
    pub fn db(&self) -> &str {
        &self.db
    }

    pub fn logical(&self) -> &str {
        &self.logical
    }

    pub fn physical(&self) -> &str {
        &self.physical
    }

    pub fn stage_meta(&self) -> &CollectionMeta {
        &self.stage_meta
    }

    pub fn stage_created(&self) -> Stamp {
        self.stage_meta.stage.expect("a stage always carries StageMeta").created
    }

    pub fn target_existed_at_start(&self) -> bool {
        self.target_existed_at_start
    }
}

/// Compare target options by content between the stage's creation snapshot and the target's
/// currently visible physical collection: merge policy, join retention, loss limits, and
/// validator (schema, level, and action).
fn target_options_equal(stage: &CollectionMeta, target: &CollectionMeta) -> bool {
    stage.merge_policy == target.merge_policy
        && stage.append_only == target.append_only
        && stage.join_retention_ms == target.join_retention_ms
        && stage.loss_limits == target.loss_limits
        && match (&stage.validator, &target.validator) {
            (None, None) => true,
            (Some(a), Some(b)) => {
                a.level == b.level && a.action == b.action && documents_equal(&a.schema, &b.schema)
            }
            _ => false,
        }
}

/// Whether two documents hold the same fields with the same values, in any order, a NaN equal to a NaN: a definition made again with
/// the same NaN in it is the same definition, where `==` on a double would call it a change for good.
fn documents_equal(a: &bson::Document, b: &bson::Document) -> bool {
    a.len() == b.len()
        && a.iter().all(|(key, value)| b.get(key).is_some_and(|other| values_equal(value, other)))
}

fn values_equal(a: &bson::Bson, b: &bson::Bson) -> bool {
    use bson::Bson;
    match (a, b) {
        (Bson::Double(x), Bson::Double(y)) => x == y || (x.is_nan() && y.is_nan()),
        (Bson::Document(x), Bson::Document(y)) => documents_equal(x, y),
        (Bson::Array(x), Bson::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| values_equal(p, q))
        }
        _ => a == b,
    }
}

/// Compare two index sets by content (name, keys, uniqueness/enforcement, TTL, partial filter),
/// ignoring per-incarnation metadata (`created`, `id`, and node-local `multikey`).
fn target_indexes_equal(stage: &[kimmy_core::IndexMeta], target: &[kimmy_core::IndexMeta]) -> bool {
    if stage.len() != target.len() {
        return false;
    }
    #[derive(PartialEq, Eq)]
    struct IndexContent<'a> {
        name: &'a str,
        fields: &'a [kimmy_core::IndexField],
        unique: bool,
        enforcement: Option<kimmy_core::Enforcement>,
        expire_after_secs: Option<i64>,
    }
    fn canonical(
        indexes: &[kimmy_core::IndexMeta],
    ) -> Vec<(IndexContent<'_>, Option<&bson::Document>)> {
        let mut items: Vec<_> = indexes
            .iter()
            .map(|idx| {
                (
                    IndexContent {
                        name: idx.name.as_str(),
                        fields: idx.fields.as_slice(),
                        unique: idx.unique,
                        enforcement: idx.unique.then_some(idx.enforcement),
                        expire_after_secs: idx.expire_after_secs,
                    },
                    idx.partial_filter.as_ref(),
                )
            })
            .collect();
        items.sort_by_key(|(item, _)| item.name);
        items
    }
    // A partial filter is compared by value, a NaN in it equal to a NaN, so that a filter made again as it was is no change
    canonical(stage).iter().zip(canonical(target).iter()).all(|((a, fa), (b, fb))| {
        a == b
            && match (fa, fb) {
                (None, None) => true,
                (Some(x), Some(y)) => documents_equal(x, y),
                _ => false,
            }
    })
}

/// A stage's creation, as the creating route knows it: what the entry carries, and the creation's own stamp when the route
/// has the entry (a replicated creation); a local creation takes the stamp it mints.
#[derive(Clone)]
pub(crate) struct StageArg {
    pub(crate) info: kimmy_core::StageInfo,
    pub(crate) created: Option<Stamp>,
    /// The target's index definitions the stage is made with, each with its own stamp (the entry's `indexes`).
    pub(crate) indexes: Vec<kimmy_core::IndexMeta>,
}

/// What creating a collection inside a caller's transaction found.
pub(crate) enum InTxn {
    /// Created, with the entry logged for it if one was asked for.
    Created(Box<CollectionMeta>, Option<OplogEntry>),
    /// A collection of the name already stands.
    Exists,
    /// The caller's tombstone rule judged the creation history.
    History,
}

/// Build a DDL oplog entry with a BSON-encoded payload.
///
/// Every schema change names its target by db and collection *name*, not only
/// by the entry's collection id: ids are derived from names by a hash, and a
/// hash cannot be inverted, so a peer meeting a collection for the first time
/// could not otherwise learn what to call it.
pub(crate) fn ddl_entry<T: serde::Serialize>(
    stamp: Stamp,
    kind: OpKind,
    collection: CollectionId,
    payload: &T,
) -> Result<OplogEntry> {
    Ok(OplogEntry {
        stamp,
        kind,
        collection,
        doc_id: None,
        body: Some(bson::serialize_to_vec(payload)?),
        meta: None,
    })
}

/// A stage's creation entry carrying `indexes` as the target's definitions, as a writer whose target held them would have made it:
/// `creation` (a stage's `CreateCollection`) with its body's `indexes` replaced, its stamp and everything else unchanged. Tests use it to
/// give a stage definitions stamped where the test needs them, through the one route a stage's definitions take.
#[cfg(test)]
pub(crate) fn stage_creation_carrying(
    creation: &OplogEntry,
    indexes: Vec<kimmy_core::IndexMeta>,
) -> OplogEntry {
    assert_eq!(creation.kind, OpKind::CreateCollection, "premise: a creation entry");
    let mut body: kimmy_core::CollectionCreate =
        bson::deserialize_from_slice(creation.body.as_deref().expect("a creation has a body"))
            .expect("the creation body decodes");
    assert!(body.stage.is_some(), "premise: the creation of a stage");
    body.indexes = indexes;
    OplogEntry {
        body: Some(bson::serialize_to_vec(&body).expect("the creation body encodes")),
        ..creation.clone()
    }
}

/// An ascending single-field index named `name` on `path`, made at `created`: a definition as a stage's creation carries it.
#[cfg(test)]
pub(crate) fn carried_index(name: &str, path: &str, created: Stamp) -> kimmy_core::IndexMeta {
    kimmy_core::IndexMeta {
        id: kimmy_core::IndexMeta::derive_id(name),
        name: name.into(),
        fields: vec![kimmy_core::IndexField::ascending(path)],
        unique: false,
        enforcement: kimmy_core::Enforcement::Local,
        multikey: false,
        expire_after_secs: None,
        partial_filter: None,
        created: Some(created),
    }
}

fn decode_hlc(bytes: &[u8]) -> Result<Hlc> {
    let fixed: [u8; kimmy_core::HLC_ENCODED_LEN] = bytes
        .try_into()
        .map_err(|_| StorageError::Corrupt("version vector entry is not an Hlc".into()))?;
    Ok(Hlc::from_bytes(fixed))
}

fn decode_origin(bytes: &[u8]) -> Result<Origin> {
    let fixed: [u8; Origin::LEN] = bytes
        .try_into()
        .map_err(|_| StorageError::Corrupt("version vector key is not an origin".into()))?;
    Ok(Origin::from_bytes(fixed))
}

/// Append one oplog entry inside an existing transaction.
///
/// Always called in the same transaction as the change it describes, so the log
/// and the data can never disagree — there is no window in which a document is
/// updated but unlogged, or logged but not applied.
/// Raise one origin's entry in a version table, never lowering it.
///
/// Shared by both vectors, so they cannot drift in how they compare — and so a
/// vector can only ever move forward, which is the invariant that keeps a
/// rebuild from granting coverage the oplog never held.
/// **The figure** (ADR-282): keep [`tables::OPLOG_FIGURE`] beside a raise of the version vector at
/// `stamp`, called just before it. An observation's raise over a figure with no row leaves a row where the version vector
/// stood; any other raise of an origin that has a row moves the row up to it, or drops the row where it passes the
/// version vector (the figure is the vector again). A row is only ever of this member's own origins: only it appends
/// observations.
pub(crate) fn note_figure(
    txn: &crate::capture::Txn,
    stamp: &Stamp,
    observation: bool,
) -> Result<()> {
    let key = stamp.origin().to_bytes();
    let version = match txn.open_table(tables::OPLOG_VERSIONS)?.get(key.as_slice())? {
        Some(at) => decode_hlc(at.value())?,
        None => Hlc::ZERO,
    };
    let mut figure = txn.open_table(tables::OPLOG_FIGURE)?;
    let row = match figure.get(key.as_slice())? {
        Some(at) => Some(decode_hlc(at.value())?),
        None => None,
    };
    match row {
        None if observation && stamp.hlc > version => {
            figure.insert(key.as_slice(), version.to_bytes().as_slice())?;
        }
        Some(_) if !observation && stamp.hlc > version => {
            figure.remove(key.as_slice())?;
        }
        Some(row) if !observation && stamp.hlc > row => {
            figure.insert(key.as_slice(), stamp.hlc.to_bytes().as_slice())?;
        }
        _ => {}
    }
    Ok(())
}

pub(crate) fn raise_version(
    txn: &crate::capture::Txn,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    stamp: &Stamp,
) -> Result<bool> {
    raise_origin_version(txn, table, stamp.origin(), stamp.hlc)
}

/// [`raise_version`] for an origin and a position, which is what a vector holds: the table is
/// keyed by the origin's 34 bytes (node, then epoch).
pub(crate) fn raise_origin_version(
    txn: &crate::capture::Txn,
    table: redb::TableDefinition<&'static [u8], &'static [u8]>,
    origin: Origin,
    hlc: Hlc,
) -> Result<bool> {
    let mut versions = txn.open_table(table)?;
    let key = origin.to_bytes();
    let higher = match versions.get(key.as_slice())? {
        Some(current) => hlc > decode_hlc(current.value())?,
        None => true,
    };
    if higher {
        versions.insert(key.as_slice(), hlc.to_bytes().as_slice())?;
    }
    Ok(higher)
}

/// Whether the oplog is missing the entry stamped `stamp` and may take it: not held, and **above** retention's record for the origin,
/// which `gc` raises in the transaction that removes the entries (an entry retention took is not rebuilt below its own horizon).
/// Read **in the write transaction**, so two appliers of one entry cannot both decide yes. It reads only the stamp, so it is the
/// same answer for every kind. ADR-228.
///
/// This is the question for an entry that is **not** being applied: a key held marked as never applied is held. A write that is
/// being applied asks [`applied_entry_is_owed`].
pub(crate) fn entry_is_owed_to_the_oplog(
    tables: &mut ReplicatedTables<'_, '_>,
    stamp: &Stamp,
) -> Result<bool> {
    #[cfg(test)]
    owed_reads::note();
    if holds_entry(tables, stamp)? {
        return Ok(false);
    }
    is_above_what_retention_took(tables.collected()?, stamp)
}

/// Whether the log holds the entry stamped `stamp`, applied or not.
pub(crate) fn holds_entry(tables: &mut ReplicatedTables<'_, '_>, stamp: &Stamp) -> Result<bool> {
    Ok(tables.oplog()?.get(codec::oplog_key(stamp).as_slice())?.is_some())
}

/// The test of [`entry_is_owed_to_the_oplog`], over the two tables of a read transaction.
fn is_owed_in(
    oplog: &impl ReadableTable<&'static [u8], &'static [u8]>,
    collected: &impl ReadableTable<&'static [u8], &'static [u8]>,
    stamp: &Stamp,
) -> Result<bool> {
    let key = codec::oplog_key(stamp);
    if oplog.get(key.as_slice())?.is_some() {
        return Ok(false);
    }
    is_above_what_retention_took(collected, stamp)
}

fn is_above_what_retention_took(
    collected: &impl ReadableTable<&'static [u8], &'static [u8]>,
    stamp: &Stamp,
) -> Result<bool> {
    let origin = stamp.origin().to_bytes();
    let above = match collected.get(origin.as_slice())? {
        Some(current) => stamp.hlc > decode_hlc(current.value())?,
        None => true,
    };
    Ok(above)
}

/// Whether a write that **is** being applied here is owed to the oplog: [`entry_is_owed_to_the_oplog`], or the log holds it marked
/// as never applied (`tables::OPLOG_UNAPPLIED`). Such a key is owed whatever retention's record says: [`append_oplog_at`] takes the
/// mark off and gives the entry a new arrival position, so that every reader by arrival is handed what is now applied.
pub(crate) fn applied_entry_is_owed(
    tables: &mut ReplicatedTables<'_, '_>,
    stamp: &Stamp,
) -> Result<bool> {
    Ok(entry_is_owed_to_the_oplog(tables, stamp)? || is_marked_unapplied(tables, stamp)?)
}

/// Whether the log holds the entry stamped `stamp` marked as never applied here.
fn is_marked_unapplied(tables: &mut ReplicatedTables<'_, '_>, stamp: &Stamp) -> Result<bool> {
    let key = codec::oplog_key(stamp);
    Ok(tables.unapplied()?.get(key.as_slice())?.is_some())
}

/// What became of an entry this member took and did not apply ([`keep_unapplied`]).
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Kept {
    /// The log took the entry, marked.
    pub(crate) appended: bool,
    /// The log held it as state, and its held mark was released.
    pub(crate) released: bool,
}

/// **An entry this member takes and does not apply.** Where the log is owed it ([`entry_is_owed_to_the_oplog`]), it is appended
/// marked as never applied (`tables::OPLOG_UNAPPLIED`), with an arrival position, raising what an applied append would raise at its
/// position: the caller's vectors come to cover it, so the log must be able to serve it. No document, index or count is written.
/// A key the log already holds keeps what it is, and a held mark on it is released as it arrives in position (ADR-169).
///
/// Nothing is appended under `Position::Hold` (a page's rows and refusals are state, not history), and nothing for an entry that
/// names no document.
pub(crate) fn keep_unapplied(
    tables: &mut ReplicatedTables<'_, '_>,
    entry: &OplogEntry,
    position: Position,
) -> Result<Kept> {
    if position != Position::Hold
        && entry.doc_id.is_some()
        && entry_is_owed_to_the_oplog(tables, &entry.stamp)?
    {
        append_row(tables, entry, position, false)?;
        return Ok(Kept { appended: true, released: false });
    }
    Ok(Kept { appended: false, released: release_as_it_arrives(tables, &entry.stamp, position)? })
}

/// [`release_held`] where `position` is a window, and nothing otherwise. -> whether a held mark was released.
pub(crate) fn release_as_it_arrives(
    tables: &mut ReplicatedTables<'_, '_>,
    stamp: &Stamp,
    position: Position,
) -> Result<bool> {
    match position {
        Position::InWindow(window) => release_held(tables, stamp, &window),
        Position::Raise | Position::Hold => Ok(false),
    }
}

/// Whether [`keep_unapplied`] would write anything for `entry`, asked of the committed state, so that a caller that holds no
/// writer takes one only for a write there is to make. An answer of nothing to do stands: what the log holds or retention took
/// does not come back to be owed.
pub(crate) fn keeping_would_write(
    txn: &redb::ReadTransaction,
    entry: &OplogEntry,
    position: Position,
) -> Result<bool> {
    if position != Position::Hold
        && entry.doc_id.is_some()
        && is_owed_in(
            &txn.open_table(tables::OPLOG)?,
            &txn.open_table(tables::OPLOG_COLLECTED)?,
            &entry.stamp,
        )?
    {
        return Ok(true);
    }
    let Position::InWindow(_) = position else {
        return Ok(false);
    };
    let key = codec::oplog_key(&entry.stamp);
    Ok(txn.open_table(tables::OPLOG_HELD)?.get(key.as_slice())?.is_some())
}

/// Test-only: how many times this thread asked whether a delete's entry is owed, so a
/// test can say which apply paths pay the oplog read and which do not.
#[cfg(test)]
pub(crate) mod owed_reads {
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

impl Engine {
    /// Decide at open whether the table is complete: it is when `through` is at
    /// the oplog's tail (or the oplog is empty). A `through` **above** the tail
    /// can only be a rewind by a build that does not know the table, and the
    /// table is untrusted: `through` is cleared, so the backfill starts from
    /// zero. O(1) in the oplog: two edge reads.
    pub(crate) fn decide_violations_ready(db: &redb::Database) -> Result<bool> {
        let txn = crate::capture::Unlogged::new(db.begin_write()?);
        let ready = {
            let oplog = txn.open_table(tables::OPLOG)?;
            let mut table = txn.open_table(tables::UNIQUE_VIOLATIONS)?;
            let tail = oplog.last()?.map(|(k, _)| k.value().to_vec());
            match (tail, crate::violations_table::through_of(&table)?) {
                (None, _) => true,
                (Some(tail), Some(through)) if through.as_slice() == tail.as_slice() => true,
                (Some(tail), Some(through)) if through.as_slice() > tail.as_slice() => {
                    warn!(
                        "the unique-violations table claims to be complete past the oplog's \
                         tail, which only a rewind by a build that does not maintain it leaves; \
                         it is rebuilt from the oplog in the background"
                    );
                    // Every row goes with it: the table is untrusted, and a ready
                    // table is then structurally the oplog's violations.
                    let keys: Vec<Vec<u8>> = table
                        .iter()?
                        .map(|row| Ok(row?.0.value().to_vec()))
                        .collect::<Result<_>>()?;
                    for key in keys {
                        table.remove(key.as_slice())?;
                    }
                    false
                }
                _ => false,
            }
        };
        txn.commit()?;
        Ok(ready)
    }
}

impl Engine {
    /// The entry this node holds under `stamp`, if any.
    ///
    /// A point lookup, for a caller that minted an entry a moment ago and
    /// wants to hand it to a peer directly — a schema change confirming
    /// itself on every live member (ADR-140) — rather than wait for
    /// anti-entropy to carry it.
    pub fn oplog_entry(&self, stamp: &Stamp) -> Result<Option<OplogEntry>> {
        let txn = self.db().begin_read()?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let key = codec::oplog_key(stamp);
        match oplog.get(key.as_slice())? {
            Some(raw) => Ok(Some(codec::decode_oplog_entry(key.as_slice(), raw.value())?)),
            None => Ok(None),
        }
    }
}

/// Whether appending an entry moves this node's version vectors to its stamp.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Position<'a> {
    /// The entry is the next thing this node has seen of its origin — a
    /// local write, or a replicated window served contiguously from this
    /// node's own position — so both vectors move to it: appending is the
    /// strongest form of having seen it (ADR-054).
    Raise,
    /// The entry is a snapshot document (ADR-152): state, arriving in key
    /// order rather than stamp order, from a snapshot that may still be
    /// running. The coverage a snapshot grants is recorded once, when it
    /// completes, and is the vector served with its first page; moving the
    /// vectors per document would carry the position to whatever stamp
    /// arrived last, over an entry for a document the sender wrote behind
    /// the cursor and the snapshot never carried — the hole ADR-148 forbids,
    /// which the first form of the restore opened on every page.
    Hold,
    /// [`Self::Raise`], and the caller vouches that the entry arrived in a
    /// window served **contiguously from this node's own position** — a pulled
    /// sync window or a push, both through `Engine::apply_peer_batch` (ADR-143,
    /// ADR-148). Only this variant releases a held mark on an entry this node
    /// already holds (ADR-169): servable means "can serve a contiguous window
    /// containing this", and an entry physically in the oplog that arrived in
    /// such a window has that property whether or not it was appended now. A
    /// plain `Raise` — a local write, a hand-applied `apply_remote`, a batch
    /// with no window behind it — says nothing about contiguity and releases
    /// nothing.
    InWindow(Window<'a>),
}

/// Positions are equal where they are the same kind: what a window says of how it arrived is no
/// part of what the vectors do.
impl PartialEq for Position<'_> {
    fn eq(&self, other: &Self) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }
}

impl Eq for Position<'_> {}

#[cfg(test)]
impl Position<'static> {
    /// In a window that a push to `own` carried.
    pub(crate) fn pushed(own: kimmy_core::Origin) -> Self {
        Position::InWindow(Window { own, arrival: Arrival::Push })
    }
}

/// A window an entry is applied from, as its release is judged.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Window<'a> {
    /// This member's current origin: whose parked writes are its own.
    pub(crate) own: kimmy_core::Origin,
    pub(crate) arrival: Arrival<'a>,
}

/// How a window of a peer's entries arrived: what a release of a write of this member's own that
/// is held parked stands on (ADR-148, amended). **There is no default:** whoever applies a window
/// says which it is, so that none reads as walked from below by being left unsaid.
#[derive(Clone, Copy)]
pub enum Arrival<'a> {
    /// A push: walked from below what it carries, from a position the pusher has just asked this
    /// member for.
    Push,
    /// A pull.
    Pull {
        /// The vector the request **sent** as what this member holds; `None` for a repair
        /// replay, which sends none and is walked from its floor.
        held: Option<&'a kimmy_core::VersionVector>,
        /// Whether the member that served the window has read behind a stamp of this member's
        /// own. Asked inside the release's write transaction.
        vouched: &'a dyn Fn(&Stamp) -> bool,
    },
}

impl std::fmt::Debug for Arrival<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Arrival::Push => f.write_str("Push"),
            Arrival::Pull { held, .. } => f.debug_struct("Pull").field("held", held).finish(),
        }
    }
}

impl Arrival<'_> {
    /// Whether this arrival releases `parked`, a write of this member's own held parked. A walk
    /// from below it carries what follows it: a push, a pull that sent nothing held, and a pull
    /// above what it sent as held. At or below that, the window carries an entry only inside a
    /// span the request named, which walks nothing from below: the peer's own reading is asked.
    fn releases_own_parked(&self, parked: &Stamp) -> bool {
        match self {
            Arrival::Push | Arrival::Pull { held: None, .. } => true,
            Arrival::Pull { held: Some(held), vouched } => {
                parked.hlc > held.get(parked.origin()) || vouched(parked)
            }
        }
    }
}

pub(crate) fn append_oplog(txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<()> {
    append_oplog_at(txn, entry, Position::Raise).map(|_| ())
}

/// [`append_oplog`], with the caller saying whether the vectors move. The entry
/// is one applied here (or one that no reader may pass over: a schema change, a
/// member's own report); one taken and not applied goes through
/// [`keep_unapplied`].
/// -> whether a held mark was released on an entry this node already held
/// ([`release_held_in_position`]), for the caller to count once it commits.
pub(crate) fn append_oplog_at(
    txn: &WriteTxn<'_>,
    entry: &OplogEntry,
    position: Position,
) -> Result<bool> {
    ReplicatedTables::within(txn, |tables| Ok(append_row(tables, entry, position, true)?.released))
}

/// What an append did ([`append_row`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Appended {
    /// Whether the entry took a new arrival position: the log did not hold it, or held it as never applied and it is
    /// applied now. A reader by arrival is told of it by the entry only then.
    pub(crate) new_arrival: bool,
    /// Whether a held mark was released on an entry the log already held ([`release_held`]), for the caller to count
    /// once it commits.
    pub(crate) released: bool,
}

/// The one body that writes an entry into the oplog. `applied` says whether
/// this member applies it; if not, the key is marked in `OPLOG_UNAPPLIED`.
pub(crate) fn append_row(
    tables: &mut ReplicatedTables<'_, '_>,
    entry: &OplogEntry,
    position: Position,
    applied: bool,
) -> Result<Appended> {
    if !entry.kind.is_document()
        || entry.stamp.node == tables.txn().engine.node_id()
        || matches!(position, Position::Hold)
    {
        tables.txn().not_only_documents.store(true, std::sync::atomic::Ordering::Relaxed);
    }
    let key = codec::oplog_key(&entry.stamp);
    tables.txn().note_mutation();
    let oplog = tables.oplog()?;
    let existed =
        oplog.insert(key.as_slice(), codec::encode_oplog_entry(entry).as_slice())?.is_some();
    // The one way a violation entry enters the oplog, and so the one place its
    // row is written: in the entry's own transaction, idempotent for a
    // re-appended one (ADR-200).
    if entry.kind == OpKind::UniqueViolation {
        tables.txn().open_table(tables::UNIQUE_VIOLATIONS)?.insert(
            crate::violations_table::row_key(entry.collection, key.as_slice()).as_slice(),
            [].as_slice(),
        )?;
    }

    // Re-appending an entry we already hold must not give it a second arrival
    // position. Peers resend overlapping ranges routinely, and a duplicate
    // arrival entry would deliver the same change twice to every stream.
    //
    // It must still release a held mark when it arrives in position: that is
    // the entry reaching this node as history after all (ADR-160, ADR-169).
    //
    // **But one held as never applied, and applied now, moves.** No reader by
    // arrival was handed it, and any of them may have read past where it lies,
    // so it takes a new position at the end and its old one goes, whatever the
    // position says about the vectors (a snapshot page applies state too).
    let moved = existed && applied && tables.unapplied()?.remove(key.as_slice())?.is_some();
    if existed && !moved {
        let released = release_as_it_arrives(tables, &entry.stamp, position)?;
        return Ok(Appended { new_arrival: false, released });
    }

    // Same transaction as the entry, so the vector can never claim coverage of
    // something that was rolled back — a peer would then never be sent it.
    //
    // Both vectors: appending is also the strongest form of having seen it, so
    // witnessed stays at or above servable by construction (ADR-054). Not for
    // a snapshot document, whose coverage is granted once at the end — see
    // [`Position::Hold`].
    if matches!(position, Position::Raise | Position::InWindow(_)) {
        tables.raise(&entry.stamp, entry.kind.is_local_observation())?;
        // An entry appended in POSITION is not state, so any mark on its key
        // goes -- whoever left it. A key can carry a stale mark without the
        // entry: `rewind` removes oplog rows directly, and a mark it left
        // behind would otherwise make the re-delivered entry invisible to
        // every later `Engine::open` while the vectors it just raised said
        // otherwise. Symmetric with the `Hold` arm below rather than a special
        // case, which is what stops the two drifting. ADR-160.
        tables.held()?.remove(key.as_slice())?;
    } else if !moved {
        // An entry that moved is not marked held: the vectors came to cover it
        // when it was appended unapplied.
        //
        // Marked in the entry's own transaction, for the same reason the raise
        // is: a mark that outlived a rolled-back entry would hold the position
        // down over something this node does not hold, and one that was lost
        // while the entry committed would let `Engine::open` raise over it.
        // ADR-160.
        tables.held()?.insert(key.as_slice(), ())?;
    }

    // Whether the entry is one this member applied, in its own transaction. A
    // fresh append writes this either way, so a mark left standing on a key the
    // log no longer held never hides the entry that takes it.
    if !existed {
        let unapplied = tables.unapplied()?;
        if applied {
            unapplied.remove(key.as_slice())?;
        } else {
            unapplied.insert(key.as_slice(), ())?;
        }
    }

    tables.arrive(key.as_slice())?;
    Ok(Appended { new_arrival: true, released: false })
}

/// Reusable redb table handles and per-transaction caches for local insert batches
/// (`insert_many_versioned`, `insert_versioned`, `insert_in_txn`, and multi-write combiners).
///
/// Opens the hot tables (`DOCS`, `OPLOG`, `OPLOG_ARRIVAL`, `OPLOG_ARRIVAL_SEQ`, and lazily
/// `INDEX_ENTRIES`) once per transaction instead of once per document, caches collection index
/// definitions per `(db, name)`, tracks the monotonic arrival sequence in memory, probes cold
/// tables (`OPLOG_HELD`, `OPLOG_UNAPPLIED`, `LOSS_PENDING`) once for emptiness, and defers
/// `OPLOG_FIGURE`, `OPLOG_VERSIONS`, `OPLOG_WITNESSED`, `live_count::mark_of`, and
/// `index::mark_multikey` updates to [`Self::finish`].
pub(crate) struct BulkWriteTables<'txn> {
    pub(crate) docs: crate::live_count::Docs<'txn>,
    oplog: crate::capture::Table<'txn, &'static [u8], &'static [u8]>,
    arrival: crate::capture::Table<'txn, u64, &'static [u8]>,
    by_stamp: crate::capture::Table<'txn, &'static [u8], u64>,
    index_entries: Option<
        crate::walk::WalkTable<'txn, crate::capture::Table<'txn, tables::IndexKey<'static>, ()>>,
    >,
    next_arrival_seq: u64,
    held_empty: bool,
    unapplied_empty: bool,
    pub(crate) loss_pending_empty: bool,
    indexes_cache: Vec<((String, String), Vec<crate::meta::IndexMeta>)>,
    pending_multikey: Vec<((String, String), Vec<u32>)>,
    max_stamp: Option<Stamp>,
    appended_any: bool,
}

impl<'txn> BulkWriteTables<'txn> {
    /// Open the hot write tables and snapshot per-transaction empty flags and the next arrival
    /// sequence. Cold tables (`META`, `OPLOG_HELD`, `OPLOG_UNAPPLIED`, `LOSS_PENDING`) are closed
    /// immediately after probing so rare non-empty paths can open them without conflicting.
    pub(crate) fn open_for_write(txn: &'txn WriteTxn<'_>) -> Result<Self> {
        let docs = txn.open_table(tables::DOCS)?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let arrival = txn.open_table(tables::OPLOG_ARRIVAL)?;
        let by_stamp = txn.open_table(tables::OPLOG_ARRIVAL_SEQ)?;
        let next_arrival_seq = crate::arrival_high_water::next_position(
            arrival.last()?.map(|(seq, _)| seq.value()),
            &txn.open_table(tables::META)?,
        )?;
        let held_empty = txn.open_table(tables::OPLOG_HELD)?.is_empty()?;
        let unapplied_empty = txn.open_table(tables::OPLOG_UNAPPLIED)?.is_empty()?;
        let loss_pending_empty = txn.open_table(tables::LOSS_PENDING)?.is_empty()?;
        Ok(Self {
            docs,
            oplog,
            arrival,
            by_stamp,
            index_entries: None,
            next_arrival_seq,
            held_empty,
            unapplied_empty,
            loss_pending_empty,
            indexes_cache: Vec::new(),
            pending_multikey: Vec::new(),
            max_stamp: None,
            appended_any: false,
        })
    }

    /// Resolve (or load and cache) the index cache slot for `(coll.db, coll.name)`.
    fn ensure_indexes_cached(
        &mut self,
        txn: &'txn WriteTxn<'_>,
        coll: &crate::meta::CollectionMeta,
    ) -> Result<usize> {
        if let Some(pos) = self
            .indexes_cache
            .iter()
            .position(|((db, name), _)| db == &coll.db && name == &coll.name)
        {
            return Ok(pos);
        }
        let indexes = crate::index::current_indexes(txn, coll)?;
        self.indexes_cache.push(((coll.db.clone(), coll.name.clone()), indexes));
        Ok(self.indexes_cache.len() - 1)
    }

    /// Whether `coll` has at least one secondary index in this transaction.
    pub(crate) fn has_any_index(
        &mut self,
        txn: &'txn WriteTxn<'_>,
        coll: &crate::meta::CollectionMeta,
    ) -> Result<bool> {
        let pos = self.ensure_indexes_cached(txn, coll)?;
        Ok(!self.indexes_cache[pos].1.is_empty())
    }

    /// Whether `coll` has at least one unique secondary index in this transaction.
    pub(crate) fn has_unique_index(
        &mut self,
        txn: &'txn WriteTxn<'_>,
        coll: &crate::meta::CollectionMeta,
    ) -> Result<bool> {
        let pos = self.ensure_indexes_cached(txn, coll)?;
        Ok(self.indexes_cache[pos].1.iter().any(|idx| idx.unique))
    }

    /// Read-only Phase 1 index validation for a local insert: validates unkeyed refusals and
    /// unique constraints (against `INDEX_ENTRIES`, optional `wave_unique`, and optional
    /// `intra_batch_unique`) without mutating redb or `indexes_cache`. Returns `None` if `coll`
    /// has no secondary indexes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn plan_indexes_for_insert(
        &mut self,
        engine: &Engine,
        txn: &'txn WriteTxn<'_>,
        coll: &crate::meta::CollectionMeta,
        doc: &bson::Document,
        doc_key: &[u8],
        wave_unique: Option<&crate::index::WaveUniqueKeys>,
        intra_batch_unique: Option<&mut std::collections::HashSet<(u32, Vec<u8>)>>,
    ) -> Result<Option<(usize, crate::index::PlannedInsertIndexes)>> {
        let pos = self.ensure_indexes_cached(txn, coll)?;
        if self.indexes_cache[pos].1.is_empty() {
            return Ok(None);
        }
        let table = match self.index_entries.as_ref() {
            Some(table) => table,
            None => &*self.index_entries.insert(crate::walk::open_walk_table_in(
                txn,
                tables::INDEX_ENTRIES,
                crate::walk::WalkStop::in_write(),
            )?),
        };
        let planned = crate::index::plan_insert_indexes_with_wave(
            engine,
            table,
            coll,
            &self.indexes_cache[pos].1,
            doc,
            doc_key,
            wave_unique,
            intra_batch_unique,
        )?;
        Ok(Some((pos, planned)))
    }

    /// Look up the cached index id and uniqueness for `(cache_pos, idx_pos)`.
    pub(crate) fn cached_index_id_and_unique(
        &self,
        cache_pos: usize,
        idx_pos: usize,
    ) -> (u32, bool) {
        let idx = &self.indexes_cache[cache_pos].1[idx_pos];
        (idx.id, idx.unique)
    }

    /// Stage planned index entries into `out` and update cached/pending multikey flags without
    /// writing to `INDEX_ENTRIES` yet (ADR-299). Call [`Self::splice_index_entries`] after sorting
    /// `out`.
    pub(crate) fn stage_planned_indexes_for_insert(
        &mut self,
        coll: &crate::meta::CollectionMeta,
        cache_pos: usize,
        doc_key: &[u8],
        planned: crate::index::PlannedInsertIndexes,
        out: &mut Vec<(u64, u32, Vec<u8>, Vec<u8>)>,
    ) {
        let indexes = &mut self.indexes_cache[cache_pos].1;
        let mut newly_multikey = Vec::new();
        for (idx_pos, keys, multikey) in planned {
            let index = &mut indexes[idx_pos];
            let index_id = index.id;
            for key in keys {
                out.push((coll.id.0, index_id, key, doc_key.to_vec()));
            }
            if multikey && !index.multikey {
                index.multikey = true;
                newly_multikey.push(index_id);
            }
        }
        if !newly_multikey.is_empty() {
            if let Some((_, existing)) = self
                .pending_multikey
                .iter_mut()
                .find(|((db, name), _)| db == &coll.db && name == &coll.name)
            {
                for id in newly_multikey {
                    if !existing.contains(&id) {
                        existing.push(id);
                    }
                }
            } else {
                self.pending_multikey.push(((coll.db.clone(), coll.name.clone()), newly_multikey));
            }
        }
    }

    /// Splice a sorted, deduplicated slice of index entries into `INDEX_ENTRIES` via
    /// `CursorMut::insert_before` (ADR-299). Drops the cached `WalkTable` handle first so
    /// `INDEX_ENTRIES` can be reopened cleanly for write-only cursor splicing without exposing
    /// raw table access on `WalkTable`.
    pub(crate) fn splice_index_entries(
        &mut self,
        txn: &WriteTxn<'_>,
        entries: &[(u64, u32, Vec<u8>, Vec<u8>)],
    ) -> Result<()> {
        use std::ops::Bound;

        if entries.is_empty() {
            return Ok(());
        }
        self.index_entries = None;
        let mut table = txn.open_table(tables::INDEX_ENTRIES)?;

        let borrowed_at = |i: usize| -> tables::IndexKey<'_> {
            let (c, idx, k, dk) = &entries[i];
            (*c, *idx, k.as_slice(), dk.as_slice())
        };

        if entries.len() == 1 {
            table.insert(borrowed_at(0), ())?;
            return Ok(());
        }

        let at_end = match table.last()? {
            None => true,
            Some((last_k, _)) => last_k.value() < borrowed_at(0),
        };
        if at_end {
            let mut cursor = table.upper_bound_mut(Bound::<tables::IndexKey<'_>>::Unbounded)?;
            let mut idx = 0usize;
            let mut unordered = false;
            while idx < entries.len() {
                match cursor.insert_before(borrowed_at(idx), ()) {
                    Ok(()) => idx += 1,
                    Err(redb::CursorError::UnorderedKey) => {
                        unordered = true;
                        break;
                    }
                    Err(redb::CursorError::Storage(e)) => return Err(e.into()),
                    Err(other) => return Err(StorageError::Database(other.to_string())),
                }
            }
            cursor.close()?;
            if unordered {
                for i in idx..entries.len() {
                    table.insert(borrowed_at(i), ())?;
                }
            }
            return Ok(());
        }

        let mut i = 0usize;
        while i < entries.len() {
            let start_i = i;
            let mut cursor = table.lower_bound_mut(Bound::Included(borrowed_at(i)))?;
            while i < entries.len() {
                match cursor.insert_before(borrowed_at(i), ()) {
                    Ok(()) => i += 1,
                    Err(redb::CursorError::UnorderedKey) => break,
                    Err(redb::CursorError::Storage(e)) => return Err(e.into()),
                    Err(other) => return Err(StorageError::Database(other.to_string())),
                }
            }
            cursor.close()?;
            if i == start_i {
                table.insert(borrowed_at(i), ())?;
                i += 1;
            }
        }
        Ok(())
    }

    /// Phase 2 index write for a local insert planned by [`Self::plan_indexes_for_insert`].
    pub(crate) fn apply_planned_indexes_for_insert(
        &mut self,
        coll: &crate::meta::CollectionMeta,
        cache_pos: usize,
        doc_key: &[u8],
        planned: crate::index::PlannedInsertIndexes,
    ) -> Result<()> {
        let table = self
            .index_entries
            .as_mut()
            .expect("INDEX_ENTRIES was opened by plan_indexes_for_insert");
        let newly_multikey = crate::index::apply_planned_insert_indexes_with_table(
            table,
            coll,
            &mut self.indexes_cache[cache_pos].1,
            doc_key,
            planned,
        )?;
        if !newly_multikey.is_empty() {
            if let Some((_, existing)) = self
                .pending_multikey
                .iter_mut()
                .find(|((db, name), _)| db == &coll.db && name == &coll.name)
            {
                for id in newly_multikey {
                    if !existing.contains(&id) {
                        existing.push(id);
                    }
                }
            } else {
                self.pending_multikey.push(((coll.db.clone(), coll.name.clone()), newly_multikey));
            }
        }
        Ok(())
    }

    /// Maintain secondary indexes for a local insert, reading `COLLECTIONS` once per distinct
    /// `(db, name)` in this transaction and opening `INDEX_ENTRIES` lazily only when needed.
    pub(crate) fn maintain_indexes_for_insert(
        &mut self,
        engine: &Engine,
        txn: &'txn WriteTxn<'_>,
        coll: &crate::meta::CollectionMeta,
        doc: &bson::Document,
        doc_key: &[u8],
    ) -> Result<()> {
        if let Some((pos, planned)) =
            self.plan_indexes_for_insert(engine, txn, coll, doc, doc_key, None, None)?
        {
            txn.note_mutation();
            self.apply_planned_indexes_for_insert(coll, pos, doc_key, planned)?;
        }
        Ok(())
    }

    /// Append one local, non-observation oplog entry under `Position::Raise` using the open
    /// oplog/arrival tables and deferring version-vector/figure/mark updates to [`Self::finish`].
    pub(crate) fn append_local_oplog(
        &mut self,
        txn: &WriteTxn<'_>,
        entry: &OplogEntry,
    ) -> Result<()> {
        debug_assert!(
            !entry.kind.is_local_observation(),
            "BulkWriteTables::append_local_oplog is only for non-observation local writes"
        );
        debug_assert!(
            entry.kind != OpKind::UniqueViolation,
            "UniqueViolation entries belong in append_row"
        );
        txn.note_mutation();
        let key = codec::oplog_key(&entry.stamp);
        let existed = self
            .oplog
            .insert(key.as_slice(), codec::encode_oplog_entry(entry).as_slice())?
            .is_some();
        let moved = existed
            && !self.unapplied_empty
            && txn.open_table(tables::OPLOG_UNAPPLIED)?.remove(key.as_slice())?.is_some();
        if existed && !moved {
            return Ok(());
        }
        if !self.held_empty {
            txn.open_table(tables::OPLOG_HELD)?.remove(key.as_slice())?;
        }
        if !existed && !self.unapplied_empty {
            txn.open_table(tables::OPLOG_UNAPPLIED)?.remove(key.as_slice())?;
        }
        let next = self.next_arrival_seq;
        self.next_arrival_seq += 1;
        self.arrival.insert(next, key.as_slice())?;
        let old = self.by_stamp.insert(key.as_slice(), next)?.map(|old| old.value());
        if let Some(old) = old {
            self.arrival.remove(old)?;
        }
        match self.max_stamp {
            Some(cur) if cur.origin() == entry.stamp.origin() => {
                if entry.stamp.hlc > cur.hlc {
                    self.max_stamp = Some(entry.stamp);
                }
            }
            None => {
                self.max_stamp = Some(entry.stamp);
            }
            Some(prev) => {
                note_figure(txn, &prev, false)?;
                raise_version(txn, tables::OPLOG_VERSIONS, &prev)?;
                raise_version(txn, tables::OPLOG_WITNESSED, &prev)?;
                self.max_stamp = Some(entry.stamp);
            }
        }
        self.appended_any = true;
        Ok(())
    }

    /// Append a batch of local, non-observation oplog entries in exact HLC order, bulk-splicing
    /// `OPLOG`, `OPLOG_ARRIVAL`, and `OPLOG_ARRIVAL_SEQ` via `CursorMut::insert_before` when the
    /// batch appends strictly past each table's current end and `OPLOG_HELD` / `OPLOG_UNAPPLIED`
    /// are empty (ADR-299). Falls back transparently to [`Self::append_local_oplog`] otherwise.
    pub(crate) fn append_local_oplog_batch(
        &mut self,
        txn: &WriteTxn<'_>,
        entries: &[OplogEntry],
    ) -> Result<()> {
        use std::ops::Bound;

        if entries.is_empty() {
            return Ok(());
        }
        if entries.len() == 1 {
            return self.append_local_oplog(txn, &entries[0]);
        }

        let keys: Vec<[u8; codec::STAMP_LEN]> =
            entries.iter().map(|e| codec::oplog_key(&e.stamp)).collect();
        let strictly_ascending = keys.windows(2).all(|w| w[0] < w[1]);
        let can_fast_splice = self.held_empty
            && self.unapplied_empty
            && strictly_ascending
            && self.oplog.last()?.is_none_or(|(k, _)| k.value() < keys[0].as_slice())
            && self.by_stamp.last()?.is_none_or(|(k, _)| k.value() < keys[0].as_slice())
            && self.arrival.last()?.is_none_or(|(k, _)| k.value() < self.next_arrival_seq);

        if !can_fast_splice {
            for entry in entries {
                self.append_local_oplog(txn, entry)?;
            }
            return Ok(());
        }

        let map_cursor_err = |e: redb::CursorError| -> StorageError {
            match e {
                redb::CursorError::Storage(se) => se.into(),
                redb::CursorError::UnorderedKey => {
                    StorageError::Database("unexpected unordered key in oplog bulk splice".into())
                }
                other => StorageError::Database(other.to_string()),
            }
        };

        // 1. Bulk-splice `OPLOG` with a single reused encoding buffer.
        {
            let mut cursor = self.oplog.upper_bound_mut(Bound::<&[u8]>::Unbounded)?;
            let mut encoded = Vec::with_capacity(256);
            for (entry, key) in entries.iter().zip(&keys) {
                debug_assert!(
                    !entry.kind.is_local_observation(),
                    "BulkWriteTables::append_local_oplog_batch is only for non-observation writes"
                );
                debug_assert!(
                    entry.kind != OpKind::UniqueViolation,
                    "UniqueViolation entries belong in append_row"
                );
                encoded.clear();
                codec::encode_oplog_entry_into(entry, &mut encoded);
                cursor.insert_before(key.as_slice(), encoded.as_slice()).map_err(map_cursor_err)?;
            }
            cursor.close()?;
        }

        let base_seq = self.next_arrival_seq;
        // 2. Bulk-splice `OPLOG_ARRIVAL`.
        {
            let mut cursor = self.arrival.upper_bound_mut(Bound::<u64>::Unbounded)?;
            for (i, key) in keys.iter().enumerate() {
                cursor
                    .insert_before(base_seq + i as u64, key.as_slice())
                    .map_err(map_cursor_err)?;
            }
            cursor.close()?;
        }

        // 3. Bulk-splice `OPLOG_ARRIVAL_SEQ`.
        {
            let mut cursor = self.by_stamp.upper_bound_mut(Bound::<&[u8]>::Unbounded)?;
            for (i, key) in keys.iter().enumerate() {
                cursor
                    .insert_before(key.as_slice(), base_seq + i as u64)
                    .map_err(map_cursor_err)?;
            }
            cursor.close()?;
        }

        self.next_arrival_seq = base_seq + entries.len() as u64;
        for entry in entries {
            match self.max_stamp {
                Some(cur) if cur.origin() == entry.stamp.origin() => {
                    if entry.stamp.hlc > cur.hlc {
                        self.max_stamp = Some(entry.stamp);
                    }
                }
                None => {
                    self.max_stamp = Some(entry.stamp);
                }
                Some(prev) => {
                    note_figure(txn, &prev, false)?;
                    raise_version(txn, tables::OPLOG_VERSIONS, &prev)?;
                    raise_version(txn, tables::OPLOG_WITNESSED, &prev)?;
                    self.max_stamp = Some(entry.stamp);
                }
            }
        }
        self.appended_any = true;
        Ok(())
    }

    /// Flush deferred per-batch metadata updates (`OPLOG_FIGURE`, `OPLOG_VERSIONS`,
    /// `OPLOG_WITNESSED`, `live_count::mark_of`, and `index::mark_multikey`) once at batch end
    /// and release all table handles before the transaction commits.
    pub(crate) fn finish(self, txn: &WriteTxn<'_>) -> Result<()> {
        if let Some(stamp) = self.max_stamp {
            note_figure(txn, &stamp, false)?;
            raise_version(txn, tables::OPLOG_VERSIONS, &stamp)?;
            raise_version(txn, tables::OPLOG_WITNESSED, &stamp)?;
        }
        if self.appended_any {
            #[cfg(not(kimmy_bench_no_live_counts))]
            {
                let mark = crate::live_count::mark_of(&self.arrival, &self.oplog)?;
                txn.live_counts().lock().appended(mark);
            }
        }
        for ((db, name), ids) in self.pending_multikey {
            crate::index::mark_multikey(txn, &db, &name, &ids)?;
        }
        Ok(())
    }
}

/// Append an entry a snapshot restore rebuilt (ADR-180), in the transaction
/// that restores the state it describes — unless this node already holds an
/// entry under its stamp. -> whether it was appended.
///
/// **Checked before writing, never after.** [`append_oplog_at`] writes and
/// then asks whether the key was taken, which is harmless for a re-delivery
/// through the entries path: the bytes are the origin's own. A rebuilt entry
/// is not guaranteed to be. It is built from a definition as it stands on the
/// page, and an entry an origin logged before ADR-180 can differ from any
/// rebuild — it carries the `multikey` that origin observed. Written over,
/// the origin's entry would be replaced by a reconstruction under the
/// origin's stamp, on exactly the members that held it right. So a key
/// already taken is left as it is, whatever it holds.
///
/// Under [`Position::Hold`], as a snapshot document is: what the restore
/// writes is state, arriving outside any window, and the coverage a snapshot
/// grants is recorded once, when it completes — which releases the mark.
pub(crate) fn relog(txn: &WriteTxn<'_>, entry: &OplogEntry) -> Result<bool> {
    let key = codec::oplog_key(&entry.stamp);
    if txn.open_table(tables::OPLOG)?.get(key.as_slice())?.is_some() {
        return Ok(false);
    }
    #[cfg(test)]
    if relog_hooks::fails() {
        return Err(StorageError::Database("a failure injected at a re-log".into()));
    }
    append_oplog_at(txn, entry, Position::Hold)?;
    Ok(true)
}

/// A failure injected at the next re-log on this thread, for the test that
/// the entry commits with the state it describes or not at all (ADR-180).
#[cfg(test)]
pub(crate) mod relog_hooks {
    use std::cell::Cell;

    thread_local! {
        static FAIL: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn fail_next() {
        FAIL.with(|f| f.set(true));
    }

    pub(crate) fn fails() -> bool {
        FAIL.with(|f| f.replace(false))
    }
}

/// Release the held mark (ADR-160) on the entry stored under `stamp`, because
/// that entry has just arrived in position, and raise both vectors to it.
/// -> whether a mark was released.
///
/// Called only for [`Position::InWindow`]: the caller vouches the entry
/// arrived in a window contiguous from this node's position. Reached two
/// ways: from `apply_remote_in_txn` when the entry is superseded at its key --
/// the ordinary case, since a held entry's record is usually at its stamp -- and
/// from [`append_row`]'s existing-key branch when it wins instead, which
/// happens once retention has collected a held delete's tombstone but kept the
/// entry as the oplog's newest. ADR-160 named "an append of that key under
/// `Position::Raise`" as a release, which the existing-key return never
/// performed, and a test asserted supersession must not release; ADR-169
/// overturns that. So a snapshot document or a carried delete stayed held, above the
/// servable vector, however it later reached this node — the mechanism behind
/// ADR-167's held-delete residual and both routes of ADR-168's limitation.
///
/// Only an entry this node actually holds is raised over: a mark can outlive
/// its entry (`rewind` removes oplog rows directly), and raising a vector over
/// an entry the oplog does not hold would claim a window this node cannot
/// serve. Such a mark is removed and nothing is raised. No arrival is added and
/// nothing is published: the entry already has its arrival position and its
/// change-stream event, both from when it was applied under `Hold`.
///
/// **Nothing is released above an event of the same origin that is held parked** (ADR-148, amended): raising the vectors
/// to a stamp above it would claim the origin across an event this member does not act on. Then nothing is removed or
/// raised, and the answer is that no mark was released. A grant's release does not come here and needs no such test: a
/// grant that covers a parked event covers every one below it, in one transaction.
///
/// **And a parked event of this member's own is released only as `window` allows** ([`Arrival`]): then too nothing is
/// removed or raised.
pub(crate) fn release_held_in_position(
    txn: &WriteTxn<'_>,
    stamp: &Stamp,
    window: &Window<'_>,
) -> Result<bool> {
    ReplicatedTables::within(txn, |tables| release_held(tables, stamp, window))
}

/// [`release_held_in_position`] over the tables of a run.
fn release_held(
    tables: &mut ReplicatedTables<'_, '_>,
    stamp: &Stamp,
    window: &Window<'_>,
) -> Result<bool> {
    // Most entries that arrive again are not held: nothing else is asked of them.
    let key = codec::oplog_key(stamp);
    if tables.held()?.get(key.as_slice())?.is_none() {
        return Ok(false);
    }
    let parked = crate::register::parked_around_under_writer(tables.txn(), stamp)?;
    if parked.below {
        return Ok(false);
    }
    // A write of this member's own that is held parked takes effect only through an arrival that
    // brings what followed it, judged here, in the release's transaction.
    if parked.itself && stamp.origin() == window.own && !window.arrival.releases_own_parked(stamp) {
        return Ok(false);
    }
    tables.held()?.remove(key.as_slice())?;
    if !holds_entry(tables, stamp)? {
        return Ok(false);
    }
    // A held entry came as state from a peer, which never serves an observation.
    tables.raise(stamp, false)?;
    Ok(true)
}

/// After a window has been applied: drop every held mark (ADR-160) of a DOCUMENT entry that the servable vector
/// already covers for its origin and that is superseded at its key by the state now held there. Returns how many.
///
/// A sender omits an entry from a window only when it witnessed that entry as superseded, so a member that holds the
/// entry as state and then takes the superseder (or a later entry that raises the vector over it) is left with a mark
/// BELOW the vector for an entry no peer will serve again. `held_marks_covered_by` names such a mark in every pull's
/// `marked` spans (ADR-172) and the peer can only answer that it does not have it; the record of that ask lapses after
/// `MARKS_REASK_AFTER` and the member asks again, until retention collects the entry. The entry is history now: dropping
/// its mark raises nothing and changes no document.
///
/// A covered mark whose entry is NOT superseded is a genuine gap and stays (and is still asked for). DDL marks are not
/// touched: a mark whose entry names no document is left to the path that releases it.
pub(crate) fn drop_superseded_covered_marks(txn: &crate::capture::Txn) -> Result<usize> {
    let mut drop_keys: Vec<Vec<u8>> = Vec::new();
    {
        let held = txn.open_table(tables::OPLOG_HELD)?;
        if held.is_empty()? {
            return Ok(0);
        }
        let versions = txn.open_table(tables::OPLOG_VERSIONS)?;
        let oplog = txn.open_table(tables::OPLOG)?;
        let docs = txn.open_table(tables::DOCS)?;
        // L-DROP: whether the physical an entry is addressed to is alive here, asked once per collection in this sweep
        let mut alive: std::collections::HashMap<CollectionId, bool> = Default::default();
        for row in held.iter()? {
            let (key, _) = row?;
            let Ok(stamp) = codec::decode_oplog_key(key.value()) else {
                continue;
            };
            let covered = match versions.get(stamp.origin().to_bytes().as_slice())? {
                Some(current) => decode_hlc(current.value())? >= stamp.hlc,
                None => false,
            };
            if !covered {
                continue;
            }
            let Some(raw) = oplog.get(key.value())? else {
                continue;
            };
            let entry = codec::decode_oplog_entry(key.value(), raw.value())?;
            let Some(id) = entry.doc_id.as_ref() else {
                continue;
            };
            // Only a document write is superseded at its key: another kind that names a document (a swap's loss record names the
            // document it reports) is left to the path that releases it.
            if !entry.kind.is_document() {
                continue;
            }
            // L-DROP (ADR-272 decision 4, ADR-169 widened): a document entry addressed to a physical that is not alive on this
            // member is history here, whatever its kind of collection and whether or not it is superseded at its key
            let stands = match alive.get(&entry.collection) {
                Some(stands) => *stands,
                None => {
                    let stands = physical_is_alive(txn, entry.collection)?;
                    alive.insert(entry.collection, stands);
                    stands
                }
            };
            if !stands {
                drop_keys.push(key.value().to_vec());
                continue;
            }
            // An entry of a `field` collection carries a merge state: the stamp of the record
            // that stands says nothing about whether the entry's own writes are in it, so its
            // mark is never dropped by the stamp test (Step 3: the entry is asked for until
            // the vectors cover it, and kept when it arrives).
            if entry.meta.is_some() {
                continue;
            }
            let doc_key = crate::docs::doc_key(id)?;
            let superseded = match docs.get((entry.collection.0, doc_key.as_slice()))? {
                Some(current) => codec::decode_doc_record(current.value())?.stamp.wins_over(&stamp),
                None => false,
            };
            if superseded {
                drop_keys.push(key.value().to_vec());
            }
        }
    }
    if drop_keys.is_empty() {
        return Ok(0);
    }
    let mut held = txn.open_table(tables::OPLOG_HELD)?;
    for key in &drop_keys {
        held.remove(key.as_slice())?;
    }
    Ok(drop_keys.len())
}

/// Whether the physical collection `id` is alive on this member: the ONE predicate of L-DROP (ADR-272 decision 4, ADR-169 widened), asked by
/// the receiver of a covered held mark and, in the text of the amendment, by a sender that omits an entry from a window (the
/// product's sender omits nothing more than before, so only the receiver calls it). Today: a live collection stands under `id`
/// ([`collection_stands_under`]); from the swap on, one that is not buried joins the question here and nowhere else.
pub(crate) fn physical_is_alive(txn: &crate::capture::Txn, id: CollectionId) -> Result<bool> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    collection_stands_under(&collections, id)
}

/// Whether a live collection stands under `id`.
///
/// The question [`Engine::collection_by_id`] answers, asked against a table the
/// caller already has open so that a purge chunk can ask it inside the
/// transaction that removes the rows — which is what makes a recreation between
/// two chunks safe rather than merely unlikely. A catalogue walk with a JSON
/// parse per collection, metadata only and never a document, stopping at the
/// first match.
pub(crate) fn collection_stands_under(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    id: CollectionId,
) -> Result<bool> {
    for entry in collections.iter()? {
        let (_, value) = entry?;
        let meta: CollectionMeta = serde_json::from_slice(value.value())?;
        if meta.id == id {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) type DocKeyRange<'a> =
    (std::ops::Bound<(u64, &'a [u8])>, std::ops::Bound<(u64, &'a [u8])>);
pub(crate) type IndexKeyRange =
    (std::ops::Bound<tables::IndexKey<'static>>, std::ops::Bound<tables::IndexKey<'static>>);

/// Key range covering every document in a collection.
/// [`doc_range`], starting strictly after `after` when one is given.
///
/// Exclusive on purpose: a cursor names the last row already delivered, so
/// including it would hand the caller a duplicate at every page boundary.
pub(crate) fn doc_range_after(id: CollectionId, after: Option<&[u8]>) -> DocKeyRange<'_> {
    use std::ops::Bound;
    let start = match after {
        Some(key) => Bound::Excluded((id.0, key)),
        None => Bound::Included((id.0, [].as_slice())),
    };
    let end = match id.0.checked_add(1) {
        Some(next) => Bound::Excluded((next, [].as_slice())),
        None => Bound::Unbounded,
    };
    (start, end)
}

pub(crate) fn doc_range(id: CollectionId) -> DocKeyRange<'static> {
    use std::ops::Bound;
    let start = Bound::Included((id.0, [].as_slice()));
    let end = match id.0.checked_add(1) {
        Some(next) => Bound::Excluded((next, [].as_slice())),
        None => Bound::Unbounded,
    };
    (start, end)
}

/// Key range covering every index entry in a collection.
pub(crate) fn index_range(id: CollectionId) -> IndexKeyRange {
    use std::ops::Bound;
    let start = Bound::Included((id.0, 0u32, [].as_slice(), [].as_slice()));
    let end = match id.0.checked_add(1) {
        Some(next) => Bound::Excluded((next, 0u32, [].as_slice(), [].as_slice())),
        None => Bound::Unbounded,
    };
    (start, end)
}

/// Milliseconds since the Unix epoch.
///
/// The only place the storage layer reads the wall clock. `kimmy-core` takes
/// physical time as a parameter precisely so that this stays isolated and the
/// clock logic remains deterministically testable.
/// Milliseconds since the Unix epoch.
///
/// How far past `now_ms` a minted epoch starts, when that is more than the default clock bound
/// (`storage.max_clock_skew_secs`): `None` when it is within it. The mint stays at the clock resumed from the
/// store's highest stamp, never lowered to the physical clock: an epoch must order above every epoch this node has
/// had, which a start below a stamp or an epoch the store holds would break. A start this far ahead can come only of
/// a clock that ran ahead (every replicated stamp is held to the bound), and is said at the
/// mint, since peers hold the origin until it is due.
pub(crate) fn epoch_start_gap_ms(start: Hlc, now_ms: u64) -> Option<u64> {
    start
        .wall_ms
        .checked_sub(now_ms)
        .filter(|gap| *gap > crate::clock_bound::DEFAULT_MAX_CLOCK_SKEW_MS)
}

/// Public so that tests elsewhere in the workspace can express "far in the
/// future" against the same clock retention uses.
pub fn physical_now_ms() -> u64 {
    let real =
        SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0);
    real.saturating_add_signed(TEST_CLOCK_OFFSET_MS.load(std::sync::atomic::Ordering::Relaxed))
}

/// Milliseconds added to the physical clock this layer reads ([`physical_now_ms`]), for the whole process: what the
/// HLC mints from and what the clock bound is judged against. 0 unless `KIMMY_TEST_CLOCK_OFFSET_SECS` is set (see
/// `docs/testing.md`); log timestamps do not read it.
static TEST_CLOCK_OFFSET_MS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Set the process-wide offset of the physical clock, in seconds (signed). The `KIMMY_TEST_CLOCK_OFFSET_SECS` test switch
/// calls this once at start, before the store is opened, so that the epoch and every stamp are minted on the shifted clock;
/// a lab that needs one member's clock wrong sets it for that member's process. Not a configuration knob.
pub fn set_test_clock_offset_secs(secs: i64) {
    TEST_CLOCK_OFFSET_MS.store(secs.saturating_mul(1000), std::sync::atomic::Ordering::Relaxed);
}

/// The value of `KIMMY_TEST_CLOCK_OFFSET_SECS` as seconds: a signed whole number, `None` if it is not one.
pub fn parse_test_clock_offset_secs(value: &str) -> Option<i64> {
    value.trim().parse::<i64>().ok()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_meter_a_panic_unwinds_through_is_put_back() {
        // A thread that survives a panic inside a metered call must not go
        // on adding its waits to a scope that no longer exists (ADR-175).
        let outcome = std::panic::catch_unwind(|| {
            super::metered_writer_wait(|| panic!("inside the metered call"))
        });
        assert!(outcome.is_err());
        assert_eq!(
            super::WRITER_WAIT_METER.with(|m| m.get()),
            None,
            "the thread is metering nothing once the call is gone"
        );
    }

    /// `absorb_witnessed_in_txn`'s own contract, independent of ADR-157's
    /// gate (`SyncOutcome::coverage_raised`, which compares the batch's own
    /// `witnessed` against `mine`, not anything this function returns).
    /// What this function owns: raising every origin `seen` names, this
    /// node's own included, never lowering one.
    #[test]
    fn absorb_witnessed_in_txn_raises_every_origin_seen_and_never_lowers_one() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&path).unwrap();
        let local = engine.origin();
        let other =
            kimmy_core::Origin::new(kimmy_core::NodeId::generate(), kimmy_core::Epoch::ZERO);

        let mut seen = kimmy_core::VersionVector::new();
        seen.insert(local, Hlc::new(2_000, 0));
        seen.insert(other, Hlc::new(1_000, 0));
        let txn = engine.begin_write(WriterHolder::Replication).unwrap();
        Engine::absorb_witnessed_in_txn(&txn, &seen).unwrap();
        txn.commit().unwrap();
        let witnessed = engine.witnessed_vector().unwrap();
        assert_eq!(witnessed.get(local), Hlc::new(2_000, 0), "this node's own origin too");
        assert_eq!(witnessed.get(other), Hlc::new(1_000, 0));

        // A lower stamp for an origin already raised must not move it back.
        let mut lower = kimmy_core::VersionVector::new();
        lower.insert(other, Hlc::new(500, 0));
        let txn = engine.begin_write(WriterHolder::Replication).unwrap();
        Engine::absorb_witnessed_in_txn(&txn, &lower).unwrap();
        txn.commit().unwrap();
        assert_eq!(
            engine.witnessed_vector().unwrap().get(other),
            Hlc::new(1_000, 0),
            "never lowers an origin already raised"
        );
    }

    /// A file backend that counts the bytes redb asks it for.
    ///
    /// What an open *reads* is not observable from outside otherwise: redb's
    /// cache statistics are behind a feature this crate does not enable, and
    /// timing a walk is a flaky proxy for it. The backend is where every page
    /// miss ends, so its count is the walk.
    #[derive(Debug)]
    struct CountingBackend {
        inner: redb::backends::FileBackend,
        read: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl redb::StorageBackend for CountingBackend {
        fn len(&self) -> std::result::Result<u64, redb::BackendError> {
            self.inner.len()
        }
        fn read(&self, offset: u64, out: &mut [u8]) -> std::result::Result<(), redb::BackendError> {
            self.read.fetch_add(out.len() as u64, std::sync::atomic::Ordering::Relaxed);
            self.inner.read(offset, out)
        }
        fn set_len(&self, len: u64) -> std::result::Result<(), redb::BackendError> {
            self.inner.set_len(len)
        }
        fn sync_data(&self) -> std::result::Result<(), redb::BackendError> {
            self.inner.sync_data()
        }
        fn write(&self, offset: u64, data: &[u8]) -> std::result::Result<(), redb::BackendError> {
            self.inner.write(offset, data)
        }
    }

    /// A close proves itself: clean after an ordinary run, and refused,
    /// naming the call, when the close's own fsync fails.
    #[test]
    fn a_close_reports_whether_the_store_was_closed_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&path).unwrap();
        engine.create_collection("app", "c").unwrap();
        engine.close().unwrap();
        assert!(crate::format::closed_cleanly(&path).unwrap());

        let engine = Engine::open(&path).unwrap();
        engine.create_collection("app", "d").unwrap();
        assert!(engine.arm_test_storage_failure("sync_data"));
        let refused = engine.close().unwrap_err();
        assert!(matches!(refused, NotClosed::StorageFailed(_)), "{refused}");
        assert!(refused.to_string().contains("sync_data"), "{refused}");
        assert!(!crate::format::closed_cleanly(&path).unwrap());
    }

    /// The arrival-index staleness check reads two table headers, not two
    /// tables (ADR-153's investigation).
    ///
    /// It compared the lengths by iterating both tables to the end, which on
    /// every open walked the whole oplog and the whole index through the page
    /// cache before the node served anything. Sixteen thousand kilobyte
    /// documents make an oplog of over 16 MiB; the check is run on a database
    /// opened with a 1 MiB cache, so a walk cannot be hidden in it, and the
    /// bytes the backend was asked for are asserted to be a small fraction of
    /// the table rather than the table.
    #[test]
    fn the_arrival_index_check_reads_headers_not_tables() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("k.redb");
        {
            let engine = super::Engine::open(&path).unwrap();
            let coll = engine.create_collection("shop", "orders").unwrap();
            let filler = "x".repeat(1_000);
            for _ in 0..16 {
                let docs =
                    (0..1_000).map(|i| bson::doc! { "n": i, "body": filler.clone() }).collect();
                engine.insert_many(&coll, docs).unwrap();
            }
        }
        let oplog_bytes = std::fs::metadata(&path).unwrap().len();
        assert!(oplog_bytes > 16 << 20, "the fixture must be larger than the cache by far");

        let read = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let file = std::fs::OpenOptions::new().read(true).write(true).open(&path).unwrap();
        let backend = CountingBackend {
            inner: redb::backends::FileBackend::new(file),
            read: std::sync::Arc::clone(&read),
        };
        let db = Database::builder().set_cache_size(1 << 20).create_with_backend(backend).unwrap();
        // The open itself reads what it reads; only the check is measured.
        read.store(0, std::sync::atomic::Ordering::Relaxed);

        super::Engine::rebuild_arrival_index_if_stale(&db).unwrap();

        let checked = read.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            checked < 256 << 10,
            "the staleness check read {checked} bytes of a {oplog_bytes}-byte database: it \
             walked the tables rather than reading their headers"
        );
    }

    #[test]
    fn dropping_the_last_collection_removes_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let engine = super::Engine::open(&dir.path().join("k.redb")).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        engine.create_collection("shop", "items").unwrap();
        let names = |e: &super::Engine| -> Vec<String> {
            e.list_databases().unwrap().into_iter().map(|d| d.name).collect()
        };
        assert!(names(&engine).contains(&"shop".to_string()));

        engine.drop_collection("shop", "orders").unwrap();
        assert!(names(&engine).contains(&"shop".to_string()), "one collection left");

        engine.drop_collection("shop", "items").unwrap();
        assert!(
            !names(&engine).contains(&"shop".to_string()),
            "the last drop removes the database"
        );
        assert!(!engine.database_exists("shop").unwrap());

        // And it comes back with its next collection, as any database does.
        engine.create_collection("shop", "again").unwrap();
        assert!(names(&engine).contains(&"shop".to_string()));
    }

    #[test]
    fn drop_database_drops_every_collection_and_the_database() {
        let dir = tempfile::tempdir().unwrap();
        let engine = super::Engine::open(&dir.path().join("k.redb")).unwrap();
        engine.create_collection("shop", "orders").unwrap();
        engine.create_collection("shop", "items").unwrap();
        assert!(engine.drop_database("shop").unwrap());
        assert!(engine.list_collections("shop").unwrap().is_empty());
        assert!(!engine.database_exists("shop").unwrap());
        assert!(!engine.drop_database("shop").unwrap(), "already gone");
    }

    /// A database of three collections, over a shared engine, for the tests
    /// of what happens between a drop's burials (ADR-192).
    fn three_collections() -> (std::sync::Arc<super::Engine>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = super::Engine::open(&dir.path().join("k.redb")).unwrap();
        for name in ["a", "b", "c"] {
            engine.create_collection("shop", name).unwrap();
        }
        (std::sync::Arc::new(engine), dir)
    }

    #[test]
    fn closing_writes_refuses_every_write_after_it() {
        let (engine, _dir) = three_collections();
        let meta = engine.get_collection("shop", "a").unwrap();
        assert!(engine.close_writes(std::time::Duration::from_millis(100)));
        let refused = engine.insert(&meta, bson::doc! { "n": 1 });
        assert!(
            matches!(refused, Err(StorageError::Stopping(crate::StopReason::DrainDeadline))),
            "{refused:?}"
        );
        // The kept count: a walk is refused too once the engine is stopping.
        assert_eq!(engine.count_by_id(meta.id).unwrap(), Some(0));
    }

    /// Hold the writer from another thread for `hold`; returns once held.
    fn hold_for(engine: &std::sync::Arc<super::Engine>, hold: std::time::Duration) {
        let (held, is_held) = std::sync::mpsc::channel();
        let holder = std::sync::Arc::clone(engine);
        std::thread::spawn(move || {
            let guard = holder.hold_writer(super::WriterHolder::Bulk);
            held.send(()).unwrap();
            std::thread::sleep(hold);
            drop(guard);
        });
        is_held.recv().unwrap();
    }

    #[test]
    fn closing_writes_waits_for_the_transaction_in_progress() {
        // A write in progress at the end of the drain is let finish, and the
        // clean exit is recorded only after it.
        let (engine, _dir) = three_collections();
        hold_for(&engine, std::time::Duration::from_millis(300));
        let started = std::time::Instant::now();
        assert!(engine.close_writes(std::time::Duration::from_secs(5)));
        assert!(started.elapsed() >= std::time::Duration::from_millis(250), "it did not wait");
    }

    #[test]
    fn closing_writes_says_so_when_a_transaction_outlasts_the_cap() {
        let (engine, _dir) = three_collections();
        hold_for(&engine, std::time::Duration::from_secs(2));
        assert!(!engine.close_writes(std::time::Duration::from_millis(200)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_later_burial_waits_out_a_writer_held_past_the_budget() {
        // A drop that has buried one collection keeps going: the writer held
        // past the budget between burials no longer answers "nothing was
        // written" over a database already half gone.
        let (engine, _dir) = three_collections();
        let budget = std::time::Duration::from_millis(100);
        let dropped = {
            let engine = std::sync::Arc::clone(&engine);
            super::with_write_wait_budget(budget, async move {
                let holder = std::sync::Arc::clone(&engine);
                crate::sync::race_hooks::at(
                    crate::sync::race_hooks::Race::BetweenBurials,
                    move || {
                        let (held, is_held) = std::sync::mpsc::channel();
                        std::thread::spawn(move || {
                            let guard = holder.hold_writer(super::WriterHolder::Bulk);
                            held.send(()).unwrap();
                            std::thread::sleep(budget * 3);
                            drop(guard);
                        });
                        is_held.recv().unwrap();
                    },
                );
                engine.drop_database("shop")
            })
            .await
        };
        assert!(dropped.expect("the later burials wait for the writer"));
        assert!(engine.list_collections("shop").unwrap().is_empty());
        assert!(!engine.database_exists("shop").unwrap());
        assert_eq!(engine.writer_wait_timeouts(), 0);
    }

    #[test]
    fn a_drop_that_stops_between_burials_says_which_collections_went() {
        let (engine, _dir) = three_collections();
        let stopper = std::sync::Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::BetweenBurials, move || {
            stopper.set_stopping();
        });
        let failed = engine.drop_database("shop").unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a stop after a burial is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::DropDatabase { dropped: vec!["a".to_string()], in_doubt: None }
        );
        assert!(
            matches!(*cause, StorageError::Stopping(crate::StopReason::DrainDeadline)),
            "{cause:?}"
        );
        let left: Vec<String> =
            engine.list_collections("shop").unwrap().into_iter().map(|c| c.name).collect();
        assert_eq!(left, vec!["b".to_string(), "c".to_string()]);
    }

    #[test]
    fn a_collection_created_during_a_database_drop_keeps_its_database() {
        // The last burial removes the row; a create landing after it makes
        // the row again, implicitly. The drop's final removal is decided
        // under the writer and only while nothing stands in the database, so
        // it no longer removes the row from under that collection.
        let (engine, _dir) = three_collections();
        let creator = std::sync::Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::BeforeRowRemoval, move || {
            creator.create_collection("shop", "late").unwrap();
        });
        assert!(engine.drop_database("shop").unwrap());
        assert!(engine.database_exists("shop").unwrap(), "the late collection's database stands");
        let left: Vec<String> =
            engine.list_collections("shop").unwrap().into_iter().map(|c| c.name).collect();
        assert_eq!(left, vec!["late".to_string()]);
    }

    #[test]
    fn drop_database_drops_an_orphan_shadow_that_has_no_parent_to_take_it() {
        // A shadow beside its parent goes in the parent's transaction. An
        // orphan (ADR-138: the parent's drop applied before the shadow's
        // create arrived) has no parent to go with, so unless the drop names
        // it directly it survives the database it was in — still listed,
        // resurrected by the next create in the database, and adopted by a
        // vector-enabled collection recreated under its parent's name.
        let (engine, _dir) = engine();
        let orphan =
            engine.create_system_collection("shop", &vector_meta::shadow_name("docs")).unwrap();
        let config = kimmy_core::vector_meta::VectorConfig {
            fields: vec!["body".into()],
            provider: kimmy_core::ProviderConfig::Byo {},
            dim: 3,
            metric: Default::default(),
            document_prefix: None,
            query_prefix: None,
            chunk: Default::default(),
        };
        engine.create_collection("shop", "notes").unwrap();
        engine.configure_vectors("shop", "notes", config).unwrap();
        assert_eq!(engine.list_collections("shop").unwrap().len(), 3, "orphan, notes, its shadow");

        assert!(engine.drop_database("shop").unwrap());

        assert!(engine.list_collections("shop").unwrap().is_empty(), "the orphan survived");
        assert!(!engine.database_exists("shop").unwrap());
        // A database drop replicates as its single database-drop entry: a peer holding the same
        // orphan shadow sweeps and drops it when that entry arrives.
        let entries =
            engine.entries_for_peer(Hlc::ZERO, 100, crate::WalkScope::Background).unwrap().entries;
        assert!(
            entries.iter().any(|e| e.kind == OpKind::DropCollection
                && e.collection == kimmy_core::database_drop_id("shop")),
            "no database DropCollection entry was logged"
        );
        let (peer, _peer_dir) = self::engine();
        peer.create_system_collection("shop", &vector_meta::shadow_name("docs")).unwrap();
        assert_eq!(peer.list_collections("shop").unwrap().len(), 1, "premise: peer holds orphan");
        peer.apply_batch(&entries).unwrap();
        assert!(
            peer.list_collections("shop").unwrap().is_empty(),
            "the peer's orphan shadow was dropped by the replicated database drop"
        );
        let _ = orphan;
        assert!(!engine.drop_database("shop").unwrap(), "already gone");
    }

    #[test]
    fn opens_with_a_bounded_cache() {
        let dir = tempfile::tempdir().unwrap();
        let engine =
            super::Engine::open_with_cache(&dir.path().join("k.redb"), Some(8 << 20)).unwrap();
        let coll = engine.create_collection("app", "docs").unwrap();
        engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
        assert_eq!(engine.count(&coll, crate::WalkScope::Request).unwrap(), 1);
    }

    use super::*;

    /// The sweep of covered held marks leaves the mark of a field entry alone: the stamp of the
    /// record that stands says nothing about whether the entry's own writes are in it.
    #[test]
    fn the_covered_mark_sweep_leaves_a_field_mark() {
        let (a, _da) = engine();
        let (p, _dp) = engine();
        let ca = a
            .create_collection_with_policy("shop", "orders", kimmy_core::MergePolicy::Field, None)
            .unwrap();
        let all = |e: &Engine| {
            e.entries_for_peer(Hlc::ZERO, 10_000, crate::WalkScope::Background).unwrap().entries
        };
        let creation = all(&a);
        p.apply_batch(&creation).unwrap();
        let cut = creation.last().unwrap().stamp;
        let x = a.insert(&ca, bson::doc! { "_id": 1 }).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        a.replace(&ca, &x, bson::doc! { "_id": 1, "a": 1 }, false).unwrap();
        let entries: Vec<_> = all(&a).into_iter().filter(|e| e.stamp > cut).collect();
        p.apply_batch(&entries).unwrap();
        // a mark on a field entry that is in the oplog and covered by the vector, under a record
        // that stands at a higher stamp
        let first = entries[0].stamp;
        let db = p.db();
        let txn = db.begin_write().unwrap();
        txn.open_table(tables::OPLOG_HELD)
            .unwrap()
            .insert(codec::oplog_key(&first).as_slice(), ())
            .unwrap();
        txn.commit().unwrap();
        let txn = db.begin_write().unwrap();
        let txn = crate::capture::Unlogged::new(txn);
        let dropped = drop_superseded_covered_marks(&txn).unwrap();
        txn.commit().unwrap();
        assert_eq!(dropped, 0, "a field entry's mark is not dropped by the stamp test");
        assert_eq!(p.held_len().unwrap(), 1);
    }

    fn engine() -> (Engine, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        (engine, dir)
    }

    /// A counter is only worth reading if nothing can write behind its back.
    ///
    /// `Engine::commits` is a claim about the whole engine, and the way that
    /// claim goes quietly false is somebody reaching for `self.db()` in a new
    /// write path — which compiles, works, and undercounts. So the invariant is
    /// checked against the source rather than trusted: every `begin_write` in
    /// this crate is either `Engine::begin_write` or one of the three places
    /// that legitimately has no engine to count against.
    #[test]
    fn commits_are_counted_at_one_chokepoint() {
        // Where a commit happens before or outside an open `Engine`, and so
        // cannot be counted by one. Each is a whole-file exemption because each
        // file's entire job is one of these.
        const NO_ENGINE_YET: [&str; 5] = [
            "capture/equivalence.rs", // a test build's second store, in memory
            "migrate.rs",             // runs on the raw database during `Engine::open`
            "live_walk.rs",           // the open's rebuild of the counts and digests, in chunks
            "backup.rs",              // restores into a fresh file that no engine has opened
            "engine.rs",              // `Engine::open` itself, plus the chokepoint
        ];

        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut offenders = Vec::new();

        let mut paths = Vec::new();
        let mut dirs = vec![src.clone()];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() { dirs.push(path) } else { paths.push(path) }
            }
        }
        for path in paths {
            let name = path.strip_prefix(&src).unwrap().to_string_lossy().to_string();
            if path.extension().is_none_or(|e| e != "rs")
                || NO_ENGINE_YET.contains(&name.as_str())
                // A module's directory of tests: those write to stores that have no engine.
                || name.contains("/tests/")
            {
                continue;
            }

            let body = std::fs::read_to_string(&path).unwrap();
            for (n, line) in body.lines().enumerate() {
                // Tests reach for a raw database on purpose — to prove what an
                // engine does when the file underneath it was written by
                // something else. Empty parentheses are what makes a call
                // raw: `Engine::begin_write` takes the holder its hold is
                // measured under (ADR-159), so a call with nothing in them
                // is redb's.
                let raw = line.contains(".begin_write()");
                if raw && !line.trim_start().starts_with("let txn = db.begin_write().unwrap()") {
                    offenders.push(format!("{name}:{}: {}", n + 1, line.trim()));
                }
            }
        }

        assert!(
            offenders.is_empty(),
            "these write transactions bypass `Engine::begin_write`, so `Engine::commits` \
             undercounts them and every conclusion drawn from it is wrong:\n  {}",
            offenders.join("\n  ")
        );
    }

    /// The other half of the claim `commits_are_counted_at_one_chokepoint`
    /// makes for commits, made for the writer itself: a hold nothing measured
    /// is a stall nothing can attribute, and the way it appears is a path that
    /// takes `writer_gate` and builds no hold on it.
    ///
    /// Behavioural, because that text match cannot see a lock: the gate counts
    /// its own acquisitions in a test build, and after one of every path that
    /// takes it, each acquisition is exactly one recorded hold. A new path that
    /// takes the gate and measures nothing leaves the counts apart.
    ///
    /// Two kinds of acquisition end with no hold, and both are accounted for by
    /// name and not by a tolerance, so a third is not absorbed:
    /// - `close_writes` takes the writer to prove no transaction holds it,
    ///   writes nothing and measures no hold of its own (a last flush it runs
    ///   goes through the measured one);
    /// - the branches that take the gate and let it go before any hold is built:
    ///   `begin_write_as` once writes are closed, once a stop is asked of a
    ///   continuing request, or when opening the transaction fails, and
    ///   `flush_now` once writes are closed or when an inline commit already
    ///   flushed the barrier generation while the leader waited on the gate.
    ///   The first is driven below, by a write after `close_writes`.
    #[test]
    fn every_acquisition_of_the_writer_gate_is_a_measured_hold() {
        let holds = |engine: &Engine| -> u64 { engine.writer_hold().count.iter().sum() };
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
        let waits = engine.writer_wait().count;
        drop(engine.hold_writer(WriterHolder::Write));
        assert_eq!(engine.writer_wait().count, waits + 1, "hold_writer meters its wait");
        // The coalescing barrier's leader takes the writer without opening a
        // counted transaction: the one path that did, once, and was unmeasured.
        engine.set_durability_fixed_window(std::time::Duration::from_millis(2));
        engine.insert(&coll, bson::doc! { "_id": 2 }).unwrap();
        engine.insert(&coll, bson::doc! { "_id": 3 }).unwrap();
        let flushes = engine.flush_starts.load(std::sync::atomic::Ordering::SeqCst);
        assert!(flushes >= 1, "premise: the barrier's leader took the writer: {flushes}");

        let taken = engine.writer_gate_acquisitions();
        assert!(taken >= 6, "premise: the paths above took the gate: {taken}");
        assert_eq!(taken, holds(&engine), "a path takes the writer gate and measures no hold");

        assert!(engine.close_writes(std::time::Duration::from_secs(5)));
        assert_eq!(engine.writer_gate_acquisitions(), taken + 1, "close_writes took it once");
        assert_eq!(holds(&engine), taken, "and measured no hold, as it says it does not");

        // A write once writes are closed takes the gate, finds them closed and
        // lets it go: one acquisition, no hold, and no commit.
        let refused = engine.insert(&coll, bson::doc! { "_id": 4 });
        assert!(matches!(refused, Err(StorageError::Stopping(_))), "premise: {refused:?}");
        assert_eq!(engine.writer_gate_acquisitions(), taken + 2, "the refused write took it");
        assert_eq!(holds(&engine), taken, "and built no hold");
    }

    /// Every production mention of `writer_gate`, and every raw `begin_write` on
    /// the database, is in a function on a list, and a new one is a decision
    /// about metering.
    ///
    /// The behavioural test above catches an unmeasured acquisition on a path it
    /// runs; this catches the one nothing runs yet. It flags the *name*, not a
    /// lock call, so a helper that returns the gate, or a call split over lines,
    /// is a mention too. Only the field and its constructor are not: the mutex
    /// itself is out of reach of this file (`gate_cell`).
    #[test]
    fn the_writer_gate_is_locked_in_a_known_few_functions() {
        let source = include_str!("engine.rs");
        let production = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        let lines: Vec<&str> = production.lines().collect();
        let enclosing = |n: usize| -> String {
            lines[..=n]
                .iter()
                .rev()
                .find_map(|l| {
                    let head = l.trim_start();
                    let at = head.find("fn ")?;
                    let (prefix, rest) = head.split_at(at);
                    prefix
                        .split_whitespace()
                        .all(|w| w.starts_with("pub") || ["async", "const", "unsafe"].contains(&w))
                        .then(|| rest[3..].split(['(', '<']).next().unwrap_or("").to_string())
                })
                .unwrap_or_default()
        };
        let mentions = |needle: &str| -> Vec<(String, String)> {
            lines
                .iter()
                .enumerate()
                .filter(|(_, l)| !l.trim_start().starts_with("//") && l.contains(needle))
                .map(|(n, l)| (enclosing(n), l.trim().to_string()))
                .collect()
        };

        // function -> what makes its acquisition measured
        const GATE: &[(&str, &str)] = &[
            ("begin_write_as", "record_writer_wait("),
            ("flush_now", "meter_writer_wait("),
            ("halt_for", "meter_writer_wait("),
            ("hold_writer", "record_writer_wait("),
            (
                "close_writes",
                "exempt: see `every_acquisition_of_the_writer_gate_is_a_measured_hold`",
            ),
            ("try_raw_gate_for_test", "exempt: a test's raw look at the gate"),
            ("allocated_pages_for_test", "exempt: a test's count of pages"),
            ("writer_gate_acquisitions", "exempt: the test counter"),
            ("writer_gate_offers", "exempt: the test counter of offers"),
        ];
        let mut gate = mentions("writer_gate");
        // The field and its constructor, which name it and take nothing.
        gate.retain(|(_, code)| {
            code != "writer_gate: WriterGate," && code != "writer_gate: WriterGate::new(),"
        });
        for (name, code) in &gate {
            let Some((_, measure)) = GATE.iter().find(|(allowed, _)| allowed == name) else {
                panic!(
                    "`{name}` names the writer gate ({code}) and is not on the list: build a \
                     `WriterHold` on it and meter the wait, then add it to GATE with which"
                );
            };
            if !measure.starts_with("exempt") {
                let start = production.find(&format!("fn {name}(")).expect("the function");
                let body = &production[start..];
                let body = &body[..body.find("\n    }\n").unwrap_or(body.len())];
                // Code, not a comment that names the call.
                let code: String = body
                    .lines()
                    .filter(|line| !line.trim_start().starts_with("//"))
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(code.contains(measure), "`{name}` takes the gate and never {measure}");
            }
        }
        for (allowed, _) in GATE {
            assert!(
                gate.iter().any(|(name, _)| name == allowed),
                "{allowed} is on the list and no longer names the gate: remove it"
            );
        }

        // A write transaction opened on the redb database directly takes the
        // writer without the gate, whatever the receiver (redb's takes no
        // argument; the engine's takes a holder). Only the open's own repairs,
        // which run on the database as `open` builds the engine and before it
        // is returned, and the two functions that sit behind the gate.
        const RAW: &[&str] = &[
            "open_cleared_forced",
            "load_identity",
            "repair_arrival_index_from_oplog",
            "rebuild_stamp_half_from_positions",
            "rebuild_version_vector_if_stale",
            "verify_version_vector_at_open",
            "seed_collected_if_untracked",
            "decide_violations_ready",
            "begin_write_as",
            "flush_holding_with",
            // a test's count of pages: it takes the gate itself, and aborts
            "allocated_pages_for_test",
        ];
        let raw = mentions(".begin_write()");
        for (name, code) in &raw {
            assert!(
                RAW.contains(&name.as_str()),
                "`{name}` opens a write transaction on the database ({code}) outside the gate: \
                 go through `Engine::begin_write`, or list it in RAW with why it has no engine"
            );
        }
        for allowed in RAW {
            assert!(
                raw.iter().any(|(name, _)| name == allowed),
                "{allowed} is on RAW and no longer opens a raw write transaction: remove it"
            );
        }
        assert!(
            gate.len() >= 6 && raw.len() >= 8,
            "premise: the scan found them: {gate:?} {raw:?}"
        );
    }

    /// The same invariant checked against the source, because the way it
    /// goes quietly false is a new write path minting its stamp where the
    /// value is convenient rather than where the writer is held (ADR-148).
    ///
    /// The shape, not the spacing: every function in this crate that both
    /// mints a stamp and opens a write transaction of its own must mint
    /// *after* it opens one. A function that takes a transaction its caller
    /// owns is exempt — the caller is already holding the writer, which is
    /// the whole point — and so is a function that never opens one, whose
    /// stamp goes nowhere near an entry. Whole files are scanned, including
    /// subdirectories, and each file is read only as far as its test module:
    /// a test may mint a stamp to build a fixture and open a transaction
    /// afterwards to check what it did, which is not this defect.
    #[test]
    fn no_write_path_mints_a_stamp_before_it_takes_the_writer() {
        /// Every `.rs` file under `dir`, at any depth.
        fn sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    sources(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }

        /// Each function in `body`, as (line number, signature, its text).
        ///
        /// A function runs from its `fn` line to the first line that closes
        /// it at the same indentation, which is what `rustfmt` guarantees
        /// and this crate is formatted by.
        fn functions(body: &str) -> Vec<(usize, String, String)> {
            let lines: Vec<&str> = body.lines().collect();
            let mut out = Vec::new();
            for (n, line) in lines.iter().enumerate() {
                let indent = line.len() - line.trim_start().len();
                let head = line.trim_start();
                let is_fn = [
                    "fn ",
                    "pub fn ",
                    "pub(crate) fn ",
                    "pub(super) fn ",
                    "pub unsafe fn ",
                    "unsafe fn ",
                    "async fn ",
                    "pub async fn ",
                    "pub(crate) async fn ",
                    "pub(super) async fn ",
                ]
                .iter()
                .any(|prefix| head.starts_with(prefix));
                if !is_fn {
                    continue;
                }
                let closing = format!("{}}}", " ".repeat(indent));
                let end = lines[n..]
                    .iter()
                    .position(|l| *l == closing)
                    .map_or(lines.len(), |offset| n + offset);
                // The signature may wrap over several lines; it ends at the
                // line holding the opening brace.
                let signature_end = lines[n..=end]
                    .iter()
                    .position(|l| l.trim_end().ends_with('{'))
                    .map_or(0, |offset| n + offset);
                out.push((n + 1, lines[n..=signature_end].join(" "), lines[n..=end].join("\n")));
            }
            out
        }

        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut paths = Vec::new();
        sources(&src, &mut paths);
        assert!(paths.len() > 10, "the scan of this crate's sources broke: {paths:?}");
        let mut offenders = Vec::new();

        for path in paths {
            let name = path.strip_prefix(&src).unwrap().to_string_lossy().to_string();
            if name.ends_with("_tests.rs") {
                continue;
            }
            let whole = std::fs::read_to_string(&path).unwrap();
            // Tests build fixtures; the invariant is about write paths. Cut
            // at the test *module*, not at any `#[cfg(test)]` — an earlier
            // one on a helper would hide every write path below it.
            let body = match whole.find("#[cfg(test)]\nmod tests") {
                Some(at) => &whole[..at],
                None => &whole[..],
            };
            for (line, signature, text) in functions(body) {
                // A *write* transaction the caller owns means the caller
                // holds the writer already, which is where those paths
                // mint. Named by type rather than by the parameter's name:
                // a read transaction called `txn` is not a writer, and
                // must not buy a write path an exemption.
                if signature.contains("txn: &WriteTxn")
                    || signature.contains("txn: &crate::capture::Txn")
                {
                    continue;
                }
                let Some(mint) = text.find("next_stamp()") else { continue };
                let Some(writer) = text.find("begin_write(") else { continue };
                if mint < writer {
                    offenders.push(format!("{name}:{line}: {}", signature.trim()));
                }
            }
        }

        assert!(
            offenders.is_empty(),
            "these paths mint a stamp before opening the transaction that will carry its \
             entry, so an entry can be committed below one a peer has already been served — \
             the hole ADR-148 closes. Mint after `begin_write`, or inside the caller's \
             transaction:\n  {}",
            offenders.join("\n  ")
        );
    }

    #[test]
    fn node_identity_survives_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let first = Engine::open(&path).unwrap().node_id();
        let second = Engine::open(&path).unwrap().node_id();
        assert_eq!(first, second, "identity must live with the data");
    }

    /// The origin-side half of ADR-148's invariant: a stamp is minted only
    /// while this node holds the writer, so stamp order is commit order for
    /// its own origin and its advertised vector never names a stamp the
    /// committed oplog lacks below it.
    ///
    /// Before this, a schema change minted its stamp and *then* waited for
    /// the writer. Under a bulk load that wait is long, and every insert
    /// that committed meanwhile carried a higher stamp — so the change
    /// landed below entries a peer had already been served, behind a
    /// position that peer never asks about again. Here one thread holds
    /// the writer while another creates a collection; the creation must
    /// commit after the inserts and sort after them too.
    #[test]
    fn a_stamp_is_minted_only_under_the_writer() {
        use std::sync::mpsc::channel;

        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let docs = engine.create_collection("app", "docs").unwrap();

        let (held_tx, held_rx) = channel();
        let (go_tx, go_rx) = channel();
        let writer = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn = engine.begin_write(WriterHolder::Bulk).unwrap();
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                let mut last = Hlc::ZERO;
                for i in 0..3 {
                    let (_, entry) =
                        engine.insert_in_txn(&txn, &docs, bson::doc! { "_id": i }).unwrap();
                    last = entry.stamp.hlc;
                }
                txn.commit().unwrap();
                last
            })
        };
        held_rx.recv().unwrap();

        // Asked for while the writer is held: it blocks until the inserts
        // commit, and must mint nothing until then.
        let creating = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || engine.create_collection("app", "late").unwrap())
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        go_tx.send(()).unwrap();
        let last_insert = writer.join().unwrap();
        let late = creating.join().unwrap();

        assert!(
            late.created > last_insert,
            "the creation committed after the inserts and must sort after them; \
             {:?} is below {last_insert:?}, a stamp minted before the writer was held",
            late.created
        );
        // The same fact as the oplog states it: arrival order is stamp
        // order for this node's own entries.
        let arrived: Vec<_> =
            engine.read_arrival_from(0, 100).unwrap().iter().map(|e| e.stamp).collect();
        let mut sorted = arrived.clone();
        sorted.sort();
        assert_eq!(arrived, sorted, "an entry arrived below one already committed");
    }

    /// ADR-148 inside a scope, in the shape of
    /// `a_stamp_is_minted_only_under_the_writer`: every stamp a scope mints
    /// is minted after the writer is taken, so an entry committed while a
    /// scope waited for the writer sorts below everything the scope writes.
    /// Here one thread holds the writer and appends inserts under it while
    /// another opens a scope; the scope's entries must commit after those
    /// inserts and sort after them too.
    #[test]
    fn a_stamp_inside_a_scope_is_minted_under_the_writer() {
        use std::sync::mpsc::channel;

        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let coll = engine.create_collection("app", "docs").unwrap();
        engine.insert(&coll, bson::doc! { "_id": "kept", "v": "before" }).unwrap();

        let (held_tx, held_rx) = channel();
        let (go_tx, go_rx) = channel();
        let holder = {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            std::thread::spawn(move || {
                let txn = engine.begin_write(WriterHolder::Bulk).unwrap();
                held_tx.send(()).unwrap();
                go_rx.recv().unwrap();
                let mut last = Hlc::ZERO;
                for n in 0..3 {
                    let (_, entry) =
                        engine.insert_in_txn(&txn, &coll, bson::doc! { "_id": n }).unwrap();
                    last = entry.stamp.hlc;
                }
                txn.commit().unwrap();
                last
            })
        };
        held_rx.recv().unwrap();

        // Asked for while the writer is held: the scope blocks until the
        // inserts commit, and must mint nothing until then.
        let scoped = {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            std::thread::spawn(move || {
                let mut rx = engine.subscribe();
                engine
                    .write_batch(WriterHolder::Bulk, |scope| {
                        scope.replace(
                            &coll,
                            &kimmy_core::DocId::String("kept".into()),
                            bson::doc! { "v": "after" },
                            false,
                        )?;
                        scope.replace(
                            &coll,
                            &kimmy_core::DocId::String("new".into()),
                            bson::doc! { "v": "after" },
                            true,
                        )?;
                        scope.delete(&coll, &kimmy_core::DocId::String("kept".into()))?;
                        Ok(())
                    })
                    .unwrap();
                let mut stamps = Vec::new();
                while let Ok(entry) = rx.try_recv() {
                    stamps.push(entry.stamp.hlc);
                }
                stamps
            })
        };
        std::thread::sleep(std::time::Duration::from_millis(100));
        go_tx.send(()).unwrap();
        let last_insert = holder.join().unwrap();
        let stamps = scoped.join().unwrap();

        assert_eq!(stamps.len(), 3, "the scope published its three entries");
        for stamp in &stamps {
            assert!(
                *stamp > last_insert,
                "the scope committed after the inserts and must sort after them; {stamp:?} is \
                 below {last_insert:?}, a stamp minted before the writer was held"
            );
        }
        // The same fact as the oplog states it: arrival order is stamp
        // order for this node's own entries.
        let arrived: Vec<_> =
            engine.read_arrival_from(0, 100).unwrap().iter().map(|e| e.stamp).collect();
        let mut sorted = arrived.clone();
        sorted.sort();
        assert_eq!(arrived, sorted, "an entry arrived below one already committed");
    }

    #[test]
    fn stamps_are_strictly_increasing() {
        let (engine, _dir) = engine();
        let mut previous = Stamp::new(Hlc::ZERO, engine.node_id(), engine.epoch());
        for _ in 0..1000 {
            let next = engine.next_stamp();
            assert!(next > previous, "{next:?} did not exceed {previous:?}");
            previous = next;
        }
    }

    #[test]
    fn the_clock_resumes_above_the_oplog_tail_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let last = {
            let engine = Engine::open(&path).unwrap();
            engine.create_collection("app", "orders").unwrap();
            engine.clock.lock().last()
        };

        // A restart must not mint stamps below what is already on disk, or a
        // document rewritten after the restart could lose to its own older
        // version under last-writer-wins.
        let reopened = Engine::open(&path).unwrap();
        assert!(reopened.next_stamp().hlc > last);
    }

    #[test]
    fn creating_a_collection_creates_its_database() {
        let (engine, _dir) = engine();
        engine.create_collection("app", "orders").unwrap();
        assert!(engine.database_exists("app").unwrap());
        assert_eq!(engine.list_databases().unwrap().len(), 1);
    }

    #[test]
    fn duplicate_collections_are_rejected() {
        let (engine, _dir) = engine();
        engine.create_collection("app", "orders").unwrap();
        assert!(matches!(
            engine.create_collection("app", "orders"),
            Err(StorageError::Core(CoreError::CollectionExists { .. }))
        ));
    }

    /// A creation that finds the database or the collection there, or that is
    /// history, makes nothing, so it does not tick the clock; the one that
    /// does create ticks it.
    #[test]
    fn a_creation_that_finds_it_there_or_is_history_mints_nothing() {
        let (engine, _dir) = engine();
        let db = engine.create_database("app").unwrap();
        engine.create_collection("app", "orders").unwrap();
        engine.create_collection("app", "gone").unwrap();
        assert!(engine.drop_collection("app", "gone").unwrap());
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());

        // The database is there: answered with what it holds.
        assert_eq!(engine.create_database("app").unwrap().created, db.created);
        // The collection is there.
        assert!(matches!(
            engine.create_collection("app", "orders"),
            Err(StorageError::Core(CoreError::CollectionExists { .. }))
        ));
        // A creation older than the collection's drop is history.
        assert!(
            engine
                .create_collection_inner("app", "gone", false, None, &|_| true)
                .unwrap()
                .is_none()
        );

        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");

        // The creations that do make something still tick, once each.
        engine.create_database("other").unwrap();
        let after_database = engine.clock_last();
        assert!(after_database > clock);
        engine.create_collection("app", "fresh").unwrap();
        assert!(engine.clock_last() > after_database);
        assert_eq!(engine.oplog_entries().unwrap(), oplog + 1);
    }

    #[test]
    fn distinct_collections_get_distinct_ids() {
        let (engine, _dir) = engine();
        let a = engine.create_collection("app", "a").unwrap().id;
        let b = engine.create_collection("app", "b").unwrap().id;
        assert_ne!(a, b);
    }

    #[test]
    fn recreating_a_collection_reuses_its_id_but_not_its_data() {
        // Ids are derived from the name, so a recreated collection necessarily
        // gets the same id — "same name means same id on every node" and
        // "recreating yields a fresh id" cannot both hold.
        //
        // That makes purging on drop load-bearing rather than merely tidy: a
        // surviving document or index entry would be inherited by the new
        // collection.
        let (engine, _dir) = engine();
        let coll = engine.create_collection("app", "a").unwrap();
        engine.insert(&coll, bson::doc! { "_id": 1, "v": "old" }).unwrap();

        engine.drop_collection("app", "a").unwrap();
        // The drop's purge finished: this test is about what comes after it.
        engine.finish_purges_now().unwrap();
        let recreated = engine.create_collection("app", "a").unwrap();

        assert_eq!(recreated.id, coll.id, "a derived id is stable across drop and recreate");
        assert_eq!(
            engine.count(&recreated, crate::WalkScope::Request).unwrap(),
            0,
            "the dropped data must not be inherited"
        );
        assert!(engine.get(&recreated, &kimmy_core::DocId::Int64(1)).unwrap().is_none());
    }

    /// Documents and index entries filed under a collection id, whether or
    /// not a collection stands over them.
    fn rows_under(engine: &Engine, id: CollectionId) -> (usize, usize) {
        let txn = engine.db().begin_read().unwrap();
        let docs = txn.open_table(tables::DOCS).unwrap();
        let indexes = txn.open_table(tables::INDEX_ENTRIES).unwrap();
        (
            docs.range(doc_range(id)).unwrap().count(),
            indexes.range(index_range(id)).unwrap().count(),
        )
    }

    /// A collection larger than one chunk, with an index and a vector shadow
    /// beside it: what a drop has to clear.
    fn a_collection_of_more_than_one_chunk(engine: &Engine) -> (CollectionMeta, CollectionMeta) {
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("v")],
                false,
                None,
            )
            .unwrap();
        let shadow =
            engine.create_system_collection("shop", &vector_meta::shadow_name("orders")).unwrap();
        let rows = DROP_PURGE_CHUNK * 2 + 7;
        engine
            .insert_many(
                &coll,
                (0..rows).map(|i| bson::doc! { "_id": i as i64, "v": i as i64 }).collect(),
            )
            .unwrap();
        engine
            .insert_many(&shadow, (0..rows).map(|i| bson::doc! { "_id": i as i64 }).collect())
            .unwrap();
        (coll, shadow)
    }

    /// A collection of `chunks` full purge chunks, dropped, its rows left under
    /// an id nothing resolves, and the engine reopened so redb's cache holds none
    /// of it: what a purge meets on a member that has just started. Answers the
    /// engine, the id and the data directory.
    fn a_dropped_collection_on_a_cold_cache(
        chunks: usize,
        cache_bytes: Option<usize>,
    ) -> (Engine, CollectionId, tempfile::TempDir) {
        a_dropped_indexed_collection_on_a_cold_cache(chunks, 0, cache_bytes)
    }

    /// [`a_dropped_collection_on_a_cold_cache`] with `indexes` indexes on the
    /// collection, so that after its documents the purge has index entries to
    /// remove, a chunk of them at a time.
    fn a_dropped_indexed_collection_on_a_cold_cache(
        chunks: usize,
        indexes: usize,
        cache_bytes: Option<usize>,
    ) -> (Engine, CollectionId, tempfile::TempDir) {
        let (engine, dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        for index in 0..indexes {
            engine
                .create_index(
                    "shop",
                    "orders",
                    vec![kimmy_core::IndexField::ascending(format!("f{index}"))],
                    false,
                    None,
                )
                .unwrap();
        }
        let rows = DROP_PURGE_CHUNK * chunks;
        for batch in (0..rows).step_by(500) {
            engine
                .insert_many(
                    &coll,
                    (batch..(batch + 500).min(rows))
                        .map(|i| {
                            let mut doc =
                                bson::doc! { "_id": format!("r{i:07}"), "pad": "x".repeat(120) };
                            for index in 0..indexes {
                                doc.insert(format!("f{index}"), format!("v{index}-{i:07}"));
                            }
                            doc
                        })
                        .collect(),
                )
                .unwrap();
        }
        assert!(engine.drop_collection("shop", "orders").unwrap());
        drop(engine);
        let engine = Engine::open_with_cache(&dir.path().join("kimmy.redb"), cache_bytes).unwrap();
        (engine, coll.id, dir)
    }

    /// The bytes the drop holder read inside its holds, and how many holds it
    /// made, between two snapshots.
    fn drop_holds_since(engine: &Engine, before: &(u64, u64)) -> (u64, u64) {
        let slot = WriterHolder::Drop.slot();
        let bytes = engine.writer_hold_decomposition().read_bytes[slot];
        let holds = engine.writer_hold().count[slot];
        (bytes - before.0, holds - before.1)
    }

    /// **A purge chunk reads its pages before it takes the writer.** On a cold
    /// cache the removal's page reads used to run inside the hold: a chunk of
    /// 1,000 rows held the single writer for as long as those reads took, which
    /// on a rotational disk was up to seconds, and every write on the node
    /// queued behind it. Measured from what the hold meter says the holds read,
    /// not from how long they took, so a slow host cannot move it. Six chunks of
    /// rows behind a cache of half a megabyte: the holds read about 1.3 MB
    /// without the read ahead, and a few pages each with it.
    ///
    /// The setup is cold because of the half-megabyte cache and nothing else: a
    /// debug build of redb reads every page at open, so with the daemon's 8 MiB
    /// the same rows are cached and the holds read nothing with or without the
    /// read ahead.
    #[test]
    fn a_purge_chunk_on_a_cold_cache_reads_its_pages_outside_the_writer() {
        // It counts what is read under the writer.
        crate::capture::equivalence::not_in_this_test();
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(6, Some(512 * 1024));
        let slot = WriterHolder::Drop.slot();
        let before =
            (engine.writer_hold_decomposition().read_bytes[slot], engine.writer_hold().count[slot]);

        let mut removed = 0;
        loop {
            let chunk = engine.purge_chunk(id).unwrap();
            removed += chunk;
            if chunk < DROP_PURGE_CHUNK {
                break;
            }
        }

        assert_eq!(removed, DROP_PURGE_CHUNK * 6);
        assert_eq!(rows_under(&engine, id), (0, 0));
        let (bytes, holds) = drop_holds_since(&engine, &before);
        assert_eq!(holds, 7, "six full chunks and the one that found the range empty");
        assert!(
            bytes < 256 * 1024,
            "the holds read {bytes} bytes of a cold collection: the chunks' pages are read \
             inside the writer"
        );
    }

    /// **On a disk that seeks, the read ahead reads the pages around each page.**
    /// With every page the cache does not hold made to cost a seek, a chunk reads
    /// windows of the file ahead of its hold (ADR-304). A read of the same cold
    /// rows by anyone else reads none, at the same cost a page.
    #[test]
    fn a_purge_chunk_reads_around_a_page_that_took_a_seek_and_other_reads_do_not() {
        let windows = || crate::read_around::WINDOWS.get();
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(1, Some(512 * 1024));
        assert_eq!(windows(), 0);
        engine.set_test_page_read_delay(crate::read_around::SEEK);
        assert_eq!(rows_under(&engine, id).0, DROP_PURGE_CHUNK);
        assert_eq!(windows(), 0, "a scan read around its pages");

        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(1, Some(512 * 1024));
        engine.set_test_page_read_delay(crate::read_around::SEEK);
        let reads = || crate::hold_meter::test_hooks::BACKEND_CALLS.get()[0];
        let before = reads();
        engine.warm_purge_chunk(id).unwrap();
        let pages = reads() - before;
        assert!(pages > 0, "the chunk's pages were not cold");
        assert_eq!(windows(), pages, "a window for each page that took a seek");
    }

    /// **The hold reads no window.** With a cache too small for the chunk, the hold
    /// reads again what the cache dropped, at the cost of a seek a page. It holds
    /// the writer, so it reads those pages and nothing around them (ADR-304).
    #[test]
    fn a_purge_chunk_reads_nothing_around_the_pages_it_reads_in_its_hold() {
        use crate::hold_meter::test_hooks::{BACKEND_CALLS, METERED_CALLS};
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(1, Some(32 * 1024));
        engine.set_test_page_read_delay(crate::read_around::SEEK);
        let before = (BACKEND_CALLS.get()[0], METERED_CALLS.get()[0]);
        assert_eq!(engine.purge_chunk(id).unwrap(), DROP_PURGE_CHUNK);
        let all = BACKEND_CALLS.get()[0] - before.0;
        let held = METERED_CALLS.get()[0] - before.1;
        let windows = crate::read_around::WINDOWS.get();
        assert!(held > 0, "the hold read nothing, so this shows nothing");
        assert!(windows > 0, "the read ahead read no window");
        assert!(
            windows <= all - held,
            "{windows} windows for {all} page reads, {held} in the hold"
        );
    }

    /// **A window that cannot be read fails nothing** (ADR-304): the page the
    /// purger asked for was read. The purge goes on, and the store is not taken
    /// for failed.
    #[test]
    fn a_window_that_cannot_be_read_fails_neither_the_purge_nor_the_store() {
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(1, Some(512 * 1024));
        engine.set_test_page_read_delay(crate::read_around::SEEK);
        crate::read_around::FAIL.set(true);
        assert_eq!(engine.purge_chunk(id).unwrap(), DROP_PURGE_CHUNK);
        assert_eq!(crate::read_around::WINDOWS.get(), 1, "one error ends it for the chunk");
        assert!(engine.storage_failed().is_none());
        assert_eq!(rows_under(&engine, id), (0, 0));
    }

    /// **The index entries are read ahead too.** After a collection's documents
    /// the purge removes its index entries, a chunk of them at a time, and those
    /// pages are cold as well. Two chunks of documents under three indexes behind
    /// a half-megabyte cache: the holds read about 53 KB with the read ahead of
    /// both, about 420 KB when only the documents are read ahead and 900 KB
    /// with none.
    #[test]
    fn a_purge_chunk_reads_its_index_entries_outside_the_writer_too() {
        // It counts what is read under the writer.
        crate::capture::equivalence::not_in_this_test();
        let (engine, id, _dir) =
            a_dropped_indexed_collection_on_a_cold_cache(2, 3, Some(512 * 1024));
        let slot = WriterHolder::Drop.slot();
        let before =
            (engine.writer_hold_decomposition().read_bytes[slot], engine.writer_hold().count[slot]);

        let mut removed = 0;
        loop {
            let chunk = engine.purge_chunk(id).unwrap();
            removed += chunk;
            if chunk < DROP_PURGE_CHUNK {
                break;
            }
        }

        assert_eq!(removed, DROP_PURGE_CHUNK * 2 * 4, "the documents and three indexes' entries");
        assert_eq!(rows_under(&engine, id), (0, 0));
        let (bytes, _) = drop_holds_since(&engine, &before);
        assert!(
            bytes < 200 * 1024,
            "the holds read {bytes} bytes of a cold indexed collection: the index entries' pages \
             are read inside the writer"
        );
    }

    /// **A purge chunk meets the stop in its read ahead and never reaches the
    /// writer.** The stop is the error a row of the read ahead yields, in the
    /// loop of documents and in the loop of index entries alike, and
    /// `purge_chunk` returns it before it asks for the writer: nothing refuses
    /// the writer until the writes close, after the HTTP drain, so a chunk that
    /// went on past the stop took it for its cold reads inside the drain. Five
    /// documents under one index: the read ahead checks the stop 6 times in each
    /// loop (a row each, and the end of the range), and the count is asserted,
    /// because a loop that stopped checking would take its checks out of any
    /// count the test made for itself. Stopped at each of the 12, the chunk
    /// answers `Stopping`, removes nothing and takes no hold.
    #[test]
    fn a_purge_chunk_meets_the_stop_in_its_read_ahead_and_never_reaches_the_writer() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine
            .create_index(
                "shop",
                "orders",
                vec![kimmy_core::IndexField::ascending("f0")],
                false,
                None,
            )
            .unwrap();
        for i in 0..5 {
            engine.insert(&coll, bson::doc! { "_id": i, "f0": format!("v{i}") }).unwrap();
        }
        assert!(engine.drop_collection("shop", "orders").unwrap());
        assert_eq!(rows_under(&engine, coll.id), (5, 5));

        let (warmed, checks) =
            crate::walk::every_row::rows_checked(&engine, || engine.warm_purge_chunk(coll.id));
        warmed.unwrap();
        assert_eq!(checks, 12, "six checks in the loop of documents and six in the index entries'");
        for row in 1..=checks {
            use std::sync::atomic::Ordering;
            engine.lift_stops_for_test();
            engine.stop_walks_after_rows(row);
            // Counts every check, the ones after the stop too: a loop that
            // read on past the stop would answer `Stopping` only at the next
            // loop's first check, which the answer alone does not show.
            engine.set_stopping_after_rows(u64::MAX);
            let holds: u64 = engine.writer_hold().count.iter().sum();
            let answer = engine.purge_chunk(coll.id);
            let made = u64::MAX - engine.stopping_after_rows.swap(0, Ordering::SeqCst);
            assert!(
                matches!(answer, Err(crate::StorageError::Stopping(_))),
                "stopped at check {row} of {checks}: {answer:?}"
            );
            assert_eq!(made, row, "stopped at check {row}: the read ahead read on past the stop");
            assert_eq!(rows_under(&engine, coll.id), (5, 5), "stopped at check {row}: removed");
            let after: u64 = engine.writer_hold().count.iter().sum();
            assert_eq!(after, holds, "stopped at check {row}: the chunk took the writer");
        }
        engine.lift_stops_for_test();
        assert_eq!(engine.purge_chunk(coll.id).unwrap(), 10, "unstopped, the chunk removes both");
        assert_eq!(rows_under(&engine, coll.id), (0, 0));
    }

    /// **A cache that cannot hold a chunk costs nothing and breaks nothing.** The
    /// read ahead keeps some of the chunk's pages, or none; the chunk reads what
    /// the cache dropped inside its hold, as it did before. Everything goes, and
    /// nothing is left under the id.
    #[test]
    fn a_purge_on_a_cache_too_small_for_a_chunk_still_removes_everything() {
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(3, Some(32 * 1024));
        let mut removed = 0;
        loop {
            let chunk = engine.purge_chunk(id).unwrap();
            removed += chunk;
            if chunk < DROP_PURGE_CHUNK {
                break;
            }
        }
        assert_eq!(removed, DROP_PURGE_CHUNK * 3);
        assert_eq!(rows_under(&engine, id), (0, 0));
    }

    /// `KIMMY_TEST_PAGE_READ_MS` makes the pages the cache does not hold cost
    /// what they cost on a cold disk. Only a lower bound is asserted, which no
    /// load can break: a scan of 6,000 cold rows reads hundreds of pages, a
    /// millisecond each.
    #[test]
    fn the_page_read_delay_slows_reads_the_cache_cannot_answer() {
        let (engine, id, _dir) = a_dropped_collection_on_a_cold_cache(6, Some(512 * 1024));
        engine.set_test_page_read_delay(std::time::Duration::from_millis(1));
        let started = std::time::Instant::now();
        assert_eq!(rows_under(&engine, id).0, DROP_PURGE_CHUNK * 6);
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(100),
            "{:?}",
            started.elapsed()
        );
    }

    /// A drop answers at its burial and leaves what the collection held to the
    /// drop purger (ADR-189), which clears all of it however many chunks that
    /// takes: documents, index entries, and the vector shadow, the slower half
    /// of the drop ADR-158 was made for. A purge that stopped short would leave
    /// the residue a collection recreated under the same name inherits, since
    /// the name derives the id.
    #[test]
    fn a_drop_answers_at_its_burial_and_the_purge_leaves_nothing_behind_including_its_shadow() {
        let (engine, _dir) = engine();
        let (coll, shadow) = a_collection_of_more_than_one_chunk(&engine);
        assert!(rows_under(&engine, coll.id).1 > DROP_PURGE_CHUNK, "an index worth clearing");
        let held = rows_under(&engine, coll.id);

        assert!(engine.drop_collection("shop", "orders").unwrap());

        assert!(engine.get_collection("shop", "orders").is_err());
        assert!(engine.get_collection("shop", &shadow.name).is_err(), "the shadow went too");
        assert_eq!(rows_under(&engine, coll.id), held, "the drop removed nothing itself");
        assert_eq!(engine.queued_purges(), vec![coll.id, shadow.id], "both handed to the purger");

        engine.finish_purges_now().unwrap();
        for id in [coll.id, shadow.id] {
            assert_eq!(rows_under(&engine, id), (0, 0), "rows left under {id}");
            assert!(engine.collection_dropped_at(id).unwrap().is_some(), "no tombstone for {id}");
        }
    }

    /// **The ordering the whole change turns on.** The tombstone and the
    /// removal of the definition are the drop's *first* commit, before a
    /// single document goes: from that instant this node answers every
    /// question about the collection the way ADR-155 expects, for the whole
    /// length of the purge. Recorded at the end instead, a drop would spend
    /// its length as a collection this node still holds and a peer holds more
    /// of — a count divergence, then a repair, then the collection back.
    #[test]
    fn a_drop_records_its_tombstone_before_it_removes_the_first_document() {
        let (engine, _dir) = engine();
        let (coll, shadow) = a_collection_of_more_than_one_chunk(&engine);
        let held = rows_under(&engine, coll.id);
        let before = engine.commits();

        let buried = engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");

        assert_eq!(engine.commits() - before, 1, "the first stage is one commit");
        assert_eq!(buried, vec![coll.id, shadow.id], "the shadow is buried with its parent");
        for id in [coll.id, shadow.id] {
            assert!(
                engine.collection_dropped_at(id).unwrap().is_some(),
                "no tombstone for {id} before the first chunk"
            );
        }
        assert!(engine.get_collection("shop", "orders").is_err(), "gone, not thinned out");
        assert!(engine.list_collections("shop").unwrap().is_empty());
        assert_eq!(engine.all_collection_ids().unwrap(), Default::default());
        assert_eq!(rows_under(&engine, coll.id), held, "and not one document removed yet");
    }

    /// The purge is a commit per chunk, and the writer is released between
    /// chunks (ADR-151's shape, ADR-158's drop): a collection of any size
    /// costs as many short transactions as it takes, never one long one, so
    /// the client writes queued behind it wait a chunk rather than a drop.
    #[test]
    fn the_writer_is_released_between_the_chunks_of_a_drop() {
        let (engine, _dir) = engine();
        let (coll, shadow) = a_collection_of_more_than_one_chunk(&engine);
        // The chunk budget is spent per collection id — documents first, then
        // whatever of the chunk the index entries can have — so each of the
        // two ids ends in a part-full chunk of its own.
        let chunks: usize = [coll.id, shadow.id]
            .into_iter()
            .map(|id| {
                let (docs, indexes) = rows_under(&engine, id);
                (docs + indexes).div_ceil(DROP_PURGE_CHUNK)
            })
            .sum();
        assert!(chunks > 4, "a drop worth chunking: {chunks} chunks");
        let before = engine.commits();
        assert!(engine.drop_collection("shop", "orders").unwrap());
        assert_eq!(engine.commits() - before, 1, "the drop itself is the burial's one commit");

        let before = engine.commits();
        let waits = engine.writer_wait().count;
        engine.finish_purges_now().unwrap();

        let commits = (engine.commits() - before) as usize;
        assert_eq!(commits, chunks, "the purge is one commit per chunk of {DROP_PURGE_CHUNK}");
        assert_eq!(
            engine.writer_wait().count - waits,
            commits as u64,
            "each chunk queued for the writer on its own, so each let go of it"
        );
    }

    /// A drop interrupted between chunks is a drop, not a half-collection:
    /// the definition and the tombstone were durable before the first chunk,
    /// so what a restart finds is rows under an id nothing resolves. The start
    /// names them and does **not** remove them: the drop purger does, once the
    /// node serves (ADR-158's second addendum). Finishing them in `open` held
    /// the start for as long as the drop had left.
    #[test]
    fn a_drop_interrupted_between_chunks_is_announced_at_start_and_finished_by_the_purger() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (coll, shadow) = {
            let engine = Engine::open(&path).unwrap();
            let (coll, shadow) = a_collection_of_more_than_one_chunk(&engine);
            engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");
            // One chunk, then the process stops.
            assert_eq!(engine.purge_chunk(coll.id).unwrap(), DROP_PURGE_CHUNK);
            assert!(engine.get_collection("shop", "orders").is_err(), "gone, not half-held");
            assert!(rows_under(&engine, coll.id).0 > 0, "the fixture must leave rows behind");
            (coll, shadow)
        };

        let engine = Engine::open(&path).unwrap();
        let mut owed = engine.owed_purges().unwrap();
        owed.sort();
        let mut expected = vec![coll.id, shadow.id];
        expected.sort();
        assert_eq!(owed, expected, "both ids are found owed after the restart, and nothing else");
        assert!(rows_under(&engine, coll.id).0 > 0, "open removed nothing");

        engine.finish_purges_now().unwrap();
        for id in [coll.id, shadow.id] {
            assert_eq!(rows_under(&engine, id), (0, 0), "rows left under {id}");
            assert!(engine.collection_dropped_at(id).unwrap().is_some(), "the tombstone survived");
        }
        assert!(engine.get_collection("shop", "orders").is_err(), "and the drop still stands");
    }

    /// A name created again while its drop's rows remain is refused at once,
    /// and asks for that id to be purged next (ADR-189). The id is derived
    /// from the name, so the new incarnation would stand over the old one's
    /// rows. Refused rather than drained: draining held the creation for as
    /// long as the dropped collection was large.
    #[test]
    fn a_collection_created_again_while_its_drop_is_purging_is_refused_and_asks_for_it_next() {
        let (engine, _dir) = engine();
        let (coll, _shadow) = a_collection_of_more_than_one_chunk(&engine);
        engine.create_collection("shop", "other").unwrap();
        engine.drop_collection("shop", "other").unwrap();
        engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");
        assert_eq!(engine.purge_chunk(coll.id).unwrap(), DROP_PURGE_CHUNK, "one chunk gone");
        let held = rows_under(&engine, coll.id);
        let commits = engine.commits();

        match engine.create_collection("shop", "orders") {
            Err(StorageError::CollectionPurging { id, .. }) => assert_eq!(id, coll.id),
            other => panic!("expected CollectionPurging, got {other:?}"),
        }
        assert_eq!(engine.commits(), commits, "nothing was written");
        assert_eq!(rows_under(&engine, coll.id), held, "and nothing was drained");
        assert_eq!(engine.queued_purges()[0], coll.id, "the id went to the front");

        engine.finish_purges_now().unwrap();
        let again = engine.create_collection("shop", "orders").unwrap();
        assert_eq!(again.id, coll.id, "a derived id is stable across drop and recreate");
        assert_eq!(rows_under(&engine, again.id), (0, 0), "nothing inherited");
    }

    /// A collection standing under the id is not a pending purge: creating it
    /// again is a conflict, not a wait.
    #[test]
    fn creating_a_collection_that_stands_is_a_conflict_not_a_pending_purge() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
        assert!(!engine.purge_pending(coll.id).unwrap(), "its rows are its own");
        assert!(matches!(
            engine.create_collection("shop", "orders"),
            Err(StorageError::Core(CoreError::CollectionExists { .. }))
        ));
        assert!(engine.queued_purges().is_empty(), "and no purge was asked for");
    }

    /// The chunk's own guard, the backstop behind the refusal: a chunk run
    /// under an id a collection stands over removes nothing, because what is
    /// filed there belongs to that collection.
    #[test]
    fn a_purge_chunk_under_a_standing_collection_removes_nothing() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        engine.insert(&coll, bson::doc! { "_id": 1, "v": 1 }).unwrap();
        assert_eq!(engine.purge_chunk(coll.id).unwrap(), 0);
        assert_eq!(
            engine.count(&coll, crate::WalkScope::Request).unwrap(),
            1,
            "the standing collection's own document"
        );
    }

    /// Rows an older collector left without their tombstone (ADR-158's
    /// residual, before its addendum) are found by no owed check, and would
    /// block the name for good if only a queued id could be moved. A creation
    /// that meets them adds the id, and the purger removes them.
    #[test]
    fn rows_with_no_tombstone_are_queued_by_the_creation_that_meets_them() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        for i in 0..5i64 {
            engine.insert(&coll, bson::doc! { "_id": i }).unwrap();
        }
        let id = engine.forget_collection_leaving_rows("shop", "orders").unwrap();
        assert!(engine.collection_dropped_at(id).unwrap().is_none(), "no tombstone");
        assert!(engine.owed_purges().unwrap().is_empty(), "invisible to the owed check");

        assert!(matches!(
            engine.create_collection("shop", "orders"),
            Err(StorageError::CollectionPurging { .. })
        ));
        assert_eq!(engine.queued_purges(), vec![id], "added, not only moved");
        engine.finish_purges_now().unwrap();
        engine.create_collection("shop", "orders").unwrap();
    }

    #[test]
    fn two_nodes_agree_on_a_collection_id_whatever_the_creation_order() {
        // The reason ids are derived at all. A counter makes this depend on
        // creation order, so a replicated write would land in whichever
        // collection happened to hold that number locally.
        let a_dir = tempfile::tempdir().unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();

        let a_orders = a.create_collection("shop", "orders").unwrap().id;
        a.create_collection("shop", "customers").unwrap();

        // Deliberately the opposite order on the second node.
        b.create_collection("shop", "customers").unwrap();
        let b_orders = b.create_collection("shop", "orders").unwrap().id;

        assert_eq!(a_orders, b_orders);
    }

    #[test]
    fn collection_ids_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");

        let first = Engine::open(&path).unwrap().create_collection("app", "a").unwrap().id;
        let second = Engine::open(&path).unwrap().create_collection("app", "b").unwrap().id;
        assert_ne!(first, second, "the id counter must be persistent");
    }

    #[test]
    fn listing_collections_is_scoped_to_one_database() {
        let (engine, _dir) = engine();
        engine.create_collection("app", "orders").unwrap();
        engine.create_collection("app", "users").unwrap();
        engine.create_collection("other", "orders").unwrap();

        let mut names: Vec<_> =
            engine.list_collections("app").unwrap().into_iter().map(|c| c.name).collect();
        names.sort();
        assert_eq!(names, ["orders", "users"]);
        assert_eq!(engine.list_collections("other").unwrap().len(), 1);
        assert!(engine.list_collections("missing").unwrap().is_empty());
    }

    #[test]
    fn getting_a_missing_collection_is_an_error() {
        let (engine, _dir) = engine();
        assert!(matches!(
            engine.get_collection("app", "nope"),
            Err(StorageError::Core(CoreError::CollectionNotFound { .. }))
        ));
    }

    #[test]
    fn dropping_a_missing_collection_reports_false_rather_than_erroring() {
        let (engine, _dir) = engine();
        assert!(!engine.drop_collection("app", "nope").unwrap());
    }

    #[test]
    fn dropping_a_database_removes_its_collections() {
        let (engine, _dir) = engine();
        engine.create_collection("app", "a").unwrap();
        engine.create_collection("app", "b").unwrap();
        engine.create_collection("keep", "c").unwrap();

        assert!(engine.drop_database("app").unwrap());
        assert!(engine.list_collections("app").unwrap().is_empty());
        assert!(!engine.database_exists("app").unwrap());
        // An unrelated database must be untouched.
        assert_eq!(engine.list_collections("keep").unwrap().len(), 1);
    }

    #[test]
    fn invalid_names_are_rejected() {
        let (engine, _dir) = engine();
        assert!(engine.create_collection("app", "__system").is_err());
        assert!(engine.create_collection("app", "with/slash").is_err());
        assert!(engine.create_collection("", "x").is_err());
    }

    #[test]
    fn collection_operations_are_logged_to_the_oplog() {
        let (engine, _dir) = engine();
        let mut rx = engine.subscribe();
        let meta = engine.create_collection("app", "orders").unwrap();

        let event = rx.try_recv().expect("a create should publish an event");
        assert_eq!(event.kind, OpKind::CreateCollection);
        assert_eq!(event.collection, meta.id);
    }

    #[test]
    fn a_mismatched_format_version_refuses_to_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let _ = Engine::open(&path).unwrap();
        }

        // Simulate a data directory written by an incompatible build.
        {
            let db = Database::create(&path).unwrap();
            let txn = db.begin_write().unwrap();
            {
                let mut meta = txn.open_table(tables::META).unwrap();
                meta.insert(tables::META_FORMAT_VERSION, [99u8].as_slice()).unwrap();
            }
            txn.commit().unwrap();
        }

        assert!(
            matches!(Engine::open(&path), Err(StorageError::UnsupportedFormat { found: 99, .. })),
            "opening must refuse rather than misread the records"
        );
    }

    #[test]
    fn closing_writes_flushes_a_commit_waiting_on_the_barrier_and_nothing_commits_after() {
        // A commit that landed under `coalesced` and waits on the barrier is
        // not durable yet. Closing makes it durable, under the writer, and
        // answers its committer; the leader that wakes after flushes nothing
        // (ADR-192).
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let meta = engine.create_collection("db", "c").unwrap();
        engine.set_durability_fixed_window(std::time::Duration::from_millis(600));

        let writer = {
            let engine = Arc::clone(&engine);
            let meta = meta.clone();
            std::thread::spawn(move || engine.insert(&meta, bson::doc! { "_id": 1 }))
        };
        // The commit has landed and its committer sleeps the window as leader. Waited for as that condition, not
        // as a pause: on a machine under load the insert thread may not have got that far in any fixed time, and
        // the close would then find nothing waiting on the barrier.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !engine
            .coalescer
            .lock()
            .as_ref()
            .is_some_and(|c| c.issued == 1 && c.flushed < c.issued && c.leader_running)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "the commit never landed and led the barrier"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let fsyncs = engine.fsyncs();
        let started = std::time::Instant::now();
        assert!(engine.close_writes(std::time::Duration::from_secs(5)));
        assert!(
            started.elapsed() < std::time::Duration::from_millis(400),
            "the close waited out the window instead of flushing"
        );
        assert_eq!(engine.fsyncs(), fsyncs + 1, "the last flush made the waiting commit durable");

        writer.join().unwrap().expect("its committer is answered: durable");
        assert_eq!(engine.fsyncs(), fsyncs + 1, "the leader committed after the proof");
        assert!(engine.get(&meta, &kimmy_core::DocId::Int64(1)).unwrap().is_some());
    }

    #[test]
    fn coalesced_commits_share_fsyncs_and_are_readable_after_reopen() {
        // ADR-088: N concurrent writers, N commits, fewer than N fsyncs —
        // and every document is on disk when the engine is reopened.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Arc::new(Engine::open(&path).unwrap());
        engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(5));
        assert_eq!(engine.durability(), DurabilityClass::Coalesced);
        let coll = engine.create_collection("app", "c").unwrap();
        let fsyncs_before = engine.fsyncs();
        let commits_before = engine.commits();
        let grouped_before = engine.grouped_commits();

        let mut handles = Vec::new();
        for w in 0..8i64 {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..20i64 {
                    engine.insert(&coll, doc! {"_id": w * 100 + i, "w": w}).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let commits = engine.commits() - commits_before;
        let fsyncs = engine.fsyncs() - fsyncs_before;
        let grouped = engine.grouped_commits() - grouped_before;
        assert_eq!(commits, 160, "one commit per insert, still");
        assert!(
            fsyncs < commits,
            "the barrier must have grouped some: {fsyncs} fsyncs for {commits} commits"
        );
        assert!(
            grouped >= commits - fsyncs && grouped <= commits,
            "every commit that skipped its own fsync is counted as grouped: {grouped} grouped, \
             {fsyncs} fsyncs, {commits} commits"
        );
        assert!(fsyncs >= 1);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        assert_eq!(
            reopened.count(&coll, crate::WalkScope::Request).unwrap(),
            160,
            "durable when the call returned"
        );
    }

    #[test]
    fn a_commit_landing_between_a_flush_and_its_bookkeeping_waits_for_a_flush_of_its_own() {
        // The leader's flush has committed and let go of the writer, and has
        // not yet recorded what it covered. A commit that lands now was not
        // in that flush, and must not be acknowledged until one that started
        // after it lands: it used to be marked covered and returned at once,
        // durable only whenever some later commit happened to sync.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability_fixed_window(std::time::Duration::from_millis(1));
        let coll = engine.create_collection("app", "c").unwrap();

        let fsyncs_at_gap = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let competitor = Arc::new(parking_lot::Mutex::new(None));
        {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            let (fsyncs_at_gap, competitor) = (Arc::clone(&fsyncs_at_gap), Arc::clone(&competitor));
            barrier_hooks::at(barrier_hooks::Point::FlushedBeforeBookkeeping, move || {
                let issued = engine.coalescer.lock().as_ref().unwrap().issued;
                fsyncs_at_gap.store(engine.fsyncs(), std::sync::atomic::Ordering::SeqCst);
                let landing = Arc::clone(&engine);
                *competitor.lock() = Some(std::thread::spawn(move || {
                    landing.insert(&coll, doc! {"_id": 2}).unwrap();
                    landing.fsyncs()
                }));
                // Parked here until the competitor's commit has landed and
                // holds its ticket, so it is waiting behind this leader.
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while engine.coalescer.lock().as_ref().unwrap().issued == issued {
                    assert!(std::time::Instant::now() < deadline, "the competitor never landed");
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });
        }
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        let handle = competitor.lock().take().expect("the hook ran");
        let fsyncs_when_acknowledged = handle.join().unwrap();
        assert!(
            fsyncs_when_acknowledged > fsyncs_at_gap.load(std::sync::atomic::Ordering::SeqCst),
            "the commit that landed in the gap was acknowledged before any flush that followed \
             it: {fsyncs_when_acknowledged} fsyncs"
        );
    }

    #[test]
    fn a_commit_that_let_go_of_the_writer_before_a_flush_took_it_is_covered_by_that_flush() {
        // The other half of taking the ticket under the writer: a commit that
        // landed before a flush took the writer is counted by that flush, even
        // when it reaches the barrier only after the flush is done. Taken after
        // the release, its ticket would miss the flush that synced its pages,
        // and it would wait out, and pay for, a second one.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability_fixed_window(std::time::Duration::from_millis(1));
        let coll = engine.create_collection("app", "c").unwrap();
        let fsyncs_before = engine.fsyncs();

        let other = Arc::new(parking_lot::Mutex::new(None));
        {
            let (engine, coll, other) = (Arc::clone(&engine), coll.clone(), Arc::clone(&other));
            barrier_hooks::at(barrier_hooks::Point::Released, move || {
                // Parked between letting go of the writer and the barrier,
                // while another committer lands, leads and flushes.
                let leading = Arc::clone(&engine);
                *other.lock() = Some(std::thread::spawn(move || {
                    leading.insert(&coll, doc! {"_id": 2}).unwrap();
                }));
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                while engine.fsyncs() == fsyncs_before {
                    assert!(std::time::Instant::now() < deadline, "the other commit never flushed");
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });
        }
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        other.lock().take().expect("the hook ran").join().unwrap();
        assert_eq!(
            engine.fsyncs() - fsyncs_before,
            1,
            "one flush covered both commits, since both had landed before it took the writer"
        );
    }

    #[test]
    fn a_leader_of_a_replaced_barrier_does_not_mark_the_new_barriers_tickets_flushed() {
        // The leader's flush read its coverage from barrier 1. Before it
        // records it, the class is switched: barrier 2 numbers its tickets
        // from 1 again. C leads barrier 2 and sleeps its window; D waits
        // behind it. Recorded on barrier 2, the old count would acknowledge D
        // with no flush since it landed.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability_fixed_window(std::time::Duration::from_millis(1));
        let coll = engine.create_collection("app", "c").unwrap();
        engine.insert(&coll, doc! {"_id": 0}).unwrap();

        let d_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fsyncs_at_switch = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let others = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let wait = |engine: &Engine, what: &str, done: &dyn Fn(&Coalescer) -> bool| {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !done(engine.coalescer.lock().as_ref().unwrap()) {
                assert!(std::time::Instant::now() < deadline, "{what}");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        };
        {
            let (engine, coll, others) = (Arc::clone(&engine), coll.clone(), Arc::clone(&others));
            let (d_done, fsyncs_at_switch) = (Arc::clone(&d_done), Arc::clone(&fsyncs_at_switch));
            barrier_hooks::at(barrier_hooks::Point::FlushedBeforeBookkeeping, move || {
                assert!(
                    engine.coalescer.lock().as_ref().unwrap().issued >= 2,
                    "premise: barrier 1's count reaches D's ticket on barrier 2"
                );
                engine.set_durability_fixed_window(std::time::Duration::from_millis(500));
                let c = {
                    let (engine, coll) = (Arc::clone(&engine), coll.clone());
                    std::thread::spawn(move || {
                        engine.insert(&coll, doc! {"_id": 2}).unwrap();
                    })
                };
                wait(&engine, "C to lead barrier 2", &|c| c.issued == 1 && c.leader_running);
                let d = {
                    let (engine, coll, d_done) = (Arc::clone(&engine), coll.clone(), d_done);
                    std::thread::spawn(move || {
                        engine.insert(&coll, doc! {"_id": 3}).unwrap();
                        d_done.store(true, std::sync::atomic::Ordering::SeqCst);
                    })
                };
                wait(&engine, "D to land on barrier 2", &|c| c.issued == 2);
                fsyncs_at_switch.store(engine.fsyncs(), std::sync::atomic::Ordering::SeqCst);
                others.lock().extend([c, d]);
            });
        }
        let acknowledged_early = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let (engine, d_done, fsyncs_at_switch, early) = (
                Arc::clone(&engine),
                Arc::clone(&d_done),
                Arc::clone(&fsyncs_at_switch),
                Arc::clone(&acknowledged_early),
            );
            barrier_hooks::at(barrier_hooks::Point::AfterBookkeeping, move || {
                // Long enough for a wrongly woken D to return, and well inside
                // C's window, so a rightly waiting D cannot.
                let deadline = std::time::Instant::now() + std::time::Duration::from_millis(200);
                while std::time::Instant::now() < deadline {
                    if d_done.load(std::sync::atomic::Ordering::SeqCst)
                        && engine.fsyncs()
                            == fsyncs_at_switch.load(std::sync::atomic::Ordering::SeqCst)
                    {
                        early.store(true, std::sync::atomic::Ordering::SeqCst);
                        return;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
            });
        }
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        for handle in std::mem::take(&mut *others.lock()) {
            handle.join().unwrap();
        }
        assert!(
            !acknowledged_early.load(std::sync::atomic::Ordering::SeqCst),
            "D was acknowledged by the old barrier's bookkeeping, with no flush since it landed"
        );
        assert_eq!(engine.durability_violations.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[test]
    fn a_leader_that_panics_hands_the_barrier_on_and_a_later_commit_completes() {
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability_fixed_window(std::time::Duration::from_millis(200));
        let coll = engine.create_collection("app", "c").unwrap();

        let leader = {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                barrier_hooks::at(barrier_hooks::Point::FlushedBeforeBookkeeping, || {
                    panic!("a leader that dies before its bookkeeping")
                });
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    engine.insert(&coll, doc! {"_id": 1})
                }))
                .is_err()
            })
        };
        // Lands in the leader's window, then waits behind it.
        std::thread::sleep(std::time::Duration::from_millis(50));
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                tx.send(engine.insert(&coll, doc! {"_id": 2}).map(|_| ())).unwrap();
            });
        }
        assert!(leader.join().unwrap(), "premise: the leader panicked");
        rx.recv_timeout(std::time::Duration::from_secs(10))
            .expect("a commit behind a leader that panicked was left waiting")
            .expect("and it completes");
        // And the barrier is usable afterwards.
        engine.insert(&coll, doc! {"_id": 3}).unwrap();
    }

    #[test]
    fn switching_the_class_under_load_never_acknowledges_a_coalesced_commit_without_a_flush() {
        // Sixteen writers, and the class flipped between the two every
        // fraction of a millisecond. Every coalesced commit that returns must
        // have been followed by a flush that started after it landed.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(1));
        let coll = engine.create_collection("app", "c").unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // The flipper's count, readable while it runs: the wait below needs
        // it, since a flipper starved by a busy machine gets few turns.
        let switched = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let flipper = {
            let (engine, stop, switched) =
                (Arc::clone(&engine), Arc::clone(&stop), Arc::clone(&switched));
            std::thread::spawn(move || {
                let mut n = 0u64;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    let class = if n % 3 == 2 {
                        DurabilityClass::Durable
                    } else {
                        DurabilityClass::Coalesced
                    };
                    engine.set_durability(
                        class,
                        std::time::Duration::from_micros(300 + (n % 5) * 200),
                    );
                    n += 1;
                    switched.store(n, std::sync::atomic::Ordering::SeqCst);
                    std::thread::sleep(std::time::Duration::from_micros(300 + (n % 7) * 120));
                }
                n
            })
        };
        let writers: Vec<_> = (0..16i64)
            .map(|w| {
                let (engine, coll, stop) = (Arc::clone(&engine), coll.clone(), Arc::clone(&stop));
                std::thread::spawn(move || {
                    let mut i = 0i64;
                    while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                        engine.insert(&coll, doc! {"_id": w * 1_000_000 + i}).unwrap();
                        i += 1;
                    }
                    i
                })
            })
            .collect();
        // Longer on request, for a soak: `KIMMY_TEST_SWITCH_MS`.
        let run_ms = std::env::var("KIMMY_TEST_SWITCH_MS")
            .ok()
            .and_then(|ms| ms.parse().ok())
            .unwrap_or(1500);
        // At least that long, and until both things the premise below asks
        // for have happened: enough coalesced commits judged to mean
        // something, and enough class switches among them. On a machine busy
        // with the rest of the suite, fsyncs are slow and the flipper is
        // starved, so a fixed time can judge almost none of either.
        let started = std::time::Instant::now();
        let enough = || {
            engine.grouped_commits() >= 200
                && switched.load(std::sync::atomic::Ordering::SeqCst) > 100
        };
        while started.elapsed() < std::time::Duration::from_millis(run_ms)
            || (!enough() && started.elapsed() < std::time::Duration::from_secs(60))
        {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let written: i64 = writers.into_iter().map(|h| h.join().unwrap()).sum();
        let flips = flipper.join().unwrap();
        let grouped = engine.grouped_commits();
        let violations = engine.durability_violations.load(std::sync::atomic::Ordering::SeqCst);
        println!(
            "{written} writes, {grouped} coalesced, {flips} class switches, {violations} violations"
        );
        let counts = format!(
            "{written} writes, {grouped} coalesced, {flips} class switches, {violations} \
             violations, after {:?}",
            started.elapsed()
        );
        assert!(grouped >= 200, "premise (too few coalesced commits judged, need 200): {counts}");
        assert!(flips > 100, "premise (too few class switches, need more than 100): {counts}");
        assert_eq!(
            violations, 0,
            "VIOLATION (coalesced commits acknowledged with no flush after them): {counts}"
        );
    }

    /// Make the file as large as a few megabytes of rows need, so that the two one-row commits a test makes next do not grow it. redb
    /// syncs the file when it grows it, in the commit that needed the room, durable or not (`sync_file` after `set_len`, the same in
    /// redb 4.5 and 4.6); `MIN_DESIRED_USABLE_BYTES` in redb's page_manager.rs went from 1 MiB to 64 KiB in 4.6 (a 72 KiB file), so the
    /// first commits of a test grew it where they did not, and a sync a test armed to fail, or a hold it measured for one, met that growth and not the flush it was
    /// written about.
    fn grow_the_file_beyond_what_two_commits_need(engine: &Engine, coll: &CollectionMeta) {
        use bson::doc;
        let docs: Vec<_> =
            (0..1_000i64).map(|i| doc! {"_id": 1_000 + i, "pad": "x".repeat(4_000)}).collect();
        engine.insert_many(coll, docs).unwrap();
    }

    #[test]
    fn a_failed_sync_while_the_file_grows_fails_the_commit_and_latches_the_storage_failure() {
        // The twin of the test below, on a file that still has to grow: the sync that fails is the growth's own, inside the commit that
        // needed the room, so the commit returns its error before it waits for any shared flush and no committer is left behind it. What
        // is held is the product's own latch (`storage_failed`, which says what failed, as `a_commit_whose_fsync_fails_is_outcome_unknown`
        // does), not redb's wording of the refusal that follows.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability_fixed_window(std::time::Duration::from_millis(300));
        let coll = engine.create_collection("app", "c").unwrap();
        assert!(engine.arm_test_storage_failure("sync_data"));
        let docs: Vec<_> =
            (0..1_000i64).map(|i| doc! {"_id": i, "pad": "x".repeat(4_000)}).collect();
        let (tx, rx) = std::sync::mpsc::channel();
        {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                tx.send(engine.insert_many(&coll, docs).map(|_| ()).map_err(|e| e.to_string()))
                    .unwrap();
            });
        }
        let result = rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("a commit whose sync failed was left waiting");
        result.expect_err("a commit whose sync failed is not acknowledged");
        assert_eq!(
            engine.storage_failed().expect("the failure is latched").call,
            "sync_data",
            "and the product says what failed"
        );
    }

    #[test]
    fn a_failed_flush_fails_the_commits_it_covered_and_leaves_none_waiting() {
        // A leader's flush fails with a waiter behind it. The waiter gets the
        // flush's own error, promptly: it used to wait for ever, since the
        // count it waited on never moved. And it does not try a flush of its
        // own, since its pages were in the one that failed.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        grow_the_file_beyond_what_two_commits_need(&engine, &coll);
        engine.set_durability_fixed_window(std::time::Duration::from_millis(300));
        assert!(engine.arm_test_storage_failure("sync_data"));

        let (tx, rx) = std::sync::mpsc::channel();
        for (id, delay) in [(1, 0), (2, 50)] {
            let (engine, coll, tx) = (Arc::clone(&engine), coll.clone(), tx.clone());
            std::thread::spawn(move || {
                std::thread::sleep(std::time::Duration::from_millis(delay));
                let result = engine.insert(&coll, doc! {"_id": id});
                tx.send((id, result.map(|_| ()).map_err(|e| e.to_string()))).unwrap();
            });
        }
        let mut errors = std::collections::HashMap::new();
        for _ in 0..2 {
            let (id, result) = rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("a committer behind a failed flush was left waiting");
            errors.insert(id, result.expect_err("covered by a failed flush"));
        }
        let (leader, waiter) = (&errors[&1], &errors[&2]);
        assert!(
            waiter.contains("the shared flush covering this commit failed"),
            "the waiter is told the flush failed: {waiter}"
        );
        let (_, cause) =
            waiter.split_once("the shared flush covering this commit failed: ").unwrap();
        assert!(
            leader.contains(cause) && cause.contains("os error 5"),
            "and it is the leader's failure, not one of its own: {leader} / {waiter}"
        );
    }

    #[test]
    fn adaptive_coalescer_does_not_sleep_for_a_lone_writer() {
        // ADR-291 (and addendum): with no other writer active or queued
        // (`active_writers == 1`), a lone writer commits inline with
        // `Durability::Immediate` — 0 ms idle wait, 1 fsync per commit, and
        // 0 synthetic `META` barrier holds.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(500));

        let grouped_before = engine.grouped_commits();
        let fsyncs_before = engine.fsyncs();
        let durability_slot = WriterHolder::Durability.slot();
        let durability_holds_before = engine.writer_hold().count[durability_slot];
        let started = std::time::Instant::now();
        for i in 0..5i64 {
            engine.insert(&coll, doc! {"_id": i}).unwrap();
        }
        let elapsed = started.elapsed();

        assert!(
            elapsed < std::time::Duration::from_millis(250),
            "lone writer slept the 500 ms window instead of committing inline: took {elapsed:?}"
        );
        assert_eq!(engine.grouped_commits() - grouped_before, 0);
        assert_eq!(engine.fsyncs() - fsyncs_before, 5);
        assert_eq!(
            engine.writer_hold().count[durability_slot] - durability_holds_before,
            0,
            "lone writer should commit inline without opening a barrier META transaction"
        );
        assert_eq!(
            engine.active_writers.load(std::sync::atomic::Ordering::Acquire),
            0,
            "active_writers counter leaked"
        );
    }

    #[test]
    fn adaptive_coalescer_groups_concurrent_writers_and_drains_promptly() {
        // ADR-291: concurrent writers share fsyncs and flush immediately as
        // each wave drains rather than sleeping out a 500 ms window per wave.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Arc::new(Engine::open(&path).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(500));

        let fsyncs_before = engine.fsyncs();
        let commits_before = engine.commits();
        let grouped_before = engine.grouped_commits();

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let started = std::time::Instant::now();
        let mut handles = Vec::new();
        for w in 0..8i64 {
            let (engine, coll, barrier) = (Arc::clone(&engine), coll.clone(), Arc::clone(&barrier));
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for i in 0..5i64 {
                    engine.insert(&coll, doc! {"_id": w * 100 + i, "w": w}).unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = started.elapsed();

        let commits = engine.commits() - commits_before;
        let fsyncs = engine.fsyncs() - fsyncs_before;
        let grouped = engine.grouped_commits() - grouped_before;
        assert_eq!(commits, 40);
        assert!(
            fsyncs < commits,
            "expected concurrent writers to share fsyncs: {fsyncs} fsyncs for {commits} commits"
        );
        assert!(
            grouped >= commits - fsyncs && grouped <= commits,
            "every commit that skipped its own fsync is counted as grouped: {grouped} grouped, \
             {fsyncs} fsyncs, {commits} commits"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(1_000),
            "expected prompt drain well below 5 * 500 ms: took {elapsed:?} ({fsyncs} fsyncs)"
        );
        assert_eq!(
            engine.active_writers.load(std::sync::atomic::Ordering::Acquire),
            0,
            "active_writers counter leaked"
        );

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        assert_eq!(reopened.count(&coll, crate::WalkScope::Request).unwrap(), 40);
    }

    #[test]
    fn set_durability_wakes_waiting_leader_promptly() {
        // Switching durability while a leader is parked in `wait_for_flush`
        // wakes it immediately rather than waiting out the old barrier's window.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability_fixed_window(std::time::Duration::from_secs(5));

        let writer = {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || engine.insert(&coll, doc! {"_id": 1}).unwrap())
        };

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !engine.coalescer.lock().as_ref().is_some_and(|c| c.issued == 1 && c.leader_running) {
            assert!(
                std::time::Instant::now() < deadline,
                "premise: leader never parked on the barrier"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }

        let fsyncs_before = engine.fsyncs();
        let switched_at = std::time::Instant::now();
        engine.set_durability(DurabilityClass::Durable, std::time::Duration::from_millis(5));
        writer.join().unwrap();
        let wake_elapsed = switched_at.elapsed();
        assert!(
            wake_elapsed < std::time::Duration::from_millis(500),
            "set_durability did not wake the parked leader promptly: took {wake_elapsed:?}"
        );
        assert_eq!(
            engine.fsyncs() - fsyncs_before,
            1,
            "switching durability while a leader is parked runs one flush, not two"
        );
        assert!(engine.get(&coll, &kimmy_core::DocId::Int64(1)).unwrap().is_some());
    }

    #[test]
    fn adaptive_coalescer_handles_duration_max_without_panicking_or_deadlocking() {
        // `Instant::now().checked_add(Duration::MAX)` overflows to `None` and
        // must neither panic nor self-deadlock `Leading::drop` under `guard`.
        use bson::doc;
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, Duration::MAX);

        // 1. Lone writer commits inline with zero idle wait.
        let started = Instant::now();
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "lone writer with Duration::MAX window must commit immediately: {:?}",
            started.elapsed()
        );
        assert!(engine.get(&coll, &kimmy_core::DocId::Int64(1)).unwrap().is_some());

        // 2. Contended writer enters `wait_for_flush` with `deadline = None`
        // (`Instant::now().checked_add(Duration::MAX)`) and wakes promptly when
        // the queued second writer aborts (`active_writers` `1 -> 0`).
        let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
        let w2 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                std::thread::sleep(Duration::from_millis(20));
                txn2.abort().unwrap();
            })
        };
        let poll_deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < poll_deadline, "second writer never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        let started = Instant::now();
        txn1.commit().unwrap();
        w2.join().unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(350),
            "contended writer with Duration::MAX window stalled in wait_for_flush: {:?}",
            started.elapsed()
        );
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);
    }

    #[test]
    fn active_writers_recovers_after_abort_drop_and_writer_busy_timeout() {
        // An aborted txn, a dropped txn, and a WriterBusy timeout must all
        // release `ActiveWriterGuard` cleanly so later lone writers flush
        // immediately with zero idle wait.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, std::time::Duration::from_millis(500));

        // 1. Aborted WriteTxn.
        engine.begin_write(WriterHolder::Write).unwrap().abort().unwrap();
        assert_eq!(engine.active_writers.load(std::sync::atomic::Ordering::Acquire), 0);

        // 2. Dropped WriteTxn without commit/abort.
        drop(engine.begin_write(WriterHolder::Write).unwrap());
        assert_eq!(engine.active_writers.load(std::sync::atomic::Ordering::Acquire), 0);

        // 3. WriterBusy timeout while another holder keeps writer_gate.
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
        let timed_out = rt
            .block_on(with_write_wait_budget(std::time::Duration::from_millis(20), async {
                engine.begin_write(WriterHolder::Write)
            }))
            .map(|_| ());
        assert!(
            matches!(timed_out, Err(StorageError::WriterBusy { .. })),
            "expected WriterBusy, got: {timed_out:?}"
        );
        drop(hold);
        assert_eq!(engine.active_writers.load(std::sync::atomic::Ordering::Acquire), 0);

        // Verify a subsequent lone insert still flushes with zero idle wait.
        let started = std::time::Instant::now();
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        assert!(
            started.elapsed() < std::time::Duration::from_millis(250),
            "leaked active_writers caused idle window wait: {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn active_writers_tracks_blocked_writer_and_adaptive_wait_obeys_drain_and_deadline_cap() {
        use bson::doc;
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();

        // Part 1: `active_writers` increments BEFORE locking `writer_gate`, so
        // a writer blocked on the gate is visible immediately.
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let blocked = {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || engine.insert(&coll, doc! {"_id": 1}).unwrap())
        };
        let poll_deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 1 {
            assert!(
                Instant::now() < poll_deadline,
                "blocked writer never incremented active_writers"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(hold);
        blocked.join().unwrap();
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);

        // Part 2: With `window = 500 ms`, a second `WriteTxn` queued on
        // `writer_gate` while `txn1` commits forces `txn1` onto the barrier
        // leader path (`active_writers == 2` at commit). While the second
        // writer holds `writer_gate` for `120 ms` and aborts, the leader waits
        // in `wait_until` (so its `flush_now` sees `writer_gate` already free:
        // `waited < 50 ms`) and wakes immediately on `1 -> 0` (total elapsed
        // well below 500 ms).
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));
        let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
        let holder = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                std::thread::sleep(Duration::from_millis(120));
                txn2.abort().unwrap();
            })
        };
        let poll_deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < poll_deadline, "second writer never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        let started = Instant::now();
        let (_, waited) = metered_writer_wait(|| {
            txn1.commit().unwrap();
        });
        let elapsed = started.elapsed();
        holder.join().unwrap();
        assert!(
            waited < Duration::from_millis(50),
            "leader rushed into flush_now while active_writers == 1 instead of waiting on condvar: waited {waited:?}"
        );
        assert!(
            elapsed < Duration::from_millis(350),
            "leader did not wake promptly when active_writers dropped to 0: elapsed {elapsed:?}"
        );

        // Part 3: With `window = 50 ms` and the queued second `WriteTxn` held
        // for `250 ms` before aborting, the deadline cap fires at ~50 ms even
        // though `active_writers == 1` stays held, so the leader enters
        // `flush_now` and waits ~200 ms on `writer_gate`.
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(50));
        let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
        let holder = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                std::thread::sleep(Duration::from_millis(250));
                txn2.abort().unwrap();
            })
        };
        let poll_deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < poll_deadline, "second writer never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        let (_, waited_cap) = metered_writer_wait(|| {
            txn1.commit().unwrap();
        });
        holder.join().unwrap();
        assert!(
            waited_cap >= Duration::from_millis(100),
            "deadline cap did not fire while active_writers == 1 remained held: waited {waited_cap:?}"
        );
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);
    }

    #[test]
    fn adaptive_coalescer_solo_writes_commit_inline_without_barrier_flush() {
        use bson::doc;
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&path).unwrap();
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));

        let durability = WriterHolder::Durability.slot();
        let holds_before = engine.writer_hold().count[durability];
        let fsyncs_before = engine.fsyncs();
        let grouped_before = engine.grouped_commits();
        let flush_starts_before = engine.flush_starts.load(Ordering::SeqCst);

        let started = Instant::now();
        for i in 0..10i64 {
            engine.insert(&coll, doc! {"_id": i}).unwrap();
        }
        let elapsed = started.elapsed();

        assert!(elapsed < Duration::from_millis(350), "solo writes slept: {elapsed:?}");
        assert_eq!(engine.fsyncs() - fsyncs_before, 10, "one inline fsync per solo commit");
        assert_eq!(engine.grouped_commits() - grouped_before, 0, "solo commits did not wait");
        assert_eq!(
            engine.writer_hold().count[durability] - holds_before,
            0,
            "zero synthetic META barrier holds for solo writes"
        );
        assert_eq!(
            engine.flush_starts.load(Ordering::SeqCst) - flush_starts_before,
            0,
            "solo inline commits do not start barrier flushes"
        );
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        assert_eq!(reopened.count(&coll, crate::WalkScope::Request).unwrap(), 10);
    }

    #[test]
    fn adaptive_coalescer_wave_tail_flushes_inline_and_wakes_waiters() {
        use bson::doc;
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Arc::new(Engine::open(&path).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));

        // Hold `writer_gate` while 4 writers queue so the wave enters in lockstep:
        // W1..W3 observe `active_writers > 1` (non-durable) and W4 observes
        // `active_writers == 1`, flushing W1..W4 inline with zero META transactions.
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let mut handles = Vec::new();
        for i in 0..4i64 {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            handles.push(std::thread::spawn(move || {
                engine.insert(&coll, doc! {"_id": i}).unwrap();
            }));
        }
        // Queued, and not only counted: a writer is counted before it queues, and one between the two would miss the wave.
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.combiner().queued_ops() < 4 {
            assert!(Instant::now() < deadline, "all 4 writers never queued");
            std::thread::sleep(Duration::from_millis(1));
        }

        let durability = WriterHolder::Durability.slot();
        let holds_before = engine.writer_hold().count[durability];
        let fsyncs_before = engine.fsyncs();
        let commits_before = engine.commits();
        let grouped_before = engine.grouped_commits();

        let started = Instant::now();
        drop(hold);
        for h in handles {
            h.join().unwrap();
        }
        let elapsed = started.elapsed();

        assert!(
            elapsed < Duration::from_millis(350),
            "wave slept instead of draining: {elapsed:?}"
        );
        assert_eq!(engine.commits() - commits_before, 4);
        assert_eq!(engine.fsyncs() - fsyncs_before, 1, "wave tail synced all 4 commits in 1 fsync");
        assert_eq!(
            engine.grouped_commits() - grouped_before,
            3,
            "W1..W3 skipped their own fsync and rode W4's inline flush"
        );
        assert_eq!(
            engine.writer_hold().count[durability] - holds_before,
            0,
            "wave drained via inline commit with zero synthetic META holds"
        );
        assert_eq!(engine.durability_violations.load(Ordering::SeqCst), 0);
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);

        // Verify a follow-up solo write after the wave also stays inline with zero META holds.
        engine.insert(&coll, doc! {"_id": 99}).unwrap();
        assert_eq!(engine.fsyncs() - fsyncs_before, 2);
        assert_eq!(engine.grouped_commits() - grouped_before, 3);
        assert_eq!(engine.writer_hold().count[durability] - holds_before, 0);

        drop(engine);
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        assert_eq!(reopened.count(&coll, crate::WalkScope::Request).unwrap(), 5);
    }

    #[test]
    fn adaptive_coalescer_leader_flush_now_skips_when_inline_writer_wins_gate() {
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(40));

        let durability = WriterHolder::Durability.slot();
        let holds_before = engine.writer_hold().count[durability];
        let fsyncs_before = engine.fsyncs();

        // W1 holds `writer_gate` while W2 queues (`active_writers == 2`).
        let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
        let w2 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                // Hold the gate well past W1's 40 ms cap so W1 enters `flush_now`
                // and blocks on `writer_gate`, then commit W2 inline carrying W1.
                std::thread::sleep(Duration::from_millis(150));
                txn2.commit().unwrap();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < deadline, "W2 never queued on writer_gate");
            std::thread::sleep(Duration::from_millis(1));
        }

        // W1 commits non-durably, becomes leader, hits its 40 ms deadline cap,
        // blocks in `flush_now` waiting for `writer_gate`, and once W2 commits
        // inline and releases `writer_gate`, W1 sees `c.issued <= c.flushed`
        // and skips opening a redundant META transaction.
        let (_, w1_waited) = metered_writer_wait(|| {
            txn1.commit().unwrap();
        });
        w2.join().unwrap();

        assert!(
            w1_waited >= Duration::from_millis(60),
            "premise: W1 did not block in flush_now behind W2: waited {w1_waited:?}"
        );
        assert_eq!(
            engine.fsyncs() - fsyncs_before,
            1,
            "flush_now skipped the redundant META fsync after W2 flushed inline"
        );
        assert_eq!(
            engine.writer_hold().count[durability] - holds_before,
            0,
            "zero WriterHolder::Durability holds when flush_now returns early"
        );
        assert_eq!(engine.durability_violations.load(Ordering::SeqCst), 0);
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);
    }

    #[test]
    fn adaptive_coalescer_failed_inline_tail_does_not_mark_earlier_waiter_flushed() {
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        // Part A: Tail writer aborts without committing. W1 must not be marked
        // flushed; it wakes when `active_writers` drops `1 -> 0` and flushes
        // via `flush_now`, making W1's write durable.
        {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("kimmy.redb");
            let engine = Arc::new(Engine::open(&path).unwrap());
            engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));

            let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
            {
                let mut meta = txn1.open_table(tables::META).unwrap();
                meta.insert("test_inline_tail_abort", b"durable".as_slice()).unwrap();
            }
            let w2 = {
                let engine = Arc::clone(&engine);
                std::thread::spawn(move || {
                    let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                    std::thread::sleep(Duration::from_millis(20));
                    txn2.abort().unwrap();
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.active_writers.load(Ordering::Acquire) < 2 {
                assert!(Instant::now() < deadline, "W2 never queued");
                std::thread::sleep(Duration::from_millis(1));
            }

            let durability = WriterHolder::Durability.slot();
            let holds_before = engine.writer_hold().count[durability];
            let fsyncs_before = engine.fsyncs();
            let started = Instant::now();
            txn1.commit().unwrap();
            w2.join().unwrap();

            assert!(
                started.elapsed() < Duration::from_millis(350),
                "W1 slept window after W2 abort"
            );
            assert_eq!(engine.fsyncs() - fsyncs_before, 1);
            assert_eq!(engine.writer_hold().count[durability] - holds_before, 1);
            assert_eq!(engine.durability_violations.load(Ordering::SeqCst), 0);
            assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);

            drop(engine);
            let reopened = Engine::open(&path).unwrap();
            let read_txn = reopened.db.begin_read().unwrap();
            let meta = read_txn.open_table(tables::META).unwrap();
            assert_eq!(
                meta.get("test_inline_tail_abort").unwrap().map(|v| v.value().to_vec()),
                Some(b"durable".to_vec())
            );
        }

        // Part B: Tail writer's inline `Durability::Immediate` commit fails on
        // `sync_data` while W1 waits on an earlier non-durable ticket. W1 must
        // NOT be marked flushed; it wakes when W2 releases, observes the
        // latched storage failure, and returns `OutcomeUnknown` promptly.
        {
            let dir = tempfile::tempdir().unwrap();
            let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
            let coll = engine.create_collection("app", "c").unwrap();
            grow_the_file_beyond_what_two_commits_need(&engine, &coll);
            engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(500));

            let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
            let (w2_tx, w2_rx) = std::sync::mpsc::channel();
            let w2 = {
                let engine = Arc::clone(&engine);
                std::thread::spawn(move || {
                    let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                    // Armed only after W1 has already committed non-durably and
                    // released `writer_gate`, so the failure hits W2's inline sync.
                    assert!(engine.arm_test_storage_failure("sync_data"));
                    w2_tx.send(txn2.commit()).unwrap();
                })
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while engine.active_writers.load(Ordering::Acquire) < 2 {
                assert!(Instant::now() < deadline, "W2 never queued");
                std::thread::sleep(Duration::from_millis(1));
            }

            let w1_res = txn1.commit();
            let w2_res = w2_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("W2 never returned from failed inline commit");
            w2.join().unwrap();

            assert!(
                matches!(w2_res, Err(StorageError::OutcomeUnknown(_))),
                "W2 failed on inline sync_data: {w2_res:?}"
            );
            assert!(
                matches!(w1_res, Err(StorageError::OutcomeUnknown(_))),
                "W1 must fail with OutcomeUnknown instead of being falsely marked flushed: {w1_res:?}"
            );
            assert_eq!(engine.storage_failed().expect("failure latched").call, "sync_data");
            assert_eq!(engine.coalescer.lock().as_ref().unwrap().flushed, 0);
            assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn adaptive_coalescer_sustained_concurrency_still_flushes_at_window_cap() {
        use std::sync::atomic::Ordering;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_durability(DurabilityClass::Coalesced, Duration::from_millis(40));

        let durability = WriterHolder::Durability.slot();
        let holds_before = engine.writer_hold().count[durability];
        let fsyncs_before = engine.fsyncs();
        let grouped_before = engine.grouped_commits();

        // Keep `active_writers > 1` throughout W1's 40 ms cap so W1's deadline
        // fires and `flush_now` groups W1..W3 in one barrier META flush ahead
        // of W4 (queued behind W1 in the fair `writer_gate` queue).
        let (w1_open_tx, w1_open_rx) = std::sync::mpsc::channel();
        let (w1_go_tx, w1_go_rx) = std::sync::mpsc::channel();
        let (w2_got_gate_tx, w2_got_gate_rx) = std::sync::mpsc::channel();
        let (w4_queued_tx, w4_queued_rx) = std::sync::mpsc::channel();

        let w1 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn1 = engine.begin_write(WriterHolder::Write).unwrap();
                w1_open_tx.send(()).unwrap();
                w1_go_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                txn1.commit().unwrap();
            })
        };
        w1_open_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Spawn only W2 while W1 holds the gate so W2 is guaranteed to take
        // `writer_gate` next (`active_writers == 2` when W1 commits).
        let w2 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn2 = engine.begin_write(WriterHolder::Write).unwrap();
                w2_got_gate_tx.send(()).unwrap();
                // Wait past W1's 40 ms cap and until W4 is parked behind W1.
                w4_queued_rx.recv_timeout(Duration::from_secs(5)).unwrap();
                txn2.commit().unwrap();
            })
        };
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < deadline, "W2 never queued");
            std::thread::sleep(Duration::from_millis(1));
        }

        w1_go_tx.send(()).unwrap();
        // Wait until W2 actually holds `writer_gate`, then spawn W3 so W3
        // queues ahead of W1's `flush_now` (before W1's 40 ms cap expires).
        w2_got_gate_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        let w3 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn3 = engine.begin_write(WriterHolder::Write).unwrap();
                // Hold past GateGuard's 1 ms hand-over threshold so releasing
                // `writer_gate` hands off fairly to W1's `flush_now` instead
                // of letting W4 barge ahead.
                std::thread::sleep(Duration::from_millis(5));
                txn3.commit().unwrap();
            })
        };
        while engine.active_writers.load(Ordering::Acquire) < 2 {
            assert!(Instant::now() < deadline, "W3 never queued");
            std::thread::sleep(Duration::from_millis(1));
        }

        // Sleep past W1's 40 ms cap so W1 enters `flush_now` and parks behind
        // W3 on `writer_gate` before W4 is spawned.
        std::thread::sleep(Duration::from_millis(80));

        let w4 = {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                let txn4 = engine.begin_write(WriterHolder::Write).unwrap();
                txn4.commit().unwrap();
            })
        };
        while engine.active_writers.load(Ordering::Acquire) < 3 {
            assert!(Instant::now() < deadline, "W4 never queued");
            std::thread::sleep(Duration::from_millis(1));
        }
        // Give W4 a moment to enter `writer_gate.lock()` behind W1 before W2 releases.
        std::thread::sleep(Duration::from_millis(10));
        w4_queued_tx.send(()).unwrap();

        w1.join().unwrap();
        w2.join().unwrap();
        w3.join().unwrap();
        w4.join().unwrap();

        assert!(
            engine.writer_hold().count[durability] - holds_before >= 1,
            "deadline cap under sustained concurrency must run a barrier META flush"
        );
        assert_eq!(engine.grouped_commits() - grouped_before, 3, "W1..W3 waited on the barrier");
        assert_eq!(
            engine.fsyncs() - fsyncs_before,
            2,
            "1 barrier flush covering W1..W3 plus 1 inline flush for W4"
        );
        assert_eq!(engine.durability_violations.load(Ordering::SeqCst), 0);
        assert_eq!(engine.active_writers.load(Ordering::Acquire), 0);
    }

    #[cfg(feature = "cache-metrics")]
    #[test]
    fn the_page_cache_reports_its_fill_its_hits_and_misses_and_its_evictions() {
        // redb reports all of this only with its `cache_metrics` feature, and
        // reads zeros without it: this is what holds the feature on.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "c").unwrap();
            let docs: Vec<_> =
                (0..2_000i64).map(|i| doc! {"_id": i, "pad": "x".repeat(512)}).collect();
            engine.insert_many(&coll, docs).unwrap();
            let before = engine.cache_reading();
            assert!(
                before.used_bytes > 0,
                "a cache that has been written through holds pages: {before:?}"
            );
            assert_eq!(engine.count(&coll, crate::WalkScope::Request).unwrap(), 2_000);
            engine.for_each_doc(&coll, crate::WalkScope::Request, |_, _| Ok(true)).unwrap();
            let after = engine.cache_reading();
            assert!(
                after.read_hits > before.read_hits,
                "a warm walk hits: {before:?} -> {after:?}"
            );
        }
        // Reopened with a cache far smaller than the collection: a walk of it
        // must go to the file, and push pages out to make room.
        let engine = Engine::open_with_cache(&path, Some(64 * 1024)).unwrap();
        let coll = engine.get_collection("app", "c").unwrap();
        let before = engine.cache_reading();
        engine.for_each_doc(&coll, crate::WalkScope::Request, |_, _| Ok(true)).unwrap();
        let after = engine.cache_reading();
        assert!(after.read_misses > before.read_misses, "a cold walk misses: {after:?}");
        assert!(after.evictions > before.evictions, "and evicts to stay in bounds: {after:?}");
        assert!(after.used_bytes <= 2 * 64 * 1024, "held within about the bound: {after:?}");
    }

    #[cfg(feature = "cache-metrics")]
    #[test]
    fn reading_the_cache_while_another_thread_commits_does_not_panic() {
        // redb 4.3 and 4.4 counted a write's cache hit before its total, and derived
        // the misses as the difference, so a reading taken between the two
        // increments underflowed: a panic under overflow checks, which debug
        // and test builds have. 4.5 fixed it, and this test holds it fixed: it
        // runs with overflow checks on, as the workspace no longer turns them off
        // for redb.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "c").unwrap();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer = {
            let (engine, coll, stop) = (Arc::clone(&engine), coll.clone(), Arc::clone(&stop));
            std::thread::spawn(move || {
                let mut i = 0i64;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    engine.insert(&coll, doc! {"_id": i, "pad": "x".repeat(256)}).unwrap();
                    i += 1;
                }
                i
            })
        };
        let started = std::time::Instant::now();
        let mut readings = 0u64;
        while started.elapsed() < std::time::Duration::from_secs(2) {
            std::hint::black_box(engine.cache_reading());
            readings += 1;
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let writes = writer.join().expect("the writer did not panic");
        assert!(writes > 50 && readings > 1_000, "premise: both ran ({writes}, {readings})");
    }

    /// An engine on a fresh file with `app.c` created, and the file's path.
    fn engine_with_collection()
    -> (Engine, crate::CollectionMeta, tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&path).unwrap();
        let coll = engine.create_collection("app", "c").unwrap();
        (engine, coll, dir, path)
    }

    /// Whether `_id` is in `app.c` after the file is reopened (and repaired).
    fn present_after_reopen(path: &std::path::Path, id: i64) -> bool {
        let reopened = Engine::open(path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        reopened.get(&coll, &kimmy_core::DocId::Int64(id)).unwrap().is_some()
    }

    #[test]
    fn a_commit_whose_fsync_fails_is_outcome_unknown_and_is_there_after_the_repair() {
        use bson::doc;
        let (engine, coll, _dir, path) = engine_with_collection();
        assert!(engine.arm_test_storage_failure("sync_data"));
        let failed = engine.insert(&coll, doc! {"_id": 1}).unwrap_err();
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
        assert_eq!(engine.storage_failed().unwrap().call, "sync_data");
        drop(engine);
        // The injection answers EIO in place of the fsync, and the pages
        // are in the OS's cache, so this shows the classification and the
        // repair, not what a real failed fsync does to the platter.
        assert!(present_after_reopen(&path, 1), "the \"failed\" write is there");
    }

    #[test]
    fn a_commit_whose_first_write_fails_is_a_plain_failure_and_is_absent() {
        use bson::doc;
        let (engine, coll, _dir, path) = engine_with_collection();
        assert!(engine.arm_test_storage_failure("write"));
        let failed = engine.insert(&coll, doc! {"_id": 1}).unwrap_err();
        assert!(!matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
        assert_eq!(engine.storage_failed().unwrap().call, "write");
        drop(engine);
        assert!(!present_after_reopen(&path, 1));
    }

    #[test]
    fn a_growth_that_fails_before_the_commit_is_a_plain_failure() {
        use bson::doc;
        let (engine, coll, _dir, _path) = engine_with_collection();
        assert!(engine.arm_test_storage_failure("set_len"));
        // Large enough that the file has to grow to hold it.
        let big = "x".repeat(8 << 20);
        let failed = engine.insert(&coll, doc! {"_id": 1, "big": big}).unwrap_err();
        assert_eq!(engine.storage_failed().unwrap().call, "set_len", "premise: it grew");
        assert!(!matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    #[test]
    fn a_failure_after_the_commits_fsync_is_outcome_unknown_too() {
        // redb shrinks the file after the final fsync, when a commit leaves
        // its tail free: a failure there comes back as the commit's error
        // though the commit is durable. Classified by phase, it is unknown.
        // Commit N frees the tail (a scratch table outside the oplog, which
        // would otherwise keep a document's bytes); commit N+1 shrinks.
        use bson::doc;
        const SCRATCH: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("scratch");
        let (engine, coll, _dir, _path) = engine_with_collection();
        let txn = engine.begin_write(WriterHolder::Write).unwrap();
        {
            let mut table = txn.open_table(SCRATCH).unwrap();
            let blob = vec![7u8; 1 << 20];
            for i in 0..16u64 {
                table.insert(i, blob.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
        let txn = engine.begin_write(WriterHolder::Write).unwrap();
        txn.delete_table(SCRATCH).unwrap();
        txn.commit().unwrap();
        let before = engine.storage_bytes();
        assert!(engine.arm_test_storage_failure("set_len"));
        let failed = engine.insert(&coll, doc! {"_id": 1}).unwrap_err();
        assert_eq!(engine.storage_failed().unwrap().call, "set_len", "premise: it shrank");
        assert!(before > 16 << 20, "premise: the tail was large and free");
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    #[test]
    fn a_read_that_fails_after_the_commits_fsync_is_outcome_unknown() {
        // After its final fsync, a commit frees what earlier commits
        // released, reading the freed-pages table to do it, and that step's
        // error is the commit's too. With a cache too small to hold that
        // table, the read goes to the file.
        use bson::doc;
        const SCRATCH: redb::TableDefinition<u64, &[u8]> = redb::TableDefinition::new("scratch");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            engine.create_collection("app", "c").unwrap();
            let txn = engine.begin_write(WriterHolder::Write).unwrap();
            {
                let mut table = txn.open_table(SCRATCH).unwrap();
                for i in 0..20_000u64 {
                    table.insert(i, [7u8; 64].as_slice()).unwrap();
                }
            }
            txn.commit().unwrap();
        }
        let engine = Engine::open_with_cache(&path, Some(16 * 1024)).unwrap();
        let coll = engine.get_collection("app", "c").unwrap();
        let txn = engine.begin_write(WriterHolder::Write).unwrap();
        txn.delete_table(SCRATCH).unwrap();
        txn.commit().unwrap();
        assert!(engine.arm_test_storage_failure("read@after-sync"));
        let mut failed = None;
        for id in 1..6i64 {
            if let Err(e) = engine.insert(&coll, doc! {"_id": id}) {
                failed = Some(e);
                break;
            }
        }
        let failed = failed.expect("premise: a commit read the file after its fsync");
        assert_eq!(engine.storage_failed().unwrap().call, "read");
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    #[test]
    fn a_coalesced_commit_whose_flush_fails_is_outcome_unknown() {
        use bson::doc;
        let (engine, coll, _dir, _path) = engine_with_collection();
        engine.set_durability_fixed_window(std::time::Duration::from_millis(1));
        assert!(engine.arm_test_storage_failure("sync_data"));
        let failed = engine.insert(&coll, doc! {"_id": 1}).unwrap_err();
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    #[test]
    fn a_sync_in_one_commit_does_not_make_the_next_commits_failure_unknown() {
        use bson::doc;
        let (engine, coll, _dir, path) = engine_with_collection();
        // redb syncs the file when a commit GROWS it, inside the commit and before the commit's first write, and a write that fails after
        // that sync is rightly unknown: the failing commit has itself synced. Where a store's first file size runs out depends on what
        // the store holds (the tables a fresh store creates, the rows a creation writes), so the test does not depend on it: it starts
        // from a file that has grown, writing until a commit leaves the file's length as it was.
        let length = || std::fs::metadata(&path).unwrap().len();
        for id in 100..200i64 {
            let before = length();
            engine.insert(&coll, doc! {"_id": id}).unwrap();
            if length() == before {
                break;
            }
        }
        let fsyncs = engine.fsyncs();
        engine.insert(&coll, doc! {"_id": 1}).unwrap();
        assert_eq!(engine.fsyncs(), fsyncs + 1, "premise: that commit synced");
        assert!(engine.arm_test_storage_failure("write"));
        let syncs = || crate::hold_meter::test_hooks::BACKEND_CALLS.with(|c| c.get())[2];
        let before = syncs();
        let failed = engine.insert(&coll, doc! {"_id": 2}).unwrap_err();
        assert_eq!(
            syncs(),
            before,
            "premise: the failing commit synced before its first write (it grew the file), so its failure is \
             unknown for its own sync: the store has no headroom left"
        );
        assert!(!matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    /// The growth's own sync, inside the commit: redb lengthens the file and syncs it from inside page allocation, with the commit's pages
    /// still buffered (`grow`, redb 4.6.0). A client write whose commit does that and whose sync fails is UNKNOWN, since a sync was attempted in
    /// the commit, and nothing of the commit has been written: the write is ABSENT after the reopen, and the store opens clean.
    ///
    /// Where a store's file runs out depends on what it holds, so the test does not name a document: a scratch store is filled in the same
    /// way until a write's commit grows the file by itself (a growth counted inside the commit), and a second store, filled the same way
    /// (pages are the same size whatever the stamps and ids the stores hold), is armed for that one write.
    #[test]
    fn a_growth_inside_a_client_commit_whose_sync_fails_is_unknown_and_leaves_the_write_absent() {
        use bson::doc;
        let grows = || crate::hold_meter::test_hooks::GROWS_IN_COMMIT.with(|c| c.get());
        let fill = |id: i64| doc! {"_id": id, "pad": "x".repeat(200)};
        // the scratch store: the first write whose commit grows the file
        let scratch = {
            let (engine, coll, _dir, _path) = engine_with_collection();
            let mut found = None;
            for id in 0..20_000i64 {
                let before = grows();
                engine.insert(&coll, fill(id)).unwrap();
                if grows() > before {
                    found = Some(id);
                    break;
                }
            }
            found.expect("premise: some write's commit grows the file by itself")
        };
        let (engine, coll, _dir, path) = engine_with_collection();
        for id in 0..scratch {
            engine.insert(&coll, fill(id)).unwrap();
        }
        assert!(engine.arm_test_storage_failure("sync_data@grow"));
        let failed = engine.insert(&coll, fill(scratch)).unwrap_err();
        assert!(
            matches!(failed, StorageError::OutcomeUnknown(_)),
            "unknown, not failed: {failed:?}"
        );
        drop(coll);
        drop(engine);
        assert!(!present_after_reopen(&path, scratch), "the write whose growth failed is absent");
        // and the store opens clean, with every earlier write in it
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        assert_eq!(reopened.count(&coll, crate::walk::WalkScope::Request).unwrap(), scratch as u64);
    }

    /// The same growth in the BODY of the transaction, before the commit begins: nothing of the transaction is written, so the failure is a
    /// PLAIN failure and not unknown, the write is absent after the repair, and the repaired store takes a further write and reads it back.
    /// The last pins that the repair accepts a file longer than its layout (redb 4.6.0 rebuilds the layout from the file's length), since
    /// the failed growth had already lengthened the file.
    #[test]
    fn a_growth_in_the_body_whose_sync_fails_is_a_plain_failure_and_the_store_takes_the_next_write()
    {
        use bson::doc;
        let body_grows = || crate::hold_meter::test_hooks::GROWS_IN_BODY.with(|c| c.get());
        let fill = |id: i64| doc! {"_id": id, "pad": "x".repeat(200)};
        let scratch = {
            let (engine, coll, _dir, _path) = engine_with_collection();
            let mut found = None;
            for id in 0..20_000i64 {
                let before = body_grows();
                engine.insert(&coll, fill(id)).unwrap();
                if body_grows() > before {
                    found = Some(id);
                    break;
                }
            }
            found.expect("premise: some write grows the file in its body")
        };
        let (engine, coll, _dir, path) = engine_with_collection();
        for id in 0..scratch {
            engine.insert(&coll, fill(id)).unwrap();
        }
        let length = || std::fs::metadata(&path).unwrap().len();
        let length_before = length();
        assert!(engine.arm_test_storage_failure("sync_data@grow-body"));
        let failed = engine.insert(&coll, fill(scratch)).unwrap_err();
        assert!(!matches!(failed, StorageError::OutcomeUnknown(_)), "a plain failure: {failed:?}");
        // and it is the injected failure of the growth's sync, not some other (a hook that misfired would pass the line above too)
        let failure = engine.storage_failed().expect("the injected failure was recorded");
        assert_eq!(failure.call, "sync_data", "{failure:?}");
        assert!(failure.error.contains("os error 5"), "the injected I/O error: {failure:?}");
        // the failed growth had already lengthened the file, so the repair below is of a file longer than its layout
        assert!(
            length() > length_before,
            "premise: the file is longer than before the failed write"
        );
        drop(coll);
        drop(engine);
        assert!(!present_after_reopen(&path, scratch), "the write is absent after the repair");
        let reopened = Engine::open(&path).unwrap();
        let coll = reopened.get_collection("app", "c").unwrap();
        reopened.insert(&coll, fill(1_000_000)).expect("the repaired store takes a further write");
        assert!(reopened.get(&coll, &kimmy_core::DocId::Int64(1_000_000)).unwrap().is_some());
        assert_eq!(
            reopened.count(&coll, crate::walk::WalkScope::Request).unwrap(),
            scratch as u64 + 1
        );
    }

    #[test]
    fn a_write_whose_fsync_fails_while_another_threads_failure_is_reported_is_outcome_unknown() {
        // The first I/O error hits a reader, whose thread runs the reaction
        // (ADR-188) and has not yet stopped the process. Until it does, redb
        // has not seen that error, and a write goes on: if its own fsync then
        // fails, it is answered, and it must be answered as unknown.
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let engine = Engine::open(&path).unwrap();
            let coll = engine.create_collection("app", "c").unwrap();
            let docs: Vec<_> =
                (0..2_000i64).map(|i| doc! {"_id": i, "pad": "x".repeat(512)}).collect();
            engine.insert_many(&coll, docs).unwrap();
        }
        // A cache far smaller than the collection, so a walk reads the file.
        let engine = Arc::new(Engine::open_with_cache(&path, Some(64 * 1024)).unwrap());
        let coll = engine.get_collection("app", "c").unwrap();
        // A write first, so the file has the room the armed one needs: a write that has to grow
        // the file syncs for the new length before it commits, and an injected failure there
        // is a failure before the commit, which is answered as a failure and not as unknown.
        // Whether the file has room depends on where the last page of the store landed.
        engine.insert(&coll, doc! {"_id": 99_998}).unwrap();
        let (reporting, reported) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let released = parking_lot::Mutex::new(released);
        engine.on_storage_failure(Box::new(move |_| {
            reporting.send(()).unwrap();
            // The report, still running: the process has not stopped.
            let _ = released.lock().recv_timeout(std::time::Duration::from_secs(30));
        }));
        assert!(engine.arm_test_storage_failure("read"));
        let reader = {
            let (engine, coll) = (Arc::clone(&engine), coll.clone());
            std::thread::spawn(move || {
                engine.for_each_doc(&coll, crate::WalkScope::Request, |_, _| Ok(true))
            })
        };
        reported
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("premise: the reader's read failed first and the reaction is running");
        assert!(engine.arm_test_storage_failure("sync_data"));
        let failed = engine.insert(&coll, doc! {"_id": 99_999}).unwrap_err();
        release.send(()).unwrap();
        let _ = reader.join();
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
    }

    #[test]
    fn the_write_target_fails_only_a_client_writes_commit() {
        use bson::doc;
        let (engine, coll, _dir, _path) = engine_with_collection();
        assert!(engine.arm_test_storage_failure("sync_data@write"));
        assert!(!engine.arm_test_storage_failure("sync_data@nowhere"), "an unknown target");
        assert!(engine.arm_test_storage_failure("sync_data@write"));
        // A commit held as something else passes the armed switch by.
        engine.create_collection("app", "other").unwrap();
        assert!(engine.storage_failed().is_none(), "not a client write's commit");
        let failed = engine.insert(&coll, doc! {"_id": 1}).unwrap_err();
        assert!(matches!(failed, StorageError::OutcomeUnknown(_)), "{failed:?}");
        assert_eq!(engine.storage_failed().unwrap().call, "sync_data");
    }

    #[test]
    fn durable_is_the_default_and_pays_one_fsync_per_commit() {
        use bson::doc;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        assert_eq!(engine.durability(), DurabilityClass::Durable);
        let coll = engine.create_collection("app", "c").unwrap();
        let (c0, f0) = (engine.commits(), engine.fsyncs());
        for i in 0..5i64 {
            engine.insert(&coll, doc! {"_id": i}).unwrap();
        }
        assert_eq!(engine.commits() - c0, 5);
        assert_eq!(engine.fsyncs() - f0, 5, "under durable every commit is its own fsync");
        assert_eq!(engine.grouped_commits(), 0);

        assert_eq!(DurabilityClass::parse("coalesced"), Some(DurabilityClass::Coalesced));
        assert_eq!(DurabilityClass::parse("fast"), None, "there is no such class");
        assert_eq!(DurabilityClass::Durable.as_str(), "durable");
    }

    /// The bounded wait (ADR-151): a caller with a budget gives up inside
    /// it and writes nothing; one without waits for however long the writer
    /// is held. Both are on a runtime, because the budget is a task-local
    /// the request path sets and the engine reads.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_write_with_a_budget_gives_up_while_the_writer_is_held() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let meta = engine.create_collection("db", "c").unwrap();

        let hold = engine.hold_writer(WriterHolder::Bulk);
        // After the hold, which meters its own wait like any other taker's.
        let waits_before = engine.writer_wait().count;
        let budget = std::time::Duration::from_millis(100);
        let refused = {
            let engine = Arc::clone(&engine);
            let meta = meta.clone();
            tokio::spawn(with_write_wait_budget(budget, async move {
                engine.insert(&meta, bson::doc! { "n": 1 })
            }))
            .await
            .unwrap()
        };
        // parking_lot's `try_lock_for` keeps its own deadline and can time out
        // marginally before the wait measured around it reaches the budget, so the
        // wait is checked against the budget less this much.
        let early = std::time::Duration::from_millis(5);
        assert!(
            matches!(refused, Err(StorageError::WriterBusy { waited }) if waited + early >= budget),
            "expected WriterBusy after the budget, got {refused:?}"
        );
        assert_eq!(engine.writer_wait_timeouts(), 1);
        assert_eq!(engine.writer_wait().count, waits_before + 1, "a refused wait is still a wait");
        assert_eq!(
            engine.count(&meta, crate::WalkScope::Request).unwrap(),
            0,
            "nothing was written"
        );

        // Released after a while: a caller with no budget outlasts it.
        let release = {
            let engine = Arc::clone(&engine);
            let meta = meta.clone();
            tokio::spawn(async move { engine.insert(&meta, bson::doc! { "n": 2 }) })
        };
        std::thread::sleep(std::time::Duration::from_millis(150));
        drop(hold);
        release.await.unwrap().expect("a write with no budget waits out the hold");
        assert_eq!(engine.count(&meta, crate::WalkScope::Request).unwrap(), 1);
        assert_eq!(engine.writer_wait_timeouts(), 1, "the unbounded wait did not time out");
        assert!(
            engine.writer_hold_max() >= std::time::Duration::from_millis(150),
            "the hold was measured: {:?}",
            engine.writer_hold_max()
        );
    }

    /// The probe reading counts what `count_by_id` counts — live documents, a
    /// tombstone not among them — and hands back the witnessed vector beside
    /// it, both from one snapshot (ADR-168's limitation). An id this node does
    /// not hold is `None`, not zero.
    #[test]
    fn the_count_probe_reading_counts_what_count_by_id_counts() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("app", "c").unwrap();
        for i in 0..5 {
            engine.insert(&coll, bson::doc! { "_id": format!("d{i}") }).unwrap();
        }
        assert!(engine.delete(&coll, &kimmy_core::DocId::String("d1".into())).unwrap());

        let (vector, count) = engine.count_probe_reading(coll.id).unwrap();
        assert_eq!(count, Some(4), "a tombstone is not a document");
        assert_eq!(count, engine.count_by_id(coll.id).unwrap());
        assert_eq!(vector, engine.witnessed_vector().unwrap());
        assert_eq!(engine.count_probe_reading(CollectionId(0x5eed)).unwrap().1, None);
    }

    /// A retention pass removes nothing a drop left: that is the drop
    /// purger's, and a pass that removed it too could meet a purge in
    /// progress (ADR-189). It asks the purger to look, and keeps the
    /// tombstones while rows remain under them, however old.
    #[test]
    fn a_retention_pass_leaves_a_drops_rows_to_the_purger_and_keeps_its_tombstones() {
        let (engine, _dir) = engine();
        let (coll, shadow) = a_collection_of_more_than_one_chunk(&engine);
        engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");
        assert_eq!(engine.purge_chunk(coll.id).unwrap(), DROP_PURGE_CHUNK, "a purge under way");
        let held = [rows_under(&engine, coll.id), rows_under(&engine, shadow.id)];

        // Far past tombstone retention, so only the rows keep the tombstones.
        let policy = crate::RetentionPolicy::new(1, 1);
        let later = physical_now_ms() + 10 * 60 * 1000;
        engine.collect_garbage_at(later, policy).unwrap();

        assert_eq!(
            [rows_under(&engine, coll.id), rows_under(&engine, shadow.id)],
            held,
            "the pass removed none of the drop's rows"
        );
        for id in [coll.id, shadow.id] {
            assert!(engine.collection_dropped_at(id).unwrap().is_some(), "{id}'s tombstone kept");
        }
        assert!(
            engine.purges.owed_check_asked.load(std::sync::atomic::Ordering::Relaxed),
            "and it asked the purger to look"
        );

        engine.finish_purges_now().unwrap();
        // The log still holds the collection's entries (the drop's own among them, the log's newest, which retention
        // never takes), and a tombstone is kept while it does (ADR-275, B1): taken out as retention takes them, so the
        // rows alone are what this row is about.
        assert!(
            engine.collect_the_oplog_of_for_test(coll.id) > 0,
            "premise: the log held entries of it; taken out as retention takes them, so B1 (ADR-275) keeps no tombstone for them"
        );
        engine.collect_the_oplog_of_for_test(shadow.id);
        engine.collect_garbage_at(later, policy).unwrap();
        for id in [coll.id, shadow.id] {
            assert!(
                engine.collection_dropped_at(id).unwrap().is_none(),
                "{id}'s tombstone is collected once its rows are gone"
            );
        }
    }

    /// The holder set is a metric label, so its shape is load-bearing: a
    /// row per holder, in declaration order, and a word per row that a
    /// Prometheus label can carry and an operator can read.
    #[test]
    fn every_holder_has_its_own_row_and_its_own_word() {
        let mut seen = std::collections::BTreeSet::new();
        for (row, holder) in WriterHolder::ALL.iter().enumerate() {
            assert_eq!(holder.slot(), row, "{holder:?} indexes a row that is not its own");
            let label = holder.label();
            assert!(
                !label.is_empty()
                    && label.chars().all(|c| c.is_ascii_lowercase() || c == '_')
                    && !label.starts_with('_'),
                "{label:?} is not a label a scrape can carry"
            );
            assert!(seen.insert(label), "two holders share the word {label:?}");
        }
        assert_eq!(WriterHolder::ALL.len(), WriterHolder::COUNT);
    }

    /// A label nothing fills is worse than no label: the documentation
    /// promises a dimension an operator can split on, and the split comes
    /// back empty for ever with nothing to say the path was never named.
    ///
    /// So every holder has to be named by some path in this crate that
    /// takes the writer, checked against the source the way
    /// `commits_are_counted_at_one_chokepoint` checks its own invariant —
    /// each file read only as far as its test module, since a test may
    /// take the writer under any holder it likes to build a fixture.
    #[test]
    fn every_holder_is_named_by_a_path_that_takes_the_writer() {
        fn sources(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    sources(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }

        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut paths = Vec::new();
        sources(&src, &mut paths);
        assert!(paths.len() > 10, "the scan of this crate's sources broke: {paths:?}");

        let mut named = String::new();
        for path in paths {
            let whole = std::fs::read_to_string(&path).unwrap();
            let body = match whole.find("#[cfg(test)]\nmod tests") {
                Some(at) => &whole[..at],
                None => &whole[..],
            };
            named.push_str(body);
        }

        let unnamed: Vec<&str> = WriterHolder::ALL
            .iter()
            .filter(|holder| !named.contains(&format!("WriterHolder::{holder:?}")))
            .map(|holder| holder.label())
            .collect();
        assert!(
            unnamed.is_empty(),
            "these holders are on `/metrics` and in the operations guide, and no write path \
             names one: {unnamed:?}. Either a path lost its holder or the set has a word in it \
             that describes nothing"
        );
    }

    /// The bucket the operations guide tells an operator to alert on is the
    /// threshold the `WARN` fires at, so a hold counted above that bound has
    /// a log line naming the same holder. Two constants, one promise.
    #[test]
    fn the_warned_hold_is_a_bucket_boundary() {
        let warn_us = u64::try_from(WRITER_HOLD_WARN.as_micros()).unwrap();
        assert!(
            WRITER_HOLD_BUCKETS_US.contains(&warn_us),
            "{WRITER_HOLD_WARN:?} is not a bound of {WRITER_HOLD_BUCKETS_US:?}, so the bucket \
             the guide names and the line the log writes no longer agree"
        );
    }

    /// The measurement ADR-159 exists for: a hold lands in its own holder's
    /// row and in no other, with the ADR-151 maximum still moving beside it.
    #[test]
    fn a_hold_is_recorded_against_what_held_the_writer() {
        let (engine, _dir) = engine();
        let coll = engine.create_collection("app", "docs").unwrap();

        let before = engine.writer_hold();
        engine.insert(&coll, bson::doc! { "_id": 1i64 }).unwrap();
        let after = engine.writer_hold();

        let write = WriterHolder::Write.slot();
        assert_eq!(
            after.count[write],
            before.count[write] + 1,
            "one document from a client is one hold under `write`"
        );
        assert!(after.sum_us[write] >= before.sum_us[write], "the hold was timed");
        for holder in WriterHolder::ALL {
            if holder == WriterHolder::Write {
                continue;
            }
            assert_eq!(
                after.count[holder.slot()],
                before.count[holder.slot()],
                "an insert moved {}'s row",
                holder.label()
            );
        }

        // Two holders on one engine stay apart, which is the whole point:
        // a drop and a client write were one number before this.
        let drops = WriterHolder::Drop.slot();
        engine.drop_collection("app", "docs").unwrap();
        engine.finish_purges_now().unwrap();
        let dropped = engine.writer_hold();
        assert!(dropped.count[drops] >= 1, "the drop's purge is its own holder");
        assert_eq!(dropped.count[write], after.count[write], "and it is not a client's write");

        // ADR-151's since-start maximum is unchanged by any of this.
        assert!(engine.writer_hold_max() > std::time::Duration::ZERO);
    }

    /// ADR-158 split a collection drop into a burial and a purge, and
    /// ADR-159's rule splits their attribution with them: the burial writes
    /// metadata and is `ddl`, every chunk of the purge is `drop`.
    ///
    /// The two are checked apart rather than together because folding them
    /// would be the easy mistake and an invisible one — the burial is the
    /// transaction whose cost does *not* grow with the collection, and
    /// counting it as a drop would put an O(1) hold in the row an operator
    /// reads to find out what is churning through the writer. Chunk counts
    /// are the assertion for the same reason: after chunking, what names a
    /// large drop is a `drop` count in the thousands beside a flat `ddl`.
    #[test]
    fn a_chunked_drop_buries_under_ddl_and_purges_under_drop() {
        let (engine, _dir) = engine();
        let (coll, _shadow) = a_collection_of_more_than_one_chunk(&engine);

        let ddl = WriterHolder::Ddl.slot();
        let drops = WriterHolder::Drop.slot();
        let before = engine.writer_hold();

        engine.drop_collection("shop", "orders").unwrap();
        assert_eq!(
            engine.writer_hold().count[drops],
            before.count[drops],
            "the drop itself holds nothing as `drop`: its purge is the purger's"
        );
        engine.finish_purges_now().unwrap();
        let after = engine.writer_hold();

        assert_eq!(
            after.count[ddl] - before.count[ddl],
            1,
            "the burial is one metadata transaction, and the only one"
        );
        // Two collections of `DROP_PURGE_CHUNK * 2 + 7` rows, the shadow
        // among them, plus the index entries under the parent: more chunks
        // than either collection has on its own, and every one of them here.
        assert!(
            after.count[drops] - before.count[drops] >= 4,
            "each chunk of the purge is its own hold: {} chunks",
            after.count[drops] - before.count[drops]
        );
        assert_eq!(rows_under(&engine, coll.id), (0, 0), "the fixture really did purge");
    }

    /// A start does not purge an interrupted drop (ADR-158's second addendum):
    /// no chunk is held as `drop` on the engine `open` returns, and the rows
    /// are still there for the purger. The start that used to finish them was
    /// as long as what the drop had left.
    #[test]
    fn a_start_announces_an_interrupted_drop_and_purges_none_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let (coll, owed) = {
            let engine = Engine::open(&path).unwrap();
            let (coll, _shadow) = a_collection_of_more_than_one_chunk(&engine);
            engine.bury_collection("shop", "orders", None).unwrap().expect("dropped");
            assert_eq!(engine.purge_chunk(coll.id).unwrap(), DROP_PURGE_CHUNK);
            let owed = rows_under(&engine, coll.id);
            (coll, owed)
        };

        let restarted = Engine::open(&path).unwrap();
        let hold = restarted.writer_hold();
        assert_eq!(hold.count[WriterHolder::Drop.slot()], 0, "the start purged nothing");
        assert_eq!(rows_under(&restarted, coll.id), owed, "the rows wait for the purger");
    }

    /// The barrier's own flush holds the writer without opening a counted
    /// transaction, so it was the one hold nothing measured at all
    /// (ADR-159). Under `coalesced` it is a holder like any other.
    #[test]
    fn the_barrier_flush_is_a_holder_rather_than_an_unmeasured_hold() {
        use bson::doc;
        let (engine, _dir) = engine();
        engine.set_durability_fixed_window(std::time::Duration::from_millis(5));
        let coll = engine.create_collection("app", "c").unwrap();

        let durability = WriterHolder::Durability.slot();
        let before = engine.writer_hold().count[durability];
        for i in 0..5i64 {
            engine.insert(&coll, doc! {"_id": i}).unwrap();
        }
        assert!(
            engine.writer_hold().count[durability] > before,
            "a shared flush held the writer and said so"
        );
    }

    /// A budget bounds the wait, not the transaction: a write that gets the
    /// writer inside its budget proceeds however long its own work takes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_budget_only_bounds_the_wait() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let meta = engine.create_collection("db", "c").unwrap();
        let written =
            tokio::spawn(with_write_wait_budget(std::time::Duration::from_millis(1), async move {
                engine.insert(&meta, bson::doc! { "n": 1 })
            }))
            .await
            .unwrap();
        assert!(written.is_ok(), "{written:?}");
    }

    /// A thread that waits for the single writer is not passed over again and again by a thread
    /// that takes it and lets it go in a loop (ADR-151). No document is written, so no disk is in
    /// the test: all that is in it is the queue.
    ///
    /// Ten rounds, each with a fresh pair. L takes the writer, holds it for 4 ms (about what a
    /// durable commit holds it for), lets go and takes it again at once, and counts each hold it
    /// begins. W begins one write with a 30 s budget. The claim is judged by how often W PARKED:
    /// the number of times it went to sleep in the queue, from the seam, as it is about to wait,
    /// to the moment it holds the writer. A queue that hands the writer to a waiter parks W once.
    /// A queue that lets L win each race wakes W at each release, and each time it is beaten it
    /// parks again, so its parks are about the holds L makes. No more than 8 in each round.
    /// 8, and not 1, leaves room for a stray sleep in redb's `begin_write`.
    ///
    /// How a park is counted: W reads its own `voluntary_ctxt_switches` from
    /// `/proc/thread-self/status`, which needs nothing but `std`. Each sleep in a futex is one
    /// voluntary switch. LOSING A CPU DOES NOT COUNT, and that is the point: being preempted,
    /// and the `sched_yield` in the lock's spin, are involuntary switches, and are counted by
    /// another field that is not read. So a busy machine that keeps W off its CPU can make the
    /// wait long, and cannot make the claim fail. The holds and the wait in ms are printed beside
    /// the parks, as the measure of that.
    ///
    /// LINUX ONLY. Where the count cannot be read the test prints that the claim is not judged
    /// and does not assert it: it neither fails nor passes in silence there.
    ///
    /// How the other counts are made safe:
    /// - L counts a hold after it has the writer, never before, so its count is of holds begun.
    /// - W reads its second set of figures while it holds the writer, before the drop that lets
    ///   go of it. L cannot begin a hold while W has it, and every hold L began has counted,
    ///   because W could not take the writer until L let go of that one.
    /// - The first set is read at the seam, which is ahead of W's wait: the holds L begins while
    ///   W spins and parks are in the holds printed, and the parks are W's own and exact.
    /// - No assert runs while L does: L is told to end and is joined after every round, and by a
    ///   guard if this thread panics. W is bounded by its budget. A round W does not get through
    ///   is printed as `never` with what it counted, and the test goes on to the next round.
    ///
    /// Every round is printed, those that passed too: this is also a measurement.
    #[test]
    fn a_waiter_for_the_writer_is_not_passed_over_by_a_thread_that_takes_it_in_a_loop() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        use std::time::{Duration, Instant};

        const ROUNDS: usize = 10;
        const ALLOWED: u64 = 8;

        /// W's own readings at the seam.
        #[derive(Clone, Copy)]
        struct Seen {
            holds: u64,
            parks: Option<u64>,
            at: Instant,
        }

        /// What W counted from the seam to the moment it held the writer or gave up.
        struct Counts {
            parks: Option<u64>,
            holds: u64,
            ms: u128,
        }

        impl Counts {
            fn show(&self) -> String {
                let parks = match self.parks {
                    Some(parks) => format!("{parks} parks"),
                    None => "parks not read".to_string(),
                };
                format!("{parks}, {} holds, {} ms", self.holds, self.ms)
            }
        }

        /// How a round ended.
        enum Round {
            Got(Counts),
            Never(Counts),
            Failed(String),
        }

        /// Ends L when the test ends, by whatever way it does.
        struct EndLoop(Arc<AtomicBool>);

        impl Drop for EndLoop {
            fn drop(&mut self) {
                self.0.store(true, SeqCst);
            }
        }

        /// How many times this thread has gone to sleep of its own accord, by the kernel's count.
        /// `None` where there is no such count: anywhere but Linux.
        fn voluntary_switches() -> Option<u64> {
            let status = std::fs::read_to_string("/proc/thread-self/status").ok()?;
            let line = status.lines().find_map(|l| l.strip_prefix("voluntary_ctxt_switches:"))?;
            line.trim().parse().ok()
        }

        fn between(end: Option<u64>, from: Option<u64>) -> Option<u64> {
            Some(end?.saturating_sub(from?))
        }

        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let mut rounds = Vec::with_capacity(ROUNDS);
        for _ in 0..ROUNDS {
            let begun = Arc::new(AtomicU64::new(0));
            let ended = Arc::new(AtomicBool::new(false));
            let _end = EndLoop(Arc::clone(&ended));

            let (is_looping, looping_started) = std::sync::mpsc::channel();
            let looping = {
                let engine = Arc::clone(&engine);
                let begun = Arc::clone(&begun);
                let ended = Arc::clone(&ended);
                std::thread::spawn(move || {
                    while !ended.load(SeqCst) {
                        let hold = engine.hold_writer(WriterHolder::Bulk);
                        if begun.fetch_add(1, SeqCst) == 0 {
                            let _ = is_looping.send(());
                        }
                        std::thread::sleep(Duration::from_millis(4));
                        drop(hold);
                    }
                })
            };
            if looping_started.recv_timeout(Duration::from_secs(30)).is_err() {
                ended.store(true, SeqCst);
                let _ = looping.join();
                rounds.push(Round::Failed("the looping thread never held the writer".into()));
                continue;
            }

            let waiter = {
                let engine = Arc::clone(&engine);
                let begun = Arc::clone(&begun);
                std::thread::spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
                    let budget = Duration::from_secs(30);
                    runtime.block_on(with_write_wait_budget(budget, async {
                        let seen = std::rc::Rc::new(std::cell::Cell::new(None::<Seen>));
                        let counted = Arc::clone(&begun);
                        let at_the_seam = std::rc::Rc::clone(&seen);
                        writer_seam::run_before_the_next_wait(move || {
                            let (holds, parks) = (counted.load(SeqCst), voluntary_switches());
                            at_the_seam.set(Some(Seen { holds, parks, at: Instant::now() }));
                        });
                        let got = engine.begin_write(WriterHolder::Write);
                        // Read while the writer is held, ahead of the drop that lets go of it.
                        let (holds_end, parks_end) = (begun.load(SeqCst), voluntary_switches());
                        let ended_at = Instant::now();
                        let outcome = got.map(drop);
                        seen.get().map(|seen| {
                            let counts = Counts {
                                parks: between(parks_end, seen.parks),
                                holds: holds_end.saturating_sub(seen.holds),
                                ms: ended_at.duration_since(seen.at).as_millis(),
                            };
                            (outcome, counts)
                        })
                    }))
                })
            };
            let waited = waiter.join();
            ended.store(true, SeqCst);
            let looped = looping.join();

            rounds.push(if looped.is_err() {
                Round::Failed("the looping thread panicked".into())
            } else {
                match waited {
                    Ok(Some((Ok(()), c))) => Round::Got(c),
                    Ok(Some((Err(StorageError::WriterBusy { .. }), c))) => Round::Never(c),
                    Ok(Some((Err(other), _))) => Round::Failed(format!("write: {other}")),
                    Ok(None) => Round::Failed("the waiter never reached its wait".into()),
                    Err(_) => Round::Failed("the waiter panicked".into()),
                }
            });
        }

        let lines: Vec<String> = rounds
            .iter()
            .enumerate()
            .map(|(i, round)| match round {
                Round::Got(counts) => format!("round {}: {}", i + 1, counts.show()),
                Round::Never(counts) => format!("round {}: never after {}", i + 1, counts.show()),
                Round::Failed(why) => format!("round {}: no count: {why}", i + 1),
            })
            .collect();
        for line in &lines {
            println!("MEASURED (writer hand-over) {line}");
        }
        let unread = rounds.iter().any(|round| match round {
            Round::Got(counts) | Round::Never(counts) => counts.parks.is_none(),
            Round::Failed(_) => false,
        });
        if unread {
            println!(
                "MEASURED (writer hand-over) not judged: this system gives no count of a \
                 thread's voluntary context switches (Linux only), so the claim is not judged \
                 here and the rounds above are a measurement only"
            );
        }
        let fails = |round: &Round| match round {
            Round::Got(counts) => counts.parks.is_some_and(|parks| parks > ALLOWED),
            Round::Never(counts) => counts.parks.is_some(),
            Round::Failed(_) => true,
        };
        let over = rounds.iter().filter(|round| fails(round)).count();
        assert!(
            over == 0,
            "CLAIM (writer hand-over): no more than {ALLOWED} times does a waiter for the writer \
             go to sleep in the queue before it holds the writer, against a thread that takes \
             the writer in a loop; {over} of {ROUNDS} rounds did not. Every round: {}",
            lines.join("; ")
        );
    }

    /// A measurement, not a gate: how many of a TTL pass's deletes commit ahead of a client's
    /// insert that is started beside the pass, and how long that insert takes. Ten rounds, each
    /// with a fresh collection of 1,000 documents expired under a TTL index. The pass removes
    /// them one commit each, and the insert is started from inside the pass, as its deletes
    /// begin. The mode is the default, durable, and the store is in the temp dir, so every
    /// commit is its own fsync: the figures belong to the disk under them. It asserts only that
    /// the setup of each round is what it says, and prints one line a round.
    ///
    /// Two counts, both from the log in stamp order, which is commit order under one writer:
    /// - `ahead`: the deletes before the client's insert.
    /// - `ahead_waiting`: the same less the deletes that landed before the client was waiting,
    ///   which is the number of commits at the seam on the client's thread (as it is about to
    ///   wait) less the number before the pass began. A client woken late does not count the
    ///   deletes it could not have waited for.
    ///
    /// `insert_total_ms` is the whole `insert` call, its own durable commit included. The insert
    /// has no budget and waits for as long as it takes, which the pass bounds: it ends when the
    /// pass does.
    #[test]
    #[ignore = "a measurement, not a gate: run it to read what it prints"]
    fn an_insert_beside_a_ttl_pass_waits_behind_how_many_of_its_deletes() {
        use bson::doc;
        use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

        const ROUNDS: usize = 10;
        const EXPIRED: i64 = 1_000;
        let dt = |millis: i64| bson::Bson::DateTime(bson::DateTime::from_millis(millis));
        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        assert_eq!(engine.durability(), DurabilityClass::Durable, "premise: the default");
        for round in 1..=ROUNDS {
            let name = format!("sessions{round}");
            engine.create_collection("app", &name).unwrap();
            let index = engine
                .create_index_with(
                    "app",
                    &name,
                    vec![kimmy_core::IndexField::ascending("seen")],
                    false,
                    Default::default(),
                    Some("ttl_seen".into()),
                    Some(60),
                    None,
                )
                .unwrap();
            let coll = engine.get_collection("app", &name).unwrap();
            let docs: Vec<_> = (0..EXPIRED).map(|id| doc! { "_id": id, "seen": dt(0) }).collect();
            engine.insert_many(&coll, docs).unwrap();
            let standing = engine.count(&coll, crate::WalkScope::Request).unwrap();
            assert_eq!(standing, EXPIRED as u64, "premise: every document is there");

            let waiting_at = Arc::new(AtomicU64::new(u64::MAX));
            let (go, started) = std::sync::mpsc::channel();
            let before_the_pass = engine.commits();
            let client = {
                let engine = Arc::clone(&engine);
                let coll = coll.clone();
                let waiting_at = Arc::clone(&waiting_at);
                std::thread::spawn(move || {
                    let document = doc! { "_id": "client", "seen": dt(10_000_000_000_000) };
                    let counting = Arc::clone(&engine);
                    writer_seam::run_before_the_next_wait(move || {
                        waiting_at.store(counting.commits(), SeqCst);
                    });
                    started.recv().expect("premise: the pass reaches its deletes");
                    let asked = std::time::Instant::now();
                    engine.insert(&coll, document).unwrap();
                    asked.elapsed()
                })
            };
            let pass = {
                let engine = Arc::clone(&engine);
                let (coll, index) = (coll.clone(), index.clone());
                std::thread::spawn(move || {
                    crate::expiry::hooks::after_the_next_scan(move || go.send(()).unwrap());
                    engine.expire_documents(&coll, &index, 100_000).unwrap()
                })
            };
            let outcome = pass.join().unwrap();
            let total = client.join().unwrap();

            let window =
                engine.entries_for_peer(Hlc::ZERO, 100_000, crate::WalkScope::Background).unwrap();
            assert!(window.exhausted, "premise: the whole log is read");
            let of_this = |entry: &&OplogEntry| entry.collection == coll.id;
            let log: Vec<_> = window.entries.iter().filter(of_this).collect();
            let client_id = DocId::String("client".into());
            let at = log
                .iter()
                .position(|entry| entry.doc_id.as_ref() == Some(&client_id))
                .expect("premise: the client's insert is in the log");
            let ahead = log[..at].iter().filter(|e| e.kind == OpKind::Delete).count() as u64;
            let deletes = log.iter().filter(|e| e.kind == OpKind::Delete).count();
            assert_eq!(deletes, EXPIRED as usize, "premise: every delete is in the log");
            assert_eq!(outcome.deleted, EXPIRED as u64, "premise: all removed: {outcome:?}");
            assert!(!outcome.truncated, "premise: the pass was not cut short: {outcome:?}");
            assert!(engine.get(&coll, &client_id).unwrap().is_some(), "premise: the insert stands");
            let waiting = waiting_at.load(SeqCst);
            assert_ne!(waiting, u64::MAX, "premise: the insert reached its wait");
            let landed = waiting.saturating_sub(before_the_pass);
            println!(
                "MEASURED (ttl) round {round}: ahead={ahead} ahead_waiting={} insert_total_ms={}",
                ahead.saturating_sub(landed),
                total.as_millis()
            );
        }
    }

    /// The gate's rule (`gate_cell::offer`) at its edge: a release exactly one
    /// millisecond after the last hand-over that was taken is an offer, and the
    /// next period runs from it. The millisecond is written out here, and not
    /// read from the gate, because it is what ADR-151 promises.
    #[test]
    fn a_release_a_millisecond_after_the_last_hand_over_is_an_offer() {
        let before = std::time::Instant::now();
        let now = before + std::time::Duration::from_millis(1);
        let mut last = before;
        let offered = gate_cell::offer(&mut last, now);
        assert_eq!(
            offered,
            Some(before),
            "CLAIM (writer hand-over, at 1 ms, 1): the release is an offer, and gives back the \
             time of the hand-over before it"
        );
        assert_eq!(
            last, now,
            "CLAIM (writer hand-over, at 1 ms, 2): the hand-over is recorded, so that the next \
             millisecond runs from it"
        );
    }

    /// The other side of the edge: a nanosecond short of the millisecond the
    /// release is a plain one, and the period goes on running from the last
    /// hand-over, not from this release. If it ran from the release, holds
    /// shorter than a millisecond would never hand over.
    #[test]
    fn a_release_short_of_a_millisecond_after_the_last_hand_over_is_not_an_offer() {
        use std::time::{Duration, Instant};
        let before = Instant::now();
        let now = before + (Duration::from_millis(1) - Duration::from_nanos(1));
        let mut last = before;
        let offered = gate_cell::offer(&mut last, now);
        assert_eq!(
            offered, None,
            "CLAIM (writer hand-over, under 1 ms, 1): the release is not an offer"
        );
        assert_eq!(
            last, before,
            "CLAIM (writer hand-over, under 1 ms, 2): a release that is not an offer does not \
             move the time of the last hand-over"
        );
    }

    /// A clock that reads earlier than the last hand-over is a plain release
    /// and not a panic: the drop of a guard is where this runs.
    #[test]
    fn a_release_timed_before_the_last_hand_over_is_not_an_offer() {
        let now = std::time::Instant::now();
        let before = now + std::time::Duration::from_secs(1);
        let mut last = before;
        let offered = gate_cell::offer(&mut last, now);
        assert_eq!(
            offered, None,
            "CLAIM (writer hand-over, clock behind, 1): the release is not an offer"
        );
        assert_eq!(
            last, before,
            "CLAIM (writer hand-over, clock behind, 2): the time of the last hand-over has not \
             moved"
        );
    }

    /// Every way of letting go of the writer applies the gate's rule, and an
    /// offer that no thread took is not counted as a hand-over.
    ///
    /// One thread, so nobody is ever parked and no offer is ever taken. The time
    /// of the last hand-over then stays what it was when the gate was made, over
    /// a millisecond ago, and EVERY release is an offer, however quickly one
    /// follows another and however long this thread is kept off its CPU. A
    /// release that went round the rule, or an offer that was counted with
    /// nobody there to take it, leaves the two counts apart. The hundred holds
    /// with nothing between them are for the second: if offers were counted, a
    /// hundred releases inside a millisecond would make one.
    #[test]
    fn every_way_of_letting_go_of_the_writer_offers_it() {
        use std::time::Duration;
        let (engine, _dir) = engine();
        let coll = engine.create_collection("shop", "orders").unwrap();
        std::thread::sleep(Duration::from_millis(2));
        let taken_before = engine.writer_gate_acquisitions();
        let offered_before = engine.writer_gate_offers();

        for _ in 0..100 {
            drop(engine.hold_writer(WriterHolder::Write));
        }
        engine.begin_write(WriterHolder::Write).unwrap().commit().unwrap();
        engine.begin_write(WriterHolder::Write).unwrap().abort().unwrap();
        drop(engine.begin_write(WriterHolder::Write).unwrap());
        // The coalescing barrier's leader takes the writer for its own flush.
        engine.set_durability_fixed_window(Duration::from_millis(2));
        engine.insert(&coll, bson::doc! { "_id": 1 }).unwrap();
        engine.insert(&coll, bson::doc! { "_id": 2 }).unwrap();
        let flushes = engine.flush_starts.load(std::sync::atomic::Ordering::SeqCst);
        assert!(flushes >= 1, "premise: the barrier's leader took the writer: {flushes}");
        // These two let go of the writer with no hold built on it.
        assert!(engine.close_writes(Duration::from_secs(5)), "premise: the writes are closed");
        let refused = engine.insert(&coll, bson::doc! { "_id": 3 });
        assert!(matches!(refused, Err(StorageError::Stopping(_))), "premise: {refused:?}");

        let taken = engine.writer_gate_acquisitions() - taken_before;
        let offered = engine.writer_gate_offers() - offered_before;
        assert!(taken >= 108, "premise: every path above took the gate: {taken}");
        assert_eq!(
            offered, taken,
            "CLAIM (writer hand-over, every release): with no thread waiting, each release of \
             the writer is an offer, because none before it was taken"
        );
    }

    /// A waiter that is handed the writer finds the hand-over recorded, the
    /// thread that handed it over goes on at once, and a hold of two milliseconds
    /// ends in an offer.
    ///
    /// This thread holds the writer until W is asleep in the queue, and lets go.
    /// W then keeps the writer until this thread says that its release has come
    /// back. So nothing here is a race, and no time is judged: W waits 30 s for
    /// that word before it gives up.
    ///
    /// LINUX ONLY, for how W is seen to be asleep: the state in its `stat` file,
    /// seen twice, two milliseconds apart, after the seam that is directly ahead
    /// of its wait. Where that cannot be read the test prints that nothing is
    /// judged.
    #[test]
    fn a_hand_over_that_a_waiter_takes_is_recorded_and_the_releasing_thread_goes_on() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        use std::time::{Duration, Instant};

        /// What W saw while it had the writer, and as it let go of it.
        struct Took {
            release_came_back: bool,
            last: Instant,
            offers: u64,
        }

        /// Whether the thread with this `stat` file is asleep. The thread's name
        /// is in brackets and can hold anything, so the state is what follows the
        /// last of them.
        fn is_asleep(stat: &Path) -> bool {
            std::fs::read_to_string(stat).is_ok_and(|stat| {
                stat.rsplit_once(')').is_some_and(|(_, rest)| rest.trim_start().starts_with('S'))
            })
        }

        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        let hold = engine.hold_writer(WriterHolder::Bulk);
        let is_about_to_wait = Arc::new(AtomicBool::new(false));
        let (say_who, who) = std::sync::mpsc::channel();
        let (say_back, back) = std::sync::mpsc::channel::<()>();
        let waiter = {
            let engine = Arc::clone(&engine);
            let is_about_to_wait = Arc::clone(&is_about_to_wait);
            std::thread::spawn(move || {
                let _ = say_who.send(std::fs::read_link("/proc/thread-self").ok());
                writer_seam::run_before_the_next_wait(move || is_about_to_wait.store(true, SeqCst));
                let txn = engine.begin_write(WriterHolder::Write).unwrap();
                let last = txn.gate.as_ref().expect("W has the writer").last_hand_over();
                let release_came_back = back.recv_timeout(Duration::from_secs(30)).is_ok();
                std::thread::sleep(Duration::from_millis(2));
                let offers = engine.writer_gate_offers();
                drop(txn);
                Took { release_came_back, last, offers: engine.writer_gate_offers() - offers }
            })
        };

        let Some(thread) = who.recv().ok().flatten() else {
            println!(
                "NOT JUDGED (writer hand-over, taken): this system does not say whether a thread \
                 is asleep (Linux only)"
            );
            drop(hold);
            let _ = say_back.send(());
            waiter.join().unwrap();
            return;
        };
        let stat = Path::new("/proc").join(thread).join("stat");
        let limit = Instant::now() + Duration::from_secs(30);
        let mut asleep = 0;
        while asleep < 2 && Instant::now() < limit {
            std::thread::sleep(Duration::from_millis(2));
            let queued = is_about_to_wait.load(SeqCst) && is_asleep(&stat);
            asleep = if queued { asleep + 1 } else { 0 };
        }
        let released_from = Instant::now();
        drop(hold);
        let _ = say_back.send(());
        // No assert before this: W has let go of the writer, or given up.
        let took = waiter.join().expect("premise: the waiter takes the writer");

        assert_eq!(asleep, 2, "premise: the waiter was asleep in the queue before the release");
        assert!(
            took.release_came_back,
            "CLAIM (writer hand-over, taken, 1): the thread that hands the writer over goes on \
             while the waiter holds it"
        );
        assert!(
            took.last >= released_from,
            "CLAIM (writer hand-over, taken, 2): the waiter finds the hand-over it was given \
             recorded in the gate; the last one recorded is {:?} older than the release",
            released_from.duration_since(took.last)
        );
        assert_eq!(
            took.offers, 1,
            "CLAIM (writer hand-over, taken, 3): a hold of two milliseconds, begun by a \
             hand-over, ends in an offer"
        );
    }

    /// A thread that was given the writer and has let go of it again before the
    /// releasing thread looks has taken the offer all the same: the hand-over
    /// stays recorded, or there could be two in one millisecond.
    ///
    /// One thread, and the seam between a release's offer and its look: the
    /// writer is taken and let go of right there. So the order is certain, on any
    /// machine. Where nothing happens in between, the offer is not counted, and
    /// [`every_way_of_letting_go_of_the_writer_offers_it`] is that row.
    #[test]
    fn a_hand_over_that_is_already_over_when_the_releasing_thread_looks_stays_recorded() {
        let (engine, _dir) = engine();
        let engine = Arc::new(engine);
        std::thread::sleep(std::time::Duration::from_millis(2));
        let from = std::time::Instant::now();
        let hold = engine.hold_writer(WriterHolder::Write);
        let was_taken = std::rc::Rc::new(std::cell::Cell::new(false));
        {
            let engine = Arc::clone(&engine);
            let was_taken = std::rc::Rc::clone(&was_taken);
            writer_seam::run_after_the_next_offer(move || {
                was_taken.set(engine.try_raw_gate_for_test().map(drop).is_some());
            });
        }
        drop(hold);
        assert!(was_taken.get(), "premise: the writer was offered, and taken before the look");
        let gate = engine.try_raw_gate_for_test().expect("premise: the writer is free");
        let last = gate.last_hand_over();
        drop(gate);
        assert!(
            last >= from,
            "CLAIM (writer hand-over, already over): an offer that was taken stays recorded; the \
             last one recorded is {:?} older than the hold that made it",
            from.duration_since(last)
        );
    }
}

/// Whole-table clears, held to a bound on how far they grow the file.
///
/// These are growth-bound smoke tests, not detectors of redb's `retain`: on redb 4.2 and
/// later `retain` is no longer measurably worse than removing by key (see
/// `index::clear_index_entries`), and a `retain` mutant of the arrival-index clear passes
/// them, at 5,000 documents and at 200,000. They catch a clear that grows the file well
/// past one rebuild's own need, whatever the cause.
#[cfg(test)]
mod clearing {
    use bson::doc;
    use kimmy_core::Epoch;
    use redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};

    fn file(path: &std::path::Path) -> u64 {
        std::fs::metadata(path).unwrap().len()
    }

    fn assert_no_growth(before: u64, after: u64, what: &str) {
        assert!(
            after <= before + before / 4,
            "{what} grew the file from {before} to {after} bytes; a clear that grows the file \
             past a rebuild's own need is the cost index::clear_index_entries was written to avoid"
        );
    }

    #[test]
    fn rebuilding_the_arrival_index_does_not_grow_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        one_arrival_row_short(&path);
        // The file is measured **while the engine is open**: redb hands growth back within a
        // commit or two, and closing the engine commits (and can truncate the file). So the
        // figure that means something is the high-water mark of a rebuild, and what the bound
        // asks is that a further rebuild needs no more room than the earlier ones already did.
        // Those earlier rebuilds are the settling: the peak depends on where the last page of
        // the store happened to land (it alternates between two figures here), which is not
        // what this test is about, so the bound is on the largest of several.
        let mut settled = 0;
        for _ in 0..3 {
            let engine = super::Engine::open(&path).unwrap();
            settled = settled.max(file(&path));
            drop(engine);
            drop_the_last_arrival_row(&path);
        }
        let written = drop_the_last_arrival_row(&path);

        let engine = super::Engine::open(&path).unwrap();
        let during = file(&path);
        drop(engine);

        let db = redb::Database::create(&path).unwrap();
        let txn = db.begin_read().unwrap();
        let oplog = txn.open_table(crate::tables::OPLOG).unwrap().len().unwrap();
        let arrival = txn.open_table(crate::tables::OPLOG_ARRIVAL).unwrap().len().unwrap();
        let by_stamp = txn.open_table(crate::tables::OPLOG_ARRIVAL_SEQ).unwrap().len().unwrap();
        // The oplog is the neighbour: the rebuild clears the two index
        // tables whole and refills them from it, so a clear that reached it
        // too would leave all three empty and equal.
        assert_eq!(oplog, written, "the oplog the index is rebuilt from is untouched");
        assert_eq!((arrival, by_stamp), (oplog, oplog), "premise: the index was rebuilt");
        assert_no_growth(settled, during, "rebuilding the arrival index");
    }

    /// A database of 5,000 documents whose arrival index is one row short,
    /// as a database an older build appended to is. Answers how many oplog
    /// entries it holds.
    fn one_arrival_row_short(path: &std::path::Path) -> u64 {
        {
            let engine = super::Engine::open(path).unwrap();
            let t = engine.create_collection("shop", "t").unwrap();
            let docs: Vec<bson::Document> = (0..5_000i64).map(|i| doc! {"_id": i}).collect();
            engine.insert_many(&t, docs).unwrap();
        }
        drop_the_last_arrival_row(path)
    }

    /// Remove the last row of the arrival index with raw redb, as a build that did not keep
    /// it would have. Answers how many oplog entries the database holds.
    fn drop_the_last_arrival_row(path: &std::path::Path) -> u64 {
        let db = redb::Database::create(path).unwrap();
        let txn = db.begin_write().unwrap();
        let written = {
            let mut arrival = txn.open_table(crate::tables::OPLOG_ARRIVAL).unwrap();
            let last = arrival.last().unwrap().map(|(k, _)| k.value()).unwrap();
            arrival.remove(last).unwrap();
            txn.open_table(crate::tables::OPLOG).unwrap().len().unwrap()
        };
        txn.commit().unwrap();
        assert!(written > 5_000, "premise: every insert is in the oplog");
        written
    }

    #[test]
    fn an_arrival_rebuild_whose_keys_do_not_go_stops_instead_of_spinning() {
        // The repair clears the stamp half only: the positions are kept.
        {
            let table = "the arrival index by stamp";
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("kimmy.redb");
            one_arrival_row_short(&path);
            let (tx, rx) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                crate::index::clear_hooks::keep_keys_of(table);
                let _ = tx.send(super::Engine::open(&path).map(drop).map_err(|e| e.to_string()));
            });
            let outcome = rx
                .recv_timeout(std::time::Duration::from_secs(20))
                .unwrap_or_else(|_| panic!("clearing {table} never returned"));
            let err = outcome.expect_err("an open whose rebuild cannot clear reports it");
            assert!(err.contains(&format!("clearing {table}:")), "{err}");
        }
    }

    #[test]
    fn a_snapshots_grant_releases_its_marks_without_growing_the_file() {
        let (a_dir, p_dir) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let a = super::Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let path = p_dir.path().join("kimmy.redb");
        let p = super::Engine::open(&path).unwrap();
        let t = a.create_collection("shop", "t").unwrap();
        // A count that does not leave the file next to one of redb's growth steps: the
        // bound below is on growth, and a store a commit smaller or larger can sit on one.
        // redb's steps follow its first size, `MIN_DESIRED_USABLE_BYTES` in its page_manager.rs
        // (1 MiB in redb 4.5, 64 KiB, a 72 KiB file, since 4.6), and the file doubles as it grows, and the final page's own rows doubled
        // the file here at 3,000 and at 6,000 documents. 4,500 sits in the middle of the span
        // (3,500 to 5,500) that leaves it as it was.
        let docs: Vec<bson::Document> = (0..4_500i64).map(|i| doc! {"_id": i}).collect();
        a.insert_many(&t, docs).unwrap();

        let mut progress = crate::snapshot::SnapshotProgress::whole_database();
        let mut pages_applied = 0;
        loop {
            let page = a.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
            if page.next.is_some() {
                // 32 = 4 x 8, the most measured
                crate::test_pull::counted(
                    &mut pages_applied,
                    32,
                    p.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap(),
                );
                continue;
            }
            let held = p.held_len().unwrap();
            assert!(held > 1_000, "premise: the final page's grant has marks to release: {held}");
            // The neighbour: a mark from an origin the grant does not mention,
            // which it must keep. A release that cleared the whole table would
            // otherwise pass as one that released exactly what it covers.
            let stranger = kimmy_core::NodeId::from_bytes([7; 16]);
            let kept = crate::codec::oplog_key(&kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(1_000, 0),
                stranger,
                Epoch::ZERO,
            ));
            {
                let txn = p.db().begin_write().unwrap();
                txn.open_table(crate::tables::OPLOG_HELD)
                    .unwrap()
                    .insert(kept.as_slice(), ())
                    .unwrap();
                txn.commit().unwrap();
            }
            let before = file(&path);
            p.apply_snapshot_page(a.node_id(), &mut progress, &page).unwrap();
            assert_eq!(
                p.held_len().unwrap(),
                1,
                "the grant released every mark it covers, and kept the one it does not"
            );
            assert_no_growth(before, file(&path), "the final page's release");
            break;
        }
    }
}

/// What an open says when redb repairs the store: a `WARN` line naming whether
/// the repair rolled back the latest commit, and `Engine::repairs_at_open`, which
/// `/metrics` reads (ADR-204).
#[cfg(test)]
mod repairs_at_open {
    use std::path::{Path, PathBuf};

    use super::{Engine, RepairsAtOpen};
    use crate::log_capture::logged;

    const LATEST: &str = "latest-marker-9876543210-zyxwvutsrqponmlkjihgfedcba-end";

    /// Open the store at `path`, and return what the open logged with the
    /// engine's repairs and whether document `b` survived.
    fn open_logged(path: &Path) -> (String, RepairsAtOpen, bool) {
        let (engine, logs) = logged(|| Engine::open(path).unwrap());
        let c = engine.get_collection("shop", "orders").unwrap();
        let b = engine.get(&c, &kimmy_core::DocId::String("b".into())).unwrap().is_some();
        (logs, engine.repairs_at_open(), b)
    }

    fn fill(engine: &Engine) {
        let c = engine.create_collection("shop", "orders").unwrap();
        let docs = (0..300).map(|i| bson::doc! { "_id": format!("d{i}"), "n": i }).collect();
        engine.insert_many(&c, docs).unwrap();
        engine.insert(&c, bson::doc! { "_id": "b", "v": LATEST }).unwrap();
    }

    /// A copy of a store taken while an engine had it open.
    fn an_unclean_store() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let live = dir.path().join("live.redb");
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&live).unwrap();
        fill(&engine);
        std::fs::copy(&live, &path).unwrap();
        std::fs::copy(crate::format::sidecar_path(&live), crate::format::sidecar_path(&path))
            .unwrap();
        drop(engine);
        (dir, path)
    }

    #[test]
    fn a_clean_store_and_a_new_one_open_with_no_repair() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = Engine::open(&path).unwrap();
        assert_eq!(engine.repairs_at_open(), RepairsAtOpen::default(), "a new store");
        fill(&engine);
        drop(engine);
        let (logs, repairs, _) = open_logged(&path);
        assert_eq!(repairs, RepairsAtOpen::default());
        assert!(!logs.contains("repaired"), "{logs}");
    }

    #[test]
    fn a_repair_that_keeps_every_commit_says_so() {
        let (_dir, path) = an_unclean_store();
        let (logs, repairs, b) = open_logged(&path);
        assert_eq!(repairs, RepairsAtOpen { kept: 1, rolled_back: 0 });
        let line = logs
            .lines()
            .find(|l| l.contains("database repaired after an unclean stop"))
            .unwrap_or_else(|| panic!("no repair line: {logs}"));
        assert!(line.contains("WARN") && line.contains("rolled_back=false"), "{line}");
        assert!(b, "the latest commit was kept");
    }

    /// The latest commit damaged, on a store that was not closed: redb's open
    /// rolls it back, which used to be silent.
    #[test]
    fn a_repair_that_rolls_back_the_latest_commit_says_so() {
        let (_dir, path) = an_unclean_store();
        let mut bytes = std::fs::read(&path).unwrap();
        let at: Vec<usize> = bytes
            .windows(LATEST.len())
            .enumerate()
            .filter(|(_, w)| *w == LATEST.as_bytes())
            .map(|(i, _)| i)
            .collect();
        assert!(!at.is_empty());
        for i in at {
            bytes[i + 16] ^= 1;
        }
        std::fs::write(&path, &bytes).unwrap();
        let (logs, repairs, b) = open_logged(&path);
        assert_eq!(repairs, RepairsAtOpen { kept: 0, rolled_back: 1 });
        let line = logs
            .lines()
            .find(|l| l.contains("database repaired after an unclean stop"))
            .unwrap_or_else(|| panic!("no repair line: {logs}"));
        assert!(line.contains("WARN") && line.contains("rolled_back=true"), "{line}");
        assert!(line.contains("rolling back its latest commit"), "{line}");
        assert!(!b, "the rolled-back commit's document is gone");
    }
}
