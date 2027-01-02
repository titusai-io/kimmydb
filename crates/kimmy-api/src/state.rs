//! Shared server state and the authenticated-principal extractor.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use axum::extract::{ConnectInfo, FromRequestParts};
use axum::http::request::Parts;
use kimmy_auth::{Action, Principal, TokenIssuer, UserStore};
use kimmy_storage::Engine;
use kimmy_vector::IndexCache;
use tracing::warn;

use crate::error::ApiError;
use crate::ratelimit::RateLimits;
use crate::request_memory::LoggedIn;

/// What confirming a schema change on the cluster's live members found
/// (ADR-140): who applied it or already held it, who could not apply it and
/// skipped it, and who did not answer before the deadline.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DdlConfirmation {
    /// Members that applied the change, or already held it.
    pub confirmed: Vec<kimmy_core::NodeId>,
    /// Members that could not apply the change and skipped it — counted in
    /// their `kimmy_sync_ddl_refused_total` — or that do not hold the
    /// collection it names.
    pub refused: Vec<kimmy_core::NodeId>,
    /// Members that did not answer before the deadline, or that were too far
    /// behind for one push to reach (ADR-143), and why. Each will receive the
    /// change through anti-entropy; the response cannot say when.
    pub pending: Vec<(kimmy_core::NodeId, String)>,
}

/// How this node confirms a schema change on its live members: handed an
/// entry it just minted, pushes it to each member and reports what became
/// of it. Installed by the daemon once clustering is up, since only it holds
/// the member set and the cluster secret; a node with no confirmer says
/// nothing about its peers rather than something false.
///
/// The second argument caps how long it may wait for the members, when the
/// request has a deadline: whatever it has not heard by then it reports as
/// pending, so a change that has already committed is never answered as a
/// request the node abandoned.
///
/// **Given a cap of zero, the future must be ready when first polled**, with
/// every member it has not heard from pending: there is no time left to wait,
/// and the caller polls it once and never awaits it. An `.await` of anything
/// at that point can return pending, and the request's deadline, already
/// passed, then answers the committed change "abandoned".
pub type DdlConfirmer = Arc<
    dyn Fn(
            kimmy_core::OplogEntry,
            Option<std::time::Duration>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = DdlConfirmation> + Send>>
        + Send
        + Sync,
>;

pub struct AppState {
    pub engine: Arc<Engine>,
    pub users: UserStore,
    pub tokens: TokenIssuer,
    /// Approximate vector indexes, built lazily and shared across requests.
    /// Held here rather than rebuilt per query — a graph is O(n log n) to
    /// construct, which would cost more than the exact scan it replaces.
    pub vectors: IndexCache,
    /// When set, every request runs as a superuser. Guarded at startup so it
    /// cannot combine with a non-loopback bind.
    pub insecure_no_auth: bool,
    /// Per-caller budgets. Held in shared state rather than per-connection
    /// because a limit that resets when a client reconnects is not a limit.
    pub limits: RateLimits,
    /// Process counters behind `/metrics`.
    pub metrics: crate::metrics::Metrics,
    /// Where a webhook may be pointed. Held in state rather than read per
    /// request so the policy cannot differ between two calls.
    pub egress: crate::egress::EgressPolicy,
    /// What an embedding provider may be handed and where it may be sent
    /// (ADR-115). Consulted when a collection's vector configuration is
    /// accepted and again when a search embeds a query; the worker holds the
    /// same policy for the documents.
    pub providers: kimmy_vector::ProviderPolicy,
    /// What a summary LLM provider may be handed and where it may be sent
    /// (ADR-290). Consulted at `POST .../summary` configure time and again by
    /// the summary worker before each outbound call.
    pub summary_policy: kimmy_summary::SummaryPolicy,
    /// Whether a token is still good beyond its signature: the user still
    /// exists, is still enabled, and has not had its tokens invalidated.
    /// Cached, and kept honest by an oplog consumer (ADR-052).
    pub sessions: crate::sessions::Sessions,
    /// Bounded, sharded short-TTL cache of cryptographically verified JWT
    /// principals, keyed by `SHA-256(token)` and the active OIDC JWKS
    /// generation (ADR-296). Session checks, federated role resolution, and
    /// per-principal rate limiting still run on every request.
    pub token_cache: crate::token_cache::VerifiedTokenCache,
    /// The live member set, once clustering has started.
    ///
    /// Set late rather than passed in, because the router is built before the
    /// cluster task exists. A `OnceLock` rather than a lock that can be
    /// rewritten: there is one member set for the life of the process, and
    /// making that expressible is worth more than the flexibility.
    ///
    /// **It holds peers, never this node.** Anything derived from it has to
    /// add `me` explicitly — the omission that silently undelivered every
    /// clustered webhook (ADR-051).
    pub(crate) members: std::sync::OnceLock<kimmy_cluster::Members>,
    /// How a schema change minted here is confirmed on the live members
    /// before its request answers (ADR-140). Set late, like `members`, and
    /// for the same reason; `None` on a node that is not clustered.
    pub(crate) ddl_confirm: std::sync::OnceLock<DdlConfirmer>,
    /// The catching-up marker (ADR-202), when clustering is on: read by the gate
    /// over every route but four, by the response header, `/v1/topology` and
    /// `kimmy_catching_up`, and by the owner work that must not run while it is
    /// set. Set late, like `members`, and for the same reason.
    pub(crate) catch_up: std::sync::OnceLock<std::sync::Arc<kimmy_cluster::catchup::CatchUp>>,
    /// The external identity provider, when one is configured.
    ///
    /// Set late for the same reason `members` is: the router is built before
    /// the task that keeps the key set fresh exists. A `OnceLock` because
    /// there is one issuer for the life of the process (ADR-064) — federation
    /// is not something a running node starts or stops doing.
    pub(crate) federation: std::sync::OnceLock<Arc<crate::federation::Federation>>,
    /// Peers the replication loop has reported as trailing this node by more
    /// than tombstone retention (ADR-085), for `/v1/topology`.
    pub(crate) stale_peers:
        parking_lot::Mutex<std::collections::BTreeMap<kimmy_core::NodeId, StalePeer>>,
    /// What each keeping webhook subscription this member delivers is waiting for (N1's wait): the nodes it lacks
    /// writes of and since when, by subscription id. Read by the subscription's status in the API. In memory: a wait
    /// is this member's, now, and a restart judges it again at its first pass.
    pub(crate) webhook_waits:
        parking_lot::Mutex<std::collections::BTreeMap<String, crate::dispatch::Wait>>,
    /// Each webhook subscription this member delivers whose receiver it cannot reach now: since when, the last answer,
    /// and what it owes, by subscription id. Written on a failed delivery, cleared when one lands or is answered. Read
    /// by the subscription's status in the API (`unreachable`). In memory, as `webhook_waits` is.
    pub(crate) webhook_unreachable:
        parking_lot::Mutex<std::collections::BTreeMap<String, crate::dispatch::Unreachable>>,
    /// Each webhook subscription this member delivers whose drop `invalidate` waits for a change held above the cap
    /// (hold (a)): the change, and since when, by subscription id. Cleared by a pass in which no change the `invalidate`
    /// waits for stands above the cap (no drop owed included), where this member does not own the subscription, and
    /// where the subscription is gone. Read by the subscription's status in the API (`dropNoticeHeld`). In memory, as
    /// `webhook_waits` is.
    pub(crate) webhook_drop_holds:
        parking_lot::Mutex<std::collections::BTreeMap<String, crate::dispatch::DropHold>>,
    /// The place that an `EventsNotRetained` event to a receiver with no token stands for, by subscription id, from the
    /// pass that first planned the event until a delivery is accepted and recorded
    /// ([`crate::dispatch::ReadAgainPlace`]). Cleared too where this member does not own the subscription, and where the
    /// subscription is gone. In memory: after a restart the first pass takes a new place, so the event has a new id
    /// wherever something landed meanwhile, and the receiver reads once more.
    pub(crate) webhook_read_again_places:
        parking_lot::Mutex<std::collections::BTreeMap<String, crate::dispatch::ReadAgainPlace>>,
    /// Where a local token may be minted from (ADR-100).
    ///
    /// A `OnceLock` like `federation`, and for the same reason: there is one
    /// answer for the life of the process, and a mode that could be flipped
    /// while serving would be one more thing a request could race. Unset reads
    /// as [`LocalLogin::Always`], which is exactly the behaviour that shipped.
    pub(crate) local_login: std::sync::OnceLock<crate::local_login::LocalLogin>,
    /// Whether expiry is switched off here (`storage.ttl_interval_secs = 0`),
    /// for `kimmy_ttl_collections`: without clustering there is no block to say
    /// it (ADR-201). Unset reads as on.
    pub(crate) expiry_off: std::sync::OnceLock<bool>,
    /// Whether the summary worker is switched off here (`summary.worker_enabled = false`
    /// or `--disable-summary-worker`), for `/summary/status` ownership reporting (ADR-290).
    pub(crate) summaries_off: std::sync::OnceLock<bool>,
    /// Whether the majority-visibility spend guard is enabled (`summary.require_majority`),
    /// defaulting to `true` when unset (ADR-290).
    pub(crate) summary_require_majority: std::sync::OnceLock<bool>,
    /// Operator-configured `cluster.expected_members` for majority-visibility checks (ADR-290).
    pub(crate) expected_members: std::sync::OnceLock<Option<usize>>,
    /// The webhook margin check's finding: set once at startup where the margin is at least the
    /// oplog retention ([`crate::dispatch::Limits::margin_warning`]), and shown in this node's own topology entry as
    /// `webhookMarginWarning`. Unset: no warning, and no field.
    pub(crate) webhook_margin_warning: std::sync::OnceLock<serde_json::Value>,
    /// What an aggregation may hold: the per-request limit and the node's pool
    /// (ADR-269). Set once at startup from `aggregate.memory_limit_bytes` and
    /// `aggregate.memory_pool_bytes`; unset reads as the defaults.
    pub(crate) aggregate_memory: std::sync::OnceLock<crate::limits::AggregateMemory>,
    /// What the bodies of requests may take together once they are parsed (ADR-319). Set once at
    /// startup from the memory the process runs under; unset reads as the default.
    pub(crate) request_memory: std::sync::OnceLock<Arc<crate::request_memory::RequestMemory>>,
    /// What the filters that are kept may take, those of change streams and of webhooks
    /// ([`crate::filter_memory`]).
    pub(crate) filter_memory: std::sync::OnceLock<Arc<crate::filter_memory::FilterMemory>>,
    /// Held from the count of the registered webhooks' filters to the commit of another large one,
    /// so that two registered at one time are not both let in where there is room for one.
    pub(crate) webhook_filters_lock: tokio::sync::Mutex<()>,
    /// What the pages of documents of all `find`s may take together (ADR-322).
    pub(crate) page_memory: std::sync::OnceLock<crate::limits::PageMemory>,
    /// What a replacing `$out` is given to bind its stage in, in place of what its request has left, for the tests that need a
    /// request whose time is short or long next to the bind's own look at the clock. Unset in a running node.
    pub(crate) out_stage_budget: parking_lot::Mutex<Option<std::time::Duration>>,
    /// Per-collection cap on active semantic subscriptions (WebSocket semantic watches + registered
    /// semantic webhooks). Set once at startup from `vector.max_semantic_subscriptions`; unset
    /// reads as [`crate::semantic::DEFAULT_MAX_SEMANTIC_SUBSCRIPTIONS`].
    pub(crate) max_semantic_subscriptions: std::sync::OnceLock<usize>,
    /// Active WebSocket semantic watch counts per `(db, collection)`, maintained via RAII guards.
    pub(crate) semantic_watches:
        parking_lot::Mutex<std::collections::HashMap<(String, String), usize>>,
    /// Serializes semantic subscription cap checks with their corresponding commit/slot acquisition
    /// across `POST /webhooks`, `PATCH /webhooks/{id}`, and WebSocket semantic `watch` handshakes.
    /// Never held across `.await`.
    pub(crate) semantic_cap_lock: parking_lot::Mutex<()>,
    /// Bounds concurrent blocking storage scans (`find`, `count`) so bursts of
    /// multi-client scan requests queue asynchronously instead of spawning
    /// unbounded `block_in_place` threads (ADR-293). Point lookups (`IdLookup`),
    /// O(1) `live_count`, and bounded inline covered exact-key `find` queries
    /// bypass this semaphore.
    pub walk_permits: Arc<tokio::sync::Semaphore>,
}

/// A peer that has been away longer than tombstone retention.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StalePeer {
    /// When this node first noticed, in milliseconds since the epoch.
    pub since_ms: u64,
    /// How far the peer trailed at the last round, in milliseconds.
    pub behind_ms: u64,
}

impl AppState {
    /// What the replication loop learned about a peer this round: `Some`
    /// with how far it trails when that exceeds tombstone retention, `None`
    /// when it is within the window. The first report starts the clock;
    /// later ones only refresh the distance, so `since` says how long the
    /// condition has held rather than when it was last seen.
    pub fn report_peer_staleness(&self, node: kimmy_core::NodeId, behind_ms: Option<u64>) {
        let mut stale = self.stale_peers.lock();
        match behind_ms {
            Some(behind_ms) => {
                let since_ms =
                    stale.get(&node).map_or_else(kimmy_storage::physical_now_ms, |s| s.since_ms);
                stale.insert(node, StalePeer { since_ms, behind_ms });
            }
            None => {
                stale.remove(&node);
            }
        }
    }

    /// The stale-rejoiner record for a peer, if it has one.
    pub fn stale_peer(&self, node: kimmy_core::NodeId) -> Option<StalePeer> {
        self.stale_peers.lock().get(&node).copied()
    }

    /// Hand the state the catching-up marker. Called once; a second call is
    /// ignored.
    pub fn set_catch_up(&self, catch_up: std::sync::Arc<kimmy_cluster::catchup::CatchUp>) {
        let _ = self.catch_up.set(catch_up);
    }

    /// The catching-up marker, if this node has one.
    pub fn catch_up(&self) -> Option<&std::sync::Arc<kimmy_cluster::catchup::CatchUp>> {
        self.catch_up.get()
    }

    /// Hand the state the live member set. Called once, after the cluster
    /// starts; a second call is ignored.
    pub fn set_members(&self, members: kimmy_cluster::Members) {
        let _ = self.members.set(members);
    }

    /// What the engine and the vector cache report right now: the block
    /// `/metrics` renders ahead of the process counters, and the one the
    /// OTLP bridge exports beside them (ADR-142). A fresh reading per
    /// caller, so neither surface reports a window the other measured.
    ///
    /// Counts, never names: exposing collection names here would leak the
    /// schema to anything that can reach the metrics port.
    pub fn storage_readings(&self) -> Result<crate::metrics::StorageReadings, ApiError> {
        let databases = self.engine.list_databases()?;
        let mut collections = 0u64;
        for db in &databases {
            collections += self.engine.list_collections(&db.name)?.len() as u64;
        }
        // The kernel's figure for the whole process, beside the two byte
        // gauges that each bound one part of it (ADR-147). Read here, per
        // scrape and per export, for the same reason the engine's numbers
        // are: a gauge that lags is a gauge an alert fires late on.
        let memory = crate::metrics::ProcessMemory::read();
        let subscriptions = crate::dispatch::subscription_counts(self)?;
        // Read from what the member last measured, never measured here: the age is this member's clock past the earliest deadline
        // held, so it still rises between two measures.
        let unbound_stages = self.engine.unbound_stages_summary();
        Ok(crate::metrics::StorageReadings {
            databases: databases.len() as u64,
            collections,
            // Surfaced here, not only on a change stream, so the condition is
            // visible without anyone having been subscribed when it happened.
            unique_violations: self.engine.unique_violations(),
            // redb has a single writer and every commit is a durable write to
            // the log, so this over the request count is what a write costs.
            commits: self.engine.commits(),
            // The appends to the log and the checkpoints. Under `coalesced` the
            // writes that shared an append are the win (ADR-295).
            fsyncs: self.engine.fsyncs(),
            commits_grouped: self.engine.grouped_commits(),
            storage_bytes: self.engine.storage_bytes(),
            commit_log: self.engine.commit_log_reading(),
            // What an open that walks would read, and what the last walk that
            // verified the vector did read (ADR-173's addendum of 2026-09-26).
            // A count from the table's root and one `get`.
            oplog_entries: self.engine.oplog_entries()?,
            // The origins (node, epoch) the member's own vector names: a restore
            // adds one. Read here, per scrape and per export, as the rest are.
            epoch_origins: self.engine.version_vector()?.len() as u64,
            oplog_verified: self.engine.version_vector_verified()?.unwrap_or_default(),
            // Fixed at the open: whether redb repaired the store, and how
            // (ADR-204).
            store_repairs: self.engine.repairs_at_open(),
            // redb's own counters for the cache `storage.cache_bytes` bounds:
            // what it holds now, and how it has been doing since open. Only
            // in a build that has them; the render then omits the series.
            #[cfg(feature = "storage-cache-metrics")]
            storage_cache: self.engine.cache_reading(),
            #[cfg(not(feature = "storage-cache-metrics"))]
            storage_cache: kimmy_storage::CacheReading::default(),
            // An estimate from node count and width, not a heap measurement;
            // what the budget evicts against, so the two agree by construction.
            vector_index_cache_bytes: self.vectors.resident_bytes(),
            // How large the two may grow, read from the store and the cache themselves and not from the configuration, so
            // that they say what is in force (ADR-316).
            storage_cache_max_bytes: self.engine.cache_max_bytes(),
            vector_index_cache_max_bytes: self.vectors.max_bytes(),
            vector_graphs_stale: self.vectors.stale_graphs(),
            vector_graph_builds_pending: self.vectors.builds_pending(),
            vector_graph_unreached_sample: self.vectors.unreached_sample(),
            process_resident_bytes: memory.resident_bytes,
            process_resident_peak_bytes: memory.peak_resident_bytes,
            index_unkeyed: self.engine.unkeyed_writes(),
            index_unkeyed_refusals: self.engine.unkeyed_refusals(),
            sync_ddl_relogged: self.engine.ddl_relogged(),
            sync_horizon_state_held: self.engine.state_held_refusals(),
            sync_unsendable: self.engine.unsendable(),
            // What a write costs *before* it starts (ADR-151): the wait for
            // the single writer, which no latency figure separates from the
            // work, and the two summaries of it an alert can be written on.
            writer_wait: self.engine.writer_wait(),
            writer_wait_timeouts: self.engine.writer_wait_timeouts(),
            writer_hold_max_us: u64::try_from(self.engine.writer_hold_max().as_micros())
                .unwrap_or(u64::MAX),
            // And what it cost *while* it ran, by what was running
            // (ADR-159): the maximum above is one number about one moment,
            // and says nothing about which path an operator should go and
            // look at.
            writer_hold: self.engine.writer_hold(),
            // What those holds were made of (ADR-176). Not read atomically
            // with the histogram: a scrape can catch a hold in one and not yet
            // the other, which the next scrape evens out.
            writer_hold_decomposition: self.engine.writer_hold_decomposition(),
            // What serving peers' windows has cost this node (ADR-176).
            serve: self.engine.serve_cost(),
            // Whether /violations reads its table, and what it has cost to make
            // it so (ADR-200).
            violations: self.engine.violations_snapshot(),
            validation_warnings: self.engine.validation_totals().0,
            validation_refusals: self.engine.validation_totals().1,
            validators_unparseable: self.engine.validators_unparseable(),
            // What aggregations hold and were refused, from the pool the requests draw on
            // (ADR-269).
            aggregate_limit_refusals: self.aggregate_memory().pool().limit_refusals(),
            aggregate_pool_refusals: self.aggregate_memory().pool().pool_refusals(),
            aggregate_pool_used_bytes: self.aggregate_memory().pool().used() as u64,
            // What the bodies of requests hold, and those that were refused (ADR-319).
            request_body_refusals: self.request_memory().refusals(),
            request_body_held_bytes: self.request_memory().held() as u64,
            // What the pages of documents hold, who found no room beside them, and which of them
            // lost theirs (ADR-322).
            page_memory_refusals: self.page_memory().pool().pool_refusals(),
            page_memory_held_bytes: self.page_memory().pool().used() as u64,
            page_memory_taken_back: self.page_memory().taken_back(),
            // Entries held as state that a window released (ADR-169's
            // addendum), counted by the engine on commit so a pulled and a
            // pushed window land on the same series.
            held_marks_released: self.engine.held_marks_released(),
            // Whether this member holds anything as state now, which the
            // release counter above cannot say: it moves only when a mark
            // goes (ADR-160, ADR-172).
            held_marks: self.engine.held_marks()?,
            // What U1 refused, by origin (a monotonic count the engine keeps, capped at 64 labels).
            clock_refusals: self.engine.clock_refusals(),
            // The bindings that stopped a batch for the want of their stage's creation, by origin (ADR-272).
            register_waiting: self.engine.register_waiting_for_stage(),
            register_resolve_fallbacks: self.engine.register_resolve_fallbacks(),
            snapshot_join_restarts: self.engine.snapshot_join_restarts(),
            snapshot_listed_stages_left: self.engine.snapshot_listed_stages_left(),
            vector_source_refusals: self.engine.vector_source_refusals(),
            vector_client_vectors_removed: self.engine.client_vectors_removed(),
            // The vector records held aside now, and what became of those held since start.
            vector_rows_aside: self.engine.vector_rows_aside(),
            vector_aside: self.engine.vector_aside_counts(),
            vector_aside_unreadable: self.engine.vector_aside_unreadable(),
            register_life_burials: self.engine.register_life_burials(),
            register_hidden_creations: self.engine.register_hidden_creations(),
            sync_reserved_names_refused: self.engine.sync_reserved_names_refused(),
            // How far this member's own clock leads its physical clock, and how long a peer still refuses its entries for
            // theirs, in whole seconds rounded up (U1's guard on schema changes reads the same two).
            clock_hlc_lead_seconds: self.engine.clock_lead_ms().div_ceil(1000),
            own_stamps_refused_seconds: self.engine.own_stamps_refused_for_ms().div_ceil(1000),
            // What the cap and the limits of the loss records dropped, by reason (a counter the engine keeps).
            loss_records_refused: self.engine.loss_records_refused(),
            conflicts_resolved: self.engine.conflicts_resolved(),
            // Swaps, and the burials and loss records of swaps, this member's own commits made (ADR-272)
            out_swaps: self.engine.out_swaps(),
            out_buried: self.engine.out_buried(),
            register_compacted: self.engine.register_compacted(),
            out_loss_records: self.engine.out_loss_records(),
            out_loss_dropped: self.engine.out_loss_dropped(),
            out_vector_config_discarded: self.engine.out_vector_config_discarded(),
            append_only_replicated_mutations: self.engine.append_only_replicated_mutations(),
            out_target_changed: self.engine.out_target_changed(),
            out_unbound_stages: unbound_stages.count,
            out_oldest_unbound_stage_age_seconds: unbound_stages.oldest_age_secs,
            out_unbound_stage_bytes: unbound_stages.total_bytes,
            register_state_skipped_busy: self.engine.state_skipped_busy(),
            snapshot_documents_skipped: self.engine.snapshot_documents_skipped(),
            snapshot_register_carry_bytes: self.engine.snapshot_register_carry_bytes(),
            snapshot_pull_ages_ms: {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64);
                kimmy_cluster::register_repair::held_whole_pull_ages_secs(&self.engine, now_ms)?
                    .into_iter()
                    .map(|(peer, secs)| (peer.to_string(), (secs * 1000.0).round() as u64))
                    .collect()
            },
            // Read here rather than set by the dispatcher (ADR-187): live
            // state needs no writer, so it cannot be left unwritten, frozen
            // or late. A registry that cannot be read fails the scrape.
            webhook_active: subscriptions.active,
            webhook_unreadable: subscriptions.unreadable,
            webhook_waiting: subscriptions.waiting,
            webhook_unreachable: subscriptions.unreachable,
            durable_cursor_lag_ms: crate::durable_cursors::max_cursor_lag_ms(self)?,
            // Counted by address rather than node id, so the gauge keeps
            // meaning "membership entries" even during the moment a moved
            // node is known at two addresses. 0 with clustering off.
            cluster_members: self.members().map_or(0, |m| m.snapshot().len() as u64),
            // How this member sees its peers by what they last said about
            // themselves, and the peers a yielding class waits on (ADR-201).
            ownership: {
                let mut reading = self.members().map_or_else(Default::default, |m| {
                    crate::metrics::OwnershipReading {
                        peers: m.peer_state_counts(),
                        unconfirmed: kimmy_cluster::OwnerClass::ALL
                            .map(|class| m.unconfirmed_peers(class).len() as u64),
                        ..Default::default()
                    }
                });
                // The TTL collections this member holds an index on, by how
                // their expiry stands from here (ADR-201), read from the
                // registry, one row per collection; with or without clustering,
                // since a lone member with expiry off expires none of them. A
                // registry that cannot be read fails the scrape, as the webhook
                // gauges' does: a zero here would say nothing is unowned.
                reading.ttl_collections =
                    self.ttl_owners().ttl_view(&self.engine.all_collections()?).counts;
                if let Some(wait) = self.spent_lives_wait() {
                    let of = |why| wait.nodes.values().filter(|w| **w == why).count() as u64;
                    let [older, knows, not_heard, never_met] = kimmy_cluster::WaitsFor::ALL.map(of);
                    reading.spent_lives_waits =
                        [older, knows, not_heard, never_met, u64::from(wait.unnamed)];
                }
                // Counted as blocks arrive, whether or not membership is up.
                reading.undecodable = kimmy_cluster::facts_undecodable_total();
                // One-hot over this member's state: a halt before anything else, as readiness
                // says it (ADR-274), then the guard's hold and the marker's state; `none` on a
                // node with none of them.
                reading.catching_up = if self.engine.halted().is_some() {
                    kimmy_cluster::catchup::slot_of(kimmy_cluster::catchup::HALTED_LABEL)
                } else {
                    self.catch_up().map_or(0, |c| c.state_slot(std::time::Instant::now()))
                };
                // What the yield evaluator last decided (ADR-213).
                if let Some(handle) = self.metrics.yield_handle() {
                    reading.evaluator = handle.reading();
                }
                reading
            },
        })
    }

    /// Give every replacing `$out` this much time to bind its stage, whatever its request has left; `None` puts the request's own
    /// time back. For the tests of how a stage's deadline and a request's deadline meet.
    pub fn set_out_stage_budget_for_tests(&self, budget: Option<std::time::Duration>) {
        *self.out_stage_budget.lock() = budget;
    }

    /// Install the schema-change confirmer, once, when clustering is up.
    pub fn set_ddl_confirmer(&self, confirmer: DdlConfirmer) {
        let _ = self.ddl_confirm.set(confirmer);
    }

    /// The schema-change confirmer, if this node has peers to confirm on.
    pub fn ddl_confirmer(&self) -> Option<&DdlConfirmer> {
        self.ddl_confirm.get()
    }

    /// For whom this member waits before it drops the spent lives of merge states (ADR-321); `None` once it drops them.
    /// Where nothing makes the answer (membership is off, or a restore is held by its guard) it keeps them, and can name
    /// nobody.
    pub fn spent_lives_wait(&self) -> Option<kimmy_cluster::SpentLivesWait> {
        match self.members().and_then(|members| members.spent_lives_wait()) {
            Some(wait) => (!wait.dropped).then_some(wait),
            None => (!self.engine.drops_spent_lives())
                .then(|| kimmy_cluster::SpentLivesWait { unnamed: true, ..Default::default() }),
        }
    }

    /// The live member set, if this node is clustered.
    ///
    /// Reading it is safe **because every member is authenticated** — every
    /// membership datagram carries an HMAC over `cluster_secret`, verified
    /// before foca sees it (ADR-053). That invariant now protects more than
    /// webhook ownership: an unauthenticated peer in this set would be
    /// advertised to clients as a node to send credentials to.
    pub fn members(&self) -> Option<&kimmy_cluster::Members> {
        self.members.get()
    }

    /// Hand the state the external identity provider. Called once, at startup;
    /// a second call is ignored.
    pub fn set_federation(&self, federation: Arc<crate::federation::Federation>) {
        let _ = self.federation.set(federation);
    }

    /// The external identity provider, if this node federates with one.
    pub fn federation(&self) -> Option<&Arc<crate::federation::Federation>> {
        self.federation.get()
    }

    /// Say whether expiry is switched off here. Called once, at startup; a
    /// second call is ignored.
    pub fn set_expiry_off(&self, off: bool) {
        let _ = self.expiry_off.set(off);
    }

    /// Record the webhook margin check's finding. Called once, at startup; a second call is ignored.
    pub fn set_webhook_margin_warning(&self, warning: serde_json::Value) {
        let _ = self.webhook_margin_warning.set(warning);
    }

    /// Choose what aggregations may hold (ADR-269). Called once, at startup; a second
    /// call is ignored.
    pub fn set_aggregate_memory(&self, memory: crate::limits::AggregateMemory) {
        let _ = self.aggregate_memory.set(memory);
    }

    /// What aggregations may hold: the configured limit and pool, or the defaults.
    pub fn aggregate_memory(&self) -> &crate::limits::AggregateMemory {
        self.aggregate_memory.get_or_init(Default::default)
    }

    /// Choose what the bodies of requests may take together (ADR-319). Called once, at startup; a
    /// second call is ignored.
    pub fn set_request_memory(&self, bytes: usize) {
        let _ = self.request_memory.set(Arc::new(crate::request_memory::RequestMemory::new(bytes)));
    }

    /// The account the bodies of requests are taken from.
    pub fn request_memory(&self) -> &Arc<crate::request_memory::RequestMemory> {
        self.request_memory.get_or_init(Default::default)
    }

    /// Choose the share of the memory that the filters of change streams and webhooks have
    /// ([`crate::filter_memory`]). Called once, at startup; a second call is ignored.
    pub fn set_filter_memory(&self, bytes: usize) {
        let _ = self.filter_memory.set(Arc::new(crate::filter_memory::FilterMemory::new(bytes)));
    }

    /// The account the filters of change streams are taken from, and the bound of those of webhooks.
    pub fn filter_memory(&self) -> &Arc<crate::filter_memory::FilterMemory> {
        self.filter_memory.get_or_init(Default::default)
    }

    /// Choose what the pages of documents may take together, and what a write may take `beside` them
    /// before it needs room in the same account (ADR-322). Called once, at startup; a second call is
    /// ignored.
    pub fn set_page_memory(&self, bytes: usize, beside: usize) {
        let memory = crate::limits::PageMemory::new(bytes, beside);
        if self.page_memory.set(memory.clone()).is_ok() {
            self.engine.set_room_of_large_writes(move |bytes| memory.room_of_a_write(bytes));
        }
    }

    /// The account the pages of documents and the room of a large write are taken from.
    pub fn page_memory(&self) -> &crate::limits::PageMemory {
        self.page_memory.get_or_init(Default::default)
    }

    /// The limits of one aggregation request, with a fresh memory budget that draws on
    /// the node's pool (ADR-269).
    pub fn aggregate_limits(&self) -> kimmy_query::aggregate::Limits {
        self.aggregate_memory().limits()
    }

    /// Set the per-collection semantic subscription cap (`vector.max_semantic_subscriptions`).
    /// Called once at startup; a second call is ignored.
    pub fn set_max_semantic_subscriptions(&self, cap: usize) {
        let _ = self.max_semantic_subscriptions.set(cap);
    }

    /// Maximum active semantic subscriptions allowed per collection.
    pub fn max_semantic_subscriptions(&self) -> usize {
        self.max_semantic_subscriptions
            .get()
            .copied()
            .unwrap_or(crate::semantic::DEFAULT_MAX_SEMANTIC_SUBSCRIPTIONS)
    }

    /// Who may expire what, from here: the live members and what they said,
    /// and whether expiry is off on this member (ADR-201).
    pub fn ttl_owners(&self) -> crate::ownership::Owners {
        crate::ownership::Owners::over(self.engine.node_id(), self.members().cloned())
            .with_expiry_off(self.expiry_off.get().copied().unwrap_or(false))
            .gated_by(self.catch_up().cloned())
    }

    /// Record whether the summary worker is switched off on this member (ADR-290).
    pub fn set_summaries_off(&self, off: bool) {
        let _ = self.summaries_off.set(off);
    }

    /// Record the majority-visibility spend guard settings (`summary.require_majority` and
    /// `cluster.expected_members`) for `/summary/status` reporting (ADR-290).
    pub fn set_summary_majority(&self, require_majority: bool, expected_members: Option<usize>) {
        let _ = self.summary_require_majority.set(require_majority);
        let _ = self.expected_members.set(expected_members);
    }

    /// Whether outbound summary LLM calls on this member are currently paused by the
    /// majority-visibility spend guard (ADR-290 §3.2).
    pub fn summary_majority_blocked(&self) -> bool {
        let require = self.summary_require_majority.get().copied().unwrap_or(true);
        if !require {
            return false;
        }
        let Some(members) = self.members() else {
            return false;
        };
        let expected = self.expected_members.get().copied().flatten();
        !members.majority_status(expected).has_majority
    }

    /// Who owns summary compaction, from here (ADR-290).
    pub fn summary_owners(&self) -> crate::ownership::Owners {
        crate::ownership::Owners::over(self.engine.node_id(), self.members().cloned())
            .with_summaries_off(self.summaries_off.get().copied().unwrap_or(false))
            .gated_by(self.catch_up().cloned())
    }

    /// Say where a local token may be minted from. Called once, at startup; a
    /// second call is ignored.
    pub fn set_local_login(&self, mode: crate::local_login::LocalLogin) {
        let _ = self.local_login.set(mode);
    }

    /// Where a local token may be minted from. `Always` until told otherwise.
    pub fn local_login(&self) -> crate::local_login::LocalLogin {
        self.local_login.get().copied().unwrap_or_default()
    }
}

pub type SharedState = Arc<AppState>;

/// An authenticated caller, extracted from the `Authorization: Bearer` header.
///
/// Implemented as an extractor so a handler cannot forget it: a route that
/// needs a principal takes one, and a route that does not is visibly public.
pub struct Auth(pub Principal);

impl FromRequestParts<SharedState> for Auth {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &SharedState,
    ) -> Result<Self, Self::Rejection> {
        if state.insecure_no_auth {
            parts.extensions.insert(LoggedIn);
            return Ok(Auth(Principal::insecure_root()));
        }

        let header = parts
            .headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| ApiError::unauthorized("missing Authorization header"))?;

        let token = header
            .strip_prefix("Bearer ")
            .ok_or_else(|| ApiError::unauthorized("expected an Authorization: Bearer token"))?;

        let token = token.trim();

        // Check the verified-token cache *before* routing on the unverified
        // `iss` claim (ADR-296). Keying by `(SHA-256(token), federation_gen)`
        // means a warm local or federated token skips base64 decoding, JSON
        // parsing, and signature verification, while any JWKS swap immediately
        // invalidates prior entries.
        let token_hash = crate::token_cache::VerifiedTokenCache::hash_token(token);
        let fed_gen = state.federation().map(|f| f.key_generation());

        let principal = if let Some(cached) = state.token_cache.get_hashed(token_hash, fed_gen) {
            let mut principal = (*cached).clone();
            if principal.federated
                && let Some(federation) = state.federation()
            {
                resolve_roles(state, federation, &mut principal)?;
            }
            principal
        } else {
            // Two verifiers, chosen by the issuer the token *claims* (ADR-064).
            //
            // Reading an unverified claim is safe because of what it decides:
            // which verifier gets to say yes, never whether the answer is yes.
            // Both verifiers pin their own algorithm and their own key, so a
            // forged `iss` only sends a token to a verifier that refuses it — and
            // a token is never offered to both, which is what leaves no
            // algorithm-confusion surface between them.
            match state.federation() {
                Some(federation) if federation.claims_this_issuer(token) => {
                    let (verified, verified_gen) = federation.verify_with_bounds(token)?;
                    let principal = Arc::new(verified.principal);
                    // Cache the pre-`resolve_roles` principal under the exact
                    // JWKS generation it verified against so stored-role edits
                    // take effect on the very next request and an in-flight
                    // verify against a retired key set cannot pollute a newer
                    // generation.
                    if verified_gen == federation.key_generation() {
                        state.token_cache.insert_hashed(
                            token_hash,
                            Some(verified_gen),
                            Arc::clone(&principal),
                            verified.exp,
                            verified.nbf,
                        );
                    }
                    let mut principal =
                        Arc::try_unwrap(principal).unwrap_or_else(|arc| (*arc).clone());
                    // The one asymmetry between the two paths. A local token was
                    // issued from a user record, so its grants were resolved once
                    // at login and are already complete. A federated principal has
                    // no record here, so the roles its claims named are still just
                    // names — and they are resolved *here*, on every request,
                    // because this is the first place that holds both the names and
                    // the engine (ADR-073).
                    resolve_roles(state, federation, &mut principal)?;
                    principal
                }
                _ => {
                    let verified = state.tokens.verify_with_bounds(token)?;
                    let principal = Arc::new(verified.principal);
                    state.token_cache.insert_hashed(
                        token_hash,
                        fed_gen,
                        Arc::clone(&principal),
                        verified.exp,
                        verified.nbf,
                    );
                    Arc::try_unwrap(principal).unwrap_or_else(|arc| (*arc).clone())
                }
            }
        };

        // The signature proves the token was issued here and has not expired.
        // It cannot prove the account still exists, is still enabled, or has
        // not been logged out since — which is this (ADR-052). A federated
        // principal has no local record to check, and the check knows that.
        state.sessions.check(&state.engine, &principal)?;

        // The per-principal budget (ADR-099), spent only by a request that has
        // fully authenticated: a refused token is a 401 and never a 429, so
        // the limiter counts principals rather than guesses. Here rather than
        // in a layer because this is the first place the key exists — and
        // because every surface that takes a principal passes through here,
        // so `/mcp` and the change-stream upgrade are covered without a layer
        // each of them would have to remember.
        let limiter = &state.limits.per_principal;
        if !limiter.limit().is_disabled() {
            let issuer =
                principal.federated.then(|| state.federation().map(|f| f.issuer())).flatten();
            let key = principal_key(&principal, issuer.as_deref());
            if let crate::ratelimit::Decision::Limited { retry_after } = limiter.acquire(&key) {
                state.metrics.record_principal_rate_limited();
                warn!(
                    user = %principal.user,
                    federated = principal.federated,
                    "rate-limited an authenticated request by principal"
                );
                return Err(crate::ratelimit::too_many_requests(retry_after));
            }
        }
        parts.extensions.insert(LoggedIn);
        Ok(Auth(principal))
    }
}

/// The key a principal's request budget is kept under.
///
/// A local user is its name, which is the token's subject. A federated
/// principal is its issuer *and* its subject, under a different prefix: a
/// provider's `sub` of `root` is not this cluster's `root`, and a limiter that
/// let the two share a budget would let whoever controls one name at the
/// provider spend the other's. The issuer is included even though a node
/// federates with one provider today (ADR-064), so the key stays right if that
/// ever changes, and so the two prefixes can never collide with each other.
fn principal_key(principal: &Principal, issuer: Option<&str>) -> String {
    if principal.federated {
        format!("oidc:{}:{}", issuer.unwrap_or_default(), principal.user)
    } else {
        format!("local:{}", principal.user)
    }
}

/// Resolve a federated principal's named roles into grants.
///
/// Per request, and that is the whole point: the alternative — resolving the
/// mapping table once when the verifier is built — looks like an obvious cache
/// and silently freezes every federated principal's permissions at startup, so
/// editing a role would change nothing until the node was restarted. That is
/// the opposite of what naming a stored role is for.
///
/// A name that resolves to nothing contributes nothing, which is how a deleted
/// role behaves for the users still naming it.
fn resolve_roles(
    state: &SharedState,
    federation: &crate::federation::Federation,
    principal: &mut Principal,
) -> Result<(), ApiError> {
    if principal.roles.is_empty() {
        return Ok(());
    }
    let mut grants = state.users.roles().grants_for(&state.engine, &principal.roles)?;

    // The named-role half of ADR-067's break-glass boundary. The inline half is
    // a startup refusal, but a *stored* role can be edited to include `admin`
    // at any time, so the only place this can be enforced honestly is here.
    //
    // Filtered rather than refused: a role is shared with the local users who
    // hold it, and some of them legitimately have `admin`. Failing the whole
    // request would take away a federated caller's unrelated, legitimate grants
    // to punish a permission it was never going to be given anyway.
    if !federation.allow_federated_admin() {
        for grant in &mut grants {
            if grant.actions.contains(&Action::Admin) {
                warn_federated_admin_dropped(&principal.user);
                grant.actions.retain(|a| *a != Action::Admin);
            }
        }
        // A grant stripped down to nothing is dropped rather than kept as an
        // empty rule, so `can` has nothing to iterate that could never match.
        grants.retain(|g| !g.actions.is_empty());
    }

    principal.extend_grants(grants);
    Ok(())
}

/// Warn once per process, not per request.
///
/// This fires on a request path, and an operator who has mapped a claim to a
/// role that carries `admin` would otherwise get one line per call for as long
/// as the node runs. Once is enough to explain why a caller is being told no.
fn warn_federated_admin_dropped(user: &str) {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        warn!(
            user = %user,
            "a role held by a federated principal grants the `admin` action, which was dropped: \
             `admin` is reserved to local users (ADR-067). Set auth.oidc.allow_federated_admin = \
             true to permit it."
        );
    });
}

/// The address a request appears to come from, as a rate-limiting key.
///
/// A string rather than an [`IpAddr`] because it is only ever a map key, and
/// because there is a case — no connect info at all — where the honest answer is
/// not an address.
pub struct ClientAddr(pub String);

impl ClientAddr {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The key used when the peer address cannot be determined.
    ///
    /// Every such caller shares one budget. That is deliberately the strict
    /// direction: an unknown caller being limited alongside other unknown
    /// callers is a degraded service, whereas handing each one its own budget
    /// would be no limit at all while looking like one.
    const UNKNOWN: &'static str = "unknown";
}

impl FromRequestParts<SharedState> for ClientAddr {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &SharedState,
    ) -> Result<Self, Self::Rejection> {
        if let Some(header) = state.limits.trusted_proxy_header.as_deref()
            && let Some(addr) = forwarded_for(parts, header)
        {
            return Ok(ClientAddr(addr.to_string()));
        }

        let peer = parts.extensions.get::<ConnectInfo<SocketAddr>>().map(|ConnectInfo(a)| a.ip());

        Ok(ClientAddr(match peer {
            Some(ip) => ip.to_string(),
            None => {
                warn_missing_connect_info();
                Self::UNKNOWN.to_string()
            }
        }))
    }
}

/// Read the client address from a forwarded header.
///
/// Takes the **last** entry, not the first. A proxy appends the peer it saw, so
/// the rightmost value is the one written by the hop nearest this server — the
/// only one not supplied by the client. The leftmost is the conventional
/// "original client", and is exactly what an attacker sets to whatever they
/// like; keying a limit on it would let anyone have unlimited budgets by
/// varying a header.
fn forwarded_for(parts: &Parts, header: &str) -> Option<IpAddr> {
    let raw = parts.headers.get(header)?.to_str().ok()?;
    let last = raw.rsplit(',').next()?.trim();
    // `X-Forwarded-For` carries bare addresses, but `Forwarded`-style values and
    // some proxies append a port. Both parse forms are accepted; anything else
    // falls through to the socket peer rather than becoming a key of its own.
    last.parse::<IpAddr>().ok().or_else(|| last.parse::<SocketAddr>().ok().map(|a| a.ip()))
}

/// Warn once, not per request: this is a deployment mistake that would otherwise
/// print on every call for as long as the server runs.
fn warn_missing_connect_info() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        warn!(
            "no connection info on the request, so every caller shares one rate-limit budget; \
             serve the router with into_make_service_with_connect_info::<SocketAddr>()"
        );
    });
}

impl Auth {
    /// Require an action, or fail with a uniform 403.
    ///
    /// This is where the audit record is written, rather than at each caller.
    /// Every authorization in the server — REST, MCP, the change-stream
    /// upgrade, the vector endpoints — funnels through here, and a log each
    /// route has to remember to write is a log with invisible holes in it.
    pub fn require(
        &self,
        action: Action,
        db: &str,
        collection: Option<&str>,
    ) -> Result<(), ApiError> {
        let allowed = self.0.can(action, db, collection);
        crate::audit::record(&self.0, action, db, collection, allowed);
        if allowed {
            return Ok(());
        }
        Err(ApiError::forbidden())
    }

    pub fn principal(&self) -> &Principal {
        &self.0
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn a_federated_subject_and_a_local_user_of_the_same_name_have_different_keys() {
        // Whoever controls the name `root` at the provider must not be able to
        // spend, or be charged for, the local root's budget.
        let local = Principal::new("root", Vec::new());
        let mut federated = Principal::new("root", Vec::new());
        federated.federated = true;

        let local_key = principal_key(&local, None);
        let federated_key = principal_key(&federated, Some("https://auth.example.com"));
        assert_ne!(local_key, federated_key);
        assert!(federated_key.contains("https://auth.example.com"), "{federated_key}");
    }

    #[test]
    fn the_same_local_user_always_gets_the_same_key() {
        // Otherwise a principal spread across many addresses would draw on
        // many budgets, which is the case keying on the principal exists for.
        let a = Principal::new("ada", Vec::new());
        let b = Principal::new(
            "ada",
            vec![kimmy_auth::Grant::new("shop", "*", vec![kimmy_auth::Action::Read])],
        );
        assert_eq!(principal_key(&a, None), principal_key(&b, None), "grants are not identity");
    }

    pub(crate) fn a_state(dir: &tempfile::TempDir) -> SharedState {
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let tokens =
            kimmy_auth::TokenIssuer::new("a-state-test-secret-a-state-test-secret", 3600).unwrap();
        crate::state_with_egress(
            engine,
            tokens,
            false,
            crate::RateLimits::disabled(),
            crate::egress::EgressPolicy::new(crate::egress::WEBHOOKS, Vec::new()),
        )
        .unwrap()
    }

    /// `kimmy_cluster_members` is the member set, counted at the read
    /// (ADR-187): nothing runs here that could write it, and it still moves
    /// with the set. It was written by the webhook dispatcher's loop, so a
    /// dispatcher that never started left it at 0 whatever gossip did.
    #[test]
    fn the_member_count_is_read_from_the_member_set_with_no_writer_running() {
        let dir = tempfile::tempdir().unwrap();
        let state = a_state(&dir);
        assert_eq!(state.storage_readings().unwrap().cluster_members, 0, "clustering is off");
        let members = kimmy_cluster::Members::default();
        state.set_members(members.clone());
        members.insert_for_test("127.0.0.1:7001".parse().unwrap(), kimmy_core::NodeId::generate());
        members.insert_for_test("127.0.0.1:7002".parse().unwrap(), kimmy_core::NodeId::generate());
        assert_eq!(state.storage_readings().unwrap().cluster_members, 2);
        members.remove_for_test(&"127.0.0.1:7001".parse().unwrap());
        let out = state.metrics.render_with(&state.storage_readings().unwrap());
        assert!(out.contains("\nkimmy_cluster_members 1\n"), "{out}");
    }

    /// U1's refusals reach the scrape by origin: what the engine counted is what the readings carry and what
    /// `/metrics` renders under `kimmy_sync_clock_refused_total{origin}`.
    #[test]
    fn the_engines_clock_refusals_reach_the_readings_by_origin() {
        let dir = tempfile::tempdir().unwrap();
        let state = a_state(&dir);
        let node = kimmy_core::NodeId::from_bytes([7; 16]);
        state
            .engine
            .count_clock_refused(&kimmy_core::Origin { node, epoch: kimmy_core::Epoch::ZERO }, 3);
        let readings = state.storage_readings().unwrap();
        assert_eq!(
            readings.clock_refusals,
            vec![(node.to_string(), 3)],
            "the readings carry the engine's count"
        );
        let out = state.metrics.render_with(&readings);
        assert!(
            out.contains(&format!("kimmy_sync_clock_refused_total{{origin=\"{node}\"}} 3\n")),
            "the scrape names the origin: {out}"
        );
    }

    /// The bindings that waited for their stage's creation reach the scrape by origin, and their sum is the snapshot's one scalar
    /// (what the OTLP bridge carries).
    #[test]
    fn the_engines_register_waiting_reaches_the_readings_and_the_scrape_by_origin() {
        let dir = tempfile::tempdir().unwrap();
        let state = a_state(&dir);
        let node = kimmy_core::NodeId::from_bytes([8; 16]);
        let origin = kimmy_core::Origin { node, epoch: kimmy_core::Epoch::ZERO };
        state.engine.count_register_waiting(&origin);
        state.engine.count_register_waiting(&origin);
        let readings = state.storage_readings().unwrap();
        assert_eq!(readings.register_waiting, vec![(node.to_string(), 2)]);
        let out = state.metrics.render_with(&readings);
        assert!(
            out.contains(&format!("kimmy_register_waiting_for_stage{{origin=\"{node}\"}} 2\n")),
            "the scrape names the origin: {out}"
        );
        assert_eq!(state.metrics.snapshot_with(&readings).register_waiting_for_stage, 2);
    }

    /// A scrape reads the register carry's stored size and does not measure the register: a measurement walks every row of a register
    /// that never shrinks, which a scrape must not pay for.
    #[test]
    fn a_scrape_does_not_measure_the_swap_register() {
        let dir = tempfile::tempdir().unwrap();
        let state = a_state(&dir);
        let measured = state.engine.register_carry_measurements();
        assert!(measured >= 1, "premise: opening the store measured the register");
        let readings = state.storage_readings().unwrap();
        state.storage_readings().unwrap();
        let out = state.metrics.render_with(&readings);
        assert!(out.contains("\nkimmy_snapshot_register_carry_bytes 64\n"), "{out}");
        assert_eq!(
            state.engine.register_carry_measurements(),
            measured,
            "two scrapes measured the register again"
        );
        assert_eq!(
            readings.snapshot_register_carry_bytes,
            state.engine.snapshot_register_carry_bytes()
        );
    }

    /// `kimmy_epoch_origins` is the length of the member's own version vector at
    /// the read: a restore gives the node a new epoch, so the restored member's
    /// first write adds one origin to the one the backup carried.
    #[test]
    fn a_restore_raises_the_epoch_origins_by_one() {
        let dir = tempfile::tempdir().unwrap();
        let state = a_state(&dir);
        let meta = state.engine.create_collection("shop", "orders").unwrap();
        state.engine.insert(&meta, bson::doc! { "_id": 1 }).unwrap();
        let before = state.storage_readings().unwrap().epoch_origins;
        assert_eq!(before, 1, "one node, one epoch");
        let mut backup = Vec::new();
        state.engine.backup_to(&mut backup, kimmy_storage::WalkScope::Request).unwrap();

        let restored_dir = tempfile::tempdir().unwrap();
        kimmy_storage::backup::restore(
            &restored_dir.path().join("kimmy.redb"),
            &mut backup.as_slice(),
        )
        .unwrap();
        let restored = a_state(&restored_dir);
        assert_eq!(
            restored.storage_readings().unwrap().epoch_origins,
            before,
            "the backup carries the old origin and nothing else"
        );
        let meta = restored.engine.get_collection("shop", "orders").unwrap();
        restored.engine.insert(&meta, bson::doc! { "_id": 2 }).unwrap();
        let after = restored.storage_readings().unwrap().epoch_origins;
        assert_eq!(after, before + 1, "the new epoch is a second origin");
        let out = restored.metrics.render_with(&restored.storage_readings().unwrap());
        assert!(out.contains("\nkimmy_epoch_origins 2\n"), "{out}");
    }

    /// `kimmy_ttl_collections` is read from the registry at the scrape, with or
    /// without clustering (ADR-201): a lone member owns its TTL collections, and
    /// with expiry off nobody can expire them; clustered with no peers, it owns
    /// them. A zeroed reading would say nothing is owned or unowned anywhere.
    #[test]
    fn the_ttl_collections_gauge_reads_each_members_own_view() {
        fn ttl_collection(state: &SharedState) {
            state.engine.create_collection("app", "sessions").unwrap();
            state
                .engine
                .create_index_with(
                    "app",
                    "sessions",
                    vec![kimmy_storage::IndexField::ascending("seen")],
                    false,
                    Default::default(),
                    Some("ttl_seen".into()),
                    Some(60),
                    None,
                )
                .unwrap();
            state.engine.create_collection("app", "plain").unwrap();
        }
        let read =
            |state: &SharedState| state.storage_readings().unwrap().ownership.ttl_collections;

        let dir = tempfile::tempdir().unwrap();
        let alone = a_state(&dir);
        ttl_collection(&alone);
        assert_eq!(read(&alone), [1, 0, 0, 0], "a lone member owns its TTL collection");
        let out = alone.metrics.render_with(&alone.storage_readings().unwrap());
        assert!(out.contains("\nkimmy_ttl_collections{state=\"owned\"} 1\n"), "{out}");

        let dir = tempfile::tempdir().unwrap();
        let off = a_state(&dir);
        ttl_collection(&off);
        off.set_expiry_off(true);
        assert_eq!(read(&off), [0, 0, 1, 0], "with expiry off nobody can expire it");

        let dir = tempfile::tempdir().unwrap();
        let clustered = a_state(&dir);
        ttl_collection(&clustered);
        clustered.set_members(kimmy_cluster::Members::default());
        assert_eq!(read(&clustered), [1, 0, 0, 0], "the only holder owns it");
    }
}
