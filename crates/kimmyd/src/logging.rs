//! Tracing subscriber setup, and the OpenTelemetry exporters behind it.
//!
//! # One registry, two consumers
//!
//! The `tracing` events this process emits go to a formatting layer as they
//! always have, and — when a collector is configured — to a second layer that
//! converts spans into OTLP. That is what lets `kimmy-storage`,
//! `kimmy-cluster` and `kimmy-vector` be instrumented with the plain `tracing`
//! they already had and no new dependency at all.
//!
//! # `kimmy::audit` never reaches the collector
//!
//! The audit target is filtered out of the OTLP layer and only that layer, so
//! an operator's `RUST_LOG` routing of it keeps working untouched. Audit
//! records carry principal names *and* collection names — exactly what
//! `telemetry.include_names` exists to gate — and a collector is a different
//! destination from a log file even when the same person runs both. See
//! ADR-068, and `the_otel_layer_refuses_audit_records_and_accepts_everything_else`
//! below, which is what stops this from being a promise nobody checks.
//!
//! # Why the exporter is blocking
//!
//! [`init`] runs **before** the tokio runtime is built — see `main.rs`, where
//! configuration is resolved and logging installed before a runtime exists so
//! that a misconfiguration is a one-line error rather than a panic in a worker
//! thread. An async exporter constructed there would have no reactor, so the
//! OTLP builder is fed the blocking `reqwest` client, which owns its own
//! threads (ADR-069).

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider};
use opentelemetry_semantic_conventions::attribute as semconv;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::prelude::*;

use crate::config::{LogConfig, LogFormat, TelemetryConfig};

/// Keeps the exporters alive, and flushes them on the way out.
///
/// Held by `main` across `node::run` and dropped after it returns. A batch
/// processor buffers, so a process that exits without this drops whatever it
/// had not yet sent — which is precisely the last few seconds before a crash,
/// the part anybody debugging actually wants.
///
/// Empty when no collector is configured, which is the ordinary case: the guard
/// still exists so the call site has one shape.
#[must_use = "dropping the guard immediately shuts the exporters down again"]
pub struct TelemetryGuard {
    tracer: Option<SdkTracerProvider>,
    meter: Option<SdkMeterProvider>,
}

impl TelemetryGuard {
    /// A guard for a node that exports nothing.
    fn inert() -> Self {
        Self { tracer: None, meter: None }
    }

    /// Report every process counter to the collector, from the atomics
    /// `/metrics` already renders.
    ///
    /// **Bridged, not duplicated** (ADR-070). Each instrument is *observable*:
    /// its callback reads [`kimmy_api::metrics::Metrics::snapshot`] at export
    /// time, so there is exactly one source of truth per counter and no way
    /// for a Prometheus dashboard and a trace backend to disagree about how
    /// many requests a node served.
    ///
    /// Called from `node::run` rather than from [`init`], because the counters
    /// live in the API state and the API state needs a database — which does
    /// not exist yet when the subscriber is installed. With no meter provider
    /// installed the global meter is a no-op and this registers nothing.
    pub fn bridge_metrics(state: &kimmy_api::SharedState) {
        let meter = opentelemetry::global::meter("kimmydb");

        // Weak, so the callbacks the global meter provider holds forever do
        // not keep the engine alive past shutdown. A dead weak reference simply
        // observes nothing, which is the honest reading of "the node is gone".
        let weak = Arc::downgrade(state);
        // One reading per export, not one per instrument. The SDK calls every
        // instrument's callback in turn when it collects, and each used to take
        // its own reading: over a hundred engine reads, and a walk of the
        // webhook registry each, for one export (ADR-187). A reading taken in
        // the last `SHARED_FOR` is reused, which covers one collection's
        // callbacks and is far shorter than any export interval.
        const SHARED_FOR: std::time::Duration = std::time::Duration::from_millis(250);
        type Taken = Option<(std::time::Instant, Option<kimmy_api::metrics::MetricsSnapshot>)>;
        let shared: Arc<std::sync::Mutex<Taken>> = Arc::default();
        let snapshot = move || {
            let mut taken = shared.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((at, snapshot)) = *taken
                && at.elapsed() < SHARED_FOR
            {
                return snapshot;
            }
            let state = weak.upgrade()?;
            // The engine's readings, taken fresh for this export exactly as
            // the `/metrics` handler takes them for a scrape (ADR-142). A
            // reading that fails observes nothing this export rather than
            // zeros: a counter reported as 0 and then its true value is a
            // reset a collector will believe.
            let snapshot = match state.storage_readings() {
                Ok(readings) => Some(state.metrics.snapshot_with(&readings)),
                Err(e) => {
                    tracing::debug!(error = ?e, "metrics bridge: engine readings unavailable this export");
                    None
                }
            };
            *taken = Some((std::time::Instant::now(), snapshot));
            snapshot
        };

        // `$description` is an `expr` rather than a `literal` so that a
        // family of instruments can build one description from a shared
        // stem with `concat!`; the name stays a literal, because the guard
        // that compares this file against `/metrics` reads those literals.
        macro_rules! observe {
            ($build:ident, $name:literal, $unit:literal, $description:expr, $field:ident) => {
                observe!($build, $name, $unit, $description, |s| s.$field)
            };
            // The same, for a series that is not a bare field of the snapshot
            // -- `embed_provider_errors{kind}` reads out of a fixed array, and
            // an index is not an `ident`. A series the macro cannot express is
            // a reason to extend the macro, not a reason to leave the series
            // off the bridge.
            ($build:ident, $name:literal, $unit:literal, $description:expr, |$s:ident| $value:expr) => {{
                let snapshot = snapshot.clone();
                let _ = meter
                    .$build($name)
                    .with_unit($unit)
                    .with_description($description)
                    .with_callback(move |observer| {
                        if let Some($s) = snapshot() {
                            observer.observe($value, &[]);
                        }
                    })
                    .build();
            }};
        }

        // The writer-hold histogram's two rows for one holder (ADR-159).
        // Two instruments per holder rather than one instrument with a
        // `holder` attribute, because that is how every other labelled
        // series on this bridge is carried and a dashboard reading both
        // surfaces should not have to learn a second convention. The
        // holder's slot is a constant here, so the array index the value
        // comes from and the name it is published under cannot drift apart:
        // both are written on the same line.
        macro_rules! held_by {
            ($seconds:literal, $holds:literal, $holder:expr, $what:literal) => {{
                observe!(
                    f64_observable_counter,
                    $seconds,
                    "s",
                    concat!("Seconds the storage writer was held by ", $what, "."),
                    |s| s.write_lock_held_us[$holder.slot()] as f64 / 1e6
                );
                observe!(
                    u64_observable_counter,
                    $holds,
                    "{hold}",
                    concat!("Times the storage writer was held by ", $what, "."),
                    |s| s.write_lock_holds[$holder.slot()]
                );
            }};
        }

        // The same names `/metrics` uses, minus the `_total` suffix Prometheus
        // adds to a counter: an OTLP counter called `kimmy_requests_total`
        // becomes `kimmy_requests_total_total` the moment a collector exports
        // it back to Prometheus.
        //
        // The engine's block first, as the scrape renders it (ADR-142). The
        // two gauges below cost a metadata scan per export, as they cost one
        // per scrape.
        observe!(
            u64_observable_gauge,
            "kimmy.databases",
            "{database}",
            "Number of databases.",
            databases
        );
        observe!(
            u64_observable_gauge,
            "kimmy.collections",
            "{collection}",
            "Number of collections across all databases.",
            collections
        );
        observe!(
            u64_observable_counter,
            "kimmy.unique_violations",
            "{violation}",
            "Unique constraints broken by merging replicated writes.",
            unique_violations
        );
        // `kimmy_loss_records_refused_total{reason}`: one instrument per reason, as the other labelled series are carried.
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.cap",
            "{record}",
            "Loss records this member did not keep: refused on arrival because the document already held K greater records. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.evicted",
            "{record}",
            "Loss records this member did not keep: held by the member and displaced by a newer record. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.floor",
            "{record}",
            "Loss records this member did not keep: at or below the collection's floor. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.horizon",
            "{record}",
            "Loss records this member did not keep: older than the state's horizon when they arrived singly. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.oversize",
            "{record}",
            "Loss records this member did not keep: over the collection's cut. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.loss_records_refused.invalid",
            "{record}",
            "Loss records this member did not keep: with a total past the bound or a decimal no writer produces. An event on this member, not a count of distinct records.",
            |s| s.loss_records_refused[5]
        );
        // `kimmy_api_refused_total{code}` (ADR-272, decision 7): one instrument per code, in the order of `REFUSED_CODES`.
        observe!(
            u64_observable_counter,
            "kimmy.api_refused.stage_collection",
            "{refusal}",
            "Schema changes refused with 400 stage_collection: addressed to a hidden staging copy of a replacing $out. Counted where the answer leaves this member.",
            |s| s.api_refused[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.api_refused.swap_in_progress",
            "{refusal}",
            "Requests refused with 503 swap_in_progress: a write or a vector change to a name whose replacing $out is in flight on this member. Counted where the answer leaves this member.",
            |s| s.api_refused[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.api_refused.clock_ahead",
            "{refusal}",
            "Schema changes refused with 503 clock_ahead: this member's own stamps would be refused by the rest of the cluster. Counted where the answer leaves this member.",
            |s| s.api_refused[2]
        );
        // `kimmy_out_swaps_total`, `kimmy_out_buried_total{cause}` and `kimmy_out_loss_records_total{kind}` (ADR-272; Q6.5, C2): one
        // instrument per label value, each reading its own element of one array, in the order of `OUT_BURIAL_CAUSES` and `OUT_LOSS_KINDS`.
        observe!(
            u64_observable_counter,
            "kimmy.out_swaps",
            "{swap}",
            "Swaps this member applied live: replacing $out bindings that took effect here and were the event the name answered from. This member's own count.",
            |s| s.out_swaps
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_buried.bound_out",
            "{burial}",
            "Physicals of a replacing $out this member buried because a later event of the name became visible (the loser rule). Counted by the commit that finished the burial.",
            |s| s.out_buried[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_buried.doomed",
            "{burial}",
            "Stages of a replacing $out this member buried because no event can make them visible: buried with the event that proves it. Counted by the commit that finished the burial.",
            |s| s.out_buried[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_buried.orphan",
            "{burial}",
            "Stages of a replacing $out this member buried as abandoned. 0 until the abandon is built. Counted by the commit that finished the burial.",
            |s| s.out_buried[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_buried.drop",
            "{burial}",
            "Physicals of a replacing $out this member buried because the name or its database was dropped. Counted by the commit that finished the burial.",
            |s| s.out_buried[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.register_compacted.events",
            "{row}",
            "Superseded swap register event rows compacted from REGISTER by retention.",
            |s| s.register_compacted[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.register_compacted.stages",
            "{row}",
            "Buried swap register stage rows compacted from REGISTER_STAGES by retention.",
            |s| s.register_compacted[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.register_compacted.names",
            "{row}",
            "Unreferenced swap register name rows compacted from REGISTER_NAMES by retention.",
            |s| s.register_compacted[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_loss_records.late_write",
            "{record}",
            "Loss records of a replacing $out that this member minted for a write that lost to a swap.",
            |s| s.out_loss_records[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_loss_records.snapshot_delete",
            "{record}",
            "Loss records of a replacing $out that this member minted for a delete a snapshot carried. Reserved: 0.",
            |s| s.out_loss_records[1]
        );
        // `kimmy_out_loss_records_dropped_total{reason}`: one instrument per reason, in the order of `OUT_LOSS_DROP_REASONS`
        observe!(
            u64_observable_counter,
            "kimmy.out_loss_records_dropped.outranked",
            "{record}",
            "Lost cells of a field collection that this member made into no loss record because as many greater lost cells of the document were already held.",
            |s| s.out_loss_dropped[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_loss_records_dropped.evicted",
            "{record}",
            "Loss records of a field collection's lost cells that this member held and put out of the window of a document because greater ones came in.",
            |s| s.out_loss_dropped[1]
        );
        // `kimmy_out_vector_config_discarded_total` (ADR-272, decision 12; Q6.5-4): one count, per delivery.
        observe!(
            u64_observable_counter,
            "kimmy.out_vector_config_discarded",
            "{entry}",
            "Replicated vector configurations and removals this member discarded because a replacing $out has swapped the name. One per delivery. This member's own count.",
            |s| s.out_vector_config_discarded
        );
        // `kimmy_append_only_replicated_mutation_total`: replicated update/replace applied to an append-only collection.
        observe!(
            u64_observable_counter,
            "kimmy.append_only.replicated_mutation",
            "{entry}",
            "Replicated non-insert mutations (update or replace) applied to an append-only collection. Never refused on replication. This member's own count.",
            |s| s.append_only_replicated_mutations
        );
        // `kimmy_out_target_changed_total{what}` (ADR-272): one instrument per cause, in the order of `OUT_TARGET_CHANGE_KINDS`.
        observe!(
            u64_observable_counter,
            "kimmy.out_target_changed.dropped",
            "{refusal}",
            "Replacing $out binds aborted with 409 out_target_changed because the target collection or its database was dropped while the stage was built.",
            |s| s.out_target_changed[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_target_changed.options",
            "{refusal}",
            "Replacing $out binds aborted with 409 out_target_changed because the target collection's options changed while the stage was built.",
            |s| s.out_target_changed[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.out_target_changed.indexes",
            "{refusal}",
            "Replacing $out binds aborted with 409 out_target_changed because the target collection's indexes changed or the target was created while the stage was built.",
            |s| s.out_target_changed[2]
        );
        // `kimmy_out_unbound_stages`, `kimmy_out_oldest_unbound_stage_age_seconds` and `kimmy_out_unbound_stage_bytes`
        // (ADR-272, decision 15): per-member gauges of alive unbound stages, named in the family of `kimmy.out_swaps` and
        // `kimmy.out_buried.*`.
        observe!(
            u64_observable_gauge,
            "kimmy.out_unbound_stages",
            "{stage}",
            "Alive staging copies of a replacing $out held on this member that no valid binding known here names. Per member; 0 at rest.",
            |s| s.out_unbound_stages
        );
        observe!(
            u64_observable_gauge,
            "kimmy.out_oldest_unbound_stage_age",
            "s",
            "Seconds past its deadline, on this member's clock, of the oldest alive unbound $out stage held on this member; 0 while every stage is within its deadline, and 0 when none is held.",
            |s| s.out_oldest_unbound_stage_age_seconds
        );
        observe!(
            u64_observable_gauge,
            "kimmy.out_unbound_stage_bytes",
            "By",
            "Stored bytes (the keys and values of DOCS only) across alive unbound $out stages on this member, as last measured; 0 when none is held.",
            |s| s.out_unbound_stage_bytes
        );
        // `kimmy_conflicts_resolved_total{kind}` (Q7 Step 4, C8): one instrument per kind, in the order of `LossKind::ALL` (the order
        // the snapshot's array is filled in), spelled in snake case as `kimmy.catching_up.*` is.
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.clash",
            "{event}",
            "`conflictResolved` events this member made for a `clash` loss record. Per member: two members count one lost write separately.",
            |s| s.conflicts_resolved[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.delete_won",
            "{event}",
            "`conflictResolved` events this member made for a `deleteWon` loss record. Per member: two members count one lost write separately.",
            |s| s.conflicts_resolved[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.insert_lost",
            "{event}",
            "`conflictResolved` events this member made for an `insertLost` loss record. Per member: two members count one lost write separately.",
            |s| s.conflicts_resolved[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.retired_writer",
            "{event}",
            "`conflictResolved` events this member made for a `retiredWriter` loss record. The kind is reserved and stays 0.",
            |s| s.conflicts_resolved[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.type_clash",
            "{event}",
            "`conflictResolved` events this member made for a `typeClash` loss record. Per member: two members count one lost write separately.",
            |s| s.conflicts_resolved[4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.conflicts_resolved.array_clash",
            "{event}",
            "`conflictResolved` events this member made for an `arrayClash` loss record. Per member: two members count one lost write separately.",
            |s| s.conflicts_resolved[5]
        );
        observe!(
            u64_observable_counter,
            "kimmy.commits",
            "{commit}",
            "Writes committed by the storage engine, each durable before it was acknowledged.",
            commits
        );
        observe!(
            u64_observable_counter,
            "kimmy.fsyncs",
            "{fsync}",
            "Times the disk was asked to make something durable: one per commit, which writes share under coalesced, and one per checkpoint.",
            fsyncs
        );
        observe!(
            u64_observable_counter,
            "kimmy.commits.grouped",
            "{commit}",
            "Writes made durable by the one append of a commit they shared rather than one of their own.",
            commits_grouped
        );
        // The wait for the single writer (ADR-151): the histogram itself is a
        // synchronous instrument and stays off the bridge with the latency
        // one (see `NOT_BRIDGED`); its two summaries are observable.
        observe!(
            u64_observable_counter,
            "kimmy.write_lock.wait_timeouts",
            "{write}",
            "Writes that gave up waiting for the storage writer inside server.request_timeout_secs; nothing was written and the client was told to retry.",
            write_lock_wait_timeouts
        );
        observe!(
            f64_observable_gauge,
            "kimmy.write_lock.held_seconds.max",
            "s",
            "The longest any one transaction has held the storage writer since start.",
            |s| s.write_lock_held_max_us as f64 / 1e6
        );
        // What held it, and for how long in total (ADR-159). The buckets of
        // `kimmy_write_lock_held_seconds` stay off the bridge with the other
        // two histograms (see `NOT_BRIDGED`); the attribution itself does
        // not, because it is the reading an operator acts on and a
        // collector is where the alerting lives. One pair per holder, in
        // `WriterHolder::ALL` order.
        use kimmy_storage::WriterHolder;
        held_by!(
            "kimmy.write_lock.held_seconds.write",
            "kimmy.write_lock.holds.write",
            WriterHolder::Write,
            "one document written by a client"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.bulk",
            "kimmy.write_lock.holds.bulk",
            WriterHolder::Bulk,
            "many documents in one transaction: a bulk insert, a chunk of a multi-document update, a scoped batch"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.ddl",
            "kimmy.write_lock.holds.ddl",
            WriterHolder::Ddl,
            "a schema change writing metadata alone"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.index_build",
            "kimmy.write_lock.holds.index_build",
            WriterHolder::IndexBuild,
            "an index build, which files every document of the collection in the transaction that creates it"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.index_drop",
            "kimmy.write_lock.holds.index_drop",
            WriterHolder::IndexDrop,
            "an index drop, which removes every entry of the index in the one transaction that drops it"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.drop",
            "kimmy.write_lock.holds.drop",
            WriterHolder::Drop,
            "the destructive half of a collection's drop: one chunk of its purge"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.replication",
            "kimmy.write_lock.holds.replication",
            WriterHolder::Replication,
            "applying a peer's entries"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.repair",
            "kimmy.write_lock.holds.repair",
            WriterHolder::Repair,
            "applying a page of a peer's snapshot to repair a divergence"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.retention",
            "kimmy.write_lock.holds.retention",
            WriterHolder::Retention,
            "the retention pass removing what its scans found"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.expiry",
            "kimmy.write_lock.holds.expiry",
            WriterHolder::Expiry,
            "a TTL index's delete"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.embedding",
            "kimmy.write_lock.holds.embedding",
            WriterHolder::Embedding,
            "the embedding worker writing vectors or checkpointing its position"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.durability",
            "kimmy.write_lock.holds.durability",
            WriterHolder::Durability,
            "a checkpoint of the database file"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.rewind",
            "kimmy.write_lock.holds.rewind",
            WriterHolder::Rewind,
            "a rewind to a point in time, which runs only in a process that never serves"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.violations",
            "kimmy.write_lock.holds.violations",
            WriterHolder::Violations,
            "the short write that records what a scan of the oplog found for the unique-violations table"
        );
        held_by!(
            "kimmy.write_lock.held_seconds.summary",
            "kimmy.write_lock.holds.summary",
            WriterHolder::Summary,
            "the summary worker writing or deleting summary shadow documents or checkpointing its position"
        );
        // What each holder's holds were made of (ADR-176): every column of
        // `kimmy_write_lock_held_{component,phase}_seconds_total`,
        // `_io_bytes_total`, `_write_estimated_seconds_total` and
        // `_overcounted_total`, one instrument per holder and label value, as
        // the holders above are carried. Built in a loop, because twelve
        // holders by twelve columns is a table rather than a list; the table is
        // `hold_instrument_table`, which a test holds to the `/metrics` labels
        // and, through this same call, to every holder.
        register_hold_instruments(&meter, snapshot.clone());
        observe!(
            u64_observable_counter,
            "kimmy.write_lock.held_cpu_unmeasured",
            "{hold}",
            "Holds of the storage writer whose thread CPU time could not be read, and so are not in the cpu and off_cpu components.",
            |s| s.write_lock_hold.cpu_unmeasured
        );
        observe!(
            u64_observable_gauge,
            "kimmy.storage.bytes",
            "By",
            "Size of the database file on disk, without the commit log.",
            storage_bytes
        );
        // The commit log and its checkpoints (ADR-305, ADR-306). The buckets of the two histograms stay on /metrics.
        observe!(
            u64_observable_gauge,
            "kimmy.commit_log.uncovered_bytes",
            "By",
            "Bytes of the commit log that no durable checkpoint covers yet: what a start after a crash would have to apply.",
            |s| s.commit_log.uncovered_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.commit_log.size_bytes",
            "By",
            "Size of the commit log's ring of files.",
            |s| s.commit_log.size_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.commit_log.applied_at_start",
            "{commit}",
            "Commits that only the commit log held when this process opened the store.",
            |s| s.commit_log.applied_at_open
        );
        observe!(
            u64_observable_gauge,
            "kimmy.commit_log.direct_writes",
            "1",
            "1 when appends go to the disk past the page cache, 0 when each is written and then synced.",
            |s| u64::from(s.commit_log.direct)
        );
        observe!(
            u64_observable_counter,
            "kimmy.commit_log.appends",
            "{append}",
            "Appends to the commit log that succeeded: the count of kimmy_commit_log_append_seconds.",
            |s| s.commit_log.appends.count
        );
        observe!(
            f64_observable_counter,
            "kimmy.commit_log.append_seconds",
            "s",
            "Seconds appends to the commit log took: the sum of kimmy_commit_log_append_seconds.",
            |s| s.commit_log.appends.sum_us as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.commit_log.wait_seconds.crowded",
            "s",
            "Seconds writes were held back because the commit log, or the memory for the database file, was filling up.",
            |s| s.commit_log.waited_us[kimmy_storage::LogWait::Crowded.slot()] as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.commit_log.wait_seconds.barrier",
            "s",
            "Seconds index drops and large index builds had the disk take what was committed so far, before they took the writer.",
            |s| s.commit_log.waited_us[kimmy_storage::LogWait::Barrier.slot()] as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.commit_log.wait_seconds.no_room",
            "s",
            "Seconds of commits made durable in the database file because the commit log was full or the disk had no room for all of that file.",
            |s| s.commit_log.waited_us[kimmy_storage::LogWait::NoRoom.slot()] as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.commit_log.wait_seconds.memory",
            "s",
            "Seconds writes to the database file waited because the most that may be held in memory was held.",
            |s| s.commit_log.waited_us[kimmy_storage::LogWait::Memory.slot()] as f64 / 1e6
        );
        observe!(
            u64_observable_counter,
            "kimmy.checkpoints",
            "{checkpoint}",
            "Checkpoints made: the count of kimmy_checkpoint_seconds.",
            |s| s.commit_log.checkpoints.count
        );
        observe!(
            f64_observable_counter,
            "kimmy.checkpoint_seconds",
            "s",
            "Seconds checkpoints took until they were durable: the sum of kimmy_checkpoint_seconds.",
            |s| s.commit_log.checkpoints.sum_us as f64 / 1e6
        );
        observe!(
            u64_observable_counter,
            "kimmy.checkpoint.failures",
            "{checkpoint}",
            "Checkpoints that failed. A storage error stops the process.",
            |s| s.commit_log.checkpoint_failures
        );
        observe!(
            u64_observable_gauge,
            "kimmy.checkpoint.held_bytes",
            "By",
            "Bytes of the database file held in memory until a checkpoint is durable.",
            |s| s.commit_log.held_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.storage.blocks_missing",
            "1",
            "1 while the disk had no room to allocate all of the database file, and every commit is made durable in that file.",
            |s| u64::from(s.commit_log.blocks_missing)
        );
        // What an open that walks the oplog reads, and what the walk that last
        // verified the version vector did read (ADR-173's addendum of
        // 2026-09-26).
        observe!(
            u64_observable_gauge,
            "kimmy.oplog.entries",
            "{entry}",
            "Entries in the oplog now, read from the count the table keeps.",
            oplog_entries
        );
        observe!(
            u64_observable_gauge,
            "kimmy.epoch_origins",
            "{origin}",
            "Origins (node and epoch) in this member's own version vector.",
            epoch_origins
        );
        // Whether this process's open repaired the store, and how (ADR-204).
        observe!(
            u64_observable_counter,
            "kimmy.store.repairs.kept",
            "{repair}",
            "Repairs made when this process opened a store that was not closed, that kept every commit. At most one per process.",
            |s| s.store_repairs.kept
        );
        observe!(
            u64_observable_counter,
            "kimmy.store.repairs.rolled_back",
            "{repair}",
            "Repairs made when this process opened a store that was not closed, that discarded a last commit that was not whole. After a clean shutdown, a damaged store.",
            |s| s.store_repairs.rolled_back
        );
        observe!(
            u64_observable_gauge,
            "kimmy.oplog.verified.entries",
            "{entry}",
            "Oplog entries read by the walk that last verified the version vector; 0 with no record, and then the next open walks.",
            |s| s.oplog_verified.rows
        );
        observe!(
            u64_observable_gauge,
            "kimmy.oplog.verified.logical_bytes",
            "By",
            "Key and value bytes that walk read: logical bytes, not bytes of the file.",
            |s| s.oplog_verified.logical_bytes
        );
        observe!(
            f64_observable_gauge,
            "kimmy.oplog.verified.walk_seconds",
            "s",
            "How long that walk took; 0 with no record.",
            |s| s.oplog_verified.elapsed_ms as f64 / 1e3
        );
        // The page cache's statistics, only in a build that has them.
        #[cfg(feature = "storage-cache-metrics")]
        observe!(
            u64_observable_gauge,
            "kimmy.storage.cache.bytes",
            "By",
            "Bytes the storage engine's page cache holds: the read cache and the write buffer together, softly bounded by storage.cache_bytes.",
            |s| s.storage_cache.used_bytes
        );
        #[cfg(feature = "storage-cache-metrics")]
        observe!(
            u64_observable_counter,
            "kimmy.storage.cache.evictions",
            "{page}",
            "Pages the storage engine's page cache gave up, since the database was opened: read-cache pages dropped to make room, and write-buffer pages written out early.",
            |s| s.storage_cache.evictions
        );
        #[cfg(feature = "storage-cache-metrics")]
        observe!(
            u64_observable_counter,
            "kimmy.storage.cache.reads.hit",
            "{read}",
            "Page reads the storage engine served from its page cache, since the database was opened.",
            |s| s.storage_cache.read_hits
        );
        #[cfg(feature = "storage-cache-metrics")]
        observe!(
            u64_observable_counter,
            "kimmy.storage.cache.reads.miss",
            "{read}",
            "Page reads the storage engine went to the file for, since the database was opened.",
            |s| s.storage_cache.read_misses
        );
        observe!(
            u64_observable_gauge,
            "kimmy.storage.cache.max_bytes",
            "By",
            "The size of the page cache this store was opened with.",
            storage_cache_max_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.index_cache.bytes",
            "By",
            "Estimated bytes of HNSW graphs and packed vectors held in memory across vector collections.",
            vector_index_cache_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.index_cache.max_bytes",
            "By",
            "The bound of those graphs and packed vectors; 0 is no bound.",
            vector_index_cache_max_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.graphs.stale",
            "{graph}",
            "HNSW graphs served while they are rebuilt, from a snapshot behind the store or \
             not yet judged.",
            vector_graphs_stale
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.graph.builds_pending",
            "{build}",
            "HNSW builds queued or running, one per collection, whether or not it has a graph \
             meanwhile.",
            vector_graph_builds_pending
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.graph.unreached_sample",
            "{vector}",
            "The highest sampled score of unreached vectors among the HNSW graphs this process \
             built.",
            vector_graph_unreached_sample
        );
        // The process as the kernel sees it (ADR-147): the figure a container
        // limit is enforced against, which neither byte gauge above is. Zero
        // on a platform without /proc, as on `/metrics`.
        observe!(
            u64_observable_gauge,
            "kimmy.process.resident.bytes",
            "By",
            "Resident memory of this process as the kernel reports it; 0 where /proc is not available.",
            process_resident_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.process.resident.peak.bytes",
            "By",
            "The most resident memory this process has had at any moment since it started; 0 where /proc is not available.",
            process_resident_peak_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.up",
            "1",
            "Always 1; presence indicates the node is serving.",
            |_s| 1
        );
        observe!(u64_observable_gauge, "kimmy.uptime", "s", "Seconds serving.", uptime_secs);
        observe!(
            u64_observable_counter,
            "kimmy.requests",
            "{request}",
            "HTTP requests handled.",
            requests
        );
        // One instrument per supervised task rather than one carrying a `task`
        // attribute, for the reason the holder family above gives: that is how
        // every labelled series on this bridge is carried, and a dashboard
        // reading both surfaces should not have to learn a second convention.
        //
        // The name and the task it reads are written on the same line, so they
        // cannot drift apart; that they match `kimmy_task::TASKS` is held by
        // `every_supervised_name_is_in_the_task_list_and_every_entry_is_used`,
        // which reads this file too -- otherwise the bridge could fall behind
        // the task list without anything saying so.
        macro_rules! task_retries {
            ($name:literal, $task:literal) => {{
                let _ = meter
                    .u64_observable_counter($name)
                    .with_unit("{retry}")
                    .with_description(concat!(
                        "Times the ",
                        $task,
                        " task retried its work in place after a transient failure. A count that \
                         keeps rising while its work does not progress is a task retrying \
                         something permanent."
                    ))
                    .with_callback(move |observer| {
                        let n = kimmy_task::retries()
                            .into_iter()
                            .find(|(task, _)| *task == $task)
                            .map_or(0, |(_, n)| n);
                        observer.observe(n, &[]);
                    })
                    .build();
            }};
        }
        task_retries!("kimmy.task.retries.cert_reloader", "cert_reloader");
        task_retries!("kimmy.task.retries.drop_purger", "drop_purger");
        task_retries!("kimmy.task.retries.embedding_worker", "embedding_worker");
        task_retries!("kimmy.task.retries.jwks_refresher", "jwks_refresher");
        task_retries!("kimmy.task.retries.membership", "membership");
        task_retries!("kimmy.task.retries.membership_alone_announce", "membership_alone_announce");
        task_retries!("kimmy.task.retries.membership_announce", "membership_announce");
        task_retries!("kimmy.task.retries.membership_inbound", "membership_inbound");
        task_retries!("kimmy.task.retries.membership_timer", "membership_timer");
        task_retries!("kimmy.task.retries.replication", "replication");
        task_retries!("kimmy.task.retries.replication_server", "replication_server");
        task_retries!("kimmy.task.retries.retention_collector", "retention_collector");
        task_retries!("kimmy.task.retries.session_invalidator", "session_invalidator");
        task_retries!("kimmy.task.retries.stage_abandoner", "stage_abandoner");
        task_retries!("kimmy.task.retries.stall_probe", "stall_probe");
        task_retries!("kimmy.task.retries.summary_worker", "summary_worker");
        task_retries!("kimmy.task.retries.ttl_expiry", "ttl_expiry");
        task_retries!("kimmy.task.retries.vector_index_invalidator", "vector_index_invalidator");
        task_retries!("kimmy.task.retries.webhook_dispatcher", "webhook_dispatcher");

        // One instrument per progress writer, in the same shape (ADR-187). A
        // writer this node does not run observes nothing, as it has no row on
        // `/metrics`; the index is the writer's place in `PROGRESS_WRITERS`,
        // which `every_progress_writer_reaches_the_bridge` holds.
        macro_rules! task_progress_age {
            ($name:literal, $slot:literal, $task:literal) => {{
                let snapshot = snapshot.clone();
                let _ = meter
                    .u64_observable_gauge($name)
                    .with_unit("s")
                    .with_description(concat!(
                        "Seconds since the ",
                        $task,
                        " writer last completed its work, computed at export; since the process \
                         started before the first. Read the gauges it sets only while this is \
                         fresh."
                    ))
                    .with_callback(move |observer| {
                        if let Some(age) = snapshot().and_then(|s| s.task_progress_age_secs[$slot]) {
                            observer.observe(age, &[]);
                        }
                    })
                    .build();
            }};
        }
        task_progress_age!("kimmy.task.progress_age.drop_purger", 0, "drop_purger");
        task_progress_age!("kimmy.task.progress_age.embedding_worker", 1, "embedding_worker");
        task_progress_age!("kimmy.task.progress_age.replication", 2, "replication");
        task_progress_age!("kimmy.task.progress_age.stall_probe", 3, "stall_probe");
        task_progress_age!("kimmy.task.progress_age.summary_worker", 4, "summary_worker");
        task_progress_age!("kimmy.task.progress_age.ttl_expiry", 5, "ttl_expiry");
        task_progress_age!("kimmy.task.progress_age.webhook_dispatcher", 6, "webhook_dispatcher");
        task_progress_age!("kimmy.task.progress_age.yield_evaluator", 7, "yield_evaluator");

        observe!(
            u64_observable_counter,
            "kimmy.responses.2xx",
            "{response}",
            "HTTP responses with a 2xx status.",
            responses_2xx
        );
        observe!(
            u64_observable_counter,
            "kimmy.responses.4xx",
            "{response}",
            "HTTP responses with a 4xx status.",
            responses_4xx
        );
        observe!(
            u64_observable_counter,
            "kimmy.responses.5xx",
            "{response}",
            "HTTP responses with a 5xx status.",
            responses_5xx
        );
        observe!(
            u64_observable_counter,
            "kimmy.authz.denied",
            "{decision}",
            "Operations refused by RBAC.",
            authz_denied
        );
        observe!(
            u64_observable_counter,
            "kimmy.auth.failures",
            "{attempt}",
            "Rejected credentials and tokens.",
            auth_failures
        );
        observe!(
            u64_observable_counter,
            "kimmy.rate_limited",
            "{request}",
            "Requests refused by a rate limit.",
            rate_limited
        );
        observe!(
            u64_observable_counter,
            "kimmy.rate_limited.principal",
            "{request}",
            "Authenticated requests refused by the per-principal rate limit.",
            rate_limited_principal
        );
        observe!(u64_observable_counter, "kimmy.backups", "{backup}", "Backups served.", backups);
        // `kimmy_backup_duration_seconds` is a histogram and its buckets stay
        // on `/metrics`, as the other histograms' do (see `NOT_BRIDGED`); its
        // sum is observable and is carried here, and `kimmy.backups` above is
        // its count, so a collector has the mean (ADR-170).
        observe!(
            f64_observable_counter,
            "kimmy.backup.duration_seconds",
            "s",
            "Seconds spent producing backups: the walk of the whole store and its spill to disk. Divide by kimmy.backups for the mean.",
            |s| s.backup_duration_sum_us as f64 / 1e6
        );
        observe!(
            u64_observable_counter,
            "kimmy.ttl.expired",
            "{document}",
            "Documents deleted by a TTL index.",
            ttl_expired
        );
        observe!(
            u64_observable_counter,
            "kimmy.index.unkeyed",
            "{document}",
            "Documents stored under an index that could not key them, rechecked on every scan of that index instead.",
            index_unkeyed
        );
        observe!(
            u64_observable_counter,
            "kimmy.index.unkeyed_refusals",
            "{write}",
            "Local writes and index creates refused because an index on this member could not key a document.",
            index_unkeyed_refusals
        );
        observe!(
            u64_observable_counter,
            "kimmy.ttl.skipped",
            "{document}",
            "Expiry candidates refused because the document was refreshed first.",
            ttl_skipped
        );
        observe!(
            u64_observable_counter,
            "kimmy.ttl.skipped_filter",
            "{document}",
            "Expiry candidates not deleted because the TTL index's partial filter, evaluated as find evaluates it, no longer selected the document.",
            ttl_skipped_filter
        );
        observe!(
            u64_observable_counter,
            "kimmy.webhook.delivered",
            "{batch}",
            "Webhook batches an endpoint accepted.",
            webhook_delivered
        );
        observe!(
            u64_observable_counter,
            "kimmy.webhook.failed",
            "{batch}",
            "Webhook batches an endpoint refused or did not answer.",
            webhook_failed
        );
        observe!(
            u64_observable_counter,
            "kimmy.webhook.events",
            "{event}",
            "Change events pushed to endpoints.",
            webhook_events
        );
        observe!(
            u64_observable_counter,
            "kimmy.webhook.dead_lettered",
            "{event}",
            "Change events written to a dead-letter collection after reaching maxAttempts consecutive delivery failures.",
            webhook_dead_lettered
        );
        observe!(
            u64_observable_counter,
            "kimmy.webhook.dropped",
            "{event}",
            "Change events dropped after reaching maxAttempts consecutive delivery failures with no deadLetterCollection.",
            webhook_dropped
        );
        observe!(
            u64_observable_gauge,
            "kimmy.webhook.subscriptions.active",
            "{subscription}",
            "Active subscriptions, counted from this node's registry at export.",
            webhook_active
        );
        observe!(
            u64_observable_gauge,
            "kimmy.webhook.subscriptions.unreadable",
            "{subscription}",
            "Registry records that do not decode as a subscription, counted at export.",
            webhook_unreadable
        );
        observe!(
            u64_observable_gauge,
            "kimmy.webhook.subscriptions.stalled.waiting",
            "{subscription}",
            "Subscriptions sent nothing until this node holds a write their receiver was shown.",
            webhook_waiting
        );
        observe!(
            u64_observable_gauge,
            "kimmy.webhook.subscriptions.stalled.unreachable",
            "{subscription}",
            "Subscriptions whose endpoint did not take this node's last delivery.",
            webhook_unreachable
        );
        observe!(
            u64_observable_gauge,
            "kimmy.webhook.backlog",
            "s",
            "Age of the oldest undelivered event, across subscriptions this node owns.",
            webhook_backlog_secs
        );
        observe!(
            f64_observable_gauge,
            "kimmy.durable_cursor.lag_seconds",
            "s",
            "Maximum lag in seconds across active durable cursors on this member, to the millisecond. 0 when none exist or all are caught up.",
            |s| s.durable_cursor_lag_ms as f64 / 1e3
        );
        observe!(
            u64_observable_gauge,
            "kimmy.cluster.members",
            "{node}",
            "Peers this node's SWIM membership considers alive, counted at export.",
            cluster_members
        );
        // To the millisecond since ADR-175, so a floating-point gauge where it
        // was an integer one: whole seconds could not read an effect of a few.
        observe!(
            f64_observable_gauge,
            "kimmy.replication.lag",
            "s",
            "Seconds this node trails its peers, to the millisecond, computed when read from each peer's last advertised vector, successful round or not. Reads 0 once every peer's advertised entries are here.",
            |s| s.replication_lag_ms as f64 / 1e3
        );
        // Where sync pulls spend their time (ADR-175). The two histograms'
        // buckets stay on `/metrics` (see `NOT_BRIDGED`); each phase's sum and
        // the pull count are observable, and are what a collector divides for
        // the mean, one instrument per phase as ADR-159 carries the holders.
        // The phases share one count: every pull observes all three.
        observe!(
            f64_observable_counter,
            "kimmy.sync.pull_seconds.serve",
            "s",
            "Seconds sync pulls spent from asking a peer for a window to holding it: the peer's walk of its oplog and the wire.",
            |s| s.sync_pulls.serve.sum_us as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.sync.pull_seconds.wait",
            "s",
            "Seconds sync pulls spent applying their window waiting for this node's single writer.",
            |s| s.sync_pulls.wait.sum_us as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.sync.pull_seconds.apply",
            "s",
            "Seconds sync pulls spent applying their window, less the wait for the writer: the entries' work, the commits and their appends to the commit log.",
            |s| s.sync_pulls.apply.sum_us as f64 / 1e6
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.pulls",
            "{pull}",
            "Sync pulls of a peer's oplog: the count of each kimmy.sync.pull_seconds phase.",
            |s| s.sync_pulls.serve.count
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.pulled_entries",
            "{entry}",
            "Entries sync pulls carried from peers. Against kimmy.sync.pull_seconds.apply, the cost of applying one.",
            |s| s.sync_pulls.entries
        );
        observe!(
            f64_observable_counter,
            "kimmy.sync.entry_wait_seconds",
            "s",
            "Seconds the oldest entry each sync pull carried that this node lacked had waited when the pull arrived. Divide by kimmy.sync.entry_waits for the mean.",
            |s| s.sync_pulls.entry_wait.sum_us as f64 / 1e6
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.entry_waits",
            "{pull}",
            "Sync pulls whose oldest lacked entry's wait was observed in kimmy.sync.entry_wait_seconds.",
            |s| s.sync_pulls.entry_wait.count
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.entry_wait_ahead",
            "{pull}",
            "Sync pulls whose oldest lacked entry was stamped ahead of this node's clock, so its wait could not be observed: clock skew between members.",
            |s| s.sync_pulls.entry_wait_ahead
        );
        // How each contact ended, one instrument per label value, in
        // `ContactEnd::ALL` order.
        use kimmy_cluster::ContactEnd;
        observe!(
            u64_observable_counter,
            "kimmy.sync.contacts.caught_up",
            "{contact}",
            "Sync contacts whose last pull did not come back truncated.",
            |s| s.sync_pulls.contacts[ContactEnd::CaughtUp.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.contacts.budget",
            "{contact}",
            "Sync contacts that ended truncated because the next pull would not fit in the tick: a backlog carried into the next tick.",
            |s| s.sync_pulls.contacts[ContactEnd::Budget.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.contacts.ceiling",
            "{contact}",
            "Sync contacts that ended truncated with time left, at the most pulls one contact may make.",
            |s| s.sync_pulls.contacts[ContactEnd::Ceiling.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.contacts.failed",
            "{contact}",
            "Sync contacts ended by a pull that failed.",
            |s| s.sync_pulls.contacts[ContactEnd::Failed.slot()]
        );
        // Accept errors that were a listener's own, one instrument per
        // listener as the responses are per class.
        observe!(
            u64_observable_counter,
            "kimmy.accept.errors.cluster",
            "{error}",
            "Accept errors on the replication listener that were its own: out of file descriptors, buffers or memory.",
            |s| s.accept_errors[kimmy_cluster::AcceptListener::Cluster.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.accept.errors.http",
            "{error}",
            "Accept errors on the client-facing HTTP listener that were its own: out of file descriptors, buffers or memory.",
            |s| s.accept_errors[kimmy_cluster::AcceptListener::Http.slot()]
        );
        // What serving peers' windows cost this node (ADR-176). The walk
        // histogram's buckets stay on `/metrics` (see `NOT_BRIDGED`); its sum
        // is here and its count is the windows served.
        observe!(
            u64_observable_counter,
            "kimmy.sync.served_windows",
            "{window}",
            "Windows of this node's oplog walked for pulling peers; also the count of kimmy.sync.serve_walk_seconds.",
            |s| s.sync_serve.windows
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.served_entries",
            "{entry}",
            "Entries the windows this node served to peers carried.",
            |s| s.sync_serve.entries
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_passed_entries",
            "{entry}",
            "Entries the walks behind served windows examined and did not serve, mostly because the peer already held them.",
            |s| s.sync_serve.passed
        );
        observe!(
            f64_observable_counter,
            "kimmy.sync.serve_walk_seconds",
            "s",
            "Seconds this node spent walking its oplog for windows served to peers, the wire not included.",
            |s| s.sync_serve.walk_sum_us as f64 / 1e6
        );
        observe!(
            f64_observable_counter,
            "kimmy.sync.serve_walk_read_seconds",
            "s",
            "Seconds the walks behind served windows spent reading pages of the storage file its cache did not hold.",
            |s| s.sync_serve.read_ns as f64 / 1e9
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_read_bytes",
            "By",
            "Bytes the walks behind served windows read from the storage file.",
            |s| s.sync_serve.read_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.violations.table_ready",
            "{state}",
            "1 when the unique-violations table is complete and /violations reads it; 0 while it is being completed and calls walk the oplog.",
            |s| u64::from(s.violations.ready)
        );
        observe!(
            u64_observable_counter,
            "kimmy.violations.backfill_rows",
            "{row}",
            "Oplog rows the background pass that completes the unique-violations table has read.",
            |s| s.violations.backfilled_rows
        );
        observe!(
            u64_observable_counter,
            "kimmy.violations.walk_path.table",
            "{call}",
            "/violations calls answered from the unique-violations table.",
            |s| s.violations.calls_from_table
        );
        observe!(
            u64_observable_counter,
            "kimmy.violations.walk_path.oplog",
            "{call}",
            "/violations calls answered by walking the retained oplog.",
            |s| s.violations.calls_from_oplog
        );
        observe!(
            u64_observable_counter,
            "kimmy.validation.warnings",
            "{write}",
            "Writes accepted although they fail their collection's validator, because its validationAction is warn.",
            validation_warnings
        );
        observe!(
            u64_observable_counter,
            "kimmy.validation.refusals",
            "{write}",
            "Writes refused because they fail their collection's validator and its validationAction is error.",
            validation_refusals
        );
        observe!(
            u64_observable_counter,
            "kimmy.validator.unparseable",
            "{validator}",
            "Stored validators this build could not parse; such a collection is not validated.",
            validators_unparseable
        );
        observe!(
            u64_observable_counter,
            "kimmy.aggregate.memory_limit_refusals",
            "{request}",
            "Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 413 because what they held passed aggregate.memory_limit_bytes.",
            aggregate_limit_refusals
        );
        observe!(
            u64_observable_counter,
            "kimmy.aggregate.memory_pool_refusals",
            "{request}",
            "Aggregations, and the finds, updates, deletes, find-and-modifies and filtered vector searches that hold the keys of an index range or the ids a filter admits (one counter for all of them), refused with 503 because the node's pool of aggregation memory was held by other requests.",
            aggregate_pool_refusals
        );
        observe!(
            u64_observable_gauge,
            "kimmy.aggregate.memory_pool_used_bytes",
            "By",
            "The BSON bytes of the pool of aggregation memory reserved by running aggregations and by what finds, writes and filtered vector searches hold now: the keys of an index range, the documents a write matches, the ids a filter admits.",
            aggregate_pool_used_bytes
        );
        observe!(
            u64_observable_counter,
            "kimmy.request.body_memory_refusals",
            "{request}",
            "Requests refused with 503 because the bodies of other requests had the memory that parsing and answering theirs, or the update of a very large document, takes.",
            request_body_refusals
        );
        observe!(
            u64_observable_gauge,
            "kimmy.request.body_memory_held_bytes",
            "By",
            "The memory held for the bodies of the requests that are parsed or answered now, as worked out from what is in them, and for updates of very large documents.",
            request_body_held_bytes
        );
        observe!(
            u64_observable_counter,
            "kimmy.page.memory_refusals",
            "{request}",
            "Finds of a large page and updates of a very large document refused with 503 because other pages and such updates had the memory.",
            page_memory_refusals
        );
        observe!(
            u64_observable_gauge,
            "kimmy.page.memory_held_bytes",
            "By",
            "The memory held for the pages of documents that are written or sent now, and for the updates of very large documents.",
            page_memory_held_bytes
        );
        observe!(
            u64_observable_counter,
            "kimmy.page.memory_taken_back",
            "{page}",
            "Pages of documents that were ended before their end because their clients had not read for 30 s and another request needed the memory.",
            page_memory_taken_back
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.serve.keys",
            "{window}",
            "Windows served by a peer pull that were read by the `keys` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Serve.slot()]
                [kimmy_storage::WalkPath::Keys.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.serve.linear",
            "{window}",
            "Windows served by a peer pull that were read by the `linear` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Serve.slot()]
                [kimmy_storage::WalkPath::Linear.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.serve.fallback_length",
            "{window}",
            "Windows served by a peer pull that were read by the `fallback_length` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Serve.slot()]
                [kimmy_storage::WalkPath::FallbackLength.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.serve.fallback_missing_body",
            "{window}",
            "Windows served by a peer pull that were read by the `fallback_missing_body` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Serve.slot()]
                [kimmy_storage::WalkPath::FallbackMissingBody.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.serve.fallback_error",
            "{window}",
            "Windows served by a peer pull that were read by the `fallback_error` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Serve.slot()]
                [kimmy_storage::WalkPath::FallbackError.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.push.keys",
            "{window}",
            "Windows served by a confirmation push that were read by the `keys` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Push.slot()]
                [kimmy_storage::WalkPath::Keys.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.push.linear",
            "{window}",
            "Windows served by a confirmation push that were read by the `linear` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Push.slot()]
                [kimmy_storage::WalkPath::Linear.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.push.fallback_length",
            "{window}",
            "Windows served by a confirmation push that were read by the `fallback_length` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Push.slot()]
                [kimmy_storage::WalkPath::FallbackLength.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.push.fallback_missing_body",
            "{window}",
            "Windows served by a confirmation push that were read by the `fallback_missing_body` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Push.slot()]
                [kimmy_storage::WalkPath::FallbackMissingBody.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_walk_path.push.fallback_error",
            "{window}",
            "Windows served by a confirmation push that were read by the `fallback_error` path.",
            |s| s.sync_serve.paths[kimmy_storage::ServeWalk::Push.slot()]
                [kimmy_storage::WalkPath::FallbackError.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.peers.eligible",
            "{peer}",
            "Live peers eligible to own work by the block they last sent.",
            |s| s.ownership.peers[kimmy_cluster::PeerState::Eligible.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.peers.ineligible_catching_up",
            "{peer}",
            "Live peers whose catching-up marker is set, which no class overrides.",
            |s| s.ownership.peers[kimmy_cluster::PeerState::IneligibleCatchingUp.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.peers.ineligible_yielding",
            "{peer}",
            "Live peers that have given up at least one class.",
            |s| s.ownership.peers[kimmy_cluster::PeerState::IneligibleYielding.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.peers.unknown",
            "{peer}",
            "Live peers this member holds no block from: an older version, or one not yet heard. Not candidates for webhooks or embeddings.",
            |s| s.ownership.peers[kimmy_cluster::PeerState::Unknown.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.peers.stale",
            "{peer}",
            "Live peers whose block is past its lease with no fresh one.",
            |s| s.ownership.peers[kimmy_cluster::PeerState::Stale.slot()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.yield.unconfirmed_peers.ttl",
            "{peer}",
            "Live peers that have not confirmed this member's yield of ttl by echoing its block.",
            |s| s.ownership.unconfirmed[0]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.yield.unconfirmed_peers.webhooks",
            "{peer}",
            "Live peers that have not confirmed this member's yield of webhooks by echoing its block.",
            |s| s.ownership.unconfirmed[1]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.yield.unconfirmed_peers.embeddings",
            "{peer}",
            "Live peers that have not confirmed this member's yield of embeddings by echoing its block.",
            |s| s.ownership.unconfirmed[2]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.yield.unconfirmed_peers.summaries",
            "{peer}",
            "Live peers that have not confirmed this member's yield of summaries by echoing its block.",
            |s| s.ownership.unconfirmed[3]
        );
        // The yield evaluator's series (ADR-213), one instrument per label
        // combination as every labelled series on this bridge is carried. The
        // names are built from the class and the label, and the guard that reads
        // this file by stem sees each family under its own prefix.
        for (ci, class) in ["ttl", "webhooks", "embeddings", "summaries"].into_iter().enumerate() {
            for (si, state) in kimmy_api::metrics::YIELD_STATES.into_iter().enumerate().take(3) {
                let snapshot = snapshot.clone();
                let _ = meter
                    .u64_observable_gauge(format!("kimmy.owner.class_state.{class}.{state}"))
                    .with_unit("1")
                    .with_description(format!(
                        "1 while the {class} class is {state} on this member, else 0."
                    ))
                    .with_callback(move |observer| {
                        if let Some(s) = snapshot() {
                            observer.observe(u64::from(s.ownership.evaluator.state[ci] == si), &[]);
                        }
                    })
                    .build();
            }
            for (ki, cause) in kimmy_api::metrics::YIELD_CAUSES.into_iter().enumerate() {
                let snapshot = snapshot.clone();
                let _ = meter
                    .u64_observable_gauge(format!("kimmy.owner.class_state.{class}.stalled.{cause}"))
                    .with_unit("1")
                    .with_description(format!(
                        "1 while the {class} class is stalled on this member for the cause {cause}, else 0."
                    ))
                    .with_callback(move |observer| {
                        if let Some(s) = snapshot() {
                            let y = &s.ownership.evaluator;
                            observer.observe(u64::from(y.state[ci] == 3 && y.cause[ci] == ki + 1), &[]);
                        }
                    })
                    .build();
            }
            let gauge =
                |name: String,
                 unit: &'static str,
                 description: String,
                 read: fn(&kimmy_api::metrics::YieldReading, usize) -> u64| {
                    let snapshot = snapshot.clone();
                    let _ = meter
                        .u64_observable_gauge(name)
                        .with_unit(unit)
                        .with_description(description)
                        .with_callback(move |observer| {
                            if let Some(s) = snapshot() {
                                observer.observe(read(&s.ownership.evaluator, ci), &[]);
                            }
                        })
                        .build();
                };
            gauge(
                format!("kimmy.owner.class_owned.{class}"),
                "{item}",
                format!("Items of the {class} class this member owned at its last owner check."),
                |y, i| y.owned[i],
            );
            gauge(
                format!("kimmy.yielding.{class}"),
                "1",
                format!("1 while this member advertises that it yields {class}."),
                |y, i| u64::from(y.yielding[i]),
            );
            for (ri, reason) in
                ["switched_off", "shared_fault", "no_target", "cap"].into_iter().enumerate()
            {
                let snapshot = snapshot.clone();
                let _ = meter
                    .u64_observable_gauge(format!("kimmy.yield.suppressed.{class}.{reason}"))
                    .with_unit("1")
                    .with_description(format!(
                        "1 while a stalled {class} class is not yielding because of {reason}."
                    ))
                    .with_callback(move |observer| {
                        if let Some(s) = snapshot() {
                            observer
                                .observe(u64::from(s.ownership.evaluator.suppressed[ci][ri]), &[]);
                        }
                    })
                    .build();
            }
            let counter = |name: String,
                           description: String,
                           read: Box<
                dyn Fn(&kimmy_api::metrics::YieldReading) -> u64 + Send + Sync,
            >| {
                let snapshot = snapshot.clone();
                let _ = meter
                    .u64_observable_counter(name)
                    .with_unit("{event}")
                    .with_description(description)
                    .with_callback(move |observer| {
                        if let Some(s) = snapshot() {
                            observer.observe(read(&s.ownership.evaluator), &[]);
                        }
                    })
                    .build();
            };
            for (di, direction) in ["yield", "reclaim", "withdraw"].into_iter().enumerate() {
                counter(
                    format!("kimmy.yield.transitions.{class}.{direction}"),
                    format!(
                        "Times this member made the {direction} transition of the {class} class."
                    ),
                    Box::new(move |y| y.transitions[ci][di]),
                );
            }
            for (vi, verdict) in ["good", "bad", "idle", "neutral", "void"].into_iter().enumerate()
            {
                counter(
                    format!("kimmy.yield.observations.{class}.{verdict}"),
                    format!("Evaluator ticks that counted the {class} class as {verdict}."),
                    Box::new(move |y| y.observations[ci][vi]),
                );
            }
            for (ki, kind) in kimmy_api::metrics::YIELD_FAULT_KINDS.into_iter().enumerate() {
                counter(
                    format!("kimmy.yield.faults.{class}.{kind}"),
                    format!("{kind} faults counted against the {class} class by its heartbeat."),
                    Box::new(move |y| y.faults[ci][ki]),
                );
            }
        }
        observe!(
            u64_observable_counter,
            "kimmy.yield.evaluator.ticks",
            "{tick}",
            "Ticks the yield evaluator has made.",
            |s| s.ownership.evaluator.ticks
        );
        observe!(
            u64_observable_gauge,
            "kimmy.runtime.responsive",
            "1",
            "1 while this member's runtime has not stalled for the last six judged evaluator ticks.",
            |s| u64::from(s.ownership.evaluator.responsive)
        );
        observe!(
            u64_observable_gauge,
            "kimmy.writer.wedged",
            "1",
            "1 while the single writer has been held past the wedge bound by a hold whose length is judged (ADR-220).",
            |s| u64::from(s.ownership.evaluator.writer_wedged)
        );
        observe!(
            f64_observable_gauge,
            "kimmy.writer.hold_age",
            "s",
            "How long the hold that has the single writer had lasted at the evaluator's last judged tick; 0 when the writer was free or held by an index build or drop.",
            |s| s.ownership.evaluator.writer_hold_age_ms as f64 / 1000.0
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ownership.yield.enabled",
            "1",
            "1 unless KIMMY_OWNERSHIP_YIELD=off keeps this member from setting its own yield bits.",
            |s| u64::from(s.ownership.evaluator.enabled)
        );
        observe!(
            u64_observable_gauge,
            "kimmy.yield.probation",
            "1",
            "1 when this start began in probation.",
            |s| u64::from(s.ownership.evaluator.probation)
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ttl.collections.owned",
            "{collection}",
            "TTL collections this member expires.",
            |s| s.ownership.ttl_collections[0]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ttl.collections.owed_elsewhere",
            "{collection}",
            "TTL collections another member expires.",
            |s| s.ownership.ttl_collections[1]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ttl.collections.unowned_no_holder",
            "{collection}",
            "TTL collections no member is known to hold the index and be able to expire.",
            |s| s.ownership.ttl_collections[2]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.ttl.collections.unowned_catching_up",
            "{collection}",
            "TTL collections whose every known holder is catching up, so expiry waits.",
            |s| s.ownership.ttl_collections[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ownership.facts_undecodable",
            "{block}",
            "Blocks a peer sent about itself that did not decode and were treated as none.",
            |s| s.ownership.undecodable
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.none",
            "{state}",
            "This member is not catching up. One of seven, exactly one is 1.",
            |s| u64::from(s.ownership.catching_up == kimmy_cluster::catchup::slot_of("none"))
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.seeded_empty",
            "{state}",
            "This member created its store in a cluster it has seeds for, and has not yet caught up. One of seven, exactly one is 1.",
            |s| u64::from(
                s.ownership.catching_up == kimmy_cluster::catchup::slot_of("seeded_empty")
            )
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.restored",
            "{state}",
            "This member was restored, or writes it made are missing, and has not yet caught up. One of seven, exactly one is 1.",
            |s| u64::from(s.ownership.catching_up == kimmy_cluster::catchup::slot_of("restored"))
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.snapshot",
            "{state}",
            "A peer's oplog no longer covers this member, and a whole-database snapshot is under way. One of seven, exactly one is 1.",
            |s| u64::from(s.ownership.catching_up == kimmy_cluster::catchup::slot_of("snapshot"))
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.unknown",
            "{state}",
            "The catching-up marker is set and either no peer that could say has been reached within the wait, or a member listed live has not answered the replay of this member's own origin past it: serving, with owner work off. One of seven, exactly one is 1.",
            |s| u64::from(s.ownership.catching_up == kimmy_cluster::catchup::slot_of("unknown"))
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.restore_guard",
            "{state}",
            "This member's mistaken-restore guard holds it, marked or not: a restore not yet let in, which serves no client and does no owner work. One of seven, exactly one is 1.",
            |s| u64::from(
                s.ownership.catching_up == kimmy_cluster::catchup::slot_of("restore_guard")
            )
        );
        observe!(
            u64_observable_gauge,
            "kimmy.catching_up.halted",
            "{state}",
            "This host is halted (ADR-274) and serves only its probes and its scrape until it is recovered; it covers every other state. One of seven, exactly one is 1.",
            |s| u64::from(s.ownership.catching_up == kimmy_cluster::catchup::slot_of("halted"))
        );
        observe!(
            u64_observable_gauge,
            "kimmy.spent_lives_waits_for.older_build",
            "{node}",
            "Members of a build before 0.76.0 that this member waits for before it drops spent lives (ADR-321).",
            |s| s.ownership.spent_lives_waits[0]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.spent_lives_waits_for.knows_older_build",
            "{node}",
            "Members that said last that they know one of a build before 0.76.0, which this member waits for before it drops spent lives (ADR-321).",
            |s| s.ownership.spent_lives_waits[1]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.spent_lives_waits_for.not_heard",
            "{node}",
            "Members that have not said yet what they can or hold, which this member waits for before it drops spent lives (ADR-321).",
            |s| s.ownership.spent_lives_waits[2]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.spent_lives_waits_for.never_met",
            "{node}",
            "Nodes that wrote within the join retention and that this process does not know, which this member waits for before it drops spent lives (ADR-321).",
            |s| s.ownership.spent_lives_waits[3]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.spent_lives_waits_for.unnamed",
            "1",
            "1 while this member keeps spent lives (ADR-321) because of a node that there may be and that it cannot name.",
            |s| s.ownership.spent_lives_waits[4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.failures",
            "{round}",
            "Anti-entropy rounds against a peer that failed, any cause.",
            sync_failures
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.peers_backing_off",
            "{peer}",
            "Peers this node is currently backing off from after failed rounds.",
            sync_peers_backing_off
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_refused",
            "{change}",
            "Replicated schema changes this node could not apply to its own data and skipped.",
            sync_ddl_refused
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_declined",
            "{change}",
            "Replicated index drops this node declined as older than the index standing under the name here, and had not already recorded; a re-served replay is not counted.",
            sync_ddl_declined
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_applied.pull",
            "{change}",
            "Replicated schema changes this node applied from windows it pulled, not counting those whose entry it already held.",
            sync_ddl_applied_pull
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_applied.push",
            "{change}",
            "Replicated schema changes this node applied from windows a peer pushed to confirm a change, not counting those whose entry it already held.",
            sync_ddl_applied_push
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_held.pull",
            "{change}",
            "Replicated schema changes in windows this node pulled that it already held, entry and all: not applied again, and their append committed nothing.",
            sync_ddl_held_pull
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_held.push",
            "{change}",
            "Replicated schema changes in windows a peer pushed that this node already held, entry and all: not applied again, and their append committed nothing.",
            sync_ddl_held_push
        );
        // Each way a schema-change confirmation ends, one instrument per
        // label value, in `ConfirmOutcome::ALL` order (ADR-191).
        use kimmy_cluster::ConfirmOutcome;
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.confirmed",
            "{confirmation}",
            "Schema-change confirmations on a member that ended confirmed.",
            |s| s.ddl_confirmations[ConfirmOutcome::Confirmed.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.refused",
            "{confirmation}",
            "Schema-change confirmations on a member that ended refused.",
            |s| s.ddl_confirmations[ConfirmOutcome::Refused.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.timeout",
            "{confirmation}",
            "Schema-change confirmations on a member that ended timeout.",
            |s| s.ddl_confirmations[ConfirmOutcome::Timeout.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.failed",
            "{confirmation}",
            "Schema-change confirmations on a member that ended failed.",
            |s| s.ddl_confirmations[ConfirmOutcome::Failed.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.unreached",
            "{confirmation}",
            "Schema-change confirmations on a member that ended unreached.",
            |s| s.ddl_confirmations[ConfirmOutcome::Unreached.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.purging",
            "{confirmation}",
            "Schema-change confirmations on a member that ended purging.",
            |s| s.ddl_confirmations[ConfirmOutcome::Purging.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.stopped_unknown",
            "{confirmation}",
            "Schema-change confirmations on a member that ended stopped_unknown.",
            |s| s.ddl_confirmations[ConfirmOutcome::StoppedUnknown.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.other_member",
            "{confirmation}",
            "Schema-change confirmations on a member that ended other_member.",
            |s| s.ddl_confirmations[ConfirmOutcome::OtherMember.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.task_ended",
            "{confirmation}",
            "Schema-change confirmations on a member that ended task_ended.",
            |s| s.ddl_confirmations[ConfirmOutcome::TaskEnded.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.backoff",
            "{confirmation}",
            "Schema-change confirmations on a member that ended backoff.",
            |s| s.ddl_confirmations[ConfirmOutcome::Backoff.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.cancelled",
            "{confirmation}",
            "Schema-change confirmations on a member that ended cancelled.",
            |s| s.ddl_confirmations[ConfirmOutcome::Cancelled.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirmations.clock_refused",
            "{confirmation}",
            "Schema-change confirmations on a member that ended clock_refused.",
            |s| s.ddl_confirmations[ConfirmOutcome::ClockRefused.slot()]
        );
        // Each reason a peer connection failed to be served, one instrument
        // per label value, in `ServeFailure::ALL` order.
        use kimmy_cluster::ServeFailure;
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.io",
            "{connection}",
            "Peer replication connections this node failed to serve because reading or writing the connection failed.",
            |s| s.sync_serve_failures[ServeFailure::Io.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.timeout",
            "{connection}",
            "Peer replication connections this node failed to serve because a bounded wait ran out mid-exchange: the handshake, a frame that stopped arriving, or an answer the peer stopped reading.",
            |s| s.sync_serve_failures[ServeFailure::Timeout.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.malformed",
            "{connection}",
            "Peer replication connections this node failed to serve on a frame it could not read or accept.",
            |s| s.sync_serve_failures[ServeFailure::Malformed.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.local",
            "{connection}",
            "Peer replication connections this node failed to serve because its own storage failed answering.",
            |s| s.sync_serve_failures[ServeFailure::Local.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.unauthenticated",
            "{connection}",
            "Peer replication connections this node refused because the peer failed the shared-secret proof or hung up on reading this node's.",
            |s| s.sync_serve_failures[ServeFailure::Unauthenticated.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.fault",
            "{connection}",
            "Peer replication connections that ended with the peer reporting a fault of its own.",
            |s| s.sync_serve_failures[ServeFailure::Fault.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.binding",
            "{connection}",
            "Peer replication connections refused because the TLS session gave no channel binding.",
            |s| s.sync_serve_failures[ServeFailure::Binding.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.release",
            "{connection}",
            "Peer replication connections refused at the handshake because the peer runs another release.",
            |s| s.sync_serve_failures[ServeFailure::Release.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.serve_failures.idle",
            "{connection}",
            "Peer replication connections ended because they sent no request for the idle bound.",
            |s| s.sync_serve_failures[ServeFailure::Idle.slot()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.ddl.confirm_pushes",
            "{push}",
            "Windows pushed to members to confirm schema changes; at most one in flight per member.",
            ddl_confirm_pushes
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.inbound.served",
            "{page}",
            "Restored-member replay pages, inbound, served (ADR-212).",
            |s| s.replay[0][0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.inbound.applied",
            "{page}",
            "Restored-member replay pages, inbound, applied (ADR-212).",
            |s| s.replay[0][1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.inbound.refused",
            "{page}",
            "Restored-member replay pages, inbound, refused (ADR-212).",
            |s| s.replay[0][2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.inbound.ack_timeout",
            "{page}",
            "Restored-member replay pages, inbound, ack_timeout (ADR-212).",
            |s| s.replay[0][3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.inbound.stalled",
            "{page}",
            "Restored-member replay pages, inbound, stalled (ADR-212).",
            |s| s.replay[0][4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.outbound.served",
            "{page}",
            "Restored-member replay pages, outbound, served (ADR-212).",
            |s| s.replay[1][0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.outbound.applied",
            "{page}",
            "Restored-member replay pages, outbound, applied (ADR-212).",
            |s| s.replay[1][1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.outbound.refused",
            "{page}",
            "Restored-member replay pages, outbound, refused (ADR-212).",
            |s| s.replay[1][2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.outbound.ack_timeout",
            "{page}",
            "Restored-member replay pages, outbound, ack_timeout (ADR-212).",
            |s| s.replay[1][3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.replay.outbound.stalled",
            "{page}",
            "Restored-member replay pages, outbound, stalled (ADR-212).",
            |s| s.replay[1][4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.ddl_relogged",
            "{change}",
            "Schema changes a snapshot restore appended to this node's oplog so that it can serve them onward.",
            sync_ddl_relogged
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.horizon_state_held",
            "{pull}",
            "Pulls refused because the window would have crossed history held only as a snapshot's state.",
            sync_horizon_state_held
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.unsendable",
            "{ask}",
            "Asks of a peer not answered with what was asked for, because an oplog entry or a document with its merge state is larger than a frame.",
            sync_unsendable
        );
        observe!(
            u64_observable_counter,
            "kimmy.tls.reloads.ok",
            "{reload}",
            "Certificate reloads that succeeded.",
            tls_reloads_ok
        );
        observe!(
            u64_observable_counter,
            "kimmy.tls.reloads.failed",
            "{reload}",
            "Certificate reloads that failed, leaving the one in use serving.",
            tls_reloads_failed
        );
        observe!(
            u64_observable_counter,
            "kimmy.jwks.refresh.ok",
            "{refresh}",
            "OIDC signing-key refreshes that succeeded.",
            jwks_refresh_ok
        );
        observe!(
            u64_observable_counter,
            "kimmy.jwks.refresh.failed",
            "{refresh}",
            "OIDC signing-key refreshes that failed, leaving the key set in use verifying.",
            jwks_refresh_failed
        );

        // The divergence pair (ADR-133, ADR-135). The gauge alone is not
        // readable: a `0` is *checked and the peers agree* or *not checked at
        // all*, and the two counters are what tell those apart, so a collector
        // that received one without the others would be in the state the
        // operations guide tells an operator not to reason from. The labelled
        // Prometheus series becomes two instrument names, which is how every
        // other labelled series here is bridged.
        observe!(
            u64_observable_gauge,
            "kimmy.sync.divergent_collections",
            "{collection}",
            "Collections the cross-member divergence check currently has confirmed as divergent.",
            sync_divergent_collections
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_checks.ran",
            "{contact}",
            "Peer contacts whose round ran the cross-member divergence check.",
            sync_divergence_checks
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_checks.skipped",
            "{contact}",
            "Rounds that did not run the check: the pull was truncated by the batch cap, or the round failed.",
            sync_divergence_skips
        );
        // The count half's own pair, and the age of the gauge's reading
        // (ADR-145). Same argument as the pair above, one level further
        // down: `ran` rising says the check ran, and says nothing about
        // whether the half that compares a document count ever did against
        // a peer permanently behind; and a member whose rounds all fail
        // moves neither counter while the gauge holds its last value, which
        // the age is the one series to say. The age is computed when the
        // snapshot is taken, from the instant the loop last reported
        // (ADR-154), so this export and a `/metrics` scrape at the same
        // moment read the same number, and both keep rising through a tick
        // of the loop that never ends.
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_count_probes.compared",
            "{contact}",
            "Checked peer contacts in which the count half of the divergence check compared the probed collection's document count against the peer's.",
            sync_divergence_count_compared
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_count_probes.deferred",
            "{contact}",
            "Checked peer contacts in which the count half was deferred because one member was behind the other and still catching up.",
            sync_divergence_count_deferred
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.digest_divergent_collections",
            "{collection}",
            "Collections the cut digest currently has confirmed as divergent from a peer; also counted in kimmy.sync.divergent_collections.",
            sync_digest_divergent_collections
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.applied",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (applied: a repair ran to its end).",
            |s| s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::Applied.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.too_large",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (too_large: the collection was too large for the gate).",
            |s| s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::TooLarge.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.abandoned",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (abandoned: three rounds applied nothing).",
            |s| s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::Abandoned.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.transient",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (transient: it ended without a result to judge).",
            |s| s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::Transient.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.skipped_count_repair",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (skipped_count_repair: a count repair of the collection stands).",
            |s| s.sync_digest_repairs
                [kimmy_cluster::DigestRepairOutcome::SkippedCountRepair.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repairs.disabled",
            "{repair}",
            "Document repairs of a confirmed cut-digest finding, for this outcome (disabled: cluster.divergence_repair is off).",
            |s| s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::Disabled.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_judgements.effective",
            "{repair}",
            "What the loop guard made of a document repair, for this result (effective: the digests matched).",
            |s| s.sync_digest_repair_judgements[kimmy_cluster::Judgement::Effective.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_judgements.ineffective",
            "{repair}",
            "What the loop guard made of a document repair, for this result (ineffective: they differed).",
            |s| s.sync_digest_repair_judgements[kimmy_cluster::Judgement::Ineffective.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_judgements.unjudged",
            "{repair}",
            "What the loop guard made of a document repair, for this result (unjudged: no compared digest in time).",
            |s| s.sync_digest_repair_judgements[kimmy_cluster::Judgement::Unjudged.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_judgements.recurring",
            "{repair}",
            "What the loop guard made of a document repair, for this result (recurring: the collection was stopped).",
            |s| s.sync_digest_repair_judgements[kimmy_cluster::Judgement::Recurring.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_rows.applied",
            "{row}",
            "Rows of the pages a document repair pulled, for this result (applied).",
            |s| s.sync_digest_repair_rows[kimmy_cluster::RowResult::Applied.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_rows.created",
            "{row}",
            "Rows of the pages a document repair pulled, for this result (created).",
            |s| s.sync_digest_repair_rows[kimmy_cluster::RowResult::Created.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_rows.left",
            "{row}",
            "Rows of the pages a document repair pulled, for this result (left).",
            |s| s.sync_digest_repair_rows[kimmy_cluster::RowResult::Left.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_rows.left_tombstone",
            "{row}",
            "Rows of the pages a document repair pulled, for this result (left_tombstone).",
            |s| s.sync_digest_repair_rows[kimmy_cluster::RowResult::LeftTombstone.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_repair_rows.superseded",
            "{row}",
            "Rows of the pages a document repair pulled, for this result (superseded).",
            |s| s.sync_digest_repair_rows[kimmy_cluster::RowResult::Superseded.index()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.digest_repair_stopped_collections",
            "{collection}",
            "Collections whose document repair the loop guard has stopped for recurring.",
            sync_digest_repair_stopped_collections
        );
        observe!(
            u64_observable_gauge,
            "kimmy.gc.tombstone_horizon",
            "s",
            "The collected-through horizon, as a Unix time in seconds: the cutoff of the last retention pass that removed a tombstone, or this build's reset at open.",
            gc_tombstone_horizon_seconds
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.divergence_repair_enabled",
            "1",
            "1 when cluster.divergence_repair is on, 0 when this member only detects.",
            sync_divergence_repair_enabled
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repairs.applied",
            "{repair}",
            "Definition repairs of a confirmed definition finding, for this outcome (applied).",
            |s| s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::Applied.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repairs.too_large",
            "{repair}",
            "Definition repairs of a confirmed definition finding, for this outcome (too_large).",
            |s| s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::TooLarge.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repairs.abandoned",
            "{repair}",
            "Definition repairs of a confirmed definition finding, for this outcome (abandoned).",
            |s| s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::Abandoned.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repairs.transient",
            "{repair}",
            "Definition repairs of a confirmed definition finding, for this outcome (transient).",
            |s| s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::Transient.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repairs.disabled",
            "{repair}",
            "Definition repairs of a confirmed definition finding, for this outcome (disabled).",
            |s| s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::Disabled.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_judgements.effective",
            "{repair}",
            "What the loop guard made of a definition repair, for this result (effective).",
            |s| s.sync_definition_repair_judgements
                [kimmy_cluster::DefinitionJudgement::Effective.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_judgements.ineffective",
            "{repair}",
            "What the loop guard made of a definition repair, for this result (ineffective).",
            |s| s.sync_definition_repair_judgements
                [kimmy_cluster::DefinitionJudgement::Ineffective.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_judgements.explained",
            "{repair}",
            "What the loop guard made of a definition repair, for this result (explained).",
            |s| s.sync_definition_repair_judgements
                [kimmy_cluster::DefinitionJudgement::Explained.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_judgements.unjudged",
            "{repair}",
            "What the loop guard made of a definition repair, for this result (unjudged).",
            |s| s.sync_definition_repair_judgements
                [kimmy_cluster::DefinitionJudgement::Unjudged.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.built",
            "{index}",
            "Indexes a definition repair's page came to, for this result (built).",
            |s| s.sync_definition_repair_indexes[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.refused",
            "{index}",
            "Indexes a definition repair's page came to, for this result (refused).",
            |s| s.sync_definition_repair_indexes[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.rival",
            "{index}",
            "Indexes a definition repair's page came to, for this result (rival).",
            |s| s.sync_definition_repair_indexes[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.unique",
            "{index}",
            "Indexes a definition repair's page came to, for this result (unique).",
            |s| s.sync_definition_repair_indexes[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.ttl",
            "{index}",
            "Indexes a definition repair's page came to, for this result (ttl).",
            |s| s.sync_definition_repair_indexes[4]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.history",
            "{index}",
            "Indexes a definition repair's page came to, for this result (history).",
            |s| s.sync_definition_repair_indexes[5]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.tombstoned",
            "{index}",
            "Indexes a definition repair's page came to, for this result (tombstoned).",
            |s| s.sync_definition_repair_indexes[6]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.ambiguous",
            "{index}",
            "Indexes a definition repair's page came to, for this result (ambiguous).",
            |s| s.sync_definition_repair_indexes[7]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.gone",
            "{index}",
            "Indexes a definition repair's page came to, for this result (gone).",
            |s| s.sync_definition_repair_indexes[8]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.definition_repair_indexes.too_large",
            "{index}",
            "Indexes a definition repair's page came to, for this result (too_large).",
            |s| s.sync_definition_repair_indexes[9]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.compared",
            "{collection}",
            "Collections the cut digest compared against a peer's, with what either side had not yet processed set aside.",
            sync_digest_compared
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.unanswered",
            "{contact}",
            "Checked peer contacts whose peer returned no cut digest.",
            sync_digest_unanswered
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.probed",
            "{contact}",
            "Peer contacts asked with the cut alone, to learn whether the peer answers cut digests.",
            sync_digest_probed
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.bare_tombstone",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (bare_tombstone).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::BareTombstone.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.horizon",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (horizon).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Horizon.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.database_tombstone",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (database_tombstone).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::DatabaseTombstone.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.moved",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (moved).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Moved.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.uncovered_cap",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (uncovered_cap).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::UncoveredCap.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.budget",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (budget).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Budget.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.busy",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (busy).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Busy.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.incarnation",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (incarnation).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Incarnation.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.self_check_busy",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (self_check_busy).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::SelfCheckBusy.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.error",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (error).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Error.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.malformed",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (malformed).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Malformed.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_digest_probes.deferred.corrected",
            "{collection}",
            "Collections the cut digest did not compare, for this reason (corrected).",
            |s| s.sync_digest_deferred[kimmy_storage::Defer::Corrected.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.digest_drift",
            "{row}",
            "Kept digest rows a self-check found disagreeing with their records and corrected.",
            sync_digest_drift
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.definition_divergent_collections",
            "{collection}",
            "Collections the definition digest currently has confirmed as divergent from a peer (different index or vector definitions); also counted in kimmy.sync.divergent_collections.",
            sync_definition_divergent_collections
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.compared",
            "{collection}",
            "Collections whose definition digest was compared against a peer's.",
            sync_definition_compared
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.explained",
            "{collection}",
            "Collections whose definitions differed and a valid refusal hint covered every differing definition; never counted as compared.",
            sync_definition_explained
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.unanswered",
            "{contact}",
            "Checked peer contacts whose peer returned no definition digest.",
            sync_definition_unanswered
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.incarnation",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (incarnation).",
            |s| s.sync_definition_deferred[kimmy_storage::DefinitionDefer::Incarnation.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.database_tombstone",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (database_tombstone).",
            |s| s.sync_definition_deferred
                [kimmy_storage::DefinitionDefer::DatabaseTombstone.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.definition_above_cut",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (definition_above_cut).",
            |s| s.sync_definition_deferred
                [kimmy_storage::DefinitionDefer::DefinitionAboveCut.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.horizon",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (horizon).",
            |s| s.sync_definition_deferred[kimmy_storage::DefinitionDefer::Horizon.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.error",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (error).",
            |s| s.sync_definition_deferred[kimmy_storage::DefinitionDefer::Error.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.malformed",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (malformed).",
            |s| s.sync_definition_deferred[kimmy_storage::DefinitionDefer::Malformed.index()]
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.divergence_definition_probes.deferred.format",
            "{collection}",
            "Collections whose definition digest was not compared, for this reason (format).",
            |s| s.sync_definition_deferred[kimmy_storage::DefinitionDefer::Format.index()]
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.divergence_check_age",
            "s",
            "Seconds since the last peer contact in which the cross-member divergence check ran, computed at export; since the process started before the first, and 0 on a node without clustering.",
            sync_divergence_check_age_secs
        );
        // What a batch left rather than took, and the repairs that follow
        // (ADR-148): the series that move for a hole the lag gauge reads 0
        // through.
        observe!(
            u64_observable_counter,
            "kimmy.sync.entries_skipped.unknown_collection",
            "{batch}",
            "Sync batches stopped at an entry for a collection this node does not hold; re-served every round until a snapshot brings the collection.",
            sync_entries_skipped_unknown_collection
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.entries_skipped.beyond_advertised",
            "{entry}",
            "Replicated entries left for a later window because they sat above the vector the peer advertised before serving it.",
            sync_entries_skipped_beyond_advertised
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.entries_skipped.purge_pending",
            "{batch}",
            "Sync batches stopped at a replicated creation waiting for this node's drop purger; re-served from the same place until the purge is done.",
            sync_entries_skipped_purge_pending
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.entries_skipped.clock_refused",
            "{batch}",
            "Sync batches and snapshot pages stopped at an entry whose clock is past max_clock_skew_secs; re-served from the same place until the entry is due.",
            sync_entries_skipped_clock_refused
        );
        // The bindings of a swap's stage that waited for the stage's creation (ADR-272), all origins summed; the origin is on the
        // scrape.
        observe!(
            u64_observable_counter,
            "kimmy.register.waiting_for_stage",
            "{batch}",
            "Sync batches stopped at a binding of a swap's stage whose creation is not held here; re-served from the same place and taken once the creation arrives.",
            register_waiting_for_stage
        );
        // `kimmy_snapshot_documents_skipped_total{within_grant}` (ADR-272; Q6.6, C2c): one instrument per label value, each reading its own
        // element of one array, in the order of `SNAPSHOT_SKIP_LABELS`.
        observe!(
            u64_observable_counter,
            "kimmy.snapshot_documents_skipped.true",
            "{document}",
            "Documents a snapshot page carried that this member skipped for want of a collection, whose stamp the snapshot's grant covers: nothing will serve them again. 0 on a join.",
            |s| s.snapshot_documents_skipped[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.snapshot_documents_skipped.false",
            "{document}",
            "Documents a snapshot page carried that this member skipped for want of a collection, whose stamp is above the snapshot's grant: the entries route serves them. 0 on a join.",
            |s| s.snapshot_documents_skipped[1]
        );
        // `kimmy_snapshot_register_carry_bytes` (ADR-272): the size of this member's swap register carry, computed from the register itself.
        observe!(
            u64_observable_gauge,
            "kimmy.snapshot_register_carry_bytes",
            "By",
            "Size of this member's swap register carry, computed directly from its register tables (events in effect, stage rows, post-drop rows, and their names rows). Warned at a quarter and half of the 63 MiB budget (about 180,000 swaps cluster-wide).",
            |s| s.snapshot_register_carry_bytes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.snapshot.pull_age",
            "s",
            "Maximum age in seconds across held whole-database snapshot pulls, from the commit of each pull's first page; 0 when no whole-database pull is held.",
            |s| s.snapshot_pull_max_age_secs
        );
        // Resolutions of a swapped name that found the stored visibility row stale and computed the answer (ADR-272; Q6.6, the resolve row).
        observe!(
            u64_observable_counter,
            "kimmy.register.resolve_fallback",
            "{resolution}",
            "Resolutions of a swapped name answered from the register's events because the stored visibility row was stale or missing. 0 on a healthy member.",
            register_resolve_fallback
        );
        // Whole-database snapshots restarted from their first page, and listed stages one left standing (ADR-272).
        observe!(
            u64_observable_counter,
            "kimmy.snapshot.join_restarts",
            "{snapshot}",
            "Whole-database snapshots this member restarted from their first page because the sender buried a stage after the first page read it, by an event that page's grant does not cover. 0 on a quiet cluster.",
            snapshot_join_restart
        );
        observe!(
            u64_observable_counter,
            "kimmy.snapshot.listed_stages_left",
            "{stage}",
            "Stages a snapshot's last page listed as not alive at the sender that this member left standing and did not restart the snapshot for. 0 on a healthy member.",
            snapshot_listed_stage_left
        );
        // `kimmy_register_life_burials_total{by}` (ADR-272, decision 6): one instrument per route, each reading its own element of one
        // array, in the order of `LIFE_BURIAL_LABELS`. Lost and reported.
        observe!(
            u64_observable_counter,
            "kimmy.register.life_burials.seed",
            "{life}",
            "Standing lives the register buried by the seed: a life of a name made over a drop of it, then a stage of the name created below the drop. Lost and reported. 0 on a cluster whose members all know of a swap before a name is made again.",
            |s| s.register_life_burials[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.life_burials.drop",
            "{life}",
            "Standing lives the register buried by a replicated drop: a life of a name made after a drop of it, which the drop buried because a stage of the name was created below it. Lost and reported. 0 on a cluster whose members all know of a swap before a name is made again.",
            |s| s.register_life_burials[1]
        );
        // Creations taken from a peer that the register then hid on this member (ADR-272, decision 5).
        observe!(
            u64_observable_counter,
            "kimmy.register.hidden_creations",
            "{creation}",
            "Creations of a collection taken from a peer whose name the register then hides: the name answers NOT FOUND here while a member that did not meet a swap in this order serves it (a database drop that raced a swap). Does not heal by itself. 0 on a healthy cluster.",
            register_hidden_creations
        );
        // Creations under a reserved name of no swap that were refused (ADR-272).
        observe!(
            u64_observable_counter,
            "kimmy.sync.reserved_names_refused",
            "{creation}",
            "Creations of a collection refused because the name is one the atomic `$out` swap reserves and nothing makes it the swap's, from a member whose own check was bypassed. 0 on a healthy cluster.",
            sync_reserved_names_refused
        );
        // The release that beyond_advertised cannot tell from the race it has
        // always counted (ADR-169's addendum).
        observe!(
            u64_observable_counter,
            "kimmy.sync.held_marks_released",
            "{entry}",
            "Entries held as state that arrived in a sync window contiguous from this node's position and were released; the release path itself, which beyond_advertised cannot tell from the ordinary race.",
            sync_held_marks_released
        );
        // Whether marks are held at all, which the counter above moves only
        // when one goes (ADR-160, ADR-172).
        observe!(
            u64_observable_gauge,
            "kimmy.sync.held_marks",
            "{entry}",
            "Entries this node holds as state rather than history, waiting to arrive in a sync window contiguous from its position; read at export.",
            sync_held_marks
        );
        // U1's guard on schema changes reads these two (a member that leads its own clock, or that a peer refuses for
        // its clock, refuses schema changes with 503 clock_ahead).
        observe!(
            u64_observable_gauge,
            "kimmy.clock.hlc_lead",
            "s",
            "How far this member's logical clock leads its own physical clock, in whole seconds; 0 when it does not. Above max_clock_skew_secs, every other member holds back this member's entries and its schema changes are refused with 503 clock_ahead.",
            clock_hlc_lead_seconds
        );
        observe!(
            u64_observable_gauge,
            "kimmy.clock.own_stamps_refused",
            "s",
            "How long, in whole seconds, a live peer is still known to refuse this member's entries for their clock; 0 when none does. While above 0, this member's schema changes are refused with 503 clock_ahead.",
            own_stamps_refused_seconds
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.repair_rounds",
            "{round}",
            "Sync rounds spent repairing against a peer: re-serving its oplog from below this node's position, or pulling its snapshot.",
            sync_repair_rounds
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.count_repair_outcomes.hidden_physical_refused",
            "{repair}",
            "Count-repair fallbacks on a held hidden physical collection refused without sending a scoped snapshot.",
            sync_count_repair_hidden_refused
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.register_holes",
            "{collection}",
            "Distinct register physical collection ids that the existence half learned this member lacks while covered past their creation, and still holds no record of.",
            sync_register_holes
        );
        observe!(
            u64_observable_gauge,
            "kimmy.sync.register_stops",
            "{pair}",
            "Pairs of (peer, collection id) whose replication currently stands stopped at an entry into a missing register physical created within this member's coverage.",
            sync_register_stops
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.register_answer_above_vector",
            "{answer}",
            "Scoped register physical answers whose creation stamp sat above this member's witnessed vector.",
            sync_register_answer_above_vector
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.findings",
            "{finding}",
            "Confirmed register divergences found by the register detector, including confirmations that record state-held rows without queuing a repair.",
            register_findings
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.repair_failed",
            "{repair}",
            "Pending register repairs that did not discharge on a whole-database pull, including the non-fault race where a collection is dropped between confirmation and the pull.",
            register_repair_failed
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.peer_lacks",
            "{exchange}",
            "Register detector exchanges where the peer lacked a covered register fact that this member held.",
            register_peer_lacks
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.not_compared",
            "{exchange}",
            "Register detector exchanges whose drop part was not compared because the peer's tombstone horizon sat above the asked drop bound.",
            register_not_compared
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.state_compared",
            "{database}",
            "Databases whose applied register state hash was compared at an equal cut by the observe-only state check.",
            register_state_compared
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.state_differs",
            "{database}",
            "Databases whose applied register state hash differed at an equal cut in the observe-only state check on two comparisons in a row with one peer; a first difference is only a suspect. Expected 0; plans no repair.",
            register_state_differs
        );
        observe!(
            u64_observable_counter,
            "kimmy.register.state_skipped_busy",
            "{check}",
            "State checks this member did not run because it was applying a change that can alter the applied register state (a window or batch holding a schema change, a snapshot pull including one a restart left part way through, or a local database drop) while it hashed, as asker or as answerer. Rising under schema-change load is expected; rising with nothing applying points at a snapshot pull left unfinished.",
            register_state_skipped_busy
        );
        observe!(
            u64_observable_counter,
            "kimmy.sync.reset_ticks",
            "{tick}",
            "Sync ticks scheduled by a reset rather than by sync_interval_secs: the previous tick ended a peer's contact still draining and this one resumed it at once.",
            sync_reset_ticks
        );
        observe!(
            u64_observable_counter,
            "kimmy.cluster.push_notify.sent",
            "{hint}",
            "Best-effort push-notify wake-up hints sent to peers after local commits.",
            cluster_push_notify_sent
        );
        observe!(
            u64_observable_counter,
            "kimmy.cluster.push_notify.coalesced",
            "{hint}",
            "Local commits or in-flight push-notify hints coalesced rather than sent individually.",
            cluster_push_notify_coalesced
        );
        observe!(
            u64_observable_counter,
            "kimmy.cluster.push_notify.woke_pull",
            "{wake}",
            "Replication pull ticks woken early by an inbound Notify hint ahead of this member's witnessed watermark.",
            cluster_push_notify_woke_pull
        );

        // The embedding worker. Every one of these reads 0 on a node where the
        // worker is disabled, which is the distinction an operator is looking
        // for, and none of them reached a collector at all until now.
        observe!(
            u64_observable_counter,
            "kimmy.embed.documents",
            "{document}",
            "Documents embedded by this node's worker.",
            embed_documents_embedded
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.chunks",
            "{chunk}",
            "Chunks embedded by this node's worker.",
            embed_chunks_embedded
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.deferred",
            "{document}",
            "Documents whose embedding was deferred to a later pass.",
            embed_deferred
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.skipped_not_owned",
            "{document}",
            "Documents skipped because another member owns their embedding.",
            embed_skipped_not_owned
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.skipped_no_shadow",
            "{document}",
            "Documents and scans skipped because a collection configured for vectors has no shadow collection here.",
            embed_skipped_no_shadow
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.removed_text_not_sent",
            "{document}",
            "Embeddings not asked for because the text was made from what a drop of the collection removed.",
            embed_removed_text_not_sent
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.source_refusals",
            "{chunk}",
            "Vector chunks refused because they were made from what a drop of their collection removed.",
            vector_source_refusals
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.client_vectors_removed",
            "{document}",
            "Documents whose client-written vectors were removed because they were made from what a drop removed.",
            vector_client_vectors_removed
        );
        observe!(
            u64_observable_gauge,
            "kimmy.vector.rows_aside",
            "{record}",
            "Vector records held aside: from another member, naming a life of a field document this member has not heard of, or below the stored set and naming a life it does not.",
            vector_rows_aside
        );
        // `kimmy_vector_aside_total{outcome}` (ADR-287): one instrument per outcome, as the other labelled series are carried.
        observe!(
            u64_observable_counter,
            "kimmy.vector.aside.held",
            "{record}",
            "Vector records that went aside.",
            |s| s.vector_aside[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.aside.stored",
            "{record}",
            "Vector records aside that were stored once their lives were heard of.",
            |s| s.vector_aside[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.aside.refused",
            "{record}",
            "Vector records aside that were refused and named.",
            |s| s.vector_aside[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.aside.collected",
            "{record}",
            "Vector records aside that the retention pass collected, their lives never heard of.",
            |s| s.vector_aside[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.vector.aside_unreadable",
            "{row}",
            "Rows of the vector side that did not decode and were skipped; non-zero means a damaged side row was skipped.",
            vector_aside_unreadable
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.failures",
            "{document}",
            "Embedding attempts that failed.",
            embed_failures
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.requests",
            "{request}",
            "Calls to an upstream embedding provider that were answered.",
            embed_provider_requests
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.tokens",
            "{token}",
            "Input tokens billed by an upstream embedding provider.",
            embed_provider_tokens
        );

        // Provider calls that failed before a response, by what failed. Four
        // instrument names for the four `kind` values, in the order the
        // snapshot's array holds them.
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.errors.connect",
            "{error}",
            "Provider calls that failed to connect: DNS, TCP or TLS.",
            |s| s.embed_transport[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.errors.timeout",
            "{error}",
            "Provider calls that timed out before a response.",
            |s| s.embed_transport[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.errors.reset",
            "{error}",
            "Provider calls where the far side closed an open connection.",
            |s| s.embed_transport[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.embed.provider.errors.other",
            "{error}",
            "Provider calls that failed before a response for any other reason.",
            |s| s.embed_transport[3]
        );

        // Summary-worker counters and gauges (ADR-290).
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_requests",
            "{request}",
            "Completed outbound LLM chat-completion calls made by the summary worker.",
            |s| s.summary.provider_requests
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_input_tokens",
            "{token}",
            "Prompt/input tokens reported by the summary LLM provider.",
            |s| s.summary.provider_input_tokens
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_output_tokens",
            "{token}",
            "Completion/output tokens reported by the summary LLM provider.",
            |s| s.summary.provider_output_tokens
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.updates.incremental",
            "{update}",
            "Incremental summary updates committed to shadow collections.",
            |s| s.summary.updates_incremental
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.updates.full",
            "{update}",
            "Full summary recompactions committed to shadow collections.",
            |s| s.summary.updates_full
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.deletes",
            "{delete}",
            "Summary documents deleted because their source group became empty.",
            |s| s.summary.deletes
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.hierarchical_folds",
            "{fold}",
            "Invocations of bounded hierarchical tree folding when inputs exceeded max_input_chars.",
            |s| s.summary.hierarchical_folds
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.failures.retryable",
            "{failure}",
            "Retryable summary compaction failures.",
            |s| s.summary.failures_retryable
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.failures.permanent",
            "{failure}",
            "Permanent summary compaction failures.",
            |s| s.summary.failures_permanent
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_errors.connect",
            "{error}",
            "Summary provider calls that failed to connect: DNS, TCP or TLS.",
            |s| s.summary.transport_errors[0]
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_errors.timeout",
            "{error}",
            "Summary provider calls that timed out before a response.",
            |s| s.summary.transport_errors[1]
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_errors.reset",
            "{error}",
            "Summary provider calls where the far side closed an open connection.",
            |s| s.summary.transport_errors[2]
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.provider_errors.other",
            "{error}",
            "Summary provider calls that failed before a response for any other reason.",
            |s| s.summary.transport_errors[3]
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.skipped_not_owned",
            "{entry}",
            "Source oplog entries skipped by the summary worker because another member owns the collection.",
            |s| s.summary.skipped_not_owned
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.skipped_ungrouped",
            "{document}",
            "Source documents skipped because group_by was absent, null, or not a valid document id.",
            |s| s.summary.skipped_ungrouped
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.rate_limited",
            "{attempt}",
            "Summary compaction attempts delayed by a collection's max_calls_per_minute rate limit.",
            |s| s.summary.rate_limited
        );
        observe!(
            u64_observable_counter,
            "kimmy.summary.deferred_partition",
            "{batch}",
            "Summary compaction batches deferred because this member lacks majority visibility.",
            |s| s.summary.deferred_partition
        );
        observe!(
            u64_observable_gauge,
            "kimmy.summary.majority_blocked",
            "1",
            "Whether outbound summary LLM calls are currently paused by the majority-visibility spend guard.",
            |s| s.summary.majority_blocked
        );
        observe!(
            u64_observable_gauge,
            "kimmy.summary.stale_groups",
            "{group}",
            "Groups currently marked stale by this node's summary worker after repeated retryable failures.",
            |s| s.summary.stale_groups
        );

        // Worst scheduling delay since this bridge last reported one. A gauge
        // in microseconds, bridged in its own unit rather than converted,
        // because the interesting values are well under a second and rounding
        // to seconds would report every one of them as 0.
        //
        // The one instrument here that does NOT go through `observe!`, because
        // it is the one series whose read *clears* what it read. `/metrics`
        // takes its own high-water mark on every scrape; this takes a second
        // mark fed by the same `fetch_max`. Reading through `snapshot()` like
        // everything else would mean never clearing it — and on a deployment
        // whose telemetry only leaves through a collector, nothing else ever
        // would either, so the gauge would climb to the worst stall ever seen
        // and stay there for the life of the process. A latched gauge cannot
        // answer the one question it exists for, which is whether a worker
        // thread is blocked *now*.
        let stall = {
            let weak = Arc::downgrade(state);
            move || weak.upgrade().map(|s| s.metrics.take_runtime_stall_otlp_us())
        };
        let _ = meter
            .u64_observable_gauge("kimmy.runtime.stall")
            .with_unit("us")
            .with_description(
                "Worst runtime scheduling delay observed since this bridge last reported one.",
            )
            .with_callback(move |observer| {
                if let Some(us) = stall() {
                    observer.observe(us, &[]);
                }
            })
            .build();
    }
}

/// How long the exporters get, together, to send what they hold on the way
/// out.
pub const TELEMETRY_SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(2);

impl TelemetryGuard {
    /// Flush and shut the exporters down, giving up after `within`, for both
    /// together. On a thread of its own, because the deadline has to hold
    /// whatever the exporter does: the meter provider's own
    /// `shutdown_with_timeout` does not use its timeout, and an unreachable
    /// collector would otherwise hold the process up. A flush still running
    /// at the deadline is abandoned with the process.
    pub fn shutdown_within(self, within: std::time::Duration) {
        if self.tracer.is_none() && self.meter.is_none() {
            return;
        }
        let (done, finished) = std::sync::mpsc::channel();
        let flushing =
            // UNSUPERVISED: the exporters' last flush, abandoned at its deadline.
            std::thread::Builder::new().name("telemetry-shutdown".into()).spawn(move || {
                drop(self);
                let _ = done.send(());
            });
        // A thread that cannot be spawned drops the closure, and with it the
        // guard, here: the flush then runs unbounded on this thread. Left so,
        // since a process that cannot start a thread is failing already.
        if flushing.is_ok() && finished.recv_timeout(within).is_err() {
            tracing::warn!(
                within_ms = within.as_millis() as u64,
                "the collector did not take the last spans and metrics in time; exiting without them"
            );
        }
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        // Errors are logged rather than propagated: this runs on the way out,
        // there is nothing left to abort, and a failed flush must not turn a
        // clean shutdown into a non-zero exit.
        if let Some(tracer) = self.tracer.take()
            && let Err(e) = tracer.shutdown()
        {
            tracing::warn!(error = %e, "could not flush buffered spans to the collector");
        }
        if let Some(meter) = self.meter.take()
            && let Err(e) = meter.shutdown()
        {
            tracing::warn!(error = %e, "could not flush buffered metrics to the collector");
        }
    }
}

/// Install the global tracing subscriber, and the exporters if any.
///
/// `RUST_LOG` takes precedence over the configured level when set, since that
/// is what an operator will reach for when debugging a running container.
///
/// `telemetry` is `Some` only when the process is going to serve. `check-config`
/// and `restore` pass `None`: neither serves, both exit in under a second, and
/// starting an exporter for them would mean a config check opens a connection
/// to production's collector.
/// Install the log. `to_stderr` writes it to stderr rather than stdout, for a
/// command whose stdout is its answer (`check-store`).
pub fn init(
    cfg: &LogConfig,
    telemetry: Option<&TelemetryConfig>,
    to_stderr: bool,
) -> Result<TelemetryGuard> {
    let filter = EnvFilter::try_from_default_env()
        .or_else(|_| EnvFilter::try_new(&cfg.level))
        .with_context(|| format!("invalid log filter {:?}", cfg.level))?;

    let registry = tracing_subscriber::registry().with(filter);

    // Boxed, because the two formats are different types and the OTel layer
    // below has to be built against *one* subscriber type. Building it inside
    // each arm instead would mean writing the exporter setup twice, and the
    // half that would drift is the audit filter.
    let fmt = match (cfg.format, to_stderr) {
        (LogFormat::Pretty, false) => tracing_subscriber::fmt::layer().with_target(true).boxed(),
        (LogFormat::Json, false) => {
            tracing_subscriber::fmt::layer().json().with_target(true).boxed()
        }
        (LogFormat::Pretty, true) => {
            tracing_subscriber::fmt::layer().with_writer(std::io::stderr).with_target(true).boxed()
        }
        (LogFormat::Json, true) => tracing_subscriber::fmt::layer()
            .json()
            .with_writer(std::io::stderr)
            .with_target(true)
            .boxed(),
    };

    let Some(telemetry) = telemetry.filter(|t| t.is_configured()) else {
        registry.with(fmt).init();
        return Ok(TelemetryGuard::inert());
    };

    let instance = new_instance_id();
    let _ = SERVICE_INSTANCE_ID.set(instance.clone());
    let resource = resource(telemetry, &instance);
    let tracer_provider = tracer_provider(telemetry, resource.clone())?;
    let meter_provider = meter_provider(telemetry, resource)?;

    // Without this, `kimmy-api`'s extract and inject calls are silent no-ops:
    // the global propagator defaults to one that reads and writes nothing, so
    // every request would start its own trace and no webhook would carry one.
    opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
    opentelemetry::global::set_meter_provider(meter_provider.clone());

    let otel = tracing_opentelemetry::layer()
        .with_tracer(tracer_provider.tracer("kimmydb"))
        // ADR-068, and attached to this layer alone: the log keeps receiving
        // everything, and an operator's `RUST_LOG` routing is untouched.
        .with_filter(filter_fn(exported));

    registry.with(fmt).with(otel).init();

    Ok(TelemetryGuard { tracer: Some(tracer_provider), meter: Some(meter_provider) })
}

/// Whether a callsite may reach the collector: **spans only, never the audit
/// target**.
///
/// # Spans, not events, and this is the load-bearing half
///
/// `tracing-opentelemetry` turns every log event that happens inside a span
/// into a **span event**, carrying that event's own fields with it. Nothing in
/// this codebase writes log lines with telemetry in mind, and they are full of
/// exactly what ADR-068 gates: `kimmy_storage` logs `db` and `collection` on
/// every DDL line, the dispatcher logs a webhook `url`, `kimmy-auth` logs
/// `user`. Found by reading what a live collector actually received — with the
/// audit filter alone in place, a `create_collection` span arrived with
/// `collection: "orders"` hanging off it as an event field, while
/// `include_names` was off and every span attribute was correctly empty.
///
/// Gating on names one field at a time is not a fix: it is an audit of every
/// `info!` in the workspace, redone whenever anyone adds one. Spans are the
/// surface this feature designed for privacy — bounded, reviewed, and named
/// from route templates — and events are the surface nobody designed for it, so
/// events do not go. Logs stay logs.
///
/// # The audit target, separately and unconditionally
///
/// Audit records are events, so the span rule already excludes them. Naming
/// them anyway is deliberate: the exclusion is a promise about *identities*
/// rather than a consequence of how one layer happens to be filtered, and if
/// auditing ever grew a span this must still refuse it.
fn exported(metadata: &tracing::Metadata<'_>) -> bool {
    metadata.is_span() && metadata.target() != kimmy_api::telemetry::AUDIT_TARGET
}

/// What every span and metric from this node is attributed to.
///
/// Version *and* commit, because the startup line at `node.rs` pairs them for
/// exactly this reason: during a rolling upgrade or an incident the question is
/// "which build is this exactly", and a version number alone does not answer it
/// between releases. A trace is read at precisely that moment.
///
/// `service.instance.id` tells the nodes of one deployment apart, which share
/// `service.name`. It is a random UUID for this process, as the semantic
/// conventions recommend, and **changes at every restart**: not the node id,
/// which lives in the store and is not known until the store is open, long
/// after the exporters are built. The node logs the two together once it is
/// (`telemetry instance`), which is how one is found from the other.
fn resource(cfg: &TelemetryConfig, instance: &str) -> Resource {
    Resource::builder()
        .with_service_name(cfg.service_name.clone())
        .with_attributes([
            KeyValue::new(semconv::SERVICE_INSTANCE_ID, instance.to_string()),
            KeyValue::new(semconv::SERVICE_VERSION, kimmy_core::build::VERSION),
            KeyValue::new("service.commit", kimmy_core::build::COMMIT),
        ])
        .build()
}

/// This process's `service.instance.id`, set when the exporters are built;
/// `None` when telemetry is not configured.
static SERVICE_INSTANCE_ID: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// A fresh `service.instance.id`: a random (v4) UUID.
fn new_instance_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

/// This process's `service.instance.id`, if it exports telemetry.
pub fn service_instance_id() -> Option<&'static str> {
    SERVICE_INSTANCE_ID.get().map(String::as_str)
}

/// `http/protobuf` or `http/json`, already validated.
fn protocol(cfg: &TelemetryConfig) -> Protocol {
    match cfg.protocol.as_str() {
        "http/json" => Protocol::HttpJson,
        // `Config::validate` refuses anything else, so this is the protobuf
        // arm rather than a fallback that could quietly change an operator's
        // encoding.
        _ => Protocol::HttpBinary,
    }
}

/// The signal's own URL.
///
/// The configured endpoint is a **base**, matching what
/// `OTEL_EXPORTER_OTLP_ENDPOINT` means everywhere else, so an operator can
/// paste the value their other services use. The exporter does *not* append the
/// path when the endpoint is set programmatically — it takes the URI verbatim —
/// so a base handed straight through would POST to the collector's root and be
/// answered with 404 forever.
fn signal_url(endpoint: &str, path: &str) -> String {
    format!("{}/{}", endpoint.trim_end_matches('/'), path)
}

fn tracer_provider(cfg: &TelemetryConfig, resource: Resource) -> Result<SdkTracerProvider> {
    let endpoint = cfg.endpoint.as_deref().context("no telemetry endpoint configured")?;

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_http()
        .with_endpoint(signal_url(endpoint, "v1/traces"))
        .with_protocol(protocol(cfg))
        .with_timeout(Duration::from_secs(cfg.export_timeout_secs))
        .build()
        .context("building the OTLP span exporter")?;

    Ok(SdkTracerProvider::builder()
        // Batched, never simple. A simple processor exports inside the span's
        // own `end`, which would put a network round trip to the collector on
        // the request path — and make an unreachable collector into request
        // latency, which is the one thing tracing must never cost.
        .with_batch_exporter(exporter)
        // Parent-based, so a request arriving with a sampled `traceparent` is
        // recorded whatever the local ratio says. A ratio applied
        // independently per node produces traces with holes in them, which is
        // worse than fewer whole ones.
        .with_sampler(Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(cfg.sample_ratio))))
        .with_resource(resource)
        .build())
}

fn meter_provider(cfg: &TelemetryConfig, resource: Resource) -> Result<SdkMeterProvider> {
    let endpoint = cfg.endpoint.as_deref().context("no telemetry endpoint configured")?;

    let exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_http()
        .with_endpoint(signal_url(endpoint, "v1/metrics"))
        .with_protocol(protocol(cfg))
        .with_timeout(Duration::from_secs(cfg.export_timeout_secs))
        .build()
        .context("building the OTLP metric exporter")?;

    Ok(SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter).build())
        .with_resource(resource)
        .build())
}

/// Every `/metrics` series that is deliberately **not** on the OTLP bridge,
/// with the reason. Read by `every_metrics_series_reaches_the_bridge`, which
/// fails on a series that is neither bridged nor named here.
///
/// The list exists because the bridge drifted twelve series behind `/metrics`
/// without anyone deciding that it should — including the divergence pair,
/// which is the one an operations guide tells an operator to alert on. Nothing
/// compared the two surfaces, so nothing objected. OTLP support is a standing
/// requirement (ADR-070), so the default is bridged and an exception has to be
/// written down here to compile.
///
/// The third field names the instruments that carry what the bridge does have of
/// the series (a histogram's sum and count, a summary of it), by their OTLP
/// names. The coverage test matches a series by the stem of its name, and an
/// entry here skips even that, so without them the sum and count could leave
/// the bridge with every test passing. Each must appear exactly once in the
/// instruments above this list; an empty list says the series has none.
#[cfg(test)]
const NOT_BRIDGED: &[(&str, &str, &[&str])] = &[
    (
        "kimmy_register_waiting_for_stage",
        "Labelled by the origin (node id) of the binding, a label that comes from a peer's \
         stamp and is capped at 64 names on `/metrics`; every instrument on this bridge \
         is a fixed scalar read from a `Copy` snapshot, so a per-origin family would need \
         its own attributes and its own cardinality bound here. The total is bridged as \
         `kimmy.register.waiting_for_stage` (the same stops, summed); the origin is on the \
         scrape.",
        &["kimmy.register.waiting_for_stage"],
    ),
    (
        "kimmy_sync_clock_refused_total",
        "Labelled by the origin (node id) of the entry, a label that comes from a peer's \
         stamp and is capped at 64 names on `/metrics`; every instrument on this bridge \
         is a fixed scalar read from a `Copy` snapshot, so a per-origin family would need \
         its own attributes and its own cardinality bound here. The total is bridged as \
         `kimmy.sync.entries_skipped.clock_refused` (the same stops, summed), which is \
         what a collector alerts on; the origin is on the scrape.",
        &[],
    ),
    (
        "kimmy_request_duration_seconds",
        "A histogram. Every instrument on this bridge is observable (async): a \
         callback reads the latest snapshot when the collector asks. OpenTelemetry \
         has no observable histogram — a histogram is recorded synchronously, at \
         the point each observation happens — so bridging this one means \
         instrumenting the request path rather than adding a callback here, which \
         is a different change with its own design (bucket boundaries against the \
         Prometheus ones, and what the collector should export back). Deliberately \
         left for that change.",
        &[],
    ),
    (
        "kimmy_write_lock_wait_seconds",
        "A histogram, for the same reason as the latency one, and to be bridged by \
         the same change: it is recorded synchronously where a transaction takes \
         the writer (ADR-151). Its two summaries — the writes that gave up waiting, \
         and the longest hold — are observable and are on the bridge.",
        &["kimmy.write_lock.wait_timeouts", "kimmy.write_lock.held_seconds.max"],
    ),
    (
        "kimmy_sync_pull_seconds",
        "A histogram, and OpenTelemetry has no observable histogram, so its buckets \
         stay on /metrics for the same reason as the ones above. Each phase's sum is \
         bridged as kimmy.sync.pull_seconds.serve, .wait and .apply, and the pull \
         count they share as kimmy.sync.pulls, so a collector still has where the \
         pulls' time went (ADR-175).",
        &[
            "kimmy.sync.pull_seconds.serve",
            "kimmy.sync.pull_seconds.wait",
            "kimmy.sync.pull_seconds.apply",
            "kimmy.sync.pulls",
        ],
    ),
    (
        "kimmy_sync_entry_wait_seconds",
        "A histogram, for the same reason. Its sum is bridged as \
         kimmy.sync.entry_wait_seconds and its count as kimmy.sync.entry_waits, and \
         the pulls it could not observe as kimmy.sync.entry_wait_ahead (ADR-175).",
        &["kimmy.sync.entry_wait_seconds", "kimmy.sync.entry_waits", "kimmy.sync.entry_wait_ahead"],
    ),
    (
        "kimmy_sync_serve_walk_seconds",
        "A histogram, for the same reason as the ones above. Its sum is bridged as \
         kimmy.sync.serve_walk_seconds and its count is kimmy.sync.served_windows \
         (ADR-176).",
        &["kimmy.sync.serve_walk_seconds", "kimmy.sync.served_windows"],
    ),
    (
        "kimmy_backup_duration_seconds",
        "A histogram, and OpenTelemetry has no observable histogram, so its buckets \
         stay on /metrics for the same reason as the two above. Its sum is bridged \
         as kimmy.backup.duration_seconds and its count is kimmy.backups, so a \
         collector still has how many backups ran and how long they took in total \
         (ADR-170).",
        &["kimmy.backup.duration_seconds", "kimmy.backups"],
    ),
    (
        "kimmy_commit_log_append_seconds",
        "A histogram, for the same reason. Its sum is bridged as kimmy.commit_log.append_seconds \
         and its count as kimmy.commit_log.appends (ADR-305).",
        &["kimmy.commit_log.append_seconds", "kimmy.commit_log.appends"],
    ),
    (
        "kimmy_checkpoint_seconds",
        "A histogram, for the same reason. Its sum is bridged as kimmy.checkpoint_seconds and \
         its count as kimmy.checkpoints (ADR-305).",
        &["kimmy.checkpoint_seconds", "kimmy.checkpoints"],
    ),
];

/// Register every instrument of the hold decomposition (ADR-176), and say how
/// many were built: the whole of `hold_instrument_table`, which a test holds
/// to twelve per holder by calling this very function.
fn register_hold_instruments<F>(meter: &opentelemetry::metrics::Meter, snapshot: F) -> usize
where
    F: Fn() -> Option<kimmy_api::metrics::MetricsSnapshot> + Clone + Send + Sync + 'static,
{
    let mut built = 0;
    for (holder, name, unit, description, read) in hold_instrument_table() {
        let row = holder.slot();
        let snapshot = snapshot.clone();
        if unit == "s" {
            let _ = meter
                .f64_observable_counter(name)
                .with_unit(unit)
                .with_description(description)
                .with_callback(move |observer| {
                    if let Some(s) = snapshot() {
                        observer.observe(read(&s.write_lock_hold, row) as f64 / 1e9, &[]);
                    }
                })
                .build();
        } else {
            let _ = meter
                .u64_observable_counter(name)
                .with_unit(unit)
                .with_description(description)
                .with_callback(move |observer| {
                    if let Some(s) = snapshot() {
                        observer.observe(read(&s.write_lock_hold, row), &[]);
                    }
                })
                .build();
        }
        built += 1;
    }
    built
}

/// Every holder's instruments, in `WriterHolder::ALL` order.
fn hold_instrument_table()
-> Vec<(kimmy_storage::WriterHolder, String, &'static str, String, HoldColumn)> {
    kimmy_storage::WriterHolder::ALL
        .into_iter()
        .flat_map(|holder| {
            hold_instruments(holder)
                .into_iter()
                .map(move |(name, unit, description, read)| (holder, name, unit, description, read))
        })
        .collect()
}

/// What reads one column of a holder's row of the hold decomposition.
type HoldColumn = fn(&kimmy_storage::HoldDecomposition, usize) -> u64;

/// The bridge's instruments for one holder's row of the hold decomposition
/// (ADR-176): name, unit, description, and what reads the value. Seconds are
/// read in nanoseconds and published as seconds; the rest are published as
/// read.
fn hold_instruments(
    holder: kimmy_storage::WriterHolder,
) -> Vec<(String, &'static str, String, HoldColumn)> {
    use kimmy_storage::{HoldComponent, HoldPhase};
    let label = holder.label();
    let mut out: Vec<(String, &'static str, String, HoldColumn)> = Vec::new();
    for component in HoldComponent::ALL {
        let read: HoldColumn = match component {
            HoldComponent::Read => |d, row| d.component_ns[row][HoldComponent::Read.slot()],
            HoldComponent::Write => |d, row| d.component_ns[row][HoldComponent::Write.slot()],
            HoldComponent::Sync => |d, row| d.component_ns[row][HoldComponent::Sync.slot()],
            HoldComponent::Cpu => |d, row| d.component_ns[row][HoldComponent::Cpu.slot()],
            HoldComponent::OffCpu => |d, row| d.component_ns[row][HoldComponent::OffCpu.slot()],
        };
        out.push((
            format!("kimmy.write_lock.held_component.{label}.{}", component.label()),
            "s",
            format!(
                "Seconds holds of the storage writer by {label} spent as {}: see kimmy_write_lock_held_component_seconds_total.",
                component.label()
            ),
            read,
        ));
    }
    for phase in HoldPhase::ALL {
        let read: HoldColumn = match phase {
            HoldPhase::Work => |d, row| d.phase_ns[row][HoldPhase::Work.slot()],
            HoldPhase::Counts => |d, row| d.phase_ns[row][HoldPhase::Counts.slot()],
            HoldPhase::Commit => |d, row| d.phase_ns[row][HoldPhase::Commit.slot()],
        };
        out.push((
            format!("kimmy.write_lock.held_phase.{label}.{}", phase.label()),
            "s",
            format!(
                "Seconds holds of the storage writer by {label} spent in their {} phase: see kimmy_write_lock_held_phase_seconds_total.",
                phase.label()
            ),
            read,
        ));
    }
    out.push((
        format!("kimmy.write_lock.held_io_bytes.{label}.read"),
        "By",
        format!("Bytes holds of the storage writer by {label} read from the storage file."),
        |d, row| d.read_bytes[row],
    ));
    out.push((
        format!("kimmy.write_lock.held_io_bytes.{label}.write"),
        "By",
        format!("Bytes holds of the storage writer by {label} wrote to the storage file."),
        |d, row| d.write_bytes[row],
    ));
    out.push((
        format!("kimmy.write_lock.held_write_estimated.{label}"),
        "s",
        format!(
            "Seconds of page writes in holds by {label} whose CPU time was estimated: the most cpu and off_cpu can be misattributed by."
        ),
        |d, row| d.write_estimated_ns[row],
    ));
    out.push((
        format!("kimmy.write_lock.held_overcounted.{label}"),
        "{hold}",
        format!("Holds of the storage writer by {label} whose measured components came to more than the hold."),
        |d, row| d.overcounted[row],
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_column_of_the_hold_decomposition_reaches_the_bridge_under_its_own_label() {
        // The coverage test below matches a series by its stem, and these
        // instruments are named in a loop, so it would pass with a column
        // missing or two columns read from the same slot. Each instrument is
        // held here to the `/metrics` sample of the same holder and label,
        // read from a decomposition whose every value differs (ADR-176).
        let d = kimmy_storage::HoldDecomposition {
            component_ns: std::array::from_fn(|h| {
                std::array::from_fn(|c| (h * 100 + c + 1) as u64)
            }),
            phase_ns: std::array::from_fn(|h| std::array::from_fn(|p| (h * 100 + p + 11) as u64)),
            read_bytes: std::array::from_fn(|h| (h * 100 + 21) as u64),
            write_bytes: std::array::from_fn(|h| (h * 100 + 22) as u64),
            write_estimated_ns: std::array::from_fn(|h| (h * 100 + 23) as u64),
            overcounted: std::array::from_fn(|h| (h * 100 + 24) as u64),
            cpu_unmeasured: 0,
        };
        let mut names = std::collections::HashSet::new();
        for holder in kimmy_storage::WriterHolder::ALL {
            let row = holder.slot();
            let instruments = hold_instruments(holder);
            assert_eq!(instruments.len(), 12, "five components, three phases, two io, two more");
            let mut values = std::collections::HashSet::new();
            for (name, _, _, read) in &instruments {
                assert!(names.insert(name.clone()), "{name} is published twice");
                assert!(values.insert(read(&d, row)), "{name} reads a column another reads");
                let parts: Vec<&str> = name.split('.').collect();
                assert_eq!(parts[3], holder.label(), "{name} is not named for its holder");
                let expected = match parts[2] {
                    "held_component" => {
                        let c = kimmy_storage::HoldComponent::ALL
                            .into_iter()
                            .find(|c| c.label() == parts[4])
                            .unwrap();
                        d.component_ns[row][c.slot()]
                    }
                    "held_phase" => {
                        let p = kimmy_storage::HoldPhase::ALL
                            .into_iter()
                            .find(|p| p.label() == parts[4])
                            .unwrap();
                        d.phase_ns[row][p.slot()]
                    }
                    "held_io_bytes" if parts[4] == "read" => d.read_bytes[row],
                    "held_io_bytes" => d.write_bytes[row],
                    "held_write_estimated" => d.write_estimated_ns[row],
                    "held_overcounted" => d.overcounted[row],
                    other => panic!("unexpected instrument family {other}"),
                };
                assert_eq!(read(&d, row), expected, "{name} reads the wrong column");
            }
        }
        // The serve series, named one by one for the same reason ADR-175's
        // are: their stems overlap, so one would satisfy the match for all.
        let source = &instrument_source();
        // And the whole table is registered, every holder of it: counted by
        // the function the bridge calls, against a meter that exports nothing.
        let meter = opentelemetry::global::meter("hold-instruments-test");
        assert_eq!(
            register_hold_instruments(&meter, || None),
            kimmy_storage::WriterHolder::COUNT * 12,
            "twelve instruments for each of the twelve holders"
        );
        for holder in kimmy_storage::WriterHolder::ALL {
            assert_eq!(
                hold_instrument_table().iter().filter(|(h, ..)| *h == holder).count(),
                12,
                "{holder:?} is missing from the table"
            );
        }
        let bridge = &source[source.find("pub fn bridge_metrics").expect("the bridge")
            ..source
                .find("/// Register every instrument of the hold decomposition")
                .expect("the helper")];
        assert_eq!(
            bridge.matches("register_hold_instruments(&meter, snapshot.clone());").count(),
            1,
            "the bridge does not register the hold decomposition"
        );
        // ADR-159's per-holder hold series, named one by one: the coverage
        // test's stem for `kimmy_write_lock_held_seconds` is
        // `kimmy_write_lock_held`, which every instrument above extends, so
        // it would pass with all twenty-four of these gone.
        for holder in kimmy_storage::WriterHolder::ALL {
            for name in [
                format!("kimmy.write_lock.held_seconds.{}", holder.label()),
                format!("kimmy.write_lock.holds.{}", holder.label()),
            ] {
                assert_eq!(
                    source.matches(&format!("\"{name}\",")).count(),
                    1,
                    "`{name}` is not an instrument on the bridge"
                );
            }
        }
        for name in [
            "kimmy.write_lock.held_cpu_unmeasured",
            "kimmy.sync.served_windows",
            "kimmy.sync.served_entries",
            "kimmy.sync.serve_passed_entries",
            "kimmy.sync.serve_walk_seconds",
            "kimmy.sync.serve_walk_read_seconds",
            "kimmy.sync.serve_walk_read_bytes",
        ] {
            assert_eq!(
                source.matches(&format!("\"{name}\",")).count(),
                1,
                "`{name}` is not an instrument on the bridge"
            );
        }
    }

    #[test]
    fn the_sync_pull_instruments_the_stem_match_cannot_see_reach_the_bridge() {
        // The sums and counts of the ADR-175 histograms are named in
        // `NOT_BRIDGED` and checked by the coverage test. What it cannot see
        // are the labelled counters, which it matches by stem too: any one of
        // the four satisfies it for all of them, so they are named here.
        // Everything above the first test-only item: the instruments, and not
        // this list of their names.
        let source = include_str!("logging.rs");
        let source = &source[..source.find("#[cfg(test)]").expect("a test-only item")];
        for name in [
            "kimmy.sync.contacts.caught_up",
            "kimmy.sync.contacts.budget",
            "kimmy.sync.contacts.ceiling",
            "kimmy.sync.contacts.failed",
        ] {
            assert_eq!(
                source.matches(&format!("\"{name}\",")).count(),
                1,
                "`{name}` is not an instrument on the bridge"
            );
        }
    }

    #[test]
    fn no_two_bridge_instruments_read_the_same_field() {
        // The bridge is a list of `observe!(kind, "kimmy.x.y", unit, help,
        // field)` calls, and **nothing checked which field each one reads**.
        // `kimmy.ttl.skipped` reading `ttl_expired` would publish one
        // figure under two names, on the surface alerting is built from, and
        // every existing test would pass: the coverage test below matches names
        // only, and the snapshot that might have caught it renders
        // `StorageReadings::default()`, where every field is zero.
        //
        // **Distinctness rather than name agreement**, because agreement is not
        // the rule: `kimmy.webhook.subscriptions.active` reads `webhook_active`
        // and four others abbreviate likewise, all correctly. Requiring the name
        // to match would need a list of those five — the literal list beside a
        // derivation that this round has removed three times. Two instruments
        // reading one field is the actual defect, and it needs no list.
        //
        // Only calls whose last argument is a bare field, or a closure that
        // reads one field path (`|s| s.store_repairs.kept`), are judged;
        // several legitimately compute, and those are departures rather than
        // typos.
        let source = include_str!("logging.rs");
        let mut by_field: std::collections::BTreeMap<String, Vec<String>> = Default::default();
        for (at, _) in source.match_indices("observe!(") {
            let Some(end) = source[at..].find(");") else { continue };
            let call = &source[at..at + end];
            let Some(name_start) = call.find("\"kimmy.") else { continue };
            let after = &call[name_start + 1..];
            let Some(name_end) = after.find('"') else { continue };
            let name = after[..name_end].to_string();
            let last = call.rsplit(',').next().unwrap_or_default().trim().trim_end_matches(',');
            let last = last.strip_prefix("|s| s.").unwrap_or(last);
            let bare = !last.is_empty()
                && last
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_' || c == '.');
            if bare {
                by_field.entry(last.to_string()).or_default().push(name);
            }
        }
        assert!(
            by_field.len() > 20,
            "premise: bare-field instruments were found ({})",
            by_field.len()
        );
        let shared: Vec<String> = by_field
            .iter()
            .filter(|(_, names)| names.len() > 1)
            .map(|(field, names)| format!("{field} is read by {}", names.join(" and ")))
            .collect();
        assert!(
            shared.is_empty(),
            "these bridge instruments read one field under more than one name, so a figure is \
             published as something it is not:\n  {}",
            shared.join("\n  ")
        );
    }

    #[test]
    fn each_deferral_instrument_reads_the_slot_of_its_own_reason() {
        // The instruments of `..._probes{outcome="deferred",reason}`, for the
        // cut digest and for the definition digest, each read one slot of an
        // array by an index written beside the name. A wrong index publishes one
        // reason under another's name and passes the coverage test, which reads
        // names only, so each call is held here to the slot of the reason in its
        // own name, for every reason of both lists.
        let source = include_str!("logging.rs");
        let source = &source[..source.find("#[cfg(test)]").expect("a test-only item")];
        fn camel(label: &str) -> String {
            label
                .split('_')
                .map(|word| {
                    let (first, rest) = word.split_at(1);
                    format!("{}{rest}", first.to_uppercase())
                })
                .collect()
        }
        let call_of = |name: &str| -> String {
            let name = format!("\"{name}\"");
            assert_eq!(source.matches(&name).count(), 1, "{name}: one instrument");
            let at = source.find(&name).unwrap();
            let call = &source[at..at + source[at..].find(");").expect("the call ends")];
            call.split_whitespace().collect()
        };
        for reason in kimmy_storage::Defer::ALL {
            let name = format!("kimmy.sync.divergence_digest_probes.deferred.{}", reason.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_digest_deferred[kimmy_storage::Defer::{}.index()]",
                camel(reason.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its reason: {call}");
        }
        for outcome in kimmy_cluster::DigestRepairOutcome::ALL {
            let name = format!("kimmy.sync.digest_repairs.{}", outcome.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_digest_repairs[kimmy_cluster::DigestRepairOutcome::{}.index()]",
                camel(outcome.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its outcome: {call}");
        }
        for result in kimmy_cluster::Judgement::ALL {
            let name = format!("kimmy.sync.digest_repair_judgements.{}", result.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_digest_repair_judgements[kimmy_cluster::Judgement::{}.index()]",
                camel(result.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its result: {call}");
        }
        for outcome in kimmy_cluster::DigestRepairOutcome::DEFINITION {
            let name = format!("kimmy.sync.definition_repairs.{}", outcome.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_definition_repairs[kimmy_cluster::DigestRepairOutcome::{}.index()]",
                camel(outcome.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its outcome: {call}");
        }
        for result in kimmy_cluster::DefinitionJudgement::ALL {
            let name = format!("kimmy.sync.definition_repair_judgements.{}", result.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_definition_repair_judgements[kimmy_cluster::DefinitionJudgement::{}.index()]",
                camel(result.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its result: {call}");
        }
        for (slot, label) in kimmy_storage::DEFINITION_RESULTS.iter().enumerate() {
            let name = format!("kimmy.sync.definition_repair_indexes.{label}");
            let call = call_of(&name);
            let want = format!("|s|s.sync_definition_repair_indexes[{slot}]");
            assert!(call.ends_with(&want), "{name} does not read slot {slot}: {call}");
        }
        for result in kimmy_cluster::RowResult::ALL {
            let name = format!("kimmy.sync.digest_repair_rows.{}", result.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_digest_repair_rows[kimmy_cluster::RowResult::{}.index()]",
                camel(result.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its result: {call}");
        }
        for reason in kimmy_storage::DefinitionDefer::ALL {
            let name =
                format!("kimmy.sync.divergence_definition_probes.deferred.{}", reason.label());
            let call = call_of(&name);
            let slot = format!(
                "|s|s.sync_definition_deferred[kimmy_storage::DefinitionDefer::{}.index()]",
                camel(reason.label())
            );
            assert!(call.ends_with(&slot), "{name} does not read the slot of its reason: {call}");
        }
    }

    #[test]
    fn each_catching_up_instrument_reads_the_slot_of_its_own_state() {
        // The seven instruments of `kimmy_catching_up{reason}` each read one slot
        // of the one-hot reading. Which slot is written beside the name, so a
        // swap or a copy would publish one state under another's name and pass
        // the coverage test, which reads names only.
        let source = include_str!("logging.rs");
        for state in kimmy_cluster::catchup::STATES {
            let name = format!("\"kimmy.catching_up.{state}\"");
            let at = source.find(&name).unwrap_or_else(|| panic!("no instrument {name}"));
            let call = &source[at..at + source[at..].find(");").expect("the call ends")];
            assert!(
                call.contains(&format!("slot_of(\"{state}\")")),
                "{name} does not read the slot of `{state}`: {call}"
            );
        }
    }

    #[test]
    fn each_instrument_of_whom_the_spent_lives_wait_for_reads_the_slot_of_its_own_reason() {
        let reasons = kimmy_cluster::WaitsFor::ALL.map(kimmy_cluster::WaitsFor::label);
        for (slot, reason) in reasons.into_iter().chain(["unnamed"]).enumerate() {
            let name = format!("kimmy.spent_lives_waits_for.{reason}");
            let call = instrument_call(&name);
            let want = format!("|s|s.ownership.spent_lives_waits[{slot}]");
            assert!(call.ends_with(&want), "{name} does not read slot {slot}: {call}");
        }
    }

    /// The call of the one instrument of this name on the bridge, whitespace removed: from its name to the end of its `observe!`.
    fn instrument_call(name: &str) -> String {
        let source = include_str!("logging.rs");
        let source = &source[..source.find("#[cfg(test)]").expect("a test-only item")];
        let quoted = format!("\"{name}\"");
        assert_eq!(source.matches(&quoted).count(), 1, "{quoted}: one instrument");
        let at = source.find(&quoted).unwrap();
        let call = &source[at..at + source[at..].find(");").expect("the call ends")];
        call.split_whitespace().collect()
    }

    #[test]
    fn each_conflicts_resolved_instrument_reads_the_slot_of_its_own_kind() {
        // The six instruments of `kimmy_conflicts_resolved_total{kind}` each read one slot of
        // `MetricsSnapshot::conflicts_resolved`, which is filled in the order of `LossKind::ALL`.
        // The slot is written beside the name, so a swap or a copy would publish one kind's
        // count under another's name and pass the coverage test, which reads names only. The
        // names are spelled here from the kinds' own labels (`deleteWon` as `delete_won`), so a
        // misspelt instrument is not found and fails too.
        fn snake(label: &str) -> String {
            label.chars().fold(String::new(), |mut out, c| {
                if c.is_ascii_uppercase() {
                    out.push('_');
                }
                out.push(c.to_ascii_lowercase());
                out
            })
        }
        assert_eq!(
            snake("retiredWriter") + &snake("typeClash") + &snake("arrayClash"),
            "retired_writertype_clasharray_clash",
            "the spelling the instruments use"
        );
        for (slot, kind) in kimmy_core::merge_state::LossKind::ALL.iter().enumerate() {
            let name = format!("kimmy.conflicts_resolved.{}", snake(kind.as_str()));
            let call = instrument_call(&name);
            let want = format!("|s|s.conflicts_resolved[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{}`: {call}",
                kind.as_str()
            );
        }
    }

    #[test]
    fn each_loss_records_refused_instrument_reads_the_slot_of_its_own_reason() {
        // As for the kinds of `kimmy_conflicts_resolved_total`: the six instruments of
        // `kimmy_loss_records_refused_total{reason}` read `MetricsSnapshot::loss_records_refused`
        // by an index written beside the name, in the order of `LossRefusal::ALL`.
        for (slot, reason) in kimmy_storage::LossRefusal::ALL.iter().enumerate() {
            let name = format!("kimmy.loss_records_refused.{}", reason.label());
            let call = instrument_call(&name);
            let want = format!("|s|s.loss_records_refused[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{}`: {call}",
                reason.label()
            );
        }
    }

    #[test]
    fn the_resolve_fallback_counter_reads_its_own_field() {
        let call = instrument_call("kimmy.register.resolve_fallback");
        assert!(
            call.ends_with("register_resolve_fallback"),
            "kimmy.register.resolve_fallback reads the stale-row count: {call}"
        );
    }

    #[test]
    fn the_hidden_creation_counter_reads_its_own_field() {
        let call = instrument_call("kimmy.register.hidden_creations");
        assert!(
            call.ends_with("register_hidden_creations"),
            "kimmy.register.hidden_creations reads the hidden creation count: {call}"
        );
    }

    #[test]
    fn the_reserved_name_refusal_counter_reads_its_own_field() {
        let call = instrument_call("kimmy.sync.reserved_names_refused");
        assert!(
            call.ends_with("sync_reserved_names_refused"),
            "kimmy.sync.reserved_names_refused reads the refusal count: {call}"
        );
    }

    #[test]
    fn each_life_burial_instrument_reads_the_slot_of_its_own_route() {
        // As for the values of `within_grant`: one instrument per value of `by`, each reading its own slot of
        // `MetricsSnapshot::register_life_burials`, in the order of `LIFE_BURIAL_LABELS`.
        for (slot, label) in kimmy_storage::LIFE_BURIAL_LABELS.iter().enumerate() {
            let name = format!("kimmy.register.life_burials.{label}");
            let call = instrument_call(&name);
            let want = format!("|s|s.register_life_burials[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{label}`: {call}"
            );
        }
    }

    #[test]
    fn each_aside_instrument_reads_the_slot_of_its_own_outcome() {
        for (slot, outcome) in kimmy_storage::vector_aside::ASIDE_OUTCOMES.iter().enumerate() {
            let name = format!("kimmy.vector.aside.{outcome}");
            let call = instrument_call(&name);
            let want = format!("|s|s.vector_aside[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{outcome}`: {call}"
            );
        }
        let call = instrument_call("kimmy.vector.rows_aside");
        assert!(
            call.ends_with("vector_rows_aside"),
            "kimmy.vector.rows_aside reads the side's count: {call}"
        );
        let call = instrument_call("kimmy.vector.aside_unreadable");
        assert!(
            call.ends_with("vector_aside_unreadable"),
            "kimmy.vector.aside_unreadable reads the count of rows skipped: {call}"
        );
    }

    #[test]
    fn each_instrument_of_the_commit_log_reads_what_its_name_says() {
        for why in kimmy_storage::LogWait::ALL {
            let name = format!("kimmy.commit_log.wait_seconds.{}", why.label());
            let want =
                format!("s.commit_log.waited_us[kimmy_storage::LogWait::{why:?}.slot()]asf64/1e6");
            let call = instrument_call(&name);
            assert!(call.ends_with(&want), "{name}: {call}");
        }
        for (name, field) in [
            ("kimmy.commit_log.appends", "appends.count"),
            ("kimmy.commit_log.append_seconds", "appends.sum_usasf64/1e6"),
            ("kimmy.checkpoints", "checkpoints.count"),
            ("kimmy.checkpoint_seconds", "checkpoints.sum_usasf64/1e6"),
            ("kimmy.commit_log.direct_writes", "direct)"),
            ("kimmy.storage.blocks_missing", "blocks_missing)"),
        ] {
            let call = instrument_call(name);
            assert!(call.ends_with(&format!("s.commit_log.{field}")), "{name}: {call}");
        }
    }

    #[test]
    fn the_snapshot_restart_counters_read_their_own_fields() {
        for (name, field) in [
            ("kimmy.snapshot.join_restarts", "snapshot_join_restart"),
            ("kimmy.snapshot.listed_stages_left", "snapshot_listed_stage_left"),
        ] {
            let call = instrument_call(name);
            assert!(call.ends_with(field), "{name} reads {field}: {call}");
        }
    }

    #[test]
    fn the_register_carry_gauge_reads_its_own_field() {
        let call = instrument_call("kimmy.snapshot_register_carry_bytes");
        assert!(
            call.ends_with("|s|s.snapshot_register_carry_bytes"),
            "kimmy.snapshot_register_carry_bytes reads the carry's size: {call}"
        );
    }

    #[test]
    fn each_snapshot_skip_instrument_reads_the_slot_of_its_own_label() {
        // As for the causes of `kimmy_out_buried_total`: one instrument per value of `within_grant`, each reading its own slot of
        // `MetricsSnapshot::snapshot_documents_skipped`, in the order of `SNAPSHOT_SKIP_LABELS`.
        for (slot, label) in kimmy_storage::SNAPSHOT_SKIP_LABELS.iter().enumerate() {
            let name = format!("kimmy.snapshot_documents_skipped.{label}");
            let call = instrument_call(&name);
            let want = format!("|s|s.snapshot_documents_skipped[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{label}`: {call}"
            );
        }
    }

    #[test]
    fn each_out_instrument_reads_the_slot_of_its_own_cause_and_kind() {
        // The stem guard `every_metrics_series_reaches_the_bridge` cannot see a missing label, so each cause and each kind has its own
        // assertion that its instrument literal is in this file once (`instrument_call` fails on none or two) and reads its slot.
        for (slot, cause) in kimmy_storage::OUT_BURIAL_CAUSES.iter().enumerate() {
            let name = format!("kimmy.out_buried.{cause}");
            let call = instrument_call(&name);
            let want = format!("|s|s.out_buried[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{cause}`: {call}"
            );
        }
        for (slot, table) in kimmy_storage::REGISTER_COMPACTED_TABLES.iter().enumerate() {
            let name = format!("kimmy.register_compacted.{table}");
            let call = instrument_call(&name);
            let want = format!("|s|s.register_compacted[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{table}`: {call}"
            );
        }
        for (slot, kind) in kimmy_storage::OUT_LOSS_KINDS.iter().enumerate() {
            let name = format!("kimmy.out_loss_records.{kind}");
            let call = instrument_call(&name);
            let want = format!("|s|s.out_loss_records[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{kind}`: {call}"
            );
        }
        for (slot, reason) in kimmy_storage::OUT_LOSS_DROP_REASONS.iter().enumerate() {
            let name = format!("kimmy.out_loss_records_dropped.{reason}");
            let call = instrument_call(&name);
            let want = format!("|s|s.out_loss_dropped[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{reason}`: {call}"
            );
        }
        let swaps = instrument_call("kimmy.out_swaps");
        assert!(swaps.ends_with("|s|s.out_swaps"), "kimmy.out_swaps reads the swap count: {swaps}");
        let discarded = instrument_call("kimmy.out_vector_config_discarded");
        assert!(
            discarded.ends_with("|s|s.out_vector_config_discarded"),
            "kimmy.out_vector_config_discarded reads the discard count: {discarded}"
        );
        let ao_mut = instrument_call("kimmy.append_only.replicated_mutation");
        assert!(
            ao_mut.ends_with("|s|s.append_only_replicated_mutations"),
            "kimmy.append_only.replicated_mutation reads the append-only mutation count: {ao_mut}"
        );
        for (slot, what) in kimmy_storage::OUT_TARGET_CHANGE_KINDS.iter().enumerate() {
            let name = format!("kimmy.out_target_changed.{what}");
            let call = instrument_call(&name);
            let want = format!("|s|s.out_target_changed[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{what}`: {call}"
            );
        }
        for (name, field) in [
            ("kimmy.out_unbound_stages", "|s|s.out_unbound_stages"),
            ("kimmy.out_oldest_unbound_stage_age", "|s|s.out_oldest_unbound_stage_age_seconds"),
            ("kimmy.out_unbound_stage_bytes", "|s|s.out_unbound_stage_bytes"),
        ] {
            let call = instrument_call(name);
            assert!(call.ends_with(field), "{name} reads {field}: {call}");
        }
    }

    #[test]
    fn each_api_refused_instrument_reads_the_slot_of_its_own_code() {
        // `every_metrics_series_reaches_the_bridge` matches by stem, so one instrument among several labels satisfies it while the others are
        // missing. This asserts every code's own instrument literal is in this file once (`instrument_call` fails on none or two) and that
        // it reads the slot of its code in `REFUSED_CODES`, the order the snapshot's array is filled in.
        for (slot, code) in kimmy_api::metrics::REFUSED_CODES.iter().enumerate() {
            let name = format!("kimmy.api_refused.{}", code.as_str());
            let call = instrument_call(&name);
            let want = format!("|s|s.api_refused[{slot}]");
            assert!(
                call.ends_with(&want),
                "{name} does not read slot {slot}, the slot of `{}`: {call}",
                code.as_str()
            );
        }
    }

    #[test]
    fn every_progress_writer_reaches_the_bridge() {
        // The instruments index the snapshot's array by position, so each must
        // name the writer at that position; a swap would publish one writer's
        // age under another's name.
        let source = include_str!("logging.rs");
        for (slot, task) in kimmy_api::metrics::PROGRESS_WRITERS.iter().enumerate() {
            let call = format!(
                "task_progress_age!(\"kimmy.task.progress_age.{task}\", {slot}, \"{task}\");"
            );
            assert!(source.contains(&call), "the bridge has no `{call}`");
        }
    }

    /// This file up to its tests, without `NOT_BRIDGED`, whose third field names
    /// instruments and would count as a second registration of each.
    fn instrument_source() -> String {
        let source = include_str!("logging.rs");
        let list = source.find("#[cfg(test)]\nconst NOT_BRIDGED").expect("the list");
        let after = source.find("/// Register every instrument of the hold decomposition").unwrap();
        let end = source.find("#[cfg(test)]\nmod tests").expect("the tests");
        format!("{}{}", &source[..list], &source[after..end])
    }

    /// No member stops a subscription, so the bridge has no instrument counting stopped ones.
    /// CLAIM: the bridge registers no `kimmy.webhook.subscriptions.invalidated`.
    #[test]
    fn the_bridge_has_no_instrument_for_a_stopped_subscription() {
        let bridge = instrument_source();
        assert!(
            bridge.contains("\"kimmy.webhook.subscriptions.active\",")
                && bridge.contains("\"kimmy.webhook.subscriptions.unreadable\","),
            "premise: the source read is the bridge, with the webhook subscription instruments"
        );
        assert!(
            !bridge.contains("\"kimmy.webhook.subscriptions.invalidated\""),
            "CLAIM: the bridge registers no `kimmy.webhook.subscriptions.invalidated`"
        );
    }

    /// The stalled gauge has one instrument for each cause. [`every_metrics_series_reaches_the_bridge`] matches a
    /// labelled series by its stem, so either of the two would satisfy it for both, and
    /// [`no_two_bridge_instruments_read_the_same_field`] would pass if each read the other's field. CLAIMS, for each
    /// cause: (1) the bridge registers it, once; (2) it reads that cause's own field.
    #[test]
    fn both_causes_of_a_stalled_subscription_reach_the_bridge() {
        let bridge = instrument_source();
        assert!(
            bridge.contains("\"kimmy.webhook.subscriptions.active\","),
            "premise: the source read is the bridge, with the webhook subscription instruments"
        );
        for cause in ["waiting", "unreachable"] {
            let instrument = format!("\"kimmy.webhook.subscriptions.stalled.{cause}\",");
            assert_eq!(
                bridge.matches(&instrument).count(),
                1,
                "CLAIM (1): the bridge registers {instrument} once"
            );
            let (_, call) = bridge.split_once(&instrument).unwrap();
            let (arguments, _) = call.split_once(");").expect("premise: the call has an end");
            assert_eq!(
                arguments.rsplit(',').next().unwrap_or_default().trim(),
                format!("webhook_{cause}"),
                "CLAIM (2): {instrument} reads the field of its own cause"
            );
        }
    }

    #[test]
    fn every_metrics_series_reaches_the_bridge() {
        // The guard the bridge did not have. `/metrics` is the surface an
        // operator scrapes directly and OTLP is the one a collector reads, and
        // a series on the first and not the second is invisible to everything
        // downstream of the collector — which is where the alerting lives.
        //
        // Matching is by name, and it has to tolerate the convention this
        // module already uses: a labelled Prometheus series becomes one
        // instrument per label value (`kimmy_responses_total{class}` is
        // `kimmy.responses.2xx`, `.4xx`, `.5xx`), so a series counts as
        // bridged when some instrument name starts with its stem.
        // `include_str!` rather than reading the path at runtime: it resolves
        // at compile time, so the test does not depend on the working
        // directory a `cargo test` invocation happens to have. Every
        // instrument name is a `"kimmy.…"` literal, wherever on the line it
        // sits — some `observe!` calls are one-liners.
        let source = include_str!("logging.rs");
        let mut bridged: Vec<String> = Vec::new();
        for (i, _) in source.match_indices("\"kimmy.") {
            let rest = &source[i + 1..];
            let Some(end) = rest.find('"') else { continue };
            bridged.push(format!(
                "kimmy_{}",
                rest[..end].trim_start_matches("kimmy.").replace('.', "_")
            ));
        }
        bridged.sort();
        bridged.dedup();
        assert!(
            bridged.len() > 30,
            "found {} instruments; the scrape of this file broke",
            bridged.len()
        );

        // Where the OTLP name is not a prefix transform of the Prometheus one.
        // Both of these predate the guard and are bridged correctly; the names
        // simply do not line up textually, and renaming a published instrument
        // to please a test would be the wrong way round.
        let aliases = [("kimmy_webhook_deliveries", "kimmy_webhook_delivered")];

        // The whole page, engine block included: the nine series that block
        // holds were on `/metrics` and off the bridge for as long as the
        // guard rendered the process counters alone (ADR-142).
        let rendered = kimmy_api::metrics::Metrics::default()
            .render_with(&kimmy_api::metrics::StorageReadings::default());

        // An exception has to carry a reason, or the list becomes the place a
        // series goes to stop being asked about — which is the failure this
        // whole test exists to prevent, rebuilt one level up.
        let instruments = &source[..source.find("#[cfg(test)]").expect("a test-only item")];
        for (name, why, summaries) in NOT_BRIDGED {
            assert!(
                why.trim().len() > 40,
                "`{name}` is in NOT_BRIDGED with no real reason. An exception that does not say \
                 why is indistinguishable from an oversight, which is how the twelve got there"
            );
            // The summaries it says are bridged are on the bridge, once each,
            // counted over the instruments and not over this list of them.
            for instrument in *summaries {
                assert_eq!(
                    instruments.matches(&format!("\"{instrument}\",")).count(),
                    1,
                    "NOT_BRIDGED says `{instrument}` carries `{name}`'s sum or count, and it is \
                     not an instrument on the bridge"
                );
            }
            // And it has to name a series that still exists. An exception that
            // outlives the series it excused is a permission nobody granted.
            assert!(
                rendered.lines().any(|l| l
                    .strip_prefix("# TYPE ")
                    .is_some_and(|r| { r.split_whitespace().next() == Some(name) })),
                "NOT_BRIDGED names `{name}`, which /metrics no longer exposes. Remove the entry"
            );
        }

        let mut unbridged = Vec::new();
        for line in rendered.lines() {
            let Some(rest) = line.strip_prefix("# TYPE ") else { continue };
            let series = rest.split_whitespace().next().expect("a series name");
            let stem = series.strip_suffix("_total").unwrap_or(series);
            // `_seconds` is a Prometheus unit suffix; the bridge carries the
            // unit in the instrument's own `with_unit`, so the names differ.
            let stem = stem.strip_suffix("_seconds").unwrap_or(stem);
            let stem = aliases.iter().find(|(from, _)| *from == stem).map_or(stem, |(_, to)| *to);
            if bridged.iter().any(|b| b == stem || b.starts_with(&format!("{stem}_"))) {
                continue;
            }
            if NOT_BRIDGED.iter().any(|(name, _, _)| *name == series) {
                continue;
            }
            unbridged.push(series.to_string());
        }
        assert!(
            unbridged.is_empty(),
            "these /metrics series reach no OTLP instrument: {unbridged:?}. Add an `observe!` \
             for each in `install`, or, if one genuinely cannot be bridged, add it to \
             NOT_BRIDGED with the reason. OTLP is a standing requirement, so silence is not \
             the default"
        );
    }

    /// A `Metadata` for a callsite that does not exist, so the filter can be
    /// asked about targets and kinds no test would otherwise produce.
    ///
    /// `tracing::Metadata::new` is public and this constructs nothing that is
    /// ever registered or emitted — it is an argument to a pure predicate.
    fn meta(target: &'static str, kind: tracing::metadata::Kind) -> tracing::Metadata<'static> {
        tracing::Metadata::new(
            "callsite",
            target,
            tracing::Level::INFO,
            None,
            None,
            None,
            tracing::field::FieldSet::new(&[], tracing::callsite::Identifier(&TEST_CALLSITE)),
            kind,
        )
    }

    struct TestCallsite;
    impl tracing::callsite::Callsite for TestCallsite {
        fn set_interest(&self, _: tracing::subscriber::Interest) {}
        fn metadata(&self) -> &tracing::Metadata<'_> {
            unreachable!("never registered; only its identifier is used")
        }
    }
    static TEST_CALLSITE: TestCallsite = TestCallsite;

    #[test]
    fn only_spans_are_exported_and_never_the_audit_target() {
        // ADR-068's promise, as a check rather than a sentence, in both
        // directions — a filter that excluded too much would silently stop
        // exporting the spans the feature exists for.
        let span = |target| exported(&meta(target, tracing::metadata::Kind::SPAN));
        let event = |target| exported(&meta(target, tracing::metadata::Kind::EVENT));

        // Spans go, from every crate that has them.
        for target in [
            "kimmy_api::exec",
            "kimmy_api::routes",
            "kimmy_api::dispatch",
            "kimmy_storage::engine",
            "kimmy_cluster::peers",
            "kimmy_vector::worker",
            "kimmyd::node",
        ] {
            assert!(span(target), "{target} spans must be exported");
        }

        // **Events never do.** `tracing-opentelemetry` would otherwise attach
        // each one to its enclosing span *with its own fields*, and this
        // codebase's log lines carry `db`, `collection`, `user` and webhook
        // `url`s — the exact things `include_names` gates. Caught against a
        // live collector: a `create_collection` span arrived carrying
        // `collection: "orders"` as an event field while every span attribute
        // was correctly empty.
        for target in ["kimmy_storage::engine", "kimmy_api::dispatch", "kimmy_auth::users"] {
            assert!(!event(target), "{target} events must not be exported");
        }

        // And the audit target is refused as both, unconditionally. The span
        // rule already covers today's records — they are events — but the
        // promise is about identities, not about how one layer is filtered.
        assert!(!event(kimmy_api::telemetry::AUDIT_TARGET));
        assert!(!span(kimmy_api::telemetry::AUDIT_TARGET));

        // Near misses, because a `starts_with` or a `contains` would catch
        // these too and quietly stop exporting real spans.
        for target in ["kimmy::auditor", "kimmy_audit", "audit"] {
            assert!(span(target), "{target} must still be exported");
        }
    }

    #[test]
    fn the_signal_path_is_appended_to_the_base_exactly_once() {
        // The exporter takes a programmatic endpoint verbatim, so getting this
        // wrong is a node that POSTs to the collector's root and is answered
        // 404 forever — while serving perfectly, which is why it would not be
        // noticed.
        assert_eq!(
            signal_url("http://otel-collector:4318", "v1/traces"),
            "http://otel-collector:4318/v1/traces"
        );
        // A trailing slash must not double one.
        assert_eq!(
            signal_url("http://otel-collector:4318/", "v1/metrics"),
            "http://otel-collector:4318/v1/metrics"
        );
        // A collector behind a path prefix keeps it, for the same reason
        // OIDC discovery is appended rather than URL-joined.
        assert_eq!(signal_url("http://gateway/otlp", "v1/traces"), "http://gateway/otlp/v1/traces");
    }

    #[test]
    fn the_default_configuration_installs_no_exporter() {
        // Telemetry off is the default, and "off" has to mean no exporter and
        // no connection rather than an exporter pointed at nothing. Checked
        // through the guard rather than through `init`, which installs a
        // process-global subscriber and so can only run once per test binary.
        let cfg = TelemetryConfig::default();
        assert!(!cfg.is_configured());

        let guard = TelemetryGuard::inert();
        assert!(guard.tracer.is_none(), "no span exporter");
        assert!(guard.meter.is_none(), "no metric exporter");
    }

    /// Nodes sharing a `service.name` are told apart by `service.instance.id`:
    /// a UUID, and a new one for each process.
    #[test]
    fn the_resource_carries_a_service_instance_id_of_its_own() {
        let cfg = TelemetryConfig::default();
        let key = opentelemetry::Key::from_static_str(semconv::SERVICE_INSTANCE_ID);
        assert_eq!(key.as_str(), "service.instance.id");
        let of = |instance: String| {
            let value = resource(&cfg, &instance).get(&key).expect("service.instance.id");
            let value = value.as_str().into_owned();
            assert!(uuid::Uuid::parse_str(&value).is_ok(), "not a UUID: {value}");
            value
        };
        let (one, two) = (of(new_instance_id()), of(new_instance_id()));
        assert_ne!(one, two, "two processes, one instance id");
    }

    #[test]
    fn the_resource_carries_the_version_and_the_commit_this_binary_was_built_from() {
        // Paired for the same reason the startup log pairs them: during a
        // rolling upgrade the question is which build this exactly is, and a
        // version number alone does not answer it between releases.
        let cfg = TelemetryConfig { service_name: "kimmydb-test".into(), ..Default::default() };
        let resource = resource(&cfg, &new_instance_id());

        assert_eq!(
            resource.get(&opentelemetry::Key::from_static_str(semconv::SERVICE_NAME)),
            Some(opentelemetry::Value::from("kimmydb-test"))
        );
        assert_eq!(
            resource.get(&opentelemetry::Key::from_static_str(semconv::SERVICE_VERSION)),
            Some(opentelemetry::Value::from(kimmy_core::build::VERSION))
        );
        assert_eq!(
            resource.get(&opentelemetry::Key::from_static_str("service.commit")),
            Some(opentelemetry::Value::from(kimmy_core::build::COMMIT))
        );
    }

    #[test]
    fn the_configured_protocol_decides_the_encoding() {
        let mut cfg = TelemetryConfig::default();
        assert!(matches!(protocol(&cfg), Protocol::HttpBinary));
        cfg.protocol = "http/json".into();
        assert!(matches!(protocol(&cfg), Protocol::HttpJson));
    }

    /// Every reason a replication connection can fail to be served has an OTLP
    /// instrument, named for its label: the table is built by hand, and `release` was
    /// once left out of it.
    #[test]
    fn every_serve_failure_reason_has_an_otlp_instrument() {
        let source = include_str!("logging.rs");
        let source = &source[..source.find("#[cfg(test)]\nmod tests").expect("the tests")];
        for reason in kimmy_cluster::ServeFailure::ALL {
            let name = format!("\"kimmy.sync.serve_failures.{}\"", reason.label());
            assert_eq!(source.matches(&name).count(), 1, "{name} must be registered once");
        }
        assert_eq!(
            source.matches("\"kimmy.sync.serve_failures.").count(),
            kimmy_cluster::ServeFailure::COUNT,
            "an instrument for a reason that does not exist"
        );
    }
}
