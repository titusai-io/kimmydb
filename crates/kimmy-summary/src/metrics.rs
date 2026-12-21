//! Summary worker metrics and telemetry counters (ADR-290).
//!
//! Every label key aligns with the documented label families (`kind`, `class`, `task`, `holder`)
//! exported by `kimmy-api`'s `/metrics` endpoint:
//!
//! - `kimmy_summary_provider_requests_total`
//! - `kimmy_summary_provider_input_tokens_total`
//! - `kimmy_summary_provider_output_tokens_total`
//! - `kimmy_summary_updates_total{kind="incremental|full"}`
//! - `kimmy_summary_deletes_total`
//! - `kimmy_summary_hierarchical_folds_total`
//! - `kimmy_summary_failures_total{class="retryable|permanent"}`
//! - `kimmy_summary_provider_errors_total{kind="connect|timeout|reset|other"}`
//! - `kimmy_summary_skipped_not_owned_total`
//! - `kimmy_summary_skipped_ungrouped_total`
//! - `kimmy_summary_rate_limited_total`
//! - `kimmy_summary_deferred_partition_total`
//! - `kimmy_summary_majority_blocked` (gauge: `0` or `1`)
//! - `kimmy_summary_stale_groups` (gauge)

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::Mutex;

use crate::error::{FailureClass, SummaryError, TransportKind};

/// Snapshot of [`SummaryMetrics`] values for Prometheus rendering and tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SummaryMetricsSnapshot {
    pub provider_requests: u64,
    pub provider_input_tokens: u64,
    pub provider_output_tokens: u64,
    pub updates_incremental: u64,
    pub updates_full: u64,
    pub deletes: u64,
    pub hierarchical_folds: u64,
    pub failures_retryable: u64,
    pub failures_permanent: u64,
    pub transport_errors: [u64; 4],
    pub skipped_not_owned: u64,
    pub skipped_ungrouped: u64,
    pub rate_limited: u64,
    pub deferred_partition: u64,
    pub majority_blocked: u64,
    pub stale_groups: u64,
}

/// Shared atomic counters updated by [`crate::SummaryWorker`] and read by `/metrics`.
#[derive(Debug, Default)]
pub struct SummaryMetrics {
    pub provider_requests: AtomicU64,
    pub provider_input_tokens: AtomicU64,
    pub provider_output_tokens: AtomicU64,
    pub updates_incremental: AtomicU64,
    pub updates_full: AtomicU64,
    pub deletes: AtomicU64,
    pub hierarchical_folds: AtomicU64,
    pub failures_retryable: AtomicU64,
    pub failures_permanent: AtomicU64,
    pub transport_errors: [AtomicU64; 4],
    pub skipped_not_owned: AtomicU64,
    pub skipped_ungrouped: AtomicU64,
    pub rate_limited: AtomicU64,
    pub deferred_partition: AtomicU64,
    pub majority_blocked: AtomicU64,
    pub stale_groups: AtomicU64,
    last_progress: Mutex<Option<Instant>>,
}

impl SummaryMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record a completed outbound LLM provider request and its billed tokens.
    pub fn record_provider_call(&self, input_tokens: u64, output_tokens: u64) {
        self.provider_requests.fetch_add(1, Ordering::Relaxed);
        if input_tokens > 0 {
            self.provider_input_tokens.fetch_add(input_tokens, Ordering::Relaxed);
        }
        if output_tokens > 0 {
            self.provider_output_tokens.fetch_add(output_tokens, Ordering::Relaxed);
        }
    }

    /// Record a committed summary update (`incremental` or `full`).
    pub fn record_update(&self, incremental: bool) {
        if incremental {
            self.updates_incremental.fetch_add(1, Ordering::Relaxed);
        } else {
            self.updates_full.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record a committed empty-group summary deletion.
    pub fn record_delete(&self) {
        self.deletes.fetch_add(1, Ordering::Relaxed);
    }

    /// Record an invocation of bounded hierarchical tree folding.
    pub fn record_hierarchical_fold(&self) {
        self.hierarchical_folds.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a classified compaction failure and its transport error kind (if applicable).
    pub fn record_failure(&self, error: &SummaryError) {
        match error.failure_class() {
            Some(FailureClass::Retryable) => {
                self.failures_retryable.fetch_add(1, Ordering::Relaxed);
            }
            Some(FailureClass::Permanent) => {
                self.failures_permanent.fetch_add(1, Ordering::Relaxed);
            }
            None => {}
        }
        if let Some(kind) = error.transport_kind() {
            self.transport_errors[kind.index()].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Record an oplog entry skipped because this member does not own the collection.
    pub fn record_skipped_not_owned(&self) {
        self.skipped_not_owned.fetch_add(1, Ordering::Relaxed);
    }

    /// Record source document(s) skipped because `group_by` was absent, null, or not a valid `DocId`.
    pub fn record_skipped_ungrouped(&self, count: u64) {
        if count > 0 {
            self.skipped_ungrouped.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Record a compaction attempt delayed by the per-collection `max_calls_per_minute` bucket.
    pub fn record_rate_limited(&self) {
        self.rate_limited.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a compaction batch deferred because this member lacks majority visibility.
    pub fn record_deferred_partition(&self) {
        self.deferred_partition.fetch_add(1, Ordering::Relaxed);
    }

    /// Update the `kimmy_summary_majority_blocked` gauge (`0` or `1`).
    pub fn set_majority_blocked(&self, blocked: bool) {
        self.majority_blocked.store(u64::from(blocked), Ordering::Relaxed);
    }

    /// Update the `kimmy_summary_stale_groups` gauge.
    pub fn set_stale_groups(&self, count: u64) {
        self.stale_groups.store(count, Ordering::Relaxed);
    }

    /// Transport failure count for one [`TransportKind`].
    pub fn transport_failures(&self, kind: TransportKind) -> u64 {
        self.transport_errors[kind.index()].load(Ordering::Relaxed)
    }

    /// Mark the current instant as worker progress for `kimmy_task_progress_age_seconds`.
    pub fn progressed(&self) {
        *self.last_progress.lock() = Some(Instant::now());
    }

    /// When the worker last made progress; `None` before its first completed turn.
    pub fn last_progress(&self) -> Option<Instant> {
        *self.last_progress.lock()
    }

    /// Capture an instantaneous snapshot of all counters and gauges.
    pub fn snapshot(&self) -> SummaryMetricsSnapshot {
        SummaryMetricsSnapshot {
            provider_requests: self.provider_requests.load(Ordering::Relaxed),
            provider_input_tokens: self.provider_input_tokens.load(Ordering::Relaxed),
            provider_output_tokens: self.provider_output_tokens.load(Ordering::Relaxed),
            updates_incremental: self.updates_incremental.load(Ordering::Relaxed),
            updates_full: self.updates_full.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            hierarchical_folds: self.hierarchical_folds.load(Ordering::Relaxed),
            failures_retryable: self.failures_retryable.load(Ordering::Relaxed),
            failures_permanent: self.failures_permanent.load(Ordering::Relaxed),
            transport_errors: [
                self.transport_errors[0].load(Ordering::Relaxed),
                self.transport_errors[1].load(Ordering::Relaxed),
                self.transport_errors[2].load(Ordering::Relaxed),
                self.transport_errors[3].load(Ordering::Relaxed),
            ],
            skipped_not_owned: self.skipped_not_owned.load(Ordering::Relaxed),
            skipped_ungrouped: self.skipped_ungrouped.load(Ordering::Relaxed),
            rate_limited: self.rate_limited.load(Ordering::Relaxed),
            deferred_partition: self.deferred_partition.load(Ordering::Relaxed),
            majority_blocked: self.majority_blocked.load(Ordering::Relaxed),
            stale_groups: self.stale_groups.load(Ordering::Relaxed),
        }
    }

    /// Construct a pre-seeded metrics instance for metrics rendering tests in other crates.
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn for_test(last_progress: Option<Instant>, snapshot: SummaryMetricsSnapshot) -> Self {
        Self {
            provider_requests: AtomicU64::new(snapshot.provider_requests),
            provider_input_tokens: AtomicU64::new(snapshot.provider_input_tokens),
            provider_output_tokens: AtomicU64::new(snapshot.provider_output_tokens),
            updates_incremental: AtomicU64::new(snapshot.updates_incremental),
            updates_full: AtomicU64::new(snapshot.updates_full),
            deletes: AtomicU64::new(snapshot.deletes),
            hierarchical_folds: AtomicU64::new(snapshot.hierarchical_folds),
            failures_retryable: AtomicU64::new(snapshot.failures_retryable),
            failures_permanent: AtomicU64::new(snapshot.failures_permanent),
            transport_errors: snapshot.transport_errors.map(AtomicU64::new),
            skipped_not_owned: AtomicU64::new(snapshot.skipped_not_owned),
            skipped_ungrouped: AtomicU64::new(snapshot.skipped_ungrouped),
            rate_limited: AtomicU64::new(snapshot.rate_limited),
            deferred_partition: AtomicU64::new(snapshot.deferred_partition),
            majority_blocked: AtomicU64::new(snapshot.majority_blocked),
            stale_groups: AtomicU64::new(snapshot.stale_groups),
            last_progress: Mutex::new(last_progress),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_recording_and_snapshot_round_trip() {
        let m = SummaryMetrics::new();
        m.record_provider_call(120, 45);
        m.record_update(true);
        m.record_update(false);
        m.record_delete();
        m.record_hierarchical_fold();
        m.record_failure(&SummaryError::Transport {
            provider: "openai",
            kind: TransportKind::Timeout,
            detail: "timed out".into(),
        });
        m.record_failure(&SummaryError::EmptyResponse { provider: "openai" });
        m.record_skipped_not_owned();
        m.record_skipped_ungrouped(3);
        m.record_rate_limited();
        m.record_deferred_partition();
        m.set_majority_blocked(true);
        m.set_stale_groups(2);
        m.progressed();

        let snap = m.snapshot();
        assert_eq!(snap.provider_requests, 1);
        assert_eq!(snap.provider_input_tokens, 120);
        assert_eq!(snap.provider_output_tokens, 45);
        assert_eq!(snap.updates_incremental, 1);
        assert_eq!(snap.updates_full, 1);
        assert_eq!(snap.deletes, 1);
        assert_eq!(snap.hierarchical_folds, 1);
        assert_eq!(snap.failures_retryable, 1);
        assert_eq!(snap.failures_permanent, 1);
        assert_eq!(m.transport_failures(TransportKind::Timeout), 1);
        assert_eq!(snap.skipped_not_owned, 1);
        assert_eq!(snap.skipped_ungrouped, 3);
        assert_eq!(snap.rate_limited, 1);
        assert_eq!(snap.deferred_partition, 1);
        assert_eq!(snap.majority_blocked, 1);
        assert_eq!(snap.stale_groups, 2);
        assert!(m.last_progress().is_some());
    }
}
