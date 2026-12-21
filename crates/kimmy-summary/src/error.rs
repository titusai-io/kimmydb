//! Summary pipeline errors and fault classification (ADR-290).

use std::time::Duration;

use kimmy_storage::class_step;
use thiserror::Error;

pub type Result<T, E = SummaryError> = std::result::Result<T, E>;

/// Maximum backoff or `Retry-After` honor cap for retryable provider failures.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(300);

/// What part of reaching a summary provider failed.
///
/// Matches the `kind` label on `kimmy_summary_provider_errors_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    /// Connection could not be established: DNS, TCP, or TLS.
    Connect,
    /// The client's own deadline passed before a response arrived.
    Timeout,
    /// The connection was established and then failed mid-request.
    Reset,
    /// Anything `reqwest` does not classify more specifically.
    Other,
}

impl TransportKind {
    pub const ALL: [TransportKind; 4] = [
        TransportKind::Connect,
        TransportKind::Timeout,
        TransportKind::Reset,
        TransportKind::Other,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            TransportKind::Connect => "connect",
            TransportKind::Timeout => "timeout",
            TransportKind::Reset => "reset",
            TransportKind::Other => "other",
        }
    }

    pub const fn index(self) -> usize {
        match self {
            TransportKind::Connect => 0,
            TransportKind::Timeout => 1,
            TransportKind::Reset => 2,
            TransportKind::Other => 3,
        }
    }
}

impl std::fmt::Display for TransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Whether a summary compaction failure is worth retrying with backoff or permanent for the
/// current `(group_id, live_source_digest, config_fingerprint)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    Retryable,
    Permanent,
}

impl FailureClass {
    pub const ALL: [FailureClass; 2] = [FailureClass::Retryable, FailureClass::Permanent];

    pub const fn as_str(self) -> &'static str {
        match self {
            FailureClass::Retryable => "retryable",
            FailureClass::Permanent => "permanent",
        }
    }
}

impl std::fmt::Display for FailureClass {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What an error says of this member's health to the ADR-213 yield evaluator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The storage engine or oplog consumer failed: this member's own fault.
    Local,
    /// The remote LLM provider, network, or response failed: not this member's health.
    Remote,
    /// Node policy or configuration cannot satisfy the request: neutral.
    Config,
    /// Shutdown or task cancellation: no fault.
    Stopping,
    /// Tenant action (collection/database dropped, writer busy, stale write): neutral.
    Tenant,
}

#[derive(Debug, Error)]
pub enum SummaryError {
    #[error("environment variable {var} is not set, so the summary provider has no API key")]
    MissingApiKey { var: String },

    #[error("this node's summary provider policy refuses the configuration: {0}")]
    PolicyRefused(String),

    #[error(
        "no summary provider profile named {name:?} is configured on this node \
         (summary.providers.{name})"
    )]
    UnknownProfile { name: String },

    #[error("could not reach the {provider} summary provider ({kind}): {detail}")]
    Transport { provider: &'static str, kind: TransportKind, detail: String },

    #[error("could not reach the {provider} summary provider (connect): {detail}")]
    ResolverBusy { provider: &'static str, detail: String },

    #[error("the {provider} summary provider returned HTTP {status}: {detail}")]
    ProviderRejected {
        provider: &'static str,
        status: u16,
        detail: String,
        retry_after: Option<Duration>,
    },

    #[error("the {provider} summary provider returned an empty or whitespace-only response")]
    EmptyResponse { provider: &'static str },

    #[error("the {provider} summary provider returned an unusable response: {detail}")]
    MalformedResponse { provider: &'static str, detail: String },

    #[error("summary response failed output_schema validation: {detail}")]
    SchemaValidationFailed { detail: String },

    #[error(
        "hierarchical folding required {calls} LLM calls, exceeding the maximum of {max_calls}"
    )]
    FoldBudgetExceeded { calls: usize, max_calls: usize },

    #[error("hierarchical folding failed to converge at depth {depth}: {detail}")]
    FoldNonConvergent { depth: usize, detail: String },

    #[error("summary compaction cancelled")]
    Cancelled,

    #[error(
        "the stored position of consumer {consumer:?} is not a usable resume token; \
         cannot resume"
    )]
    StoredPositionUnusable { consumer: String },

    #[error("the summary change stream ended unexpectedly: {cause}")]
    StreamEnded { cause: String },

    #[error(transparent)]
    Storage(#[from] kimmy_storage::StorageError),

    #[error(transparent)]
    Core(#[from] kimmy_core::Error),
}

fn tenant_driven(error: &kimmy_core::Error) -> bool {
    matches!(
        error,
        kimmy_core::Error::DatabaseNotFound(_)
            | kimmy_core::Error::CollectionNotFound { .. }
            | kimmy_core::Error::DocumentNotFound(_)
    )
}

impl SummaryError {
    /// Classify a compaction failure as retryable or permanent (returns `None` for cancellation or
    /// node shutdown, which are never persisted as `lastError`).
    pub fn failure_class(&self) -> Option<FailureClass> {
        match self {
            SummaryError::Cancelled
            | SummaryError::Storage(kimmy_storage::StorageError::Stopping(_)) => None,
            SummaryError::Transport { .. } | SummaryError::ResolverBusy { .. } => {
                Some(FailureClass::Retryable)
            }
            SummaryError::ProviderRejected { status, .. } => {
                if *status == 408 || *status == 429 || (500..=599).contains(status) {
                    Some(FailureClass::Retryable)
                } else {
                    Some(FailureClass::Permanent)
                }
            }
            SummaryError::MissingApiKey { .. }
            | SummaryError::PolicyRefused(_)
            | SummaryError::UnknownProfile { .. }
            | SummaryError::EmptyResponse { .. }
            | SummaryError::MalformedResponse { .. }
            | SummaryError::SchemaValidationFailed { .. }
            | SummaryError::FoldBudgetExceeded { .. }
            | SummaryError::FoldNonConvergent { .. } => Some(FailureClass::Permanent),
            SummaryError::StoredPositionUnusable { .. }
            | SummaryError::StreamEnded { .. }
            | SummaryError::Storage(_)
            | SummaryError::Core(_) => Some(FailureClass::Retryable),
        }
    }

    pub fn is_retryable(&self) -> bool {
        self.failure_class() == Some(FailureClass::Retryable)
    }

    pub fn is_permanent(&self) -> bool {
        self.failure_class() == Some(FailureClass::Permanent)
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(
            self,
            SummaryError::Cancelled
                | SummaryError::Storage(kimmy_storage::StorageError::Stopping(_))
        )
    }

    /// Stable machine-readable error code recorded in `lastError.code`.
    pub fn error_code(&self) -> &'static str {
        match self {
            SummaryError::MissingApiKey { .. } => "missing_api_key",
            SummaryError::PolicyRefused(_) => "policy_refused",
            SummaryError::UnknownProfile { .. } => "unknown_profile",
            SummaryError::Transport { kind, .. } => match kind {
                TransportKind::Connect => "transport_connect",
                TransportKind::Timeout => "transport_timeout",
                TransportKind::Reset => "transport_reset",
                TransportKind::Other => "transport_error",
            },
            SummaryError::ResolverBusy { .. } => "resolver_busy",
            SummaryError::ProviderRejected { status, .. } => match *status {
                400 => "provider_bad_request",
                401 => "provider_unauthorized",
                403 => "provider_forbidden",
                404 => "provider_not_found",
                408 => "provider_timeout",
                422 => "provider_unprocessable",
                429 => "provider_rate_limited",
                500..=599 => "provider_server_error",
                _ => "provider_rejected",
            },
            SummaryError::EmptyResponse { .. } => "empty_response",
            SummaryError::MalformedResponse { .. } => "malformed_response",
            SummaryError::SchemaValidationFailed { .. } => "schema_validation_failed",
            SummaryError::FoldBudgetExceeded { .. } => "fold_budget_exceeded",
            SummaryError::FoldNonConvergent { .. } => "fold_non_convergent",
            SummaryError::Cancelled => "cancelled",
            SummaryError::StoredPositionUnusable { .. } => "stored_position_unusable",
            SummaryError::StreamEnded { .. } => "stream_ended",
            SummaryError::Storage(_) => "storage_error",
            SummaryError::Core(_) => "core_error",
        }
    }

    /// Provider-requested retry delay (`Retry-After` on HTTP 429), capped at [`MAX_RETRY_AFTER`].
    pub fn retry_after(&self) -> Option<Duration> {
        match self {
            SummaryError::ProviderRejected { retry_after: Some(d), .. } => {
                Some((*d).min(MAX_RETRY_AFTER))
            }
            _ => None,
        }
    }

    /// Transport failure category for `kimmy_summary_provider_errors_total{kind=...}`.
    pub fn transport_kind(&self) -> Option<TransportKind> {
        match self {
            SummaryError::Transport { kind, .. } => Some(*kind),
            SummaryError::ResolverBusy { .. } => Some(TransportKind::Connect),
            _ => None,
        }
    }

    /// ADR-213 health fault classification.
    pub fn fault(&self) -> Fault {
        match self {
            SummaryError::Cancelled
            | SummaryError::Storage(kimmy_storage::StorageError::Stopping(_)) => Fault::Stopping,
            SummaryError::Storage(
                kimmy_storage::StorageError::WriterBusy { .. }
                | kimmy_storage::StorageError::Stale { .. },
            ) => Fault::Tenant,
            SummaryError::Storage(kimmy_storage::StorageError::Core(e)) | SummaryError::Core(e)
                if tenant_driven(e) =>
            {
                Fault::Tenant
            }
            SummaryError::Storage(_)
            | SummaryError::Core(_)
            | SummaryError::StoredPositionUnusable { .. }
            | SummaryError::StreamEnded { .. } => Fault::Local,
            SummaryError::ResolverBusy { .. }
            | SummaryError::MissingApiKey { .. }
            | SummaryError::PolicyRefused(_)
            | SummaryError::UnknownProfile { .. } => Fault::Config,
            SummaryError::Transport { .. }
            | SummaryError::ProviderRejected { .. }
            | SummaryError::EmptyResponse { .. }
            | SummaryError::MalformedResponse { .. }
            | SummaryError::SchemaValidationFailed { .. }
            | SummaryError::FoldBudgetExceeded { .. }
            | SummaryError::FoldNonConvergent { .. } => Fault::Remote,
        }
    }

    /// Report this error to the current ADR-213 `class_step` cell.
    pub fn note_fault(&self) {
        match self.fault() {
            Fault::Local => {
                class_step::local_fault();
                class_step::cycle(true);
            }
            Fault::Remote => class_step::remote_fault(),
            Fault::Config => class_step::config_fault(),
            Fault::Stopping | Fault::Tenant => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_status_classification_matches_adr_290() {
        for retryable in [408, 429, 500, 502, 503, 504] {
            let err = SummaryError::ProviderRejected {
                provider: "openai",
                status: retryable,
                detail: "transient".into(),
                retry_after: Some(Duration::from_secs(600)),
            };
            assert!(err.is_retryable(), "status {retryable} must be retryable");
            assert_eq!(err.retry_after(), Some(MAX_RETRY_AFTER));
        }

        for permanent in [400, 401, 403, 404, 422] {
            let err = SummaryError::ProviderRejected {
                provider: "openai",
                status: permanent,
                detail: "client error".into(),
                retry_after: None,
            };
            assert!(err.is_permanent(), "status {permanent} must be permanent");
            assert_eq!(err.fault(), Fault::Remote);
        }
    }

    #[test]
    fn permanent_and_cancelled_errors_classify_cleanly() {
        assert!(SummaryError::EmptyResponse { provider: "openai" }.is_permanent());
        assert!(SummaryError::SchemaValidationFailed { detail: "bad".into() }.is_permanent());
        assert!(SummaryError::FoldBudgetExceeded { calls: 65, max_calls: 64 }.is_permanent());
        assert!(
            SummaryError::FoldNonConvergent { depth: 4, detail: "no shrink".into() }.is_permanent()
        );
        assert!(SummaryError::MissingApiKey { var: "OPENAI_API_KEY".into() }.is_permanent());
        assert!(SummaryError::PolicyRefused("blocked".into()).is_permanent());
        assert!(SummaryError::UnknownProfile { name: "x".into() }.is_permanent());
        assert_eq!(SummaryError::Cancelled.failure_class(), None);
        assert!(SummaryError::Cancelled.is_cancelled());
    }
}
