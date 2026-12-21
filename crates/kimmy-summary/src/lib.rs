//! LLM-maintained summary shadows (`{coll}.__summaries`) for KimmyDB (ADR-290).
//!
//! This crate owns:
//! - [`policy`]: egress and API-key environment policy (`SummaryPolicy`) wrapping `kimmy-egress`.
//! - [`provider`]: outbound LLM chat-completion trait (`SummaryProvider`), OpenAI-compatible
//!   `/v1/chat/completions` HTTP client (`OpenAiChatProvider`), and deterministic test provider
//!   (`FakeSummaryProvider`).
//! - [`coverage`]: `MergePolicy::Field`-aware coverage algebra using `live_digest::term_of` and
//!   `record_view.origins`, group-key extraction, deterministic sorting, and hybrid compaction
//!   planning (`plan_group_compaction`).
//! - [`prompt`]: prompt assembly, pure-JSON `output_schema` validation with 1 corrective retry,
//!   and bounded hierarchical tree folding (`MAX_FOLD_DEPTH`, `MAX_FOLD_CALLS`).
//! - [`metrics`]: atomic Prometheus counters and gauges (`SummaryMetrics`) exported by `kimmy-api`.
//! - [`worker`]: background oplog consumer (`SummaryWorker`) with debouncing, per-collection rate
//!   limiting and backoff, owned `JoinSet` concurrency, majority-visibility spend guard, and
//!   remote shadow LWW healing.

pub mod coverage;
pub mod error;
pub mod metrics;
pub mod policy;
pub mod prompt;
pub mod provider;
pub mod worker;

pub use coverage::{
    CompactionMode, CompactionPlan, GroupCoverage, GroupKeyResult, SourceRecord, StandingSummary,
    SummaryStatus, build_current_summary_doc, build_failure_summary_doc, compute_coverage,
    covers_record, extract_dot_path, extract_group_key, format_digest_hex, observe_record_view,
    parse_digest_hex, plan_group_compaction, sort_source_records,
};
pub use error::{FailureClass, Fault, MAX_RETRY_AFTER, Result, SummaryError, TransportKind};
pub use metrics::{SummaryMetrics, SummaryMetricsSnapshot};
pub use policy::{
    NODE_PREFIX, PROVIDER_EGRESS, PROVIDER_PREFIX, PolicyError, SummaryPolicy,
    default_allowed_key_env, redact_url,
};
pub use prompt::{
    CompactionOutput, DEFAULT_INSTRUCTIONS, FoldGate, MAX_FOLD_CALLS, MAX_FOLD_DEPTH,
    MIN_CHUNK_CHARS, UnboundedGate, bson_to_plain_json, document_to_plain_json, execute_compaction,
    format_source_doc, pack_items, parse_and_validate_response, plain_json_to_bson,
    plain_json_to_document, split_oversized_item,
};
pub use provider::{
    ChatMessage, CompletionRequest, CompletionResponse, FakeHandler, FakeSummaryProvider,
    OpenAiChatProvider, REQUEST_TIMEOUT, SummaryProvider, TokenUsage, build_provider,
    openai_chat_url,
};
pub use worker::{
    BACKOFF_CAP, CONSUMER, DEFAULT_MAX_CONCURRENT_CALLS, DOC_TO_GROUP_CAP, MAX_DIRTY_GROUPS,
    MajorityCheck, OWNERSHIP_SETTLE, OWNERSHIP_TICK, OwnerCheck, ProviderFactory,
    RECONCILE_INTERVAL, RETRY_DELAY, STALE_AFTER_RETRYABLE_FAILURES, SummaryWorker,
    SummaryWorkerConfig,
};
