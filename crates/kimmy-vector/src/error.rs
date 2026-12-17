//! Vector pipeline errors.

use thiserror::Error;

pub type Result<T, E = VectorError> = std::result::Result<T, E>;

/// What part of reaching a provider failed.
///
/// A connect failure, a timeout and a reset on an open connection are three
/// different operational problems (DNS or firewall, a slow or overloaded
/// provider, a load balancer closing idle connections), and the log line
/// that reports the failure is the only place an operator can tell them
/// apart. Also the label on `kimmy_embed_provider_errors_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportKind {
    /// The connection could not be established: DNS, TCP or TLS.
    Connect,
    /// The client's own deadline passed before a response arrived.
    Timeout,
    /// The connection was established and then failed mid-request.
    Reset,
    /// Anything reqwest does not classify.
    Other,
}

impl TransportKind {
    pub const ALL: [TransportKind; 4] = [
        TransportKind::Connect,
        TransportKind::Timeout,
        TransportKind::Reset,
        TransportKind::Other,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            TransportKind::Connect => "connect",
            TransportKind::Timeout => "timeout",
            TransportKind::Reset => "reset",
            TransportKind::Other => "other",
        }
    }
}

impl std::fmt::Display for TransportKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Error)]
pub enum VectorError {
    #[error(
        "this collection is configured for client-supplied vectors, so the server does not \
         embed; send a vector with the document, or configure an embedding provider"
    )]
    NoProvider,

    #[error(
        "the local embedding provider requires a build with the `local-embeddings` feature; \
         this build has no ONNX runtime"
    )]
    LocalUnavailable,

    #[error("environment variable {var} is not set, so the provider has no API key")]
    MissingApiKey { var: String },

    /// This node's provider policy refuses the configuration: a key variable
    /// it may not be handed, or an endpoint it may not be sent to. Permanent
    /// for the configuration — a retry asks the same policy the same question.
    #[error("this node's embedding provider policy refuses the configuration: {0}")]
    PolicyRefused(String),

    /// The collection names a profile this node does not define.
    #[error(
        "no provider profile named {name:?} is configured on this node (vector.providers.{name})"
    )]
    UnknownProfile { name: String },

    #[error("could not reach the {provider} embedding provider ({kind}): {detail}")]
    Transport { provider: &'static str, kind: TransportKind, detail: String },

    /// The endpoint's host was not looked up: the node's lookups were all
    /// waiting on the resolver ([`kimmy_egress::MAX_LOOKUPS_IN_FLIGHT`]). A
    /// condition of the moment, retried like a connect failure, and counted as
    /// one; split from [`Self::Transport`] so a search can answer it as the
    /// node's own state rather than the provider's.
    #[error("could not reach the {provider} embedding provider (connect): {detail}")]
    ResolverBusy { provider: &'static str, detail: String },

    #[error("the {provider} embedding provider returned {status}: {detail}")]
    ProviderRejected { provider: &'static str, status: u16, detail: String },

    #[error("the {provider} embedding provider returned an unusable response: {detail}")]
    MalformedResponse { provider: &'static str, detail: String },

    #[error("expected a vector of {expected} dimensions, got {found}")]
    DimensionMismatch { expected: usize, found: usize },

    #[error("HNSW snapshot unusable: {0}")]
    Snapshot(String),

    /// A search the request's deadline ended before it had read what it must
    /// (the keyed join, [`crate::search::vector_search_among_until`], or an
    /// exact scan, [`crate::search::vector_search_until`]): it answers as a
    /// request that ran out of time.
    #[error("the vector search did not finish within the request's deadline")]
    DeadlineExceeded,

    #[error("embedding model {model:?} is not available: {detail}")]
    ModelUnavailable { model: String, detail: String },

    /// The position a background consumer stored is not a single-stamp token of the form this
    /// build writes: `hlc ‖ node ‖ epoch`, [`kimmy_core::Stamp::KEY_LEN`] bytes. A position
    /// from before epochs is 26 bytes. Not guessed at: reading it as a position would resume
    /// from the wrong place.
    #[error(
        "the stored position of consumer {consumer:?} is not a single-stamp token of {} bytes \
         (hlc, node, epoch); it was written by an earlier format and cannot be resumed from",
        kimmy_core::Stamp::KEY_LEN
    )]
    StoredPositionUnusable { consumer: String },

    /// The cluster change stream ended while no stop was underway. `cause` is the
    /// storage error that ended it, as text, or says that none was recorded.
    /// Returning an error lets the supervisor's retry loop back off, count the
    /// retry, and reopen from the last stored position rather than treating the
    /// return as a clean exit.
    #[error("the embedding change stream ended unexpectedly: {cause}")]
    StreamEnded { cause: String },

    #[error(transparent)]
    Storage(#[from] kimmy_storage::StorageError),

    #[error(transparent)]
    Core(#[from] kimmy_core::Error),
}
