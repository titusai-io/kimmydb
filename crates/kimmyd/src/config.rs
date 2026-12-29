//! Server configuration.
//!
//! Three sources, lowest precedence first: built-in defaults, a TOML file, then
//! CLI flags (each of which also reads a `KIMMY_*` environment variable via
//! clap). Flags win because they are the most specific thing the operator
//! typed; the file wins over defaults for the same reason.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use kimmy_cluster::SeedSource;
use serde::{Deserialize, Serialize};

/// `Eq` deliberately absent, and only from this type.
///
/// [`TelemetryConfig::sample_ratio`] is an `f64`, which is `PartialEq` and not
/// `Eq` — a ratio is a fraction, and rounding it to something comparable would
/// be inventing precision the operator did not ask for. Every other section
/// keeps `Eq`; nothing in the workspace needs a `Config` as a map key or in a
/// set, so the loss costs nothing.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Config {
    pub server: ServerConfig,
    pub storage: StorageConfig,
    pub auth: AuthConfig,
    pub cluster: ClusterConfig,
    pub webhooks: WebhookConfig,
    pub audit: AuditConfig,
    pub log: LogConfig,
    pub telemetry: TelemetryConfig,
    pub vector: VectorConfig,
    pub summary: SummaryConfig,
    pub aggregate: AggregateConfig,
}

/// What an aggregation may hold in memory (ADR-269).
///
/// The unit is an estimate of the memory the documents take parsed. A pipeline holds its documents whole, so
/// without a bound one request can hold more than the member has: a thousand documents
/// each given an 8 MiB string by `$addFields` hold 8 GB, every value of it legal. Both
/// bounds refuse the request, rather than letting the member run out of memory. The
/// memory a request really takes is a little more than that estimate (the copies of an
/// answer being built), so **neither has a fixed default**: unset, they are worked out from
/// the memory the process runs under (`crate::aggmem`): the pool is a tenth of the
/// memory limit of the cgroup it runs in (the tightest cgroup v2 `memory.max` or `memory.high` from its own
/// cgroup up to the root, else v1 `memory.limit_in_bytes`) or,
/// with none, of the machine's RAM, and one request may hold half the pool. A 2 GiB
/// container gets a pool of about 200 MiB and 100 MiB a request. An explicit value
/// (file, environment or flag) always wins.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AggregateConfig {
    /// The most bytes one aggregation may hold at once: the documents it reads, each
    /// stage's input and output while the stage runs, the groups and joined arrays it
    /// builds, and its answer. Over it, `413 answer_too_large` naming what held the
    /// memory. Unset: half the pool. At least 1 MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_limit_bytes: Option<usize>,
    /// The most bytes all aggregations on this node may hold together. A request takes
    /// from it as its own total grows and returns it when it ends; one that cannot be
    /// covered is answered `503` with `retry: wait`. Unset: a tenth of the memory the
    /// process may use. At least `memory_limit_bytes`, or a single request could never
    /// reach its own limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub memory_pool_bytes: Option<usize>,
    /// The most bytes that the values in hand of expressions, and the sort keys of documents, may
    /// take on this node, of all requests together: in a stage, in the filter of a `find`, a write,
    /// a change stream or a webhook, in a pipeline update and in `arrayFilters`. The document that
    /// is read is not counted. One request may take all of it: over it, `413 answer_too_large`; what
    /// others hold is waited for, and then answered `503` with `retry: wait`. Unset: a quarter
    /// of the memory the process may use. At least 1 MiB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expression_memory_bytes: Option<usize>,
}

impl AggregateConfig {
    /// The limit and the pool, with what is unset worked out from `memory`.
    pub fn resolve(&self, memory: crate::aggmem::Memory) -> crate::aggmem::Resolved {
        crate::aggmem::resolve(self.memory_limit_bytes, self.memory_pool_bytes, memory)
    }

    /// What expressions may have in hand, worked out from `memory` when it is unset.
    pub fn resolve_expressions(
        &self,
        memory: &crate::aggmem::Memory,
    ) -> crate::aggmem::ExpressionBytes {
        crate::aggmem::resolve_expressions(self.expression_memory_bytes, memory)
    }

    /// What the shared state is handed, for the memory this machine has.
    pub fn memory(
        &self,
    ) -> (kimmy_api::AggregateMemory, crate::aggmem::Resolved, crate::aggmem::ExpressionBytes) {
        let memory = crate::aggmem::detect_system();
        let expressions = self.resolve_expressions(&memory);
        let resolved = self.resolve(memory);
        let handed = kimmy_api::AggregateMemory::new(resolved.limit, resolved.pool)
            .with_expressions(expressions.bytes);
        (handed, resolved, expressions)
    }

    fn validate(&self) -> Result<()> {
        if let Some(limit) = self.memory_limit_bytes
            && limit < crate::aggmem::MIN_LIMIT_BYTES
        {
            anyhow::bail!(
                "aggregate.memory_limit_bytes must be at least 1 MiB (1048576): a smaller \
                 limit refuses pipelines over a few documents. Unset, it is half the pool"
            );
        }
        if let Some(bytes) = self.expression_memory_bytes
            && bytes < crate::aggmem::MIN_LIMIT_BYTES
        {
            anyhow::bail!(
                "aggregate.expression_memory_bytes must be at least 1 MiB (1048576): a smaller \
                 one refuses expressions over ordinary documents. Unset, it is a quarter of the \
                 memory the process may use"
            );
        }
        if let Some(pool) = self.memory_pool_bytes {
            if pool < crate::aggmem::MIN_LIMIT_BYTES {
                anyhow::bail!(
                    "aggregate.memory_pool_bytes must be at least 1 MiB (1048576). Unset, it \
                     is a tenth of the memory the process may use"
                );
            }
            if let Some(limit) = self.memory_limit_bytes
                && pool < limit
            {
                anyhow::bail!(
                    "aggregate.memory_pool_bytes ({pool}) must be at least \
                     aggregate.memory_limit_bytes ({limit}): a pool smaller than one request's \
                     limit would refuse a request that is within its own"
                );
            }
        }
        Ok(())
    }
}

/// Automatic-embedding settings.
///
/// The worker itself is configured per collection (the vector configuration
/// names a provider and lives in the collection metadata); this section
/// governs the *worker* — the oplog consumer that turns collection changes
/// into provider calls on this node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct VectorConfig {
    /// Run the embedding worker on this node.
    ///
    /// On by default: every node consumes the oplog and keeps its own shadow
    /// collections current. Turning it off makes this node a consumer of
    /// embeddings rather than a producer of provider calls — vectors arrive
    /// by replication from whichever nodes do run workers.
    ///
    /// The intended use is cost control, not correctness. With one worker
    /// node the cluster's provider calls are exactly 1× the document count;
    /// with three they are up to 3× during replication lag, because each
    /// node's deferred re-check can fire before the owner's vectors have
    /// replicated. A deployment against a metered or CPU-bound provider can
    /// therefore run the worker on one designated member and set this to
    /// false everywhere else — the same shape the TTL sweeper's single-owner
    /// assignment gives for expiry, but chosen by the operator rather than
    /// derived.
    ///
    /// Off does **not** stop this node serving vector or hybrid search; it
    /// only stops producing new embeddings here. Search reads whatever has
    /// replicated.
    ///
    /// Prefer `--disable-vector-worker` / `KIMMY_DISABLE_VECTOR_WORKER` for
    /// the same effect from a flag, and see ADR-075 for why ownership is not
    /// derived automatically in every case.
    pub worker_enabled: bool,
    /// How the worker gathers documents into provider calls.
    pub batch: BatchConfig,
    /// The in-memory HNSW graphs that serve approximate search.
    pub index_cache: IndexCacheConfig,
    /// What an embedding provider may be handed, and where it may be sent.
    pub provider: ProviderPolicyConfig,
    /// Providers defined here rather than in a collection, by name
    /// (ADR-115). A collection uses one with
    /// `{"kind": "profile", "name": "<name>"}`; the endpoint, model and key
    /// variable stay in this file. Each is held to the same policy a
    /// collection's own provider is.
    pub providers: BTreeMap<String, kimmy_core::ProviderConfig>,
    /// Maximum active semantic subscriptions per collection (across active WebSocket semantic
    /// watches and registered semantic webhooks). Default `64`.
    pub max_semantic_subscriptions: usize,
}

impl Default for VectorConfig {
    fn default() -> Self {
        Self {
            worker_enabled: true,
            batch: BatchConfig::default(),
            index_cache: IndexCacheConfig::default(),
            provider: ProviderPolicyConfig::default(),
            providers: BTreeMap::new(),
            max_semantic_subscriptions: kimmy_api::semantic::DEFAULT_MAX_SEMANTIC_SUBSCRIPTIONS,
        }
    }
}

impl VectorConfig {
    /// The provider policy this configuration describes, or why it cannot be
    /// one: an allowlist entry that would reach a node secret, a malformed
    /// pattern, or a profile the policy itself refuses.
    pub fn provider_policy(&self) -> Result<kimmy_vector::ProviderPolicy> {
        kimmy_vector::ProviderPolicy::new(
            self.provider.allowed_key_env.clone(),
            self.provider.allowed_hosts.clone(),
            self.provider.endpoints_locked,
            self.providers.clone(),
        )
        .map_err(anyhow::Error::msg)
    }
}

/// The policy for embedding providers (ADR-115).
///
/// A collection's vector configuration names an endpoint and an environment
/// variable, and the provider sends that variable's value to that endpoint.
/// These settings are what keeps that from being a way for a `ddl` holder to
/// read the node's own secrets or probe its network.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ProviderPolicyConfig {
    /// Environment variables a provider may be handed, as exact names or
    /// prefixes with one trailing `*`. A collection's `api_key_env` outside
    /// this list is refused by name.
    ///
    /// Not configurable past one line: every `KIMMY_*` variable other than
    /// `KIMMY_PROVIDER_*` is the node's own — the signing secret, the cluster
    /// secret, the bootstrap password — and listing one here is refused at
    /// startup rather than honoured.
    pub allowed_key_env: Vec<String>,
    /// Hosts a provider may be sent to beyond the public internet, with the
    /// same meaning as `webhooks.allowed_hosts`: empty is public addresses
    /// only, and loopback, link-local and private ranges are refused unless
    /// the host is named here. An Ollama or llama.cpp on this host or on the
    /// LAN needs its host listed.
    pub allowed_hosts: Vec<String>,
    /// Refuse every provider kind but `profile`, `byo` and `local` when a
    /// collection is configured, so the endpoints this node sends text to are
    /// the ones defined under `[vector.providers.<name>]` and no others.
    pub endpoints_locked: bool,
}

impl Default for ProviderPolicyConfig {
    fn default() -> Self {
        Self {
            allowed_key_env: kimmy_vector::policy::default_allowed_key_env(),
            allowed_hosts: Vec::new(),
            endpoints_locked: false,
        }
    }
}

/// LLM-maintained summary shadow settings (`[summary]`, ADR-290).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SummaryConfig {
    /// Run the background summary compaction worker on this node (default `true`).
    /// Turning this off makes this node consume summaries by replication without
    /// issuing outbound LLM calls; reading `{coll}.__summaries` still works.
    pub worker_enabled: bool,
    /// Majority-visibility spend guard (effective default `true` unless
    /// `cluster.enabled && !cluster.membership`): pause outbound LLM calls while
    /// `visible_live * 2 <= cluster_size`. Source writes remain available on every
    /// member regardless. When omitted (`None`) on a static cluster with
    /// `cluster.membership = false`, resolves to `false` with a startup warning so
    /// existing deployments upgrade cleanly; explicitly setting `true` with
    /// `worker_enabled = true` and `cluster.membership = false` is refused.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub require_majority: Option<bool>,
    /// Process-wide concurrent outbound LLM calls across all collections (`1..=64`, default `4`).
    pub max_concurrent_calls: usize,
    /// Egress and key-env policy for summary LLM providers.
    pub provider: SummaryProviderPolicyConfig,
    /// Named server-side summary provider profiles (`[summary.providers.<name>]`).
    pub providers: BTreeMap<String, kimmy_core::SummaryProviderConfig>,
}

impl Default for SummaryConfig {
    fn default() -> Self {
        Self {
            worker_enabled: true,
            require_majority: None,
            max_concurrent_calls: kimmy_summary::DEFAULT_MAX_CONCURRENT_CALLS,
            provider: SummaryProviderPolicyConfig::default(),
            providers: BTreeMap::new(),
        }
    }
}

impl SummaryConfig {
    /// Build this node's [`kimmy_summary::SummaryPolicy`], validating allowlist patterns
    /// and profile shapes immediately.
    pub fn summary_policy(&self) -> Result<kimmy_summary::SummaryPolicy> {
        kimmy_summary::SummaryPolicy::new(
            self.provider.allowed_key_env.clone(),
            self.provider.allowed_hosts.clone(),
            self.provider.endpoints_locked,
            self.providers.clone(),
        )
        .map_err(anyhow::Error::msg)
    }

    /// Effective majority-visibility spend guard setting for this node's topology.
    ///
    /// Defaults to `true` everywhere except `cluster.enabled && !cluster.membership`, where an
    /// omitted setting (`None`) resolves to `false` (with a startup warning) so existing static
    /// clusters without SWIM membership continue booting cleanly.
    pub fn effective_require_majority(
        &self,
        cluster_enabled: bool,
        cluster_membership: bool,
    ) -> bool {
        match self.require_majority {
            Some(v) => v,
            None => !(cluster_enabled && !cluster_membership),
        }
    }

    fn validate(&self, cluster_enabled: bool, cluster_membership: bool) -> Result<()> {
        if !(1..=64).contains(&self.max_concurrent_calls) {
            anyhow::bail!(
                "summary.max_concurrent_calls ({}) must be between 1 and 64",
                self.max_concurrent_calls
            );
        }
        if self.worker_enabled
            && self.require_majority == Some(true)
            && cluster_enabled
            && !cluster_membership
        {
            anyhow::bail!(
                "summary.require_majority = true requires cluster.membership = true when \
                 cluster.enabled = true (without SWIM membership this node cannot observe live \
                 peers); either enable cluster.membership or set summary.require_majority = false"
            );
        }
        self.summary_policy()?.validate_profiles().map_err(anyhow::Error::msg)?;
        Ok(())
    }
}

/// Key-environment, egress-host, and endpoint-lock policy for summary providers (ADR-290).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct SummaryProviderPolicyConfig {
    /// Environment variables a summary provider may be handed (`KIMMY_*` outside
    /// `KIMMY_PROVIDER_*` is always refused).
    pub allowed_key_env: Vec<String>,
    /// Additional hosts beyond public addresses that summary providers may contact.
    pub allowed_hosts: Vec<String>,
    /// When `true`, collections may only reference server-defined `[summary.providers.<name>]`
    /// profiles (`{"kind": "profile", "name": "..."}`).
    pub endpoints_locked: bool,
}

impl Default for SummaryProviderPolicyConfig {
    fn default() -> Self {
        Self {
            allowed_key_env: kimmy_summary::default_allowed_key_env(),
            allowed_hosts: Vec::new(),
            endpoints_locked: false,
        }
    }
}

/// Bounds on one embedding provider call (ADR-095).
///
/// A process setting rather than part of a collection's vector configuration
/// because it describes the round trip this node makes, not the collection:
/// the same provider limits apply whichever collection's documents fill the
/// call, and a batch only ever holds documents of one collection anyway. The
/// defaults are `kimmy_vector::BatchSettings::default()`; see there for why
/// each is what it is.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct BatchConfig {
    /// The most chunks one provider call carries.
    pub max_chunks: usize,
    /// The most estimated tokens one provider call carries, by the estimate
    /// `chunk.max_tokens` uses (one token per two bytes of UTF-8). A single
    /// document over this goes alone rather than being split.
    pub max_tokens: usize,
    /// How long the streaming path holds a partial batch for more documents
    /// before sending it, in milliseconds. Only waited when the stream is
    /// idle; a backlog fills batches without waiting. `0` sends whatever has
    /// queued the moment the stream is idle.
    pub max_wait_ms: u64,
}

impl Default for BatchConfig {
    fn default() -> Self {
        let defaults = kimmy_vector::BatchSettings::default();
        Self {
            max_chunks: defaults.max_chunks,
            max_tokens: defaults.max_tokens,
            max_wait_ms: defaults.max_wait.as_millis() as u64,
        }
    }
}

impl BatchConfig {
    pub fn settings(&self) -> kimmy_vector::BatchSettings {
        kimmy_vector::BatchSettings {
            max_chunks: self.max_chunks,
            max_tokens: self.max_tokens,
            max_wait: std::time::Duration::from_millis(self.max_wait_ms),
        }
    }

    fn validate(&self) -> Result<()> {
        if self.max_chunks == 0 {
            anyhow::bail!("vector.batch.max_chunks must be greater than zero");
        }
        if self.max_tokens == 0 {
            anyhow::bail!("vector.batch.max_tokens must be greater than zero");
        }
        // Milliseconds, and a quiet collection waits the whole of it before
        // its one document is embedded: a value in the tens of thousands is
        // almost certainly seconds typed into a milliseconds field.
        if self.max_wait_ms > 10_000 {
            anyhow::bail!(
                "vector.batch.max_wait_ms must be at most 10000 (ten seconds); it is a \
                 milliseconds value, and a quiet collection waits the whole of it"
            );
        }
        Ok(())
    }
}

/// Bounds on the approximate-search graphs a node keeps in memory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct IndexCacheConfig {
    /// Bound, in bytes, on the HNSW graphs held in memory across every vector
    /// collection this node serves.
    ///
    /// A graph costs roughly `dim × 4 + 5,000` bytes per chunk — about 6.5 KB
    /// at 384 dimensions, 11 KB at 1,536 — and until this setting existed
    /// every collection ever searched kept its graph for the life of the
    /// process. When a graph would take the total past this bound, the least
    /// recently searched graphs are dropped first; their collections pay a
    /// snapshot reload, or a rebuild, on their next search. A single graph
    /// larger than the whole bound is still loaded, with a warning, because
    /// a search is never refused over memory.
    ///
    /// Unset, it is an eighth of the memory the process may use and at least
    /// 512 MiB (ADR-316, [`crate::cachemem`]). It is a ceiling rather than an
    /// allocation, and an eviction here costs seconds of rebuild where a
    /// page-cache miss costs microseconds. Size it
    /// so the chunks of every collection that is searched routinely fit:
    /// `Σ chunks × per-chunk bytes`. Zero lifts the bound, which is the
    /// behaviour before it existed (ADR-103).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// How many HNSW graphs are built at once, on the node's builder threads.
    ///
    /// Every build and save runs off the request path (ADR-245): a search of
    /// a collection whose graph is being built is answered by the graph it
    /// had, or by an exact scan. A build is CPU and memory bound — a 100,000
    /// × 384 graph peaks at about 1.3 GiB with its records — and the first
    /// start of 0.52.0 asks for every collection's at once, so they queue.
    /// 1 by default; raise it on a host with cores and memory to spare.
    /// At least 1.
    pub build_concurrency: usize,
}

impl Default for IndexCacheConfig {
    fn default() -> Self {
        Self { max_bytes: None, build_concurrency: kimmy_vector::DEFAULT_BUILD_CONCURRENCY }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServerConfig {
    /// Address the HTTP/WebSocket/MCP listener binds to.
    pub bind: SocketAddr,
    /// Serve the MCP endpoint at `/mcp`.
    ///
    /// On by default. It is not a privilege escalation — every tool call runs
    /// through the same authorization as the REST routes — so the toggle exists
    /// for operators who want the surface area gone, not because leaving it on
    /// grants anything a token did not already have.
    pub mcp: bool,
    /// `Host` values the MCP endpoint will accept. Empty means accept any.
    ///
    /// This is DNS-rebinding protection, and it is off by default because the
    /// attack it stops does not apply here: `/mcp` requires a bearer token,
    /// checked before the MCP transport runs, and a rebinding attack cannot
    /// forge one. Set it if you want defence in depth — but set it to every
    /// name clients actually use, or they will be refused.
    pub mcp_allowed_hosts: Vec<String>,
    pub rate_limit: RateLimitConfig,
    pub tls: TlsConfig,
    /// The URL clients should use to reach *this* node, published to the
    /// cluster so `/v1/topology` can hand it to them.
    ///
    /// Cannot be inferred, which is why it is configuration rather than
    /// something the node works out: a node bound to `0.0.0.0` has no single
    /// address, and the address clients actually reach may belong to a proxy,
    /// a load balancer or a Kubernetes service rather than to this process. A
    /// wrong guess here is published to every client in the cluster, so a node
    /// with a wildcard bind and no value set advertises nothing and says so.
    ///
    /// With a concrete bind it defaults to that address, with the scheme
    /// following whether this node terminates TLS.
    pub advertise: Option<String>,
    /// How long a request may take before this node abandons it, in seconds
    /// (ADR-099). Answered with `503 timeout`.
    ///
    /// What it bounds is the time a request spends *waiting* — for the rest
    /// of its body to arrive, or for an embedding provider to answer — which
    /// is where an authenticated client can hold a connection open at no cost
    /// to itself. It does not cut short storage work already running: a scan,
    /// a bulk commit or an index backfill runs to completion and is answered
    /// with its result however long it took, so a long query is not turned
    /// into a refusal after the work was done. Change-stream upgrades and the
    /// backup carry no deadline. An `/mcp` tool call has this deadline too (the same
    /// four scopes: abandoned if still pending, the wait for the storage writer, the
    /// vector search's and the confirmation's reading of the time left, the number in
    /// messages), and is answered, past it, as a tool result with `error: timeout`. It
    /// covers the request body's arrival and the call together: a call, and its wait for
    /// the storage writer, get what the body left, and a body still arriving at the
    /// deadline is answered `503 timeout`.
    pub request_timeout_secs: u64,
    /// Largest request body the API will read, in bytes (ADR-099). Over it,
    /// `413 payload_too_large`.
    ///
    /// The default is the ceiling every release has enforced, so nothing moves
    /// unless this is set. `/mcp` reads its bodies under rmcp's own limit.
    pub max_body_bytes: usize,
}

impl ServerConfig {
    /// The deadline and ceiling the router applies.
    pub fn request_limits(&self) -> kimmy_api::RequestLimits {
        kimmy_api::RequestLimits {
            request_timeout: std::time::Duration::from_secs(self.request_timeout_secs),
            max_body_bytes: self.max_body_bytes,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.request_timeout_secs == 0 {
            anyhow::bail!(
                "server.request_timeout_secs must be greater than zero; a deadline of zero \
                 would abandon every request that has to wait for its own body. The default \
                 is {}",
                kimmy_api::limits::DEFAULT_REQUEST_TIMEOUT.as_secs()
            );
        }
        if self.max_body_bytes == 0 {
            anyhow::bail!(
                "server.max_body_bytes must be greater than zero; a ceiling of zero refuses \
                 every request that carries a body, login included. The default is {}",
                kimmy_api::limits::DEFAULT_MAX_BODY_BYTES
            );
        }
        Ok(())
    }
}

/// Native TLS termination for the HTTP, WebSocket and MCP listener.
///
/// There is no `enabled` flag. TLS is on when both a certificate and a key are
/// configured and off when neither is — a separate toggle would add a state
/// where `enabled = true` with no certificate, which can only ever be a startup
/// failure. Naming exactly one of the two is refused for the same reason: it is
/// unambiguously a mistake, and the useful moment to say so is at startup.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TlsConfig {
    /// PEM certificate chain. Leaf first, then any intermediates — a client
    /// that cannot build a path to a root it trusts will refuse the connection
    /// even though the leaf itself is valid.
    pub cert_file: Option<PathBuf>,
    /// PEM private key: PKCS#8, PKCS#1 or SEC1.
    pub key_file: Option<PathBuf>,
}

impl TlsConfig {
    /// Both halves, or neither.
    pub fn pair(&self) -> Option<(&Path, &Path)> {
        match (&self.cert_file, &self.key_file) {
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            _ => None,
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.pair().is_some()
    }

    fn validate(&self) -> Result<()> {
        match (&self.cert_file, &self.key_file) {
            (Some(_), None) => anyhow::bail!(
                "server.tls.cert_file is set but server.tls.key_file is not; TLS needs both, \
                 and starting without it would serve plaintext on a port an operator believes \
                 is encrypted"
            ),
            (None, Some(_)) => anyhow::bail!(
                "server.tls.key_file is set but server.tls.cert_file is not; TLS needs both, \
                 and starting without it would serve plaintext on a port an operator believes \
                 is encrypted"
            ),
            // Existence is checked here rather than at first connection: a
            // missing file should stop the node, not become a handshake failure
            // for whoever connects first.
            (Some(cert), Some(key)) => {
                for (label, path) in [("cert_file", cert), ("key_file", key)] {
                    if !path.is_file() {
                        anyhow::bail!(
                            "server.tls.{label} points at {}, which is not a readable file",
                            path.display()
                        );
                    }
                }
                Ok(())
            }
            (None, None) => Ok(()),
        }
    }
}

/// Request rate limiting.
///
/// `/v1/auth/login` is limited by default, because that is the one route where
/// a limit is a *security* control rather than a capacity control: it is
/// unauthenticated by necessity, passwords are guessable at network speed, and
/// every attempt runs a full Argon2id verification whether or not the user
/// exists. The authenticated routes have a limit too (`per_principal`,
/// ADR-099), and it is off by default for the reason the login one is on: a
/// capacity number wants a measurement behind it, and the operator is the one
/// holding the measurement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RateLimitConfig {
    /// Failed logins allowed per client address per window. Zero disables it.
    pub login_per_ip: u32,
    pub login_per_ip_window_secs: u64,
    /// Failed logins allowed per attempted username per window, across every
    /// address. Zero disables it, **which is the default**.
    ///
    /// This is the only defence against a brute force spread across many source
    /// addresses. It is off by default because it introduces a lockout: anyone
    /// who can reach the endpoint can spend a named user's budget and keep the
    /// legitimate holder out for the rest of the window. Turning it on trades a
    /// remote-guessing risk for a denial-of-service one, and which of those
    /// matters more depends on a deployment rather than on a default.
    pub login_per_user: u32,
    pub login_per_user_window_secs: u64,
    /// Header naming the real client, for a server behind a proxy. Empty means
    /// use the socket peer address.
    ///
    /// Opt-in because a forwarded header is client-supplied: trusting one by
    /// default would let any caller defeat per-address limiting by varying a
    /// header, which is worse than no limiter, because it would look like one
    /// was working. Set it only when a proxy you control rewrites the header.
    pub trusted_proxy_header: Option<String>,
    /// Upper bound on distinct keys held in memory.
    ///
    /// The key space is attacker-controlled — an address is whatever packets
    /// arrive from — so this is what keeps the defence from becoming a denial
    /// of service itself. Buckets that have refilled are dropped first.
    pub max_tracked_keys: usize,
    /// Requests allowed per authenticated principal per window, on every
    /// route that takes a token — REST, `/mcp` and the change-stream upgrade
    /// alike (ADR-099). Zero disables it, **which is the default**.
    ///
    /// Keyed on who the caller is rather than where the request came from: a
    /// local user by name, a federated identity by issuer and subject. A
    /// principal spread across many addresses draws on one budget, and two
    /// principals behind one address do not share one. Checked after the
    /// token is verified, so a bad token is a 401 and never spends anything.
    /// Over the limit the answer is `429` with `Retry-After`, and the refusals
    /// are counted in `kimmy_rate_limited_principal_total`.
    ///
    /// A starting point, if you want one before measuring: `3000` over a
    /// `60`-second window is fifty requests a second sustained per principal
    /// — well above what one well-behaved client produces, and comfortably
    /// below what a single node serves.
    pub per_principal: u32,
    pub per_principal_window_secs: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StorageConfig {
    /// Directory holding the redb file, node identity, and model cache.
    pub data_dir: PathBuf,
    /// How long deleted documents are retained as tombstones.
    ///
    /// At least `oplog_retention_secs` plus `max_clock_skew_secs`: the node refuses to start with less. This
    /// must also exceed the longest network partition you are willing to
    /// tolerate. If a partitioned peer rejoins after its tombstones have been
    /// collected here, documents it deleted will resurrect.
    pub tombstone_retention_secs: u64,
    /// How much oplog history to keep for change-stream resumption and peer
    /// catch-up. A subscriber that lags past this gets an `invalidate`.
    pub oplog_retention_secs: u64,
    /// How far ahead of this member's own clock, in seconds, an entry or snapshot document of a
    /// collection with merge policy `field` may be stamped before this member refuses to apply it.
    ///
    /// A far-future write would move the horizon that prunes delete records on every member that
    /// joins it, and a pruned delete cannot be brought back, so such an entry is refused by name
    /// until this member's clock has caught up to within this bound, and applies then. A local
    /// setting, not replicated. It also bounds the clock skew the tombstone retention is
    /// expected to absorb. Collections with merge policy `document` are not affected.
    pub max_clock_skew_secs: u64,
    /// How many loss records (the conflicts the merge settled, for a `field` collection) a document keeps: the newest
    /// ones, by the stamp of the write that lost. At least 4 and at most 64. **Per collection and fixed at its
    /// creation**: a collection created here takes this value, carries it in its creation entry, and every member uses
    /// the creator's; changing it changes only the collections created afterwards.
    pub loss_records_per_document: u32,
    /// How many bytes of its compact encoding a loss record keeps of a lost value; a longer value is kept cut, and
    /// flagged. At least 64 and at most 4096. Per collection, fixed at its creation, like `loss_records_per_document`.
    pub loss_value_cut_bytes: u32,
    /// Bound on the storage engine's page cache, in bytes.
    ///
    /// This is most of a node's resident memory. redb keeps up to this many
    /// bytes of database pages and evicts only when it needs the room — never
    /// on a timer — so a node settles at whatever its busiest period filled
    /// and stays there. Unset, it is an eighth of the memory the process may
    /// use and at least 256 MiB (ADR-316, [`crate::cachemem`]). An explicit
    /// value always wins.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_bytes: Option<u64>,
    /// How often to collect records that are past their retention.
    ///
    /// Separate from the retention windows themselves: retention says what is
    /// garbage, this says how often to look. Zero disables collection, which
    /// restores the pre-M5 behaviour of unbounded growth — available because an
    /// operator debugging a replication problem may want the history kept.
    pub gc_interval_secs: u64,
    /// How often to look for documents a TTL index says have expired.
    ///
    /// Separate from `gc_interval_secs`: that collects *garbage* — oplog
    /// entries and tombstones past their retention — while this deletes *live
    /// documents* a policy says are due. Conflating them would tie how promptly
    /// a session expires to how often disk is reclaimed.
    ///
    /// Zero disables expiry, which leaves any TTL index defined but inert.
    pub ttl_interval_secs: u64,
    /// Documents a `multi: true` update or delete commits per transaction
    /// (ADR-086).
    ///
    /// The writer is released between chunks, so this bounds how long one
    /// request can hold it; a crash or a refusal loses at most the chunk in
    /// flight. Must be between 1 and 10,000 — the same ceiling
    /// `find_and_modify` holds the writer for.
    pub multi_chunk_docs: usize,
    /// Which writes share a commit (ADR-088, ADR-291): `coalesced` (the
    /// default; writes that wait for the writer together are one commit) or
    /// `durable` (every write is a commit of its own). In both a commit is one
    /// durable write to the commit log (ADR-305), made before the response
    /// returns; there is deliberately no class that is not durable.
    pub durability: String,
    /// How long, at most, the first of the writes that share a commit under
    /// `durability = "coalesced"` waits for the others, in milliseconds
    /// (ADR-291). A write that is alone commits at once. Ignored under
    /// `durable`. 1 to 1000.
    pub commit_coalesce_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AuthConfig {
    /// Disable authentication entirely. Refuses to combine with a non-loopback
    /// bind address — see [`Config::validate`].
    pub insecure_no_auth: bool,
    /// Bootstrap superuser, created on first start only.
    pub root_user: String,
    /// Bootstrap password. Prefer the `KIMMY_ROOT_PASSWORD` env var over
    /// writing this into a file.
    #[serde(serialize_with = "redact")]
    pub root_password: Option<String>,
    /// Shared secret for signing JWTs. Every node in a cluster must agree, or
    /// tokens issued by one node will be rejected by another.
    #[serde(serialize_with = "redact")]
    pub jwt_secret: Option<String>,
    /// The signing secret before `jwt_secret`, accepted for verification only
    /// while a rotation is in progress (ADR-101).
    ///
    /// Tokens are never signed with it. Set it to the old value when changing
    /// `jwt_secret`, roll every node, wait one `token_ttl_secs`, and remove it.
    /// Held to the same length floor as the current secret, and refused when
    /// it equals the current one.
    #[serde(serialize_with = "redact")]
    pub jwt_previous_secret: Option<String>,
    pub token_ttl_secs: u64,
    /// Where the password login answers (ADR-100).
    pub local: LocalConfig,
    /// Federation with an external OpenID Connect provider.
    pub oidc: OidcConfig,
}

/// The local, password-and-user-store half of authentication.
///
/// A section of its own rather than a key on `[auth]` so that what is being
/// configured is named: `auth.local.login` reads as "where the *local* login
/// answers", beside `auth.oidc.*` for the other way in. Local tokens are
/// verified everywhere regardless of anything here — this section is about
/// minting them, and the field documentation says so.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LocalConfig {
    /// Where `POST /v1/auth/login` (and `/v1/auth/refresh`, which mints too)
    /// answers: `always`, `loopback_only` or `disabled`.
    ///
    /// `loopback_only` judges the **TCP peer** of the connection and ignores
    /// any forwarded header, so a reverse proxy on the same host makes every
    /// caller look local. `disabled` is refused unless `auth.oidc` is
    /// configured — see [`Config::validate`]. A token already issued keeps
    /// verifying under every mode; this governs minting, not verifying.
    pub login: String,
}

impl Default for LocalConfig {
    fn default() -> Self {
        // What shipped: the route answers everyone. Anything stricter is a
        // choice an operator makes knowing where root will log in from.
        Self { login: kimmy_api::LocalLogin::Always.name().to_string() }
    }
}

/// What a secret serializes as, in place of itself.
///
/// Below the 32 bytes [`Config::validate`] requires of a signing key, on
/// purpose: `check-config` output pasted back into a config file has to fail at
/// startup rather than run with a placeholder for a key. That refusal comes
/// first whenever authentication is on, which is also what stops the bootstrap
/// password below from being taken literally on a fresh database.
const REDACTED: &str = "<redacted>";

/// Serialize a secret as [`REDACTED`], keeping only whether it is set.
///
/// The only thing that serializes a [`Config`] is `check-config`, whose whole
/// job is to be read by a person — in a terminal, in CI output, pasted into a
/// bug report. The value of `jwt_secret` in particular signs every local token
/// this cluster issues, so anyone who reads it can mint a principal, `root`
/// included; and the config file deliberately keeps both of these commented out
/// in favour of `KIMMY_JWT_SECRET` and `KIMMY_ROOT_PASSWORD`, so the documented
/// workflow is precisely the one that used to print them.
///
/// `None` still serializes as absent. "Is it set?" is the question
/// `check-config` exists to answer and is not itself a secret.
fn redact<S: serde::Serializer>(value: &Option<String>, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(_) => serializer.serialize_some(REDACTED),
        None => serializer.serialize_none(),
    }
}

/// Trust in one external identity provider.
///
/// There is no `enabled` flag, for the same reason [`TlsConfig`] has none:
/// a toggle would add a state where `enabled = true` with nothing configured,
/// which can only ever be a startup failure. Federation is on when the section
/// says anything at all, and a half-filled section is refused — naming an
/// issuer without an audience is unambiguously a mistake, and the useful
/// moment to say so is at startup rather than the first time a token arrives.
///
/// Local users keep working alongside it. This adds a second verifier; it does
/// not replace the first (ADR-064).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct OidcConfig {
    /// The provider's issuer URL, matched against a token's `iss` exactly.
    ///
    /// Also where discovery starts: `{issuer}/.well-known/openid-configuration`
    /// names the JWKS this node fetches signing keys from.
    ///
    /// One issuer, not a list. A second one is a second trust root, and
    /// "which of these may say a subject is an analyst" is a question this
    /// round does not answer (ADR-064).
    pub issuer: Option<String>,
    /// The `aud` a token must carry to be accepted here.
    ///
    /// Required, because a provider signs tokens for every application that
    /// trusts it. Without an audience restriction, a token minted for the
    /// company wiki would authenticate against this database.
    pub audience: Option<String>,
    /// Claim carrying the caller's roles. `groups` for Entra ID.
    pub roles_claim: String,
    /// Claim values, and the grants each is worth here.
    ///
    /// Written inline rather than stored in a table this database owns
    /// (ADR-066): the mapping is configuration an operator reviews and diffs,
    /// so changing it is a restart, and a node cannot disagree with its file
    /// about who may do what.
    pub role_mappings: Vec<kimmy_auth::RoleMapping>,
    /// How often to re-fetch the provider's signing keys.
    ///
    /// A rotation between two ticks is covered separately — a token naming an
    /// unknown key id triggers one rate-limited refetch — so this interval is
    /// about staying current, not about how fast a rotation is survived.
    pub refresh_interval_secs: u64,
    /// Require `typ: at+jwt` on a federated token (RFC 9068 §4).
    ///
    /// **Off by default, deliberately.** The header exists so an access token
    /// cannot be mistaken for an ID token, but providers disagree about
    /// stamping it — Entra ID sends `typ: JWT` on v2 access tokens — so a
    /// strict default would refuse every token from a provider this
    /// federation is meant to support.
    ///
    /// Turn it on when your provider is known to emit it. If the audience is
    /// an https URL then ADR-071 has already closed the confusion this
    /// guards against, because an ID token's audience is a client id and can
    /// never be this node's resource identifier; the setting is then defence
    /// in depth. With an opaque audience it is the real check.
    pub require_at_jwt: bool,
    /// Let a federated principal hold the `admin` action (ADR-074).
    ///
    /// **Off by default, which is exactly the behaviour that shipped.**
    /// ADR-067 reserved `admin` to local users so a misconfigured or
    /// compromised identity provider could not mint a superuser over this
    /// database. That is still the right default, and it was tested rather than
    /// merely reasoned about: a provider asserting `roles: ["user", "admin"]`
    /// got exactly what the `user` mapping said and nothing more.
    ///
    /// The flag exists because the same rule made the enterprise deployment
    /// impossible. Large organisations run joiner-mover-leaver, and auditors
    /// specifically flag privileged local accounts living outside the IdP —
    /// which this rule *requires*. MinIO, Vault, Grafana and Elasticsearch all
    /// allow the mapping; the canonical break-glass pattern is to allow it and
    /// separately keep an emergency local account, not to forbid it.
    ///
    /// Turning it on is loud: the node says so at startup, every time.
    pub allow_federated_admin: bool,
    /// A claim carried as a federated principal's **display** name (ADR-100):
    /// `preferred_username`, `email`, `upn`.
    ///
    /// A provider's `sub` is stable and opaque — a GUID, an `00u…` string —
    /// which makes it a good identity and a bad thing to read in an audit
    /// line. This names the claim a person would recognise, and it appears in
    /// `whoami` and the audit record and nowhere else: `sub` stays the
    /// identity for authorization, role resolution, rate limiting and every
    /// comparison the server makes, because an email is mutable and not
    /// unique across providers. A token whose claim is missing or not a string
    /// is not refused; the display falls back to `sub`.
    ///
    /// `None`, the default, keeps the subject as the display name.
    pub subject_claim: Option<String>,
}

impl Default for OidcConfig {
    fn default() -> Self {
        Self {
            issuer: None,
            audience: None,
            subject_claim: None,
            // What most providers use. Entra ID is the notable exception.
            roles_claim: "roles".to_string(),
            role_mappings: Vec::new(),
            // Five minutes: far inside the hours a provider leaves a retiring
            // key published, and rare enough to be invisible as load.
            refresh_interval_secs: 300,
            // Off, so that a provider which does not stamp the header keeps
            // working. See the field's own documentation for why that is the
            // safe default rather than the lax one.
            require_at_jwt: false,
            // Off, so that enabling federation changes nothing about who may
            // administer this database. See the field's documentation.
            allow_federated_admin: false,
        }
    }
}

impl OidcConfig {
    /// Whether the operator asked for federation at all.
    ///
    /// Any setting in the section counts, including a half-filled one, so that
    /// an incomplete section is refused rather than silently ignored — the
    /// failure mode being avoided is a node that starts with federation
    /// quietly off and refuses every token the IdP issues.
    pub fn is_configured(&self) -> bool {
        self.issuer.is_some() || self.audience.is_some() || !self.role_mappings.is_empty()
    }

    /// The settings the verifier is built from, once validated.
    pub fn settings(&self) -> Option<kimmy_auth::OidcSettings> {
        Some(kimmy_auth::OidcSettings {
            issuer: self.issuer.clone()?,
            audience: self.audience.clone()?,
            roles_claim: self.roles_claim.clone(),
            role_mappings: self.role_mappings.clone(),
            require_at_jwt: self.require_at_jwt,
            allow_federated_admin: self.allow_federated_admin,
            subject_claim: self.subject_claim.clone(),
        })
    }

    fn validate(&self) -> Result<()> {
        if !self.is_configured() {
            return Ok(());
        }

        let Some(issuer) = self.issuer.as_deref() else {
            anyhow::bail!(
                "auth.oidc is configured but no issuer is set; there is nothing to match a \
                 token's `iss` against and nowhere to fetch signing keys from, so every \
                 federated token would be refused. Set auth.oidc.issuer (KIMMY_OIDC_ISSUER)."
            );
        };
        if self.audience.is_none() {
            anyhow::bail!(
                "auth.oidc.issuer is set but auth.oidc.audience is not; a provider signs tokens \
                 for every application that trusts it, so without an audience a token minted \
                 for an unrelated application would authenticate against this database. Set \
                 auth.oidc.audience (KIMMY_OIDC_AUDIENCE)."
            );
        }
        // Not tidiness: the discovery document and the JWKS are fetched from
        // this URL, and over plaintext anyone on the path can substitute their
        // own signing keys — which is a way to mint any principal they like.
        if !issuer.starts_with("https://") {
            anyhow::bail!(
                "auth.oidc.issuer is {issuer:?}, which is not https. The discovery document and \
                 the signing keys are fetched from it, so over plaintext anyone on the network \
                 path could substitute their own keys and mint any identity they liked."
            );
        }
        if self.roles_claim.trim().is_empty() {
            anyhow::bail!(
                "auth.oidc.roles_claim is empty; no claim would be read, so every federated \
                 caller would arrive with no grants at all. Set it to `roles`, or to `groups` \
                 for Entra ID."
            );
        }
        // Refused rather than treated as unset: an operator who wrote the key
        // meant to name a claim, and a blank one would silently mean "the
        // subject", which is what they were trying to get away from.
        if self.subject_claim.as_deref().is_some_and(|c| c.trim().is_empty()) {
            anyhow::bail!(
                "auth.oidc.subject_claim is empty; a claim with no name can never resolve. Name \
                 the claim that carries a readable identity — `preferred_username`, `email`, \
                 `upn` — or omit the setting (KIMMY_OIDC_SUBJECT_CLAIM) to show the subject."
            );
        }
        if self.refresh_interval_secs == 0 {
            anyhow::bail!(
                "auth.oidc.refresh_interval_secs must be greater than zero; a node that never \
                 re-fetches the provider's signing keys would refuse every token once the \
                 provider rotated them"
            );
        }

        // The `admin` refusal, and anything else the verifier itself would
        // reject. Checked here as well as in `OidcVerifier::new` so that
        // `check-config` refuses exactly what the server refuses — an
        // entrypoint check that blesses a configuration the node then rejects
        // is worse than no check.
        //
        // An *unknown* action never reaches this: `Grant::actions` is a typed
        // enum, so `actions = ["delet"]` fails while the file is being parsed,
        // with an error naming the bad value and listing the valid ones.
        if let Some(settings) = self.settings() {
            settings.validate()?;
        }
        Ok(())
    }

    /// One-line form for the startup summary. Never the mappings themselves —
    /// they are long, and the count is what tells an operator the file was read.
    ///
    /// `allow_federated_admin` is named only when it is on. A default that is
    /// printed every time is a default nobody reads; a line that appears only
    /// when a security boundary has been moved is one somebody notices.
    fn describe(&self) -> String {
        match &self.issuer {
            None => "off".to_string(),
            Some(issuer) => {
                let admin =
                    if self.allow_federated_admin { ", FEDERATED ADMIN ALLOWED" } else { "" };
                // Named when set, for the same reason the admin flag is: the
                // default is silent, and a display claim that was configured
                // is a fact an operator reading an audit line wants confirmed.
                let display = match &self.subject_claim {
                    Some(claim) => format!(", display from {claim}"),
                    None => String::new(),
                };
                format!("{issuer} ({} role mappings{display}{admin})", self.role_mappings.len())
            }
        }
    }
}

impl LocalConfig {
    /// The mode, once the name has been checked.
    pub fn login_mode(&self) -> Result<kimmy_api::LocalLogin> {
        kimmy_api::LocalLogin::parse(&self.login).map_err(|e| anyhow::anyhow!("auth.local.{e}"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ClusterConfig {
    pub enabled: bool,
    /// Address the cluster replication transport binds to (TCP).
    pub bind: SocketAddr,
    /// Where to look for peers. Re-resolved periodically, so a Kubernetes
    /// headless service picks up new pods without a restart.
    pub seeds: Vec<SeedSource>,
    /// Shared secret authenticating node-to-node traffic.
    ///
    /// Redacted by `check-config` like every other secret: anyone who reads it
    /// can join the cluster as a peer and be served every document in it, which
    /// is the same bar as `jwt_secret` and was the only one printing in clear.
    #[serde(serialize_with = "redact")]
    pub cluster_secret: Option<String>,
    /// How often to contact each known peer for an anti-entropy round.
    ///
    /// A tick makes several pulls from a peer while it is behind, until every
    /// pull comes back short of the batch cap or the tick has spent this
    /// interval (ADR-157) — another pull is started only when the pull before
    /// it would have fitted in what is left, so a draining tick stops short
    /// of its own period. This bounds a tick's own length rather than how
    /// fast a backlog drains.
    pub sync_interval_secs: u64,
    /// How often to re-resolve the seed sources.
    ///
    /// Slower than syncing on purpose: DNS is the expensive half, and a pod set
    /// does not change every few seconds. But it must repeat — a node that
    /// resolved only at startup would never see a peer that joined later.
    pub discovery_interval_secs: u64,
    /// Gossip membership over UDP, so the cluster agrees who is alive.
    ///
    /// On by default. With it off, peers come from discovery alone and each
    /// node forms its own private opinion of liveness from failed connections —
    /// workable, but two nodes can then disagree about a third indefinitely.
    pub membership: bool,
    /// Peers contacted per round.
    ///
    /// A cap, not a quota: a cluster smaller than this contacts everyone.
    /// Keeping it constant is what makes the per-round cost independent of
    /// cluster size — anti-entropy is transitive, so a write still reaches
    /// everyone through intermediate peers.
    pub fanout: usize,
    /// How long a schema change waits for every live member to confirm it
    /// before its request answers (ADR-140).
    ///
    /// `createIndex` and `dropIndex` push the change to each member SWIM
    /// considers alive and answer once each has applied or refused it, so a
    /// client that creates an index on one member and writes through a
    /// front a moment later finds the index enforced wherever the write
    /// lands. What is pushed is the window the member lacks, ending in the
    /// change (ADR-143). A member that does not answer in time, or is too far
    /// behind for one push to reach, is named `pending` in the response and
    /// receives the change through anti-entropy as before.
    /// `0` turns the confirmation off. Needs `membership`.
    pub ddl_confirm_timeout_secs: u64,
    /// How long a member that knows it is behind (its catching-up marker is
    /// set) waits with no *counting* peer reached before it serves, marked
    /// `unknown` (ADR-202).
    ///
    /// A wiped or restored member refuses requests, and expires, embeds and
    /// delivers nothing, until it has caught up. When no peer that could tell it
    /// whether it is behind is reachable (two wiped members and a third that is
    /// gone), it cannot learn, and this bounds how long it refuses on a guess.
    /// Owner work stays off past the bound; the state reads `unknown`, and a
    /// `WARN` says so every ten minutes. Must be greater than zero.
    pub catch_up_wait_secs: u64,
    /// The number of members the cluster is meant to have, when known (the
    /// StatefulSet's `replicas`).
    ///
    /// Members that were wiped together clear their catching-up marker against
    /// each other once every member they have *seen* has been reached; without
    /// this they trust discovery to be complete, so a cluster whose third member
    /// neither has ever seen can clear without it. With it, the mutual clear also
    /// needs this many members (reached, plus this one). Unset by default, so an
    /// existing deployment's behaviour does not change. A value that is too high
    /// after scaling down holds an all-fresh cold start back until it is corrected
    /// or the marker is deleted. The members also wait for this many before they
    /// drop the spent lives of merge states (ADR-321).
    pub expected_members: Option<usize>,
    /// Whether this member repairs what the divergence check finds: the document
    /// repair of a confirmed cut-digest finding and the definition repair of a
    /// confirmed definition finding. The detectors run either way.
    ///
    /// `true` by default. `false` makes the member behave as 0.49.0 does (detect
    /// only): each skipped plan is counted `disabled`. It does not touch the count
    /// half's repair, which has no switch. Read at start; a change takes a restart.
    ///
    /// **A rollback effect.** `ClusterConfig` refuses unknown keys, so a 0.49.0 binary
    /// refuses to start on a config that names this key, at any value.
    pub divergence_repair: bool,
    /// The most live documents a collection may hold for the document repair to pull
    /// it (a `Converge` pull is O(collection)): above it the repair is counted
    /// `too_large` and left to the operator. Greater than zero.
    pub repair_max_documents: u64,
    /// The most live documents a collection may hold for the definition repair to
    /// build an index in it: the build holds the single writer for its whole length
    /// (ADR-220 does not judge an index build), so this bounds the hold, and it is
    /// lower than `repair_max_documents` for that reason. Greater than zero.
    pub repair_max_index_documents: u64,
    /// How long a repair that pulls a whole database waits before it is tried again
    /// with that peer, after the pull failed or was released for not moving; and how
    /// long a peer's answer that it holds a fact parked is remembered. With clustering
    /// on it must be at least `cluster.catch_up_wait_secs`.
    pub register_repair_cooldown_secs: u64,
    /// Whether this member sends best-effort `Notify` wake-up hints on local commit
    /// and wakes its pull loop early when a peer's hint is ahead of its witnessed
    /// watermark. `true` by default; `false` reverts to pure timer-driven pulls
    /// (`cluster.sync_interval_secs`). Periodic pull anti-entropy remains the sole
    /// correctness mechanism either way.
    pub push_notify_enabled: bool,
    /// Trailing-edge burst coalescing window (in milliseconds) for best-effort `Notify`
    /// hints and minimum spacing between wake-triggered pull ticks. An idle local commit
    /// notifies peers immediately (leading edge); follow-up commits within this window
    /// coalesce into a single trailing hint. Defaults to `25`. `0` disables trailing
    /// coalescing; at most `10000`.
    pub push_notify_debounce_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// Human-readable, for a terminal.
    Pretty,
    /// One JSON object per line, for log shippers.
    Json,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct WebhookConfig {
    /// Hosts a webhook may target beyond the public internet.
    ///
    /// Empty by default, which means public addresses only. Loopback,
    /// link-local (169.254.0.0/16 — cloud metadata) and RFC1918 ranges are
    /// refused unless the host is named here, because otherwise anyone who can
    /// register a webhook can make this node probe its own network.
    ///
    /// Naming a host exempts it from the address checks entirely, so add only
    /// the ones you mean.
    pub allowed_hosts: Vec<String>,

    /// How many deliveries this node may have in flight at once.
    ///
    /// A cap rather than "as many as there are subscriptions": a webhook on a
    /// hot collection would otherwise be free to consume every outbound
    /// connection the node has. Bounded concurrency is also what stops one
    /// endpoint that has stopped answering from delaying every subscription
    /// behind it, which is what a serial dispatcher does.
    pub max_concurrent_deliveries: usize,

    /// The largest request body a delivery may carry.
    ///
    /// Batches are trimmed to fit. A *single* event whose document already
    /// exceeds this is delivered with `fullDocument` omitted rather than
    /// dropped — the receiver still learns the change happened and can fetch
    /// the document itself. Skipping it would leave a gap the receiver could
    /// never detect.
    pub max_payload_bytes: usize,
}

impl Default for WebhookConfig {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            max_concurrent_deliveries: 8,
            max_payload_bytes: 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AuditConfig {
    /// What authorization decisions to record: `off`, `denials`, `writes`,
    /// or `all`.
    ///
    /// `denials` by default. `all` writes one line per authorized operation,
    /// which on a read-heavy node is one per request — a real cost, and the
    /// reason it is not the default. A denial is rare and is the event someone
    /// is actually watching for.
    ///
    /// Records go to the `kimmy::audit` tracing target, so they can be routed
    /// separately with a filter directive.
    pub mode: String,
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self { mode: "denials".to_string() }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LogConfig {
    /// A `tracing-subscriber` env-filter directive, e.g. `info,kimmy_storage=debug`.
    pub level: String,
    pub format: LogFormat,
}

/// Where traces and metrics are exported, if anywhere.
///
/// There is no `enabled` flag, for the same reason [`TlsConfig`] and
/// [`OidcConfig`] have none: a toggle would add a state where `enabled = true`
/// with no endpoint, which can only ever be a startup failure. Telemetry is on
/// when `endpoint` is set and off when it is not, and the settings beside it
/// are inert until it is — so a half-filled section is a section nobody has
/// finished rather than a mistake.
///
/// **HTTP only, never gRPC** (ADR-069). The exporter rides the `reqwest` and
/// `rustls`/`ring` stack the build already carries, which is what keeps
/// `scripts/check-native-deps.sh` unchanged and the musl and arm64
/// cross-compiles exactly as hard as they were.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct TelemetryConfig {
    /// Base URL of an OpenTelemetry collector. `None` — the default — means no
    /// exporter is built and no span leaves this process.
    ///
    /// The **base**, not a signal path: `/v1/traces` and `/v1/metrics` are
    /// appended, matching what `OTEL_EXPORTER_OTLP_ENDPOINT` means everywhere
    /// else, so an operator can paste the same value they gave their other
    /// services.
    pub endpoint: Option<String>,
    /// `http/protobuf` (the default) or `http/json`.
    ///
    /// Protobuf because it is what a collector's :4318 receiver expects and is
    /// the cheaper encoding; JSON exists because it is the one an operator can
    /// read off a packet capture when a receiver is rejecting exports and
    /// nothing says why.
    pub protocol: String,
    /// Fraction of traces to record, `0.0` to `1.0`.
    ///
    /// Applied as a parent-based sampler, so a request that arrives already
    /// carrying a sampled `traceparent` is recorded whatever this says. That is
    /// the property that makes a trace whole: a ratio applied independently per
    /// node produces traces with holes in them, which is worse than fewer
    /// complete ones.
    pub sample_ratio: f64,
    /// Whether spans may carry database and collection names.
    ///
    /// **Off by default**, and the reason [`kimmy_api::telemetry`] exists.
    /// Span names come from `http.route` and `db.operation.name`, neither of
    /// which names anything a deployment stores; `url.path`, `db.namespace`
    /// and `db.collection.name` do, so they are exported only when this says
    /// so. See ADR-068 and docs/security.md.
    pub include_names: bool,
    /// What `service.name` this node reports itself as.
    ///
    /// One name for the whole deployment, not one per node: a per-node
    /// service name makes a three-node cluster look like three unrelated
    /// systems. A node is told apart by `service.instance.id`, a random UUID
    /// for each process, which changes at every restart. It is not the node
    /// id; the start logs the two together (`telemetry instance`).
    pub service_name: String,
    /// The time an export has for its attempts. A retry starts only while
    /// some is left, but an attempt may itself take all of it, so one export
    /// against a slow collector can take up to about twice this. On an
    /// exporter thread either way, never a request.
    pub export_timeout_secs: u64,
}

impl Default for TelemetryConfig {
    fn default() -> Self {
        Self {
            // Off. Everything below is inert until this is set.
            endpoint: None,
            protocol: "http/protobuf".to_string(),
            // Everything. A database is not a service where a hundredth of the
            // requests is a useful sample of an incident, and an operator who
            // needs less can say so — whereas one who discovers after the fact
            // that the trace was dropped has nothing to look at.
            sample_ratio: 1.0,
            include_names: false,
            service_name: "kimmydb".to_string(),
            // Longer than the collector should ever take, short enough that a
            // black-holed endpoint does not park an exporter thread for a
            // minute. Exports are off the request path either way.
            export_timeout_secs: 10,
        }
    }
}

impl TelemetryConfig {
    /// Whether an exporter should be built at all.
    pub fn is_configured(&self) -> bool {
        self.endpoint.is_some()
    }

    fn validate(&self) -> Result<()> {
        let Some(endpoint) = self.endpoint.as_deref() else {
            return Ok(());
        };

        // An absolute URL, because it is a base the signal path is appended to
        // — `localhost:4318` parses as a scheme-relative something and would be
        // requested as a path on nothing.
        if !(endpoint.starts_with("http://") || endpoint.starts_with("https://")) {
            anyhow::bail!(
                "telemetry.endpoint is {endpoint:?}, which is not an absolute http:// or \
                 https:// URL. It is the base a signal path is appended to, so a bare host and \
                 port has nowhere to send anything. Set it to e.g. \
                 http://otel-collector:4318 (KIMMY_OTLP_ENDPOINT)."
            );
        }
        // Refused rather than left to fail at the first export. The exporter is
        // built without a TLS backend — ADR-069 keeps the second TLS stack that
        // would need out of this build — so an https endpoint would produce a
        // node that serves perfectly while every export fails into a log
        // nobody reads, which looks exactly like a collector nobody configured.
        if endpoint.starts_with("https://") {
            anyhow::bail!(
                "telemetry.endpoint is {endpoint:?}, and the OTLP exporter is built without a \
                 TLS backend, so every export would fail while the node kept serving — a \
                 collector that silently receives nothing. Point it at the collector's \
                 plaintext receiver (:4318 by default), or run a collector alongside this node \
                 and let that forward over TLS. See ADR-069."
            );
        }

        if !matches!(self.protocol.as_str(), "http/protobuf" | "http/json") {
            anyhow::bail!(
                "telemetry.protocol is {:?}; expected \"http/protobuf\" or \"http/json\" \
                 (KIMMY_OTLP_PROTOCOL). gRPC is deliberately not built in — ADR-069 — because \
                 it would add tonic and its build machinery for a wire format the collector \
                 already accepts over HTTP.",
                self.protocol
            );
        }

        if !self.sample_ratio.is_finite() || !(0.0..=1.0).contains(&self.sample_ratio) {
            anyhow::bail!(
                "telemetry.sample_ratio is {}; it is a fraction of traces to record and must be \
                 between 0.0 and 1.0 (KIMMY_OTLP_SAMPLE_RATIO)",
                self.sample_ratio
            );
        }
        // Not a way to turn telemetry off. It configures an exporter, a batch
        // processor and a connection to a collector that can never emit a
        // single span — and the operator would find that out from an empty
        // dashboard weeks later. The way to turn telemetry off is to leave
        // `endpoint` unset, and the useful moment to say so is now, while
        // somebody is watching the boot.
        if self.sample_ratio == 0.0 {
            anyhow::bail!(
                "telemetry.endpoint is set but telemetry.sample_ratio is 0.0, which builds an \
                 exporter that can never emit a span. To turn telemetry off, remove \
                 telemetry.endpoint; to record a fraction of traces, set a ratio above zero."
            );
        }

        if self.export_timeout_secs == 0 {
            anyhow::bail!(
                "telemetry.export_timeout_secs must be greater than zero; an export allowed no \
                 time at all would time out before it was sent, so nothing would ever reach the \
                 collector"
            );
        }

        if self.service_name.trim().is_empty() {
            anyhow::bail!(
                "telemetry.service_name is empty; every span this node exports would arrive \
                 under a blank service and be impossible to tell apart from anything else \
                 reporting to the same collector (KIMMY_OTLP_SERVICE_NAME)"
            );
        }

        Ok(())
    }

    /// One-line form for the startup summary.
    ///
    /// The endpoint and the two settings that change what is *sent*. Naming
    /// `include_names` here is the point: it is the difference between a
    /// collector holding operation names and one holding a deployment's
    /// schema, and an operator should be able to see which they turned on
    /// without reading the file back.
    fn describe(&self) -> String {
        match &self.endpoint {
            None => "off".to_string(),
            Some(endpoint) => format!(
                "{endpoint} ({}, ratio={}, names={})",
                self.protocol,
                self.sample_ratio,
                if self.include_names { "on" } else { "off" },
            ),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0:7878".parse().expect("valid literal"),
            mcp: true,
            mcp_allowed_hosts: Vec::new(),
            rate_limit: RateLimitConfig::default(),
            tls: TlsConfig::default(),
            advertise: None,
            // Both taken from the API crate rather than repeated here, so the
            // number the router falls back to and the number the config
            // documents cannot drift apart (ADR-099).
            request_timeout_secs: kimmy_api::limits::DEFAULT_REQUEST_TIMEOUT.as_secs(),
            max_body_bytes: kimmy_api::limits::DEFAULT_MAX_BODY_BYTES,
        }
    }
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            // Ten failures a minute is far below what guessing a password
            // needs, and far above what any legitimate client produces —
            // only failures count, so a correct client never spends any.
            login_per_ip: 10,
            login_per_ip_window_secs: 60,
            // Off. See the field documentation: enabling it is a trade, not
            // an improvement.
            login_per_user: 0,
            login_per_user_window_secs: 300,
            trusted_proxy_header: None,
            // ~100k keys of a two-field bucket plus a short string key is a
            // few megabytes — cheap enough not to need tuning, small enough
            // to bound.
            max_tracked_keys: 100_000,
            // Off. See the field documentation: the operator holds the
            // measurement a capacity number needs.
            per_principal: 0,
            per_principal_window_secs: 60,
        }
    }
}

/// The default oplog window.
pub const DEFAULT_OPLOG_RETENTION_SECS: u64 = 24 * 60 * 60;
/// The default bound on how far a clock may be wrong, in seconds.
pub const DEFAULT_MAX_CLOCK_SKEW_SECS: u64 = kimmy_storage::DEFAULT_MAX_CLOCK_SKEW_MS / 1000;
/// The default tombstone retention: the oplog window plus the clock bound, the least the config check accepts.
pub const DEFAULT_TOMBSTONE_RETENTION_SECS: u64 =
    DEFAULT_OPLOG_RETENTION_SECS + DEFAULT_MAX_CLOCK_SKEW_SECS;

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            data_dir: PathBuf::from("/var/lib/kimmy"),
            tombstone_retention_secs: DEFAULT_TOMBSTONE_RETENTION_SECS,
            oplog_retention_secs: DEFAULT_OPLOG_RETENTION_SECS,
            max_clock_skew_secs: DEFAULT_MAX_CLOCK_SKEW_SECS,
            loss_records_per_document: u32::from(kimmy_core::LossLimits::DEFAULT.cap),
            loss_value_cut_bytes: kimmy_core::LossLimits::DEFAULT.cut_bytes,
            cache_bytes: None,
            // Frequent enough that disk use tracks retention rather than
            // sawtoothing, rare enough that the scan is not a background load.
            gc_interval_secs: 10 * 60,
            // Sixty seconds, as MongoDB uses. A TTL is a retention policy
            // rather than a deadline, so a tighter interval would multiply
            // scans for accuracy no caller can observe.
            ttl_interval_secs: 60,
            multi_chunk_docs: kimmy_storage::modify::DEFAULT_MULTI_CHUNK_DOCS,
            durability: "coalesced".into(),
            // Maximum coalescing wait cap under sustained contention (ADR-291):
            // uncontended writers flush immediately without sleeping, while
            // concurrent waves flush as soon as the queue drains or at this cap.
            commit_coalesce_ms: 5,
        }
    }
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            insecure_no_auth: false,
            root_user: "root".to_string(),
            root_password: None,
            jwt_secret: None,
            jwt_previous_secret: None,
            token_ttl_secs: 60 * 60,
            local: LocalConfig::default(),
            oidc: OidcConfig::default(),
        }
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind: format!("0.0.0.0:{}", kimmy_cluster::DEFAULT_CLUSTER_PORT)
                .parse()
                .expect("valid literal"),
            seeds: Vec::new(),
            cluster_secret: None,
            sync_interval_secs: 5,
            discovery_interval_secs: 30,
            membership: true,
            fanout: kimmy_cluster::DEFAULT_FANOUT,
            catch_up_wait_secs: 120,
            expected_members: None,
            ddl_confirm_timeout_secs: 10,
            divergence_repair: true,
            repair_max_documents: 2_000_000,
            repair_max_index_documents: 250_000,
            register_repair_cooldown_secs: 600,
            push_notify_enabled: true,
            push_notify_debounce_ms: kimmy_cluster::DEFAULT_PUSH_NOTIFY_DEBOUNCE.as_millis() as u64,
        }
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self { level: "info".to_string(), format: LogFormat::Pretty }
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing config file {}", path.display()))
    }

    /// Reject combinations that would be unsafe or simply not work, at startup
    /// rather than at first request.
    pub fn validate(&self) -> Result<()> {
        if self.auth.insecure_no_auth && !is_loopback(&self.server.bind) {
            anyhow::bail!(
                "auth.insecure_no_auth is set but the server binds to {}, which is reachable \
                 from the network. Bind to 127.0.0.1 or configure authentication.",
                self.server.bind
            );
        }

        if !self.auth.insecure_no_auth && self.auth.root_password.is_none() {
            anyhow::bail!(
                "no root password configured. Set KIMMY_ROOT_PASSWORD (preferred), set \
                 auth.root_password in the config file, or pass --insecure-no-auth to run \
                 without authentication on loopback."
            );
        }

        // A node that verifies tokens must be given the key it signs them with.
        // Without one the server would otherwise fall back to a constant that
        // ships in the source, so anyone could forge a root token and every
        // deployment would share the same signing secret — a single-node hole,
        // not just a cluster one, which is why this is checked whenever auth is
        // on rather than only under `cluster.enabled`. In a cluster the same key
        // must be set identically on every node, or a token issued by one is
        // rejected by the next; catching it here avoids an intermittent 401 that
        // only shows up when a request lands on the "wrong" node.
        if !self.auth.insecure_no_auth {
            let min = kimmy_auth::MIN_SECRET_LEN;
            match &self.auth.jwt_secret {
                None => anyhow::bail!(
                    "authentication is enabled but no auth.jwt_secret is configured; the server \
                     would sign tokens with a constant compiled into the binary, so anyone \
                     could forge a token. Set KIMMY_JWT_SECRET ({min} bytes or more), and set \
                     it identically on every node of a cluster."
                ),
                // Checked here as well as in `TokenIssuer::new` so that
                // `check-config` gives the same answer the server would. An
                // entrypoint check that blesses a configuration the node then
                // refuses is worse than no check.
                Some(secret) if secret.len() < min => anyhow::bail!(
                    "auth.jwt_secret is {} bytes; {min} or more are required, because the whole \
                     cluster shares this one value and a short one makes offline brute force \
                     cheap.",
                    secret.len()
                ),
                Some(_) => {}
            }

            // The previous secret still verifies tokens for as long as it is
            // configured, so it is held to the same floor: a short one is as
            // forgeable as a short current one. And it must differ from the
            // current secret — the same value twice is not a rotation, it is a
            // configuration edited halfway, and a node that started under it
            // would report a rotation in progress when nothing had changed.
            // Checked here as well as in `TokenIssuer::with_previous` for the
            // same reason as above: `check-config` must give the answer the
            // server would.
            if let Some(previous) = &self.auth.jwt_previous_secret {
                if previous.len() < min {
                    anyhow::bail!(
                        "auth.jwt_previous_secret is {} bytes; {min} or more are required, \
                         because it still verifies tokens for as long as it is configured and \
                         a short one is as forgeable as a short auth.jwt_secret.",
                        previous.len()
                    );
                }
                if Some(previous) == self.auth.jwt_secret.as_ref() {
                    anyhow::bail!(
                        "auth.jwt_previous_secret is the same as auth.jwt_secret, so nothing is \
                         being rotated. Set KIMMY_JWT_SECRET to the new value and \
                         KIMMY_JWT_PREVIOUS_SECRET to the old one, or unset \
                         KIMMY_JWT_PREVIOUS_SECRET."
                    );
                }
            }
        }

        // A value copied from this repository's own examples is a secret every
        // reader of the repository holds, so off loopback it is no secret at
        // all: with the signing key anyone can mint a root token, with the
        // cluster secret anyone who can reach the gossip port can inject
        // writes, and the bootstrap password is the first thing tried against
        // a fresh node. Refused only when a listener is reachable from off the
        // host (ADR-093), which is what keeps the examples copy-and-run on a
        // laptop. The message names the setting and never the value: it lands
        // in logs, and a value that has just been declared a non-secret is
        // still the one the operator typed.
        if let Some(bind) = self.listens_off_loopback() {
            let auth_on = !self.auth.insecure_no_auth;
            let in_force = [
                (
                    "auth.root_password",
                    "KIMMY_ROOT_PASSWORD",
                    self.auth.root_password.as_deref().filter(|_| auth_on),
                ),
                (
                    "auth.jwt_secret",
                    "KIMMY_JWT_SECRET",
                    self.auth.jwt_secret.as_deref().filter(|_| auth_on),
                ),
                // Held to the same rule as the current secret and for the same
                // reason: while it is configured it verifies tokens, so a
                // placeholder here mints root just as surely as a placeholder
                // in `jwt_secret`. A rotation is no excuse to relax it.
                (
                    "auth.jwt_previous_secret",
                    "KIMMY_JWT_PREVIOUS_SECRET",
                    self.auth.jwt_previous_secret.as_deref().filter(|_| auth_on),
                ),
                (
                    "cluster.cluster_secret",
                    "KIMMY_CLUSTER_SECRET",
                    self.cluster.cluster_secret.as_deref().filter(|_| self.cluster.enabled),
                ),
            ];
            for (setting, env, value) in in_force {
                if value.is_some_and(is_placeholder_secret) {
                    anyhow::bail!(
                        "{setting} is one of the placeholder values from this project's own \
                         examples, and the node listens on {bind}, which is reachable from the \
                         network. Set {env} to a value of your own (`openssl rand -base64 32` \
                         makes a good one), or bind to 127.0.0.1 for local development."
                    );
                }
            }
        }

        // Federation is refused outright with authentication off rather than
        // quietly ignored: `--insecure-no-auth` makes every request a
        // superuser, so a node holding both would be handing out more than the
        // role mappings say while looking like it enforced them.
        if self.auth.insecure_no_auth && self.auth.oidc.is_configured() {
            anyhow::bail!(
                "auth.oidc is configured together with auth.insecure_no_auth; with \
                 authentication disabled every request already runs as a superuser, so the \
                 role mappings would be enforcing nothing. Remove one of the two."
            );
        }
        self.auth.oidc.validate()?;

        // Parsed here so a typo is a boot failure rather than the most
        // permissive mode by accident, and checked against federation so that
        // `disabled` can never leave a node nobody can log in to (ADR-100).
        // The mode says nothing about verifying — a token already issued
        // keeps working — so nothing here needs to consider existing sessions.
        let local_login = self.auth.local.login_mode()?;
        if local_login == kimmy_api::LocalLogin::Disabled && !self.auth.oidc.is_configured() {
            anyhow::bail!(
                "auth.local.login is \"disabled\" but auth.oidc is not configured, so nobody \
                 could ever authenticate: the password route would answer 404 and there is no \
                 identity provider to answer instead. Configure auth.oidc, or use \
                 \"loopback_only\" (KIMMY_LOCAL_LOGIN) to keep the login reachable from this \
                 host alone."
            );
        }

        if self.cluster.enabled {
            if self.cluster.seeds.is_empty() {
                anyhow::bail!(
                    "cluster.enabled is set but no seeds are configured; a node with no \
                     discovery source can never find peers. Set --seeds, e.g. \
                     --seeds k8s:kimmy-headless.default.svc.cluster.local"
                );
            }
            if self.cluster.cluster_secret.is_none() {
                anyhow::bail!(
                    "cluster.enabled is set but no cluster_secret is configured; peers would \
                     accept replication traffic from anyone. Set KIMMY_CLUSTER_SECRET."
                );
            }
        }

        if self.cluster.enabled && self.cluster.catch_up_wait_secs == 0 {
            anyhow::bail!(
                "cluster.catch_up_wait_secs must be greater than zero; zero would open the gate \
                 of a member that is catching up before it had reached anyone"
            );
        }
        if self.cluster.expected_members == Some(0) {
            anyhow::bail!(
                "cluster.expected_members must be at least 1 when it is set; leave it unset when \
                 the number of members is not known"
            );
        }
        if self.cluster.enabled && self.cluster.sync_interval_secs == 0 {
            anyhow::bail!(
                "cluster.sync_interval_secs must be greater than zero; a node that never runs \
                 an anti-entropy round would serve peers but never catch up itself"
            );
        }
        if self.cluster.enabled && self.cluster.fanout == 0 {
            anyhow::bail!(
                "cluster.fanout must be greater than zero; a node that contacts no peers per \
                 round would serve replication but never pull anything itself"
            );
        }
        if self.cluster.enabled && self.cluster.repair_max_documents == 0 {
            anyhow::bail!(
                "cluster.repair_max_documents must be greater than zero; a gate that admits no \
                 collection would turn the document repair off without saying so (set \
                 cluster.divergence_repair = false for that)"
            );
        }
        if self.cluster.enabled && self.cluster.repair_max_index_documents == 0 {
            anyhow::bail!(
                "cluster.repair_max_index_documents must be greater than zero; a gate that admits \
                 no collection would turn the definition repair off without saying so (set \
                 cluster.divergence_repair = false for that)"
            );
        }
        if self.cluster.enabled
            && self.cluster.register_repair_cooldown_secs < self.cluster.catch_up_wait_secs
        {
            let cooldown = self.cluster.register_repair_cooldown_secs;
            let wait = self.cluster.catch_up_wait_secs;
            anyhow::bail!(
                "cluster.register_repair_cooldown_secs ({cooldown}) is below \
                 cluster.catch_up_wait_secs ({wait}): a repair released for not moving would be \
                 due again within the wait that released it, and clients would be refused again \
                 and again. Raise it to at least {wait}."
            );
        }
        if self.cluster.enabled && self.cluster.discovery_interval_secs == 0 {
            anyhow::bail!(
                "cluster.discovery_interval_secs must be greater than zero; a node that never \
                 re-resolves its seeds would never see a peer that joined after it started"
            );
        }
        if self.cluster.enabled
            && self.cluster.push_notify_debounce_ms > kimmy_cluster::MAX_PUSH_NOTIFY_DEBOUNCE_MS
        {
            anyhow::bail!(
                "cluster.push_notify_debounce_ms ({}) must be at most {} (ten seconds); it is a \
                 short coalescing window for push-notify wake-up hints, and periodic pulls \
                 handle longer intervals (set cluster.push_notify_enabled = false to disable \
                 push-notify)",
                self.cluster.push_notify_debounce_ms,
                kimmy_cluster::MAX_PUSH_NOTIFY_DEBOUNCE_MS
            );
        }

        if self.webhooks.max_concurrent_deliveries == 0 {
            anyhow::bail!(
                "webhooks.max_concurrent_deliveries must be greater than zero; a node that may \
                 have no delivery in flight would never deliver a webhook at all"
            );
        }
        if self.webhooks.max_payload_bytes == 0 {
            anyhow::bail!(
                "webhooks.max_payload_bytes must be greater than zero; a body that may hold no \
                 bytes leaves every delivery with nothing to carry"
            );
        }

        self.server.validate()?;
        self.server.rate_limit.validate()?;
        self.server.tls.validate()?;
        self.telemetry.validate()?;
        self.vector.batch.validate()?;
        // The provider policy, built as the node will build it, and every
        // profile checked against it — resolving each endpoint's host as a
        // collection's own endpoint is at configure time, so `check-config`
        // gives the answer the worker would (ADR-115).
        self.vector.provider_policy()?.validate_profiles().map_err(anyhow::Error::msg)?;
        self.summary.validate(self.cluster.enabled, self.cluster.membership)?;
        // Parsed at startup so a typo is a boot failure rather than an audit
        // log that silently records nothing.
        kimmy_api::AuditMode::parse(&self.audit.mode).map_err(|e| anyhow::anyhow!("audit.{e}"))?;

        if self.storage.cache_bytes.is_some_and(|bytes| bytes < 8 * 1024 * 1024) {
            anyhow::bail!("storage.cache_bytes must be at least 8 MiB (8388608)");
        }
        // The same floor as the page cache, for a related reason: a budget
        // smaller than one modest graph would evict on every search and
        // rebuild on the next, which is worse than either bound. Zero is the
        // explicit way to say "no bound", and is allowed.
        let budget = self.vector.index_cache.max_bytes;
        if budget.is_some_and(|bytes| bytes != 0 && bytes < 8 * 1024 * 1024) {
            anyhow::bail!(
                "vector.index_cache.max_bytes must be 0 (unbounded) or at least 8 MiB \
                 (8388608); a smaller budget holds no graph worth building and would \
                 rebuild one on every search"
            );
        }
        self.aggregate.validate()?;
        if self.vector.index_cache.build_concurrency == 0 {
            anyhow::bail!(
                "vector.index_cache.build_concurrency must be at least 1: with no builder, no \
                 graph would ever be built and every search would scan"
            );
        }
        if self.vector.max_semantic_subscriptions == 0 {
            anyhow::bail!(
                "vector.max_semantic_subscriptions must be greater than zero; a cap of zero \
                 refuses every semantic subscription"
            );
        }
        if self.storage.oplog_retention_secs == 0 {
            anyhow::bail!("storage.oplog_retention_secs must be greater than zero");
        }

        if self.storage.max_clock_skew_secs == 0 {
            anyhow::bail!(
                "storage.max_clock_skew_secs must be greater than zero; a bound of nothing \
                 would refuse every entry from a member whose clock is a tick ahead of this one"
            );
        }

        // The limits of the loss records a new collection takes (Step 4): inside the bounds the codecs refuse past.
        if !(kimmy_core::merge_state::MIN_LOSS_CAP..=kimmy_core::merge_state::MAX_LOSS_CAP)
            .contains(&(self.storage.loss_records_per_document as usize))
        {
            anyhow::bail!(
                "storage.loss_records_per_document ({}) must be between {} and {}: fewer would keep less than the \
                 contract promises, and more than {} is what a state is allowed to carry",
                self.storage.loss_records_per_document,
                kimmy_core::merge_state::MIN_LOSS_CAP,
                kimmy_core::merge_state::MAX_LOSS_CAP,
                kimmy_core::merge_state::MAX_LOSS_CAP,
            );
        }
        if !(kimmy_core::merge_state::MIN_LOSS_CUT..=kimmy_core::merge_state::MAX_LOSS_CUT)
            .contains(&(self.storage.loss_value_cut_bytes as usize))
        {
            anyhow::bail!(
                "storage.loss_value_cut_bytes ({}) must be between {} and {}",
                self.storage.loss_value_cut_bytes,
                kimmy_core::merge_state::MIN_LOSS_CUT,
                kimmy_core::merge_state::MAX_LOSS_CUT,
            );
        }

        if self.storage.tombstone_retention_secs == 0 {
            anyhow::bail!(
                "storage.tombstone_retention_secs must be greater than zero; collecting a \
                 tombstone the instant it is written lets a peer that never saw the delete \
                 resurrect the document"
            );
        }

        // A tombstone collected before the oplog entry that carried the delete
        // is a delete a peer can still be *told about* but can no longer
        // *out-argue*: the peer replays the entry, finds no tombstone to lose
        // against, and its own older image of the document wins. Retention set
        // the other way round is the only configuration in which a partition
        // shorter than the oplog window resurrects data (ADR-085).
        if kimmy_storage::DurabilityClass::parse(&self.storage.durability).is_none() {
            anyhow::bail!(
                "storage.durability must be \"durable\" or \"coalesced\", got {:?}; there is \
                 deliberately no class under which an acknowledged write can be lost",
                self.storage.durability
            );
        }
        if !(1..=1000).contains(&self.storage.commit_coalesce_ms) {
            anyhow::bail!(
                "storage.commit_coalesce_ms ({}) must be between 1 and 1000",
                self.storage.commit_coalesce_ms
            );
        }

        if self.storage.multi_chunk_docs == 0
            || self.storage.multi_chunk_docs > kimmy_storage::MAX_CHUNK_DOCS
        {
            anyhow::bail!(
                "storage.multi_chunk_docs ({}) must be between 1 and {}: zero would never \
                 advance, and more would hold the single writer for longer than any other \
                 request may",
                self.storage.multi_chunk_docs,
                kimmy_storage::MAX_CHUNK_DOCS,
            );
        }

        // The covered-entry skip needs a document's version vector to outlive the oplog that can still replay
        // its entries, by the most a clock can be wrong: a tombstone collected inside that margin leaves a
        // replayed old entry nothing to lose against.
        let floor =
            self.storage.oplog_retention_secs.saturating_add(self.storage.max_clock_skew_secs);
        if self.storage.tombstone_retention_secs < floor {
            anyhow::bail!(
                "storage.tombstone_retention_secs ({}) is shorter than \
                 storage.oplog_retention_secs ({}) plus storage.max_clock_skew_secs ({}); a \
                 delete would be collected while the oplog still offers it to peers, or inside \
                 the margin a clock can be wrong by, and a peer that missed it could resurrect \
                 the document. Raise tombstone retention to at least {} seconds.",
                self.storage.tombstone_retention_secs,
                self.storage.oplog_retention_secs,
                self.storage.max_clock_skew_secs,
                floor,
            );
        }

        // A collection pass rarer than the window it enforces means records
        // outlive their retention by up to a whole interval. Not unsafe, but it
        // makes `oplog_retention_secs` a number that does not mean what it says,
        // which is worse than a number that is simply large.
        if self.storage.gc_interval_secs > self.storage.oplog_retention_secs {
            anyhow::bail!(
                "storage.gc_interval_secs ({}) exceeds storage.oplog_retention_secs ({}), so \
                 entries would be retained for up to {} seconds rather than the configured \
                 window. Lower the interval, or raise the retention.",
                self.storage.gc_interval_secs,
                self.storage.oplog_retention_secs,
                self.storage.gc_interval_secs + self.storage.oplog_retention_secs,
            );
        }

        Ok(())
    }

    /// The sizes of the page cache and of the graph cache for a process that may use `memory` (ADR-316).
    pub fn caches(&self, memory: &crate::aggmem::Memory) -> crate::cachemem::Caches {
        crate::cachemem::Caches::resolve(
            self.storage.cache_bytes,
            self.vector.index_cache.max_bytes,
            memory,
        )
    }

    /// Redacted form, safe to log at startup.
    pub fn summary(&self) -> String {
        self.summary_for(crate::aggmem::detect_system())
    }

    /// [`Self::summary`] for a process that may use `memory`, which is what the caches and the aggregate
    /// limits unset in the configuration are worked out from.
    pub fn summary_for(&self, memory: crate::aggmem::Memory) -> String {
        let caches = self.caches(&memory);
        let expressions = self.aggregate.resolve_expressions(&memory);
        let aggregate = self.aggregate.resolve(memory);
        let seeds = if self.cluster.seeds.is_empty() {
            "none".to_string()
        } else {
            self.cluster.seeds.iter().map(SeedSource::describe).collect::<Vec<_>>().join(", ")
        };
        let gc = if self.storage.gc_interval_secs == 0 {
            "off".to_string()
        } else {
            format!("{}s", self.storage.gc_interval_secs)
        };
        format!(
            "bind={} scheme={} data_dir={} auth={} local_login={} jwt_previous_secret={} \
             oidc={} mcp={} gc={} ratelimit=[{}] limits=[timeout={}s body={}B] \
             caches=[pages={}B graphs={}B] aggregate=[limit={}B pool={}B] expressions={}B audit={} \
             cluster={} seeds=[{}] log={}/{:?} otel={}",
            self.server.bind,
            if self.server.tls.is_enabled() { "https" } else { "http" },
            self.storage.data_dir.display(),
            if self.auth.insecure_no_auth { "DISABLED" } else { "enabled" },
            // The name as configured, not as parsed: the summary is printed
            // after validation, so the two agree, and printing the string
            // means a summary never claims a mode `validate` would refuse.
            self.auth.local.login,
            // Whether a rotation window is open, never the value: an operator
            // reading a startup log or a `check-config` transcript should be
            // able to tell that a previous secret is still configured, because
            // the whole point of the window is that it closes.
            if self.auth.jwt_previous_secret.is_some() { "set" } else { "none" },
            self.auth.oidc.describe(),
            if self.server.mcp { "enabled" } else { "off" },
            gc,
            self.server.rate_limit.describe(),
            self.server.request_timeout_secs,
            self.server.max_body_bytes,
            caches.pages.bytes,
            caches.graphs.bytes,
            aggregate.limit,
            aggregate.pool,
            expressions.bytes,
            self.audit.mode,
            if self.cluster.enabled { "enabled" } else { "single-node" },
            seeds,
            self.log.level,
            self.log.format,
            self.telemetry.describe(),
        )
    }
}

impl RateLimitConfig {
    fn validate(&self) -> Result<()> {
        // A window of zero would divide the burst by a clamped one-millisecond
        // window, producing a rate so high the limit is decorative. Rejecting
        // it is better than honouring a number that cannot mean what it says;
        // the way to turn a limiter off is to set its burst to zero.
        if self.login_per_ip > 0 && self.login_per_ip_window_secs == 0 {
            anyhow::bail!(
                "server.rate_limit.login_per_ip_window_secs must be greater than zero when \
                 login_per_ip is set; to disable the limit, set login_per_ip = 0"
            );
        }
        if self.login_per_user > 0 && self.login_per_user_window_secs == 0 {
            anyhow::bail!(
                "server.rate_limit.login_per_user_window_secs must be greater than zero when \
                 login_per_user is set; to disable the limit, set login_per_user = 0"
            );
        }
        if self.per_principal > 0 && self.per_principal_window_secs == 0 {
            anyhow::bail!(
                "server.rate_limit.per_principal_window_secs must be greater than zero when \
                 per_principal is set; to disable the limit, set per_principal = 0"
            );
        }
        if self.max_tracked_keys == 0 {
            anyhow::bail!(
                "server.rate_limit.max_tracked_keys must be greater than zero; a limiter that \
                 can remember nothing cannot limit anything"
            );
        }
        // An empty string is almost certainly meant as "no proxy", but it would
        // be read as a header whose name is empty and never match, so the
        // operator would believe forwarding was configured when it was not.
        if self.trusted_proxy_header.as_deref().is_some_and(str::is_empty) {
            anyhow::bail!(
                "server.rate_limit.trusted_proxy_header is empty; omit the setting to use the \
                 socket peer address, or name the header your proxy writes"
            );
        }
        Ok(())
    }

    /// Build the limiters the API layer holds.
    pub fn build(&self) -> kimmy_api::RateLimits {
        use std::time::Duration;
        kimmy_api::RateLimits {
            login_ip: kimmy_api::Limiter::new(
                kimmy_api::RateLimit::new(
                    self.login_per_ip,
                    Duration::from_secs(self.login_per_ip_window_secs),
                ),
                self.max_tracked_keys,
            ),
            login_user: kimmy_api::Limiter::new(
                kimmy_api::RateLimit::new(
                    self.login_per_user,
                    Duration::from_secs(self.login_per_user_window_secs),
                ),
                self.max_tracked_keys,
            ),
            // The same cap as the login limiters. A principal name is
            // attacker-controlled in the same sense an address is — it is
            // whatever a valid token says — and the eviction policy that keeps
            // the address map bounded keeps this one bounded too.
            per_principal: kimmy_api::Limiter::new(
                kimmy_api::RateLimit::new(
                    self.per_principal,
                    Duration::from_secs(self.per_principal_window_secs),
                ),
                self.max_tracked_keys,
            ),
            // Lowercased because `http::HeaderMap` lookups are case-sensitive
            // over its canonical lowercase form, so `X-Forwarded-For` written
            // in a config file would otherwise silently never match.
            trusted_proxy_header: self.trusted_proxy_header.as_deref().map(str::to_lowercase),
        }
    }

    /// One-line form for the startup summary.
    fn describe(&self) -> String {
        let ip = if self.login_per_ip == 0 {
            "off".to_string()
        } else {
            format!("{}/{}s", self.login_per_ip, self.login_per_ip_window_secs)
        };
        let user = if self.login_per_user == 0 {
            "off".to_string()
        } else {
            format!("{}/{}s", self.login_per_user, self.login_per_user_window_secs)
        };
        let principal = if self.per_principal == 0 {
            "off".to_string()
        } else {
            format!("{}/{}s", self.per_principal, self.per_principal_window_secs)
        };
        format!("login_ip={ip} login_user={user} principal={principal}")
    }
}

fn is_loopback(addr: &SocketAddr) -> bool {
    addr.ip().is_loopback()
}

impl Config {
    /// The first listener this configuration would open on an address other
    /// than loopback, if there is one.
    ///
    /// The HTTP listener always counts. The cluster transport counts only when
    /// clustering is on — its default bind is the wildcard, and a node that
    /// never opens it is not exposed by it.
    fn listens_off_loopback(&self) -> Option<SocketAddr> {
        if !is_loopback(&self.server.bind) {
            return Some(self.server.bind);
        }
        if self.cluster.enabled && !is_loopback(&self.cluster.bind) {
            return Some(self.cluster.bind);
        }
        None
    }
}

/// Values this repository's own files put where a secret goes.
///
/// Every one of these has appeared in a compose file, an example configuration,
/// a quick start or an example program in this repository, or is what a person
/// types when asked for a secret they intend to replace later. A node reachable
/// from the network refuses to start with any of them ([`Config::validate`],
/// ADR-093). The list is a denylist and nothing more: a value absent from it is
/// not thereby a good secret, and the length floor still applies.
pub const PLACEHOLDER_SECRETS: &[&str] = &[
    // docker-compose.yml, before it required the values to be supplied.
    "dev-jwt-secret-not-for-production",
    "dev-cluster-secret",
    "changeme",
    // kimmy.example.toml's commented-out lines.
    "generate-me-with-openssl-rand-base64-32",
    "change-me",
    // The quick starts in README.md and docs/, before they generated a key.
    "a-long-random-secret",
    // The examples and client examples that used to live here.
    "a-secret-long-enough-for-the-examples",
    "example-password",
    "conformance-password",
    "hunter2",
    // What gets typed when the value is meant to be replaced later.
    "password",
    "secret",
    "changeit",
    "placeholder",
    "admin",
    "root",
    "kimmy",
    "kimmydb",
    "test",
    "example",
    // `check-config`'s own redaction marker. Its output is meant to be read by
    // a person and is routinely pasted back into a config file, so the
    // placeholder it writes has to be refused at startup or the paste silently
    // runs the node with `<redacted>` as the secret.
    //
    // `auth.jwt_secret` was already refused, but only by ACCIDENT: the marker
    // is ten bytes and `MIN_SECRET_LEN` is thirty-two, so the length floor
    // caught it. `cluster.cluster_secret` has no length floor, so redacting it
    // without this would have created exactly the failure the redaction exists
    // to prevent. Naming it here makes the refusal explicit for every secret
    // rather than resting on a coincidence between two unrelated constants.
    REDACTED,
];

/// Whether `value` is one of [`PLACEHOLDER_SECRETS`].
///
/// Case-insensitive and blind to surrounding whitespace: `ChangeMe` and
/// `changeme ` are the same non-secret as `changeme`, and a check that a change
/// of case defeats would be teaching people to change the case.
pub fn is_placeholder_secret(value: &str) -> bool {
    let value = value.trim();
    PLACEHOLDER_SECRETS.iter().any(|placeholder| placeholder.eq_ignore_ascii_case(value))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid() -> Config {
        Config {
            auth: AuthConfig {
                root_password: Some("a-root-password-for-the-tests".into()),
                // Auth is on by default, and an auth-on node must be given a
                // signing key or it is refused — see `auth_requires_a_jwt_secret`.
                jwt_secret: Some("a-signing-key-of-adequate-length".into()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    #[test]
    fn defaults_round_trip_through_toml() {
        let text = toml::to_string(&Config::default()).unwrap();
        let parsed: Config = toml::from_str(&text).unwrap();
        assert_eq!(parsed, Config::default());
    }

    #[test]
    fn serializing_a_config_never_emits_a_secret() {
        // `check-config` prints this, and an operator reads it in a terminal, in
        // CI output, or pasted into a bug report. `jwt_secret` signs every local
        // token the cluster issues, so printing it hands over the ability to
        // mint any principal, `root` included.
        let mut cfg = valid();
        cfg.auth.jwt_previous_secret = Some("the-signing-key-being-retired-now".into());
        let secrets = [
            cfg.auth.root_password.clone().expect("the fixture sets a root password"),
            cfg.auth.jwt_secret.clone().expect("the fixture sets a signing key"),
            cfg.auth.jwt_previous_secret.clone().expect("the fixture sets a previous key"),
        ];

        let text = toml::to_string(&cfg).unwrap();

        for secret in secrets {
            assert!(!text.contains(&secret), "a secret reached check-config output:\n{text}");
        }
        // Set-ness survives, because that is the question check-config answers.
        assert!(text.contains("root_password"), "the field vanished entirely:\n{text}");
        assert!(text.contains("jwt_secret"), "the field vanished entirely:\n{text}");
        assert!(text.contains("jwt_previous_secret"), "the field vanished entirely:\n{text}");
    }

    /// The rotation window (ADR-101): a previous secret is optional, is held to
    /// the current secret's floor, and must differ from the current secret.
    #[test]
    fn a_previous_jwt_secret_is_validated_like_the_current_one() {
        let mut cfg = valid();
        cfg.auth.jwt_previous_secret = None;
        cfg.validate().expect("no previous secret is the ordinary case");

        cfg.auth.jwt_previous_secret = Some("the-signing-key-being-retired-now".into());
        cfg.validate().expect("a distinct previous secret of adequate length opens the window");

        // Too short: it still verifies tokens, so the floor is the same.
        cfg.auth.jwt_previous_secret = Some("short".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("jwt_previous_secret"), "unhelpful error: {err}");
        assert!(err.contains("5 bytes"), "the error should name the length: {err}");
        assert!(
            kimmy_auth::TokenIssuer::with_previous(
                "a-signing-key-of-adequate-length",
                Some("short"),
                3600
            )
            .is_err(),
            "validate must agree with the issuer about what is too short"
        );

        // The same value twice is not a rotation.
        cfg.auth.jwt_previous_secret = cfg.auth.jwt_secret.clone();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("jwt_previous_secret"), "unhelpful error: {err}");
        assert!(err.contains("same"), "the error should say what is wrong: {err}");
        assert!(
            !err.contains("a-signing-key-of-adequate-length"),
            "the error must not echo the secret: {err}"
        );
        assert!(
            kimmy_auth::TokenIssuer::with_previous(
                "a-signing-key-of-adequate-length",
                Some("a-signing-key-of-adequate-length"),
                3600
            )
            .is_err(),
            "validate must agree with the issuer"
        );

        // With auth off no token is verified, so the previous secret is as
        // irrelevant as the current one and is not checked.
        let mut off = Config::default();
        off.auth.insecure_no_auth = true;
        off.auth.jwt_previous_secret = Some("short".into());
        off.server.bind = "127.0.0.1:7878".parse().unwrap();
        off.validate().unwrap();
    }

    #[test]
    fn the_summary_says_whether_a_previous_secret_is_set_and_never_what_it_is() {
        let mut cfg = valid();
        assert!(cfg.summary().contains("jwt_previous_secret=none"), "{}", cfg.summary());

        cfg.auth.jwt_previous_secret = Some("the-signing-key-being-retired-now".into());
        let summary = cfg.summary();
        assert!(summary.contains("jwt_previous_secret=set"), "{summary}");
        assert!(!summary.contains("being-retired"), "the value leaked: {summary}");
    }

    #[test]
    fn a_redacted_signing_key_is_refused_rather_than_used() {
        // check-config output pasted back into a config file must not start a
        // node whose tokens are signed with the placeholder.
        let mut cfg = valid();
        cfg.auth.jwt_secret = Some(REDACTED.into());

        let err = cfg.validate().unwrap_err().to_string();

        assert!(err.contains("jwt_secret"), "unhelpful error: {err}");
    }

    #[test]
    fn the_cluster_secret_is_redacted_like_every_other_secret() {
        // It was the only one printing in clear, and anyone who reads it can
        // join the cluster as a peer and be served every document in it.
        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.cluster_secret = Some("a-cluster-secret-of-my-own".into());

        let printed = toml::to_string(&cfg).unwrap();

        assert!(!printed.contains("a-cluster-secret-of-my-own"), "printed in clear:\n{printed}");
        assert!(printed.contains(REDACTED), "and it must say that it is set:\n{printed}");
    }

    #[test]
    fn a_redacted_cluster_secret_is_refused_rather_than_used() {
        // The half that makes redacting it safe, and the one the length floor
        // does NOT provide here: `auth.jwt_secret` refuses the marker only
        // because it is ten bytes against a thirty-two byte minimum, and
        // `cluster.cluster_secret` has no minimum at all. Without the marker in
        // PLACEHOLDER_SECRETS, `check-config` output pasted back into a config
        // file would start a node whose peers authenticate on `<redacted>` --
        // exactly what redacting it is supposed to prevent.
        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.bind = "127.0.0.1:7900".parse().unwrap();
        cfg.cluster.cluster_secret = Some(REDACTED.into());

        let err = cfg.validate().unwrap_err().to_string();

        assert!(err.contains("cluster.cluster_secret"), "must name the setting: {err}");
    }

    #[test]
    fn every_redacted_secret_round_trips_into_a_refusal() {
        // The general property, so a secret added later inherits it: whatever
        // `check-config` prints for a secret must not be accepted as one.
        assert!(
            is_placeholder_secret(REDACTED),
            "the redaction marker must be refused wherever a placeholder is"
        );
    }

    #[test]
    fn unknown_keys_are_rejected() {
        // A typo in a config file should fail loudly, not be silently ignored.
        let err = toml::from_str::<Config>("[server]\nbnid = \"0.0.0.0:1\"\n").unwrap_err();
        assert!(err.to_string().contains("bnid"), "unhelpful error: {err}");
    }

    #[test]
    fn a_complete_config_validates() {
        valid().validate().unwrap();
    }

    #[test]
    fn missing_root_password_is_rejected() {
        let err = Config::default().validate().unwrap_err().to_string();
        assert!(err.contains("KIMMY_ROOT_PASSWORD"), "unhelpful error: {err}");
    }

    #[test]
    fn no_auth_is_allowed_only_on_loopback() {
        let mut cfg = Config::default();
        cfg.auth.insecure_no_auth = true;

        cfg.server.bind = "0.0.0.0:7878".parse().unwrap();
        assert!(cfg.validate().is_err(), "must refuse to expose an unauthenticated server");

        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.validate().unwrap();
    }

    #[test]
    fn clustering_requires_seeds_and_secrets() {
        let mut cfg = valid();
        cfg.cluster.enabled = true;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("no seeds"), "unhelpful error: {err}");

        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("cluster_secret"), "unhelpful error: {err}");

        cfg.cluster.cluster_secret = Some("shared".into());
        cfg.validate().unwrap();
    }

    /// A wait of zero would open the gate of a member that is catching up before
    /// it had reached anyone; an expected count of zero names no cluster.
    #[test]
    fn the_catching_up_settings_refuse_zero() {
        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.cluster_secret = Some("shared".into());
        cfg.validate().unwrap();

        cfg.cluster.catch_up_wait_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("catch_up_wait_secs"), "unhelpful error: {err}");
        cfg.cluster.catch_up_wait_secs = 120;

        cfg.cluster.expected_members = Some(0);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("expected_members"), "unhelpful error: {err}");
        cfg.cluster.expected_members = Some(3);
        cfg.validate().unwrap();
    }

    #[test]
    fn auth_requires_a_jwt_secret() {
        // Without a configured secret an auth-on node falls back to a constant
        // compiled into the binary, so anyone could forge a root token. The
        // requirement holds for a single node, not just a cluster — a fresh
        // `docker run` on a routable address is exactly where it bites.
        let mut cfg = valid();
        cfg.cluster.enabled = false;
        cfg.auth.jwt_secret = None;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("jwt_secret"), "unhelpful error: {err}");
        assert!(err.contains("forge"), "the error should say what breaks: {err}");

        cfg.auth.jwt_secret = Some("a-signing-key-of-adequate-length".into());
        cfg.validate().unwrap();

        // The length rule is enforced where it is advertised, so `check-config`
        // refuses what the server would refuse rather than blessing a
        // configuration that dies after bootstrapping the superuser.
        cfg.auth.jwt_secret = Some("short".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("5 bytes"), "the error should name the length: {err}");
        assert!(
            kimmy_auth::TokenIssuer::new("short", 3600).is_err(),
            "validate must agree with the issuer about what is too short"
        );

        // The floor is 32 bytes, the HS256 key size RFC 7518 §3.2 asks for. A
        // 16-byte key was accepted up to 0.16.x, so the error has to give the
        // number an operator upgrading with one needs (ADR-093).
        cfg.auth.jwt_secret = Some("0123456789abcdef".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("16 bytes"), "the error should name the length: {err}");
        assert!(err.contains("32 or more"), "the error should name the floor: {err}");
        assert!(
            kimmy_auth::TokenIssuer::new("0123456789abcdef", 3600).is_err(),
            "validate must agree with the issuer about the floor"
        );

        // With auth off there is no token to forge, so no secret is required —
        // this is what keeps loopback development a single flag.
        let mut off = Config::default();
        off.auth.insecure_no_auth = true;
        off.auth.jwt_secret = None;
        off.server.bind = "127.0.0.1:7878".parse().unwrap();
        off.validate().unwrap();
    }

    #[test]
    fn placeholder_secrets_are_refused_off_loopback() {
        // Each value below is lifted from this repository's own examples, and
        // each is long enough to pass the length rule, so what is refused is
        // the value and not its size. The error names the setting and the
        // variable and never echoes the value: it lands in logs.
        let mut cfg = valid();
        cfg.server.bind = "0.0.0.0:7878".parse().unwrap();

        cfg.auth.jwt_secret = Some("dev-jwt-secret-not-for-production".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("auth.jwt_secret"), "must name the setting: {err}");
        assert!(err.contains("KIMMY_JWT_SECRET"), "must name the variable: {err}");
        assert!(err.contains("placeholder"), "must say what is wrong: {err}");
        assert!(!err.contains("dev-jwt-secret"), "must not echo the value: {err}");

        // The same value on loopback is accepted: the examples stay
        // copy-and-run on a laptop, and nothing off the host can reach them.
        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.validate().unwrap();
        cfg.server.bind = "[::1]:7878".parse().unwrap();
        cfg.validate().unwrap();

        // A value of adequate length that is not on the list is accepted.
        cfg.server.bind = "0.0.0.0:7878".parse().unwrap();
        cfg.auth.jwt_secret = Some("a-signing-key-of-adequate-length".into());
        cfg.validate().unwrap();

        // The bootstrap password, including a change of case and stray
        // whitespace: a check that a capital letter defeats would be teaching
        // people to add one. (`password` itself is on the list too, but the
        // setting's own name contains it, so it cannot serve the echo check.)
        for password in ["changeme", "ChangeMe", "change-me", "hunter2", " changeit "] {
            cfg.auth.root_password = Some(password.into());
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("auth.root_password"), "{password:?}: {err}");
            assert!(err.contains("KIMMY_ROOT_PASSWORD"), "{password:?}: {err}");
            assert!(!err.contains(password.trim()), "must not echo the value: {err}");
        }
        cfg.auth.root_password = Some("password".into());
        assert!(cfg.validate().is_err(), "the word itself is a placeholder");
        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.validate().unwrap();
        cfg.server.bind = "0.0.0.0:7878".parse().unwrap();
        cfg.auth.root_password = Some("a-root-password-of-my-own".into());
        cfg.validate().unwrap();

        // The cluster secret. With the cluster transport itself on loopback
        // the HTTP bind alone decides, as for the other two.
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.bind = "127.0.0.1:7900".parse().unwrap();
        cfg.cluster.cluster_secret = Some("dev-cluster-secret".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("cluster.cluster_secret"), "must name the setting: {err}");
        assert!(err.contains("KIMMY_CLUSTER_SECRET"), "must name the variable: {err}");
        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.validate().unwrap();

        // A cluster listener off loopback exposes the node on its own, even
        // with HTTP on loopback: the gossip port is the one that secret guards.
        cfg.cluster.bind = "0.0.0.0:7900".parse().unwrap();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("cluster.cluster_secret"), "must name the setting: {err}");
        assert!(err.contains("0.0.0.0:7900"), "must name the listener: {err}");
        cfg.cluster.cluster_secret = Some("a-cluster-secret-of-my-own".into());
        cfg.validate().unwrap();

        // A placeholder in a setting that is not in force is not a refusal:
        // with clustering off the cluster secret guards nothing.
        cfg.cluster.enabled = false;
        cfg.cluster.cluster_secret = Some("dev-cluster-secret".into());
        cfg.validate().unwrap();
    }

    #[test]
    fn every_placeholder_the_repository_ships_is_on_the_list() {
        // The values the compose file, the example configuration and the
        // quick starts have used. If one of these stops matching, an example
        // that used to be refused off loopback would be accepted.
        for value in [
            "dev-jwt-secret-not-for-production",
            "dev-cluster-secret",
            "changeme",
            "generate-me-with-openssl-rand-base64-32",
            "change-me",
            "a-long-random-secret",
            "a-secret-long-enough-for-the-examples",
            "hunter2",
            "password",
            "secret",
        ] {
            assert!(is_placeholder_secret(value), "{value:?} should be a placeholder");
        }
        assert!(!is_placeholder_secret("a-signing-key-of-adequate-length"));
        // A prefix or a superstring is not a match: the list is exact values,
        // and `secret` inside a generated key is not a placeholder.
        assert!(!is_placeholder_secret("my-secret-2026-08-30-with-real-entropy"));
    }

    #[test]
    fn zero_retention_is_rejected_for_both_kinds() {
        let mut cfg = valid();
        cfg.storage.oplog_retention_secs = 0;
        assert!(cfg.validate().is_err());

        let mut cfg = valid();
        cfg.storage.tombstone_retention_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("resurrect"), "the error should say what breaks: {err}");
    }

    #[test]
    fn max_clock_skew_secs_defaults_to_300_and_zero_is_refused() {
        assert_eq!(valid().storage.max_clock_skew_secs, 300, "max_clock_skew_secs defaults to 300");
        let mut cfg = valid();
        cfg.storage.max_clock_skew_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("max_clock_skew_secs"), "zero is refused by name: {err}");
        cfg.storage.max_clock_skew_secs = 1;
        assert!(cfg.validate().is_ok());
    }

    /// The loss limits a new `field` collection takes (Step 4): defaults the minima, raisable to the maxima, refused by
    /// name outside them, and a config that names a key it does not know (a typo) is still refused.
    #[test]
    fn the_loss_limits_default_to_the_minima_and_are_refused_outside_their_bounds() {
        let ok = valid();
        assert_eq!(
            (ok.storage.loss_records_per_document, ok.storage.loss_value_cut_bytes),
            (4, 64)
        );
        for (records, cut, bad) in [
            (4, 64, None),
            (64, 4096, None),
            (10, 1000, None),
            (3, 64, Some("loss_records_per_document")),
            (65, 64, Some("loss_records_per_document")),
            (4, 63, Some("loss_value_cut_bytes")),
            (4, 4097, Some("loss_value_cut_bytes")),
        ] {
            let mut cfg = valid();
            cfg.storage.loss_records_per_document = records;
            cfg.storage.loss_value_cut_bytes = cut;
            match (cfg.validate(), bad) {
                (Ok(()), None) => {}
                (Err(e), Some(name)) => {
                    assert!(e.to_string().contains(name), "{records}/{cut} is refused by name: {e}")
                }
                (other, want) => panic!("{records}/{cut}: {other:?}, wanted {want:?}"),
            }
        }
    }

    #[test]
    fn the_durability_class_is_one_of_two_and_the_window_is_bounded() {
        let mut cfg = valid();
        assert_eq!(cfg.storage.durability, "coalesced", "default is adaptive group commit");
        cfg.storage.durability = "fast".into();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("acknowledged write"), "{err}");
        cfg.storage.durability = "durable".into();
        cfg.validate().unwrap();
        cfg.storage.durability = "coalesced".into();
        cfg.validate().unwrap();
        cfg.storage.commit_coalesce_ms = 0;
        assert!(cfg.validate().is_err());
        cfg.storage.commit_coalesce_ms = 5000;
        assert!(cfg.validate().is_err());
        cfg.storage.commit_coalesce_ms = 1000;
        cfg.validate().unwrap();
    }

    #[test]
    fn the_index_cache_budget_is_zero_or_at_least_eight_mebibytes() {
        let mut cfg = valid();
        // Zero is the documented way to lift the bound, not a mistake.
        cfg.vector.index_cache.max_bytes = Some(0);
        cfg.validate().unwrap();
        cfg.vector.index_cache.max_bytes = Some(1024 * 1024);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("vector.index_cache.max_bytes"), "{err}");
        assert!(err.contains("unbounded"), "the error should say how to lift the bound: {err}");
        cfg.vector.index_cache.max_bytes = Some(8 * 1024 * 1024);
        cfg.validate().unwrap();

        // A small node with no setting and a test that never sees the config
        // agree on the budget.
        let small = Config::default().caches(&fake_memory(2 << 30));
        assert_eq!(small.graphs.bytes, kimmy_vector::DEFAULT_INDEX_CACHE_BYTES);
        assert_eq!(kimmy_vector::DEFAULT_INDEX_CACHE_BYTES, 512 * 1024 * 1024);

        let parsed: Config = toml::from_str("[vector.index_cache]\nmax_bytes = 0\n").unwrap();
        assert_eq!(parsed.vector.index_cache.max_bytes, Some(0));
        assert!(parsed.vector.worker_enabled, "a sibling table must not disturb the defaults");
    }

    #[test]
    fn graph_builds_run_one_at_a_time_unless_told_otherwise_and_never_none() {
        let mut cfg = valid();
        assert_eq!(cfg.vector.index_cache.build_concurrency, 1);
        assert_eq!(kimmy_vector::DEFAULT_BUILD_CONCURRENCY, 1);
        cfg.vector.index_cache.build_concurrency = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("vector.index_cache.build_concurrency"), "{err}");
        cfg.vector.index_cache.build_concurrency = 4;
        cfg.validate().unwrap();
        let parsed: Config =
            toml::from_str("[vector.index_cache]\nbuild_concurrency = 3\n").unwrap();
        assert_eq!(parsed.vector.index_cache.build_concurrency, 3);
        assert_eq!(parsed.vector.index_cache.max_bytes, None);
    }

    #[test]
    fn vector_max_semantic_subscriptions_defaults_and_rejects_zero() {
        let mut cfg = valid();
        assert_eq!(cfg.vector.max_semantic_subscriptions, 64);
        cfg.validate().unwrap();
        cfg.vector.max_semantic_subscriptions = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("vector.max_semantic_subscriptions"), "{err}");
        cfg.vector.max_semantic_subscriptions = 12;
        cfg.validate().unwrap();
        let parsed: Config =
            toml::from_str("[vector]\nmax_semantic_subscriptions = 128\n").unwrap();
        assert_eq!(parsed.vector.max_semantic_subscriptions, 128);
        assert!(parsed.vector.worker_enabled);
    }

    #[test]
    fn the_embedding_batch_bounds_are_checked() {
        let mut cfg = valid();
        cfg.vector.batch.max_chunks = 0;
        assert!(cfg.validate().unwrap_err().to_string().contains("vector.batch.max_chunks"));
        cfg.vector.batch.max_chunks = 1;
        cfg.vector.batch.max_tokens = 0;
        assert!(cfg.validate().unwrap_err().to_string().contains("vector.batch.max_tokens"));
        cfg.vector.batch.max_tokens = 1;
        // Milliseconds: a value that looks like seconds is refused rather
        // than making every quiet collection wait minutes.
        cfg.vector.batch.max_wait_ms = 60_000;
        assert!(cfg.validate().unwrap_err().to_string().contains("vector.batch.max_wait_ms"));
        cfg.vector.batch.max_wait_ms = 0;
        cfg.validate().unwrap();
    }

    #[test]
    fn an_allowlist_entry_naming_a_node_secret_is_refused() {
        // The one line of the provider policy that is not the operator's to
        // change: `KIMMY_*` other than `KIMMY_PROVIDER_*` is never handed to
        // a provider, and an allowlist that says otherwise is refused where
        // it was written rather than silently ignored.
        for bad in
            ["KIMMY_JWT_SECRET", "KIMMY_CLUSTER_SECRET", "KIMMY_ROOT_PASSWORD", "KIMMY_*", "K*"]
        {
            let mut cfg = valid();
            cfg.vector.provider.allowed_key_env = vec![bad.into()];
            let err = cfg.validate().expect_err(bad).to_string();
            assert!(err.contains("vector.provider.allowed_key_env"), "{bad}: {err}");
            assert!(err.contains(bad), "{bad}: {err}");
        }
        // A star anywhere but the end is a malformed pattern, not a literal.
        let mut cfg = valid();
        cfg.vector.provider.allowed_key_env = vec!["ACME_*_KEY".into()];
        assert!(cfg.validate().unwrap_err().to_string().contains("ACME_*_KEY"));

        // The default is the documented list, and it validates.
        let cfg = valid();
        assert_eq!(
            cfg.vector.provider.allowed_key_env,
            vec![
                "OPENAI_API_KEY",
                "COHERE_API_KEY",
                "GEMINI_API_KEY",
                "DEEPINFRA_API_KEY",
                "KIMMY_PROVIDER_*"
            ]
        );
        assert!(cfg.vector.provider.allowed_hosts.is_empty());
        assert!(!cfg.vector.provider.endpoints_locked);
        cfg.validate().unwrap();
    }

    #[test]
    fn a_provider_profile_reads_from_toml_and_is_held_to_the_policy() {
        // The documented shape: a `[vector.providers.<name>]` table carrying
        // the same fields a collection's provider would. It round-trips
        // through `check-config`'s TOML output, and a profile the policy
        // refuses — here a private host with nothing allowing it — stops
        // validation by name.
        let cfg: Config = toml::from_str(
            r#"
[vector.provider]
allowed_hosts = ["10.0.0.5"]
endpoints_locked = true

[vector.providers.lan]
kind = "ollama"
model = "nomic-embed-text"
endpoint = "http://10.0.0.5:11434"

[vector.providers.hosted]
kind = "open_ai"
model = "text-embedding-3-small"
api_key_env = "KIMMY_PROVIDER_HOSTED"
"#,
        )
        .unwrap();
        assert_eq!(cfg.vector.providers.len(), 2);
        assert!(cfg.vector.provider.endpoints_locked);
        assert_eq!(
            cfg.vector.providers["lan"],
            kimmy_core::ProviderConfig::Ollama {
                model: "nomic-embed-text".into(),
                endpoint: "http://10.0.0.5:11434".into(),
            }
        );
        let policy = cfg.vector.provider_policy().unwrap();
        assert!(policy.locked());
        policy.validate_profiles().unwrap();

        let printed = toml::to_string_pretty(&cfg).unwrap();
        let again: Config = toml::from_str(&printed).unwrap();
        assert_eq!(again.vector, cfg.vector, "check-config output reads back as written");

        // Without the host allowed, the profile is refused by name, at
        // validation, and the message says which setting admits it.
        let mut cfg = valid();
        cfg.vector.providers = again.vector.providers.clone();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("vector.providers.lan"), "{err}");
        assert!(err.contains("vector.provider.allowed_hosts"), "{err}");

        // And a profile naming a node secret is refused whatever else is set.
        let mut cfg = valid();
        cfg.vector.providers.insert(
            "bad".into(),
            kimmy_core::ProviderConfig::OpenAi {
                model: "m".into(),
                endpoint: None,
                api_key_env: "KIMMY_JWT_SECRET".into(),
                dimensions: None,
            },
        );
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("vector.providers.bad"), "{err}");
        assert!(err.contains("KIMMY_JWT_SECRET"), "{err}");
    }

    #[test]
    fn a_typo_in_a_byo_provider_profile_stops_the_node_like_any_other_typo() {
        // `[vector.providers.<name>]` is a `ProviderConfig`, so a misspelt key
        // in one is caught the same way `bnid` under `[server]` is: at parse,
        // by name. `kind = "byo"` was the one kind that let it through — an
        // internally-tagged *unit* variant gives serde nowhere to hang
        // `deny_unknown_fields`, so it stopped reading after the tag and the
        // operator's typo took effect as silence rather than a refusal.
        let err = toml::from_str::<Config>(
            "[vector.providers.mine]\nkind = \"byo\"\nmodle = \"nomic-embed-text\"\n",
        )
        .unwrap_err();
        assert!(err.to_string().contains("modle"), "unhelpful error: {err}");

        // The control: the profile without the typo still reads.
        let cfg: Config = toml::from_str("[vector.providers.mine]\nkind = \"byo\"\n").unwrap();
        assert_eq!(cfg.vector.providers["mine"], kimmy_core::ProviderConfig::Byo {});
    }

    #[test]
    fn a_vector_batch_section_reads_back_from_toml_as_written() {
        // The documented shape, exactly as `kimmy.example.toml` shows it, and
        // the defaults match the worker's own.
        let cfg: Config = toml::from_str(
            "[vector]\n\
             worker_enabled = true\n\
             [vector.batch]\n\
             max_chunks = 16\n\
             max_tokens = 8192\n\
             max_wait_ms = 250\n",
        )
        .unwrap();
        let settings = cfg.vector.batch.settings();
        assert_eq!(settings.max_chunks, 16);
        assert_eq!(settings.max_tokens, 8192);
        assert_eq!(settings.max_wait, std::time::Duration::from_millis(250));
        assert_eq!(
            Config::default().vector.batch.settings(),
            kimmy_vector::BatchSettings::default()
        );
    }

    #[test]
    fn the_multi_chunk_size_is_bounded() {
        let mut cfg = valid();
        cfg.storage.multi_chunk_docs = 0;
        assert!(cfg.validate().unwrap_err().to_string().contains("multi_chunk_docs"));
        cfg.storage.multi_chunk_docs = kimmy_storage::MAX_CHUNK_DOCS + 1;
        assert!(cfg.validate().is_err());
        cfg.storage.multi_chunk_docs = kimmy_storage::MAX_CHUNK_DOCS;
        cfg.validate().unwrap();
        cfg.storage.multi_chunk_docs = 1;
        cfg.validate().unwrap();
    }

    #[test]
    fn tombstone_retention_shorter_than_the_oplog_window_plus_the_skew_is_rejected() {
        // The setting under which a partition shorter than the oplog window, or a clock wrong by the
        // bound, resurrects data: a peer replays the delete's entry after the tombstone it needs to
        // lose against is gone (ADR-085), and the covered-entry skip needs the document's version
        // vector to outlive the oplog by the skew.
        let mut cfg = valid();
        cfg.storage.oplog_retention_secs = 3_600;
        cfg.storage.max_clock_skew_secs = 300;
        cfg.storage.gc_interval_secs = 60;

        for refused in [600, 3_600, 3_899] {
            cfg.storage.tombstone_retention_secs = refused;
            let err = cfg
                .validate()
                .expect_err("a tombstone retention below the oplog window plus the skew is refused")
                .to_string();
            assert!(err.contains("resurrect"), "the error should say what breaks: {err}");
            for key in ["tombstone_retention_secs", "oplog_retention_secs", "max_clock_skew_secs"] {
                assert!(err.contains(key), "the error names {key}: {err}");
            }
        }
        // The oplog window plus the skew is the floor, and longer is the recommendation.
        cfg.storage.tombstone_retention_secs = 3_900;
        cfg.validate().expect("the oplog window plus the skew is accepted");
        cfg.storage.tombstone_retention_secs = 86_400;
        cfg.validate().expect("a longer tombstone retention is accepted");
    }

    #[test]
    fn a_larger_skew_raises_the_floor_of_the_tombstone_retention() {
        let mut cfg = valid();
        cfg.storage.oplog_retention_secs = 3_600;
        cfg.storage.gc_interval_secs = 60;
        cfg.storage.max_clock_skew_secs = 600;
        cfg.storage.tombstone_retention_secs = 3_900;
        assert!(cfg.validate().is_err(), "oplog plus 300 is below oplog plus 600");
        cfg.storage.tombstone_retention_secs = 4_200;
        cfg.validate().unwrap();
    }

    #[test]
    fn the_default_tombstone_retention_is_the_default_oplog_window_plus_the_skew() {
        let storage = StorageConfig::default();
        assert_eq!(
            storage.tombstone_retention_secs,
            storage.oplog_retention_secs + storage.max_clock_skew_secs,
            "the default tombstone retention is the least the check accepts"
        );
        assert_eq!(
            storage.oplog_retention_secs,
            24 * 60 * 60,
            "the documented oplog window is kept"
        );
        valid().validate().unwrap();
    }

    #[test]
    fn an_oplog_window_that_overflows_the_floor_is_refused_without_a_panic() {
        let mut cfg = valid();
        cfg.storage.oplog_retention_secs = u64::MAX;
        cfg.storage.tombstone_retention_secs = u64::MAX - 1;
        cfg.storage.gc_interval_secs = 60;
        let err = cfg
            .validate()
            .expect_err("an oplog window that overflows the floor is refused")
            .to_string();
        assert!(err.contains("tombstone_retention_secs"), "refused by name: {err}");
    }

    #[test]
    fn a_collection_interval_longer_than_retention_is_rejected() {
        // Otherwise `oplog_retention_secs` silently means "retention plus up to
        // one interval", which is a number that does not mean what it says.
        let mut cfg = valid();
        cfg.storage.oplog_retention_secs = 60;
        cfg.storage.gc_interval_secs = 600;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("gc_interval_secs"), "unhelpful error: {err}");

        cfg.storage.gc_interval_secs = 60;
        cfg.validate().unwrap();
    }

    #[test]
    fn collection_can_be_disabled() {
        // Zero is a supported choice, not an oversight: an operator debugging
        // replication may want the history kept.
        let mut cfg = valid();
        cfg.storage.gc_interval_secs = 0;
        cfg.validate().unwrap();
        assert!(cfg.summary().contains("gc=off"));
    }

    #[test]
    fn webhook_delivery_limits_must_be_non_zero() {
        // Both are bounds on work, and zero of either does not mean "no bound"
        // — it means a dispatcher that can never send anything. Caught at
        // startup rather than as a webhook that silently never fires.
        let mut cfg = valid();
        cfg.webhooks.max_concurrent_deliveries = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("max_concurrent_deliveries"), "unhelpful error: {err}");

        let mut cfg = valid();
        cfg.webhooks.max_payload_bytes = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("max_payload_bytes"), "unhelpful error: {err}");
    }

    #[test]
    fn cluster_intervals_must_be_non_zero() {
        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.cluster_secret = Some("shared".into());
        cfg.validate().unwrap();

        cfg.cluster.sync_interval_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("sync_interval_secs"), "unhelpful error: {err}");

        cfg.cluster.sync_interval_secs = 5;
        cfg.cluster.discovery_interval_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("discovery_interval_secs"), "unhelpful error: {err}");

        cfg.cluster.discovery_interval_secs = 30;
        cfg.cluster.fanout = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("fanout"), "unhelpful error: {err}");
    }

    /// The repair switch and its two size gates (design v3.4, section 5): defaulted, parsed,
    /// refused at zero when clustering is on, and a typo refused by name.
    #[test]
    fn the_repair_keys_default_parse_and_refuse_zero() {
        let cfg = Config::default();
        assert!(cfg.cluster.divergence_repair, "on by default");
        assert_eq!(cfg.cluster.repair_max_documents, 2_000_000);
        assert_eq!(cfg.cluster.repair_max_index_documents, 250_000);

        let parsed: Config = toml::from_str(
            "[cluster]\ndivergence_repair = false\nrepair_max_documents = 10\n\
             repair_max_index_documents = 5\n",
        )
        .unwrap();
        assert!(!parsed.cluster.divergence_repair);
        assert_eq!(parsed.cluster.repair_max_documents, 10);
        assert_eq!(parsed.cluster.repair_max_index_documents, 5);

        // A typo is refused with the key named (`deny_unknown_fields`).
        let err = toml::from_str::<Config>("[cluster]\ndivergence_repiar = true\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("divergence_repiar"), "unhelpful error: {err}");

        // Zero is refused, with the key named, where the other cluster keys are: when
        // clustering is on.
        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.cluster_secret = Some("shared".into());
        cfg.validate().unwrap();
        cfg.cluster.repair_max_documents = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("repair_max_documents"), "unhelpful error: {err}");
        cfg.cluster.repair_max_documents = 1;
        cfg.cluster.repair_max_index_documents = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("repair_max_index_documents"), "unhelpful error: {err}");
    }

    /// `cluster.register_repair_cooldown_secs` defaults to 600, parses from TOML,
    /// and is refused below `cluster.catch_up_wait_secs` when clustering is on,
    /// accepted when equal, and accepted when clustering is off.
    #[test]
    fn register_repair_cooldown_must_be_at_least_catch_up_wait_when_clustered() {
        let cfg = Config::default();
        assert_eq!(cfg.cluster.register_repair_cooldown_secs, 600);

        let parsed: Config =
            toml::from_str("[cluster]\nregister_repair_cooldown_secs = 900\n").unwrap();
        assert_eq!(parsed.cluster.register_repair_cooldown_secs, 900);

        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.cluster_secret = Some("shared".into());
        cfg.cluster.catch_up_wait_secs = 120;

        cfg.cluster.register_repair_cooldown_secs = 119;
        let err = cfg.validate().unwrap_err().to_string();
        assert_eq!(
            err,
            "cluster.register_repair_cooldown_secs (119) is below cluster.catch_up_wait_secs \
             (120): a repair released for not moving would be due again within the wait that \
             released it, and clients would be refused again and again. Raise it to at least 120."
        );

        // Equal to the wait is accepted.
        cfg.cluster.register_repair_cooldown_secs = 120;
        cfg.validate().unwrap();

        // Below the wait is accepted when clustering is off.
        cfg.cluster.enabled = false;
        cfg.cluster.register_repair_cooldown_secs = 30;
        cfg.validate().unwrap();
    }

    #[test]
    fn push_notify_defaults_parse_and_debounce_bounds_are_validated() {
        let cfg = Config::default();
        assert!(cfg.cluster.push_notify_enabled, "on by default");
        assert_eq!(cfg.cluster.push_notify_debounce_ms, 25);

        let parsed: Config = toml::from_str(
            "[cluster]\npush_notify_enabled = false\npush_notify_debounce_ms = 50\n",
        )
        .unwrap();
        assert!(!parsed.cluster.push_notify_enabled);
        assert_eq!(parsed.cluster.push_notify_debounce_ms, 50);

        let mut cfg = valid();
        cfg.cluster.enabled = true;
        cfg.cluster.seeds = vec!["dns:seeds.internal".parse().unwrap()];
        cfg.cluster.cluster_secret = Some("shared".into());

        cfg.cluster.push_notify_debounce_ms = 0;
        cfg.validate().unwrap();
        cfg.cluster.push_notify_debounce_ms = kimmy_cluster::MAX_PUSH_NOTIFY_DEBOUNCE_MS;
        cfg.validate().unwrap();

        cfg.cluster.push_notify_debounce_ms = kimmy_cluster::MAX_PUSH_NOTIFY_DEBOUNCE_MS + 1;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("cluster.push_notify_debounce_ms"), "unhelpful error: {err}");

        // Accepted when clustering is off.
        cfg.cluster.enabled = false;
        cfg.validate().unwrap();
    }

    /// `cluster.decimal128` no longer exists: a config naming it, at either value,
    /// is refused at load by name.
    #[test]
    fn a_config_naming_cluster_decimal128_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        for value in ["true", "false"] {
            let path = dir.path().join(format!("kimmy-{value}.toml"));
            std::fs::write(&path, format!("[cluster]\ndecimal128 = {value}\n")).unwrap();
            let err = format!("{:#}", Config::load(&path).unwrap_err());
            assert!(err.contains("decimal128"), "unhelpful error: {err}");
        }
    }

    #[test]
    fn tls_needs_both_halves_or_neither() {
        // Half-configured TLS would otherwise start and serve plaintext on a
        // port the operator believes is encrypted — the failure is silent from
        // the server's side, and only a client would notice.
        let mut cfg = valid();
        cfg.server.tls.cert_file = Some(PathBuf::from("/tmp/does-not-matter.crt"));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("key_file"), "unhelpful error: {err}");

        let mut cfg = valid();
        cfg.server.tls.key_file = Some(PathBuf::from("/tmp/does-not-matter.key"));
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("cert_file"), "unhelpful error: {err}");
    }

    #[test]
    fn a_missing_certificate_is_refused_at_startup() {
        // Not at the first connection: the operator who can fix it is watching
        // the boot, not the traffic.
        let mut cfg = valid();
        cfg.server.tls.cert_file = Some(PathBuf::from("/nonexistent/server.crt"));
        cfg.server.tls.key_file = Some(PathBuf::from("/nonexistent/server.key"));

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("not a readable file"), "unhelpful error: {err}");
    }

    #[test]
    fn tls_is_enabled_by_naming_both_files() {
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("server.crt");
        let key = dir.path().join("server.key");
        std::fs::write(&cert, "x").unwrap();
        std::fs::write(&key, "x").unwrap();

        let mut cfg = valid();
        assert!(!cfg.server.tls.is_enabled(), "off by default");
        assert!(cfg.summary().contains("scheme=http "), "summary: {}", cfg.summary());

        cfg.server.tls.cert_file = Some(cert);
        cfg.server.tls.key_file = Some(key);
        cfg.validate().unwrap();

        assert!(cfg.server.tls.is_enabled());
        // The startup line is how an operator confirms which one is running.
        assert!(cfg.summary().contains("scheme=https"), "summary: {}", cfg.summary());
    }

    #[test]
    fn a_bad_audit_mode_is_refused_at_startup() {
        // Otherwise a typo produces a server that records nothing, which looks
        // exactly like a server nobody has attacked.
        let mut cfg = valid();
        cfg.audit.mode = "verbose".into();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("verbose"), "unhelpful error: {err}");
        assert!(err.contains("denials"), "the error should list valid modes: {err}");

        for mode in ["off", "denials", "writes", "all"] {
            cfg.audit.mode = mode.into();
            cfg.validate().unwrap_or_else(|e| panic!("{mode} should be valid: {e}"));
        }
    }

    fn oidc() -> OidcConfig {
        OidcConfig {
            issuer: Some("https://auth.example.com".into()),
            audience: Some("kimmydb".into()),
            role_mappings: vec![kimmy_auth::RoleMapping {
                role: None,
                claim_value: "kimmydb-analyst".into(),
                grants: vec![kimmy_auth::Grant::new(
                    "sales",
                    "orders*",
                    vec![kimmy_auth::Action::Read, kimmy_auth::Action::Search],
                )],
            }],
            ..Default::default()
        }
    }

    #[test]
    fn local_login_defaults_to_always_and_every_name_parses() {
        // The default is what shipped, and it is the one mode with nothing to
        // say at startup. The summary still names it, so an operator reading
        // the boot line sees the mode rather than inferring it.
        let cfg = valid();
        assert_eq!(cfg.auth.local.login, "always");
        assert_eq!(cfg.auth.local.login_mode().unwrap(), kimmy_api::LocalLogin::Always);
        assert!(cfg.summary().contains("local_login=always"), "{}", cfg.summary());

        let mut cfg = valid();
        cfg.auth.local.login = "loopback_only".into();
        cfg.validate().unwrap();
        assert!(cfg.summary().contains("local_login=loopback_only"), "{}", cfg.summary());
    }

    #[test]
    fn an_unknown_local_login_mode_is_refused_with_the_valid_ones_named() {
        // A typo must not quietly mean "always", which is the permissive end.
        let mut cfg = valid();
        cfg.auth.local.login = "localhost".into();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("auth.local"), "name the setting: {err}");
        assert!(err.contains("localhost"), "name the value: {err}");
        assert!(err.contains("loopback_only") && err.contains("disabled"), "list the modes: {err}");
    }

    #[test]
    fn disabling_local_login_needs_an_identity_provider() {
        // With the password route gone and no provider, nobody could ever log
        // in — refused at startup rather than discovered at the first 404.
        let mut cfg = valid();
        cfg.auth.local.login = "disabled".into();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("auth.local.login"), "unhelpful error: {err}");
        assert!(err.contains("auth.oidc"), "say what would fix it: {err}");
        assert!(err.contains("KIMMY_LOCAL_LOGIN"), "name the variable: {err}");

        // With a provider it is a legitimate choice.
        cfg.auth.oidc = oidc();
        cfg.validate().unwrap();
        assert!(cfg.summary().contains("local_login=disabled"), "{}", cfg.summary());

        // `loopback_only` never needs one: the login is still reachable, from
        // the host.
        let mut cfg = valid();
        cfg.auth.local.login = "loopback_only".into();
        cfg.validate().unwrap();
    }

    #[test]
    fn local_login_reads_back_from_toml_as_documented() {
        let cfg: Config = toml::from_str(
            "[auth]\nroot_password = \"a-root-password-for-the-tests\"\n\
             jwt_secret = \"a-signing-key-of-adequate-length\"\n\
             [auth.local]\nlogin = \"loopback_only\"\n",
        )
        .unwrap();
        assert_eq!(cfg.auth.local.login_mode().unwrap(), kimmy_api::LocalLogin::LoopbackOnly);
        cfg.validate().unwrap();

        // And an unknown key under the section is a typo, like everywhere else.
        let err = toml::from_str::<Config>("[auth.local]\nlogin_mode = \"always\"\n").unwrap_err();
        assert!(err.to_string().contains("login_mode"), "unhelpful error: {err}");
    }

    #[test]
    fn the_subject_claim_is_optional_reaches_the_verifier_and_shows_in_the_summary() {
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        assert_eq!(cfg.auth.oidc.subject_claim, None, "unset by default: the subject is shown");
        assert_eq!(cfg.auth.oidc.settings().unwrap().subject_claim, None);
        assert!(!cfg.summary().contains("display from"), "{}", cfg.summary());

        cfg.auth.oidc.subject_claim = Some("email".into());
        cfg.validate().unwrap();
        assert_eq!(cfg.auth.oidc.settings().unwrap().subject_claim.as_deref(), Some("email"));
        assert!(cfg.summary().contains("display from email"), "{}", cfg.summary());

        // From the file, in the documented spelling.
        let cfg: Config = toml::from_str(
            "[auth.oidc]\nissuer = \"https://auth.example.com\"\naudience = \"kimmydb\"\n\
             subject_claim = \"preferred_username\"\n",
        )
        .unwrap();
        assert_eq!(cfg.auth.oidc.subject_claim.as_deref(), Some("preferred_username"));
    }

    #[test]
    fn an_empty_subject_claim_is_refused_rather_than_read_as_unset() {
        // An operator who wrote the key meant to name a claim; a blank one
        // would silently mean "the subject", which is what they were trying to
        // get away from.
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.auth.oidc.subject_claim = Some("  ".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("auth.oidc.subject_claim"), "unhelpful error: {err}");
        assert!(err.contains("KIMMY_OIDC_SUBJECT_CLAIM"), "name the variable: {err}");
    }

    #[test]
    fn a_complete_oidc_section_validates_and_shows_in_the_summary() {
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.validate().unwrap();

        // The startup line is how an operator confirms the file was read at
        // all — a mistyped section name would otherwise be a silent no-op.
        let summary = cfg.summary();
        assert!(summary.contains("oidc=https://auth.example.com"), "{summary}");
        assert!(summary.contains("1 role mappings"), "{summary}");
        assert!(Config::default().summary().contains("oidc=off"));
    }

    #[test]
    fn oidc_needs_both_an_issuer_and_an_audience() {
        // Half a section is unambiguously a mistake, and the useful moment to
        // say so is at startup: the alternative is a node that starts, ignores
        // the section, and refuses every token the provider issues.
        let mut cfg = valid();
        cfg.auth.oidc.audience = Some("kimmydb".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("no issuer"), "unhelpful error: {err}");
        assert!(err.contains("refused"), "the error should say what breaks: {err}");

        let mut cfg = valid();
        cfg.auth.oidc.issuer = Some("https://auth.example.com".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("audience"), "unhelpful error: {err}");
        assert!(err.contains("unrelated application"), "the error should say what breaks: {err}");
    }

    #[test]
    fn a_plaintext_issuer_is_refused() {
        // The discovery document and the signing keys are fetched from this
        // URL, so over plaintext anyone on the path can substitute their own
        // keys — which is a way to mint any identity they like.
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.auth.oidc.issuer = Some("http://auth.example.com".into());

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("not https"), "unhelpful error: {err}");
        assert!(err.contains("substitute their own keys"), "{err}");
    }

    #[test]
    fn a_role_mapping_that_grants_admin_is_refused_at_startup() {
        // `admin` is reserved to local users as a break-glass boundary: if the
        // identity provider is misconfigured or taken over, nobody gets
        // superuser over KimmyDB through it (ADR-067).
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.auth.oidc.role_mappings.push(kimmy_auth::RoleMapping {
            role: None,
            claim_value: "kimmydb-admin".into(),
            grants: vec![kimmy_auth::Grant::superuser()],
        });

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("kimmydb-admin"), "the error should name the mapping: {err}");
        assert!(err.contains("reserved"), "the error should say what breaks: {err}");

        // Every other action stays mappable — the boundary is `admin` alone.
        cfg.auth.oidc.role_mappings.pop();
        cfg.auth.oidc.role_mappings.push(kimmy_auth::RoleMapping {
            role: None,
            claim_value: "kimmydb-writer".into(),
            grants: vec![kimmy_auth::Grant::new(
                "sales",
                "*",
                vec![
                    kimmy_auth::Action::Write,
                    kimmy_auth::Action::Watch,
                    kimmy_auth::Action::Webhook,
                ],
            )],
        });
        cfg.validate().unwrap();
    }

    #[test]
    fn a_role_mapping_naming_an_unknown_action_is_refused_while_the_file_is_read() {
        // Earlier than `validate`, because an action is a typed enum: the value
        // cannot even be represented, so the refusal is a parse error. Asserted
        // anyway, because "is it caught at all" is the question, and the answer
        // has to include the valid values or the operator is left guessing.
        let err = toml::from_str::<Config>(
            "[auth.oidc]\nissuer = \"https://auth.example.com\"\n\
             [[auth.oidc.role_mappings]]\nclaim_value = \"analyst\"\n\
             grants = [{ db = \"sales\", collection = \"*\", actions = [\"delet\"] }]\n",
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains("delet"), "the error should name the bad value: {err}");
        assert!(err.contains("read"), "the error should list the valid ones: {err}");
    }

    #[test]
    fn an_oidc_section_reads_back_from_toml_as_written() {
        // The documented shape, exactly as `kimmy.example.toml` shows it. A
        // renamed field would otherwise be caught only by an operator whose
        // node refuses to start.
        let cfg: Config = toml::from_str(
            "[auth.oidc]\n\
             issuer = \"https://auth.example.com\"\n\
             audience = \"kimmydb\"\n\
             roles_claim = \"roles\"\n\
             [[auth.oidc.role_mappings]]\n\
             claim_value = \"kimmydb-analyst\"\n\
             grants = [{ db = \"sales\", collection = \"orders*\", actions = [\"read\", \"search\"] }]\n",
        )
        .unwrap();

        let settings = cfg.auth.oidc.settings().expect("issuer and audience are both set");
        assert_eq!(settings.issuer, "https://auth.example.com");
        assert_eq!(settings.audience, "kimmydb");
        assert_eq!(settings.roles_claim, "roles");
        assert_eq!(settings.role_mappings.len(), 1);
        assert_eq!(settings.role_mappings[0].claim_value, "kimmydb-analyst");
        assert_eq!(settings.role_mappings[0].grants[0].collection, "orders*");
    }

    #[test]
    fn federation_is_refused_with_authentication_disabled() {
        // Every request is already a superuser, so the role mappings would be
        // enforcing nothing while looking as though they were.
        let mut cfg = Config::default();
        cfg.auth.insecure_no_auth = true;
        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.validate().unwrap();

        cfg.auth.oidc = oidc();
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("insecure_no_auth"), "unhelpful error: {err}");
    }

    #[test]
    fn a_zero_key_refresh_interval_is_refused() {
        // A node that never re-fetches would refuse every token the moment the
        // provider rotated its keys.
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.auth.oidc.refresh_interval_secs = 0;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("refresh_interval_secs"), "unhelpful error: {err}");
    }

    #[test]
    fn a_toml_that_still_sets_the_removed_lifetime_key_is_refused() {
        // ADR-112 removed `max_token_lifetime_secs`. The struct denies unknown
        // fields, so a configuration file carrying it does not start — which
        // is what the upgrade note tells a TOML operator to fix, and the only
        // one of the three surfaces that behaves this way. The environment
        // variable is simply never read, because nothing declares it any more.
        let err = toml::from_str::<Config>(
            "[auth.oidc]\n\
             issuer = \"https://auth.example.com\"\n\
             audience = \"kimmydb\"\n\
             max_token_lifetime_secs = 3600\n",
        )
        .unwrap_err()
        .to_string();

        assert!(err.contains("max_token_lifetime_secs"), "the error should name the key: {err}");
    }

    #[test]
    fn no_lifetime_bound_reaches_the_verifier_or_the_startup_summary() {
        // The other half of the removal: a configured federation carries no
        // lifetime setting into the verifier, and the banner says nothing
        // about one. Reintroducing the refusal means reintroducing both.
        let mut cfg = valid();
        cfg.auth.oidc = oidc();

        cfg.auth.oidc.settings().expect("issuer and audience are both set");
        cfg.validate().expect("a federation without a lifetime bound is valid");
        assert!(!cfg.summary().contains("max token lifetime"), "{}", cfg.summary());
    }

    #[test]
    fn an_empty_roles_claim_is_refused() {
        // It would read no claim, so every federated caller would arrive with
        // no grants — which looks exactly like a permissions problem.
        let mut cfg = valid();
        cfg.auth.oidc = oidc();
        cfg.auth.oidc.roles_claim = "  ".into();

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("roles_claim"), "unhelpful error: {err}");
        assert!(err.contains("groups"), "the error should name the Entra ID case: {err}");
    }

    fn telemetry() -> TelemetryConfig {
        TelemetryConfig {
            endpoint: Some("http://otel-collector:4318".into()),
            ..Default::default()
        }
    }

    #[test]
    fn telemetry_is_off_by_default_and_a_configured_endpoint_shows_in_the_summary() {
        // Off is the default, and the startup line is how an operator confirms
        // the section was read at all — a mistyped table name would otherwise
        // be a silent no-op that looks exactly like a collector that is down.
        let cfg = valid();
        assert!(!cfg.telemetry.is_configured());
        assert!(cfg.summary().contains("otel=off"), "{}", cfg.summary());

        let mut cfg = valid();
        cfg.telemetry = telemetry();
        cfg.validate().unwrap();

        let summary = cfg.summary();
        assert!(summary.contains("otel=http://otel-collector:4318"), "{summary}");
        assert!(summary.contains("http/protobuf"), "{summary}");
        // The one setting that changes what leaves the process, named where an
        // operator can see which of the two they turned on (ADR-068).
        assert!(summary.contains("names=off"), "{summary}");

        cfg.telemetry.include_names = true;
        assert!(cfg.summary().contains("names=on"), "{}", cfg.summary());
    }

    #[test]
    fn a_relative_telemetry_endpoint_is_refused() {
        // It is a base a signal path is appended to, so a bare host and port
        // has nowhere to send anything.
        let mut cfg = valid();
        cfg.telemetry.endpoint = Some("otel-collector:4318".into());

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("telemetry.endpoint"), "unhelpful error: {err}");
        assert!(err.contains("KIMMY_OTLP_ENDPOINT"), "the error should name the env var: {err}");
        assert!(err.contains("absolute"), "the error should say what breaks: {err}");
    }

    #[test]
    fn an_https_telemetry_endpoint_is_refused_rather_than_failing_at_the_first_export() {
        // The exporter is built without a TLS backend (ADR-069), so an https
        // endpoint is a node that serves perfectly while every export fails —
        // indistinguishable from a collector nobody configured.
        let mut cfg = valid();
        cfg.telemetry.endpoint = Some("https://otel-collector:4318".into());

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("telemetry.endpoint"), "unhelpful error: {err}");
        assert!(err.contains("TLS backend"), "the error should say what breaks: {err}");
        assert!(err.contains("ADR-069"), "the error should point at the decision: {err}");
    }

    #[test]
    fn an_unknown_telemetry_protocol_lists_the_two_and_says_grpc_is_deliberate() {
        // Otherwise "grpc" reads as a typo in this file rather than as a
        // transport this build does not have.
        let mut cfg = valid();
        cfg.telemetry = telemetry();
        cfg.telemetry.protocol = "grpc".into();

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("telemetry.protocol"), "unhelpful error: {err}");
        assert!(err.contains("http/protobuf"), "the error should list the valid ones: {err}");
        assert!(err.contains("http/json"), "the error should list the valid ones: {err}");
        assert!(err.contains("ADR-069"), "the error should point at the decision: {err}");

        for protocol in ["http/protobuf", "http/json"] {
            cfg.telemetry.protocol = protocol.into();
            cfg.validate().unwrap_or_else(|e| panic!("{protocol} should be valid: {e}"));
        }
    }

    #[test]
    fn a_sample_ratio_outside_zero_to_one_is_refused() {
        let mut cfg = valid();
        cfg.telemetry = telemetry();

        for bad in [-0.5, 1.5, f64::NAN, f64::INFINITY] {
            cfg.telemetry.sample_ratio = bad;
            let err = cfg.validate().unwrap_err().to_string();
            assert!(err.contains("telemetry.sample_ratio"), "unhelpful error for {bad}: {err}");
            assert!(err.contains("KIMMY_OTLP_SAMPLE_RATIO"), "name the env var for {bad}: {err}");
        }

        cfg.telemetry.sample_ratio = 0.25;
        cfg.validate().unwrap();
    }

    #[test]
    fn an_endpoint_with_a_zero_sample_ratio_is_refused_rather_than_being_a_silent_no_op() {
        // It configures an exporter, a batch processor and a connection to a
        // collector that can never emit a single span. The operator would find
        // that out from an empty dashboard weeks later; the useful moment to
        // say so is while one is watching the boot.
        let mut cfg = valid();
        cfg.telemetry = telemetry();
        cfg.telemetry.sample_ratio = 0.0;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("sample_ratio"), "unhelpful error: {err}");
        assert!(err.contains("never emit"), "the error should say what breaks: {err}");
        assert!(err.contains("remove telemetry.endpoint"), "the error should say the fix: {err}");

        // And with no endpoint it is inert, not an error: nothing is exported
        // either way, so a leftover zero must not stop a node from starting.
        let mut off = valid();
        off.telemetry.sample_ratio = 0.0;
        off.validate().unwrap();
    }

    #[test]
    fn a_zero_export_timeout_is_refused() {
        let mut cfg = valid();
        cfg.telemetry = telemetry();
        cfg.telemetry.export_timeout_secs = 0;

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("export_timeout_secs"), "unhelpful error: {err}");
        assert!(err.contains("time out"), "the error should say what breaks: {err}");
    }

    #[test]
    fn an_empty_service_name_is_refused() {
        // Every span would arrive under a blank service, indistinguishable
        // from anything else reporting to the same collector.
        let mut cfg = valid();
        cfg.telemetry = telemetry();
        cfg.telemetry.service_name = "  ".into();

        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("telemetry.service_name"), "unhelpful error: {err}");
        assert!(
            err.contains("KIMMY_OTLP_SERVICE_NAME"),
            "the error should name the env var: {err}"
        );
    }

    #[test]
    fn a_telemetry_section_reads_back_from_toml_as_written() {
        // The documented shape, exactly as `kimmy.example.toml` shows it. A
        // renamed field would otherwise be caught only by an operator whose
        // node refuses to start.
        let cfg: Config = toml::from_str(
            "[telemetry]\n\
             endpoint = \"http://otel-collector:4318\"\n\
             protocol = \"http/json\"\n\
             sample_ratio = 0.1\n\
             include_names = true\n\
             service_name = \"kimmydb-prod\"\n\
             export_timeout_secs = 5\n",
        )
        .unwrap();

        assert_eq!(cfg.telemetry.endpoint.as_deref(), Some("http://otel-collector:4318"));
        assert_eq!(cfg.telemetry.protocol, "http/json");
        assert_eq!(cfg.telemetry.sample_ratio, 0.1);
        assert!(cfg.telemetry.include_names);
        assert_eq!(cfg.telemetry.service_name, "kimmydb-prod");
        assert_eq!(cfg.telemetry.export_timeout_secs, 5);
    }

    #[test]
    fn summary_does_not_leak_secrets() {
        let mut cfg = valid();
        cfg.auth.jwt_secret = Some("super-secret-signing-key".into());
        cfg.cluster.cluster_secret = Some("super-secret-cluster-key".into());
        let summary = cfg.summary();
        assert!(!summary.contains("a-root-password-for-the-tests"));
        assert!(!summary.contains("super-secret"));
    }

    // -----------------------------------------------------------------------
    // Request limits (ADR-099)
    // -----------------------------------------------------------------------

    #[test]
    fn request_limits_default_to_what_the_server_always_enforced() {
        // The settings are new; the behaviour is not. A node that never sets
        // them must get the 2 MiB ceiling axum applied on its own and a
        // deadline no documented workload reaches — and no per-principal
        // limit at all.
        let cfg = Config::default();
        assert_eq!(cfg.server.request_timeout_secs, 30);
        assert_eq!(cfg.server.max_body_bytes, 2 * 1024 * 1024);
        assert_eq!(cfg.server.request_limits(), kimmy_api::RequestLimits::default());
        assert_eq!(cfg.server.rate_limit.per_principal, 0, "off unless an operator says so");
        assert!(cfg.server.rate_limit.build().per_principal.limit().is_disabled());
    }

    fn fake_memory(bytes: u64) -> crate::aggmem::Memory {
        crate::aggmem::Memory { bytes, origin: crate::aggmem::Origin::Ram }
    }

    #[test]
    fn aggregate_memory_unset_is_derived_from_the_memory_the_process_has() {
        let cfg = Config::default();
        assert_eq!(cfg.aggregate, AggregateConfig::default());
        assert_eq!(cfg.aggregate.memory_limit_bytes, None);
        assert_eq!(cfg.aggregate.memory_pool_bytes, None);
        // A tenth for the pool and half the pool for a request.
        let r = cfg.aggregate.resolve(fake_memory(2 << 30));
        assert_eq!(r.pool, (2usize << 30) / 10);
        assert_eq!(r.limit, r.pool / 2);
        assert!(cfg.aggregate.validate().is_ok());
    }

    #[test]
    fn aggregate_memory_is_read_from_its_section_and_unknown_keys_are_refused() {
        let cfg: Config = toml::from_str(
            "[aggregate]\nmemory_limit_bytes = 268435456\nmemory_pool_bytes = 536870912\n",
        )
        .unwrap();
        assert_eq!(cfg.aggregate.memory_limit_bytes, Some(256 << 20));
        assert_eq!(cfg.aggregate.memory_pool_bytes, Some(512 << 20));
        // An explicit value wins over whatever the machine has.
        let r = cfg.aggregate.resolve(fake_memory(2 << 30));
        assert_eq!((r.limit, r.pool), (256 << 20, 512 << 20));
        assert_eq!(r.limit_source, crate::aggmem::Source::Explicit);
        let err = toml::from_str::<Config>("[aggregate]\nmemory_limit = 1\n").unwrap_err();
        assert!(err.to_string().contains("memory_limit"), "{err}");
    }

    #[test]
    fn aggregate_memory_limits_are_validated_and_name_the_setting() {
        let mut cfg = Config::default();
        cfg.aggregate.memory_limit_bytes = Some(1024 * 1024 - 1);
        let err = cfg.aggregate.validate().unwrap_err().to_string();
        assert!(err.contains("aggregate.memory_limit_bytes"), "{err}");
        cfg.aggregate.memory_limit_bytes = Some(1024 * 1024);
        cfg.aggregate.memory_pool_bytes = Some(1024 * 1024 - 1);
        let err = cfg.aggregate.validate().unwrap_err().to_string();
        assert!(err.contains("aggregate.memory_pool_bytes"), "{err}");
        // A pool of exactly one request's limit is the smallest that can serve it.
        cfg.aggregate.memory_pool_bytes = Some(1024 * 1024);
        assert!(cfg.aggregate.validate().is_ok());
        // A pool under an explicit limit is refused, and `Config::validate` runs it.
        let mut cfg = Config::default();
        cfg.auth.insecure_no_auth = true;
        cfg.server.bind = "127.0.0.1:7878".parse().unwrap();
        cfg.aggregate.memory_limit_bytes = Some(8 << 20);
        cfg.aggregate.memory_pool_bytes = Some(4 << 20);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("aggregate.memory_pool_bytes"), "{err}");
        // Only one set is checked against nothing: the other is derived to fit.
        cfg.aggregate.memory_limit_bytes = None;
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn the_caches_unset_follow_the_memory_and_set_are_what_was_set() {
        // Unset is not a number that a printed configuration would set when it is read back.
        let text = toml::to_string_pretty(&Config::default()).unwrap();
        assert!(!text.contains("cache_bytes") && !text.contains("max_bytes ="), "{text}");
        let cfg: Config = toml::from_str(&text).unwrap();
        assert_eq!((cfg.storage.cache_bytes, cfg.vector.index_cache.max_bytes), (None, None));
        let caches = cfg.caches(&fake_memory(64 << 30));
        assert_eq!((caches.pages.bytes, caches.graphs.bytes), (8 << 30, 8 << 30));
        let summary = cfg.summary_for(fake_memory(64 << 30));
        assert!(summary.contains("caches=[pages=8589934592B graphs=8589934592B]"), "{summary}");

        // The old defaults, set, are a setting like any other.
        let cfg: Config = toml::from_str(
            "[storage]\ncache_bytes = 268435456\n[vector.index_cache]\nmax_bytes = 536870912\n",
        )
        .unwrap();
        let caches = cfg.caches(&fake_memory(64 << 30));
        assert_eq!((caches.pages.bytes, caches.graphs.bytes), (256 << 20, 512 << 20));
        assert_eq!(caches.pages.source, crate::cachemem::Source::Explicit);
        assert_eq!(caches.graphs.source, crate::cachemem::Source::Explicit);
    }

    #[test]
    fn the_page_cache_is_at_least_eight_mebibytes_where_it_is_set() {
        let mut cfg = valid();
        cfg.storage.cache_bytes = Some(8 * 1024 * 1024 - 1);
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("storage.cache_bytes"), "{err}");
        for good in [Some(8 * 1024 * 1024), None] {
            cfg.storage.cache_bytes = good;
            cfg.validate().unwrap();
        }
    }

    #[test]
    fn the_example_file_leaves_the_aggregate_memory_to_be_derived() {
        let example = include_str!("../../../kimmy.example.toml");
        let cfg: Config = toml::from_str(example).expect("the example parses");
        assert_eq!(cfg.aggregate, AggregateConfig::default());
        // And the caches.
        assert_eq!((cfg.storage.cache_bytes, cfg.vector.index_cache.max_bytes), (None, None));
        assert!(example.contains("# cache_bytes =") && example.contains("# max_bytes ="));
        assert!(example.contains("# memory_limit_bytes ="));
        assert!(example.contains("# memory_pool_bytes ="));
        assert!(example.contains("# expression_memory_bytes ="));
    }

    #[test]
    fn the_summary_shows_the_aggregate_memory_it_resolves() {
        let cfg = Config::default();
        let summary = cfg.summary_for(fake_memory(2 << 30));
        let pool = (2usize << 30) / 10;
        assert!(
            summary.contains(&format!("aggregate=[limit={}B pool={pool}B]", pool / 2)),
            "{summary}"
        );
        // An explicit value is what the summary shows.
        let mut cfg = Config::default();
        cfg.aggregate.memory_pool_bytes = Some(64 << 20);
        let summary = cfg.summary_for(fake_memory(2 << 30));
        assert!(summary.contains("aggregate=[limit=33554432B pool=67108864B]"), "{summary}");
    }

    #[test]
    fn the_memory_of_expressions_is_read_derived_validated_and_shown() {
        let cfg = Config::default();
        assert_eq!(cfg.aggregate.expression_memory_bytes, None);
        let summary = cfg.summary_for(fake_memory(2 << 30));
        assert!(summary.contains("expressions=536870912B"), "a quarter of 2 GiB: {summary}");

        let mut cfg: Config =
            toml::from_str("[aggregate]\nexpression_memory_bytes = 67108864\n").unwrap();
        assert_eq!(cfg.aggregate.expression_memory_bytes, Some(64 << 20));
        let summary = cfg.summary_for(fake_memory(2 << 30));
        assert!(summary.contains("expressions=67108864B"), "{summary}");
        // It is an account of its own: the pool and the limit are derived as they were.
        assert!(summary.contains("aggregate=[limit=107374182B pool=214748364B]"), "{summary}");
        assert!(cfg.aggregate.validate().is_ok());
        cfg.aggregate.expression_memory_bytes = Some(1024 * 1024 - 1);
        let err = cfg.aggregate.validate().unwrap_err().to_string();
        assert!(err.contains("aggregate.expression_memory_bytes"), "{err}");

        // What the state is handed is what was set.
        cfg.aggregate.expression_memory_bytes = Some(5 << 20);
        let (memory, _, expressions) = cfg.aggregate.memory();
        assert_eq!((memory.expressions().limit(), expressions.bytes), (5 << 20, 5 << 20));
    }

    #[test]
    fn a_zero_request_timeout_is_refused() {
        let mut cfg = valid();
        cfg.server.request_timeout_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("server.request_timeout_secs"), "unhelpful error: {err}");
    }

    #[test]
    fn a_zero_body_ceiling_is_refused() {
        let mut cfg = valid();
        cfg.server.max_body_bytes = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("server.max_body_bytes"), "unhelpful error: {err}");
    }

    #[test]
    fn a_per_principal_window_of_zero_is_refused_only_when_the_limit_is_on() {
        // The same rule as the login limiters: a zero window would make the
        // limit decorative, and the way to turn a limiter off is its burst.
        let mut cfg = valid();
        cfg.server.rate_limit.per_principal = 100;
        cfg.server.rate_limit.per_principal_window_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("per_principal_window_secs"), "unhelpful error: {err}");

        cfg.server.rate_limit.per_principal = 0;
        cfg.validate().expect("a zero window on a disabled limiter is not a configuration");
    }

    #[test]
    fn the_per_principal_limit_builds_from_its_settings() {
        let mut cfg = valid();
        cfg.server.rate_limit.per_principal = 3000;
        cfg.server.rate_limit.per_principal_window_secs = 60;
        let limits = cfg.server.rate_limit.build();
        assert_eq!(
            limits.per_principal.limit(),
            kimmy_api::RateLimit::new(3000, std::time::Duration::from_secs(60))
        );
        assert!(cfg.summary().contains("principal=3000/60s"), "{}", cfg.summary());
        assert!(cfg.summary().contains("limits=[timeout=30s body=2097152B]"), "{}", cfg.summary());
    }

    #[test]
    fn request_limit_settings_read_back_from_toml_as_written() {
        let cfg: Config = toml::from_str(
            "[server]\n\
             request_timeout_secs = 120\n\
             max_body_bytes = 8388608\n\
             [server.rate_limit]\n\
             per_principal = 600\n\
             per_principal_window_secs = 30\n",
        )
        .unwrap();
        assert_eq!(cfg.server.request_timeout_secs, 120);
        assert_eq!(cfg.server.max_body_bytes, 8 * 1024 * 1024);
        assert_eq!(cfg.server.rate_limit.per_principal, 600);
        assert_eq!(cfg.server.rate_limit.per_principal_window_secs, 30);
        assert_eq!(
            cfg.server.request_limits(),
            kimmy_api::RequestLimits {
                request_timeout: std::time::Duration::from_secs(120),
                max_body_bytes: 8 * 1024 * 1024,
            }
        );
    }

    /// No message may name a setting the configuration parser would reject.
    ///
    /// Advice that names a key is only advice if the key exists. Every section
    /// here is `deny_unknown_fields`, so an operator who is told to "raise
    /// `x.y.z`" and writes `[x.y]` into their file gets a node that refuses to
    /// start — the message took the deployment down rather than helping it.
    /// The aggregation ceiling's refusal did exactly that: it offered a
    /// `server.aggregate` setting that has never existed. So the invariant is
    /// checked against the source rather than trusted.
    ///
    /// What is scanned: the prose string literals of every crate's `src`,
    /// `#[cfg(test)]` modules excepted — those are stepped over and the scan
    /// carries on below them, because a test module part way down a file must
    /// not make the rest of it invisible. Prose means the literal contains a
    /// space, which is what separates something said to an operator from a
    /// field name, a route, a span name or a filename; those collide with
    /// section names often enough (`storage.commit` is a span,
    /// `svc.cluster.local` a hostname) to drown the signal. A name is also
    /// ignored where it follows `.`, `-` or `/`, the tail of a hostname or a
    /// URL path.
    ///
    /// What is not scanned, and would not be caught here: integration tests,
    /// benches, the documentation, the client libraries, and any key a message
    /// puts together rather than spelling out — of which the sharper edge is a
    /// key held in a literal of its own, `format!("... raise {}", KEY)`, since
    /// a literal with no space in it is exactly what this test skips.
    ///
    /// The scanner is checked against a fixture before it is believed, because
    /// its failure mode is silence: a scanner that has stopped seeing
    /// literals reports no offenders at all.
    #[test]
    fn no_message_names_a_setting_the_parser_would_reject() {
        /// Does `text` continue with `word` at `i`?
        fn at(text: &[char], i: usize, word: &str) -> bool {
            word.chars().enumerate().all(|(n, ch)| text.get(i + n) == Some(&ch))
        }

        /// Every string literal in a Rust source, with comments, char
        /// literals and `#[cfg(test)]` modules left out.
        ///
        /// Line continuations are joined, so a message split across source
        /// lines is read as the one sentence it prints as. A test module is
        /// skipped by matching its braces rather than by stopping the scan:
        /// everything below it is still read.
        fn literals(src: &str) -> Vec<String> {
            let c: Vec<char> = src.chars().collect();
            let mut out = Vec::new();
            let mut i = 0;
            // Brace depth, and the depth a test module's body closes back to.
            // Its literals are still parsed — a quote or a brace in there has
            // to be stepped over correctly either way — and simply not kept.
            let mut depth = 0usize;
            let mut skipping: Option<usize> = None;
            let mut awaiting_test_mod = false;
            while i < c.len() {
                // Comments first: `#[cfg(test)]` written inside one is prose
                // about a test module, not one.
                if at(&c, i, "//") {
                    while i < c.len() && c[i] != '\n' {
                        i += 1;
                    }
                } else if at(&c, i, "/*") {
                    let mut nesting = 1;
                    i += 2;
                    while i < c.len() && nesting > 0 {
                        if at(&c, i, "/*") {
                            nesting += 1;
                            i += 2;
                        } else if at(&c, i, "*/") {
                            nesting -= 1;
                            i += 2;
                        } else {
                            i += 1;
                        }
                    }
                } else if at(&c, i, "#[cfg(test)]") {
                    let mut j = i + "#[cfg(test)]".chars().count();
                    while j < c.len() && c[j].is_whitespace() {
                        j += 1;
                    }
                    // Only a whole test *module* is skipped. The same
                    // attribute on a field or a type leaves the source around
                    // it in the scan, which is where it belongs.
                    awaiting_test_mod = at(&c, j, "mod ");
                    i = j;
                } else if c[i] == '{' {
                    if awaiting_test_mod && skipping.is_none() {
                        skipping = Some(depth);
                    }
                    awaiting_test_mod = false;
                    depth += 1;
                    i += 1;
                } else if c[i] == '}' {
                    depth = depth.saturating_sub(1);
                    if skipping == Some(depth) {
                        skipping = None;
                    }
                    i += 1;
                } else if c[i] == ';' {
                    // `mod tests;` — a module in another file, with no body
                    // here to skip.
                    awaiting_test_mod = false;
                    i += 1;
                } else if c[i] == 'r'
                    && (i == 0 || !(c[i - 1].is_alphanumeric() || c[i - 1] == '_'))
                    && i + 1 < c.len()
                    && (c[i + 1] == '"' || c[i + 1] == '#')
                {
                    let mut hashes = 0;
                    let mut j = i + 1;
                    while j < c.len() && c[j] == '#' {
                        hashes += 1;
                        j += 1;
                    }
                    if j < c.len() && c[j] == '"' {
                        j += 1;
                        let start = j;
                        let close: String =
                            std::iter::once('"').chain(std::iter::repeat_n('#', hashes)).collect();
                        while j < c.len() && !at(&c, j, &close) {
                            j += 1;
                        }
                        if skipping.is_none() {
                            out.push(c[start..j.min(c.len())].iter().collect());
                        }
                        i = j + close.chars().count();
                    } else {
                        i += 1;
                    }
                } else if c[i] == '"' {
                    i += 1;
                    let mut text = String::new();
                    while i < c.len() && c[i] != '"' {
                        if c[i] == '\\' && i + 1 < c.len() {
                            if c[i + 1] == '\n' {
                                i += 2;
                                while i < c.len() && (c[i] == ' ' || c[i] == '\t') {
                                    i += 1;
                                }
                                continue;
                            }
                            text.push(c[i + 1]);
                            i += 2;
                            continue;
                        }
                        text.push(c[i]);
                        i += 1;
                    }
                    if skipping.is_none() {
                        out.push(text);
                    }
                    i += 1;
                } else if c[i] == '\'' {
                    // A char literal, or a lifetime — only the first can hold
                    // a quote or a brace that would otherwise be counted.
                    if i + 2 < c.len() && c[i + 1] != '\\' && c[i + 2] == '\'' {
                        i += 3;
                    } else if i + 1 < c.len() && c[i + 1] == '\\' {
                        i += 2;
                        while i < c.len() && c[i] != '\'' {
                            i += 1;
                        }
                        i += 1;
                    } else {
                        i += 1;
                    }
                } else {
                    i += 1;
                }
            }
            out
        }

        /// The dotted names in `text` that begin with one of `sections`.
        fn keys_named(text: &str, sections: &[String]) -> Vec<String> {
            let c: Vec<char> = text.chars().collect();
            let mut out = Vec::new();
            let mut i = 0;
            while i < c.len() {
                let after_a_name = i > 0
                    && (c[i - 1].is_alphanumeric() || matches!(c[i - 1], '_' | '.' | '-' | '/'));
                let section =
                    if after_a_name { None } else { sections.iter().find(|s| at(&c, i, s)) };
                let Some(section) = section else {
                    i += 1;
                    continue;
                };
                let mut j = i + section.chars().count();
                let mut key = section.clone();
                while j < c.len() && c[j] == '.' {
                    let mut k = j + 1;
                    if k >= c.len() || !(c[k].is_ascii_lowercase() || c[k] == '_') {
                        break;
                    }
                    while k < c.len()
                        && (c[k].is_ascii_lowercase() || c[k].is_ascii_digit() || c[k] == '_')
                    {
                        k += 1;
                    }
                    key.push('.');
                    key.extend(&c[j + 1..k]);
                    j = k;
                }
                if key != *section && !(j < c.len() && (c[j].is_alphanumeric() || c[j] == '_')) {
                    out.push(key);
                }
                i = j.max(i + 1);
            }
            out
        }

        /// Every setting named in the prose of one source.
        fn settings_named(source: &str, sections: &[String]) -> Vec<String> {
            literals(source)
                .into_iter()
                .filter(|literal| literal.contains(' '))
                .flat_map(|literal| keys_named(&literal, sections))
                .collect()
        }

        /// Would the parser accept a file that set this key?
        ///
        /// The value is a number the key probably does not want, so an
        /// accepted key still usually fails — but on its *type*. Only a key
        /// that is not in the schema at all is an unknown field.
        fn parser_accepts(key: &str) -> bool {
            match toml::from_str::<Config>(&format!("{key} = 0")) {
                Ok(_) => true,
                Err(e) => !e.to_string().contains("unknown field"),
            }
        }

        // The sections come from the config itself, so a new one is covered
        // the day it is added.
        let default = toml::to_string(&Config::default()).unwrap();
        let sections: Vec<String> =
            default.parse::<toml::Table>().unwrap().keys().cloned().collect();
        assert!(sections.iter().any(|s| s == "server"), "no sections found: {sections:?}");

        // The check has to be able to fail. Assembled rather than written out,
        // so nothing below puts the false key into this file's own source.
        let invented = ["server", "aggregate", "max_documents"].join(".");
        assert!(!parser_accepts(&invented), "{invented} parses, so this test proves nothing");
        let (head, tail) = invented.rsplit_once('.').expect("the invented key is dotted");

        // The scanner, on a source holding every shape it has to see through:
        // a message split by a line continuation *inside the key*, a char
        // literal holding a quote, a raw string, a comment, and a test module
        // part way down rather than at the end.
        let fixture = format!(
            r##"
fn refuse() -> String {{
    // A comment naming server.in_a_comment is not a message.
    let quote = '"';
    let raw = r#"and server.in_a_raw_string is one"#;
    format!(
        "over the pipeline limit. Narrow the \
         pipeline with an earlier $match, or raise {head}.\
         {tail}"
    )
}}

#[cfg(test)]
mod test_support {{
    const BRACE: char = '{{';
    const OLD: &str = "raise server.in_a_test_module to keep this";
}}

fn advise() -> &'static str {{
    "raise storage.oplog_retention_secs to keep more history"
}}
"##
        );
        let seen = settings_named(&fixture, &sections);
        for wanted in [invented.as_str(), "server.in_a_raw_string", "storage.oplog_retention_secs"]
        {
            assert!(seen.iter().any(|k| k == wanted), "the scanner missed {wanted}: {seen:?}");
        }
        for unwanted in ["server.in_a_comment", "server.in_a_test_module"] {
            assert!(!seen.iter().any(|k| k == unwanted), "the scanner read {unwanted}: {seen:?}");
        }

        let crates = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates");
        let mut sources = Vec::new();
        let mut pending: Vec<std::path::PathBuf> = std::fs::read_dir(&crates)
            .unwrap()
            .map(|e| e.unwrap().path().join("src"))
            .filter(|p| p.is_dir())
            .collect();
        while let Some(dir) = pending.pop() {
            for entry in std::fs::read_dir(&dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    sources.push(path);
                }
            }
        }
        assert!(sources.len() > 50, "the source walk found almost nothing: {}", sources.len());

        // `vector` is one word over two namespaces: this file's `[vector]`
        // section, and the vector block of a *collection's* metadata — the
        // document `create_collection` is given, whose `dim`, `fields` and
        // `chunk` are nothing to do with the node's configuration. Only that
        // file, and only its `vector.` names.
        let collection_vector_block =
            std::path::Path::new("kimmy-core").join("src").join("vector_meta.rs");
        let collection_summary_block =
            std::path::Path::new("kimmy-core").join("src").join("summary_meta.rs");

        let mut offenders = Vec::new();
        let mut crates_scanned: std::collections::BTreeMap<String, usize> = Default::default();
        for path in sources {
            let a_collection_vector_block = path.ends_with(&collection_vector_block);
            let a_collection_summary_block = path.ends_with(&collection_summary_block);
            let crate_name = path
                .strip_prefix(&crates)
                .unwrap()
                .components()
                .next()
                .unwrap()
                .as_os_str()
                .to_string_lossy()
                .to_string();
            let display = path.strip_prefix(&crates).unwrap().display().to_string();
            for key in settings_named(&std::fs::read_to_string(&path).unwrap(), &sections) {
                if a_collection_vector_block && key.starts_with("vector.") {
                    continue;
                }
                if a_collection_summary_block && key.starts_with("summary.") {
                    continue;
                }
                *crates_scanned.entry(crate_name.clone()).or_default() += 1;
                if !parser_accepts(&key) {
                    offenders.push(format!("{display}: {key}"));
                }
            }
        }
        offenders.sort();
        offenders.dedup();

        // A scan that has gone blind over one crate reports no offenders in
        // it, which looks exactly like a clean crate. Every crate that names
        // a setting in a message today has to still be naming one.
        for crate_name in ["kimmy-api", "kimmy-auth", "kimmy-storage", "kimmy-vector", "kimmyd"] {
            assert!(
                crates_scanned.contains_key(crate_name),
                "no setting was found in {crate_name}, which names one in a message today — \
                 the scan has stopped reading it: {crates_scanned:?}"
            );
        }

        assert!(
            offenders.is_empty(),
            "these messages name settings this file's parser rejects, so an operator who \
             follows them writes a configuration the node will not start on:\n  {}",
            offenders.join("\n  ")
        );
    }

    #[test]
    fn summary_config_parses_defaults_profiles_and_validation_rules() {
        let mut cfg: Config = toml::from_str(
            r#"
            [auth]
            jwt_secret = "a-sufficiently-long-secret-for-summary-config-tests"
            root_password = "a-sufficiently-long-root-password"

            [summary]
            worker_enabled = true
            require_majority = true
            max_concurrent_calls = 8

            [summary.provider]
            allowed_key_env = ["OPENAI_API_KEY", "KIMMY_PROVIDER_*"]
            allowed_hosts = ["llm.internal"]
            endpoints_locked = true

            [summary.providers.corp]
            kind = "open_ai"
            model = "gpt-4o-mini"
            endpoint = "https://93.184.216.34/v1"
            api_key_env = "KIMMY_PROVIDER_CORP"
            max_output_tokens = 1024
            "#,
        )
        .unwrap();
        assert!(cfg.summary.worker_enabled);
        assert_eq!(cfg.summary.require_majority, Some(true));
        assert!(cfg.summary.effective_require_majority(false, true));
        assert_eq!(cfg.summary.max_concurrent_calls, 8);
        assert!(cfg.summary.provider.endpoints_locked);
        assert!(cfg.summary.providers.contains_key("corp"));
        cfg.validate().unwrap();

        // max_concurrent_calls out of range is refused.
        cfg.summary.max_concurrent_calls = 0;
        assert!(cfg.validate().is_err());
        cfg.summary.max_concurrent_calls = 65;
        assert!(cfg.validate().is_err());
        cfg.summary.max_concurrent_calls = 4;

        // 1. Explicit require_majority = Some(true) + worker_enabled = true + cluster.membership = false -> refused.
        cfg.cluster.enabled = true;
        cfg.cluster.membership = false;
        cfg.cluster.cluster_secret = Some("a-sufficiently-long-cluster-secret-value".into());
        cfg.cluster.seeds = vec![SeedSource::Static(vec!["127.0.0.1:7901".parse().unwrap()])];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("summary.require_majority"), "{err}");

        // 2. Omitted require_majority (None) + cluster.membership = false -> allowed (legacy compat), effective false.
        cfg.summary.require_majority = None;
        assert!(!cfg.summary.effective_require_majority(true, false));
        assert!(cfg.summary.effective_require_majority(true, true));
        cfg.validate().unwrap();

        // 3. Explicit require_majority = Some(false) + cluster.membership = false -> allowed, effective false.
        cfg.summary.require_majority = Some(false);
        assert!(!cfg.summary.effective_require_majority(true, false));
        cfg.validate().unwrap();

        // 4. Explicit require_majority = Some(true) + worker_enabled = false + cluster.membership = false -> allowed.
        cfg.summary.require_majority = Some(true);
        cfg.summary.worker_enabled = false;
        cfg.validate().unwrap();
    }
}
