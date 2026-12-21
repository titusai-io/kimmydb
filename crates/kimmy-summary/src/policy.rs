//! What a summary provider may be handed, and where it may be sent (ADR-115, ADR-290).
//!
//! Mirrors `kimmy_vector::policy::ProviderPolicy` with three operator-controlled rules:
//!
//! - **Key environment allowlist + hard denylist.** Every `KIMMY_*` variable outside
//!   `KIMMY_PROVIDER_*` is a node secret and can never be handed to a provider, whatever
//!   `summary.provider.allowed_key_env` says.
//! - **Egress address policy (`kimmy-egress`).** Public addresses only unless explicitly listed in
//!   `summary.provider.allowed_hosts`, verified at configure time and again at connect time via
//!   [`kimmy_egress::CheckedResolver`] with `redirect::Policy::none()`.
//! - **Profiles and endpoint lock.** Named `[summary.providers.<name>]` profiles allow operators
//!   to centralize endpoints and keys; when `summary.provider.endpoints_locked = true`, collections
//!   may only reference `{"kind": "profile", "name": "..."}`.

use std::collections::BTreeMap;

use kimmy_core::SummaryProviderConfig;
use kimmy_egress::{EgressError, EgressPolicy, Purpose};

/// How a refused summary provider destination reads.
pub const PROVIDER_EGRESS: Purpose =
    Purpose::new("summary providers", "summary.provider.allowed_hosts");

/// Prefix carried by every node-internal environment variable.
pub const NODE_PREFIX: &str = "KIMMY_";

/// The one `KIMMY_` namespace a summary provider may be handed.
pub const PROVIDER_PREFIX: &str = "KIMMY_PROVIDER_";

/// The configuration setting named in key-env refusal messages.
const KEY_ENV_SETTING: &str = "summary.provider.allowed_key_env";

/// Default `summary.provider.allowed_key_env` allowlist when not overridden in `kimmyd.toml`.
pub fn default_allowed_key_env() -> Vec<String> {
    [
        "OPENAI_API_KEY",
        "ANTHROPIC_API_KEY",
        "DEEPINFRA_API_KEY",
        "OPENROUTER_API_KEY",
        "KIMMY_PROVIDER_*",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

fn is_node_secret(var: &str) -> bool {
    var.starts_with(NODE_PREFIX) && !var.starts_with(PROVIDER_PREFIX)
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum KeyPattern {
    Exact(String),
    Prefix(String),
}

impl KeyPattern {
    fn parse(entry: &str) -> Result<Self, String> {
        if entry.is_empty() {
            return Err(format!("{KEY_ENV_SETTING} has an empty entry"));
        }
        match entry.strip_suffix('*') {
            Some(prefix) if prefix.contains('*') => Err(format!(
                "{KEY_ENV_SETTING} entry {entry:?} has more than one `*`; a pattern is a \
                 prefix with a single trailing `*`"
            )),
            Some("") => Err(format!(
                "{KEY_ENV_SETTING} entry {entry:?} would allow every variable; list the \
                 names or prefixes a provider may be handed"
            )),
            Some(prefix) => Ok(Self::Prefix(prefix.to_string())),
            None if entry.contains('*') => Err(format!(
                "{KEY_ENV_SETTING} entry {entry:?} has a `*` that is not trailing; a pattern \
                 is a prefix with a single trailing `*`"
            )),
            None => Ok(Self::Exact(entry.to_string())),
        }
    }

    fn matches(&self, var: &str) -> bool {
        match self {
            Self::Exact(name) => name == var,
            Self::Prefix(prefix) => var.starts_with(prefix.as_str()),
        }
    }

    fn reaches_node_secrets(&self) -> bool {
        match self {
            Self::Exact(name) => is_node_secret(name),
            Self::Prefix(prefix) => {
                if prefix.starts_with(PROVIDER_PREFIX) {
                    return false;
                }
                NODE_PREFIX.starts_with(prefix.as_str()) || prefix.starts_with(NODE_PREFIX)
            }
        }
    }
}

/// Why a summary provider configuration was refused by [`SummaryPolicy`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyError {
    /// The variable belongs to the node (`KIMMY_*` outside `KIMMY_PROVIDER_*`).
    DeniedKeyEnv { var: String },
    /// The variable is not in `summary.provider.allowed_key_env`.
    UnlistedKeyEnv { var: String },
    /// `endpoints_locked` is enabled and the provider is not `profile`.
    Locked { kind: &'static str },
    /// No `[summary.providers.<name>]` exists on this node.
    UnknownProfile { name: String },
    /// The endpoint failed the `kimmy-egress` address policy.
    Endpoint(EgressError),
}

impl std::fmt::Display for PolicyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PolicyError::DeniedKeyEnv { var } => write!(
                f,
                "api_key_env {var:?} is refused: {NODE_PREFIX}* variables other than \
                 {PROVIDER_PREFIX}* are this node's own secrets and are never handed to a \
                 summary provider, whatever {KEY_ENV_SETTING} says"
            ),
            PolicyError::UnlistedKeyEnv { var } => write!(
                f,
                "api_key_env {var:?} is not in {KEY_ENV_SETTING}; a summary provider may \
                 only be handed a variable the operator has listed there"
            ),
            PolicyError::Locked { kind } => write!(
                f,
                "summary.provider.endpoints_locked is set on this node, so a collection may \
                 only use a server-defined provider profile ({{\"kind\":\"profile\",\
                 \"name\":…}}); kind {kind:?} is refused"
            ),
            PolicyError::UnknownProfile { name } => write!(
                f,
                "no summary provider profile named {name:?}; summary.providers.{name} is not \
                 configured on this node"
            ),
            PolicyError::Endpoint(e) => write!(f, "endpoint refused: {e}"),
        }
    }
}

impl std::error::Error for PolicyError {}

impl PolicyError {
    /// Whether the refusal is a transient DNS resolution failure.
    pub fn is_unresolvable(&self) -> bool {
        matches!(self, PolicyError::Endpoint(e) if e.is_transient())
    }

    /// Whether the refusal is because the node's DNS lookup slots are saturated.
    pub fn is_lookups_busy(&self) -> bool {
        matches!(self, PolicyError::Endpoint(e) if e.is_lookups_busy())
    }
}

/// Operator policy for outbound LLM summary providers on this node.
#[derive(Clone, Debug)]
pub struct SummaryPolicy {
    allowed_key_env: Vec<KeyPattern>,
    egress: EgressPolicy,
    locked: bool,
    profiles: BTreeMap<String, SummaryProviderConfig>,
}

impl Default for SummaryPolicy {
    fn default() -> Self {
        Self::new(default_allowed_key_env(), Vec::new(), false, BTreeMap::new())
            .expect("default summary policy is valid")
    }
}

impl SummaryPolicy {
    /// Build a policy from operator settings, rejecting unsafe allowlist entries or invalid
    /// server-defined profiles immediately.
    pub fn new(
        allowed_key_env: Vec<String>,
        allowed_hosts: Vec<String>,
        locked: bool,
        profiles: BTreeMap<String, SummaryProviderConfig>,
    ) -> Result<Self, String> {
        let mut patterns = Vec::with_capacity(allowed_key_env.len());
        for entry in &allowed_key_env {
            let pattern = KeyPattern::parse(entry)?;
            if pattern.reaches_node_secrets() {
                return Err(format!(
                    "{KEY_ENV_SETTING} lists {entry:?}, which would hand a provider one of \
                     this node's own {NODE_PREFIX}* secrets; only {PROVIDER_PREFIX}* is \
                     allowed from that namespace, and it cannot be configured otherwise"
                ));
            }
            patterns.push(pattern);
        }
        let policy = Self {
            allowed_key_env: patterns,
            egress: EgressPolicy::new(PROVIDER_EGRESS, allowed_hosts),
            locked,
            profiles,
        };
        for (name, config) in &policy.profiles {
            policy.check_profile_shape(name, config)?;
        }
        Ok(policy)
    }

    fn check_profile_shape(
        &self,
        name: &str,
        config: &SummaryProviderConfig,
    ) -> Result<(), String> {
        let setting = format!("summary.providers.{name}");
        if let SummaryProviderConfig::Profile { .. } = config {
            return Err(format!("{setting} names another profile; a profile is a provider"));
        }
        config.validate().map_err(|e| format!("{setting}: {e}"))?;
        if let Some(var) = config.api_key_env() {
            self.check_key_env(var).map_err(|e| format!("{setting}: {e}"))?;
        }
        if let Some(url) = config.endpoint() {
            self.egress.check_shape(url).map_err(|e| format!("{setting}: {e}"))?;
        }
        Ok(())
    }

    /// Resolve and validate every configured profile's endpoint address (blocking; for startup
    /// and `check-config`).
    pub fn validate_profiles(&self) -> Result<(), String> {
        for (name, config) in &self.profiles {
            let checked = self.check_provider(config).and_then(|()| match config.endpoint() {
                Some(url) => self.check_endpoint(url),
                None => Ok(()),
            });
            checked.map_err(|e| format!("summary.providers.{name}: {e}"))?;
        }
        Ok(())
    }

    /// Inject a custom DNS resolver for tests.
    pub fn with_egress_lookup(self, lookup: kimmy_egress::Lookup) -> Self {
        Self { egress: self.egress.with_lookup(lookup), ..self }
    }

    pub fn egress(&self) -> &EgressPolicy {
        &self.egress
    }

    pub fn locked(&self) -> bool {
        self.locked
    }

    pub fn profiles(&self) -> &BTreeMap<String, SummaryProviderConfig> {
        &self.profiles
    }

    /// Check whether `var` may be read as a summary provider API key.
    pub fn check_key_env(&self, var: &str) -> Result<(), PolicyError> {
        if is_node_secret(var) {
            return Err(PolicyError::DeniedKeyEnv { var: var.to_string() });
        }
        if self.allowed_key_env.iter().any(|p| p.matches(var)) {
            return Ok(());
        }
        Err(PolicyError::UnlistedKeyEnv { var: var.to_string() })
    }

    /// Blocking endpoint check (shape + DNS resolution + egress address filter).
    pub fn check_endpoint(&self, url: &str) -> Result<(), PolicyError> {
        self.egress.check(url).map_err(PolicyError::Endpoint)
    }

    /// Async endpoint check bounded by `kimmy_egress::MAX_REQUEST_LOOKUPS_IN_FLIGHT`.
    pub async fn check_endpoint_async(&self, url: &str) -> Result<(), PolicyError> {
        self.egress.check_for_request(url).await.map_err(PolicyError::Endpoint)
    }

    /// Network-free checks on a concrete (already resolved) provider configuration.
    pub fn check_provider(&self, config: &SummaryProviderConfig) -> Result<(), PolicyError> {
        if let Some(var) = config.api_key_env() {
            self.check_key_env(var)?;
        }
        if let Some(url) = config.endpoint() {
            self.egress.check_unresolved(url).map_err(PolicyError::Endpoint)?;
        }
        Ok(())
    }

    /// Full configure-time policy check run by the HTTP API before storing `SummaryConfig`.
    pub async fn check_configure(&self, config: &SummaryProviderConfig) -> Result<(), PolicyError> {
        match config {
            SummaryProviderConfig::Profile { name } => self
                .resolve(config)
                .map(|_| ())
                .or(Err(PolicyError::UnknownProfile { name: name.clone() })),
            other if self.locked => Err(PolicyError::Locked { kind: other.name() }),
            other => {
                self.check_provider(other)?;
                match other.endpoint() {
                    Some(url) => self.check_endpoint_async(url).await,
                    None => Ok(()),
                }
            }
        }
    }

    /// Resolve a `Profile` reference to its concrete server-defined provider configuration.
    pub fn resolve<'a>(
        &'a self,
        config: &'a SummaryProviderConfig,
    ) -> Result<&'a SummaryProviderConfig, PolicyError> {
        match config {
            SummaryProviderConfig::Profile { name } => self
                .profiles
                .get(name)
                .ok_or_else(|| PolicyError::UnknownProfile { name: name.clone() }),
            other => Ok(other),
        }
    }

    /// Render a provider configuration for audit logs or diagnostics, redacting any URL
    /// userinfo/query parameters and never touching environment variable values.
    pub fn redact_for_audit(config: &SummaryProviderConfig) -> serde_json::Value {
        match config {
            SummaryProviderConfig::OpenAi { model, endpoint, api_key_env, max_output_tokens } => {
                let redacted_endpoint = endpoint.as_deref().map(redact_url);
                serde_json::json!({
                    "kind": "open_ai",
                    "model": model,
                    "endpoint": redacted_endpoint,
                    "api_key_env": api_key_env,
                    "max_output_tokens": max_output_tokens,
                })
            }
            SummaryProviderConfig::Profile { name } => {
                serde_json::json!({
                    "kind": "profile",
                    "name": name,
                })
            }
        }
    }
}

/// Strip userinfo (`user:pass@`) and query strings (`?...`) from a URL so audit records never
/// retain embedded credentials or API keys passed via query parameters.
pub fn redact_url(raw: &str) -> String {
    match reqwest::Url::parse(raw) {
        Ok(mut parsed) => {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
            parsed.set_query(None);
            parsed.set_fragment(None);
            parsed.to_string()
        }
        Err(_) => "<invalid-url>".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn openai(endpoint: Option<&str>, key_env: &str) -> SummaryProviderConfig {
        SummaryProviderConfig::OpenAi {
            model: "gpt-4o-mini".into(),
            endpoint: endpoint.map(Into::into),
            api_key_env: key_env.into(),
            max_output_tokens: Some(1024),
        }
    }

    fn lookup_by_name() -> kimmy_egress::Lookup {
        std::sync::Arc::new(|host: &str| {
            let addr = if host == "inward.example" { "10.0.0.5" } else { "93.184.216.34" };
            Ok(vec![addr.parse().unwrap()])
        })
    }

    #[test]
    fn node_secrets_are_always_refused() {
        let p = SummaryPolicy::default();
        for var in [
            "KIMMY_JWT_SECRET",
            "KIMMY_CLUSTER_SECRET",
            "KIMMY_ROOT_PASSWORD",
            "KIMMY_JWT_PREVIOUS_SECRET",
        ] {
            let err = p.check_key_env(var).unwrap_err();
            assert!(matches!(err, PolicyError::DeniedKeyEnv { .. }), "{var}: {err:?}");
            assert!(err.to_string().contains(var));
        }

        for bad in ["KIMMY_JWT_SECRET", "KIMMY_*", "KIM*", "K*", "KIMMY_PROVIDE*"] {
            let err = SummaryPolicy::new(vec![bad.into()], Vec::new(), false, BTreeMap::new())
                .unwrap_err();
            assert!(err.contains("summary.provider.allowed_key_env"), "{bad}: {err}");
        }

        for ok in ["KIMMY_PROVIDER_*", "KIMMY_PROVIDER_OPENAI", "OPENAI_API_KEY"] {
            SummaryPolicy::new(vec![ok.into()], Vec::new(), false, BTreeMap::new()).unwrap();
        }
    }

    #[test]
    fn default_allowlist_and_unlisted_env_behave_as_documented() {
        let p = SummaryPolicy::default();
        for var in [
            "OPENAI_API_KEY",
            "ANTHROPIC_API_KEY",
            "DEEPINFRA_API_KEY",
            "OPENROUTER_API_KEY",
            "KIMMY_PROVIDER_CUSTOM",
        ] {
            p.check_key_env(var).unwrap();
        }
        let err = p.check_key_env("RANDOM_SECRET").unwrap_err();
        assert!(matches!(err, PolicyError::UnlistedKeyEnv { .. }));
        assert!(err.to_string().contains("summary.provider.allowed_key_env"));
    }

    #[tokio::test]
    async fn configure_checks_egress_lock_and_profiles() {
        let mut profiles = BTreeMap::new();
        profiles.insert(
            "corp".to_string(),
            openai(Some("https://93.184.216.34/v1"), "KIMMY_PROVIDER_CORP"),
        );

        let unlocked =
            SummaryPolicy::new(default_allowed_key_env(), Vec::new(), false, profiles.clone())
                .unwrap()
                .with_egress_lookup(lookup_by_name());

        unlocked.check_configure(&openai(None, "OPENAI_API_KEY")).await.unwrap();
        let err = unlocked
            .check_configure(&openai(Some("https://inward.example/v1"), "OPENAI_API_KEY"))
            .await
            .unwrap_err();
        assert!(matches!(err, PolicyError::Endpoint(_)));
        assert!(err.to_string().contains("summary.provider.allowed_hosts"));

        let locked = SummaryPolicy::new(default_allowed_key_env(), Vec::new(), true, profiles)
            .unwrap()
            .with_egress_lookup(lookup_by_name());

        let err = locked.check_configure(&openai(None, "OPENAI_API_KEY")).await.unwrap_err();
        assert!(matches!(err, PolicyError::Locked { kind: "openai" }));
        locked
            .check_configure(&SummaryProviderConfig::Profile { name: "corp".into() })
            .await
            .unwrap();
        let err = locked
            .check_configure(&SummaryProviderConfig::Profile { name: "missing".into() })
            .await
            .unwrap_err();
        assert!(matches!(err, PolicyError::UnknownProfile { .. }));
    }

    #[test]
    fn audit_redaction_strips_credentials_and_query_strings() {
        let cfg = openai(
            Some("https://user:supersecret@api.example.com/v1?api-key=leak#frag"),
            "OPENAI_API_KEY",
        );
        let redacted = SummaryPolicy::redact_for_audit(&cfg);
        let endpoint = redacted["endpoint"].as_str().unwrap();
        assert_eq!(endpoint, "https://api.example.com/v1");
        assert!(!endpoint.contains("supersecret"));
        assert!(!endpoint.contains("leak"));
    }
}
