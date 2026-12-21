//! LLM-maintained summary shadow configuration and status routes (ADR-290).

use axum::Json;
use axum::extract::{Path, State};
use kimmy_auth::Action;
use kimmy_core::{SummaryCompactionConfig, SummaryConfig, SummaryProviderConfig, summary_meta};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::json::{JsonBody, QueryParams, json_to_document};
use crate::state::{Auth, SharedState};

// ---------------------------------------------------------------------------
// Request-body mirrors (ADR-121 & ADR-128)
// ---------------------------------------------------------------------------

/// Request-only mirror of [`SummaryConfig`], refusing unknown fields (ADR-121)
/// and explicit `null` on optional fields (ADR-128) while keeping the stored
/// and replicated `SummaryConfig` untouched.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SummaryConfigInput {
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    group_by: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    order_by: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    fields: Option<Vec<String>>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    instructions: Option<String>,
    #[serde(default, deserialize_with = "crate::json::non_null_field")]
    output_schema: Option<Value>,
    provider: SummaryProviderConfigInput,
    #[serde(default)]
    compaction: SummaryCompactionConfigInput,
}

fn default_openai_key_env() -> String {
    "OPENAI_API_KEY".to_string()
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SummaryProviderConfigInput {
    OpenAi {
        model: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        endpoint: Option<String>,
        #[serde(default = "default_openai_key_env")]
        api_key_env: String,
        #[serde(default, deserialize_with = "crate::json::non_null_field")]
        max_output_tokens: Option<u32>,
    },
    Profile {
        name: String,
    },
}

impl From<SummaryProviderConfigInput> for SummaryProviderConfig {
    fn from(input: SummaryProviderConfigInput) -> Self {
        match input {
            SummaryProviderConfigInput::OpenAi {
                model,
                endpoint,
                api_key_env,
                max_output_tokens,
            } => SummaryProviderConfig::OpenAi { model, endpoint, api_key_env, max_output_tokens },
            SummaryProviderConfigInput::Profile { name } => SummaryProviderConfig::Profile { name },
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SummaryCompactionConfigInput {
    debounce_ms: u64,
    full_recompact_every: u32,
    max_input_chars: usize,
    max_calls_per_minute: u32,
}

impl Default for SummaryCompactionConfigInput {
    fn default() -> Self {
        let d = SummaryCompactionConfig::default();
        Self {
            debounce_ms: d.debounce_ms,
            full_recompact_every: d.full_recompact_every,
            max_input_chars: d.max_input_chars,
            max_calls_per_minute: d.max_calls_per_minute,
        }
    }
}

impl From<SummaryCompactionConfigInput> for SummaryCompactionConfig {
    fn from(input: SummaryCompactionConfigInput) -> Self {
        SummaryCompactionConfig {
            debounce_ms: input.debounce_ms,
            full_recompact_every: input.full_recompact_every,
            max_input_chars: input.max_input_chars,
            max_calls_per_minute: input.max_calls_per_minute,
        }
    }
}

impl SummaryConfigInput {
    fn into_config(self) -> Result<SummaryConfig, ApiError> {
        let output_schema = match self.output_schema {
            Some(v) => Some(json_to_document(&v)?),
            None => None,
        };
        Ok(SummaryConfig {
            group_by: self.group_by,
            order_by: self.order_by,
            fields: self.fields,
            instructions: self.instructions,
            output_schema,
            provider: self.provider.into(),
            compaction: self.compaction.into(),
        })
    }
}

/// Strip embedded URL credentials, query parameters, and fragments from a summary
/// configuration before returning it in HTTP or describe responses, leaving ordinary
/// clean endpoints untouched.
pub(crate) fn redact_summary_config(config: &SummaryConfig) -> SummaryConfig {
    let mut out = config.clone();
    if let SummaryProviderConfig::OpenAi { endpoint: Some(url), .. } = &mut out.provider
        && let Ok(parsed) = reqwest::Url::parse(url)
        && (!parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some())
    {
        *url = kimmy_summary::redact_url(url);
    }
    out
}

// ---------------------------------------------------------------------------
// Configuration handlers
// ---------------------------------------------------------------------------

/// `POST /v1/db/{db}/coll/{coll}/summary` — enable or replace LLM-maintained summaries.
pub async fn configure_summaries(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    JsonBody(body): JsonBody<SummaryConfigInput>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Ddl, &db, Some(&coll))?;
    let config = body.into_config()?;
    config.validate().map_err(ApiError::bad_request)?;
    admit_summary_provider(&state, &config.provider).await?;
    let meta = kimmy_storage::blocking(|| state.engine.configure_summaries(&db, &coll, config))?;
    crate::audit::record_summaries(
        auth.principal(),
        "ConfigureSummaries",
        &db,
        &coll,
        meta.summary.as_ref().map(|s| &s.provider),
    );
    let redacted = meta.summary.as_ref().map(redact_summary_config);
    Ok(Json(json!({
        "collection": meta.name,
        "summary": redacted,
        "shadow": summary_meta::shadow_name(&meta.name),
    })))
}

async fn admit_summary_provider(
    state: &SharedState,
    provider: &SummaryProviderConfig,
) -> Result<(), ApiError> {
    state.summary_policy.check_configure(provider).await.map_err(|e| match &e {
        kimmy_summary::PolicyError::Endpoint(refused) if refused.is_lookups_busy() => {
            ApiError::resolver_busy(refused.to_string())
        }
        _ => ApiError::bad_request(e.to_string()),
    })
}

/// `GET /v1/db/{db}/coll/{coll}/summary` — read the active summary configuration.
pub async fn get_summary_config(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Read, &db, Some(&coll))?;
    let meta = crate::exec::collection(&state, &db, &coll)?;
    let shadow_name = summary_meta::shadow_name(&meta.name);
    let shadow = if meta.summary.is_some()
        || kimmy_storage::blocking(|| state.engine.get_collection(&db, &shadow_name)).is_ok()
    {
        Some(shadow_name)
    } else {
        None
    };
    let redacted = meta.summary.as_ref().map(redact_summary_config);
    Ok(Json(json!({
        "summary": redacted,
        "shadow": shadow,
    })))
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
pub struct DisableSummariesQuery {
    /// Discard the stored `{coll}.__summaries` shadow (and any nested vector shadow)
    /// in addition to removing the configuration.
    drop_summaries: bool,
}

/// `DELETE /v1/db/{db}/coll/{coll}/summary` — disable summaries and optionally drop the shadow.
pub async fn disable_summaries(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
    QueryParams(q): QueryParams<DisableSummariesQuery>,
) -> Result<Json<Value>, ApiError> {
    auth.require(Action::Ddl, &db, Some(&coll))?;
    // Resolved *before* the drop, mirroring `vectors::disable_vectors`: once the summary
    // shadow (and any nested vector shadow) is buried, its id is no longer in the catalog.
    let summary_shadow = summary_meta::shadow_name(&coll);
    let nested_vector_shadow =
        kimmy_storage::blocking(|| state.engine.vector_collection(&db, &summary_shadow))
            .ok()
            .flatten()
            .map(|s| s.id);
    let off = kimmy_storage::blocking(|| {
        state.engine.disable_summaries_reporting(&db, &coll, q.drop_summaries)
    })?;
    if off.dropped_summaries
        && let Some(id) = nested_vector_shadow
    {
        state.vectors.invalidate(id);
    }
    if off.disabled {
        crate::audit::record_summaries(auth.principal(), "DisableSummaries", &db, &coll, None);
    } else if off.dropped_summaries {
        crate::audit::record_summaries(auth.principal(), "DropSummaries", &db, &coll, None);
    }
    Ok(Json(json!({
        "disabled": off.disabled,
        "droppedSummaries": off.dropped_summaries,
    })))
}

// ---------------------------------------------------------------------------
// Status handler (shared with MCP `get_summary_status`)
// ---------------------------------------------------------------------------

/// `GET /v1/db/{db}/coll/{coll}/summary/status` — materialized summary group counts and
/// local ownership / spend-guard state.
pub async fn get_summary_status(
    State(state): State<SharedState>,
    auth: Auth,
    Path((db, coll)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(summary_status(&state, &auth, &db, &coll)?))
}

/// Compute the summary status payload for `(db, coll)`, shared by the HTTP route
/// and the MCP `get_summary_status` tool.
pub fn summary_status(
    state: &SharedState,
    auth: &Auth,
    db: &str,
    coll: &str,
) -> Result<Value, ApiError> {
    auth.require(Action::Read, db, Some(coll))?;
    let meta = crate::exec::collection(state, db, coll)?;
    let enabled = meta.summary.is_some();
    let config_fingerprint = meta.summary.as_ref().map(SummaryConfig::fingerprint_hex);
    let key = format!("{db}/{}", meta.name);
    let owned_by_this_node = enabled && state.summary_owners().owns_summary(&key);
    let majority_blocked = state.summary_majority_blocked();
    let shadow_name = summary_meta::shadow_name(&meta.name);

    let (shadow_exists, total, current, stale, error) = kimmy_storage::blocking(|| {
        let _deadline = crate::limits::deadline_scope();
        let shadow_meta = match state.engine.get_collection(db, &shadow_name) {
            Ok(m) => m,
            Err(kimmy_storage::StorageError::Core(kimmy_core::Error::CollectionNotFound {
                ..
            })) => return Ok((false, 0u64, 0u64, 0u64, 0u64)),
            Err(e) => return Err(e),
        };
        let mut total = 0u64;
        let mut current = 0u64;
        let mut stale = 0u64;
        let mut error = 0u64;
        state.engine.for_each_doc(&shadow_meta, kimmy_storage::WalkScope::Request, |_, doc| {
            total += 1;
            match doc.get_str("status").ok() {
                Some("current") => current += 1,
                Some("stale") => stale += 1,
                Some("error") => error += 1,
                _ => {}
            }
            Ok(true)
        })?;
        Ok((true, total, current, stale, error))
    })?;

    Ok(json!({
        "enabled": enabled,
        "shadow": shadow_exists.then_some(shadow_name),
        "configFingerprint": config_fingerprint,
        "ownedByThisNode": owned_by_this_node,
        "majorityBlocked": majority_blocked,
        "groups": {
            "total": total,
            "current": current,
            "stale": stale,
            "error": error,
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn summary_config_input_rejects_unknown_fields_and_explicit_nulls() {
        let bad_unknown = json!({
            "provider": { "kind": "profile", "name": "corp" },
            "bogus": 1
        });
        assert!(serde_json::from_value::<SummaryConfigInput>(bad_unknown).is_err());

        let bad_null = json!({
            "group_by": null,
            "provider": { "kind": "profile", "name": "corp" }
        });
        assert!(serde_json::from_value::<SummaryConfigInput>(bad_null).is_err());

        let ok = json!({
            "group_by": "conversation_id",
            "provider": { "kind": "profile", "name": "corp" }
        });
        let parsed: SummaryConfigInput = serde_json::from_value(ok).unwrap();
        let cfg = parsed.into_config().unwrap();
        assert_eq!(cfg.group_by.as_deref(), Some("conversation_id"));
    }

    #[test]
    fn redact_summary_config_preserves_clean_urls_and_strips_credentials_and_query() {
        let clean = SummaryConfig {
            group_by: None,
            order_by: None,
            fields: None,
            instructions: None,
            output_schema: None,
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: Some("https://api.openai.com/v1".into()),
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: None,
            },
            compaction: SummaryCompactionConfig::default(),
        };
        assert_eq!(redact_summary_config(&clean), clean);

        let leaky = SummaryConfig {
            provider: SummaryProviderConfig::OpenAi {
                model: "gpt-4o-mini".into(),
                endpoint: Some("https://user:secret@api.example.com/v1?api_key=leak#frag".into()),
                api_key_env: "OPENAI_API_KEY".into(),
                max_output_tokens: None,
            },
            ..clean
        };
        let redacted = redact_summary_config(&leaky);
        assert_eq!(redacted.provider.endpoint(), Some("https://api.example.com/v1"));
    }
}
