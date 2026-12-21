//! Outbound LLM summary providers and deterministic test provider (ADR-290).

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use kimmy_core::SummaryProviderConfig;
use kimmy_egress::{CheckedResolver, EgressPolicy};
use kimmy_task::Shutdown;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::error::{MAX_RETRY_AFTER, Result, SummaryError, TransportKind};
use crate::policy::{PolicyError, SummaryPolicy};

/// Connection establishment timeout (DNS + TCP + TLS).
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Total timeout bounding one HTTP provider attempt, connect and DNS included.
///
/// Must match `kimmy_cluster::yielding::tied::SUMMARY_ATTEMPT_TIMEOUT` (ADR-213).
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const _: () = {
    assert!(
        REQUEST_TIMEOUT.as_millis()
            == kimmy_cluster::yielding::tied::SUMMARY_ATTEMPT_TIMEOUT.as_millis()
    );
};

/// Idle connection pool timeout, shorter than typical LB idle cutoffs.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum error response body bytes retained in error diagnostics.
const MAX_ERROR_BODY_BYTES: usize = 512;

/// Hard upper bound on a single HTTP response body from an LLM provider (8 MiB), preventing a
/// misbehaving or malicious endpoint from exhausting worker memory.
pub const MAX_RESPONSE_BODY_BYTES: usize = 8 * 1024 * 1024;

/// One chat message sent to a summary LLM provider.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self { role: "system".to_string(), content: content.into() }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self { role: "user".to_string(), content: content.into() }
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self { role: "assistant".to_string(), content: content.into() }
    }
}

/// Provider-agnostic chat completion request.
#[derive(Clone, Debug)]
pub struct CompletionRequest {
    pub messages: Vec<ChatMessage>,
    /// Optional pure JSON Schema (never Extended JSON) for structured `response_format`.
    pub output_schema: Option<serde_json::Value>,
    pub max_output_tokens: Option<u32>,
}

/// Token accounting reported by the provider.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

/// Successful non-empty completion returned by a [`SummaryProvider`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionResponse {
    pub content: String,
    pub usage: TokenUsage,
}

/// Outbound LLM chat-completion provider abstraction.
#[async_trait]
pub trait SummaryProvider: Send + Sync {
    async fn complete(
        &self,
        request: &CompletionRequest,
        shutdown: &Shutdown,
    ) -> Result<CompletionResponse>;

    fn name(&self) -> &'static str;
}

/// Resolve an OpenAI-compatible base URL into its `/chat/completions` endpoint.
pub fn openai_chat_url(base: &str) -> String {
    let (without_query, query) = match base.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (base, None),
    };
    let trimmed = without_query.trim_end_matches('/');
    if trimmed.ends_with("/chat/completions") {
        return base.to_string();
    }
    let has_path =
        reqwest::Url::parse(trimmed).ok().is_some_and(|u| !u.path().is_empty() && u.path() != "/");
    let suffix = if has_path { "/chat/completions" } else { "/v1/chat/completions" };
    match query {
        Some(q) => format!("{trimmed}{suffix}?{q}"),
        None => format!("{trimmed}{suffix}"),
    }
}

fn build_http_client(egress: &EgressPolicy) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(CONNECT_TIMEOUT)
        .timeout(REQUEST_TIMEOUT)
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .tcp_keepalive(Duration::from_secs(30))
        .user_agent(concat!("kimmyd/", env!("CARGO_PKG_VERSION")))
        .redirect(reqwest::redirect::Policy::none())
        .dns_resolver(Arc::new(CheckedResolver::new(egress.clone())))
        .build()
        .expect("HTTP client")
}

fn describe_reqwest_error(e: &reqwest::Error) -> (TransportKind, String) {
    let kind = if e.is_connect() {
        TransportKind::Connect
    } else if e.is_timeout() {
        TransportKind::Timeout
    } else if e.is_request() || e.is_body() || e.is_decode() {
        TransportKind::Reset
    } else {
        TransportKind::Other
    };
    let mut detail = e.to_string();
    let mut source = std::error::Error::source(e);
    while let Some(cause) = source {
        detail.push_str(": ");
        detail.push_str(&cause.to_string());
        source = cause.source();
    }
    (kind, detail)
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let raw = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?.trim();
    let secs: u64 = raw.parse().ok()?;
    Some(Duration::from_secs(secs).min(MAX_RETRY_AFTER))
}

fn map_policy_error(e: PolicyError, provider: &'static str) -> SummaryError {
    match e {
        PolicyError::UnknownProfile { name } => SummaryError::UnknownProfile { name },
        PolicyError::Endpoint(err) if err.is_lookups_busy() => {
            SummaryError::ResolverBusy { provider, detail: err.to_string() }
        }
        err if err.is_unresolvable() => SummaryError::Transport {
            provider,
            kind: TransportKind::Connect,
            detail: err.to_string(),
        },
        err => SummaryError::PolicyRefused(err.to_string()),
    }
}

/// OpenAI-compatible `/v1/chat/completions` provider backed by `reqwest` + `kimmy-egress`.
pub struct OpenAiChatProvider {
    url: String,
    model: String,
    api_key: String,
    default_max_output_tokens: Option<u32>,
    http: reqwest::Client,
    egress: EgressPolicy,
}

impl OpenAiChatProvider {
    /// Construct an OpenAI-compatible provider with an explicit API key (useful for tests or
    /// callers that already resolved the secret).
    pub fn with_api_key(
        endpoint: &str,
        model: String,
        api_key: String,
        default_max_output_tokens: Option<u32>,
        egress: EgressPolicy,
    ) -> Self {
        let http = build_http_client(&egress);
        Self {
            url: openai_chat_url(endpoint),
            model,
            api_key,
            default_max_output_tokens,
            http,
            egress,
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    async fn check_destination(&self, shutdown: &Shutdown) -> Result<()> {
        if shutdown.has_begun() {
            return Err(SummaryError::Cancelled);
        }
        let check = tokio::time::timeout(CONNECT_TIMEOUT, self.egress.check_async(&self.url));
        let outcome = tokio::select! {
            biased;
            _ = shutdown.wait_begun() => return Err(SummaryError::Cancelled),
            res = check => res,
        };
        match outcome {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(map_policy_error(PolicyError::Endpoint(e), self.name())),
            Err(_) => Err(SummaryError::Transport {
                provider: self.name(),
                kind: TransportKind::Timeout,
                detail: format!("DNS resolution timed out after {}s", CONNECT_TIMEOUT.as_secs()),
            }),
        }
    }
}

#[async_trait]
impl SummaryProvider for OpenAiChatProvider {
    async fn complete(
        &self,
        request: &CompletionRequest,
        shutdown: &Shutdown,
    ) -> Result<CompletionResponse> {
        if shutdown.has_begun() {
            return Err(SummaryError::Cancelled);
        }
        self.check_destination(shutdown).await?;

        let mut payload = serde_json::Map::new();
        payload.insert("model".into(), serde_json::Value::String(self.model.clone()));
        payload.insert("temperature".into(), serde_json::json!(0));
        if let Some(max_tokens) = request.max_output_tokens.or(self.default_max_output_tokens) {
            payload.insert("max_tokens".into(), serde_json::json!(max_tokens));
        }
        payload.insert(
            "messages".into(),
            serde_json::to_value(&request.messages).map_err(|e| {
                SummaryError::MalformedResponse {
                    provider: self.name(),
                    detail: format!("failed to serialize chat messages: {e}"),
                }
            })?,
        );
        if let Some(schema) = &request.output_schema {
            payload.insert(
                "response_format".into(),
                serde_json::json!({
                    "type": "json_schema",
                    "json_schema": {
                        "name": "summary",
                        "strict": false,
                        "schema": schema,
                    }
                }),
            );
        }

        let send_fut = self
            .http
            .post(&self.url)
            .bearer_auth(&self.api_key)
            .json(&serde_json::Value::Object(payload))
            .send();

        let response = tokio::select! {
            biased;
            _ = shutdown.wait_begun() => return Err(SummaryError::Cancelled),
            res = send_fut => res,
        }
        .map_err(|e| {
            let (kind, detail) = describe_reqwest_error(&e);
            SummaryError::Transport { provider: self.name(), kind, detail }
        })?;

        let status = response.status();
        let retry_after = parse_retry_after(response.headers());
        let body_text = read_bounded_body(
            response,
            if status.is_success() { MAX_RESPONSE_BODY_BYTES } else { MAX_ERROR_BODY_BYTES },
            status.is_success(),
            self.name(),
            shutdown,
        )
        .await?;

        if !status.is_success() {
            return Err(SummaryError::ProviderRejected {
                provider: self.name(),
                status: status.as_u16(),
                detail: body_text,
                retry_after,
            });
        }

        let parsed: serde_json::Value =
            serde_json::from_str(&body_text).map_err(|e| SummaryError::MalformedResponse {
                provider: self.name(),
                detail: format!("response body is not valid JSON: {e}"),
            })?;

        let content = parsed
            .pointer("/choices/0/message/content")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| SummaryError::MalformedResponse {
                provider: self.name(),
                detail: "response JSON missing string choices[0].message.content".into(),
            })?;

        if content.trim().is_empty() {
            return Err(SummaryError::EmptyResponse { provider: self.name() });
        }

        let input_tokens = parsed
            .pointer("/usage/prompt_tokens")
            .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)))
            .unwrap_or(0);
        let output_tokens = parsed
            .pointer("/usage/completion_tokens")
            .and_then(|v| v.as_u64().or_else(|| v.as_f64().map(|f| f as u64)))
            .unwrap_or(0);

        Ok(CompletionResponse {
            content: content.to_string(),
            usage: TokenUsage { input_tokens, output_tokens },
        })
    }

    fn name(&self) -> &'static str {
        "openai"
    }
}

/// Resolve and construct a concrete [`SummaryProvider`] under `policy`.
///
/// Enforces `endpoints_locked`, key-env allowlist/denylist, and endpoint policy before reading
/// any environment variable so a denied variable or inline endpoint under lock is never used,
/// even if the configuration arrived via replication from a member with a looser policy.
pub fn build_provider(
    config: &SummaryProviderConfig,
    policy: &SummaryPolicy,
) -> Result<Arc<dyn SummaryProvider>> {
    if policy.locked() && !matches!(config, SummaryProviderConfig::Profile { .. }) {
        return Err(map_policy_error(PolicyError::Locked { kind: config.name() }, config.name()));
    }
    let resolved = policy.resolve(config).map_err(|e| map_policy_error(e, config.name()))?;
    policy.check_provider(resolved).map_err(|e| map_policy_error(e, resolved.name()))?;

    match resolved {
        SummaryProviderConfig::OpenAi { model, endpoint, api_key_env, max_output_tokens } => {
            let api_key = std::env::var(api_key_env)
                .ok()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| SummaryError::MissingApiKey { var: api_key_env.clone() })?;
            let url = endpoint.as_deref().unwrap_or(kimmy_core::summary_meta::OPENAI_ENDPOINT);
            Ok(Arc::new(OpenAiChatProvider::with_api_key(
                url,
                model.clone(),
                api_key,
                *max_output_tokens,
                policy.egress().clone(),
            )))
        }
        SummaryProviderConfig::Profile { name } => {
            Err(SummaryError::UnknownProfile { name: name.clone() })
        }
    }
}

async fn read_bounded_body(
    mut response: reqwest::Response,
    limit: usize,
    fail_on_overflow: bool,
    provider: &'static str,
    shutdown: &Shutdown,
) -> Result<String> {
    let mut buf = Vec::new();
    let mut truncated = false;
    loop {
        let next = tokio::select! {
            biased;
            _ = shutdown.wait_begun() => return Err(SummaryError::Cancelled),
            chunk = response.chunk() => chunk,
        }
        .map_err(|e| {
            let (kind, detail) = describe_reqwest_error(&e);
            SummaryError::Transport { provider, kind, detail }
        })?;
        let Some(chunk) = next else {
            break;
        };
        if buf.len().saturating_add(chunk.len()) > limit {
            if fail_on_overflow {
                return Err(SummaryError::MalformedResponse {
                    provider,
                    detail: format!("response body exceeded maximum size of {limit} bytes"),
                });
            }
            let remaining = limit.saturating_sub(buf.len());
            buf.extend_from_slice(&chunk[..remaining]);
            truncated = true;
            break;
        }
        buf.extend_from_slice(&chunk);
    }
    let mut text = String::from_utf8_lossy(&buf).into_owned();
    if truncated {
        text.push_str("...");
    }
    Ok(text)
}

/// Custom handler callback for [`FakeSummaryProvider`].
pub type FakeHandler = Arc<dyn Fn(&CompletionRequest) -> Result<CompletionResponse> + Send + Sync>;

/// Deterministic test provider supporting scripted responses, fault injection, latency/cancellation
/// simulation, and call inspection.
#[derive(Clone, Default)]
pub struct FakeSummaryProvider {
    inner: Arc<FakeInner>,
}

#[derive(Default)]
struct FakeInner {
    calls: Mutex<Vec<CompletionRequest>>,
    scripted: Mutex<VecDeque<Result<CompletionResponse>>>,
    handler: Mutex<Option<FakeHandler>>,
    delay: Mutex<Option<Duration>>,
    default_usage: Mutex<TokenUsage>,
    call_started: Notify,
    release_gate: Mutex<Option<Arc<Notify>>>,
}

impl FakeSummaryProvider {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue a specific completion result for the next call.
    pub fn push_result(&self, result: Result<CompletionResponse>) {
        self.inner.scripted.lock().push_back(result);
    }

    /// Enqueue a successful text or JSON completion with default usage.
    pub fn push_content(&self, content: impl Into<String>) {
        let usage = *self.inner.default_usage.lock();
        self.push_result(Ok(CompletionResponse { content: content.into(), usage }));
    }

    /// Enqueue a failure result for the next call.
    pub fn push_error(&self, err: SummaryError) {
        self.push_result(Err(err));
    }

    /// Install a dynamic handler invoked when no scripted responses remain.
    pub fn set_handler(&self, handler: FakeHandler) {
        *self.inner.handler.lock() = Some(handler);
    }

    /// Simulate provider latency (respecting [`Shutdown::wait_begun`] cancellation).
    pub fn set_delay(&self, delay: Option<Duration>) {
        *self.inner.delay.lock() = delay;
    }

    /// Configure default token usage reported on generated completions.
    pub fn set_default_usage(&self, usage: TokenUsage) {
        *self.inner.default_usage.lock() = usage;
    }

    /// Pause every call after recording it until the returned [`Notify`] is notified (or shutdown
    /// begins), enabling deterministic mid-call race and cancellation tests.
    pub fn block_calls(&self) -> Arc<Notify> {
        let gate = Arc::new(Notify::new());
        *self.inner.release_gate.lock() = Some(Arc::clone(&gate));
        gate
    }

    /// Remove any active call blocker.
    pub fn unblock_calls(&self) {
        if let Some(gate) = self.inner.release_gate.lock().take() {
            gate.notify_waiters();
        }
    }

    /// Wait until at least one new call has entered `complete`.
    pub async fn wait_call_started(&self) {
        self.inner.call_started.notified().await;
    }

    /// All [`CompletionRequest`]s observed so far in invocation order.
    pub fn calls(&self) -> Vec<CompletionRequest> {
        self.inner.calls.lock().clone()
    }

    /// Total number of calls received so far.
    pub fn call_count(&self) -> usize {
        self.inner.calls.lock().len()
    }
}

#[async_trait]
impl SummaryProvider for FakeSummaryProvider {
    async fn complete(
        &self,
        request: &CompletionRequest,
        shutdown: &Shutdown,
    ) -> Result<CompletionResponse> {
        if shutdown.has_begun() {
            return Err(SummaryError::Cancelled);
        }
        self.inner.calls.lock().push(request.clone());
        self.inner.call_started.notify_waiters();

        let gate = self.inner.release_gate.lock().clone();
        if let Some(gate) = gate {
            tokio::select! {
                biased;
                _ = shutdown.wait_begun() => return Err(SummaryError::Cancelled),
                _ = gate.notified() => {}
            }
        }

        let delay = *self.inner.delay.lock();
        if let Some(d) = delay {
            tokio::select! {
                biased;
                _ = shutdown.wait_begun() => return Err(SummaryError::Cancelled),
                _ = tokio::time::sleep(d) => {}
            }
        }

        if shutdown.has_begun() {
            return Err(SummaryError::Cancelled);
        }

        if let Some(scripted) = self.inner.scripted.lock().pop_front() {
            return match scripted {
                Ok(resp) if resp.content.trim().is_empty() => {
                    Err(SummaryError::EmptyResponse { provider: self.name() })
                }
                other => other,
            };
        }

        let handler = self.inner.handler.lock().clone();
        if let Some(h) = handler {
            return match h(request) {
                Ok(resp) if resp.content.trim().is_empty() => {
                    Err(SummaryError::EmptyResponse { provider: self.name() })
                }
                other => other,
            };
        }

        let usage = *self.inner.default_usage.lock();
        let user_text = request
            .messages
            .iter()
            .rev()
            .find(|m| m.role == "user")
            .map(|m| m.content.as_str())
            .unwrap_or("");
        let preview: String = user_text.chars().take(120).collect();
        let content = if request.output_schema.is_some() {
            serde_json::json!({ "summary": format!("summary: {preview}") }).to_string()
        } else {
            format!("summary: {preview}")
        };
        Ok(CompletionResponse { content, usage })
    }

    fn name(&self) -> &'static str {
        "fake"
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    fn loopback_egress() -> EgressPolicy {
        EgressPolicy::new(crate::policy::PROVIDER_EGRESS, vec!["127.0.0.1".into()])
    }

    #[test]
    fn openai_chat_url_handles_bare_host_v1_prefix_and_verbatim_path() {
        assert_eq!(
            openai_chat_url("https://api.openai.com/v1"),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            openai_chat_url("https://api.openai.com"),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            openai_chat_url("https://api.deepinfra.com/v1/openai/"),
            "https://api.deepinfra.com/v1/openai/chat/completions"
        );
        assert_eq!(
            openai_chat_url(
                "https://azure.example/openai/deployments/m/chat/completions?api-version=2024-06-01"
            ),
            "https://azure.example/openai/deployments/m/chat/completions?api-version=2024-06-01"
        );
    }

    async fn spawn_mock_server(
        status_line: &'static str,
        extra_headers: &'static str,
        body: String,
        delay: Option<Duration>,
    ) -> (String, tokio::sync::oneshot::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = vec![0u8; 16 * 1024];
            let mut total = 0usize;
            // Read until headers + Content-Length body arrive.
            let mut content_len: Option<usize> = None;
            let mut header_end: Option<usize> = None;
            loop {
                let n = match sock.read(&mut buf[total..]).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                total += n;
                if header_end.is_none()
                    && let Some(pos) = buf[..total].windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                    for line in hdr.lines() {
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().ok();
                        }
                    }
                }
                if let (Some(he), Some(cl)) = (header_end, content_len)
                    && total >= he + cl
                {
                    break;
                }
                if total == buf.len() {
                    buf.resize(buf.len() * 2, 0);
                }
            }
            let _ = tx.send(String::from_utf8_lossy(&buf[..total]).to_string());
            if let Some(d) = delay {
                tokio::time::sleep(d).await;
            }
            let resp = format!(
                "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n{extra_headers}Connection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        });
        (format!("http://{addr}/v1"), rx)
    }

    #[tokio::test]
    async fn openai_provider_sends_plain_json_schema_auth_and_parses_usage() {
        let resp_body = serde_json::json!({
            "choices": [{
                "message": { "role": "assistant", "content": "{\"headline\":\"Done\"}" }
            }],
            "usage": { "prompt_tokens": 111, "completion_tokens": 22 }
        })
        .to_string();
        let (endpoint, captured_rx) = spawn_mock_server("200 OK", "", resp_body, None).await;

        let provider = OpenAiChatProvider::with_api_key(
            &endpoint,
            "gpt-4o-mini".into(),
            "test-secret-key".into(),
            Some(512),
            loopback_egress(),
        );
        let req = CompletionRequest {
            messages: vec![ChatMessage::system("sys"), ChatMessage::user("hello")],
            output_schema: Some(serde_json::json!({
                "type": "object",
                "properties": {
                    "headline": { "type": "string", "maxLength": 100 }
                },
                "required": ["headline"]
            })),
            max_output_tokens: None,
        };
        let shutdown = Shutdown::new();
        let out = provider.complete(&req, &shutdown).await.unwrap();
        assert_eq!(out.content, "{\"headline\":\"Done\"}");
        assert_eq!(out.usage, TokenUsage { input_tokens: 111, output_tokens: 22 });

        let raw_http = captured_rx.await.unwrap();
        assert!(raw_http.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
        assert!(raw_http.to_ascii_lowercase().contains("authorization: bearer test-secret-key"));
        let (_, json_body) = raw_http.split_once("\r\n\r\n").unwrap();
        assert!(!json_body.contains("$numberInt"), "must send plain JSON, not Extended JSON");
        let parsed: serde_json::Value = serde_json::from_str(json_body).unwrap();
        assert_eq!(parsed["model"], "gpt-4o-mini");
        assert_eq!(parsed["temperature"], 0);
        assert_eq!(parsed["max_tokens"], 512);
        assert_eq!(parsed["response_format"]["type"], "json_schema");
        assert_eq!(
            parsed["response_format"]["json_schema"]["schema"]["properties"]["headline"]["maxLength"],
            100
        );
    }

    #[tokio::test]
    async fn openai_provider_classifies_http_errors_and_empty_responses() {
        let shutdown = Shutdown::new();
        let req = CompletionRequest {
            messages: vec![ChatMessage::user("hi")],
            output_schema: None,
            max_output_tokens: None,
        };

        // 429 with Retry-After -> Retryable
        let (ep, _) = spawn_mock_server(
            "429 Too Many Requests",
            "Retry-After: 42\r\n",
            r#"{"error":"rate limit"}"#.into(),
            None,
        )
        .await;
        let p =
            OpenAiChatProvider::with_api_key(&ep, "m".into(), "k".into(), None, loopback_egress());
        let err = p.complete(&req, &shutdown).await.unwrap_err();
        assert!(err.is_retryable());
        assert_eq!(err.retry_after(), Some(Duration::from_secs(42)));

        // 503 -> Retryable
        let (ep, _) = spawn_mock_server("503 Service Unavailable", "", "down".into(), None).await;
        let p =
            OpenAiChatProvider::with_api_key(&ep, "m".into(), "k".into(), None, loopback_egress());
        assert!(p.complete(&req, &shutdown).await.unwrap_err().is_retryable());

        // 400 and 401 -> Permanent
        for status_line in ["400 Bad Request", "401 Unauthorized"] {
            let (ep, _) = spawn_mock_server(status_line, "", "bad".into(), None).await;
            let p = OpenAiChatProvider::with_api_key(
                &ep,
                "m".into(),
                "k".into(),
                None,
                loopback_egress(),
            );
            assert!(p.complete(&req, &shutdown).await.unwrap_err().is_permanent());
        }

        // Empty / whitespace content -> Permanent EmptyResponse
        let empty_body = serde_json::json!({
            "choices": [{ "message": { "role": "assistant", "content": "   \n\t " } }]
        })
        .to_string();
        let (ep, _) = spawn_mock_server("200 OK", "", empty_body, None).await;
        let p =
            OpenAiChatProvider::with_api_key(&ep, "m".into(), "k".into(), None, loopback_egress());
        let err = p.complete(&req, &shutdown).await.unwrap_err();
        assert!(matches!(err, SummaryError::EmptyResponse { .. }));
        assert!(err.is_permanent());
    }

    #[tokio::test]
    async fn openai_provider_cancels_promptly_on_shutdown() {
        let (ep, _) = spawn_mock_server(
            "200 OK",
            "",
            r#"{"choices":[{"message":{"content":"late"}}]}"#.into(),
            Some(Duration::from_secs(30)),
        )
        .await;
        let p =
            OpenAiChatProvider::with_api_key(&ep, "m".into(), "k".into(), None, loopback_egress());
        let shutdown = Shutdown::new();
        let req = CompletionRequest {
            messages: vec![ChatMessage::user("hi")],
            output_schema: None,
            max_output_tokens: None,
        };

        let trigger = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            trigger.begin();
        });

        let start = std::time::Instant::now();
        let err = p.complete(&req, &shutdown).await.unwrap_err();
        assert!(matches!(err, SummaryError::Cancelled));
        assert!(start.elapsed() < Duration::from_secs(2), "must cancel promptly");
    }

    #[tokio::test]
    async fn openai_provider_rejects_oversized_response_body() {
        let oversized = "x".repeat(MAX_RESPONSE_BODY_BYTES + 1024);
        let (ep, _) = spawn_mock_server("200 OK", "", oversized, None).await;
        let p =
            OpenAiChatProvider::with_api_key(&ep, "m".into(), "k".into(), None, loopback_egress());
        let req = CompletionRequest {
            messages: vec![ChatMessage::user("hi")],
            output_schema: None,
            max_output_tokens: None,
        };
        let err = p.complete(&req, &Shutdown::new()).await.unwrap_err();
        assert!(matches!(err, SummaryError::MalformedResponse { .. }), "got {err:?}");
        assert!(err.is_permanent());
    }

    #[test]
    fn build_provider_enforces_endpoints_locked_against_inline_configs() {
        let locked = SummaryPolicy::new(
            crate::policy::default_allowed_key_env(),
            Vec::new(),
            true,
            std::collections::BTreeMap::new(),
        )
        .unwrap();
        let inline = SummaryProviderConfig::OpenAi {
            model: "gpt-4o-mini".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: None,
        };
        let err = match build_provider(&inline, &locked) {
            Ok(_) => panic!("locked policy must refuse inline provider config at use time"),
            Err(e) => e,
        };
        assert!(matches!(err, SummaryError::PolicyRefused(_)), "got {err:?}");
        assert!(err.is_permanent());
    }
}
