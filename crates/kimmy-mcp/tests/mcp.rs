//! End-to-end MCP tests.
//!
//! These drive the real merged router over a real socket and speak JSON-RPC,
//! because the thing worth testing is not that a Rust function returns an
//! error — it is that the *transport* refuses an unauthenticated caller and
//! that a tool invoked over the wire runs as the token that invoked it.
//!
//! The authorization tests are the load-bearing ones. M3's whole premise is
//! that an MCP tool cannot be more permissive than the REST route beside it, and
//! a premise nothing checks is a premise that decays.

use std::sync::Arc;

use kimmy_auth::{Action, Grant, TokenIssuer, UserStore};
use kimmy_storage::Engine;
use serde_json::{Value, json};

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";

struct Server {
    base: String,
    tokens: TokenIssuer,
    engine: Arc<Engine>,
    state: kimmy_api::SharedState,
    _dir: tempfile::TempDir,
}

/// The limits a test that is not about the deadline serves under: a deadline an hour
/// long, so a machine under load cannot turn a slow call into a `timeout` result
/// (ADR-266). The tests of the deadline set their own.
fn unhurried() -> kimmy_api::RequestLimits {
    kimmy_api::RequestLimits {
        request_timeout: std::time::Duration::from_secs(3600),
        ..kimmy_api::RequestLimits::default()
    }
}

impl Server {
    async fn start() -> Self {
        Self::start_with(unhurried()).await
    }

    async fn start_with(limits: kimmy_api::RequestLimits) -> Self {
        Self::start_providers(limits, kimmy_vector::ProviderPolicy::default()).await
    }

    /// A server whose embedding providers are governed by `providers`.
    async fn start_providers(
        limits: kimmy_api::RequestLimits,
        providers: kimmy_vector::ProviderPolicy,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        UserStore::open(&engine).unwrap();

        let tokens = TokenIssuer::new(SECRET, 3600).unwrap();
        // No limits: these tests mint tokens directly and never log in, so a
        // limiter would add state without exercising anything.
        let state = kimmy_api::state_with_policies(
            Arc::clone(&engine),
            tokens.clone(),
            false,
            kimmy_api::RateLimits::disabled(),
            kimmy_api::egress::EgressPolicy::public_only(kimmy_api::egress::WEBHOOKS),
            providers,
        )
        .unwrap();
        Self::serve(state, engine, tokens, limits, dir).await
    }

    /// The same node and store, served at `limits`: a second front door for a test that
    /// needs one setup and a different deadline.
    async fn again(&self, limits: kimmy_api::RequestLimits) -> Self {
        let dir = tempfile::tempdir().unwrap();
        Self::serve(
            Arc::clone(&self.state),
            Arc::clone(&self.engine),
            self.tokens.clone(),
            limits,
            dir,
        )
        .await
    }

    async fn serve(
        state: kimmy_api::SharedState,
        engine: Arc<Engine>,
        tokens: TokenIssuer,
        limits: kimmy_api::RequestLimits,
        dir: tempfile::TempDir,
    ) -> Self {
        // Merged exactly as the daemon merges it, so the test exercises the
        // real mounting rather than a convenient stand-in. That faithfulness
        // used to reproduce a defect instead of catching it: both sides said
        // `router(..).merge(..)`, which leaves `/mcp` outside the layer that
        // counts, times, traces and challenges.
        let app = kimmy_api::router_with_limits(
            Arc::clone(&state),
            Some(kimmy_mcp::mcp_router(Arc::clone(&state), Vec::new(), limits)),
            limits,
        );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self { base: format!("http://{addr}"), tokens, engine, state, _dir: dir }
    }

    /// Mint a token directly, so a test can describe the grants it needs
    /// instead of spelling out a login.
    ///
    /// The user is created too, and that is not incidental: since ADR-052 a
    /// token for an account that does not exist is refused, which is the whole
    /// point of the feature. A token minted for an invented principal would be
    /// testing a state no real client can reach.
    fn token(&self, user: &str, grants: Vec<Grant>) -> String {
        let store = kimmy_auth::UserStore::open(&self.engine).unwrap();
        if store.get(&self.engine, user).unwrap().is_none() {
            store.create(&self.engine, user, "harness-password", grants.clone()).unwrap();
        }
        self.tokens.issue(&kimmy_auth::Principal::new(user, grants)).unwrap()
    }

    fn root(&self) -> String {
        self.token("root", vec![Grant::superuser()])
    }

    /// POST one JSON-RPC message to `/mcp`.
    async fn rpc(&self, token: Option<&str>, body: Value) -> (u16, Value) {
        self.rpc_at("/mcp", token, &[], body).await
    }

    /// The same, at a request target and with headers of the test's choosing —
    /// for the tests whose subject is the request line or a header rather than
    /// the message.
    async fn rpc_at(
        &self,
        target: &str,
        token: Option<&str>,
        headers: &[(&str, &str)],
        body: Value,
    ) -> (u16, Value) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").unwrap();
        let payload = body.to_string();

        let mut request = format!(
            "POST {target} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
             Content-Type: application/json\r\n\
             Accept: application/json, text/event-stream\r\n\
             Content-Length: {}\r\n",
            payload.len()
        );
        if let Some(token) = token {
            request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        for (name, value) in headers {
            request.push_str(&format!("{name}: {value}\r\n"));
        }
        request.push_str("\r\n");
        request.push_str(&payload);

        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();

        let (head, rest) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        let status = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        (status, parse_body(head, rest))
    }

    /// The `WWW-Authenticate` header `/mcp` answers a rejected request with.
    ///
    /// Read off the wire rather than through `rpc`, which keeps only the status
    /// and the body — and the header is the whole point here.
    async fn challenge(&self, token: Option<&str>) -> Option<String> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").unwrap();
        let payload = json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}).to_string();
        let mut request = format!(
            "POST /mcp HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
             Content-Type: application/json\r\n\
             Accept: application/json, text/event-stream\r\n\
             Content-Length: {}\r\n",
            payload.len()
        );
        if let Some(token) = token {
            request.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        request.push_str("\r\n");
        request.push_str(&payload);

        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();
        let (head, _) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));

        head.lines()
            .find(|line| line.to_ascii_lowercase().starts_with("www-authenticate:"))
            .map(|line| line.split_once(':').unwrap().1.trim().to_string())
    }

    /// `kimmy_api_refused_total{code}`, scraped off `/metrics`: `[stage_collection, swap_in_progress, clock_ahead]`.
    async fn refused(&self) -> [u64; 3] {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").unwrap();
        let request = format!("GET /metrics HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let page = String::from_utf8_lossy(&raw).into_owned();
        let read = |code: &str| -> u64 {
            let series = format!("kimmy_api_refused_total{{code=\"{code}\"}} ");
            page.lines()
                .find_map(|line| line.strip_prefix(&series))
                .unwrap_or_else(|| panic!("`{series}` is missing from /metrics"))
                .trim()
                .parse()
                .expect("the series reads as a number")
        };
        [read("stage_collection"), read("swap_in_progress"), read("clock_ahead")]
    }

    /// `kimmy_requests_total`, scraped off `/metrics`.
    async fn request_count(&self) -> u64 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let host = self.base.strip_prefix("http://").unwrap();
        let request = format!("GET /metrics HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");

        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8_lossy(&raw).into_owned();

        text.lines()
            .find(|line| line.starts_with("kimmy_requests_total"))
            .and_then(|line| line.split_whitespace().last())
            .and_then(|n| n.parse().ok())
            .expect("kimmy_requests_total is missing from /metrics")
    }

    /// Call a tool, returning the JSON-RPC response.
    async fn call(&self, token: &str, name: &str, arguments: Value) -> Value {
        let (status, body) = self
            .rpc(
                Some(token),
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": { "name": name, "arguments": arguments },
                }),
            )
            .await;
        assert_eq!(status, 200, "tool {name} returned HTTP {status}: {body}");
        body
    }

    /// The structured result of a successful tool call.
    async fn call_ok(&self, token: &str, name: &str, arguments: Value) -> Value {
        let body = self.call(token, name, arguments).await;
        assert!(body["error"].is_null(), "tool {name} failed: {body}");
        body["result"]["structuredContent"].clone()
    }
}

/// Read a response body, transparently unwrapping an SSE frame.
///
/// The server is configured for JSON responses, but it falls back to
/// `text/event-stream` in some cases; a test that only understood one of the
/// two would fail for a reason unrelated to what it was checking.
fn parse_body(head: &str, body: &str) -> Value {
    let body = body.trim();
    if head.to_ascii_lowercase().contains("text/event-stream") {
        for line in body.lines() {
            if let Some(data) = line.strip_prefix("data:")
                && let Ok(value) = serde_json::from_str(data.trim())
            {
                return value;
            }
        }
    }
    serde_json::from_str(body).unwrap_or(Value::Null)
}

fn seed(server: &Server) {
    let meta = server.engine.create_collection("sales", "orders").unwrap();
    for (id, status, total) in [("a", "open", 10i32), ("b", "closed", 20), ("c", "open", 30)] {
        server
            .engine
            .insert(&meta, bson::doc! { "_id": id, "status": status, "total": total })
            .unwrap();
    }
    server.engine.create_collection("sales", "secrets").unwrap();
}

/// A `byo` collection with three vectors stored directly, so search can be
/// driven without an embedding provider or the worker.
///
/// For the query `"red blue"` with vector `[1, 0, 0]`: `x` is the nearest
/// vector and shares no term, `z` is second nearest and shares both, `y` is
/// farthest and shares one — the candidate `min_overlap` gates.
fn seed_vectors(server: &Server) {
    seed_vector_documents(
        server,
        "notes",
        &[
            (bson::doc! { "_id": "x", "text": "green paint" }, [1.0, 0.0, 0.0]),
            (bson::doc! { "_id": "y", "text": "red apple" }, [0.0, 1.0, 0.0]),
            (bson::doc! { "_id": "z", "text": "red blue" }, [0.6, 0.0, 0.8]),
        ],
    );
}

/// A `byo` collection `kb.<coll>` holding `rows`: each document, with a
/// string `_id`, and one chunk of its `text` stored directly with the vector.
fn seed_vector_documents(server: &Server, coll: &str, rows: &[(bson::Document, [f32; 3])]) {
    use kimmy_core::{ChunkConfig, DocId, Metric, ProviderConfig, VectorConfig, VectorRecord};

    let meta = server.engine.create_collection("kb", coll).unwrap();
    server
        .engine
        .configure_vectors(
            "kb",
            coll,
            VectorConfig {
                fields: vec!["text".into()],
                provider: ProviderConfig::Byo {},
                dim: 3,
                metric: Metric::Cosine,
                chunk: ChunkConfig::default(),
                document_prefix: None,
                query_prefix: None,
            },
        )
        .unwrap();
    let shadow = server.engine.vector_collection("kb", coll).unwrap().unwrap();
    for (doc, vector) in rows {
        let text = doc.get_str("text").unwrap();
        server.engine.insert(&meta, doc.clone()).unwrap();
        let source = DocId::String(doc.get_str("_id").unwrap().to_string());
        let stamp = server.engine.document_stamp(&meta, &source).unwrap().unwrap();
        let record = VectorRecord {
            source: source.clone(),
            chunk: 0,
            source_hlc: stamp.hlc,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: stamp.hlc,
            source_oldest: None,
            vector: vector.to_vec(),
            text: text.to_string(),
            config: None,
            text_fp: None,
        };
        server.engine.put_vectors(&shadow, &source, &[record]).unwrap();
    }
}

// ---------------------------------------------------------------------------
// The transport
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mcp_requires_a_token() {
    // The rejection must come from the transport, before any tool runs — a
    // surface where each tool has to remember to check is one where a new tool
    // eventually forgets.
    let server = Server::start().await;
    let (status, _) = server.rpc(None, json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    assert_eq!(status, 401);

    let (status, _) = server
        .rpc(Some("not-a-token"), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        .await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn a_rejected_mcp_request_says_where_to_authenticate() {
    // RFC 6750 §3, and the reason RFC 9728 exists at all: an MCP client holding
    // no credentials has no other way to discover its authorization server, so
    // a bare 401 leaves it needing to be configured by hand.
    //
    // This is a mounting test as much as a header test. `/mcp` is merged into
    // the same router as the REST API, and a router merged *after* the
    // challenge layer keeps its own empty middleware stack — which is exactly
    // how this regressed, silently, while every REST route stayed correct.
    let server = Server::start().await;

    let missing = server.challenge(None).await;
    let challenge = missing.expect("a 401 from /mcp must carry WWW-Authenticate");
    assert!(challenge.starts_with("Bearer"), "not a bearer challenge: {challenge}");
    // No `error` code when the request offered no credentials (RFC 6750 §3.1).
    assert!(
        !challenge.contains("error="),
        "a request with no credentials is not an error: {challenge}"
    );

    let rejected = server.challenge(Some("not-a-token")).await;
    let challenge = rejected.expect("a rejected token must also carry WWW-Authenticate");
    assert!(
        challenge.contains(r#"error="invalid_token""#),
        "a bad token is invalid_token: {challenge}"
    );
}

/// The REST table refuses a query string on a route that reads none
/// (ADR-124). `/mcp` is merged beside that table, not into it, and MCP is a
/// transport with query semantics of its own — so a query string here is
/// rmcp's to judge, and it answers the request as though there were none.
#[tokio::test]
async fn a_query_string_on_mcp_is_not_refused_by_the_rest_tables_guard() {
    let server = Server::start().await;
    let root = server.root();
    let (status, body) = server
        .rpc_at(
            "/mcp?zz=1",
            Some(&root),
            &[],
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["result"]["tools"].is_array(), "{body}");
}

/// `initialize` naming `version`, returning the JSON-RPC result.
async fn initialize(server: &Server, version: &str) -> Value {
    let root = server.root();
    let (status, body) = server
        .rpc(
            Some(&root),
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": version,
                    "capabilities": {},
                    "clientInfo": { "name": "kimmy-mcp-tests", "version": "0" },
                },
            }),
        )
        .await;
    assert_eq!(status, 200, "initialize naming {version} returned HTTP {status}: {body}");
    assert!(body["error"].is_null(), "initialize naming {version} failed: {body}");
    body["result"].clone()
}

/// What `initialize` negotiates, as `mcp.md#protocol-version` states it.
///
/// The version the server answers `initialize` with is decided by rmcp, not by
/// anything here, and a minor bump of it (3.1.4 → 3.2.0) changed that answer
/// for a client naming `2026-07-28` without a test going red. The revisions
/// from `2026-07-28` have no handshake, so a client that still sends one is
/// answered with the newest version that does. Pinned, so the next change to
/// it is a decision someone reads rather than a dependency bump nobody does.
#[tokio::test]
async fn initialize_naming_a_version_without_a_handshake_is_answered_with_the_newest_that_has_one()
{
    let server = Server::start().await;
    let result = initialize(&server, "2026-07-28").await;
    assert_eq!(result["protocolVersion"], "2025-11-25", "{result}");
    assert_eq!(result["serverInfo"]["name"], "kimmydb", "{result}");
    assert_eq!(result["serverInfo"]["version"], env!("CARGO_PKG_VERSION"), "{result}");
}

/// A client naming a version the server speaks gets that version back — the
/// case every client connecting today is in (`mcp.md#protocol-version`).
#[tokio::test]
async fn initialize_naming_a_supported_version_is_answered_with_that_version() {
    let server = Server::start().await;
    for version in ["2025-11-25", "2025-03-26"] {
        let result = initialize(&server, version).await;
        assert_eq!(result["protocolVersion"], version, "{result}");
        assert_eq!(result["serverInfo"]["name"], "kimmydb", "{result}");
        assert_eq!(result["serverInfo"]["version"], env!("CARGO_PKG_VERSION"), "{result}");
    }
}

/// A `2026-07-28` client sends no `initialize`: every request carries its
/// version and capabilities in `_meta`, and over HTTP repeats the version and
/// the method in headers (SEP-2243). That is the path a client takes once it moves, so it
/// has to be served, not just parsed (`mcp.md#protocol-version`).
#[tokio::test]
async fn a_request_carrying_its_protocol_version_in_meta_is_served_without_initialize() {
    let server = Server::start().await;
    seed(&server);
    let root = server.root();
    let meta = json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
    });

    let (status, body) = server
        .rpc_at(
            "/mcp",
            Some(&root),
            &[("MCP-Protocol-Version", "2026-07-28"), ("Mcp-Method", "tools/list")],
            json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"_meta": meta}}),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["error"].is_null(), "{body}");
    assert!(body["result"]["tools"].as_array().is_some_and(|t| !t.is_empty()), "{body}");

    let (status, body) = server
        .rpc_at(
            "/mcp",
            Some(&root),
            &[
                ("MCP-Protocol-Version", "2026-07-28"),
                ("Mcp-Method", "tools/call"),
                ("Mcp-Name", "count"),
            ],
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "_meta": meta,
                    "name": "count",
                    "arguments": { "database": "sales", "collection": "orders" },
                },
            }),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["error"].is_null(), "{body}");
    assert_eq!(body["result"]["structuredContent"]["count"], 3, "{body}");
}

#[tokio::test]
async fn mcp_requests_are_counted_like_every_other_route() {
    // The counting layer is the single instrumentation site, so a route outside
    // it is invisible to `/metrics` and to tracing both. `/mcp` was.
    let server = Server::start().await;
    let token = server.root();

    // `kimmy_requests_total` is one unlabelled counter and a scrape counts
    // itself, so "it went up" would pass whether or not `/mcp` is counted.
    // Calibrate against a scrape-only interval instead, and require exactly one
    // more than that.
    let a = server.request_count().await;
    let b = server.request_count().await;
    let scrape_cost = b - a;

    let (status, _) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    assert_eq!(status, 200);

    let c = server.request_count().await;
    assert_eq!(
        c - b,
        scrape_cost + 1,
        "an MCP request was not counted: scrape alone costs {scrape_cost}, \
         scrape plus one MCP call cost {}",
        c - b
    );
}

#[tokio::test]
async fn the_tool_list_is_the_documented_surface() {
    let server = Server::start().await;
    let token = server.root();

    let (status, body) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    assert_eq!(status, 200, "{body}");

    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .expect("tools array")
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();

    for expected in [
        "list_databases",
        "list_collections",
        "describe_collection",
        "get_summary_status",
        "find",
        "count",
        "vector_search",
        "hybrid_search",
        "insert",
        "update",
        "delete",
        "create_collection",
        "create_index",
        "aggregate",
    ] {
        assert!(names.contains(&expected), "missing tool {expected}; have {names:?}");
    }
}

#[tokio::test]
async fn write_tools_are_listed_even_for_a_read_only_token() {
    // Capability is controlled by the role, not by hiding tools: an agent that
    // cannot see a tool cannot be told why it was refused, and hiding is not a
    // security boundary in any case.
    let server = Server::start().await;
    let token = server.token("reader", vec![Grant::new("sales", "*", vec![Action::Read])]);

    let (_, body) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert!(names.contains(&"insert"), "write tools must still be advertised");
}

// ---------------------------------------------------------------------------
// Authorization — the reason MCP is in-process
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_read_only_token_can_read_but_not_write() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token("reader", vec![Grant::new("sales", "orders", vec![Action::Read])]);

    let found =
        server.call_ok(&token, "find", json!({"database":"sales","collection":"orders"})).await;
    assert_eq!(found["count"], 3);

    let body = server
        .call(
            &token,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"x":1}}),
        )
        .await;
    assert!(!body["error"].is_null(), "a read-only token must not be able to insert: {body}");

    // And nothing was written.
    let after = server
        .call_ok(&server.root(), "count", json!({"database":"sales","collection":"orders"}))
        .await;
    assert_eq!(after["count"], 3);
}

/// The create tool takes the create default: a collection made without a policy is `field`, as over HTTP.
#[tokio::test]
async fn a_collection_the_create_tool_makes_has_the_default_merge_policy() {
    let server = Server::start().await;
    let builder = server.token("builder", vec![Grant::new("app", "*", vec![Action::Ddl])]);
    server
        .call_ok(&builder, "create_collection", json!({"database":"app","name":"memories"}))
        .await;
    let meta = server.engine.get_collection("app", "memories").unwrap();
    assert_eq!(meta.merge_policy, kimmy_core::MergePolicy::Field, "the create default");
}

#[tokio::test]
async fn a_ddl_token_can_create_a_collection_and_write_needs_its_own_grant() {
    // The first thing an agent does with a fresh database is create the
    // collection it will write to. `ddl` is what allows that (ADR-090), and it
    // is not implied by `write` — so a writer without it is told no, in the
    // words the executor uses everywhere else.
    let server = Server::start().await;
    let builder =
        server.token("builder", vec![Grant::new("app", "*", vec![Action::Ddl, Action::Write])]);
    let created = server
        .call_ok(&builder, "create_collection", json!({"database":"app","name":"memories"}))
        .await;
    assert_eq!(created["created"], "memories");
    let indexed = server
        .call_ok(
            &builder,
            "create_index",
            json!({"database":"app","collection":"memories","fields":[{"path":"topic"}]}),
        )
        .await;
    assert!(!indexed.is_null(), "a ddl token creates indexes too");
    server
        .call_ok(
            &builder,
            "insert",
            json!({"database":"app","collection":"memories","document":{"topic":"x"}}),
        )
        .await;

    let writer = server.token("writer", vec![Grant::new("app", "*", vec![Action::Write])]);
    let refused =
        server.call(&writer, "create_collection", json!({"database":"app","name":"other"})).await;
    assert!(!refused["error"].is_null(), "write must not imply ddl: {refused}");
    assert!(
        refused["error"]["message"].as_str().unwrap_or_default().contains("not authorized"),
        "the refusal names itself: {refused}"
    );
}

#[tokio::test]
async fn listing_a_database_that_does_not_exist_is_an_error_not_an_empty_list() {
    // `[]` already means "nothing you can see"; a mistyped database name must
    // not read the same way.
    let server = Server::start().await;
    seed(&server);
    let root = server.root();
    let listed = server.call_ok(&root, "list_collections", json!({"database":"sales"})).await;
    assert!(listed["collections"].as_array().unwrap().contains(&json!("orders")));

    let missing = server.call(&root, "list_collections", json!({"database":"salez"})).await;
    let message = missing["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("salez"), "the error names the database: {missing}");
}

#[tokio::test]
async fn listings_omit_internals_but_tools_still_reach_them_by_name() {
    // A listing is an invitation (ADR-092): an agent shown `orders.__vectors`
    // next to `orders` opens it and pays for a collection of float arrays that
    // says nothing the source does not. The shadow is left out of the list --
    // and the system database out of the database list -- while `count` on it
    // by name still answers, because that is a specific question under the
    // ordinary access check, not a default.
    let server = Server::start().await;
    seed(&server);
    server
        .engine
        .configure_vectors(
            "sales",
            "orders",
            kimmy_core::vector_meta::VectorConfig {
                fields: vec!["status".into()],
                provider: kimmy_core::vector_meta::ProviderConfig::Byo {},
                dim: 4,
                metric: Default::default(),
                document_prefix: None,
                query_prefix: None,
                chunk: Default::default(),
            },
        )
        .unwrap();
    assert!(server.engine.get_collection("sales", "orders.__vectors").is_ok(), "the shadow exists");
    let root = server.root();

    let listed = server.call_ok(&root, "list_collections", json!({"database":"sales"})).await;
    let names = listed["collections"].as_array().unwrap();
    assert!(names.contains(&json!("orders")), "{listed}");
    assert!(!names.contains(&json!("orders.__vectors")), "the shadow is not listed: {listed}");

    let databases = server.call_ok(&root, "list_databases", json!({})).await;
    let names = databases["databases"].as_array().unwrap();
    assert!(names.contains(&json!("sales")), "{databases}");
    assert!(!names.contains(&json!("__kimmy")), "the system database is not listed: {databases}");

    let counted = server
        .call_ok(&root, "count", json!({"database":"sales","collection":"orders.__vectors"}))
        .await;
    assert!(counted["count"].is_number(), "reachable by name: {counted}");
}

#[tokio::test]
async fn every_write_tool_reports_the_stamp_it_produced() {
    // `insert` reported one from the start; the other three did not, so a
    // client wanting to follow a bulk load or a single update with a
    // conditional write (ADR-084) had no version to name.
    let server = Server::start().await;
    seed(&server);
    let root = server.root();

    let many = server
        .call_ok(
            &root,
            "insert_many",
            json!({"database":"sales","collection":"orders",
                   "documents":[{"_id":"s1","total":1},{"_id":"s2","total":2}]}),
        )
        .await;
    let stamps = many["stamps"].as_array().expect("stamps");
    assert_eq!(stamps.len(), 2);
    assert_ne!(stamps[0], stamps[1], "each document lands at its own version");

    let updated = server
        .call_ok(
            &root,
            "update",
            json!({"database":"sales","collection":"orders",
                   "filter":{"_id":"s1"},"update":{"$set":{"total":10}}}),
        )
        .await;
    assert!(updated["stamp"].is_string(), "a single update names its version: {updated}");
    assert_ne!(updated["stamp"], stamps[0], "and it moved");

    let deleted = server
        .call_ok(
            &root,
            "delete",
            json!({"database":"sales","collection":"orders","filter":{"_id":"s2"}}),
        )
        .await;
    assert!(deleted["stamp"].is_string(), "a single delete names the tombstone: {deleted}");

    let multi = server
        .call_ok(
            &root,
            "update",
            json!({"database":"sales","collection":"orders",
                   "filter":{},"update":{"$set":{"seen":true}},"multi":true}),
        )
        .await;
    assert!(multi["stamp"].is_null(), "a multi write has no single version: {multi}");
}

#[tokio::test]
async fn update_takes_a_pipeline_of_stages_as_well_as_operators() {
    // ADR-265: the same value the REST route takes, an array of stages.
    let server = Server::start().await;
    server.engine.create_collection("app", "calc").unwrap();
    let root = server.root();
    server
        .call_ok(
            &root,
            "insert_many",
            json!({"database":"app","collection":"calc",
                   "documents":[{"_id":1,"a":2,"b":3},{"_id":2,"a":5,"b":7}]}),
        )
        .await;
    let updated = server
        .call_ok(
            &root,
            "update",
            json!({"database":"app","collection":"calc","filter":{},"multi":true,
                   "update":[{"$set":{"sum":{"$add":["$a","$b"]}}},{"$unset":"b"}]}),
        )
        .await;
    assert_eq!(updated["modified"], 2, "{updated}");
    let found = server.call_ok(&root, "find", json!({"database":"app","collection":"calc"})).await;
    let docs = found["documents"].as_array().expect("documents");
    assert_eq!(docs[0], json!({"_id":1,"a":2,"sum":5}));
    assert_eq!(docs[1], json!({"_id":2,"a":5,"sum":12}));
}

#[tokio::test]
async fn insert_and_insert_many_echo_the_id_they_stored() {
    // A binary `_id` keeps its subtype in the echo; a generated ObjectId and
    // an integer echo as they always did. Every subtype of a length holds the
    // same bytes, so the subtype alone tells the ids apart.
    let server = Server::start().await;
    server.engine.create_collection("app", "one").unwrap();
    server.engine.create_collection("app", "many").unwrap();
    let root = server.root();
    let mut sent: Vec<(Value, Value)> = Vec::new();
    for subtype in [0x00u8, 0x03, 0x04, 0x80] {
        for len in [16usize, 5] {
            let bytes = (0..len).map(|i| i as u8);
            let id = bson::Bson::Binary(bson::Binary {
                subtype: subtype.into(),
                bytes: bytes.collect(),
            })
            .into_relaxed_extjson();
            sent.push((id.clone(), id));
        }
    }
    sent.push((json!(7), json!(7)));
    sent.push((json!({"$numberLong": "9007199254740993"}), json!(9_007_199_254_740_993i64)));

    let find = |collection: &'static str, id: Value| {
        let (server, root) = (&server, &root);
        async move {
            let found = server
                .call_ok(
                    root,
                    "find",
                    json!({"database":"app","collection":collection,"filter":{"_id": id}}),
                )
                .await;
            found["count"].as_u64().unwrap()
        }
    };

    for (id, echoed) in &sent {
        let inserted = server
            .call_ok(
                &root,
                "insert",
                json!({"database":"app","collection":"one","document":{"_id": id}}),
            )
            .await;
        assert_eq!(&inserted["insertedId"], echoed, "{id}");
        assert_eq!(find("one", inserted["insertedId"].clone()).await, 1, "{id}");
    }
    let inserted = server
        .call_ok(&root, "insert", json!({"database":"app","collection":"one","document":{}}))
        .await;
    assert!(inserted["insertedId"]["$oid"].is_string(), "{inserted}");
    assert_eq!(find("one", inserted["insertedId"].clone()).await, 1);

    let mut documents: Vec<Value> = sent.iter().map(|(id, _)| json!({"_id": id})).collect();
    documents.push(json!({}));
    let many = server
        .call_ok(
            &root,
            "insert_many",
            json!({"database":"app","collection":"many","documents":documents}),
        )
        .await;
    let echoed = many["insertedIds"].as_array().expect("insertedIds");
    assert_eq!(echoed.len(), sent.len() + 1);
    for (echo, (id, expected)) in echoed.iter().zip(&sent) {
        assert_eq!(echo, expected, "{id}");
        assert_eq!(find("many", echo.clone()).await, 1, "{id}");
    }
    assert!(echoed[sent.len()]["$oid"].is_string(), "{many}");
    assert_eq!(find("many", echoed[sent.len()].clone()).await, 1);
}

#[tokio::test]
async fn grants_are_scoped_per_collection() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token("reader", vec![Grant::new("sales", "orders", vec![Action::Read])]);

    let body =
        server.call(&token, "find", json!({"database":"sales","collection":"secrets"})).await;
    assert!(!body["error"].is_null(), "a grant on `orders` must not reach `secrets`: {body}");
}

#[tokio::test]
async fn search_can_be_granted_without_read() {
    // `search` is its own action so an agent can be given semantic search over
    // a collection without raw document access. The MCP surface must honour
    // that split, or the distinction stops meaning anything.
    let server = Server::start().await;
    seed(&server);
    let token = server.token("searcher", vec![Grant::new("sales", "orders", vec![Action::Search])]);

    let body = server.call(&token, "find", json!({"database":"sales","collection":"orders"})).await;
    assert!(!body["error"].is_null(), "search alone must not permit find: {body}");

    // The collection has no embeddings configured, so this fails — but on the
    // *configuration*, having passed authorization, which is the distinction
    // being tested.
    let body = server
        .call(
            &token,
            "vector_search",
            json!({"database":"sales","collection":"orders","query":"x"}),
        )
        .await;
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(
        message.contains("vector configuration"),
        "expected to get past authorization to the vector check, got: {body}"
    );
}

#[tokio::test]
async fn hybrid_search_takes_the_fusion_controls() {
    // ADR-094. The REST route and the tool share one implementation, so what
    // is tested here is that the tool's *arguments* carry the two fields
    // through — and that its advertised schema says they exist, since a
    // caller can only pass what the schema names.
    let server = Server::start().await;
    seed_vectors(&server);
    let token = server.root();

    let (_, listed) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    let tool = listed["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"] == "hybrid_search")
        .expect("hybrid_search is listed");
    let schema = &tool["inputSchema"];
    let properties = &schema["properties"];
    for field in ["query", "vector", "filter", "k", "weights", "min_overlap"] {
        assert!(!properties[field].is_null(), "hybrid_search schema lacks {field}: {tool}");
    }
    // An optional nested object is emitted as `anyOf: [{$ref}, {type: null}]`
    // with the object itself under `$defs`; follow the reference if there is
    // one, so the check is about what the schema says and not how it says it.
    let weights = &properties["weights"];
    let reference = weights["anyOf"]
        .as_array()
        .and_then(|options| options.iter().find_map(|option| option["$ref"].as_str()));
    let weight_fields = match reference {
        Some(reference) => {
            let pointer = reference.strip_prefix('#').expect("a local reference");
            &schema.pointer(pointer).expect("the reference resolves")["properties"]
        }
        None => &weights["properties"],
    };
    assert!(
        !weight_fields["dense"].is_null() && !weight_fields["lexical"].is_null(),
        "weights must spell out dense and lexical: {weights}"
    );

    let order = |result: &Value| -> Vec<String> {
        result["matches"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["_id"].as_str().unwrap().to_string())
            .collect()
    };
    let base = json!({
        "database": "kb", "collection": "notes",
        "query": "red blue", "vector": [1.0, 0.0, 0.0], "k": 5,
    });

    // Without the fields: weighted RRF with the default 0.85/0.15 weights and
    // min_overlap=1 matches sending those defaults explicitly.
    let implicit = server.call_ok(&token, "hybrid_search", base.clone()).await;
    assert_eq!(order(&implicit), vec!["z", "y", "x"], "{implicit}");

    let mut explicit = base.clone();
    explicit["weights"] = json!({
        "dense": kimmy_api::vectors::DEFAULT_DENSE_WEIGHT,
        "lexical": kimmy_api::vectors::DEFAULT_LEXICAL_WEIGHT,
    });
    explicit["min_overlap"] = json!(1);
    let explicit = server.call_ok(&token, "hybrid_search", explicit).await;
    assert_eq!(implicit, explicit, "omitting fusion controls must match explicit defaults");

    // Partial weights inherit the omitted weight's default constant.
    let mut partial = base.clone();
    partial["weights"] = json!({ "lexical": 0.25 });
    let partial = server.call_ok(&token, "hybrid_search", partial).await;
    let mut partial_explicit = base.clone();
    partial_explicit["weights"] = json!({
        "dense": kimmy_api::vectors::DEFAULT_DENSE_WEIGHT,
        "lexical": 0.25,
    });
    let partial_explicit = server.call_ok(&token, "hybrid_search", partial_explicit).await;
    assert_eq!(
        partial, partial_explicit,
        "partial weights in MCP must inherit DEFAULT_DENSE_WEIGHT"
    );

    // Gated at two distinct terms, `y` loses its lexical share but keeps its
    // dense one — it is still there, behind `x`.
    let mut gated = base.clone();
    gated["min_overlap"] = json!(2);
    let gated = server.call_ok(&token, "hybrid_search", gated).await;
    assert_eq!(order(&gated), vec!["z", "x", "y"], "{gated}");

    // Weighted entirely towards the dense half: the vector order.
    let mut dense = base.clone();
    dense["weights"] = json!({ "dense": 1.0, "lexical": 0.0 });
    let dense = server.call_ok(&token, "hybrid_search", dense).await;
    assert_eq!(order(&dense), vec!["x", "z", "y"], "{dense}");

    // And a meaningless control is refused in words, not accepted quietly.
    let mut bad = base.clone();
    bad["min_overlap"] = json!(0);
    let refused = server.call(&token, "hybrid_search", bad).await;
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("min_overlap"), "expected a refusal naming the field: {refused}");
}

#[tokio::test]
async fn hybrid_search_v6_the_tool_filter_restricts_the_keyword_half_too() {
    // V6 through the tool: `b` shares both query terms and is outside the
    // filter, `a` is the query vector and inside it. The keyword half ranked
    // every stored chunk, so the tool returned `b` beside `a`. Holds the
    // tool's `filter` argument to reaching both halves of the shared search.
    let server = Server::start().await;
    seed_vector_documents(
        &server,
        "tenants",
        &[
            (
                bson::doc! { "_id": "a", "tenant": "a", "text": "quarterly figures public" },
                [1.0, 0.0, 0.0],
            ),
            (
                bson::doc! { "_id": "b", "tenant": "b", "text": "merger plans confidential" },
                [0.0, 1.0, 0.0],
            ),
        ],
    );
    let token = server.root();
    let result = server
        .call_ok(
            &token,
            "hybrid_search",
            json!({
                "database": "kb", "collection": "tenants",
                "query": "merger confidential", "vector": [1.0, 0.0, 0.0],
                "filter": { "tenant": "a" },
            }),
        )
        .await;
    let ids: Vec<&str> =
        result["matches"].as_array().unwrap().iter().map(|m| m["_id"].as_str().unwrap()).collect();
    assert_eq!(ids, ["a"], "{result}");
}

#[tokio::test]
async fn listing_hides_what_the_caller_cannot_read() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token("reader", vec![Grant::new("sales", "orders", vec![Action::Read])]);

    let listed = server.call_ok(&token, "list_collections", json!({"database":"sales"})).await;
    let names: Vec<&str> =
        listed["collections"].as_array().unwrap().iter().map(|v| v.as_str().unwrap()).collect();
    assert_eq!(names, vec!["orders"], "enumeration must not leak `secrets`");
}

#[tokio::test]
async fn resources_are_filtered_by_grants_too() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token("reader", vec![Grant::new("sales", "orders", vec![Action::Read])]);

    let (status, body) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"resources/list"})).await;
    assert_eq!(status, 200, "{body}");

    let uris: Vec<&str> = body["result"]["resources"]
        .as_array()
        .expect("resources array")
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    assert_eq!(uris, vec!["kimmy://sales/orders"]);
}

#[tokio::test]
async fn the_user_store_is_never_offered_as_a_resource() {
    // Even to a superuser. A resource is material an agent attaches to its
    // context, and the user store holds password hashes.
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let (status, body) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"resources/list"})).await;
    assert_eq!(status, 200, "{body}");

    let uris: Vec<&str> = body["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    assert!(
        !uris.iter().any(|u| u.contains("__")),
        "internal objects must not be listed: {uris:?}"
    );
    assert!(uris.contains(&"kimmy://sales/orders"), "user data must still be listed: {uris:?}");
}

#[tokio::test]
async fn reading_a_resource_the_caller_cannot_reach_is_refused() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token("reader", vec![Grant::new("sales", "orders", vec![Action::Read])]);

    // Not listed, but a URI can be guessed — so the read itself must check.
    let (_, body) = server
        .rpc(
            Some(&token),
            json!({
                "jsonrpc":"2.0","id":1,"method":"resources/read",
                "params": {"uri": "kimmy://sales/secrets"},
            }),
        )
        .await;
    assert!(!body["error"].is_null(), "a guessed URI must not bypass the grant: {body}");
}

// ---------------------------------------------------------------------------
// Behaviour
// ---------------------------------------------------------------------------

#[tokio::test]
async fn find_accepts_the_query_language() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let found = server
        .call_ok(
            &token,
            "find",
            json!({
                "database":"sales","collection":"orders",
                "filter": {"status":"open","total":{"$gt":10}},
            }),
        )
        .await;
    assert_eq!(found["count"], 1);
    assert_eq!(found["documents"][0]["_id"], "c");
}

/// A `$numberDecimal` operand reaches the `find` tool as a `Decimal128` and is
/// compared by its exact value, as over REST: it finds the equal numbers of
/// any type and spelling and nothing else, and a sort places a stored decimal
/// among the numbers. Both used to be refused.
#[tokio::test]
async fn find_compares_a_decimal128_operand_by_its_exact_value() {
    let server = Server::start().await;
    seed(&server);
    let meta = server.engine.get_collection("sales", "orders").unwrap();
    let dec = |text: &str| bson::Bson::Decimal128(text.parse().unwrap());
    for (id, total) in [("d", dec("20.00")), ("e", dec("0.1")), ("f", bson::Bson::Double(0.1))] {
        server
            .engine
            .insert(&meta, bson::doc! { "_id": id, "status": "open", "total": total })
            .unwrap();
    }
    let token = server.root();
    let ids = |found: &Value| -> Vec<Value> {
        found["documents"].as_array().unwrap().iter().map(|d| d["_id"].clone()).collect()
    };

    for (filter, want) in [
        (json!({"total": {"$numberDecimal": "20"}}), json!(["b", "d"])),
        (json!({"total": {"$gt": {"$numberDecimal": "19.99"}, "$lt": 30}}), json!(["b", "d"])),
        (json!({"total": {"$numberDecimal": "0.10"}}), json!(["e"])),
        (json!({"total": 0.1}), json!(["f"])),
        (json!({"total": {"$ne": {"$numberDecimal": "20"}}}), json!(["a", "c", "e", "f"])),
    ] {
        let found = server
            .call_ok(
                &token,
                "find",
                json!({"database":"sales","collection":"orders","filter":filter}),
            )
            .await;
        assert_eq!(Value::from(ids(&found)), want, "{filter}");
    }

    let sorted = server
        .call_ok(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","sort":{"total":1}}),
        )
        .await;
    assert_eq!(Value::from(ids(&sorted)), json!(["e", "f", "a", "b", "d", "c"]));
}

/// The `find` and `aggregate` tools shape through the same projection as
/// REST, so a path through an array keeps the array here too (ADR-214).
#[tokio::test]
async fn a_projection_through_an_array_keeps_the_array_through_the_tools() {
    let server = Server::start().await;
    let meta = server.engine.create_collection("sales", "carts").unwrap();
    server
        .engine
        .insert(&meta, bson::doc! { "_id": "k", "p": [{ "_id": 1, "n": "a" }, 5, { "_id": 2 }] })
        .unwrap();
    let token = server.root();

    let found = server
        .call_ok(
            &token,
            "find",
            json!({"database":"sales","collection":"carts","projection":{"p._id":1}}),
        )
        .await;
    assert_eq!(found["documents"][0], json!({"_id": "k", "p": [{"_id": 1}, {"_id": 2}]}));

    let piped = server
        .call_ok(
            &token,
            "aggregate",
            json!({"database":"sales","collection":"carts","pipeline":[{"$project":{"p.n":0}}]}),
        )
        .await;
    assert_eq!(piped["documents"][0], json!({"_id": "k", "p": [{"_id": 1}, 5, {"_id": 2}]}));
}

#[tokio::test]
async fn a_filter_the_server_cannot_honour_is_refused_here_as_it_is_over_rest() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let bad_type = server
        .call(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","filter":{"total":{"$type":"boolean"}}}),
        )
        .await;
    let message = bad_type["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("boolean"), "the error names the alias: {bad_type}");

    let bad_flag = server
        .call(
            &token,
            "find",
            json!({"database":"sales","collection":"orders",
                   "filter":{"status":{"$regex":"OPEN","$options":"I"}}}),
        )
        .await;
    let message = bad_flag["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("'I'"), "the error names the flag: {bad_flag}");

    let number = server
        .call_ok(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","filter":{"total":{"$type":"number"}}}),
        )
        .await;
    assert_eq!(number["count"], 3);
}

#[tokio::test]
async fn describe_collection_reports_paths_and_types() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let described = server
        .call_ok(&token, "describe_collection", json!({"database":"sales","collection":"orders"}))
        .await;

    assert_eq!(described["documentCount"], 3);
    assert_eq!(described["sampled"], 3);
    // The tool forwards the whole describe document, so the node's durability
    // class (ADR-088) reaches a client through the call it makes before writing.
    assert_eq!(described["nodeDurability"], "durable");

    let fields = described["fields"].as_array().unwrap();
    let status = fields.iter().find(|f| f["path"] == "status").expect("status field");
    assert_eq!(status["types"], json!(["string"]));
    assert_eq!(status["presence"], 1.0);

    let total = fields.iter().find(|f| f["path"] == "total").expect("total field");
    assert_eq!(total["types"], json!(["int"]));
}

#[tokio::test]
async fn a_write_tool_actually_writes() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    server
        .call_ok(
            &token,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"d","status":"open"}}),
        )
        .await;

    let counted =
        server.call_ok(&token, "count", json!({"database":"sales","collection":"orders"})).await;
    assert_eq!(counted["count"], 4);
}

/// Tool arguments arrive as JSON like an HTTP body does and reach the same
/// `exec` layer, so two operators on one path are refused through the update
/// tool as over HTTP, in either key order, and nothing is written (ADR-205).
/// The arguments are parsed from text so the key order on the wire is the
/// order written here (ADR-120).
#[tokio::test]
async fn the_update_tool_refuses_two_operators_on_one_path() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    server
        .call_ok(
            &token,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"o","a":0}}),
        )
        .await;

    for (update, first, second) in [
        (r#"{"$set":{"a":1},"$inc":{"a":5}}"#, "$set", "$inc"),
        (r#"{"$inc":{"a":5},"$set":{"a":1}}"#, "$inc", "$set"),
    ] {
        let args: Value = serde_json::from_str(&format!(
            r#"{{"database":"sales","collection":"orders","filter":{{"_id":"o"}},
                "update":{update}}}"#
        ))
        .unwrap();
        let refused = server.call(&token, "update", args).await;
        assert_eq!(refused["error"]["data"]["error"], "bad_request", "must not run: {refused}");
        let message = refused["error"]["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(&format!("{first} on \"a\" conflicts with {second} on \"a\""))
                && message.contains("would create a conflict at \"a\""),
            "{message}"
        );
    }
    let found = server
        .call_ok(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","filter":{"_id":"o"}}),
        )
        .await;
    assert_eq!(found["documents"][0]["a"], 0, "nothing was written: {found}");
}

#[tokio::test]
async fn a_malformed_filter_is_reported_to_the_caller() {
    // An agent that can read the reason can correct itself; an opaque failure
    // just gets retried.
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let body = server
        .call(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","filter":{"x":{"$nope":1}}}),
        )
        .await;
    let message = body["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("$nope"), "the message must name the problem: {body}");
}

#[tokio::test]
async fn a_refusal_carries_its_code_and_retry_class_in_data() {
    // The JSON-RPC code says only whose problem it is. Whether to wait, move to
    // another node or stop is the retry class, and an agent gets it the way a
    // REST client does (ADR-057).
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let body = server
        .call(
            &token,
            "find",
            json!({"database":"sales","collection":"orders","filter":{"x":{"$nope":1}}}),
        )
        .await;
    let data = &body["error"]["data"];
    assert_eq!(data["error"], "bad_request", "{body}");
    assert_eq!(data["retry"], "no", "{body}");
    assert!(data["message"].as_str().unwrap_or_default().contains("$nope"), "{body}");
}

#[tokio::test]
async fn an_argument_the_tool_does_not_define_is_refused_by_name() {
    // ADR-121, the tool side. A model that misspells `limit` and is answered
    // with every document has no way to notice; one told the name it used is
    // wrong corrects itself, as it does for a rejected filter.
    let server = Server::start().await;
    seed(&server);
    seed_vectors(&server);
    let token = server.root();

    // rmcp reports an argument it could not deserialize as the tool's own
    // error result rather than a protocol error, so the text is where a
    // model reads a tool's answer.
    let body = server
        .call(&token, "find", json!({"database":"sales","collection":"orders","limt":5}))
        .await;
    assert_eq!(body["result"]["isError"], json!(true), "an unknown argument must not run: {body}");
    let message = body["result"]["content"][0]["text"].as_str().unwrap_or_default();
    assert!(message.contains("`limt`"), "the message must name the field: {body}");

    // hybrid_search carries its search fields itself rather than flattening
    // the vector_search arguments, because serde cannot refuse unknown fields
    // across a flatten; this is the case that would regress if it did.
    let body = server
        .call(
            &token,
            "hybrid_search",
            json!({"database":"sales","collection":"orders","query":"widget","min_overlp":2}),
        )
        .await;
    assert_eq!(body["result"]["isError"], json!(true), "an unknown argument must not run: {body}");
    let message = body["result"]["content"][0]["text"].as_str().unwrap_or_default();
    assert!(message.contains("`min_overlp`"), "the message must name the field: {body}");

    // The schema the model reads says so up front. A tool that takes no
    // arguments has rmcp's empty schema rather than one of ours, and there is
    // nothing for it to refuse.
    let (_, listed) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    for tool in listed["result"]["tools"].as_array().unwrap() {
        if tool["inputSchema"]["properties"].as_object().is_none_or(|p| p.is_empty()) {
            continue;
        }
        assert_eq!(
            tool["inputSchema"]["additionalProperties"],
            json!(false),
            "{} does not declare itself closed: {}",
            tool["name"],
            tool["inputSchema"]
        );
    }
}

/// The destructive case ADR-128 exists to close, reproduced over the MCP
/// transport rather than the REST body it was first found on: an agent whose
/// serializer writes an unset argument as `null` — routine behaviour for many
/// — must not empty a collection through `delete`, or rewrite every document
/// through `update`.
#[tokio::test]
async fn a_null_filter_on_delete_or_update_is_refused_rather_than_matching_everything() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let count = || {
        let server = &server;
        let token = &token;
        async move {
            server.call_ok(token, "count", json!({"database":"sales","collection":"orders"})).await
                ["count"]
                .as_i64()
                .unwrap()
        }
    };
    assert_eq!(count().await, 3);

    let refused = server
        .call(
            &token,
            "delete",
            json!({"database":"sales","collection":"orders","filter":null,"multi":true}),
        )
        .await;
    assert_eq!(refused["result"]["isError"], json!(true), "must not run: {refused}");
    assert_eq!(count().await, 3, "no document may be gone");

    let refused = server
        .call(
            &token,
            "update",
            json!({"database":"sales","collection":"orders","filter":null,
                   "update":{"$set":{"zapped":true}},"multi":true}),
        )
        .await;
    assert_eq!(refused["result"]["isError"], json!(true), "must not run: {refused}");
    let zapped = server
        .call_ok(
            &token,
            "count",
            json!({"database":"sales","collection":"orders","filter":{"zapped":true}}),
        )
        .await["count"]
        .as_i64()
        .unwrap();
    assert_eq!(zapped, 0, "no document may have been rewritten");
}

/// A table-driven guard for ADR-128 on the MCP side: every optional argument
/// this file's argument structs declare refuses an explicit `null` rather
/// than reading it as absent — the property a per-field patch on the REST
/// routes alone would have left this transport without. Read-only tools also
/// check that *omitting* the same field still succeeds, so the two are shown
/// to differ only in the explicit `null`; a write tool's success case is
/// exercised elsewhere in this file and only the refusal is pinned here,
/// since running it destructively per field would make the fields in one
/// tool's row order-dependent.
///
/// Unlike the REST body, the refusal here does not name the field: rmcp
/// deserializes tool arguments with a plain `serde_json::from_value`, not the
/// `serde_path_to_error`-wrapped call `JsonBody<T>` uses, so no value-level
/// type error on this transport carries a field path — `limit: "abc"` fails
/// with `"invalid type: string \"abc\", expected usize"` and no `limit`
/// either. Only serde's own "unknown field" message is named, because that
/// name is part of the message text itself rather than added by a path
/// tracker. So what is pinned here is the property that actually matters —
/// the call does not run — not a field name this transport was never able to
/// report for a type error.
///
/// Also checks that each field's advertised `inputSchema` agrees: before
/// `non_null_field` existed, `Option<T>` genuinely accepted `null`, so
/// schemars' default `["T", "null"]` type and `"default": null` were
/// accurate. Adding the attribute changed the server's behaviour without
/// telling schemars, which would otherwise keep advertising `null` as valid —
/// worst on `delete.filter`, whose `"default": null` would name the one
/// value that empties the collection as the argument's default. Each field
/// also carries `#[schemars(required)]` plus `skip_serializing_if =
/// "Option::is_none"` for exactly this reason: the first asks schemars for
/// the plain, non-nullable schema of the inner type; the second drops the
/// `null` default `#[serde(default)]` would otherwise report. The property
/// still is not required, since omitting it is unaffected.
fn schema_forbids_null(schema: &Value) -> bool {
    if matches!(schema.get("default"), Some(Value::Null)) {
        return false;
    }
    let type_is_null = match schema.get("type") {
        Some(Value::String(s)) => s == "null",
        Some(Value::Array(types)) => types.iter().any(|t| t.as_str() == Some("null")),
        _ => false,
    };
    if type_is_null {
        return false;
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(variants) = schema.get(key).and_then(Value::as_array)
            && variants.iter().any(|v| v.get("type").and_then(Value::as_str) == Some("null"))
        {
            return false;
        }
    }
    true
}

#[tokio::test]
async fn every_optional_tool_argument_refuses_an_explicit_null() {
    let server = Server::start().await;
    seed(&server);
    seed_vectors(&server);
    let token = server.root();

    // (tool, base arguments, [(field, also check that omitting it succeeds)])
    type Case = (&'static str, Value, Vec<(&'static str, bool)>);
    let cases: Vec<Case> = vec![
        (
            "describe_collection",
            json!({"database":"sales","collection":"orders"}),
            vec![("sample", true)],
        ),
        (
            "find",
            json!({"database":"sales","collection":"orders"}),
            vec![
                ("filter", true),
                ("sort", true),
                ("projection", true),
                ("limit", true),
                ("skip", true),
            ],
        ),
        ("count", json!({"database":"sales","collection":"orders"}), vec![("filter", true)]),
        (
            "vector_search",
            json!({"database":"kb","collection":"notes","vector":[1.0,0.0,0.0]}),
            // `query` and `vector` are checked for the refusal and the
            // schema only: on a `byo` collection removing either leaves
            // nothing to search with, which is a functional failure this
            // table is not about.
            vec![("query", false), ("vector", false), ("filter", true), ("k", true)],
        ),
        (
            "hybrid_search",
            json!({"database":"kb","collection":"notes","query":"red blue",
                   "vector":[1.0,0.0,0.0],"k":5}),
            vec![
                ("query", false),
                ("vector", false),
                ("filter", true),
                ("k", true),
                ("weights", true),
                ("min_overlap", true),
            ],
        ),
        (
            "update",
            json!({"database":"sales","collection":"orders","filter":{"_id":"a"},
                   "update":{"$set":{"seen":true}}}),
            vec![("filter", false)],
        ),
        (
            "delete",
            json!({"database":"sales","collection":"orders","filter":{"_id":"a"}}),
            vec![("filter", false)],
        ),
        (
            "create_index",
            json!({"database":"sales","collection":"orders","fields":[{"path":"status"}]}),
            vec![("name", false)],
        ),
    ];

    let (_, listed) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"tools/list"})).await;
    let tools = listed["result"]["tools"].as_array().expect("tools");

    for (tool, base, fields) in cases {
        let input_schema = &tools
            .iter()
            .find(|t| t["name"] == tool)
            .unwrap_or_else(|| panic!("{tool} is not listed"))["inputSchema"];
        let schema = &input_schema["properties"];
        let required = input_schema["required"].as_array().cloned().unwrap_or_default();

        for (field, check_omission) in fields {
            assert!(
                schema_forbids_null(&schema[field]),
                "{tool}.{field}: the advertised schema must not accept null: {}",
                schema[field]
            );
            // `#[schemars(required)]` earns the non-nullable type only
            // because `#[serde(default)]` keeps the field genuinely
            // optional; if that ever came off, the field would silently
            // flip to required in the schema `#[schemars(required)]`
            // otherwise produces — the opposite failure from the one this
            // suite exists to catch, and worse, since it breaks any client
            // that validates before calling rather than merely under-warning
            // one that doesn't.
            assert!(
                !required.contains(&json!(field)),
                "{tool}.{field}: must stay out of the schema's required list: {input_schema}"
            );

            let mut nulled = base.clone();
            nulled[field] = Value::Null;
            let refused = server.call(&token, tool, nulled).await;
            assert_eq!(
                refused["result"]["isError"],
                json!(true),
                "{tool}.{field}: null must be refused, not read as absent: {refused}"
            );

            if check_omission {
                let mut omitted = base.clone();
                omitted.as_object_mut().unwrap().remove(field);
                let ok = server.call(&token, tool, omitted).await;
                assert_ne!(
                    ok["result"]["isError"],
                    json!(true),
                    "{tool}.{field}: omitting it must still succeed: {ok}"
                );
            }
        }
    }
}

#[tokio::test]
async fn tool_results_carry_both_text_and_structured_content() {
    // Not every client renders structured content, and an answer no client
    // shows is not an answer.
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let body = server.call(&token, "list_databases", json!({})).await;
    let result = &body["result"];
    assert!(result["structuredContent"]["databases"].is_array());
    assert!(
        result["content"][0]["text"].as_str().unwrap_or_default().contains("sales"),
        "expected a text block as well: {result}"
    );
}

#[tokio::test]
async fn the_aggregate_tool_runs_a_pipeline_as_the_calling_principal() {
    // The tool that has been advertised as planned since M3. It matters that it
    // runs through the same executor as the REST route: a second path to the
    // engine is how an agent tool ends up more permissive than the API.
    let server = Server::start().await;
    seed(&server);
    let token = server.token(
        "analyst",
        vec![Grant {
            db: "sales".into(),
            collection: "orders".into(),
            actions: vec![Action::Read],
        }],
    );

    let result = server
        .call_ok(
            &token,
            "aggregate",
            json!({
                "database": "sales",
                "collection": "orders",
                "pipeline": [{"$group": {"_id": "$status", "n": {"$sum": 1}}},
                             {"$sort": {"_id": 1}}]
            }),
        )
        .await;

    let docs = result["documents"].as_array().expect("documents");
    assert_eq!(docs.len(), 2, "open and closed: {docs:?}");
    assert_eq!(docs[0]["_id"], "closed");
    assert_eq!(docs[1]["n"], 2);
}

/// The response to a call of `aggregate` that answers 500 documents with a text of 1,000 times
/// `character`, not read yet.
async fn call_for_texts_of(server: &Server, character: &str) -> http::Response<axum::body::Body> {
    let text = json!({ "$literal": character.repeat(1_000) });
    let pipeline = json!([
        { "$limit": 1 }, { "$project": { "n": { "$range": [0, 500] }, "text": text } },
        { "$unwind": "$n" },
    ]);
    call_unread(server, "aggregate", "orders", json!({ "pipeline": pipeline })).await
}

/// The response to a call of `tool` over `collection`, not read yet.
async fn call_unread(
    server: &Server,
    tool: &str,
    collection: &str,
    more: Value,
) -> http::Response<axum::body::Body> {
    call_unread_from(server, None, (tool, collection, more)).await
}

/// [`call_unread`] over the connection of `client`.
async fn call_unread_from(
    server: &Server,
    client: Option<std::net::SocketAddr>,
    (tool, collection, more): (&str, &str, Value),
) -> http::Response<axum::body::Body> {
    use tower::ServiceExt;

    let mut arguments = json!({ "database": "sales", "collection": collection });
    arguments.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {
        "name": tool,
        "arguments": arguments,
    }});
    let mut request = http::Request::post("/mcp")
        .header("host", "127.0.0.1")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("authorization", format!("Bearer {}", server.root()))
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    if let Some(client) = client {
        request.extensions_mut().insert(axum::extract::ConnectInfo(client));
    }
    let app = kimmy_mcp::mcp_router(Arc::clone(&server.state), Vec::new(), unhurried());
    app.oneshot(request).await.unwrap()
}

/// The page that the `find` tool answers counts against the account of the pages until it has been
/// sent, as it does over REST (ADR-322), and is refused where it is more than that.
#[tokio::test(flavor = "multi_thread")]
async fn the_page_of_a_find_is_charged_until_it_has_been_sent() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    server.state.set_page_memory(8 << 20, 0);
    let pool = server.state.page_memory().pool();
    server.engine.create_collection("sales", "texts").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let text = "x".repeat(1_000);
    let docs = (0..4_000).map(|i| bson::doc! { "_id": i, "u": -i, "text": &text }).collect();
    server.engine.insert_many(&meta, docs).unwrap();
    for sort in [json!({ "_id": 1 }), json!({ "u": 1 })] {
        let page = |limit: usize| json!({ "limit": limit, "sort": sort });
        let answer = call_unread(&server, "find", "texts", page(1_000)).await;
        assert_eq!(answer.status(), 200);
        let held = pool.used();
        let sent = answer.into_body().collect().await.unwrap().to_bytes();
        assert!(sent.len() > 2_000_000, "{sort}: {}", sent.len());
        assert_eq!(held, sent.len(), "{sort}");
        assert_eq!((pool.used(), pool.holders()), (0, 0));
        drop(call_unread(&server, "find", "texts", page(1_000)).await);
        assert_eq!((pool.used(), pool.holders()), (0, 0));
        // An ordinary one is not counted.
        let answer = call_unread(&server, "find", "texts", page(100)).await;
        assert_eq!((answer.status().as_u16(), pool.used()), (200, 0));

        let answer = call_unread(&server, "find", "texts", page(4_000)).await;
        let answer = answer.into_body().collect().await.unwrap().to_bytes();
        let answer: Value = serde_json::from_slice(&answer).unwrap();
        assert_eq!(answer["error"]["data"]["error"], "answer_too_large", "{sort}");
        assert_eq!((pool.used(), pool.holders()), (0, 0));
    }
}

/// A page that the client of the `find` tool does not read gives its room to who needs it, as one
/// over REST does (ADR-322), and does not end as a whole one.
#[tokio::test(flavor = "multi_thread")]
async fn the_page_of_a_find_that_nobody_reads_gives_up_its_room() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    server.state.set_page_memory(8 << 20, 0);
    let memory = server.state.page_memory();
    memory.set_unread_after(std::time::Duration::ZERO);
    server.engine.create_collection("sales", "texts").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let text = "x".repeat(1_000);
    let docs = (0..1_000).map(|i| bson::doc! { "_id": i, "text": &text }).collect();
    server.engine.insert_many(&meta, docs).unwrap();
    // Each of them has more than 2 MB of the 8.
    let mut answers = Vec::new();
    for _ in 0..4 {
        answers.push(call_unread(&server, "find", "texts", json!({ "limit": 1_000 })).await);
    }
    let ended = memory.taken_back() as usize;
    assert!((1..4).contains(&ended), "{ended}");
    for (nth, answer) in answers.into_iter().enumerate() {
        assert_eq!(answer.status(), 200);
        let read = answer.into_body().collect().await;
        assert_eq!(read.is_err(), nth < ended, "{nth} of {ended}");
        if let Ok(read) = read {
            let read = String::from_utf8(read.to_bytes().to_vec()).unwrap();
            assert!(read.contains("\"count\":1000"), "a page and no refusal");
        }
    }
    assert_eq!((memory.pool().used(), memory.pool().holders()), (0, 0));
}

/// The pages of up to 1 MiB that the `find` tool answers count among what waits to be sent, as they
/// do over REST (ADR-326): where a connection has too much of that, its next one waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_find_waits_while_its_connection_has_too_much_that_is_not_sent() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    // One connection may have 1 MiB that waits.
    server.state.set_page_memory(8 << 20, 0);
    server.engine.create_collection("sales", "texts").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let text = "x".repeat(1_000);
    let docs = (0..200).map(|i| bson::doc! { "_id": i, "text": &text }).collect();
    server.engine.insert_many(&meta, docs).unwrap();
    let find = |port: u16| {
        let client = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
        call_unread_from(&server, client, ("find", "texts", json!({ "limit": 200 })))
    };
    let soon = std::time::Duration::from_secs(20);
    let unread = [find(1).await, find(1).await, find(1).await];
    assert_eq!(server.state.page_memory().pool().used(), 0, "none is in the account of the pages");
    let mut waits = std::pin::pin!(find(1));
    let short = std::time::Duration::from_millis(300);
    assert!(tokio::time::timeout(short, &mut waits).await.is_err(), "it waits");
    let other = tokio::time::timeout(soon, find(2)).await.expect("another connection does not");
    let other = other.into_body().collect().await.unwrap().to_bytes();
    assert!((400_000..1 << 20).contains(&other.len()), "{}", other.len());

    let [first, second, third] = unread;
    assert_eq!(first.into_body().collect().await.unwrap().to_bytes(), other);
    drop((second, third));
    let answer = tokio::time::timeout(soon, waits).await.expect("its turn");
    assert_eq!(answer.into_body().collect().await.unwrap().to_bytes(), other);
}

/// A `find` whose answer is small waits for no large answers that other connections do not read: it
/// is made at once as a small one. One whose answer is large waits for room, and is then what it is
/// without waiting (ADR-326).
#[tokio::test(flavor = "multi_thread")]
async fn a_small_find_does_not_wait_for_the_large_answers_of_others() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    // All connections together may have 4 MiB that wait.
    server.state.set_page_memory(8 << 20, 0);
    server.engine.create_collection("sales", "texts").unwrap();
    server.engine.create_collection("sales", "nothing").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let text = "x".repeat(1_000);
    let docs = (0..200).map(|i| bson::doc! { "_id": i, "text": &text }).collect();
    server.engine.insert_many(&meta, docs).unwrap();
    let find = |port: u16, coll: &'static str, asked: Value| {
        let client = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
        call_unread_from(&server, client, ("find", coll, asked))
    };
    let whole = |answer: axum::response::Response| async move {
        answer.into_body().collect().await.unwrap().to_bytes()
    };
    let small = [
        ("texts", json!({ "limit": 1 })),
        ("texts", json!({ "sort": { "_id": -1 }, "limit": 2, "explain": true })),
        ("texts", json!({ "filter": { "_id": 7 } })),
        ("nothing", json!({})),
    ];
    let large = [
        ("texts", json!({ "limit": 200 })),
        ("texts", json!({ "sort": { "_id": -1 }, "limit": 200, "explain": true })),
        // The documents are under two pieces of what is made of them, and the answer is over one.
        ("texts", json!({ "limit": 40 })),
    ];
    let soon = std::time::Duration::from_secs(20);
    let mut expected = Vec::new();
    for (coll, asked) in small.iter().chain(&large) {
        expected.push(whole(find(9, coll, asked.clone()).await).await);
    }
    assert!(expected[..small.len()].iter().all(|answer| answer.len() <= 64 * 1024));
    assert!(expected[small.len()..].iter().all(|answer| answer.len() > 64 * 1024));

    // Others take all of it, and read none: until one of them has to wait.
    let mut unread = Vec::new();
    let short = std::time::Duration::from_millis(500);
    'full: for port in 10..40 {
        for _ in 0..3 {
            let next = find(port, "texts", json!({ "limit": 200 }));
            match tokio::time::timeout(short, next).await {
                Ok(answer) => unread.push(answer),
                Err(_) => break 'full,
            }
        }
    }
    assert!(unread.len() < 90, "the room was never all taken");
    for ((coll, asked), expected) in small.iter().zip(&expected) {
        let answer = tokio::time::timeout(soon, find(1, coll, asked.clone())).await;
        let answer = whole(answer.expect("it does not wait")).await;
        assert_eq!(&answer, expected, "{asked}");
    }
    let mut waits: Vec<_> =
        large.iter().map(|(coll, asked)| Box::pin(find(1, coll, asked.clone()))).collect();
    for read in &mut waits {
        assert!(tokio::time::timeout(short, read).await.is_err(), "it waits");
    }
    drop(unread);
    for (read, expected) in waits.into_iter().zip(&expected[small.len()..]) {
        let answer = tokio::time::timeout(soon, read).await.expect("its turn");
        assert_eq!(&whole(answer).await, expected);
    }
}

/// A server on which `sales.texts` has 200 documents of 1 KB and all of the room of the large
/// answers is taken by finds of all of them that nobody reads.
async fn with_no_large_room() -> (Server, Vec<axum::response::Response>) {
    let server = Server::start().await;
    seed(&server);
    server.state.set_page_memory(8 << 20, 0);
    server.engine.create_collection("sales", "texts").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let text = "x".repeat(1_000);
    let docs = (0..200).map(|i| bson::doc! { "_id": i, "text": &text }).collect();
    server.engine.insert_many(&meta, docs).unwrap();
    let mut unread = Vec::new();
    // A debug build takes long for a first request.
    let long = std::time::Duration::from_secs(5);
    'full: for port in 10..40 {
        for _ in 0..3 {
            match tokio::time::timeout(long, find_texts(&server, port, json!({ "limit": 200 })))
                .await
            {
                Ok(answer) => unread.push(answer),
                Err(_) => break 'full,
            }
        }
    }
    assert!((1..90).contains(&unread.len()), "the room was never all taken: {}", unread.len());
    (server, unread)
}

async fn find_texts(server: &Server, port: u16, asked: Value) -> axum::response::Response {
    let client = Some(std::net::SocketAddr::from(([127, 0, 0, 1], port)));
    call_unread_from(server, client, ("find", "texts", asked)).await
}

/// Where there is no large room, no more finds are made at one time than there are permits of the
/// scans, unless they read a few `_id`s. One that waits for large room keeps no permit.
#[tokio::test(flavor = "multi_thread")]
async fn a_find_without_large_room_is_made_with_a_permit() {
    let (server, unread) = with_no_large_room().await;
    let permits = server.state.walk_permits.available_permits();
    let all = u32::try_from(permits).unwrap();
    let all = server.state.walk_permits.acquire_many(all).await.unwrap();
    let (soon, short) = (std::time::Duration::from_secs(20), std::time::Duration::from_millis(500));
    let sorted = json!({ "sort": { "_id": -1 }, "skip": 150, "limit": 1 });
    let mut waits = Box::pin(find_texts(&server, 1, sorted));
    assert!(tokio::time::timeout(short, &mut waits).await.is_err(), "it has no permit");
    let by_id = find_texts(&server, 2, json!({ "filter": { "_id": 7 } }));
    let by_id = tokio::time::timeout(soon, by_id).await.expect("it needs none");
    assert_eq!(by_id.status(), 200);
    drop(all);
    let answer = tokio::time::timeout(soon, waits).await.expect("its permit");
    assert_eq!(answer.status(), 200);

    let mut large = Box::pin(find_texts(&server, 1, json!({ "limit": 200 })));
    assert!(tokio::time::timeout(short, &mut large).await.is_err(), "it waits");
    assert_eq!(server.state.walk_permits.available_permits(), permits, "and keeps no permit");
    drop(unread);
    tokio::time::timeout(soon, large).await.expect("its turn");
}

/// Counts the records of the audit.
struct Audits(Arc<std::sync::atomic::AtomicUsize>);

impl tracing::Subscriber for Audits {
    fn enabled(&self, of: &tracing::Metadata<'_>) -> bool {
        of.target() == "kimmy::audit"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A find that is tried as a small one and made again in its turn is authorized once.
#[tokio::test]
async fn a_find_that_was_made_twice_has_one_audit_record() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (server, unread) = with_no_large_room().await;
    let records = Arc::new(AtomicUsize::new(0));
    // With one subscriber only, another thread can settle that nobody listens.
    let _not_alone = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
    let _guard = tracing::subscriber::set_default(Audits(Arc::clone(&records)));
    let mode = kimmy_api::audit::mode();
    kimmy_api::audit::set_mode(kimmy_api::AuditMode::All);
    let mut waits = Box::pin(find_texts(&server, 1, json!({ "limit": 200 })));
    let short = std::time::Duration::from_millis(500);
    assert!(tokio::time::timeout(short, &mut waits).await.is_err(), "it waits");
    drop(unread);
    let answer = tokio::time::timeout(std::time::Duration::from_secs(20), waits).await;
    kimmy_api::audit::set_mode(mode);
    assert_eq!(answer.expect("its turn").status(), 200);
    assert_eq!(records.load(Ordering::SeqCst), 1);
}

/// Unread small MCP finds (`<= 64 KiB`) taken while large room is free must be counted in `Small`,
/// never occupy `Unsent`, and never starve another connection's large read.
#[tokio::test(flavor = "multi_thread")]
async fn small_unread_finds_do_not_starve_large_reads_of_other_connections() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    // unsent.all = 2 MiB, unsent.of_one = 512 KiB, small.all = 1 MiB.
    server.state.set_page_memory(4 << 20, 0);
    server.engine.create_collection("sales", "texts").unwrap();
    let meta = server.engine.get_collection("sales", "texts").unwrap();
    let mut docs = vec![bson::doc! { "_id": 0, "text": "x".repeat(29_000) }];
    let small_text = "x".repeat(1_000);
    docs.extend((1..201).map(|i| bson::doc! { "_id": i, "text": &small_text }));
    server.engine.insert_many(&meta, docs).unwrap();

    // Verify the single-doc answer is small (<= 64 KiB) and the 200-doc answer is large.
    let one = find_texts(&server, 9, json!({ "filter": { "_id": 0 }, "limit": 1 }))
        .await
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(one.len() <= 64 * 1024, "expected small answer, got {}", one.len());

    // 5 clients each send up to 10 unread small finds sequentially (~58 KB each -> > unsent.all =
    // 2 MiB if opportunistic room_now were retained in Unsent).
    let mut unread = Vec::new();
    let short = std::time::Duration::from_millis(800);
    for port in 10u16..15 {
        for _ in 0..10 {
            let fut = find_texts(&server, port, json!({ "filter": { "_id": 0 }, "limit": 1 }));
            match tokio::time::timeout(short, fut).await {
                Ok(resp) => unread.push(resp),
                Err(_) => break,
            }
        }
    }
    assert!(!unread.is_empty(), "some small finds must have completed");

    // Another connection's large read must answer immediately without being starved by Unsent.
    let large = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        find_texts(&server, 99, json!({ "limit": 200 })),
    )
    .await
    .expect("large read must not be starved by unread small MCP finds");
    assert_eq!(large.status(), 200);
    drop((large, unread));
}

/// The answer of the `aggregate` tool counts against the node's pool of aggregation memory until
/// it has been sent, as it does over REST (ADR-315): the answers of clients that do not read them
/// would otherwise be held by nothing, and thirty of them ended a node of 2 GiB. It is what is
/// waiting to be sent that is charged, the text twice, as structured content and as a text that is
/// JSON inside of JSON, however long each character of it is written; the value it was written
/// from is gone.
#[tokio::test(flavor = "multi_thread")]
async fn the_answer_of_an_aggregation_is_charged_until_it_has_been_sent() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    let pool = server.state.aggregate_memory().pool();
    for (character, written) in [("x", 2), ("\"", 6), ("\n", 5), ("\u{1}", 13)] {
        let answer = call_for_texts_of(&server, character).await;
        assert_eq!(answer.status(), 200);
        let held = pool.used();
        let sent = answer.into_body().collect().await.unwrap().to_bytes();
        assert!(sent.len() > written * 500_000, "{character:?}: {}", sent.len());
        assert_eq!(held, sent.len(), "{character:?}");
        // Sent, and then dropped unread: given back both times.
        assert_eq!((pool.used(), pool.holders()), (0, 0));
        drop(call_for_texts_of(&server, character).await);
        assert_eq!((pool.used(), pool.holders()), (0, 0));
    }
}

/// What is written of an answer is charged before it is written: a limit that takes the documents,
/// the value and three times its text is too small for a text that is written at thirteen times
/// its length, and that is a refusal and not an answer nobody counted.
#[tokio::test(flavor = "multi_thread")]
async fn an_answer_is_refused_for_the_length_its_texts_have_once_they_are_escaped() {
    use http_body_util::BodyExt;

    let server = Server::start().await;
    seed(&server);
    server.state.set_aggregate_memory(kimmy_api::AggregateMemory::new(4 << 20, 64 << 20));
    for (character, answered) in [("x", true), ("\u{1}", false)] {
        let answer = call_for_texts_of(&server, character).await;
        let answer = answer.into_body().collect().await.unwrap().to_bytes();
        let answer: Value = serde_json::from_slice(&answer).unwrap();
        let count = &answer["result"]["structuredContent"]["count"];
        assert_eq!(count == &json!(500), answered, "{character:?}");
        if !answered {
            assert_eq!(answer["error"]["data"]["error"], "answer_too_large", "{character:?}");
        }
    }
}

/// `$sum` over a `Decimal128` is exact through the tool as over REST (ADR-252):
/// it used to skip the decimal, and then to refuse it.
#[tokio::test]
async fn the_aggregate_tool_sums_a_decimal128_exactly() {
    let server = Server::start().await;
    seed(&server);
    let meta = server.engine.get_collection("sales", "orders").unwrap();
    let decimal = bson::Bson::Decimal128("0.5".parse().unwrap());
    server
        .engine
        .insert(&meta, bson::doc! { "_id": "d", "status": "open", "total": decimal })
        .unwrap();
    let token = server.root();

    let result = server
        .call_ok(
            &token,
            "aggregate",
            json!({"database":"sales","collection":"orders",
                   "pipeline":[{"$group":{"_id":null,"t":{"$sum":"$total"}}}]}),
        )
        .await;
    assert_eq!(result["documents"][0]["t"], json!({"$numberDecimal": "60.5"}), "{result}");
    let counted = server
        .call_ok(
            &token,
            "aggregate",
            json!({"database":"sales","collection":"orders",
                   "pipeline":[{"$group":{"_id":null,"n":{"$sum":1}}}]}),
        )
        .await;
    assert_eq!(counted["documents"][0]["n"], 4);
}

/// ADR-221: the tool takes `explain` as the route does, answers with the plan and
/// no documents, authorizes as a run does, and still refuses what it does not know.
#[tokio::test]
async fn the_aggregate_tool_explains_without_running_and_stays_closed() {
    let server = Server::start().await;
    seed(&server);
    let token = server.token(
        "analyst",
        vec![Grant {
            db: "sales".into(),
            collection: "orders".into(),
            actions: vec![Action::Read],
        }],
    );
    let plan = server
        .call_ok(
            &token,
            "aggregate",
            json!({
                "database": "sales", "collection": "orders", "explain": true,
                "pipeline": [{"$match": {"status": "open"}}, {"$group": {"_id": "$status"}}]
            }),
        )
        .await;
    assert!(plan.get("documents").is_none() && plan.get("count").is_none(), "{plan}");
    assert_eq!(plan["explain"]["executed"], false);
    assert_eq!(plan["explain"]["stages"][0]["stage"], "$group");

    // The same refusal a run makes for a collection the caller cannot read.
    let denied = server
        .call(
            &token,
            "aggregate",
            json!({
                "database": "sales", "collection": "orders", "explain": true,
                "pipeline": [{"$lookup": {"from": "secrets", "localField": "status",
                                          "foreignField": "_id", "as": "joined"}}]
            }),
        )
        .await;
    let rendered = format!("{denied:?}");
    assert!(rendered.contains("not authorized") || rendered.contains("forbidden"), "{rendered}");

    // Anything else unknown is still refused by name.
    let unknown = server
        .call(
            &token,
            "aggregate",
            json!({"database": "sales", "collection": "orders", "pipeline": [], "explainn": true}),
        )
        .await;
    assert!(format!("{unknown:?}").contains("unknown field"), "{unknown:?}");
}

#[tokio::test]
async fn the_aggregate_tool_refuses_a_lookup_the_caller_cannot_read() {
    // Same boundary as the REST route, asserted at the MCP edge too, because
    // "both edges enforce the same authorization" is only true while tested.
    let server = Server::start().await;
    seed(&server);
    let token = server.token(
        "analyst",
        vec![Grant {
            db: "sales".into(),
            collection: "orders".into(),
            actions: vec![Action::Read],
        }],
    );

    let body = server
        .call(
            &token,
            "aggregate",
            json!({
                "database": "sales",
                "collection": "orders",
                "pipeline": [{"$lookup": {"from": "secrets", "localField": "status",
                                          "foreignField": "_id", "as": "joined"}}]
            }),
        )
        .await;

    let rendered = format!("{body:?}");
    assert!(
        rendered.contains("not authorized") || rendered.contains("forbidden"),
        "a $lookup into an ungranted collection must be refused: {rendered}"
    );
}

/// A filter's `$expr` that cannot be evaluated against a document fails the
/// tool call, as it fails an HTTP request, rather than dropping the document
/// from the answer (ADR-206).
#[tokio::test]
async fn a_find_whose_expr_cannot_be_evaluated_is_refused() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();

    let bad = json!({"$expr": {"$gt": [{"$add": ["$status", 1]}, 0]}});
    for tool in ["find", "count"] {
        let refused = server
            .call(&token, tool, json!({"database":"sales","collection":"orders","filter": bad}))
            .await;
        assert_eq!(refused["error"]["data"]["error"], "bad_request", "{tool}: {refused}");
        assert_eq!(
            refused["error"]["message"],
            "invalid query: $expr cannot be evaluated for the document with _id \"a\": $add \
             needs numbers, found a string",
            "{tool}: {refused}"
        );
    }
}

/// A vector search's `filter` is evaluated by the same scan as `find`, so a
/// `$expr` it cannot evaluate refuses the search rather than narrowing it
/// silently (ADR-206).
#[tokio::test]
async fn a_vector_search_whose_filter_expr_cannot_be_evaluated_is_refused() {
    let server = Server::start().await;
    seed_vectors(&server);
    let token = server.root();

    let refused = server
        .call(
            &token,
            "vector_search",
            json!({"database":"kb","collection":"notes","vector":[1.0, 0.0, 0.0],
                   "filter": {"$expr": {"$gt": [{"$add": ["$text", 1]}, 0]}}}),
        )
        .await;
    assert_eq!(refused["error"]["data"]["error"], "bad_request", "{refused}");
    let message = refused["error"]["message"].as_str().unwrap_or_default();
    assert!(message.contains("$expr cannot be evaluated for the document with _id"), "{message}");
    assert!(message.contains("$add needs numbers, found a string"), "{message}");
}

/// The caps hold over MCP as over HTTP: an `_id` or a document over the limit is
/// refused with the same codes, in the envelope's `data` (ADR-250).
#[tokio::test]
async fn the_size_caps_hold_over_mcp() {
    let server = Server::start().await;
    seed(&server);
    let root = server.root();

    let body = server
        .call(
            &root,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"a".repeat(4097)}}),
        )
        .await;
    assert_eq!(body["error"]["data"]["error"], "id_too_large", "{body}");
    assert_eq!(body["error"]["data"]["retry"], "no", "{body}");

    let body = server
        .call(
            &root,
            "insert_many",
            json!({"database":"sales","collection":"orders",
                   "documents":[{"_id":"ok"},{"_id":"b".repeat(4097)}]}),
        )
        .await;
    assert_eq!(body["error"]["data"]["error"], "id_too_large", "{body}");

    // An update through every element of an array grows the document past 16 MiB.
    server
        .call_ok(
            &root,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"arr","list":vec![0; 20]}}),
        )
        .await;
    let body = server
        .call(
            &root,
            "update",
            json!({"database":"sales","collection":"orders","filter":{"_id":"arr"},
                   "update":{"$set":{"list.$[]":"x".repeat(1024 * 1024)}}}),
        )
        .await;
    assert_eq!(body["error"]["data"]["error"], "document_too_large", "{body}");

    // Nothing from the refused calls is stored: the three seeded documents and "arr".
    let found =
        server.call_ok(&root, "find", json!({"database":"sales","collection":"orders"})).await;
    assert_eq!(found["count"], 4, "{found}");
}

/// The write tools refuse a document whose merge state would take more memory than one write may, as REST does
/// (ADR-318), and the message says what helps. A delete is taken.
#[tokio::test]
async fn the_write_tools_refuse_a_document_whose_merge_state_would_take_too_much_memory() {
    let server = Server::start().await;
    let field = kimmy_core::MergePolicy::Field;
    let c = server.engine.create_collection_with_policy("sales", "wide", field, None).unwrap();
    server.engine.insert(&c, bson::doc! { "_id": "a" }).unwrap();
    let root = server.root();
    let into = |mut arguments: serde_json::Value| {
        arguments["database"] = json!("sales");
        arguments["collection"] = json!("wide");
        arguments
    };
    let map: serde_json::Map<_, _> = (0..2_000).map(|i| (format!("f{i}"), json!(1))).collect();
    let wide = json!({ "_id": "w", "map": map });
    let set = json!({ "$set": { "map": map } });
    server.engine.set_merge_state_memory(1_000_000);
    for (tool, arguments) in [
        ("insert", json!({ "document": wide })),
        ("insert_many", json!({ "documents": [{ "_id": "ok" }, wide] })),
        ("update", json!({ "filter": { "_id": "a" }, "update": set })),
        ("update", json!({ "filter": { "_id": "a" }, "update": [set] })),
    ] {
        let body = server.call(&root, tool, into(arguments)).await;
        assert_eq!(body["error"]["data"]["error"], "document_too_large", "{tool}: {body}");
        let message = body["error"]["message"].as_str().unwrap_or_default();
        assert!(message.contains("bytes of this member's memory"), "{tool}: {message}");
    }
    let found = server.call_ok(&root, "find", into(json!({}))).await;
    assert_eq!(found["count"], 1, "nothing of them is stored: {found}");

    server.engine.set_merge_state_memory(100_000_000);
    server.call_ok(&root, "insert", into(json!({ "document": wide }))).await;
    server.engine.set_merge_state_memory(1_000_000);
    server.call_ok(&root, "delete", into(json!({ "filter": { "_id": "w" } }))).await;
}

// ---------------------------------------------------------------------------
// The request deadline (ADR-099, ADR-151)
// ---------------------------------------------------------------------------

fn limits_of(seconds: u64) -> kimmy_api::RequestLimits {
    kimmy_api::RequestLimits {
        request_timeout: std::time::Duration::from_secs(seconds),
        ..Default::default()
    }
}

/// **A write over MCP waits for the writer no longer than REST does.** The writer is held,
/// as by a bulk load or an index build; a tool call that needs it used to wait for as long
/// as the hold lasted and the client saw a hang. It now ends at the request deadline with
/// the answer REST gives (`503 timeout`, ADR-151), as a tool result the model reads, and
/// nothing is written. This also proves the deadline's scopes reach the tool: rmcp runs it
/// in its own task, not the HTTP handler's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_tool_waits_for_a_held_writer_no_longer_than_the_deadline() {
    let server = Server::start_with(limits_of(1)).await;
    seed(&server);
    let root = server.root();
    let hold = server.engine.hold_writer(kimmy_storage::WriterHolder::Bulk);

    let began = std::time::Instant::now();
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        server.call(
            &root,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"late","x":1}}),
        ),
    )
    .await
    .expect("the call ended on the deadline and did not wait for the writer");
    let took = began.elapsed();
    drop(hold);

    assert!(body["error"].is_null(), "a tool result, not a protocol error: {body}");
    assert_eq!(body["result"]["isError"], true, "{body}");
    let envelope = &body["result"]["structuredContent"];
    assert_eq!(envelope["error"], "timeout", "{body}");
    assert_eq!(envelope["retry"], "wait");
    assert!(
        took >= std::time::Duration::from_millis(900) && took < std::time::Duration::from_secs(10),
        "{took:?}"
    );
    // Nothing was written, and with the writer free the same call succeeds.
    let after =
        server.call_ok(&root, "count", json!({"database":"sales","collection":"orders"})).await;
    assert_eq!(after["count"], 3);
    let again = server
        .call(
            &root,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"_id":"late","x":1}}),
        )
        .await;
    assert!(again["result"]["isError"].is_null() || again["result"]["isError"] == false, "{again}");
}

/// The answer is the one REST gives the same condition: the same code, class and wording.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_timeout_answer_over_mcp_is_the_one_rest_gives() {
    let server = Server::start_with(limits_of(1)).await;
    seed(&server);
    let root = server.root();
    let hold = server.engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        server.call(
            &root,
            "insert",
            json!({"database":"sales","collection":"orders","document":{"x":1}}),
        ),
    )
    .await
    .expect("ended on the deadline");
    drop(hold);
    let message = body["result"]["structuredContent"]["message"].as_str().unwrap().to_string();
    let rest = kimmy_api::ApiError::writer_busy(std::time::Duration::from_secs(1));
    assert_eq!(message, rest.message, "one wording for both transports");
    assert_eq!(body["result"]["structuredContent"]["retry"], rest.retry().as_str());
}

/// **A slow aggregation over MCP is cut at the deadline** (ADR-266), as it is over REST:
/// the pipeline never yields, so the future's timeout could not end it, and it holds a
/// worker for as long as it runs. It now stops itself at the deadline and answers the same
/// tool result, `503 timeout`'s envelope; the node serves the next call at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_aggregate_tool_call_is_cut_at_the_deadline_and_frees_its_worker() {
    let server = Server::start_with(limits_of(1)).await;
    seed(&server);
    let root = server.root();
    // Ten million steps a document, in a few loops none of which yields.
    let inner = json!({ "$reduce": { "input": { "$range": [0, 100_000] }, "initialValue": 0,
                                       "in": { "$add": ["$$value", 1] } } });
    let pipeline = json!([{ "$project": { "s": { "$reduce": {
        "input": { "$range": [0, 100] }, "initialValue": 0,
        "in": { "$add": ["$$value", inner] } } } } }]);
    let began = std::time::Instant::now();
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        server.call(
            &root,
            "aggregate",
            json!({"database":"sales","collection":"orders","pipeline":pipeline}),
        ),
    )
    .await
    .expect("the call ended at the deadline and did not run to its end");
    let took = began.elapsed();
    assert!(body["error"].is_null(), "a tool result, not a protocol error: {body}");
    assert_eq!(body["result"]["isError"], true, "{body}");
    let envelope = &body["result"]["structuredContent"];
    assert_eq!(envelope["error"], "timeout", "{body}");
    assert_eq!(envelope["retry"], "wait");
    assert_eq!(
        envelope["message"],
        kimmy_api::ApiError::timeout(std::time::Duration::from_secs(1)).message,
        "the wording REST gives"
    );
    assert!(took < std::time::Duration::from_secs(15), "cut promptly: {took:?}");
    let after = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.call_ok(&root, "count", json!({"database":"sales","collection":"orders"})),
    )
    .await
    .expect("the next call is served");
    assert_eq!(after["count"], 3);
}

/// What a raw exchange answered: the status line's code and the JSON body, if any.
fn answer(raw: &[u8]) -> (u16, Value) {
    let text = String::from_utf8_lossy(raw).into_owned();
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    (status, parse_body(head, body))
}

/// A POST to `/mcp` whose body is sent in two parts, `pause` apart, and what the server answered.
async fn slow_post(
    server: &Server,
    token: &str,
    body: &Value,
    pause: std::time::Duration,
    complete: bool,
) -> (u16, Value, std::time::Duration) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let host = server.base.strip_prefix("http://").unwrap();
    let payload = body.to_string();
    let (first, rest) = payload.split_at(payload.len() / 2);
    let head = format!(
        "POST /mcp HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
         Content-Type: application/json\r\nAccept: application/json, text/event-stream\r\n\
         Authorization: Bearer {token}\r\nContent-Length: {}\r\n\r\n{first}",
        payload.len()
    );
    let began = std::time::Instant::now();
    let stream = tokio::net::TcpStream::connect(host).await.unwrap();
    let (mut read, mut write) = stream.into_split();
    write.write_all(head.as_bytes()).await.unwrap();
    // The rest of the body follows in its own time, beside the wait for the answer.
    let rest = rest.to_string();
    let sender = tokio::spawn(async move {
        tokio::time::sleep(pause).await;
        if complete {
            let _ = write.write_all(rest.as_bytes()).await;
        }
        write
    });
    let mut raw = Vec::new();
    let ended =
        tokio::time::timeout(std::time::Duration::from_secs(20), read.read_to_end(&mut raw)).await;
    assert!(ended.is_ok(), "the server held a connection whose body never completed");
    sender.abort();
    let (status, json) = answer(&raw);
    (status, json, began.elapsed())
}

fn insert_call(id: &str) -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"insert","arguments":
        {"database":"sales","collection":"orders","document":{"_id": id, "x": 1}}}})
}

/// A body that does not arrive in time is the request deadline, answered as REST answers
/// it: `503`, `timeout`, `retry: wait`, not rmcp's plain-text 500. Both a body cut off
/// and a complete, valid one sent slower than the limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_that_does_not_arrive_in_time_is_answered_503_timeout() {
    let server = Server::start_with(limits_of(1)).await;
    seed(&server);
    let root = server.root();
    // Cut off after its start: the rest never comes.
    let (status, json, took) =
        slow_post(&server, &root, &insert_call("cut"), std::time::Duration::from_secs(4), false)
            .await;
    assert_eq!(status, 503, "{json}");
    assert_eq!(json["error"], "timeout", "{json}");
    assert_eq!(json["retry"], "wait");
    assert!(took < std::time::Duration::from_secs(4), "{took:?}");
    // Complete and valid, but over the limit: cut like the other.
    let (status, json, _) = slow_post(
        &server,
        &root,
        &insert_call("slow"),
        std::time::Duration::from_millis(1600),
        true,
    )
    .await;
    assert_eq!(status, 503, "{json}");
    assert_eq!(json["error"], "timeout");
    // Nothing ran: neither document is there.
    let count =
        server.call_ok(&root, "count", json!({"database":"sales","collection":"orders"})).await;
    assert_eq!(count["count"], 3);
}

/// **One deadline over body and call, as on REST.** A body that took most of the time
/// leaves the call only the rest: the writer is held, the limit is 3 s, the body takes 2 s,
/// and the answer comes at about 3 s, not 5.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_body_leaves_the_call_less_time() {
    let server = Server::start_with(limits_of(3)).await;
    seed(&server);
    let root = server.root();
    let hold = server.engine.hold_writer(kimmy_storage::WriterHolder::Bulk);
    let (status, json, took) =
        slow_post(&server, &root, &insert_call("late"), std::time::Duration::from_secs(2), true)
            .await;
    drop(hold);
    assert_eq!(status, 200, "{json}");
    assert_eq!(json["result"]["isError"], true, "{json}");
    assert_eq!(json["result"]["structuredContent"]["error"], "timeout");
    let message = json["result"]["structuredContent"]["message"].as_str().unwrap();
    assert!(
        message.contains("of the 3 s request deadline"),
        "the wait is named beside the setting, not as the setting: {message}"
    );
    assert!(
        took >= std::time::Duration::from_millis(2900)
            && took < std::time::Duration::from_millis(4300),
        "the body and the call share the 3 s: {took:?}"
    );
}

/// **A filtered vector search whose keyed join outlasts the deadline answers `timeout`**
/// (ADR-241), over MCP as over REST. The graph is built over 300 documents and the filter
/// admits only 100 written after it, so the search gives way to the keyed join, which reads
/// the request's deadline. The deadline is 1 ms: gone by the time the join starts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyed_join_past_the_deadline_answers_timeout() {
    use kimmy_core::{ChunkConfig, DocId, Metric, ProviderConfig, VectorConfig, VectorRecord};
    let server = Server::start().await;
    let meta = server.engine.create_collection("kb", "joined").unwrap();
    server
        .engine
        .configure_vectors(
            "kb",
            "joined",
            VectorConfig {
                fields: vec!["text".into()],
                provider: ProviderConfig::Byo {},
                dim: 2,
                metric: Metric::Cosine,
                chunk: ChunkConfig::default(),
                document_prefix: None,
                query_prefix: None,
            },
        )
        .unwrap();
    let shadow = server.engine.vector_collection("kb", "joined").unwrap().unwrap();
    let add = |i: i64, tag: i64| {
        server
            .engine
            .insert(&meta, bson::doc! { "_id": i, "tag": tag, "text": format!("d{i}") })
            .unwrap();
        let record = VectorRecord {
            source: DocId::Int64(i),
            chunk: 0,
            source_hlc: kimmy_core::Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: kimmy_core::Hlc::new(1, 0),
            source_oldest: None,
            vector: vec![(i as f32 * 0.37).cos(), (i as f32 * 0.37).sin()],
            text: format!("d{i}c0"),
            config: None,
            text_fp: None,
        };
        server.engine.put_vectors(&shadow, &DocId::Int64(i), &[record]).unwrap();
    };
    for i in 0..300 {
        add(i, 0);
    }
    let root = server.root();
    let search = json!({"database":"kb","collection":"joined","vector":[1.0, 0.0],"k":5,
                        "filter":{"tag":99}});
    // The first search is a scan and queues the graph's build; let it finish.
    let first = server
        .call_ok(
            &root,
            "vector_search",
            json!({"database":"kb","collection":"joined","vector":[1.0, 0.0],"k":5}),
        )
        .await;
    assert!(first["matches"].is_array(), "{first}");
    server.state.vectors.settle();
    for i in 300..400 {
        add(i, 99);
    }
    // Inside its time the filtered search answers.
    let inside = server.call_ok(&root, "vector_search", search.clone()).await;
    assert!(!inside.to_string().is_empty());
    // With no time left it answers `timeout`, as a result.
    let tight = server
        .again(kimmy_api::RequestLimits {
            request_timeout: std::time::Duration::from_millis(1),
            ..Default::default()
        })
        .await;
    let body = tight.call(&root, "vector_search", search).await;
    assert_eq!(body["result"]["isError"], true, "{body}");
    assert_eq!(body["result"]["structuredContent"]["error"], "timeout", "{body}");
}

/// **An embedding provider that never answers is cut at the configured seconds**, over MCP:
/// a text query behind `vector_search` awaits the provider, and the tool call is abandoned at
/// the deadline with the `timeout` result, a second here, not the provider client's own bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_embedding_provider_that_never_answers_is_cut_at_the_deadline() {
    use kimmy_core::{ChunkConfig, Metric, ProviderConfig, VectorConfig};
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/embed", silent.local_addr().unwrap());
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = silent.accept().await {
            held.push(socket);
        }
    });
    let providers = kimmy_vector::ProviderPolicy::new(
        kimmy_vector::policy::default_allowed_key_env(),
        vec!["127.0.0.1".into()],
        false,
        Default::default(),
    )
    .unwrap();
    let server = Server::start_providers(limits_of(1), providers).await;
    server.engine.create_collection("kb", "embedded").unwrap();
    server
        .engine
        .configure_vectors(
            "kb",
            "embedded",
            VectorConfig {
                fields: vec!["text".into()],
                provider: ProviderConfig::CustomHttp { endpoint, api_key_env: None },
                dim: 2,
                metric: Metric::Cosine,
                chunk: ChunkConfig::default(),
                document_prefix: None,
                query_prefix: None,
            },
        )
        .unwrap();
    // A stored vector, so the search gets as far as embedding the query.
    let meta = server.engine.get_collection("kb", "embedded").unwrap();
    let shadow = server.engine.vector_collection("kb", "embedded").unwrap().unwrap();
    server.engine.insert(&meta, bson::doc! { "_id": "a", "text": "green paint" }).unwrap();
    let source = kimmy_core::DocId::String("a".into());
    let stamp = server.engine.document_stamp(&meta, &source).unwrap().unwrap();
    server
        .engine
        .put_vectors(
            &shadow,
            &source,
            &[kimmy_core::VectorRecord {
                source: source.clone(),
                chunk: 0,
                source_hlc: stamp.hlc,
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: stamp.hlc,
                source_oldest: None,
                vector: vec![1.0, 0.0],
                text: "green paint".into(),
                config: None,
                text_fp: None,
            }],
        )
        .unwrap();
    let root = server.root();
    let began = std::time::Instant::now();
    let body = tokio::time::timeout(
        std::time::Duration::from_secs(20),
        server.call(
            &root,
            "vector_search",
            json!({"database":"kb","collection":"embedded","query":"red apple","k":3}),
        ),
    )
    .await
    .expect("abandoned at the deadline, not left to the provider");
    let took = began.elapsed();
    assert_eq!(body["result"]["isError"], true, "{body}");
    assert_eq!(body["result"]["structuredContent"]["error"], "timeout", "{body}");
    assert!(
        took >= std::time::Duration::from_millis(900) && took < std::time::Duration::from_secs(8),
        "{took:?}"
    );
}

/// **A schema-change confirmation that hears from no one is capped, not a timeout**:
/// `create_index` over MCP with a confirmer that never answers returns the index and lists
/// the member as pending, within the deadline, and is not `isError`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_confirmation_that_hears_from_no_one_is_pending_and_not_a_timeout() {
    let server = Server::start_with(limits_of(2)).await;
    seed(&server);
    let member = kimmy_core::NodeId::from_bytes([9; 16]);
    server.state.set_ddl_confirmer(Arc::new(move |_entry, cap| {
        Box::pin(async move {
            // Honours the cap it is given, as the daemon's does: no time, ready at once; else
            // it waits for the whole cap and reports the member pending. With no cap it
            // would wait for its own long deadline.
            match cap {
                Some(cap) if cap.is_zero() => {}
                Some(cap) => tokio::time::sleep(cap).await,
                None => tokio::time::sleep(std::time::Duration::from_secs(30)).await,
            }
            let mut found = kimmy_api::DdlConfirmation::default();
            found.pending.push((member, "no answer".into()));
            found
        })
    }));
    let root = server.root();
    let began = std::time::Instant::now();
    let body = server
        .call(
            &root,
            "create_index",
            json!({"database":"sales","collection":"orders","fields":[{"path":"status"}]}),
        )
        .await;
    let took = began.elapsed();
    assert!(body["result"]["isError"].is_null() || body["result"]["isError"] == false, "{body}");
    let confirmation = &body["result"]["structuredContent"]["confirmation"];
    assert!(
        confirmation["pending"].as_array().is_some_and(|p| !p.is_empty()),
        "the member is listed as pending: {body}"
    );
    assert!(took < std::time::Duration::from_secs(5), "{took:?}");
    assert!(!server.engine.list_indexes("sales", "orders").unwrap().is_empty(), "the index exists");
}

/// C1 (ADR-272, decision 7): a tool call refused with `swap_in_progress` leaves as a JSON-RPC error inside an HTTP `200`, so the middleware
/// that counts REST refusals never sees it; the MCP exit counts it, once.
#[tokio::test]
async fn a_tool_call_refused_swap_in_progress_moves_the_refused_series_by_exactly_one() {
    let server = Server::start().await;
    seed(&server);
    let engine = &server.engine;
    // a binding from another member for `sales.orders`, known ahead of its position: the name is superseded and not yet visible here.
    // A binding is valid only from the origin of its stage's creation, so the other member makes the stage too, and both come from it
    let dir = tempfile::tempdir().expect("a temporary directory");
    let writer = kimmy_storage::Engine::open(&dir.path().join("kimmy.redb"))
        .expect("premise: the other member's engine opens");
    writer
        .create_stage(
            "sales",
            "orders.__stg.mcp",
            kimmy_core::MergePolicy::Document,
            kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0),
        )
        .expect("premise: a stage is created under the name");
    let creation = writer
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .expect("premise: the oplog is readable")
        .entries
        .into_iter()
        .find(|e| {
            e.kind == kimmy_core::OpKind::CreateCollection
                && e.collection == kimmy_core::CollectionId::derive("sales", "orders.__stg.mcp")
        })
        .expect("premise: the stage's creation entry is in the oplog");
    engine.apply_batch(std::slice::from_ref(&creation)).expect("premise: the stage arrives here");
    let bind = kimmy_core::OplogEntry {
        stamp: kimmy_core::Stamp::new(
            creation.stamp.hlc.successor(),
            writer.node_id(),
            writer.epoch(),
        ),
        kind: kimmy_core::OpKind::BindCollection,
        collection: kimmy_core::CollectionId::derive("sales", "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::CollectionBind {
                db: "sales".into(),
                name: "orders".into(),
                physical: "orders.__stg.mcp".into(),
            })
            .expect("the binding encodes"),
        ),
        meta: None,
    };
    writer.advance_clock_past(&bind.stamp);
    engine.apply_batch(std::slice::from_ref(&bind)).expect("premise: the binding is known here");

    let before = server.refused().await;
    let body = server
        .call(
            &server.root(),
            "insert",
            json!({"database": "sales", "collection": "orders", "document": {"_id": "z"}}),
        )
        .await;
    assert!(
        body["error"].to_string().contains("swap_in_progress"),
        "premise: the call is refused with swap_in_progress as a protocol error: {body}"
    );
    let after = server.refused().await;
    assert_eq!(
        [after[0] - before[0], after[1] - before[1], after[2] - before[2]],
        [0, 1, 0],
        "one refusal over MCP moves swap_in_progress by one (the middleware saw an HTTP 200 and counted nothing) and the others by none"
    );
}

/// A stage is not in MCP (ADR-272, decision 15): the tool's answer and a resource's `schema` carry no `unboundStages`, no
/// `physicalId` and no stage name, while the same member holds an unbound stage of the collection (which REST lists, and a test of the REST route pins).
#[tokio::test]
async fn describe_collection_and_the_resource_carry_no_unbound_stage() {
    let server = Server::start().await;
    seed(&server);
    let token = server.root();
    let deadline = kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 600_000, 0);
    let stage = server
        .engine
        .create_stage("sales", "orders.__stg.mcp1", kimmy_core::MergePolicy::Document, deadline)
        .unwrap();
    server.engine.insert(&stage, bson::doc! { "_id": "s1" }).unwrap();

    let described = server
        .call_ok(&token, "describe_collection", json!({"database":"sales","collection":"orders"}))
        .await;
    assert!(described.get("unboundStages").is_none(), "tool: {described}");
    assert!(described.get("physicalId").is_none(), "tool: {described}");
    assert_eq!(described["collection"], "orders");
    let (_, body) = server
        .rpc(
            Some(&token),
            json!({"jsonrpc":"2.0","id":1,"method":"resources/read","params":{"uri":"kimmy://sales/orders"}}),
        )
        .await;
    let text = body["result"]["contents"][0]["text"].as_str().unwrap_or_default().to_string();
    assert!(!text.is_empty(), "premise: the resource answered: {body}");
    assert!(
        !text.contains("unboundStages") && !text.contains("physicalId") && !text.contains("__stg"),
        "resource: {text}"
    );
}

#[tokio::test]
async fn durable_cursors_collection_is_hidden_from_mcp_resources() {
    let server = Server::start().await;
    seed(&server);
    let meta = server
        .engine
        .create_system_collection(
            kimmy_api::durable_cursors::CURSORS_DB,
            kimmy_api::durable_cursors::CURSORS_COLLECTION,
        )
        .unwrap();
    server.engine.insert(&meta, bson::doc! { "_id": "cursor:sales/orders/worker" }).unwrap();

    let token = server.root();
    let (status, body) =
        server.rpc(Some(&token), json!({"jsonrpc":"2.0","id":1,"method":"resources/list"})).await;
    assert_eq!(status, 200, "{body}");
    let uris: Vec<&str> = body["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|r| r["uri"].as_str())
        .collect();
    assert!(uris.contains(&"kimmy://sales/orders"), "user collection is listed: {uris:?}");
    assert!(
        !uris.iter().any(|u| u.contains("__durable_cursors") || u.contains("__kimmy")),
        "__kimmy.__durable_cursors must be hidden from MCP resources: {uris:?}"
    );
}

#[tokio::test]
async fn summary_shadow_resource_description_status_and_inherited_rbac() {
    let server = Server::start().await;
    server.engine.create_collection("app", "chats").unwrap();
    let cfg = kimmy_core::SummaryConfig {
        group_by: Some("conversation_id".into()),
        order_by: None,
        fields: Some(vec!["text".into()]),
        instructions: None,
        output_schema: None,
        provider: kimmy_core::SummaryProviderConfig::OpenAi {
            model: "gpt-4o-mini".into(),
            endpoint: None,
            api_key_env: "OPENAI_API_KEY".into(),
            max_output_tokens: Some(256),
        },
        compaction: kimmy_core::SummaryCompactionConfig::default(),
    };
    server.engine.configure_summaries("app", "chats", cfg.clone()).unwrap();
    let shadow = server.engine.get_collection("app", "chats.__summaries").unwrap();
    server
        .engine
        .insert(
            &shadow,
            bson::doc! {
                "_id": "conv-1",
                "groupKey": "conv-1",
                "status": "current",
                "summary": "Customer asked about deployment.",
                "configFingerprint": cfg.fingerprint_hex(),
                "incrementalCount": 0_i64,
                "compactionMode": "full",
            },
        )
        .unwrap();

    // A caller with read on `app.chats` discovers `chats.__summaries` in resources/list,
    // reads status via `get_summary_status`, queries `chats.__summaries` via `find`, and
    // is refused direct writes to `chats.__summaries`.
    let reader = server.token("reader", vec![Grant::new("app", "chats", vec![Action::Read])]);
    let (status, res_body) =
        server.rpc(Some(&reader), json!({"jsonrpc":"2.0","id":1,"method":"resources/list"})).await;
    assert_eq!(status, 200, "{res_body}");
    let resources = res_body["result"]["resources"].as_array().unwrap();
    let chats_res =
        resources.iter().find(|r| r["uri"] == "kimmy://app/chats").expect("chats resource listed");
    let desc = chats_res["description"].as_str().unwrap();
    assert!(
        desc.contains("summary shadow enabled (chats.__summaries)"),
        "describe_briefly must name chats.__summaries: {desc}"
    );
    assert!(
        !resources.iter().any(|r| r["uri"].as_str().unwrap_or("").contains(".__summaries")),
        "shadow itself is omitted from default resource listing: {resources:?}"
    );

    let status_out = server
        .call_ok(&reader, "get_summary_status", json!({"database": "app", "collection": "chats"}))
        .await;
    assert_eq!(status_out["enabled"], true);
    assert_eq!(status_out["shadow"], "chats.__summaries");
    assert_eq!(status_out["configFingerprint"], cfg.fingerprint_hex());
    assert_eq!(status_out["ownedByThisNode"], true);
    assert_eq!(status_out["majorityBlocked"], false);
    assert_eq!(status_out["groups"], json!({"total": 1, "current": 1, "stale": 0, "error": 0}));

    let found = server
        .call_ok(&reader, "find", json!({"database": "app", "collection": "chats.__summaries"}))
        .await;
    assert_eq!(found["documents"].as_array().unwrap().len(), 1);
    assert_eq!(found["documents"][0]["_id"], "conv-1");

    // Superuser direct insert to chats.__summaries is refused as a read-only shadow.
    let root = server.root();
    let refused = server
        .call(
            &root,
            "insert",
            json!({"database": "app", "collection": "chats.__summaries", "document": {"_id": "x"}}),
        )
        .await;
    assert_eq!(
        refused["error"]["data"]["error"], "bad_request",
        "direct insert to summary shadow must fail: {refused}"
    );
}
