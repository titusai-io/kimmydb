//! End-to-end integration tests for collection-scoped semantic subscriptions on WebSocket `watch`
//! and webhooks (matching, multi-chunk dedup, scalar `filter` AND, oplog replay, `VectorConfig`
//! invalidation, RBAC, validation, and per-collection cap enforcement).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use kimmy_api::dispatch;
use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_auth::TokenIssuer;
use kimmy_storage::Engine;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";
const ROOT_PASSWORD: &str = "root-password";

struct Server {
    base: String,
    state: kimmy_api::SharedState,
    engine: Arc<Engine>,
    _dir: tempfile::TempDir,
}

struct Res {
    status: u16,
    body: Value,
}

impl Server {
    async fn start() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).expect("open"));
        let users = kimmy_auth::UserStore::open(&engine).expect("open users");
        users.bootstrap_root(&engine, "root", ROOT_PASSWORD).expect("bootstrap root");
        let tokens = TokenIssuer::new(SECRET, 3600).expect("issuer");
        let providers = kimmy_vector::ProviderPolicy::new(
            kimmy_vector::policy::default_allowed_key_env(),
            vec!["127.0.0.1".into()],
            false,
            Default::default(),
        )
        .expect("provider policy");
        let state = kimmy_api::state_with_policies(
            Arc::clone(&engine),
            tokens,
            false,
            kimmy_api::RateLimits::disabled(),
            EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
            providers,
        )
        .expect("state");

        let limits = kimmy_api::RequestLimits {
            request_timeout: Duration::from_secs(3600),
            ..kimmy_api::RequestLimits::default()
        };
        let app = kimmy_api::router_with_limits(Arc::clone(&state), None, limits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        Self { base: format!("http://{addr}"), state, engine, _dir: dir }
    }

    async fn request(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<Value>,
    ) -> Res {
        let host = self.base.strip_prefix("http://").expect("http url");
        let payload = body.map(|b| b.to_string()).unwrap_or_default();
        let mut req = format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        );
        if let Some(token) = token {
            req.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        req.push_str("\r\n");
        req.push_str(&payload);

        let mut stream = TcpStream::connect(host).await.expect("connect");
        stream.write_all(req.as_bytes()).await.expect("write");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read");
        let text = String::from_utf8_lossy(&raw);
        let (head, body_str) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
        let status = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .expect("http status");
        let body = serde_json::from_str(body_str).unwrap_or(Value::Null);
        Res { status, body }
    }

    async fn get(&self, path: &str, token: Option<&str>) -> Res {
        self.request("GET", path, token, None).await
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> Res {
        self.request("POST", path, token, Some(body)).await
    }

    async fn put(&self, path: &str, token: Option<&str>, body: Value) -> Res {
        self.request("PUT", path, token, Some(body)).await
    }

    async fn patch(&self, path: &str, token: Option<&str>, body: Value) -> Res {
        self.request("PATCH", path, token, Some(body)).await
    }

    async fn delete(&self, path: &str, token: Option<&str>) -> Res {
        self.request("DELETE", path, token, None).await
    }

    async fn login(&self, user: &str, password: &str) -> String {
        let res =
            self.post("/v1/auth/login", None, json!({ "user": user, "password": password })).await;
        assert_eq!(res.status, 200, "login failed: {}", res.body);
        res.body["token"].as_str().expect("token").to_string()
    }

    async fn create_collection_with_byo_vectors(
        &self,
        token: &str,
        db: &str,
        coll: &str,
        dim: usize,
        metric: &str,
    ) {
        let res = self
            .post(&format!("/v1/db/{db}/collections"), Some(token), json!({ "name": coll }))
            .await;
        assert!(res.status == 200 || res.status == 201, "create coll: {} {}", res.status, res.body);
        let res = self
            .post(
                &format!("/v1/db/{db}/coll/{coll}/vector"),
                Some(token),
                json!({
                    "fields": ["body"],
                    "provider": { "kind": "byo" },
                    "dim": dim,
                    "metric": metric,
                }),
            )
            .await;
        assert_eq!(res.status, 200, "configure vectors: {} {}", res.status, res.body);
    }

    async fn insert_doc(&self, token: &str, db: &str, coll: &str, doc: Value) {
        let res = self.post(&format!("/v1/db/{db}/coll/{coll}/docs"), Some(token), doc).await;
        assert!(res.status == 200 || res.status == 201, "insert doc: {} {}", res.status, res.body);
    }

    async fn put_vectors(&self, token: &str, db: &str, coll: &str, id: &str, chunks: Value) {
        let res = self
            .put(&format!("/v1/db/{db}/coll/{coll}/docs/{id}/vectors"), Some(token), chunks)
            .await;
        assert_eq!(res.status, 200, "put vectors: {} {}", res.status, res.body);
    }

    async fn ws_connect(&self, path: &str, token: &str) -> Result<TcpStream, (u16, String)> {
        let host = self.base.strip_prefix("http://").expect("http url");
        let mut stream = TcpStream::connect(host).await.expect("connect");
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Version: 13\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Authorization: Bearer {token}\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.expect("write");
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte).await {
                Ok(0) | Err(_) => break,
                Ok(_) => head.push(byte[0]),
            }
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        let status = head
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .expect("handshake status");
        if status == 101 {
            return Ok(stream);
        }
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse().ok())?
            })
            .unwrap_or(0usize);
        let mut body = vec![0u8; length];
        let _ = stream.read_exact(&mut body).await;
        Err((status, String::from_utf8_lossy(&body).into_owned()))
    }
}

fn encode_query_param(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() * 3);
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

async fn next_ws_json(stream: &mut TcpStream) -> Option<Value> {
    let deadline = Duration::from_secs(5);
    loop {
        let mut header = [0u8; 2];
        match tokio::time::timeout(deadline, stream.read_exact(&mut header)).await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) => return None,
            Err(_) => panic!("timed out waiting for WebSocket frame"),
        }
        let opcode = header[0] & 0x0f;
        let mut len = u64::from(header[1] & 0x7f);
        if len == 126 {
            let mut ext = [0u8; 2];
            stream.read_exact(&mut ext).await.ok()?;
            len = u64::from(u16::from_be_bytes(ext));
        } else if len == 127 {
            let mut ext = [0u8; 8];
            stream.read_exact(&mut ext).await.ok()?;
            len = u64::from_be_bytes(ext);
        }
        let mut payload = vec![0u8; len as usize];
        if len > 0 {
            stream.read_exact(&mut payload).await.ok()?;
        }
        match opcode {
            1 => {
                let txt = String::from_utf8_lossy(&payload);
                return Some(serde_json::from_str(&txt).expect("valid json frame"));
            }
            8 => return None,
            _ => continue,
        }
    }
}

/// Start a tiny mock `custom_http` embedding server recording received inputs and returning
/// deterministic 3-dim vectors.
async fn start_mock_embedder(
    vector: Vec<f32>,
) -> (String, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let inputs = Arc::new(Mutex::new(Vec::<String>::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind embedder");
    let addr = listener.local_addr().expect("embedder addr");
    let c = Arc::clone(&calls);
    let inp = Arc::clone(&inputs);
    tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/embed",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let c = Arc::clone(&c);
                let inp = Arc::clone(&inp);
                let vector = vector.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    let texts = body["input"].as_array().cloned().unwrap_or_default();
                    let mut guard = inp.lock();
                    let mut embeddings = Vec::with_capacity(texts.len());
                    for t in texts {
                        if let Some(s) = t.as_str() {
                            guard.push(s.to_string());
                        }
                        embeddings.push(vector.clone());
                    }
                    axum::Json(json!({ "embeddings": embeddings }))
                }
            }),
        );
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/embed"), calls, inputs)
}

/// Start a local HTTP webhook receiver capturing every delivered batch.
async fn start_webhook_receiver() -> (String, Arc<Mutex<Vec<Value>>>) {
    let delivered = Arc::new(Mutex::new(Vec::<Value>::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind receiver");
    let addr = listener.local_addr().expect("receiver addr");
    let sink = Arc::clone(&delivered);
    tokio::spawn(async move {
        let app = axum::Router::new().route(
            "/hook",
            axum::routing::post(move |axum::Json(body): axum::Json<Value>| {
                let sink = Arc::clone(&sink);
                async move {
                    sink.lock().push(body);
                    axum::http::StatusCode::OK
                }
            }),
        );
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}/hook"), delivered)
}

async fn run_dispatch(
    server: &Server,
    backoff: &mut dispatch::Backoff,
) -> dispatch::DispatchOutcome {
    let client = reqwest::Client::new();
    let me = server.engine.node_id();
    let members = BTreeSet::from([me]);
    dispatch::dispatch_once(
        &server.state,
        &client,
        &server.state.egress,
        me,
        &members,
        backoff,
        dispatch::Limits::default(),
    )
    .await
}

#[tokio::test]
async fn ws_semantic_watch_filters_by_min_score_dedups_chunks_and_combines_scalar_filter() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    server.create_collection_with_byo_vectors(&tok, "app", "messages", 3, "cosine").await;

    let sem =
        encode_query_param(&json!({ "vector": [1.0, 0.0, 0.0], "minScore": 0.8 }).to_string());
    let filter = encode_query_param(&json!({ "priority": "high" }).to_string());
    let mut ws = server
        .ws_connect(&format!("/v1/db/app/coll/messages/watch?semantic={sem}&filter={filter}"), &tok)
        .await
        .expect("semantic ws connect");

    // 1. High similarity, wrong scalar filter -> skipped.
    server
        .insert_doc(
            &tok,
            "app",
            "messages",
            json!({ "_id": "low_prio", "priority": "low", "body": "a" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "messages",
            "low_prio",
            json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "a" }]),
        )
        .await;

    // 2. Low similarity, matching scalar filter -> skipped.
    server
        .insert_doc(
            &tok,
            "app",
            "messages",
            json!({ "_id": "orthogonal", "priority": "high", "body": "b" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "messages",
            "orthogonal",
            json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "b" }]),
        )
        .await;

    // 3. Multi-chunk matching doc -> must emit ONCE with best chunk (chunk 1, score ~0.98).
    server
        .insert_doc(
            &tok,
            "app",
            "messages",
            json!({ "_id": "multi", "priority": "high", "body": "c" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "messages",
            "multi",
            json!([
                { "chunk": 0, "vector": [0.6, 0.8, 0.0], "text": "c0" },
                { "chunk": 1, "vector": [0.98, 0.199, 0.0], "text": "c1" },
                { "chunk": 2, "vector": [0.85, 0.527, 0.0], "text": "c2" }
            ]),
        )
        .await;

    // 4. Follow-up matching doc so we prove `multi` produced only ONE event before `sentinel`.
    server
        .insert_doc(
            &tok,
            "app",
            "messages",
            json!({ "_id": "sentinel", "priority": "high", "body": "d" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "messages",
            "sentinel",
            json!([{ "chunk": 0, "vector": [0.9, 0.436, 0.0], "text": "d" }]),
        )
        .await;

    let ev1 = next_ws_json(&mut ws).await.expect("first semantic match");
    assert_eq!(ev1["operationType"], "semanticMatch", "{ev1}");
    assert_eq!(ev1["database"], "app", "{ev1}");
    assert_eq!(ev1["collection"], "messages", "{ev1}");
    assert_eq!(ev1["documentKey"]["_id"], "multi", "{ev1}");
    assert_eq!(ev1["document"]["body"], "c", "{ev1}");
    assert_eq!(ev1["chunkIndex"], 1, "{ev1}");
    assert!(ev1["score"].as_f64().unwrap() > 0.97, "{ev1}");
    assert!(ev1["vectorStamp"].is_string(), "{ev1}");
    assert!(ev1["resumeToken"].is_string(), "{ev1}");

    let ev2 = next_ws_json(&mut ws).await.expect("sentinel semantic match");
    assert_eq!(ev2["operationType"], "semanticMatch", "{ev2}");
    assert_eq!(ev2["documentKey"]["_id"], "sentinel", "{ev2}");
    assert_eq!(ev2["chunkIndex"], 0, "{ev2}");
}

#[tokio::test]
async fn ws_semantic_watch_embeds_query_text_once_with_prefix() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    let (endpoint, calls, inputs) = start_mock_embedder(vec![1.0, 0.0, 0.0]).await;

    let res = server.post("/v1/db/app/collections", Some(&tok), json!({ "name": "notes" })).await;
    assert!(res.status == 200 || res.status == 201);
    let res = server
        .post(
            "/v1/db/app/coll/notes/vector",
            Some(&tok),
            json!({
                "fields": ["text"],
                "provider": { "kind": "custom_http", "endpoint": endpoint },
                "dim": 3,
                "metric": "cosine",
                "query_prefix": "query: ",
            }),
        )
        .await;
    assert_eq!(res.status, 200, "{}", res.body);

    let sem =
        encode_query_param(&json!({ "query": "shipping delay", "minScore": 0.85 }).to_string());
    let mut ws = server
        .ws_connect(&format!("/v1/db/app/coll/notes/watch?semantic={sem}"), &tok)
        .await
        .expect("query semantic ws connect");

    assert_eq!(calls.load(Ordering::SeqCst), 1, "query text must be embedded once at handshake");
    assert_eq!(inputs.lock().as_slice(), &["query: shipping delay"]);

    server.insert_doc(&tok, "app", "notes", json!({ "_id": "n1", "text": "shipment late" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "notes",
            "n1",
            json!([{ "chunk": 0, "vector": [0.95, 0.312, 0.0], "text": "shipment late" }]),
        )
        .await;

    let ev = next_ws_json(&mut ws).await.expect("match");
    assert_eq!(ev["operationType"], "semanticMatch");
    assert_eq!(ev["documentKey"]["_id"], "n1");
    assert_eq!(calls.load(Ordering::SeqCst), 1, "scoring never re-calls the provider");
}

#[tokio::test]
async fn ws_semantic_watch_replays_from_start_and_resume_after() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    server.create_collection_with_byo_vectors(&tok, "app", "events", 3, "cosine").await;

    // Populate retained vector oplog entries BEFORE opening any stream.
    server.insert_doc(&tok, "app", "events", json!({ "_id": "e1", "body": "one" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "events",
            "e1",
            json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "one" }]),
        )
        .await;

    server.insert_doc(&tok, "app", "events", json!({ "_id": "e2", "body": "miss" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "events",
            "e2",
            json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "miss" }]),
        )
        .await;

    server.insert_doc(&tok, "app", "events", json!({ "_id": "e3", "body": "three" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "events",
            "e3",
            json!([
                { "chunk": 0, "vector": [0.5, 0.866, 0.0], "text": "t0" },
                { "chunk": 1, "vector": [0.96, 0.28, 0.0], "text": "t1" }
            ]),
        )
        .await;

    let sem =
        encode_query_param(&json!({ "vector": [1.0, 0.0, 0.0], "minScore": 0.8 }).to_string());
    let mut ws = server
        .ws_connect(&format!("/v1/db/app/coll/events/watch?from_start=true&semantic={sem}"), &tok)
        .await
        .expect("from_start semantic ws");

    let r1 = next_ws_json(&mut ws).await.expect("replay e1");
    assert_eq!(r1["documentKey"]["_id"], "e1", "{r1}");
    let resume_after_e1 = r1["resumeToken"].as_str().unwrap().to_string();

    let r2 = next_ws_json(&mut ws).await.expect("replay e3");
    assert_eq!(r2["documentKey"]["_id"], "e3", "{r2}");
    assert_eq!(r2["chunkIndex"], 1, "{r2}");
    drop(ws);

    // Resume after e1: must skip e1, replay e3, and then receive live e4.
    let mut ws2 = server
        .ws_connect(
            &format!(
                "/v1/db/app/coll/events/watch?resume_after={}&semantic={sem}",
                encode_query_param(&resume_after_e1)
            ),
            &tok,
        )
        .await
        .expect("resume_after semantic ws");

    let resumed = next_ws_json(&mut ws2).await.expect("resumed e3");
    assert_eq!(resumed["documentKey"]["_id"], "e3", "{resumed}");

    server.insert_doc(&tok, "app", "events", json!({ "_id": "e4", "body": "live" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "events",
            "e4",
            json!([{ "chunk": 0, "vector": [0.99, 0.141, 0.0], "text": "live" }]),
        )
        .await;

    let live = next_ws_json(&mut ws2).await.expect("live e4");
    assert_eq!(live["documentKey"]["_id"], "e4", "{live}");
}

#[tokio::test]
async fn ws_semantic_watch_invalidates_on_vector_config_change_and_disable() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    server.create_collection_with_byo_vectors(&tok, "app", "docs", 3, "cosine").await;

    let sem =
        encode_query_param(&json!({ "vector": [1.0, 0.0, 0.0], "minScore": 0.8 }).to_string());
    let mut ws = server
        .ws_connect(&format!("/v1/db/app/coll/docs/watch?semantic={sem}"), &tok)
        .await
        .expect("ws connect");

    // Reconfigure metric Cosine -> Dot.
    let reconf = server
        .post(
            "/v1/db/app/coll/docs/vector",
            Some(&tok),
            json!({
                "fields": ["body"],
                "provider": { "kind": "byo" },
                "dim": 3,
                "metric": "dot",
            }),
        )
        .await;
    assert_eq!(reconf.status, 200, "{}", reconf.body);

    let inv = next_ws_json(&mut ws).await.expect("invalidate frame");
    assert_eq!(inv["operationType"], "invalidate", "{inv}");
    assert_eq!(inv["reason"], "vectorConfigChanged", "{inv}");
    assert!(next_ws_json(&mut ws).await.is_none(), "socket must close after invalidate");

    // Open a new stream under Dot, then disable vectors -> also invalidates.
    let mut ws2 = server
        .ws_connect(&format!("/v1/db/app/coll/docs/watch?semantic={sem}"), &tok)
        .await
        .expect("ws2 connect");
    let dis = server.delete("/v1/db/app/coll/docs/vector", Some(&tok)).await;
    assert_eq!(dis.status, 200, "{}", dis.body);

    let inv2 = next_ws_json(&mut ws2).await.expect("disable invalidate");
    assert_eq!(inv2["operationType"], "invalidate", "{inv2}");
    assert_eq!(inv2["reason"], "vectorConfigChanged", "{inv2}");
    assert!(next_ws_json(&mut ws2).await.is_none(), "socket must close after disable invalidate");
}

#[tokio::test]
async fn semantic_webhook_delivers_matches_dedups_chunks_replays_and_invalidates_on_reconfig() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    server.create_collection_with_byo_vectors(&tok, "app", "alerts", 3, "cosine").await;
    let (hook_url, delivered) = start_webhook_receiver().await;

    let reg = server
        .post(
            "/v1/db/app/coll/alerts/webhooks",
            Some(&tok),
            json!({
                "url": hook_url,
                "filter": { "channel": "ops" },
                "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.8 },
            }),
        )
        .await;
    assert_eq!(reg.status, 200, "register semantic webhook: {}", reg.body);
    let wh_id = reg.body["id"].as_str().unwrap().to_string();

    // GET listing exposes public semantic spec and defaulted `semanticMatch` operation.
    let listed = server.get("/v1/db/app/coll/alerts/webhooks", Some(&tok)).await;
    assert_eq!(listed.status, 200);
    assert_eq!(listed.body["webhooks"][0]["operations"], json!(["semanticMatch"]));
    assert!(
        (listed.body["webhooks"][0]["semantic"]["minScore"].as_f64().unwrap() - 0.8).abs() < 1e-6,
        "{}",
        listed.body
    );

    // Write 3 documents BEFORE running dispatch (proves retained vector oplog replay on webhooks).
    server
        .insert_doc(
            &tok,
            "app",
            "alerts",
            json!({ "_id": "a1", "channel": "ops", "msg": "disk full" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "alerts",
            "a1",
            json!([
                { "chunk": 0, "vector": [0.5, 0.866, 0.0], "text": "c0" },
                { "chunk": 1, "vector": [0.82, 0.572, 0.0], "text": "c1" },
                { "chunk": 2, "vector": [0.99, 0.141, 0.0], "text": "c2" }
            ]),
        )
        .await;

    server
        .insert_doc(
            &tok,
            "app",
            "alerts",
            json!({ "_id": "a2", "channel": "ops", "msg": "unrelated" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "alerts",
            "a2",
            json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "unrelated" }]),
        )
        .await;

    server
        .insert_doc(
            &tok,
            "app",
            "alerts",
            json!({ "_id": "a3", "channel": "noise", "msg": "disk full" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "alerts",
            "a3",
            json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "disk full" }]),
        )
        .await;

    let mut backoff = dispatch::Backoff::default();
    let out = run_dispatch(&server, &mut backoff).await;
    assert_eq!(out.delivered, 1, "only a1 matches both semantic and scalar filter: {out:?}");
    {
        let batches = delivered.lock();
        assert_eq!(batches.len(), 1, "{batches:?}");
        let events = batches[0]["events"].as_array().unwrap();
        assert_eq!(events.len(), 1, "{events:?}");
        let ev = &events[0];
        assert_eq!(ev["operationType"], "semanticMatch", "{ev}");
        assert_eq!(ev["database"], "app", "{ev}");
        assert_eq!(ev["collection"], "alerts", "{ev}");
        assert_eq!(ev["documentKey"]["_id"], "a1", "{ev}");
        assert_eq!(ev["document"]["msg"], "disk full", "{ev}");
        assert_eq!(ev["chunkIndex"], 2, "{ev}");
        assert!(ev["score"].as_f64().unwrap() > 0.98, "{ev}");
        assert!(ev["vectorStamp"].is_string(), "{ev}");
    }

    // Second pass with no new writes delivers nothing (progress advanced cleanly).
    let out2 = run_dispatch(&server, &mut backoff).await;
    assert_eq!(out2.delivered, 0);
    assert_eq!(delivered.lock().len(), 1);

    // Reconfigure VectorConfig (Cosine -> Dot) -> next doc MUST NOT be scored under stale config,
    // and webhook must receive ONE `vectorConfigChanged` invalidate then pause until PATCHed.
    let reconf = server
        .post(
            "/v1/db/app/coll/alerts/vector",
            Some(&tok),
            json!({
                "fields": ["msg"],
                "provider": { "kind": "byo" },
                "dim": 3,
                "metric": "dot",
            }),
        )
        .await;
    assert_eq!(reconf.status, 200);

    server
        .insert_doc(
            &tok,
            "app",
            "alerts",
            json!({ "_id": "a4", "channel": "ops", "msg": "after reconfig" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "alerts",
            "a4",
            json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "after" }]),
        )
        .await;

    let _ = run_dispatch(&server, &mut backoff).await;
    {
        let batches = delivered.lock();
        assert_eq!(batches.len(), 2, "expected invalidate batch: {batches:?}");
        let ev = &batches[1]["events"][0];
        assert_eq!(ev["operationType"], "invalidate", "{ev}");
        assert_eq!(ev["reason"], "vectorConfigChanged", "{ev}");
    }

    // Listing reports semanticInvalidated, and another tick does not spam invalidate.
    let listed2 = server.get("/v1/db/app/coll/alerts/webhooks", Some(&tok)).await;
    assert_eq!(
        listed2.body["webhooks"][0]["semanticInvalidated"]["reason"],
        json!("vectorConfigChanged")
    );
    let _ = run_dispatch(&server, &mut backoff).await;
    assert_eq!(delivered.lock().len(), 2, "must not re-send invalidate on every tick");

    // PATCH webhook with updated semantic spec -> invalidation clears and new docs deliver!
    let patched = server
        .patch(
            &format!("/v1/db/app/coll/alerts/webhooks/{wh_id}"),
            Some(&tok),
            json!({ "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.9 } }),
        )
        .await;
    assert_eq!(patched.status, 200, "patch semantic webhook: {}", patched.body);
    assert!(patched.body.get("semanticInvalidated").is_none(), "{}", patched.body);

    server
        .insert_doc(
            &tok,
            "app",
            "alerts",
            json!({ "_id": "a5", "channel": "ops", "msg": "resumed" }),
        )
        .await;
    server
        .put_vectors(
            &tok,
            "app",
            "alerts",
            "a5",
            json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "resumed" }]),
        )
        .await;

    let out3 = run_dispatch(&server, &mut backoff).await;
    assert_eq!(
        out3.delivered, 2,
        "after PATCH to new VectorConfig, both a4 (embedded under new config while paused) and a5 \
         deliver cleanly with zero lost matches: {out3:?}"
    );
    let batches = delivered.lock();
    assert_eq!(batches.len(), 3, "{batches:?}");
    let events = batches[2]["events"].as_array().unwrap();
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(events[0]["operationType"], "semanticMatch", "{events:?}");
    assert_eq!(events[0]["documentKey"]["_id"], "a4", "{events:?}");
    assert_eq!(events[1]["operationType"], "semanticMatch", "{events:?}");
    assert_eq!(events[1]["documentKey"]["_id"], "a5", "{events:?}");
}

#[tokio::test]
async fn semantic_webhook_embeds_query_text_once_at_registration() {
    let server = Server::start().await;
    let tok = server.login("root", ROOT_PASSWORD).await;
    let (embed_url, calls, _) = start_mock_embedder(vec![1.0, 0.0, 0.0]).await;
    let (hook_url, delivered) = start_webhook_receiver().await;

    server.post("/v1/db/app/collections", Some(&tok), json!({ "name": "feed" })).await;
    let cfg = server
        .post(
            "/v1/db/app/coll/feed/vector",
            Some(&tok),
            json!({
                "fields": ["body"],
                "provider": { "kind": "custom_http", "endpoint": embed_url },
                "dim": 3,
                "metric": "cosine",
            }),
        )
        .await;
    assert_eq!(cfg.status, 200);

    let reg = server
        .post(
            "/v1/db/app/coll/feed/webhooks",
            Some(&tok),
            json!({
                "url": hook_url,
                "semantic": { "query": "outage alert", "minScore": 0.8 },
            }),
        )
        .await;
    assert_eq!(reg.status, 200, "{}", reg.body);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "embed query once at webhook registration");

    server.insert_doc(&tok, "app", "feed", json!({ "_id": "f1", "body": "region down" })).await;
    server
        .put_vectors(
            &tok,
            "app",
            "feed",
            "f1",
            json!([{ "chunk": 0, "vector": [0.95, 0.312, 0.0], "text": "region down" }]),
        )
        .await;

    let mut backoff = dispatch::Backoff::default();
    let out = run_dispatch(&server, &mut backoff).await;
    assert_eq!(out.delivered, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 1, "dispatcher never re-calls embedding provider");
    assert_eq!(delivered.lock()[0]["events"][0]["documentKey"]["_id"], "f1");
}

#[tokio::test]
async fn semantic_validation_scope_rbac_and_cap_enforcement() {
    let server = Server::start().await;
    server.state.set_max_semantic_subscriptions(2);
    let root = server.login("root", ROOT_PASSWORD).await;
    let (hook_url, _) = start_webhook_receiver().await;

    // Collection without VectorConfig -> 400 on both WS and webhook.
    server.post("/v1/db/app/collections", Some(&root), json!({ "name": "plain" })).await;
    let sem_q = encode_query_param(&json!({ "vector": [1.0, 0.0], "minScore": 0.5 }).to_string());
    let ws_err = server
        .ws_connect(&format!("/v1/db/app/coll/plain/watch?semantic={sem_q}"), &root)
        .await
        .unwrap_err();
    assert_eq!(ws_err.0, 400, "non-vector coll WS: {}", ws_err.1);

    let wh_err = server
        .post(
            "/v1/db/app/coll/plain/webhooks",
            Some(&root),
            json!({ "url": hook_url, "semantic": { "vector": [1.0, 0.0], "minScore": 0.5 } }),
        )
        .await;
    assert_eq!(wh_err.status, 400, "non-vector coll webhook: {}", wh_err.body);

    // Database and cluster scopes reject `semantic` and `operations=semanticMatch` with 400.
    for path in [
        format!("/v1/db/app/watch?semantic={sem_q}"),
        format!("/v1/watch?semantic={sem_q}"),
        "/v1/db/app/watch?operations=semanticMatch".to_string(),
        "/v1/watch?operations=semanticMatch".to_string(),
    ] {
        let err = server.ws_connect(&path, &root).await.unwrap_err();
        assert_eq!(err.0, 400, "scope {path}: {}", err.1);
    }

    // Configure BYO vectors (dim 3) on `app.vec`.
    server.create_collection_with_byo_vectors(&root, "app", "vec", 3, "cosine").await;

    // Invalid specs -> 400.
    for bad in [
        json!({ "vector": [1.0, 0.0], "minScore": 0.5 }), // wrong dim
        json!({ "vector": [1.0, 0.0, 0.0], "query": "hi", "minScore": 0.5 }), // both
        json!({ "minScore": 0.5 }),                       // neither
        json!({ "query": "   ", "minScore": 0.5 }),       // empty query
        json!({ "query": "hello", "minScore": 0.5 }),     // query on BYO-only collection
    ] {
        let q = encode_query_param(&bad.to_string());
        let err = server
            .ws_connect(&format!("/v1/db/app/coll/vec/watch?semantic={q}"), &root)
            .await
            .unwrap_err();
        assert_eq!(err.0, 400, "WS bad spec {bad}: {}", err.1);

        let wh = server
            .post(
                "/v1/db/app/coll/vec/webhooks",
                Some(&root),
                json!({ "url": hook_url, "semantic": bad }),
            )
            .await;
        assert_eq!(wh.status, 400, "webhook bad spec {bad}: {}", wh.body);
    }

    // Inconsistent operations vs semantic -> 400.
    let valid_sem =
        encode_query_param(&json!({ "vector": [1.0, 0.0, 0.0], "minScore": 0.5 }).to_string());
    assert_eq!(
        server
            .ws_connect(
                &format!("/v1/db/app/coll/vec/watch?semantic={valid_sem}&operations=insert"),
                &root
            )
            .await
            .unwrap_err()
            .0,
        400
    );
    assert_eq!(
        server
            .ws_connect("/v1/db/app/coll/vec/watch?operations=semanticMatch", &root)
            .await
            .unwrap_err()
            .0,
        400
    );

    // RBAC: watch-only and webhook-only users lack `search` -> 403 forbidden.
    let create_user = |name: &str, actions: Value| {
        json!({
            "user": name,
            "password": "user-password-1234",
            "grants": [{ "db": "app", "collection": "vec", "actions": actions }],
        })
    };
    assert_eq!(
        server
            .post("/v1/users", Some(&root), create_user("watch_only", json!(["watch"])))
            .await
            .status,
        201
    );
    assert_eq!(
        server
            .post("/v1/users", Some(&root), create_user("watch_search", json!(["watch", "search"])))
            .await
            .status,
        201
    );
    assert_eq!(
        server
            .post("/v1/users", Some(&root), create_user("hook_only", json!(["webhook"])))
            .await
            .status,
        201
    );
    assert_eq!(
        server
            .post(
                "/v1/users",
                Some(&root),
                create_user("hook_search", json!(["webhook", "search"]))
            )
            .await
            .status,
        201
    );

    let tok_watch_only = server.login("watch_only", "user-password-1234").await;
    let tok_watch_search = server.login("watch_search", "user-password-1234").await;
    let tok_hook_only = server.login("hook_only", "user-password-1234").await;
    let tok_hook_search = server.login("hook_search", "user-password-1234").await;

    assert_eq!(
        server
            .ws_connect(&format!("/v1/db/app/coll/vec/watch?semantic={valid_sem}"), &tok_watch_only)
            .await
            .unwrap_err()
            .0,
        403
    );
    assert_eq!(
        server
            .post(
                "/v1/db/app/coll/vec/webhooks",
                Some(&tok_hook_only),
                json!({ "url": hook_url, "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.5 } }),
            )
            .await
            .status,
        403
    );

    // A webhook-only user can register a plain webhook, but PATCHing `semantic` onto it -> 403.
    let plain_wh = server
        .post("/v1/db/app/coll/vec/webhooks", Some(&tok_hook_only), json!({ "url": hook_url }))
        .await;
    assert_eq!(plain_wh.status, 200, "{}", plain_wh.body);
    let plain_wh_id = plain_wh.body["id"].as_str().unwrap().to_string();
    assert_eq!(
        server
            .patch(
                &format!("/v1/db/app/coll/vec/webhooks/{plain_wh_id}"),
                Some(&tok_hook_only),
                json!({
                    "operations": ["semanticMatch"],
                    "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.5 },
                }),
            )
            .await
            .status,
        403
    );
    assert_eq!(
        server
            .delete(&format!("/v1/db/app/coll/vec/webhooks/{plain_wh_id}"), Some(&tok_hook_only))
            .await
            .status,
        200
    );

    // Cap = 2: 1 semantic webhook + 1 semantic WS watch fill the cap; 3rd is refused 429.
    let wh1 = server
        .post(
            "/v1/db/app/coll/vec/webhooks",
            Some(&tok_hook_search),
            json!({ "url": hook_url, "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.5 } }),
        )
        .await;
    assert_eq!(wh1.status, 200, "{}", wh1.body);

    let ws1 = server
        .ws_connect(&format!("/v1/db/app/coll/vec/watch?semantic={valid_sem}"), &tok_watch_search)
        .await
        .expect("ws1 within cap");

    // 3rd registration (WS or webhook) refused 429 rate_limited.
    let ws_over = server
        .ws_connect(&format!("/v1/db/app/coll/vec/watch?semantic={valid_sem}"), &tok_watch_search)
        .await
        .unwrap_err();
    assert_eq!(ws_over.0, 429, "WS over cap: {}", ws_over.1);

    let wh_over = server
        .post(
            "/v1/db/app/coll/vec/webhooks",
            Some(&tok_hook_search),
            json!({ "url": hook_url, "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.5 } }),
        )
        .await;
    assert_eq!(wh_over.status, 429, "webhook over cap: {}", wh_over.body);
    assert_eq!(wh_over.body["error"], "rate_limited");

    // Closing ws1 frees its slot so a 2nd semantic webhook succeeds.
    drop(ws1);
    let mut freed = false;
    for _ in 0..40 {
        let retry = server
            .post(
                "/v1/db/app/coll/vec/webhooks",
                Some(&tok_hook_search),
                json!({ "url": hook_url, "semantic": { "vector": [1.0, 0.0, 0.0], "minScore": 0.5 } }),
            )
            .await;
        if retry.status == 200 {
            freed = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(freed, "closing WS semantic watch should release its cap slot");
}
