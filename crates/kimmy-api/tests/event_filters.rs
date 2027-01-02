//! End-to-end tests for server-side `filter` and `operations` on WebSocket `watch`
//! (collection, database, and cluster scopes) and webhooks (create, update, and dispatch).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bson::doc;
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
        Self::start_with(Duration::from_secs(3600)).await
    }

    async fn start_with(request_timeout: Duration) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).expect("open"));
        let users = kimmy_auth::UserStore::open(&engine).expect("open users");
        users.bootstrap_root(&engine, "root", ROOT_PASSWORD).expect("bootstrap root");
        let tokens = TokenIssuer::new(SECRET, 3600).expect("issuer");
        let state = kimmy_api::state_with_egress(
            Arc::clone(&engine),
            tokens,
            false,
            kimmy_api::RateLimits::disabled(),
            EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        )
        .expect("state");

        let limits =
            kimmy_api::RequestLimits { request_timeout, ..kimmy_api::RequestLimits::default() };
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
            self.post("/v1/auth/login", None, json!({"user": user, "password": password})).await;
        assert_eq!(res.status, 200, "login failed: {:?}", res.body);
        res.body["token"].as_str().expect("token").to_string()
    }

    async fn root(&self) -> String {
        self.login("root", ROOT_PASSWORD).await
    }

    async fn create_user(&self, root: &str, name: &str, password: &str, grants: Value) -> String {
        let res = self
            .post(
                "/v1/users",
                Some(root),
                json!({ "user": name, "password": password, "grants": grants }),
            )
            .await;
        assert_eq!(res.status, 201, "create user {name}: {:?}", res.body);
        self.login(name, password).await
    }

    async fn handshake(&self, path: &str, token: &str) -> (u16, String, TcpStream) {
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
        (status, head, stream)
    }

    async fn refused(&self, path: &str, token: &str) -> (u16, Value) {
        let (status, head, mut stream) = self.handshake(path, token).await;
        let length = head
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length").then(|| value.trim().parse().ok())?
            })
            .unwrap_or(0usize);
        let mut body = vec![0u8; length];
        stream.read_exact(&mut body).await.expect("body");
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    async fn open_watch(&self, path: &str, token: &str) -> TcpStream {
        let (status, head, stream) = self.handshake(path, token).await;
        assert_eq!(status, 101, "expected 101 upgrade on {path}: {head}");
        stream
    }
}

fn pct_encode(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() * 2);
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

async fn read_event(stream: &mut TcpStream) -> Value {
    let text = tokio::time::timeout(Duration::from_secs(10), read_text_frame(stream))
        .await
        .expect("timed out waiting for change stream frame");
    serde_json::from_str(&text).expect("valid json frame")
}

async fn read_text_frame(stream: &mut TcpStream) -> String {
    let mut header = [0u8; 2];
    stream.read_exact(&mut header).await.expect("frame header");
    assert_eq!(header[0] & 0x0f, 1, "expected text frame, got opcode {}", header[0] & 0x0f);
    let mut len = u64::from(header[1] & 0x7f);
    if len == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).await.expect("extended len 16");
        len = u64::from(u16::from_be_bytes(ext));
    } else if len == 127 {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).await.expect("extended len 64");
        len = u64::from_be_bytes(ext);
    }
    let mut payload = vec![0u8; len as usize];
    stream.read_exact(&mut payload).await.expect("payload");
    String::from_utf8_lossy(&payload).into_owned()
}

async fn webhook_receiver() -> (std::net::SocketAddr, Arc<Mutex<Vec<Value>>>, Arc<AtomicUsize>) {
    let seen: Arc<Mutex<Vec<Value>>> = Arc::default();
    let hits = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let recorded = Arc::clone(&seen);
    let counted = Arc::clone(&hits);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let recorded = Arc::clone(&recorded);
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                let mut raw = Vec::new();
                let mut buf = [0u8; 4096];
                let mut echo = String::new();
                loop {
                    let n = match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    raw.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&raw).into_owned();
                    if let Some((head, body)) = text.split_once("\r\n\r\n") {
                        let len: usize = head
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length:")
                                    .map(|v| v.trim().to_string())
                            })
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(0);
                        if body.len() >= len {
                            let parsed: Value =
                                serde_json::from_str(&body[..len]).unwrap_or(Value::Null);
                            if let Some(to) = parsed.get("to").and_then(Value::as_str) {
                                echo = format!("X-Kimmy-Token: {to}\r\n");
                            }
                            recorded.lock().push(parsed);
                            counted.fetch_add(1, Ordering::Relaxed);
                            break;
                        }
                    }
                }
                let response = format!(
                    "HTTP/1.1 200 OK\r\n{echo}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });

    (addr, seen, hits)
}

async fn run_dispatch(state: &kimmy_api::SharedState, backoff: &mut dispatch::Backoff) {
    let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
    let client = dispatch::client(&policy).unwrap();
    let me = state.engine.node_id();
    let members = BTreeSet::from([me]);
    dispatch::dispatch_once(
        state,
        &client,
        &policy,
        me,
        &members,
        backoff,
        dispatch::Limits::default(),
    )
    .await;
}

#[tokio::test]
async fn watch_collection_filter_skips_non_matching_and_advances_resume_token() {
    let server = Server::start().await;
    let root = server.root().await;
    let r = server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    assert_eq!(r.status, 200);

    let watcher = server
        .create_user(
            &root,
            "watcher",
            "watcher-pass",
            json!([{"db": "shop", "collection": "orders", "actions": ["watch"]}]),
        )
        .await;

    let filter = pct_encode(r#"{"status":"paid"}"#);
    // Test with full_document=false too: filtering still evaluates against the document.
    let mut socket = server
        .open_watch(
            &format!(
                "/v1/db/shop/coll/orders/watch?filter={filter}&operations=insert,update,replace"
            ),
            &watcher,
        )
        .await;

    // Non-matching inserts (skipped).
    for id in 1..=3 {
        let r = server
            .post(
                "/v1/db/shop/coll/orders/docs",
                Some(&root),
                json!({"_id": id, "status": "pending"}),
            )
            .await;
        assert_eq!(r.status, 200);
    }
    // Matching insert.
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 4, "status": "paid"}))
        .await;
    assert_eq!(r.status, 200);
    // Update doc 4 so it stops matching -> skipped (notification feed, not materialized view).
    let r = server
        .post(
            "/v1/db/shop/coll/orders/update",
            Some(&root),
            json!({"filter": {"_id": 4}, "update": {"$set": {"status": "refunded"}}}),
        )
        .await;
    assert_eq!(r.status, 200);
    // Delete doc 4 -> suppressed because `delete` is omitted from `operations`.
    let r = server.delete("/v1/db/shop/coll/orders/docs/4", Some(&root)).await;
    assert_eq!(r.status, 200);
    // Update doc 2 so it starts matching -> delivered.
    let r = server
        .post(
            "/v1/db/shop/coll/orders/update",
            Some(&root),
            json!({"filter": {"_id": 2}, "update": {"$set": {"status": "paid"}}}),
        )
        .await;
    assert_eq!(r.status, 200);

    let first = read_event(&mut socket).await;
    assert_eq!(first["operationType"], "insert", "{first}");
    assert_eq!(first["documentKey"]["_id"], 4, "{first}");
    assert!(first.get("fullDocument").is_none(), "full_document=false omits document: {first}");

    let second = read_event(&mut socket).await;
    assert_eq!(second["operationType"], "replace", "{second}");
    assert_eq!(second["documentKey"]["_id"], 2, "{second}");

    let resume = second["resumeToken"].as_str().expect("resumeToken").to_string();
    drop(socket);

    // Reconnect from `resume` after writing one non-matching and one matching doc.
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 5, "status": "pending"}))
        .await;
    assert_eq!(r.status, 200);
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 6, "status": "paid"}))
        .await;
    assert_eq!(r.status, 200);

    let mut resumed = server
        .open_watch(
            &format!(
                "/v1/db/shop/coll/orders/watch?filter={filter}&operations=insert,update,replace&resume_after={}",
                pct_encode(&resume)
            ),
            &watcher,
        )
        .await;
    let third = read_event(&mut resumed).await;
    assert_eq!(third["operationType"], "insert", "{third}");
    assert_eq!(third["documentKey"]["_id"], 6, "{third}");

    // Dropping the collection still delivers `invalidate` despite filter/operations.
    let r = server.delete("/v1/db/shop/coll/orders", Some(&root)).await;
    assert_eq!(r.status, 200);
    let inv = read_event(&mut resumed).await;
    assert_eq!(inv["operationType"], "invalidate", "{inv}");
    assert_eq!(inv["reason"], "CollectionDropped", "{inv}");
}

#[tokio::test]
async fn watch_emits_checkpoint_on_long_skipped_stretch_and_resumes_past_it() {
    let server = Server::start().await;
    let root = server.root().await;
    let r = server.post("/v1/db/shop/collections", Some(&root), json!({"name": "events"})).await;
    assert_eq!(r.status, 200);

    let filter = pct_encode(r#"{"kind":"alert"}"#);
    let mut socket =
        server.open_watch(&format!("/v1/db/shop/coll/events/watch?filter={filter}"), &root).await;

    // Insert exactly CHECKPOINT_SKIP_INTERVAL non-matching documents in one bulk write.
    let batch: Vec<Value> = (1..=kimmy_api::watch::CHECKPOINT_SKIP_INTERVAL)
        .map(|i| json!({"_id": i as i64, "kind": "noise"}))
        .collect();
    let r = server.post("/v1/db/shop/coll/events/bulk", Some(&root), Value::Array(batch)).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    let checkpoint = read_event(&mut socket).await;
    assert_eq!(checkpoint["operationType"], "checkpoint", "{checkpoint}");
    let checkpoint_token =
        checkpoint["resumeToken"].as_str().expect("checkpoint resumeToken").to_string();
    assert!(checkpoint["clusterTime"].is_string(), "{checkpoint}");
    drop(socket);

    // Insert a matching document after the checkpoint and resume from the checkpoint token.
    let r = server
        .post("/v1/db/shop/coll/events/docs", Some(&root), json!({"_id": 999, "kind": "alert"}))
        .await;
    assert_eq!(r.status, 200);

    let mut resumed = server
        .open_watch(
            &format!(
                "/v1/db/shop/coll/events/watch?filter={filter}&full_document=true&resume_after={}",
                pct_encode(&checkpoint_token)
            ),
            &root,
        )
        .await;
    let alert = read_event(&mut resumed).await;
    assert_eq!(alert["operationType"], "insert", "{alert}");
    assert_eq!(alert["documentKey"]["_id"], 999, "{alert}");
    assert_eq!(alert["fullDocument"]["kind"], "alert", "{alert}");
}

#[tokio::test]
async fn watch_delete_semantics_id_only_filters_and_non_id_passes_through() {
    let server = Server::start().await;
    let root = server.root().await;
    let r = server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    assert_eq!(r.status, 200);

    for (id, status) in [(1, "paid"), (2, "pending"), (3, "pending")] {
        let r = server
            .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": id, "status": status}))
            .await;
        assert_eq!(r.status, 200);
    }

    // Stream A: _id-only filter -> deletes are evaluated against documentKey.
    let id_filter = pct_encode(r#"{"_id":2}"#);
    let mut id_socket = server
        .open_watch(&format!("/v1/db/shop/coll/orders/watch?filter={id_filter}"), &root)
        .await;

    // Stream B: non-_id filter -> deletes pass through (no pre-image).
    let status_filter = pct_encode(r#"{"status":"paid"}"#);
    let mut status_socket = server
        .open_watch(&format!("/v1/db/shop/coll/orders/watch?filter={status_filter}"), &root)
        .await;

    // Stream C: non-_id filter + operations omitting delete -> deletes suppressed.
    let mut no_delete_socket = server
        .open_watch(
            &format!("/v1/db/shop/coll/orders/watch?filter={status_filter}&operations=insert"),
            &root,
        )
        .await;

    // Delete doc 3 (non-matching for both _id=2 and status=paid), then doc 2 (matches _id=2).
    assert_eq!(server.delete("/v1/db/shop/coll/orders/docs/3", Some(&root)).await.status, 200);
    assert_eq!(server.delete("/v1/db/shop/coll/orders/docs/2", Some(&root)).await.status, 200);
    // Insert a matching doc 10 so Stream C has a deterministic sentinel.
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/orders/docs",
                Some(&root),
                json!({"_id": 10, "status": "paid"}),
            )
            .await
            .status,
        200
    );

    // Stream A saw ONLY delete of _id=2 (skipped delete of _id=3 and insert of _id=10).
    let a = read_event(&mut id_socket).await;
    assert_eq!(a["operationType"], "delete", "{a}");
    assert_eq!(a["documentKey"]["_id"], 2, "{a}");

    // Stream B saw BOTH deletes pass through, followed by matching insert 10.
    let b1 = read_event(&mut status_socket).await;
    assert_eq!(b1["operationType"], "delete", "{b1}");
    assert_eq!(b1["documentKey"]["_id"], 3, "{b1}");
    let b2 = read_event(&mut status_socket).await;
    assert_eq!(b2["operationType"], "delete", "{b2}");
    assert_eq!(b2["documentKey"]["_id"], 2, "{b2}");
    let b3 = read_event(&mut status_socket).await;
    assert_eq!(b3["operationType"], "insert", "{b3}");
    assert_eq!(b3["documentKey"]["_id"], 10, "{b3}");

    // Stream C omitted delete from operations -> went straight to insert 10.
    let c1 = read_event(&mut no_delete_socket).await;
    assert_eq!(c1["operationType"], "insert", "{c1}");
    assert_eq!(c1["documentKey"]["_id"], 10, "{c1}");
}

#[tokio::test]
async fn database_and_cluster_watch_support_filter_and_operations() {
    let server = Server::start().await;
    let root = server.root().await;
    assert_eq!(
        server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await.status,
        200
    );
    assert_eq!(
        server.post("/v1/db/shop/collections", Some(&root), json!({"name": "items"})).await.status,
        200
    );
    assert_eq!(
        server.post("/v1/db/other/collections", Some(&root), json!({"name": "logs"})).await.status,
        200
    );

    let filter = pct_encode(r#"{"priority":{"$gte":5}}"#);
    let mut db_socket = server
        .open_watch(
            &format!("/v1/db/shop/watch?full_document=true&filter={filter}&operations=insert"),
            &root,
        )
        .await;
    let mut cluster_socket = server
        .open_watch(
            &format!("/v1/watch?full_document=true&filter={filter}&operations=insert"),
            &root,
        )
        .await;

    // Low priority across both dbs -> filtered out on both.
    assert_eq!(
        server
            .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "priority": 1}))
            .await
            .status,
        200
    );
    // High priority in other db -> cluster only.
    assert_eq!(
        server
            .post("/v1/db/other/coll/logs/docs", Some(&root), json!({"_id": 2, "priority": 9}))
            .await
            .status,
        200
    );
    // High priority in shop.items -> both db and cluster.
    assert_eq!(
        server
            .post("/v1/db/shop/coll/items/docs", Some(&root), json!({"_id": 3, "priority": 7}))
            .await
            .status,
        200
    );

    let d1 = read_event(&mut db_socket).await;
    assert_eq!(d1["database"], "shop", "{d1}");
    assert_eq!(d1["collection"], "items", "{d1}");
    assert_eq!(d1["documentKey"]["_id"], 3, "{d1}");

    let c1 = read_event(&mut cluster_socket).await;
    assert_eq!(c1["database"], "other", "{c1}");
    assert_eq!(c1["collection"], "logs", "{c1}");
    assert_eq!(c1["documentKey"]["_id"], 2, "{c1}");

    let c2 = read_event(&mut cluster_socket).await;
    assert_eq!(c2["database"], "shop", "{c2}");
    assert_eq!(c2["collection"], "items", "{c2}");
    assert_eq!(c2["documentKey"]["_id"], 3, "{c2}");
}

#[tokio::test]
async fn watch_rejects_invalid_filter_expr_bounds_and_operations_at_handshake() {
    let server = Server::start().await;
    let root = server.root().await;
    assert_eq!(
        server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await.status,
        200
    );

    // Build an $expr deeper than MAX_SUBSCRIPTION_EXPR_DEPTH.
    let mut deep_expr = json!("$x");
    for _ in 0..=kimmy_query::filter::MAX_SUBSCRIPTION_EXPR_DEPTH {
        deep_expr = json!({ "$add": [1, deep_expr] });
    }
    let deep_filter = json!({ "$expr": deep_expr }).to_string();

    let bad_queries = [
        format!("filter={}", pct_encode("{bad")),
        format!("filter={}", pct_encode("123")),
        format!("filter={}", pct_encode(r#"{"$bogus":1}"#)),
        format!("filter={}", pct_encode(&deep_filter)),
        "operations=".to_string(),
        "operations=upsert".to_string(),
        "operations=invalidate".to_string(),
        "operations=checkpoint".to_string(),
        "operations=insert,".to_string(),
    ];

    for scope in ["/v1/db/shop/coll/orders/watch", "/v1/db/shop/watch", "/v1/watch"] {
        for q in &bad_queries {
            let path = format!("{scope}?{q}");
            let (status, body) = server.refused(&path, &root).await;
            assert_eq!(status, 400, "{path} -> {body}");
            assert_eq!(body["error"], "bad_request", "{path} -> {body}");
        }
    }
}

#[tokio::test]
async fn webhook_create_update_validation_and_filtered_dispatch_tokenless_and_keeping() {
    let server = Server::start().await;
    let root = server.root().await;
    assert_eq!(
        server
            .post(
                "/v1/db/shop/collections",
                Some(&root),
                json!({"name": "orders", "mergePolicy": "field"}),
            )
            .await
            .status,
        200
    );

    let (addr, seen, hits) = webhook_receiver().await;
    let hook_url = format!("http://{addr}/hook");

    // Invalid filter on POST -> 400 bad_request.
    let bad = server
        .post(
            "/v1/db/shop/coll/orders/webhooks",
            Some(&root),
            json!({ "url": hook_url, "filter": { "$bogus": 1 } }),
        )
        .await;
    assert_eq!(bad.status, 400, "{:?}", bad.body);
    assert_eq!(bad.body["error"], "bad_request");

    // Excessive $expr depth on POST -> 400 bad_request.
    let mut deep_expr = json!("$qty");
    for _ in 0..=kimmy_query::filter::MAX_SUBSCRIPTION_EXPR_DEPTH {
        deep_expr = json!({ "$add": [1, deep_expr] });
    }
    let bad_depth = server
        .post(
            "/v1/db/shop/coll/orders/webhooks",
            Some(&root),
            json!({ "url": hook_url, "filter": { "$expr": deep_expr } }),
        )
        .await;
    assert_eq!(bad_depth.status, 400, "{:?}", bad_depth.body);
    assert_eq!(bad_depth.body["error"], "bad_request");

    // Register tokenless filtered webhook (status == "paid", no delete in operations).
    let reg_tokenless = server
        .post(
            "/v1/db/shop/coll/orders/webhooks",
            Some(&root),
            json!({
                "url": hook_url,
                "operations": ["insert", "update", "replace"],
                "filter": { "status": "paid" }
            }),
        )
        .await;
    assert_eq!(reg_tokenless.status, 200, "{:?}", reg_tokenless.body);
    let tokenless_id = reg_tokenless.body["id"].as_str().unwrap().to_string();

    // Register keeping filtered webhook (receiverToken: true, _id-only filter including delete).
    let reg_keeping = server
        .post(
            "/v1/db/shop/coll/orders/webhooks",
            Some(&root),
            json!({
                "url": hook_url,
                "receiverToken": true,
                "filter": { "_id": { "$in": [2, 4] } }
            }),
        )
        .await;
    assert_eq!(reg_keeping.status, 200, "{:?}", reg_keeping.body);
    let keeping_id = reg_keeping.body["id"].as_str().unwrap().to_string();

    // Listing exposes `filter` and never exposes `secret`.
    let listed = server.get("/v1/db/shop/coll/orders/webhooks", Some(&root)).await;
    assert_eq!(listed.status, 200);
    let hooks = listed.body["webhooks"].as_array().unwrap();
    assert_eq!(hooks.len(), 2);
    for h in hooks {
        assert!(h.get("secret").is_none(), "secret must not leak: {h}");
        assert!(h.get("filter").is_some(), "filter should be listed: {h}");
    }

    let mut backoff = dispatch::Backoff::default();

    // Phase 1: Insert ONLY non-matching docs for both webhooks -> 0 HTTP requests sent,
    // yet progress/coverage advances!
    let before_progress = dispatch::union_progress(&server.state, &tokenless_id).unwrap();
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/orders/docs",
                Some(&root),
                json!({"_id": 1, "status": "pending"}),
            )
            .await
            .status,
        200
    );
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/orders/docs",
                Some(&root),
                json!({"_id": 3, "status": "pending"}),
            )
            .await
            .status,
        200
    );
    run_dispatch(&server.state, &mut backoff).await;
    assert_eq!(hits.load(Ordering::Relaxed), 0, "filtered-out batch must not send empty HTTP POST");
    let after_progress = dispatch::union_progress(&server.state, &tokenless_id).unwrap();
    assert_ne!(
        after_progress, before_progress,
        "tokenless webhook progress must advance past filtered-out events"
    );

    // Phase 2: Insert doc 2 (paid, _id=2 -> matches both) and delete doc 1 (_id=1 -> skipped by
    // keeping's _id-only filter and omitted by tokenless's operations) and delete doc 2 (_id=2 ->
    // delivered to keeping's _id-only filter, omitted by tokenless).
    assert_eq!(
        server
            .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 2, "status": "paid"}))
            .await
            .status,
        200
    );
    run_dispatch(&server.state, &mut backoff).await;

    assert_eq!(server.delete("/v1/db/shop/coll/orders/docs/1", Some(&root)).await.status, 200);
    assert_eq!(server.delete("/v1/db/shop/coll/orders/docs/2", Some(&root)).await.status, 200);
    // Advance past the skipped deletes (tokenless heartbeat) so the subsequent PATCH test
    // observes only events written after the PATCH.
    {
        let policy = EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]);
        let client = dispatch::client(&policy).unwrap();
        let me = server.state.engine.node_id();
        let members = BTreeSet::from([me]);
        let fast_heartbeat =
            dispatch::Limits { progress_heartbeat: Duration::ZERO, ..dispatch::Limits::default() };
        dispatch::dispatch_once(
            &server.state,
            &client,
            &policy,
            me,
            &members,
            &mut backoff,
            fast_heartbeat,
        )
        .await;
    }

    let deliveries = seen.lock().clone();
    let tokenless_events: Vec<(String, i64)> = deliveries
        .iter()
        .filter(|d| d["subscription"] == tokenless_id)
        .flat_map(|d| d["events"].as_array().cloned().unwrap_or_default())
        .map(|e| {
            (
                e["operationType"].as_str().unwrap().to_string(),
                e["documentKey"]["_id"].as_i64().unwrap(),
            )
        })
        .collect();
    let keeping_events: Vec<(String, i64)> = deliveries
        .iter()
        .filter(|d| d["subscription"] == keeping_id)
        .flat_map(|d| d["events"].as_array().cloned().unwrap_or_default())
        .map(|e| {
            (
                e["operationType"].as_str().unwrap().to_string(),
                e["documentKey"]["_id"].as_i64().unwrap(),
            )
        })
        .collect();

    assert_eq!(tokenless_events, vec![("insert".into(), 2)], "deliveries: {deliveries:?}");
    assert_eq!(
        keeping_events,
        vec![("insert".into(), 2), ("delete".into(), 2)],
        "deliveries: {deliveries:?}"
    );

    // Phase 3: PATCH webhook update — reject empty patch (400), reject invalid filter (400),
    // update filter + operations, verify new filter takes effect, then clear filter with null.
    let empty_patch = server
        .patch(&format!("/v1/db/shop/coll/orders/webhooks/{tokenless_id}"), Some(&root), json!({}))
        .await;
    assert_eq!(empty_patch.status, 400);

    let bad_patch = server
        .patch(
            &format!("/v1/db/shop/coll/orders/webhooks/{tokenless_id}"),
            Some(&root),
            json!({ "filter": { "$bogus": 1 } }),
        )
        .await;
    assert_eq!(bad_patch.status, 400);

    let updated = server
        .patch(
            &format!("/v1/db/shop/coll/orders/webhooks/{tokenless_id}"),
            Some(&root),
            json!({
                "operations": ["insert", "delete"],
                "filter": { "status": "shipped" }
            }),
        )
        .await;
    assert_eq!(updated.status, 200, "{:?}", updated.body);
    assert_eq!(updated.body["filter"], json!({ "status": "shipped" }));
    assert!(updated.body.get("secret").is_none());

    // Now doc 5 with status="paid" is filtered out, while doc 6 with status="shipped" matches,
    // and delete of doc 3 passes through because non-_id filter + delete is now in operations!
    let before_count = seen.lock().len();
    assert_eq!(
        server
            .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 5, "status": "paid"}))
            .await
            .status,
        200
    );
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/orders/docs",
                Some(&root),
                json!({"_id": 6, "status": "shipped"}),
            )
            .await
            .status,
        200
    );
    assert_eq!(server.delete("/v1/db/shop/coll/orders/docs/3", Some(&root)).await.status, 200);
    run_dispatch(&server.state, &mut backoff).await;

    let after_update_events: Vec<(String, i64)> = seen
        .lock()
        .iter()
        .skip(before_count)
        .filter(|d| d["subscription"] == tokenless_id)
        .flat_map(|d| d["events"].as_array().cloned().unwrap_or_default())
        .map(|e| {
            (
                e["operationType"].as_str().unwrap().to_string(),
                e["documentKey"]["_id"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        after_update_events,
        vec![("insert".into(), 6), ("delete".into(), 3)],
        "updated filter & non-_id delete pass-through"
    );

    // Clear filter with `"filter": null`.
    let cleared = server
        .patch(
            &format!("/v1/db/shop/coll/orders/webhooks/{tokenless_id}"),
            Some(&root),
            json!({ "filter": null }),
        )
        .await;
    assert_eq!(cleared.status, 200, "{:?}", cleared.body);
    assert!(cleared.body.get("filter").is_none(), "filter should be cleared: {:?}", cleared.body);

    // Insert doc 7 with status="draft" -> now delivered because filter was cleared.
    let before_clear = seen.lock().len();
    assert_eq!(
        server
            .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 7, "status": "draft"}))
            .await
            .status,
        200
    );
    run_dispatch(&server.state, &mut backoff).await;
    let after_clear_events: Vec<(String, i64)> = seen
        .lock()
        .iter()
        .skip(before_clear)
        .filter(|d| d["subscription"] == tokenless_id)
        .flat_map(|d| d["events"].as_array().cloned().unwrap_or_default())
        .map(|e| {
            (
                e["operationType"].as_str().unwrap().to_string(),
                e["documentKey"]["_id"].as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(after_clear_events, vec![("insert".into(), 7)]);
}

#[tokio::test]
async fn watch_and_webhook_filter_evaluation_parity() {
    let server = Server::start().await;
    let root = server.root().await;
    assert_eq!(
        server
            .post(
                "/v1/db/shop/collections",
                Some(&root),
                json!({"name": "parity", "mergePolicy": "document"}),
            )
            .await
            .status,
        200
    );

    let filter_val = json!({
        "$and": [
            { "tier": "gold" },
            { "$expr": { "$gte": ["$amount", 100] } }
        ]
    });
    let filter_qs = pct_encode(&filter_val.to_string());

    let (addr, seen, _) = webhook_receiver().await;
    let hook_url = format!("http://{addr}/hook");

    let reg_keeping = server
        .post(
            "/v1/db/shop/coll/parity/webhooks",
            Some(&root),
            json!({
                "url": hook_url,
                "receiverToken": true,
                "operations": ["insert", "update", "replace", "delete"],
                "filter": filter_val
            }),
        )
        .await;
    assert_eq!(reg_keeping.status, 200);
    let keeping_id = reg_keeping.body["id"].as_str().unwrap().to_string();

    let reg_tokenless = server
        .post(
            "/v1/db/shop/coll/parity/webhooks",
            Some(&root),
            json!({
                "url": hook_url,
                "operations": ["insert", "update", "replace", "delete"],
                "filter": filter_val
            }),
        )
        .await;
    assert_eq!(reg_tokenless.status, 200);
    let tokenless_id = reg_tokenless.body["id"].as_str().unwrap().to_string();

    let mut watch_socket = server
        .open_watch(
            &format!(
                "/v1/db/shop/coll/parity/watch?filter={filter_qs}&operations=insert,update,replace,delete"
            ),
            &root,
        )
        .await;

    // Apply a mix of matching and non-matching inserts, updates, replaces, and deletes.
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/parity/docs",
                Some(&root),
                json!({"_id": 1, "tier": "silver", "amount": 200}),
            )
            .await
            .status,
        200
    );
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/parity/docs",
                Some(&root),
                json!({"_id": 2, "tier": "gold", "amount": 50}),
            )
            .await
            .status,
        200
    );
    assert_eq!(
        server
            .post(
                "/v1/db/shop/coll/parity/docs",
                Some(&root),
                json!({"_id": 3, "tier": "gold", "amount": 150}),
            )
            .await
            .status,
        200
    );
    // Replace doc 2 into matching state.
    assert_eq!(
        server
            .put(
                "/v1/db/shop/coll/parity/docs/2",
                Some(&root),
                json!({"_id": 2, "tier": "gold", "amount": 120}),
            )
            .await
            .status,
        200
    );
    // Delete doc 1 (non-_id filter passes delete through!).
    assert_eq!(server.delete("/v1/db/shop/coll/parity/docs/1", Some(&root)).await.status, 200);

    // Expected matching sequence: insert(3), replace(2), delete(1).
    let expected = vec![
        ("insert".to_string(), 3i64),
        ("replace".to_string(), 2i64),
        ("delete".to_string(), 1i64),
    ];

    let mut watch_events = Vec::new();
    for _ in 0..expected.len() {
        let ev = read_event(&mut watch_socket).await;
        watch_events.push((
            ev["operationType"].as_str().unwrap().to_string(),
            ev["documentKey"]["_id"].as_i64().unwrap(),
        ));
    }
    assert_eq!(watch_events, expected, "watch stream sequence");

    let mut backoff = dispatch::Backoff::default();
    run_dispatch(&server.state, &mut backoff).await;

    let deliveries = seen.lock().clone();
    for (label, id) in [("keeping", &keeping_id), ("tokenless", &tokenless_id)] {
        let wh_events: Vec<(String, i64)> = deliveries
            .iter()
            .filter(|d| d["subscription"] == *id)
            .flat_map(|d| d["events"].as_array().cloned().unwrap_or_default())
            .map(|e| {
                (
                    e["operationType"].as_str().unwrap().to_string(),
                    e["documentKey"]["_id"].as_i64().unwrap(),
                )
            })
            .collect();
        assert_eq!(wh_events, expected, "{label} webhook must match watch stream exactly");
    }

    // Also verify a legacy webhook document stored without a `filter` field still loads cleanly.
    let meta = server.engine.get_collection("__kimmy", "__webhooks").unwrap();
    server
        .engine
        .insert(
            &meta,
            doc! {
                "_id": "wh_legacy_no_filter",
                "database": "shop",
                "collection": "parity",
                "url": hook_url,
                "operations": ["insert"],
                "secret": "legacy-secret",
                "createdBy": "root",
                "createdMs": 1i64,
            },
        )
        .unwrap();
    let listed = server.get("/v1/db/shop/coll/parity/webhooks", Some(&root)).await;
    assert_eq!(listed.status, 200);
    let legacy = listed.body["webhooks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["id"] == "wh_legacy_no_filter")
        .expect("legacy webhook listed");
    assert!(legacy.get("filter").is_none());
}

/// Matches a document whose `n` is 2 or more. For a million of it the evaluation would take hours,
/// with an array of a million numbers in hand.
fn takes_the_square_of_n() -> Value {
    let turns = json!({"$range": [0, "$n"]});
    json!({"$expr": {"$gte": [{"$reduce": {
        "input": turns, "initialValue": 0, "in": {"$add": ["$$value", {"$size": turns}]},
    }}, 4]}})
}

/// Three documents: one the filter leaves out, one it has no time for and one it lets through.
fn insert_around_a_slow_one(server: &Server) {
    let coll = server.engine.get_collection("shop", "orders").unwrap();
    for (id, n) in [(1, 1), (2, 1_000_000), (3, 2)] {
        server.engine.insert(&coll, doc! { "_id": id, "n": n }).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_whose_filter_runs_out_of_time_is_sent_marked_and_the_stream_goes_on() {
    let server = Server::start_with(Duration::from_secs(1)).await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    let filter = pct_encode(&takes_the_square_of_n().to_string());
    let mut open = Vec::new();
    for (scope, full) in [("coll/orders/", "true"), ("coll/orders/", "false"), ("", "true")] {
        let path = format!("/v1/db/shop/{scope}watch?filter={filter}&full_document={full}");
        open.push((server.open_watch(&path, &root).await, full));
    }
    insert_around_a_slow_one(&server);
    for (socket, full) in &mut open {
        let slow = read_event(socket).await;
        assert_eq!(slow["documentKey"]["_id"], 2, "{slow}");
        assert_eq!(slow["operationType"], "insert", "{slow}");
        assert_eq!(slow["fullDocumentOmitted"], true, "{slow}");
        assert_eq!(slow["omittedReason"], "filterNotEvaluated", "{slow}");
        assert!(slow.get("fullDocument").is_none(), "{slow}");
        assert!(slow["resumeToken"].is_string(), "{slow}");
        let next = read_event(socket).await;
        assert_eq!(next["documentKey"]["_id"], 3, "{next}");
        assert!(next.get("fullDocumentOmitted").is_none(), "{next}");
        assert_eq!(next["fullDocument"]["n"] == 2, *full == "true", "{next}");
    }
}

/// The same where it is memory that is not there.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_whose_filter_runs_out_of_memory_is_sent_marked() {
    let server = Server::start().await;
    let memory = kimmy_api::AggregateMemory::new(1 << 30, 2 << 30).with_expressions(4 << 20);
    server.state.set_aggregate_memory(memory);
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    let filter = pct_encode(&takes_the_square_of_n().to_string());
    let path = format!("/v1/db/shop/coll/orders/watch?filter={filter}");
    let mut socket = server.open_watch(&path, &root).await;
    insert_around_a_slow_one(&server);
    let large = read_event(&mut socket).await;
    assert_eq!(large["documentKey"]["_id"], 2, "{large}");
    assert_eq!(large["omittedReason"], "filterNotEvaluated", "{large}");
    assert_eq!(read_event(&mut socket).await["documentKey"]["_id"], 3);
}

/// The server's own time for a request is an hour here.
#[tokio::test(flavor = "multi_thread")]
async fn the_evaluation_of_a_filter_ends_when_the_client_leaves() {
    let server = Server::start().await;
    let memory = kimmy_api::AggregateMemory::new(1 << 30, 2 << 30).with_expressions(1 << 30);
    server.state.set_aggregate_memory(memory);
    let in_hand = || server.state.aggregate_memory().expressions().used();
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    let filter = pct_encode(&takes_the_square_of_n().to_string());
    let path = format!("/v1/db/shop/coll/orders/watch?filter={filter}");
    let socket = server.open_watch(&path, &root).await;
    insert_around_a_slow_one(&server);
    let until = async |there: bool| {
        let started = std::time::Instant::now();
        while (in_hand() > 0) != there {
            assert!(started.elapsed() < Duration::from_secs(20), "{} in hand", in_hand());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    };
    until(true).await;
    // Past what it is given on the worker, it is evaluated apart and has its memory all along.
    tokio::time::sleep(Duration::from_millis(500)).await;
    until(true).await;
    drop(socket);
    until(false).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(in_hand(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_sends_an_event_marked_whose_filter_runs_out_of_time_and_goes_on() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    let (addr, seen, _) = webhook_receiver().await;
    let mut backoff = dispatch::Backoff::default();
    let created = server
        .post(
            "/v1/db/shop/coll/orders/webhooks",
            Some(&root),
            json!({
                "url": format!("http://{addr}/hook"), "filter": takes_the_square_of_n(),
                "receiverToken": true,
            }),
        )
        .await;
    assert_eq!(created.status, 200, "{:?}", created.body);
    run_dispatch(&server.state, &mut backoff).await;
    seen.lock().clear();
    insert_around_a_slow_one(&server);
    let events = || -> Vec<Value> {
        seen.lock().iter().flat_map(|sent| sent["events"].as_array().cloned().unwrap()).collect()
    };
    let started = std::time::Instant::now();
    while events().len() < 2 {
        assert!(started.elapsed() < Duration::from_secs(30), "{:?}", seen.lock());
        run_dispatch(&server.state, &mut backoff).await;
    }
    let events = events();
    let ids: Vec<&Value> = events.iter().map(|event| &event["documentKey"]["_id"]).collect();
    assert_eq!(ids, [2, 3], "{events:?}");
    assert_eq!(events[0]["fullDocumentOmitted"], true, "{events:?}");
    assert_eq!(events[0]["omittedReason"], "filterNotEvaluated", "{events:?}");
    assert!(events[0].get("fullDocument").is_none(), "{events:?}");
    assert_eq!(events[1]["fullDocument"]["n"], 2, "{events:?}");
}

/// A filter of `n` numbers, and what it is counted for.
fn long_list(n: usize) -> (Value, usize) {
    let filter = json!({ "n": { "$in": (0..n).collect::<Vec<_>>() } });
    let bytes = kimmy_api::event_filter::EventFilter::from_json(&filter).unwrap().1.held_bytes();
    (filter, bytes)
}

/// The filter of a stream is counted for as long as the stream is open, whichever scope it has and
/// however it ends. One for which there is no room is refused, and an ordinary one is not.
#[tokio::test(flavor = "multi_thread")]
async fn the_filters_of_open_streams_have_a_bound_and_give_it_back_when_they_end() {
    let server = Server::start().await;
    let root = server.root().await;
    let (filter, bytes) = long_list(2_000);
    // Room for three.
    server.state.set_filter_memory(2 * (3 * bytes + 100));
    let memory = Arc::clone(server.state.filter_memory());
    let held = async |many: usize| {
        let end = std::time::Instant::now() + Duration::from_secs(10);
        while memory.held() != many * bytes {
            assert!(std::time::Instant::now() < end, "{} of {many} x {bytes}", memory.held());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    for name in ["orders", "gone"] {
        server.post("/v1/db/shop/collections", Some(&root), json!({ "name": name })).await;
    }
    let mut token_stream = server.open_watch("/v1/db/shop/coll/orders/watch", &root).await;
    let insert = |id: i32| {
        let coll = server.engine.get_collection("shop", "orders").unwrap();
        server.engine.insert(&coll, doc! { "_id": id, "n": 5 }).unwrap();
    };
    insert(1);
    let token = read_event(&mut token_stream).await["resumeToken"].as_str().unwrap().to_string();

    let query = format!("?filter={}", pct_encode(&filter.to_string()));
    let [coll, gone] = ["orders", "gone"].map(|c| format!("/v1/db/shop/coll/{c}/watch{query}"));
    let everywhere = format!("/v1/watch{query}");
    // A new one, one that resumes and one of a scope of its own.
    let mut first = server.open_watch(&gone, &root).await;
    let mut second = server.open_watch(&format!("{coll}&resume_after={token}"), &root).await;
    let third = server.open_watch(&everywhere, &root).await;
    assert_eq!(memory.held(), 3 * bytes);

    for path in [&coll, &everywhere, &format!("/v1/db/shop/watch{query}")] {
        let (status, body) = server.refused(path, &root).await;
        assert_eq!((status, &body["error"]), (503, &json!("timeout")), "{body}");
        assert_eq!(body["retry"], "wait", "{body}");
    }
    assert_eq!(memory.held(), 3 * bytes, "who is refused holds nothing");
    let small = pct_encode(r#"{"n":5}"#);
    drop(server.open_watch(&format!("/v1/watch?filter={small}"), &root).await);

    // The client goes.
    drop(third);
    held(2).await;
    // The collection is dropped, and the stream says so and ends.
    server.delete("/v1/db/shop/coll/gone", Some(&root)).await;
    assert_eq!(read_event(&mut first).await["operationType"], "invalidate");
    held(1).await;
    // One that is refused for something else after its filter was read.
    let (status, _) = server.refused(&format!("{coll}&resume_after=zz"), &root).await;
    assert_eq!(status, 400);
    let missing = coll.replace("orders", "none");
    assert_eq!(server.refused(&missing, &root).await.0, 404);
    held(1).await;
    // The one that is left does its work, and there is room for others again.
    insert(2);
    assert_eq!(read_event(&mut second).await["documentKey"]["_id"], 2);
    let again = server.open_watch(&coll, &root).await;
    assert_eq!(memory.held(), 2 * bytes);
    drop((again, second));
    held(0).await;

    // More than all of it: to wait would not help.
    let (larger, _) = long_list(9_000);
    let path = format!("/v1/watch?filter={}", pct_encode(&larger.to_string()));
    let (status, body) = server.refused(&path, &root).await;
    assert_eq!((status, &body["error"]), (413, &json!("payload_too_large")), "{body}");
}

/// The filters of the registered webhooks have a bound together, when one is made and when one is
/// given another filter.
#[tokio::test(flavor = "multi_thread")]
async fn the_filters_of_registered_webhooks_have_a_bound() {
    let server = Server::start().await;
    let root = server.root().await;
    let (filter, bytes) = long_list(2_000);
    server.state.set_filter_memory(4 * (2 * bytes + 100));
    server.post("/v1/db/shop/collections", Some(&root), json!({ "name": "orders" })).await;
    let hooks = "/v1/db/shop/coll/orders/webhooks";
    let hook = |filter: &Value| json!({ "url": "http://127.0.0.1:9/hook", "filter": filter });
    let mut ids = Vec::new();
    for _ in 0..2 {
        let created = server.post(hooks, Some(&root), hook(&filter)).await;
        assert_eq!(created.status, 200, "{:?}", created.body);
        ids.push(format!("{hooks}/{}", created.body["id"].as_str().unwrap()));
    }
    let refused = server.post(hooks, Some(&root), hook(&filter)).await;
    assert_eq!((refused.status, &refused.body["error"]), (503, &json!("timeout")));
    assert_eq!(refused.body["retry"], "wait", "{:?}", refused.body);
    // A small one is registered all the same, and may not be given a large one.
    let small = server.post(hooks, Some(&root), hook(&json!({ "n": 5 }))).await;
    assert_eq!(small.status, 200, "{:?}", small.body);
    let small = format!("{hooks}/{}", small.body["id"].as_str().unwrap());
    let large = json!({ "filter": filter });
    assert_eq!(server.patch(&small, Some(&root), large.clone()).await.status, 503);
    // One that has it may be given another of its size.
    assert_eq!(server.patch(&ids[0], Some(&root), large.clone()).await.status, 200);

    assert_eq!(server.delete(&ids[1], Some(&root)).await.status, 200);
    assert_eq!(server.patch(&small, Some(&root), large).await.status, 200);
    let (larger, _) = long_list(5_000);
    let refused = server.post(hooks, Some(&root), hook(&larger)).await;
    assert_eq!((refused.status, &refused.body["error"]), (413, &json!("payload_too_large")));
}

/// Where the registered webhooks have more than their bound, as after an upgrade, each may still be
/// changed in any way that does not take more, and be removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_webhook_over_the_bound_can_be_made_smaller() {
    let server = Server::start().await;
    let root = server.root().await;
    let (filter, bytes) = long_list(2_000);
    // Not even one of them fits.
    server.state.set_filter_memory(4 * (bytes / 2));
    server.post("/v1/db/shop/collections", Some(&root), json!({ "name": "orders" })).await;
    let hooks = "/v1/db/shop/coll/orders/webhooks";
    let registry = |engine: &Engine| {
        let (db, coll) =
            (kimmy_api::webhooks::WEBHOOKS_DB, kimmy_api::webhooks::WEBHOOKS_COLLECTION);
        engine.get_collection(db, coll).unwrap()
    };
    let mut ids = Vec::new();
    for _ in 0..2 {
        let small = json!({ "url": "http://127.0.0.1:9/hook", "filter": { "n": 5 } });
        let created = server.post(hooks, Some(&root), small).await;
        assert_eq!(created.status, 200, "{:?}", created.body);
        let id = created.body["id"].as_str().unwrap().to_string();
        // As a release without the bound left it.
        let (registry, key) = (registry(&server.engine), kimmy_core::DocId::String(id.clone()));
        let mut record = server.engine.get(&registry, &key).unwrap().unwrap();
        record.insert("filter", bson::serialize_to_document(&filter).unwrap());
        server.engine.replace(&registry, &key, record, false).unwrap();
        ids.push(format!("{hooks}/{id}"));
    }
    let change = |change: Value| server.patch(&ids[0], Some(&root), change);
    let (more, _) = long_list(2_100);
    assert_eq!(change(json!({ "filter": more })).await.status, 413);
    assert_eq!(change(json!({ "url": "http://127.0.0.1:9/other" })).await.status, 200);
    // What is over the whole share is refused whatever the webhook has now.
    assert_eq!(change(json!({ "filter": filter })).await.status, 413, "it is the same");
    let (less, _) = long_list(1_900);
    assert_eq!(change(json!({ "filter": less })).await.status, 413, "less and still over");
    // Anything that fits is taken while the other has more than all the room.
    let (fits, _) = long_list(900);
    assert_eq!(change(json!({ "filter": fits })).await.status, 200);
    let (more, _) = long_list(950);
    assert_eq!(change(json!({ "filter": more })).await.status, 503, "that is more again");
    assert_eq!(change(json!({ "filter": fits })).await.status, 200, "it is the same");
    let (little, bytes) = long_list(400);
    assert!(bytes > 16 * 1024, "it is counted");
    assert_eq!(change(json!({ "filter": little })).await.status, 200);
    let (more, _) = long_list(500);
    assert_eq!(change(json!({ "filter": more })).await.status, 503, "the other has all");
    assert_eq!(server.delete(&ids[1], Some(&root)).await.status, 200);
    assert_eq!(change(json!({ "filter": more })).await.status, 200);
}

/// Webhooks whose filters take more than a member keeps, as a larger peer or an earlier release can
/// have let in, are sent what their filters say, each its own.
#[tokio::test(flavor = "multi_thread")]
async fn webhooks_with_more_filters_than_there_is_room_for_are_sent_their_events() {
    let server = Server::start().await;
    let root = server.root().await;
    server.state.set_filter_memory(4 * 1_000);
    server.post("/v1/db/shop/collections", Some(&root), json!({ "name": "orders" })).await;
    let (addr, seen, _) = webhook_receiver().await;
    let mut backoff = dispatch::Backoff::default();
    let registry = |engine: &Engine| {
        engine
            .get_collection(
                kimmy_api::webhooks::WEBHOOKS_DB,
                kimmy_api::webhooks::WEBHOOKS_COLLECTION,
            )
            .unwrap()
    };
    for from in [0i64, 1_000, 2_000] {
        let created = server
            .post(
                "/v1/db/shop/coll/orders/webhooks",
                Some(&root),
                json!({ "url": format!("http://{addr}/{from}"), "filter": { "n": from } }),
            )
            .await;
        assert_eq!(created.status, 200, "{:?}", created.body);
        let id = kimmy_core::DocId::String(created.body["id"].as_str().unwrap().into());
        let registry = registry(&server.engine);
        let mut record = server.engine.get(&registry, &id).unwrap().unwrap();
        let list: Vec<i64> = (from..from + 1_000).collect();
        record.insert("filter", doc! { "n": { "$in": list } });
        server.engine.replace(&registry, &id, record, false).unwrap();
    }
    let coll = server.engine.get_collection("shop", "orders").unwrap();
    for n in [5i64, 1_005, 2_005, 3_005] {
        server.engine.insert(&coll, doc! { "_id": n, "n": n }).unwrap();
    }
    let sent = || {
        let mut ids: Vec<i64> = seen
            .lock()
            .iter()
            .flat_map(|sent| sent["events"].as_array().cloned().unwrap())
            .map(|event| event["documentKey"]["_id"].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        ids
    };
    for _ in 0..4 {
        run_dispatch(&server.state, &mut backoff).await;
    }
    assert_eq!(sent(), [5, 1_005, 2_005], "{:?}", seen.lock());
}
