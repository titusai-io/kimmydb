//! End-to-end integration tests for named durable cursors (`__kimmy.__durable_cursors`),
//! including CRUD lifecycle, `watch?cursor_name=` resume and shared bookmark semantics,
//! cross-member replication, monotonic commit protection, RBAC (`watch` vs `read`),
//! point-in-time rewind invalidation, quiet-topic retention protection, and
//! `kimmy_durable_cursor_lag_seconds` observability.

use std::sync::Arc;
use std::time::Duration;

use kimmy_api::dispatch;
use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_auth::TokenIssuer;
use kimmy_core::{Hlc, VersionVector};
use kimmy_storage::{Engine, RetentionPolicy, WalkScope};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";
const ROOT_PASSWORD: &str = "root-password";

struct Server {
    base: String,
    state: kimmy_api::SharedState,
    engine: Arc<Engine>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<()>>,
    _dir: Option<tempfile::TempDir>,
}

struct Res {
    status: u16,
    body: Value,
    raw_body: String,
}

impl Server {
    async fn start() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).expect("open"));
        Self::start_with_engine(engine, Some(dir), true).await
    }

    async fn start_with_engine(
        engine: Arc<Engine>,
        dir: Option<tempfile::TempDir>,
        bootstrap_root: bool,
    ) -> Self {
        let users = kimmy_auth::UserStore::open(&engine).expect("open users");
        if bootstrap_root {
            users.bootstrap_root(&engine, "root", ROOT_PASSWORD).expect("bootstrap root");
        }
        let tokens = TokenIssuer::new(SECRET, 3600).expect("issuer");
        let state = kimmy_api::state_with_egress(
            Arc::clone(&engine),
            tokens,
            false,
            kimmy_api::RateLimits::disabled(),
            EgressPolicy::new(WEBHOOKS, vec!["127.0.0.1".into()]),
        )
        .expect("state");

        let limits = kimmy_api::RequestLimits {
            request_timeout: Duration::from_secs(3600),
            ..kimmy_api::RequestLimits::default()
        };
        let app = kimmy_api::router_with_limits(Arc::clone(&state), None, limits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
        });

        Self {
            base: format!("http://{addr}"),
            state,
            engine,
            shutdown: Some(tx),
            task: Some(task),
            _dir: dir,
        }
    }

    async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
        drop(self.state);
        drop(self.engine);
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
        Res { status, body, raw_body: body_str.to_string() }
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
                Ok(0) => break,
                Ok(_) => head.push(byte[0]),
                Err(e) => panic!("read handshake: {e}"),
            }
        }
        let head_str = String::from_utf8_lossy(&head).into_owned();
        let status = head_str
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .expect("ws status");
        (status, head_str, stream)
    }

    async fn create_collection(&self, token: &str, db: &str, coll: &str) {
        let res = self
            .post(&format!("/v1/db/{db}/collections"), Some(token), json!({"name": coll}))
            .await;
        assert_eq!(res.status, 200, "create collection {db}.{coll}: {:?}", res.body);
    }

    async fn insert(&self, token: &str, db: &str, coll: &str, doc: Value) {
        let res = self.post(&format!("/v1/db/{db}/coll/{coll}/docs"), Some(token), doc).await;
        assert_eq!(res.status, 200, "insert into {db}.{coll}: {:?}", res.body);
    }
}

async fn read_ws_frame(stream: &mut TcpStream) -> Option<Value> {
    let mut header = [0u8; 2];
    if stream.read_exact(&mut header).await.is_err() {
        return None;
    }
    let opcode = header[0] & 0x0f;
    let masked = header[1] & 0x80 != 0;
    let mut len = (header[1] & 0x7f) as usize;
    if len == 126 {
        let mut ext = [0u8; 2];
        stream.read_exact(&mut ext).await.ok()?;
        len = u16::from_be_bytes(ext) as usize;
    } else if len == 127 {
        let mut ext = [0u8; 8];
        stream.read_exact(&mut ext).await.ok()?;
        len = u64::from_be_bytes(ext) as usize;
    }
    let mut mask = [0u8; 4];
    if masked {
        stream.read_exact(&mut mask).await.ok()?;
    }
    let mut payload = vec![0u8; len];
    stream.read_exact(&mut payload).await.ok()?;
    if masked {
        for (i, b) in payload.iter_mut().enumerate() {
            *b ^= mask[i % 4];
        }
    }
    match opcode {
        0x1 => Some(serde_json::from_slice(&payload).expect("json frame")),
        0x8 => None,
        _ => None,
    }
}

async fn next_event(stream: &mut TcpStream) -> Value {
    tokio::time::timeout(Duration::from_secs(5), read_ws_frame(stream))
        .await
        .expect("timed out waiting for ws frame")
        .expect("unexpected ws close")
}

/// Replicate all oplog entries from `source` to `dest` via `entries_for_peer` + `apply_peer_batch`.
fn replicate(source: &Engine, dest: &Engine) {
    let dest_vec = dest.version_vector().expect("dest vector");
    let source_vec = source.version_vector().expect("source vector");
    let mut from = dest_vec.behind(&source_vec).unwrap_or(Hlc::ZERO);
    loop {
        let window =
            source.entries_for_peer(from, 512, WalkScope::Request).expect("entries_for_peer");
        if !window.entries.is_empty() {
            dest.apply_peer_batch(
                &source_vec,
                &window.entries,
                window.scanned_to,
                window.exhausted,
            )
            .expect("apply_peer_batch");
        }
        if window.exhausted || window.entries.is_empty() {
            break;
        }
        from = window.scanned_to.successor();
    }
}

fn parse_metric(body: &str, name: &str) -> f64 {
    for line in body.lines() {
        if let Some(rest) = line.strip_prefix(&format!("{name} ")) {
            return rest.trim().parse::<f64>().expect("parse metric f64");
        }
    }
    panic!("metric {name} not found in:\n{body}");
}

#[tokio::test]
async fn put_get_list_delete_lifecycle_and_watch_resumes_from_committed_cursor() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;

    // 404 before creation; empty listing.
    let missing = server.get("/v1/db/shop/coll/orders/cursors/orders-worker", Some(&root)).await;
    assert_eq!(missing.status, 404, "{:?}", missing.body);
    let empty_list = server.get("/v1/db/shop/coll/orders/cursors", Some(&root)).await;
    assert_eq!(empty_list.status, 200);
    assert_eq!(empty_list.body["count"], 0);

    // Watch with a missing cursor_name + from_start=true replays existing writes.
    server.insert(&root, "shop", "orders", json!({ "_id": "o1", "item": "pen" })).await;
    server.insert(&root, "shop", "orders", json!({ "_id": "o2", "item": "book" })).await;

    let (status, head, mut ws1) = server
        .handshake("/v1/db/shop/coll/orders/watch?cursor_name=orders-worker&from_start=true", &root)
        .await;
    assert_eq!(status, 101, "{head}");
    let ev1 = next_event(&mut ws1).await;
    assert_eq!(ev1["documentKey"]["_id"], "o1");
    let token1 = ev1["resumeToken"].as_str().expect("token1").to_string();
    drop(ws1);

    // Commit token1 to durable cursor `orders-worker`.
    let put = server
        .put(
            "/v1/db/shop/coll/orders/cursors/orders-worker",
            Some(&root),
            json!({ "resumeToken": token1 }),
        )
        .await;
    assert_eq!(put.status, 200, "{:?}", put.body);
    assert_eq!(put.body["name"], "orders-worker");
    assert_eq!(put.body["advanced"], true);
    assert_eq!(put.body["refreshed"], false);
    assert_eq!(put.body["invalidated"], false);
    assert_eq!(put.body["readAgain"], false);

    // GET and LIST return the cursor with pendingEntries == 1 (o2 is pending).
    let got = server.get("/v1/db/shop/coll/orders/cursors/orders-worker", Some(&root)).await;
    assert_eq!(got.status, 200, "{:?}", got.body);
    assert_eq!(got.body["resumeToken"], token1);
    assert_eq!(got.body["pendingEntries"], 1);
    assert_eq!(got.body["invalidated"], false);

    let listed = server.get("/v1/db/shop/coll/orders/cursors", Some(&root)).await;
    assert_eq!(listed.status, 200);
    assert_eq!(listed.body["count"], 1);
    assert_eq!(listed.body["cursors"][0]["name"], "orders-worker");

    // Two clients attaching concurrently with the SAME cursor_name BOTH receive o2 (shared bookmark, not work sharding).
    let (s_a, h_a, mut ws_a) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=orders-worker", &root).await;
    assert_eq!(s_a, 101, "{h_a}");
    let (s_b, h_b, mut ws_b) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=orders-worker", &root).await;
    assert_eq!(s_b, 101, "{h_b}");

    let ev_a = next_event(&mut ws_a).await;
    let ev_b = next_event(&mut ws_b).await;
    assert_eq!(ev_a["documentKey"]["_id"], "o2", "client A resumes after o1 and gets o2");
    assert_eq!(ev_b["documentKey"]["_id"], "o2", "client B also gets o2 (shared bookmark)");
    drop(ws_a);
    drop(ws_b);

    // DELETE removes the bookmark; subsequent GET and DELETE return 404.
    let del = server.delete("/v1/db/shop/coll/orders/cursors/orders-worker", Some(&root)).await;
    assert_eq!(del.status, 200, "{:?}", del.body);
    assert_eq!(del.body["deleted"], true);
    assert_eq!(del.body["name"], "orders-worker");

    assert_eq!(
        server.get("/v1/db/shop/coll/orders/cursors/orders-worker", Some(&root)).await.status,
        404
    );
    assert_eq!(
        server.delete("/v1/db/shop/coll/orders/cursors/orders-worker", Some(&root)).await.status,
        404
    );
}

#[tokio::test]
async fn cursor_replicates_across_two_members_and_resumes_on_second_member() {
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");
    let eng_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).expect("open a"));
    let eng_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).expect("open b"));

    let srv_a = Server::start_with_engine(Arc::clone(&eng_a), Some(dir_a), true).await;
    let root_a = srv_a.root().await;
    srv_a.create_collection(&root_a, "shop", "orders").await;
    // Insert r0 BEFORE opening the live watch so r0 is strictly covered by the live stream's
    // delivered vector when tok1 is issued.
    srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "r0", "v": 0 })).await;

    // Open live watch on member A before inserting r1 so tok1 carries the caught-up vector.
    let (s, h, mut ws_a) = srv_a.handshake("/v1/db/shop/coll/orders/watch", &root_a).await;
    assert_eq!(s, 101, "{h}");
    srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "r1", "v": 1 })).await;
    let ev1 = next_event(&mut ws_a).await;
    assert_eq!(ev1["documentKey"]["_id"], "r1");
    let tok1 = ev1["resumeToken"].as_str().expect("tok1").to_string();
    drop(ws_a);

    let put = srv_a
        .put(
            "/v1/db/shop/coll/orders/cursors/shared-cursor",
            Some(&root_a),
            json!({ "resumeToken": tok1 }),
        )
        .await;
    assert_eq!(put.status, 200, "{:?}", put.body);

    // Insert r2 on member A, then replicate everything (users, collection, docs, __durable_cursors) to member B.
    srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "r2", "v": 2 })).await;
    replicate(&eng_a, &eng_b);

    let srv_b = Server::start_with_engine(Arc::clone(&eng_b), Some(dir_b), false).await;
    let root_b = srv_b.root().await;

    // Member B sees the replicated cursor.
    let got_b = srv_b.get("/v1/db/shop/coll/orders/cursors/shared-cursor", Some(&root_b)).await;
    assert_eq!(got_b.status, 200, "{:?}", got_b.body);
    assert_eq!(got_b.body["resumeToken"], tok1);
    assert_eq!(got_b.body["pendingEntries"], 1);
    assert_eq!(got_b.body["invalidated"], false);

    // Member B resumes via cursor_name: r0 (covered by tok1's delivered vector) must NOT be
    // redelivered, and r2 must arrive (foreign-member resume is at-least-once, so r1 may repeat once).
    let (sb, hb, mut ws_b) =
        srv_b.handshake("/v1/db/shop/coll/orders/watch?cursor_name=shared-cursor", &root_b).await;
    assert_eq!(sb, 101, "{hb}");
    let mut seen = Vec::new();
    for _ in 0..2 {
        let ev = next_event(&mut ws_b).await;
        let id = ev["documentKey"]["_id"].as_str().unwrap().to_string();
        assert_ne!(id, "r0", "member B must resume from replicated cursor past r0");
        seen.push(id.clone());
        if id == "r2" {
            break;
        }
    }
    assert!(seen.iter().any(|id| id == "r2"), "member B must deliver r2: {seen:?}");
}

#[tokio::test]
async fn monotonic_commit_protection_rejects_regression_and_reset_overrides() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;
    server.insert(&root, "shop", "orders", json!({ "_id": "m1" })).await;
    server.insert(&root, "shop", "orders", json!({ "_id": "m2" })).await;

    let (s, h, mut ws) =
        server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
    assert_eq!(s, 101, "{h}");
    let tok1 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    let tok2 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    drop(ws);

    // Commit newer tok2 first.
    let p2 = server
        .put("/v1/db/shop/coll/orders/cursors/mono", Some(&root), json!({ "resumeToken": tok2 }))
        .await;
    assert_eq!(p2.status, 200);
    assert_eq!(p2.body["advanced"], true);

    // Attempting to commit older tok1 must NOT regress the cursor.
    let p1 = server
        .put("/v1/db/shop/coll/orders/cursors/mono", Some(&root), json!({ "resumeToken": tok1 }))
        .await;
    assert_eq!(p1.status, 200, "{:?}", p1.body);
    assert_eq!(p1.body["advanced"], false, "older token must not advance/regress cursor");
    assert_eq!(p1.body["resumeToken"], tok2, "stored newer token must be preserved");

    let got = server.get("/v1/db/shop/coll/orders/cursors/mono", Some(&root)).await;
    assert_eq!(got.body["resumeToken"], tok2);

    // Explicit reset: true allows moving back to tok1.
    let reset = server
        .put(
            "/v1/db/shop/coll/orders/cursors/mono",
            Some(&root),
            json!({ "resumeToken": tok1, "reset": true }),
        )
        .await;
    assert_eq!(reset.status, 200);
    assert_eq!(reset.body["advanced"], true);
    assert_eq!(reset.body["resumeToken"], tok1);
}

#[tokio::test]
async fn validation_rejects_bad_names_bad_tokens_missing_body_and_resume_after_conflict() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;

    let valid_token = kimmy_core::ResumeToken::issued(
        kimmy_core::Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms(), 0),
            server.engine.node_id(),
            server.engine.origin().epoch,
        ),
        server.engine.origin(),
        VersionVector::new(),
    )
    .encode();

    // Bad cursor names.
    for bad_name in ["bad:name", "bad%20name", &"a".repeat(129)] {
        let res = server
            .put(
                &format!("/v1/db/shop/coll/orders/cursors/{bad_name}"),
                Some(&root),
                json!({ "resumeToken": valid_token }),
            )
            .await;
        assert_eq!(res.status, 400, "bad name {bad_name}: {:?}", res.body);
        assert_eq!(res.body["error"], "bad_request");
    }

    // Bad resume token.
    let bad_tok = server
        .put(
            "/v1/db/shop/coll/orders/cursors/good-name",
            Some(&root),
            json!({ "resumeToken": "not-a-valid-token" }),
        )
        .await;
    assert_eq!(bad_tok.status, 400, "{:?}", bad_tok.body);
    assert_eq!(bad_tok.body["error"], "bad_request");

    // Empty body (neither resumeToken nor refresh).
    let empty_body =
        server.put("/v1/db/shop/coll/orders/cursors/good-name", Some(&root), json!({})).await;
    assert_eq!(empty_body.status, 400, "{:?}", empty_body.body);
    assert_eq!(empty_body.body["error"], "bad_request");

    // reset: true without resumeToken.
    let bad_reset = server
        .put(
            "/v1/db/shop/coll/orders/cursors/good-name",
            Some(&root),
            json!({ "reset": true, "refresh": true }),
        )
        .await;
    assert_eq!(bad_reset.status, 400, "{:?}", bad_reset.body);

    // Mutually exclusive resume_after + cursor_name on watch.
    let (status, head, _) = server
        .handshake(
            &format!(
                "/v1/db/shop/coll/orders/watch?cursor_name=good-name&resume_after={valid_token}"
            ),
            &root,
        )
        .await;
    assert_eq!(status, 400, "mutually exclusive watch params must be 400: {head}");

    // Database and cluster watch reject cursor_name.
    let (db_status, db_head, _) =
        server.handshake("/v1/db/shop/watch?cursor_name=good-name", &root).await;
    assert_eq!(db_status, 400, "database watch must reject cursor_name: {db_head}");
    let (cl_status, cl_head, _) = server.handshake("/v1/watch?cursor_name=good-name", &root).await;
    assert_eq!(cl_status, 400, "cluster watch must reject cursor_name: {cl_head}");
}

#[tokio::test]
async fn rbac_requires_watch_and_rejects_read_only_principal() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;
    server.insert(&root, "shop", "orders", json!({ "_id": "r1" })).await;

    let (s, h, mut ws) =
        server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
    assert_eq!(s, 101, "{h}");
    let tok = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    drop(ws);

    let reader = server
        .create_user(
            &root,
            "reader",
            "reader-pass",
            json!([{ "db": "shop", "collection": "orders", "actions": ["read"] }]),
        )
        .await;
    let watcher = server
        .create_user(
            &root,
            "watcher",
            "watcher-pass",
            json!([{ "db": "shop", "collection": "orders", "actions": ["watch"] }]),
        )
        .await;

    // Read-only caller is rejected 403 on PUT, GET, LIST, DELETE.
    assert_eq!(
        server
            .put(
                "/v1/db/shop/coll/orders/cursors/c1",
                Some(&reader),
                json!({ "resumeToken": tok }),
            )
            .await
            .status,
        403
    );
    assert_eq!(server.get("/v1/db/shop/coll/orders/cursors", Some(&reader)).await.status, 403);
    assert_eq!(server.get("/v1/db/shop/coll/orders/cursors/c1", Some(&reader)).await.status, 403);
    assert_eq!(
        server.delete("/v1/db/shop/coll/orders/cursors/c1", Some(&reader)).await.status,
        403
    );

    // Watch-only caller (without write!) is allowed on PUT, GET, LIST, watch, DELETE.
    let put = server
        .put("/v1/db/shop/coll/orders/cursors/c1", Some(&watcher), json!({ "resumeToken": tok }))
        .await;
    assert_eq!(put.status, 200, "watch grant must allow PUT: {:?}", put.body);

    // Reader is still rejected 403 even once cursor exists.
    assert_eq!(server.get("/v1/db/shop/coll/orders/cursors/c1", Some(&reader)).await.status, 403);
    assert_eq!(
        server.delete("/v1/db/shop/coll/orders/cursors/c1", Some(&reader)).await.status,
        403
    );

    assert_eq!(server.get("/v1/db/shop/coll/orders/cursors/c1", Some(&watcher)).await.status, 200);
    assert_eq!(server.get("/v1/db/shop/coll/orders/cursors", Some(&watcher)).await.status, 200);
    let (ws_status, ws_head, _) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=c1", &watcher).await;
    assert_eq!(ws_status, 101, "{ws_head}");
    assert_eq!(
        server.delete("/v1/db/shop/coll/orders/cursors/c1", Some(&watcher)).await.status,
        200
    );
}

#[tokio::test]
async fn rewind_invalidation_surfaces_on_get_and_watch_and_clears_after_recommit() {
    let dir = tempfile::tempdir().expect("dir");
    let db_path = dir.path().join("kimmy.redb");

    // Phase 1: create collection, insert d1 & d2, commit durable cursor at d2.
    let target_hlc;
    {
        let engine = Arc::new(Engine::open(&db_path).expect("open 1"));
        let server = Server::start_with_engine(Arc::clone(&engine), None, true).await;
        let root = server.root().await;
        server.create_collection(&root, "shop", "orders").await;
        server.insert(&root, "shop", "orders", json!({ "_id": "d1" })).await;
        let (s, h, mut ws) =
            server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
        assert_eq!(s, 101, "{h}");
        let ev1 = next_event(&mut ws).await;
        assert_eq!(ev1["documentKey"]["_id"], "d1");
        let tok1_decoded =
            kimmy_core::ResumeToken::decode_client(ev1["resumeToken"].as_str().unwrap()).unwrap();
        target_hlc = tok1_decoded.hlc;

        // Commit cursor at d1 BEFORE d2 so the cursor itself survives the rewind to after d1,
        // or commit cursor at d1 and rewind to just after the cursor so the cursor document exists
        // after rewind while a subsequent write was discarded.
        let put = server
            .put(
                "/v1/db/shop/coll/orders/cursors/worker",
                Some(&root),
                json!({ "resumeToken": ev1["resumeToken"] }),
            )
            .await;
        assert_eq!(put.status, 200, "{:?}", put.body);
        drop(ws);

        // Record HLC right after cursor commit, then insert d2 which the rewind will discard.
        let after_cursor_hlc = engine.version_vector().unwrap().get(engine.origin());
        assert!(after_cursor_hlc >= target_hlc);
        server.insert(&root, "shop", "orders", json!({ "_id": "d2" })).await;

        // Rewind to `after_cursor_hlc`: discards d2, keeps `worker` cursor.
        engine.rewind_to(after_cursor_hlc).expect("rewind_to");
        server.shutdown().await;
    }

    // Phase 2: reopen engine (mints new epoch & sets rewind_origin) and run startup rewind hook.
    let engine2 = Arc::new(Engine::open(&db_path).expect("open 2"));
    assert!(engine2.rewind_origin().unwrap().is_some(), "reopened store has rewind_origin");
    let server2 = Server::start_with_engine(Arc::clone(&engine2), None, false).await;
    dispatch::write_the_rewind(&server2.state).expect("write_the_rewind");
    let root2 = server2.root().await;

    // GET reports invalidated + readAgain + Rewound.
    let got = server2.get("/v1/db/shop/coll/orders/cursors/worker", Some(&root2)).await;
    assert_eq!(got.status, 200, "{:?}", got.body);
    assert_eq!(got.body["invalidated"], true, "cursor must be invalidated after rewind");
    assert_eq!(got.body["readAgain"], true, "cursor must report readAgain: true");
    assert_eq!(got.body["invalidationReason"], "Rewound");

    // Refresh without a fresh resumeToken is refused 410.
    let bad_refresh = server2
        .put("/v1/db/shop/coll/orders/cursors/worker", Some(&root2), json!({ "refresh": true }))
        .await;
    assert_eq!(bad_refresh.status, 410, "{:?}", bad_refresh.body);
    assert_eq!(bad_refresh.body["error"], "resume_token_expired");

    // watch?cursor_name=worker upgrades and emits a clean invalidate / readAgain notice, then closes.
    let (ws_status, ws_head, mut ws2) =
        server2.handshake("/v1/db/shop/coll/orders/watch?cursor_name=worker", &root2).await;
    assert_eq!(ws_status, 101, "{ws_head}");
    let notice = next_event(&mut ws2).await;
    assert_eq!(notice["operationType"], "invalidate", "{notice}");
    assert_eq!(notice["reason"], "Rewound", "{notice}");
    assert_eq!(notice["readAgain"], true, "{notice}");
    assert_eq!(notice["cursorName"], "worker", "{notice}");
    assert!(
        tokio::time::timeout(Duration::from_secs(2), read_ws_frame(&mut ws2))
            .await
            .expect("close wait")
            .is_none(),
        "stream must close after invalidate notice"
    );

    // Cross-member check: replicate rewound store (including `rewind:<origin>` in `__durable_cursors`) to peer B.
    let dir_b = tempfile::tempdir().expect("dir_b");
    let eng_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).expect("open b"));
    replicate(&engine2, &eng_b);
    let srv_b = Server::start_with_engine(Arc::clone(&eng_b), Some(dir_b), false).await;
    let root_b = srv_b.root().await;
    let got_b = srv_b.get("/v1/db/shop/coll/orders/cursors/worker", Some(&root_b)).await;
    assert_eq!(got_b.status, 200, "{:?}", got_b.body);
    assert_eq!(got_b.body["invalidated"], true, "peer B must also see rewind invalidation");
    assert_eq!(got_b.body["invalidationReason"], "Rewound");

    // Re-committing a fresh post-rewind token clears invalidation.
    server2.insert(&root2, "shop", "orders", json!({ "_id": "d3" })).await;
    let (s3, h3, mut ws3) =
        server2.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root2).await;
    assert_eq!(s3, 101, "{h3}");
    let mut fresh_tok = String::new();
    for _ in 0..2 {
        let ev = next_event(&mut ws3).await;
        if ev["documentKey"]["_id"] == "d3" {
            fresh_tok = ev["resumeToken"].as_str().unwrap().to_string();
            break;
        }
    }
    assert!(!fresh_tok.is_empty(), "expected d3 event");
    drop(ws3);

    let recommit = server2
        .put(
            "/v1/db/shop/coll/orders/cursors/worker",
            Some(&root2),
            json!({ "resumeToken": fresh_tok }),
        )
        .await;
    assert_eq!(recommit.status, 200, "{:?}", recommit.body);
    assert_eq!(recommit.body["advanced"], true);
    assert_eq!(recommit.body["invalidated"], false);

    let got_after = server2.get("/v1/db/shop/coll/orders/cursors/worker", Some(&root2)).await;
    assert_eq!(got_after.body["invalidated"], false);
    assert_eq!(got_after.body["readAgain"], false);

    // Now watch?cursor_name=worker resumes cleanly and receives d4.
    let (s4, h4, mut ws4) =
        server2.handshake("/v1/db/shop/coll/orders/watch?cursor_name=worker", &root2).await;
    assert_eq!(s4, 101, "{h4}");
    server2.insert(&root2, "shop", "orders", json!({ "_id": "d4" })).await;
    let ev4 = next_event(&mut ws4).await;
    assert_eq!(ev4["documentKey"]["_id"], "d4");
}

#[tokio::test]
async fn quiet_topic_refresh_prevents_spurious_410_after_retention() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;
    server.create_collection(&root, "shop", "noise").await;

    server.insert(&root, "shop", "orders", json!({ "_id": "q1" })).await;
    let (s, h, mut ws) =
        server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
    assert_eq!(s, 101, "{h}");
    let ev1 = next_event(&mut ws).await;
    let tok1 = ev1["resumeToken"].as_str().unwrap().to_string();
    let t1_ms = kimmy_core::ResumeToken::decode_client(&tok1).unwrap().hlc.wall_ms;
    drop(ws);

    // Commit two identical cursors at tok1: `quiet-worker` will be refreshed, `stale-worker` will not.
    for name in ["quiet-worker", "stale-worker"] {
        let put = server
            .put(
                &format!("/v1/db/shop/coll/orders/cursors/{name}"),
                Some(&root),
                json!({ "resumeToken": tok1 }),
            )
            .await;
        assert_eq!(put.status, 200, "{:?}", put.body);
    }

    // Advance wall clock past 1s while another collection gets writes (orders stays quiet).
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    server.insert(&root, "shop", "noise", json!({ "_id": "n1" })).await;

    // Refresh quiet-worker: must advance stored watermark to a fresh anchor token.
    let refresh = server
        .put(
            "/v1/db/shop/coll/orders/cursors/quiet-worker",
            Some(&root),
            json!({ "refresh": true }),
        )
        .await;
    assert_eq!(refresh.status, 200, "{:?}", refresh.body);
    assert_eq!(refresh.body["refreshed"], true, "quiet collection must refresh");
    assert_eq!(refresh.body["advanced"], true);
    assert_eq!(refresh.body["invalidated"], false, "{:?}", refresh.body);
    assert_eq!(refresh.body["readAgain"], false, "{:?}", refresh.body);
    assert!(refresh.body.get("invalidationReason").is_none(), "{:?}", refresh.body);
    assert_ne!(
        refresh.body["resumeToken"].as_str().unwrap(),
        tok1,
        "refresh must advance stored resumeToken to fresh anchor"
    );

    // Collect oplog entries older than t1_ms + 600ms (expires tok1, retains refreshed anchor at t1_ms + 1200ms).
    let gc = server
        .engine
        .collect_garbage_at(t1_ms + 1_600, RetentionPolicy::new(1, 3_600))
        .expect("collect_garbage_at");
    assert!(gc.oplog_removed > 0, "retention should collect pre-refresh oplog entries");

    // Un-refreshed stale-worker now expires with 410.
    let (stale_status, stale_head, _) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=stale-worker", &root).await;
    assert_eq!(stale_status, 410, "un-refreshed cursor should expire with 410: {stale_head}");

    // Refreshed quiet-worker survives retention with NO 410 and delivers the next write on shop.orders.
    let (quiet_status, quiet_head, mut ws_q) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=quiet-worker", &root).await;
    assert_eq!(quiet_status, 101, "refreshed quiet cursor must not 410: {quiet_head}");
    server.insert(&root, "shop", "orders", json!({ "_id": "q2" })).await;
    let ev2 = next_event(&mut ws_q).await;
    assert_eq!(ev2["documentKey"]["_id"], "q2");
    drop(ws_q);

    // Non-quiet safety: q2 is now pending behind quiet-worker, so refresh MUST NOT skip q2.
    let no_skip = server
        .put(
            "/v1/db/shop/coll/orders/cursors/quiet-worker",
            Some(&root),
            json!({ "refresh": true }),
        )
        .await;
    assert_eq!(no_skip.status, 200, "{:?}", no_skip.body);
    assert_eq!(no_skip.body["refreshed"], false, "must not refresh when pending events exist");
    let (s_check, h_check, mut ws_check) =
        server.handshake("/v1/db/shop/coll/orders/watch?cursor_name=quiet-worker", &root).await;
    assert_eq!(s_check, 101, "{h_check}");
    let ev_check = next_event(&mut ws_check).await;
    assert_eq!(ev_check["documentKey"]["_id"], "q2", "q2 must not have been skipped");
}

#[tokio::test]
async fn durable_cursor_lag_metric_reports_lag_when_behind_and_zero_when_caught_up() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;

    // 0 when no cursors exist.
    let m0 = server.get("/metrics", None).await;
    assert_eq!(m0.status, 200);
    assert_eq!(parse_metric(&m0.raw_body, "kimmy_durable_cursor_lag_seconds"), 0.0);

    // Insert doc 1 and commit cursor right at doc 1 (caught up -> 0).
    server.insert(&root, "shop", "orders", json!({ "_id": "l1" })).await;
    let (s, h, mut ws) =
        server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
    assert_eq!(s, 101, "{h}");
    let tok1 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();

    let put1 = server
        .put(
            "/v1/db/shop/coll/orders/cursors/lag-worker",
            Some(&root),
            json!({ "resumeToken": tok1 }),
        )
        .await;
    assert_eq!(put1.status, 200);

    let m1 = server.get("/metrics", None).await;
    assert_eq!(parse_metric(&m1.raw_body, "kimmy_durable_cursor_lag_seconds"), 0.0);

    // Insert doc 2 and sleep briefly so lag > 0.
    server.insert(&root, "shop", "orders", json!({ "_id": "l2" })).await;
    let tok2 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    drop(ws);
    tokio::time::sleep(Duration::from_millis(80)).await;

    let got_behind = server.get("/v1/db/shop/coll/orders/cursors/lag-worker", Some(&root)).await;
    assert_eq!(got_behind.status, 200);
    assert_eq!(got_behind.body["pendingEntries"], 1);
    assert!(
        got_behind.body["lagSeconds"].as_f64().unwrap() >= 0.05,
        "expected positive cursor lagSeconds: {:?}",
        got_behind.body
    );

    let m2 = server.get("/metrics", None).await;
    let lag_secs = parse_metric(&m2.raw_body, "kimmy_durable_cursor_lag_seconds");
    assert!(lag_secs >= 0.05, "expected positive kimmy_durable_cursor_lag_seconds, got {lag_secs}");

    // Advance cursor to tok2 -> caught up again -> lag returns to 0.
    let put2 = server
        .put(
            "/v1/db/shop/coll/orders/cursors/lag-worker",
            Some(&root),
            json!({ "resumeToken": tok2 }),
        )
        .await;
    assert_eq!(put2.status, 200);

    let m3 = server.get("/metrics", None).await;
    assert_eq!(parse_metric(&m3.raw_body, "kimmy_durable_cursor_lag_seconds"), 0.0);
}

#[tokio::test]
async fn put_with_resume_token_and_refresh_true_and_back_to_back_refreshes_succeed() {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;

    let (s, h, mut ws) = server.handshake("/v1/db/shop/coll/orders/watch", &root).await;
    assert_eq!(s, 101, "{h}");
    server.insert(&root, "shop", "orders", json!({ "_id": "c1" })).await;
    let tok1 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    drop(ws);

    // Combined { resumeToken, refresh: true } must succeed (200, never 500) and advance to fresh anchor.
    let combo = server
        .put(
            "/v1/db/shop/coll/orders/cursors/combo",
            Some(&root),
            json!({ "resumeToken": tok1, "refresh": true }),
        )
        .await;
    assert_eq!(combo.status, 200, "{:?}", combo.body);
    assert_eq!(combo.body["advanced"], true);
    assert_eq!(combo.body["refreshed"], true);
    assert_eq!(combo.body["invalidated"], false, "{:?}", combo.body);
    assert_eq!(combo.body["readAgain"], false, "{:?}", combo.body);
    assert!(combo.body.get("invalidationReason").is_none(), "{:?}", combo.body);
    let tok_after_combo = combo.body["resumeToken"].as_str().unwrap().to_string();
    assert_ne!(tok_after_combo, tok1);

    // Back-to-back refreshes within the same millisecond must both succeed with distinct tokens.
    let r1 = server
        .put("/v1/db/shop/coll/orders/cursors/combo", Some(&root), json!({ "refresh": true }))
        .await;
    let r2 = server
        .put("/v1/db/shop/coll/orders/cursors/combo", Some(&root), json!({ "refresh": true }))
        .await;
    assert_eq!(r1.status, 200, "{:?}", r1.body);
    assert_eq!(r2.status, 200, "{:?}", r2.body);
    assert_eq!(r1.body["refreshed"], true);
    assert_eq!(r2.body["refreshed"], true);
    assert_eq!(r1.body["invalidated"], false, "{:?}", r1.body);
    assert_eq!(r1.body["readAgain"], false, "{:?}", r1.body);
    assert_eq!(r2.body["invalidated"], false, "{:?}", r2.body);
    assert_eq!(r2.body["readAgain"], false, "{:?}", r2.body);
    assert_ne!(r1.body["resumeToken"], tok_after_combo);
    assert_ne!(r2.body["resumeToken"], r1.body["resumeToken"]);
}

#[tokio::test]
async fn post_rewind_cursor_under_transient_replication_lag_returns_503_not_rewound() {
    let dir_a = tempfile::tempdir().expect("dir_a");
    let path_a = dir_a.path().join("a.redb");

    // Step 1: Member A undergoes a historical rewind and reopens.
    {
        let eng_a = Arc::new(Engine::open(&path_a).expect("open a1"));
        let srv_a = Server::start_with_engine(Arc::clone(&eng_a), None, true).await;
        let root_a = srv_a.root().await;
        srv_a.create_collection(&root_a, "shop", "orders").await;
        srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "init" })).await;
        let cut = eng_a.version_vector().unwrap().get(eng_a.origin());
        srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "discarded" })).await;
        eng_a.rewind_to(cut).expect("rewind a");
        srv_a.shutdown().await;
    }

    let eng_a = Arc::new(Engine::open(&path_a).expect("open a2"));
    let srv_a = Server::start_with_engine(Arc::clone(&eng_a), Some(dir_a), false).await;
    let root_a = srv_a.root().await;

    let dir_b = tempfile::tempdir().expect("dir_b");
    let dir_c = tempfile::tempdir().expect("dir_c");
    let eng_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).expect("open b"));
    let eng_c = Arc::new(Engine::open(&dir_c.path().join("c.redb")).expect("open c"));

    // Seed B and C with A's post-rewind state (users + shop.orders).
    replicate(&eng_a, &eng_b);
    replicate(&eng_a, &eng_c);

    // Member C writes c1 and replicates C -> A, but NOT yet to B.
    let coll_c = eng_c.get_collection("shop", "orders").unwrap();
    eng_c.insert(&coll_c, bson::doc! { "_id": "c1", "from": "c" }).unwrap();
    let c_origin = eng_c.origin();

    // Open watch on A before replicating C -> A so A's stream sees c1 and records C in H.
    let (s, h, mut ws_a) =
        srv_a.handshake("/v1/db/shop/coll/orders/watch?full_document=true", &root_a).await;
    assert_eq!(s, 101, "{h}");
    replicate(&eng_c, &eng_a);
    let ev_c1 = next_event(&mut ws_a).await;
    assert_eq!(ev_c1["documentKey"]["_id"], "c1");
    let tok_c1 = ev_c1["resumeToken"].as_str().unwrap().to_string();
    drop(ws_a);

    // Commit brand-new post-rewind cursor `fresh` on A (now A writes both `rewind:<A>` and `cursor:shop/orders/fresh`).
    let put = srv_a
        .put(
            "/v1/db/shop/coll/orders/cursors/fresh",
            Some(&root_a),
            json!({ "resumeToken": tok_c1 }),
        )
        .await;
    assert_eq!(put.status, 200, "{:?}", put.body);
    assert_eq!(put.body["invalidated"], false);

    // Replicate ONLY A's own entries (including `__durable_cursors` and `rewind:<A>`) to B,
    // withholding C's `c1` to simulate transient C -> B replication lag.
    let a_vec = eng_a.version_vector().unwrap();
    let window = eng_a.entries_for_peer(Hlc::ZERO, 1024, WalkScope::Request).unwrap();
    let without_c: Vec<_> =
        window.entries.into_iter().filter(|e| e.stamp.origin() != c_origin).collect();
    let mut a_only_vec = VersionVector::new();
    a_only_vec.insert(eng_a.origin(), a_vec.get(eng_a.origin()));
    eng_b
        .apply_peer_batch(&a_only_vec, &without_c, a_vec.get(eng_a.origin()), false)
        .expect("apply a-only entries to b");

    let srv_b = Server::start_with_engine(Arc::clone(&eng_b), Some(dir_b), false).await;
    let root_b = srv_b.root().await;

    // Member B must NOT falsely report Rewound on GET, watch, or refresh.
    let got_b = srv_b.get("/v1/db/shop/coll/orders/cursors/fresh", Some(&root_b)).await;
    assert_eq!(got_b.status, 200, "{:?}", got_b.body);
    assert_eq!(
        got_b.body["invalidated"], false,
        "transient lag must not falsely mark post-rewind cursor as Rewound: {:?}",
        got_b.body
    );

    let (ws_status, ws_head, _) =
        srv_b.handshake("/v1/db/shop/coll/orders/watch?cursor_name=fresh", &root_b).await;
    assert_eq!(
        ws_status, 503,
        "transient lag must return 503 resume_not_yet, not 101 Rewound: {ws_head}"
    );

    let refresh_b = srv_b
        .put("/v1/db/shop/coll/orders/cursors/fresh", Some(&root_b), json!({ "refresh": true }))
        .await;
    assert_eq!(
        refresh_b.status, 503,
        "refresh under transient lag must return 503 resume_not_yet, not 410: {:?}",
        refresh_b.body
    );
    assert_eq!(refresh_b.body["error"], "resume_not_yet");
}

#[tokio::test]
async fn failed_refresh_validation_leaves_no_partial_mutation_and_refresh_404_creates_no_collection()
 {
    let server = Server::start().await;
    let root = server.root().await;
    server.create_collection(&root, "shop", "orders").await;

    // Refresh-only PUT on missing cursor returns 404 and does NOT lazily create `__durable_cursors`.
    let missing = server
        .put("/v1/db/shop/coll/orders/cursors/missing", Some(&root), json!({ "refresh": true }))
        .await;
    assert_eq!(missing.status, 404, "{:?}", missing.body);
    assert!(
        server.engine.get_collection("__kimmy", "__durable_cursors").is_err(),
        "404 refresh-only PUT must not create __kimmy.__durable_cursors"
    );

    // Create an expired token via retention.
    server.insert(&root, "shop", "orders", json!({ "_id": "e1" })).await;
    let (s, h, mut ws) =
        server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
    assert_eq!(s, 101, "{h}");
    let expired_tok = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
    let t1_ms = kimmy_core::ResumeToken::decode_client(&expired_tok).unwrap().hlc.wall_ms;
    drop(ws);

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    server.insert(&root, "shop", "orders", json!({ "_id": "e2" })).await;
    server.engine.collect_garbage_at(t1_ms + 1_500, RetentionPolicy::new(1, 3_600)).expect("gc");

    // PUT { resumeToken: expired, refresh: true } fails 410 and must NOT create the cursor.
    let failed = server
        .put(
            "/v1/db/shop/coll/orders/cursors/ghost",
            Some(&root),
            json!({ "resumeToken": expired_tok, "refresh": true }),
        )
        .await;
    assert_eq!(failed.status, 410, "{:?}", failed.body);
    let check = server.get("/v1/db/shop/coll/orders/cursors/ghost", Some(&root)).await;
    assert_eq!(check.status, 404, "failed 410 PUT must leave no cursor created: {:?}", check.body);
}

#[tokio::test]
async fn retrying_pre_rewind_token_without_reset_does_not_clear_rewind_invalidation() {
    let dir = tempfile::tempdir().expect("dir");
    let db_path = dir.path().join("kimmy.redb");
    let tok1;

    {
        let engine = Arc::new(Engine::open(&db_path).expect("open 1"));
        let server = Server::start_with_engine(Arc::clone(&engine), None, true).await;
        let root = server.root().await;
        server.create_collection(&root, "shop", "orders").await;
        server.insert(&root, "shop", "orders", json!({ "_id": "d1" })).await;

        let (s, h, mut ws) =
            server.handshake("/v1/db/shop/coll/orders/watch?from_start=true", &root).await;
        assert_eq!(s, 101, "{h}");
        tok1 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
        drop(ws);

        let put = server
            .put(
                "/v1/db/shop/coll/orders/cursors/worker",
                Some(&root),
                json!({ "resumeToken": tok1 }),
            )
            .await;
        assert_eq!(put.status, 200);

        let cut = engine.version_vector().unwrap().get(engine.origin());
        server.insert(&root, "shop", "orders", json!({ "_id": "d2" })).await;
        engine.rewind_to(cut).expect("rewind");
        server.shutdown().await;
    }

    let engine2 = Arc::new(Engine::open(&db_path).expect("open 2"));
    let server2 = Server::start_with_engine(Arc::clone(&engine2), Some(dir), false).await;
    // Idempotency check on write_the_rewind too.
    dispatch::write_the_rewind(&server2.state).expect("write_the_rewind 1");
    dispatch::write_the_rewind(&server2.state).expect("write_the_rewind 2");
    let root2 = server2.root().await;

    // Retrying the exact pre-rewind token (from superseded epoch) must be rejected 410 and NOT clear Rewound.
    let retry = server2
        .put("/v1/db/shop/coll/orders/cursors/worker", Some(&root2), json!({ "resumeToken": tok1 }))
        .await;
    assert_eq!(retry.status, 410, "pre-rewind epoch token must be refused: {:?}", retry.body);

    let got = server2.get("/v1/db/shop/coll/orders/cursors/worker", Some(&root2)).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body["invalidated"], true, "Rewound invalidation must still stand");
    assert_eq!(got.body["invalidationReason"], "Rewound");

    // Also test a foreign-issued token stored before rewind: retrying the same token without reset: true
    // must NOT clear Rewound even when its issuer node is not the rewound node.
    let foreign_node = kimmy_core::NodeId::generate();
    let foreign_origin = kimmy_core::Origin::new(foreign_node, kimmy_core::Epoch::ZERO);
    let foreign_tok = kimmy_core::ResumeToken::issued(
        kimmy_core::Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms(), 0),
            foreign_node,
            kimmy_core::Epoch::ZERO,
        ),
        foreign_origin,
        VersionVector::new(),
    )
    .encode();
    let cursors_meta = engine2.get_collection("__kimmy", "__durable_cursors").unwrap();
    engine2
        .replace(
            &cursors_meta,
            &kimmy_core::DocId::String("cursor:shop/orders/foreign-worker".into()),
            bson::doc! {
                "_id": "cursor:shop/orders/foreign-worker",
                "database": "shop",
                "collection": "orders",
                "name": "foreign-worker",
                "resumeToken": foreign_tok.clone(),
                "knownRewinds": [],
                "updatedAt": 1i64,
                "updatedBy": "root",
            },
            true,
        )
        .unwrap();

    let retry_foreign = server2
        .put(
            "/v1/db/shop/coll/orders/cursors/foreign-worker",
            Some(&root2),
            json!({ "resumeToken": foreign_tok }),
        )
        .await;
    assert_eq!(retry_foreign.status, 200, "{:?}", retry_foreign.body);
    assert_eq!(retry_foreign.body["advanced"], false, "same pre-rewind token must not advance");
    assert_eq!(retry_foreign.body["invalidated"], true, "response must report invalidated: true");
    assert_eq!(retry_foreign.body["invalidationReason"], "Rewound");

    let got_foreign =
        server2.get("/v1/db/shop/coll/orders/cursors/foreign-worker", Some(&root2)).await;
    assert_eq!(got_foreign.body["invalidated"], true);
    assert_eq!(got_foreign.body["invalidationReason"], "Rewound");
}

#[tokio::test]
async fn multi_origin_from_start_cursor_reports_zero_lag_refreshes_and_enforces_monotonicity() {
    let dir_a = tempfile::tempdir().expect("dir_a");
    let dir_b = tempfile::tempdir().expect("dir_b");
    let eng_a = Arc::new(Engine::open(&dir_a.path().join("a.redb")).expect("open a"));
    let eng_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).expect("open b"));

    let srv_a = Server::start_with_engine(Arc::clone(&eng_a), Some(dir_a), true).await;
    let root_a = srv_a.root().await;
    srv_a.create_collection(&root_a, "shop", "orders").await;
    srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "a1", "src": "a" })).await;

    replicate(&eng_a, &eng_b);
    let coll_b = eng_b.get_collection("shop", "orders").unwrap();
    eng_b.insert(&coll_b, bson::doc! { "_id": "b1", "src": "b" }).unwrap();
    replicate(&eng_b, &eng_a);

    // Bootstrap via watch?from_start=true on Member A: both tokens carry empty `issued.delivered`.
    let (s, h, mut ws) = srv_a
        .handshake("/v1/db/shop/coll/orders/watch?cursor_name=multi&from_start=true", &root_a)
        .await;
    assert_eq!(s, 101, "{h}");
    let ev1 = next_event(&mut ws).await;
    let ev2 = next_event(&mut ws).await;
    assert_eq!(ev1["documentKey"]["_id"], "a1");
    assert_eq!(ev2["documentKey"]["_id"], "b1");
    let tok_a1 = ev1["resumeToken"].as_str().unwrap().to_string();
    let tok_b1 = ev2["resumeToken"].as_str().unwrap().to_string();
    drop(ws);

    // Commit tok_b1: client is 100% caught up across both origins.
    let p_b1 = srv_a
        .put(
            "/v1/db/shop/coll/orders/cursors/multi",
            Some(&root_a),
            json!({ "resumeToken": tok_b1 }),
        )
        .await;
    assert_eq!(p_b1.status, 200, "{:?}", p_b1.body);
    assert_eq!(p_b1.body["advanced"], true);

    tokio::time::sleep(Duration::from_millis(60)).await;

    // 1. GET reports 0 pendingEntries and 0.0 lagSeconds.
    let got = srv_a.get("/v1/db/shop/coll/orders/cursors/multi", Some(&root_a)).await;
    assert_eq!(got.status, 200, "{:?}", got.body);
    assert_eq!(got.body["pendingEntries"], 0, "caught-up multi-origin cursor: {:?}", got.body);
    assert_eq!(got.body["lagSeconds"], 0.0, "caught-up multi-origin cursor: {:?}", got.body);

    // 2. /metrics reports 0.0 lag.
    let metrics = srv_a.get("/metrics", None).await;
    assert_eq!(parse_metric(&metrics.raw_body, "kimmy_durable_cursor_lag_seconds"), 0.0);

    // 3. Monotonic guard rejects older tok_a1 (earlier arrival seq on same issuer).
    let regress = srv_a
        .put(
            "/v1/db/shop/coll/orders/cursors/multi",
            Some(&root_a),
            json!({ "resumeToken": tok_a1 }),
        )
        .await;
    assert_eq!(regress.status, 200, "{:?}", regress.body);
    assert_eq!(
        regress.body["advanced"], false,
        "tok_a1 at earlier arrival seq must not regress tok_b1"
    );
    assert_eq!(regress.body["resumeToken"], tok_b1);

    // 4. Quiet-topic refresh succeeds on the caught-up multi-origin cursor.
    let refresh = srv_a
        .put("/v1/db/shop/coll/orders/cursors/multi", Some(&root_a), json!({ "refresh": true }))
        .await;
    assert_eq!(refresh.status, 200, "{:?}", refresh.body);
    assert_eq!(
        refresh.body["refreshed"], true,
        "caught-up multi-origin from_start cursor must refresh"
    );
    assert_eq!(refresh.body["invalidated"], false, "{:?}", refresh.body);
    assert_eq!(refresh.body["readAgain"], false, "{:?}", refresh.body);
}

#[tokio::test]
async fn metrics_lag_respects_peer_rewind_with_over_256_cursors() {
    let dir_a = tempfile::tempdir().expect("dir_a");
    let path_a = dir_a.path().join("a.redb");

    {
        let eng_a = Arc::new(Engine::open(&path_a).expect("open a1"));
        let srv_a = Server::start_with_engine(Arc::clone(&eng_a), None, true).await;
        let root_a = srv_a.root().await;
        srv_a.create_collection(&root_a, "shop", "orders").await;

        let (s, h, mut ws) = srv_a.handshake("/v1/db/shop/coll/orders/watch", &root_a).await;
        assert_eq!(s, 101, "{h}");
        srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "d1" })).await;
        let tok1 = next_event(&mut ws).await["resumeToken"].as_str().unwrap().to_string();
        drop(ws);

        // Create 260 cursors directly in `__kimmy.__durable_cursors` (> METRICS_MAX_CURSORS = 256).
        let cursors_meta = eng_a.create_system_collection("__kimmy", "__durable_cursors").unwrap();
        eng_a
            .write_batch(kimmy_storage::WriterHolder::Bulk, |scope| {
                for i in 0..260u32 {
                    let name = format!("c-{i:03}");
                    let id = format!("cursor:shop/orders/{name}");
                    scope.replace(
                        &cursors_meta,
                        &kimmy_core::DocId::String(id.clone()),
                        bson::doc! {
                            "_id": id,
                            "database": "shop",
                            "collection": "orders",
                            "name": name,
                            "resumeToken": tok1.clone(),
                            "knownRewinds": [],
                            "updatedAt": 1i64,
                            "updatedBy": "root",
                        },
                        true,
                    )?;
                }
                Ok(())
            })
            .unwrap();

        let cut = eng_a.version_vector().unwrap().get(eng_a.origin());
        srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "d2" })).await;
        eng_a.rewind_to(cut).expect("rewind");
        srv_a.shutdown().await;
    }

    let eng_a = Arc::new(Engine::open(&path_a).expect("open a2"));
    let srv_a = Server::start_with_engine(Arc::clone(&eng_a), Some(dir_a), false).await;
    dispatch::write_the_rewind(&srv_a.state).expect("write_the_rewind");
    let root_a = srv_a.root().await;
    srv_a.insert(&root_a, "shop", "orders", json!({ "_id": "d3" })).await;

    let dir_b = tempfile::tempdir().expect("dir_b");
    let eng_b = Arc::new(Engine::open(&dir_b.path().join("b.redb")).expect("open b"));
    replicate(&eng_a, &eng_b);

    let srv_b = Server::start_with_engine(Arc::clone(&eng_b), Some(dir_b), false).await;
    let root_b = srv_b.root().await;

    tokio::time::sleep(Duration::from_millis(80)).await;

    let got_b = srv_b.get("/v1/db/shop/coll/orders/cursors/c-000", Some(&root_b)).await;
    assert_eq!(got_b.status, 200, "{:?}", got_b.body);
    assert_eq!(got_b.body["invalidated"], true);
    assert_eq!(got_b.body["invalidationReason"], "Rewound");

    // All 260 cursors are invalidated by A's rewind marker (`rewind:<A>`), so `/metrics` must read 0.0.
    let m_b = srv_b.get("/metrics", None).await;
    assert_eq!(
        parse_metric(&m_b.raw_body, "kimmy_durable_cursor_lag_seconds"),
        0.0,
        "peer rewind marker must be found even with >= 256 cursors"
    );
}
