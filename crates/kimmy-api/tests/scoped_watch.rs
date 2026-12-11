//! End-to-end tests for database-scoped (`GET /v1/db/{db}/watch`) and
//! cluster-scoped (`GET /v1/watch`) change-stream WebSocket routes.

use std::sync::Arc;
use std::time::Duration;

use kimmy_auth::TokenIssuer;
use kimmy_storage::Engine;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const SECRET: &str = "an-adequately-long-test-secret-for-hs256";
const ROOT_PASSWORD: &str = "root-password";

struct Server {
    base: String,
    _dir: tempfile::TempDir,
}

struct Res {
    status: u16,
    body: Value,
}

impl Server {
    async fn start() -> Self {
        Self::start_with_limits(kimmy_api::RequestLimits {
            request_timeout: Duration::from_secs(3600),
            ..kimmy_api::RequestLimits::default()
        })
        .await
    }

    async fn start_with_limits(limits: kimmy_api::RequestLimits) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).expect("open"));
        let users = kimmy_auth::UserStore::open(&engine).expect("open users");
        users.bootstrap_root(&engine, "root", ROOT_PASSWORD).expect("bootstrap root");
        let tokens = TokenIssuer::new(SECRET, 3600).expect("issuer");
        let state =
            kimmy_api::state(Arc::clone(&engine), tokens, false, kimmy_api::RateLimits::disabled())
                .expect("state");

        let app = kimmy_api::router_with_limits(state, None, limits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let _ = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .await;
        });

        Self { base: format!("http://{addr}"), _dir: dir }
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

    async fn post(&self, path: &str, token: Option<&str>, body: Value) -> Res {
        self.request("POST", path, token, Some(body)).await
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

    async fn open_watch(&self, path: &str, token: &str) -> TcpStream {
        let (status, head, stream) = self.handshake(path, token).await;
        assert_eq!(status, 101, "expected 101 upgrade on {path}: {head}");
        stream
    }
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

#[tokio::test]
async fn database_watch_delivers_all_collections_in_db_and_filters_other_dbs() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "items"})).await;
    server.post("/v1/db/other/collections", Some(&root), json!({"name": "logs"})).await;

    let mut socket = server.open_watch("/v1/db/shop/watch?full_document=true", &root).await;

    // Write to another database first — must not appear on shop's stream.
    let r = server.post("/v1/db/other/coll/logs/docs", Some(&root), json!({"_id": 99})).await;
    assert_eq!(r.status, 200);
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "item": "pen"}))
        .await;
    assert_eq!(r.status, 200);
    let r = server
        .post("/v1/db/shop/coll/items/docs", Some(&root), json!({"_id": 2, "sku": "A1"}))
        .await;
    assert_eq!(r.status, 200);

    let first = read_event(&mut socket).await;
    assert_eq!(first["operationType"], "insert", "{first}");
    assert_eq!(first["database"], "shop", "{first}");
    assert_eq!(first["collection"], "orders", "{first}");
    assert_eq!(first["documentKey"]["_id"], 1, "{first}");
    assert_eq!(first["fullDocument"]["item"], "pen", "{first}");

    let second = read_event(&mut socket).await;
    assert_eq!(second["operationType"], "insert", "{second}");
    assert_eq!(second["database"], "shop", "{second}");
    assert_eq!(second["collection"], "items", "{second}");
    assert_eq!(second["documentKey"]["_id"], 2, "{second}");
    assert_eq!(second["fullDocument"]["sku"], "A1", "{second}");

    // Dropping one collection must not invalidate the database stream.
    let drop = server.delete("/v1/db/shop/coll/items", Some(&root)).await;
    assert_eq!(drop.status, 200);
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 3, "item": "pad"}))
        .await;
    assert_eq!(r.status, 200);

    let third = read_event(&mut socket).await;
    assert_eq!(third["operationType"], "insert", "{third}");
    assert_eq!(third["database"], "shop", "{third}");
    assert_eq!(third["collection"], "orders", "{third}");
    assert_eq!(third["documentKey"]["_id"], 3, "{third}");
}

#[tokio::test]
async fn cluster_watch_delivers_across_databases_and_resumes_cleanly() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/alpha/collections", Some(&root), json!({"name": "a"})).await;
    server.post("/v1/db/beta/collections", Some(&root), json!({"name": "b"})).await;

    let mut socket = server.open_watch("/v1/watch", &root).await;

    server.post("/v1/db/alpha/coll/a/docs", Some(&root), json!({"_id": 10})).await;
    server.post("/v1/db/beta/coll/b/docs", Some(&root), json!({"_id": 20})).await;

    let ev1 = read_event(&mut socket).await;
    assert_eq!(
        (&ev1["database"], &ev1["collection"], &ev1["documentKey"]["_id"]),
        (&json!("alpha"), &json!("a"), &json!(10))
    );
    let token1 = ev1["resumeToken"].as_str().expect("resumeToken").to_string();

    let ev2 = read_event(&mut socket).await;
    assert_eq!(
        (&ev2["database"], &ev2["collection"], &ev2["documentKey"]["_id"]),
        (&json!("beta"), &json!("b"), &json!(20))
    );
    drop(socket);

    // Write while disconnected, then resume after ev1 and verify ev2 and ev3 arrive in order.
    server.post("/v1/db/alpha/coll/a/docs", Some(&root), json!({"_id": 30})).await;

    let mut resumed = server.open_watch(&format!("/v1/watch?resume_after={token1}"), &root).await;
    let r1 = read_event(&mut resumed).await;
    assert_eq!(
        (&r1["database"], &r1["collection"], &r1["documentKey"]["_id"]),
        (&json!("beta"), &json!("b"), &json!(20))
    );
    let r2 = read_event(&mut resumed).await;
    assert_eq!(
        (&r2["database"], &r2["collection"], &r2["documentKey"]["_id"]),
        (&json!("alpha"), &json!("a"), &json!(30))
    );
}

#[tokio::test]
async fn database_watch_enforces_rbac_and_system_database_isolation() {
    let server = Server::start().await;
    let root = server.root().await;

    let single_coll = server
        .create_user(
            &root,
            "single_coll",
            "password-single",
            json!([{"db": "shop", "collection": "orders", "actions": ["watch"]}]),
        )
        .await;
    let db_reader = server
        .create_user(
            &root,
            "db_reader",
            "password-reader",
            json!([{"db": "shop", "collection": "*", "actions": ["read"]}]),
        )
        .await;
    let db_watcher = server
        .create_user(
            &root,
            "db_watcher",
            "password-dbwatch",
            json!([{"db": "shop", "collection": "*", "actions": ["watch"]}]),
        )
        .await;
    let star_watcher = server
        .create_user(
            &root,
            "star_watcher",
            "password-starwatch",
            json!([{"db": "*", "collection": "*", "actions": ["watch"]}]),
        )
        .await;

    // Collection-scoped grant cannot watch the whole database.
    assert_eq!(server.handshake("/v1/db/shop/watch", &single_coll).await.0, 403);
    // Read does not imply watch.
    assert_eq!(server.handshake("/v1/db/shop/watch", &db_reader).await.0, 403);
    // Database-wide watch grant works for its database only.
    assert_eq!(server.handshake("/v1/db/shop/watch", &db_watcher).await.0, 101);
    assert_eq!(server.handshake("/v1/db/other/watch", &db_watcher).await.0, 403);
    assert_eq!(server.handshake("/v1/watch", &db_watcher).await.0, 403);
    // ADR-079: wildcard grant never reaches the system database `__kimmy`.
    assert_eq!(server.handshake("/v1/db/__kimmy/watch", &star_watcher).await.0, 403);
    // Admin may watch `__kimmy`.
    assert_eq!(server.handshake("/v1/db/__kimmy/watch", &root).await.0, 101);
}

#[tokio::test]
async fn cluster_watch_enforces_rbac_and_omits_system_database_events_for_non_admin() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;

    let partial = server
        .create_user(
            &root,
            "partial_cluster",
            "password-partial",
            json!([{"db": "*", "collection": "orders*", "actions": ["watch"]}]),
        )
        .await;
    let star_watcher = server
        .create_user(
            &root,
            "star_cluster",
            "password-star",
            json!([{"db": "*", "collection": "*", "actions": ["watch"]}]),
        )
        .await;

    assert_eq!(server.handshake("/v1/watch", &partial).await.0, 403);

    // Non-admin `*.*` watcher upgrades, does NOT see `__kimmy.__users` writes, and DOES see `shop.orders`.
    let mut non_admin_stream =
        server.open_watch("/v1/watch?full_document=true", &star_watcher).await;
    let mut admin_stream = server.open_watch("/v1/watch", &root).await;

    // Creating a user writes to `__kimmy.__users`.
    let _ = server
        .create_user(
            &root,
            "secret_user",
            "super-secret-pass",
            json!([{"db": "shop", "collection": "orders", "actions": ["read"]}]),
        )
        .await;
    // Follow with a normal document write in `shop.orders`.
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 77, "ok": true}))
        .await;
    assert_eq!(r.status, 200);

    // Non-admin stream must skip `__kimmy.__users` and deliver `shop.orders` first.
    let non_admin_ev = read_event(&mut non_admin_stream).await;
    assert_eq!(
        non_admin_ev["database"], "shop",
        "non-admin must never receive __kimmy events: {non_admin_ev}"
    );
    assert_eq!(non_admin_ev["collection"], "orders", "{non_admin_ev}");
    assert_eq!(non_admin_ev["documentKey"]["_id"], 77, "{non_admin_ev}");

    // Admin stream does receive the `__kimmy.__users` write ahead of `shop.orders`.
    let admin_ev1 = read_event(&mut admin_stream).await;
    assert_eq!(admin_ev1["database"], "__kimmy", "{admin_ev1}");
    assert_eq!(admin_ev1["collection"], "__users", "{admin_ev1}");
    let admin_ev2 = read_event(&mut admin_stream).await;
    assert_eq!(admin_ev2["database"], "shop", "{admin_ev2}");
    assert_eq!(admin_ev2["collection"], "orders", "{admin_ev2}");
}

#[tokio::test]
async fn scoped_watch_refuses_non_upgrade_unknown_query_and_malformed_token() {
    let server = Server::start().await;
    let root = server.root().await;

    for path in ["/v1/db/shop/watch", "/v1/watch"] {
        // Plain GET (no WebSocket upgrade headers) returns JSON 400 envelope.
        let plain = server.request("GET", path, Some(&root), None).await;
        assert_eq!(plain.status, 400, "plain GET {path}: {:?}", plain.body);
        assert_eq!(plain.body["error"], "bad_request", "{:?}", plain.body);

        // Unknown query parameter returns 400 before upgrade.
        let (status, head, _) = server.handshake(&format!("{path}?bogus=1"), &root).await;
        assert_eq!(status, 400, "unknown query on {path}: {head}");

        // Malformed resume token returns 400 before upgrade.
        let (status, head, _) =
            server.handshake(&format!("{path}?resume_after=not-a-valid-token"), &root).await;
        assert_eq!(status, 400, "malformed token on {path}: {head}");
    }
}

#[tokio::test]
async fn request_deadline_does_not_apply_to_database_or_cluster_watch() {
    let server = Server::start_with_limits(kimmy_api::RequestLimits {
        request_timeout: Duration::from_millis(200),
        ..kimmy_api::RequestLimits::default()
    })
    .await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;

    let mut db_stream = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster_stream = server.open_watch("/v1/watch", &root).await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 5})).await;
    assert_eq!(r.status, 200);

    let db_ev = read_event(&mut db_stream).await;
    assert_eq!(
        (&db_ev["database"], &db_ev["collection"], &db_ev["documentKey"]["_id"]),
        (&json!("shop"), &json!("orders"), &json!(5))
    );
    let cl_ev = read_event(&mut cluster_stream).await;
    assert_eq!(
        (&cl_ev["database"], &cl_ev["collection"], &cl_ev["documentKey"]["_id"]),
        (&json!("shop"), &json!("orders"), &json!(5))
    );
}
