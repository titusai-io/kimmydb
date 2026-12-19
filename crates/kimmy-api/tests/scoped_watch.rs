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
    engine: Arc<Engine>,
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

        Self { base: format!("http://{addr}"), engine, _dir: dir }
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

    /// A handshake the server refuses: its status and its JSON body.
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
        stream.read_exact(&mut body).await.expect("the body");
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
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

/// A token whose next entry retention has collected is `410 resume_token_expired` on both
/// scopes, before the upgrade, as on a collection's stream: the stream is opened before the
/// socket is, so a gap is an answer and not a socket that closes unexplained.
#[tokio::test]
async fn a_resume_past_a_collected_entry_is_refused_410_on_database_and_cluster_scope() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;

    let mut socket = server.open_watch("/v1/watch", &root).await;
    for id in [1, 2] {
        let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": id})).await;
        assert_eq!(r.status, 200, "{:?}", r.body);
    }
    let first = read_event(&mut socket).await;
    assert_eq!(first["documentKey"]["_id"], 1, "{first}");
    let token = first["resumeToken"].as_str().expect("a resume token").to_string();
    drop(socket);

    // Retention collects the log from its oldest entry on: here through the second insert, past the token.
    let orders = server.engine.get_collection("shop", "orders").unwrap();
    let entries = server
        .engine
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries;
    let second = entries
        .iter()
        .find(|e| e.collection == orders.id && e.doc_id == Some(kimmy_core::DocId::Int64(2)))
        .expect("the second insert's entry")
        .stamp;
    for entry in entries.iter().filter(|e| e.stamp <= second) {
        server.engine.collect_oplog_entry_for_test(&entry.stamp);
    }

    for path in ["/v1/db/shop/watch", "/v1/watch"] {
        let (status, body) = server.refused(&format!("{path}?resume_after={token}"), &root).await;
        assert_eq!(
            (status, &body["error"]),
            (410, &json!("resume_token_expired")),
            "{path}: {body}"
        );
    }
}

/// A stage of a replacing `$out` is a hidden collection (ADR-272): no client can name it, so
/// neither scope shows its creation or its writes. The write to the collection a client can
/// name, after them, is the first event either stream delivers. On a runtime of several workers,
/// as a server's is, so the pump's reads of the store run under `block_in_place`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hidden_collection_is_left_out_of_database_and_cluster_streams() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;

    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;
    let deadline = kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    let orders = server.engine.get_collection("shop", "orders").unwrap();
    let stage = server
        .engine
        .create_stage("shop", "orders.__stg.t1", orders.merge_policy, deadline)
        .expect("a stage");
    server.engine.insert(&stage, bson::doc! { "_id": 1, "staged": true }).expect("a staged write");
    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 2})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let event = read_event(socket).await;
        assert_eq!(
            (&event["collection"], &event["documentKey"]["_id"]),
            (&json!("orders"), &json!(2)),
            "{scope}: the stage's creation or write was shown: {event}"
        );
    }
}

/// The events of one stream up to the write of `_id` `sentinel`, which is not among them, as
/// `database.collection operation _id v`, `v` the full document's field where the stream sends it.
async fn events_until(socket: &mut TcpStream, sentinel: &str) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        let event = read_event(socket).await;
        if event["documentKey"]["_id"] == json!(sentinel) {
            return seen;
        }
        seen.push(format!(
            "{}.{} {} {} {}",
            event["database"].as_str().unwrap_or("-"),
            event["collection"].as_str().unwrap_or("-"),
            event["operationType"].as_str().unwrap_or("-"),
            event["documentKey"]["_id"],
            event["fullDocument"]["v"].as_str().unwrap_or("-")
        ));
    }
}

const STAGE: &str = "orders.__stg.p1";

/// A peer's stage `stage` of a replacing `$out` into `shop.orders`, filled with `_id` 1 and 2
/// (`v` "new"): its creation and two writes, as this member would pull them. The peer is kept
/// for the bind it makes.
fn a_peer_s_filled_stage(stage: &str) -> (tempfile::TempDir, Engine, Vec<kimmy_core::OplogEntry>) {
    use kimmy_core::{CollectionId, Hlc, MergePolicy};
    let peer_dir = tempfile::tempdir().unwrap();
    let peer = Engine::open(&peer_dir.path().join("kimmy.redb")).unwrap();
    let deadline = Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    let made = peer.create_stage("shop", stage, MergePolicy::Document, deadline).unwrap();
    peer.insert(&made, bson::doc! { "_id": 1, "v": "new" }).unwrap();
    peer.insert(&made, bson::doc! { "_id": 2, "v": "new" }).unwrap();
    let staged: Vec<kimmy_core::OplogEntry> = peer
        .entries_for_peer(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .entries
        .into_iter()
        .filter(|e| e.collection == CollectionId::derive("shop", stage))
        .collect();
    assert_eq!(staged.len(), 3, "premise: the stage's creation and its two writes");
    (peer_dir, peer, staged)
}

/// The peer's `BindCollection` of `stage` to `shop.orders`, applied to `server` as a pull's
/// window would bring it after `staged`, which `server` already holds; both engines' logical
/// clocks are advanced past the bind so subsequent writes are strictly above it.
fn bind_the_stage(
    server: &Server,
    peer: &Engine,
    staged: &[kimmy_core::OplogEntry],
    stage: &str,
) -> kimmy_core::Stamp {
    use kimmy_core::{CollectionBind, CollectionId, Hlc, OpKind, OplogEntry, Stamp, VersionVector};
    let last = staged.iter().map(|e| e.stamp.hlc).max().unwrap();
    let served = server.engine.resolve("shop", "orders").unwrap();
    let life = served.meta.created.max(served.visible.map_or(Hlc::ZERO, |v| v.hlc));
    let server_highest = server
        .engine
        .read_oplog_from(Hlc::ZERO, 10_000, kimmy_storage::WalkScope::Background)
        .unwrap()
        .into_iter()
        .map(|e| e.stamp.hlc)
        .max()
        .unwrap_or(Hlc::ZERO);
    let bind_hlc = life.max(last).max(server_highest).successor();
    let bind_stamp = Stamp::new(bind_hlc, peer.node_id(), peer.epoch());
    peer.advance_clock_past(&bind_stamp);
    let bind = OplogEntry {
        stamp: bind_stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive("shop", "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: "shop".into(),
                name: "orders".into(),
                physical: stage.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    let mut theirs = VersionVector::default();
    for entry in staged {
        theirs.observe(entry.stamp);
    }
    theirs.observe(bind.stamp);
    let mine = server.engine.witnessed_vector().unwrap();
    server
        .engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            std::slice::from_ref(&bind),
            kimmy_storage::PeerWindow {
                scanned_to: bind.stamp.hlc,
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut kimmy_storage::SyncOutcome::default(),
        )
        .unwrap();
    assert_eq!(
        server.engine.resolve("shop", "orders").unwrap().physical,
        stage,
        "premise: the bind is visible"
    );
    // A write the caller makes next is stamped above the bind, deterministically via HLC.
    server.engine.advance_clock_past(&bind.stamp);
    bind.stamp
}

/// A name whose served physical is a bound stage (ADR-272: a peer's stage, filled, then its
/// `BindCollection`). Before the bind the live streams meet the stage's creation and writes and
/// show none of them (a sentinel write after them proves they were met); after it, a write to the
/// name reaches both under the name, so whether the stage serves the name is asked again and not
/// kept from the first meeting. A stream opened after the bind replays nothing stamped at or below
/// it: not the stage's earlier writes, and not the write (`_id` 1 "old") of the collection the
/// name served before, which the bind buried, even to a caller who may watch the system database.
/// It replays the write to the name made after the bind, under the name.
#[tokio::test]
async fn a_bound_name_s_writes_reach_database_and_cluster_streams_under_the_name() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "v": "old"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;

    // The peer's stage, filled, arrives: hidden, and met by both live streams.
    let (_peer_dir, peer, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert!(shown.is_empty(), "{scope}: the unbound stage was shown: {shown:?}");
    }

    // The bind makes the stage the physical `orders` serves.
    bind_the_stage(&server, &peer, &staged, STAGE);

    let mut replay =
        server.open_watch("/v1/db/shop/watch?from_start=true&full_document=true", &root).await;
    let mut replay_all =
        server.open_watch("/v1/watch?from_start=true&full_document=true", &root).await;
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 3, "v": "after"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s2"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s2").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 3 -".to_string(),
            ],
            "{scope}: the replacement event, the write to the bound name under the name, and nothing else"
        );
    }
    for (scope, socket) in [("database", &mut replay), ("cluster", &mut replay_all)] {
        let replayed: Vec<String> = events_until(socket, "s1")
            .await
            .into_iter()
            .filter(|event| !event.starts_with("__kimmy."))
            .collect();
        assert!(
            replayed.is_empty(),
            "{scope}: a replay opened after the bind delivered something stamped at or below it: \
             {replayed:?}"
        );
        let replayed = events_until(socket, "s2").await;
        assert_eq!(
            replayed,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 3 after".to_string(),
            ],
            "{scope}: the replay delivers the replacement event and the write to the name made after the bind"
        );
    }
}

/// A write to the collection a bind replaced, stamped above the bind by a member that had not met it, is lost to the replacement and
/// is reported: a database stream and a cluster stream are told an `outReplaced` event under the name, though the identity it was
/// addressed to is buried and no register answer names it, and a stream of another database is told nothing.
#[tokio::test]
async fn a_write_a_bind_made_late_reaches_database_and_cluster_streams_as_an_out_replaced_event() {
    use kimmy_core::{CollectionId, Hlc, OpKind, OplogEntry, Stamp, VersionVector};
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    server.post("/v1/db/elsewhere/collections", Some(&root), json!({"name": "other"})).await;
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "v": "old"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;
    let mut elsewhere = server.open_watch("/v1/db/elsewhere/watch", &root).await;
    let (_peer_dir, peer, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &peer, &staged, STAGE);

    let late = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() + 20, 0),
            peer.node_id(),
            peer.epoch(),
        ),
        kind: OpKind::Replace,
        collection: CollectionId::derive("shop", "orders"),
        doc_id: Some(kimmy_core::DocId::Int64(1)),
        body: Some(bson::serialize_to_vec(&bson::doc! { "_id": 1_i64, "v": "late" }).unwrap()),
        meta: None,
    };
    let mut theirs = VersionVector::default();
    theirs.observe(late.stamp);
    let mine = server.engine.witnessed_vector().unwrap();
    server
        .engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            std::slice::from_ref(&late),
            kimmy_storage::PeerWindow {
                scanned_to: late.stamp.hlc,
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut kimmy_storage::SyncOutcome::default(),
        )
        .unwrap();
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r =
        server.post("/v1/db/elsewhere/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let told = events_until(socket, "s1")
            .await
            .into_iter()
            .filter(|event| event.starts_with("shop.orders"))
            .collect::<Vec<_>>();
        assert_eq!(
            told,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders outReplaced 1 -".to_string(),
            ],
            "{scope}"
        );
    }
    assert!(
        events_until(&mut elsewhere, "s1").await.is_empty(),
        "another database is told nothing"
    );
}

/// A served stage's vector shadow is named as its parent is, and as an ordinary collection's shadow
/// is: a write to `orders.__stg.p1.__vectors` reaches both streams as `orders.__vectors`, where the
/// stage serves `orders`, beside `other.__vectors` under its own name; so does a write to the
/// shadow of the recreation's physical collection that serves the name after it is dropped and made
/// again. The shadow of a stage that serves no name is hidden, as the stage is.
#[tokio::test]
async fn a_served_stage_s_vector_shadow_is_named_for_its_logical_collection() {
    use kimmy_core::vector_meta::shadow_name;
    const UNBOUND: &str = "orders.__stg.p2";
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let (_peer_dir, peer, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &peer, &staged, STAGE);
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;

    let deadline = kimmy_core::Hlc::new(kimmy_storage::physical_now_ms() + 60_000, 0);
    server
        .engine
        .create_stage("shop", UNBOUND, kimmy_core::MergePolicy::Document, deadline)
        .expect("a stage that serves no name");
    for (physical, id) in [(shadow_name(STAGE), "v1"), (shadow_name(UNBOUND), "v2")] {
        let shadow = server.engine.create_system_collection("shop", &physical).expect("a shadow");
        server.engine.insert(&shadow, bson::doc! { "_id": id }).unwrap();
    }
    let shadow = server.engine.create_system_collection("shop", "other.__vectors").unwrap();
    server.engine.insert(&shadow, bson::doc! { "_id": "v3" }).unwrap();
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders.__vectors insert \"v1\" -".to_string(),
                "shop.other.__vectors insert \"v3\" -".to_string(),
            ],
            "{scope}: the served stage's shadow under its parent's name, the unbound stage's not at all"
        );
    }

    // The name dropped and made again is served by a recreation's physical collection, whose shadow
    // is named as the stage's was.
    assert!(server.engine.drop_collection("shop", "orders").unwrap());
    server.engine.create_collection("shop", "orders").unwrap();
    let recreated = server.engine.resolve("shop", "orders").unwrap().physical;
    assert!(kimmy_core::is_recreation_name(&recreated), "premise: {recreated}");
    std::thread::sleep(Duration::from_millis(3));
    let shadow = server.engine.create_system_collection("shop", &shadow_name(&recreated)).unwrap();
    server.engine.insert(&shadow, bson::doc! { "_id": "v4" }).unwrap();
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s2"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s2").await;
        assert_eq!(
            shown,
            vec!["shop.orders.__vectors insert \"v4\" -".to_string()],
            "{scope}: the recreation's shadow under the name, and nothing of the drop"
        );
    }
}

/// A stage's writes made before its bind are never delivered, also to a stream open across the bind
/// that reads them only after it: they are stamped below the bind. A pull often brings a stage's
/// last writes and its bind in one window. Here the streams cannot read between the stage's
/// arrival and the bind (the test's runtime runs one task at a time, and nothing is awaited
/// between the two). The write to the name after the bind arrives under the name.
#[tokio::test]
async fn an_open_stream_that_reads_a_stage_s_writes_after_its_bind_gets_none_of_them() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "v": "old"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let mut database = server.open_watch("/v1/db/shop/watch?full_document=true", &root).await;
    let mut cluster = server.open_watch("/v1/watch?full_document=true", &root).await;

    let (_peer_dir, peer, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &peer, &staged, STAGE);

    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 3, "v": "after"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 3 after".to_string(),
            ],
            "{scope}: the replacement event, none of the stage's writes made before the bind, and the write after it"
        );
    }
}

/// The collection a bind replaced says nothing once the bind is visible, also to a stream that met
/// it and named it before: a write made to it just before the bind and read after it is left out on
/// both scopes, and so is all of it on a stream that first meets it after the bind, as a replay
/// does. The write to the name made after the bind arrives under the name.
#[tokio::test]
async fn the_collection_a_bind_replaced_says_nothing_once_the_bind_is_visible() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;
    let r = server
        .post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 1, "v": "old"}))
        .await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s0"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s0").await;
        assert_eq!(shown, vec!["shop.orders insert 1 -".to_string()], "{scope}: met `orders`");
    }

    // With nothing awaited, the streams read none of this before the bind buries `orders`.
    let orders = server.engine.get_collection("shop", "orders").unwrap();
    server.engine.insert(&orders, bson::doc! { "_id": 9, "v": "old" }).unwrap();
    let (_peer_dir, peer, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &peer, &staged, STAGE);

    let mut replay = server.open_watch("/v1/watch?from_start=true", &root).await;
    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 3})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 3 -".to_string(),
            ],
            "{scope}: the replacement event, nothing of the replaced collection or of the stage below the bind, and the \
             write to the name after it"
        );
    }
    let replayed: Vec<String> = events_until(&mut replay, "s0")
        .await
        .into_iter()
        .filter(|event| !event.starts_with("__kimmy."))
        .collect();
    assert!(replayed.is_empty(), "the replay delivered the replaced collection: {replayed:?}");
    let replayed: Vec<String> = events_until(&mut replay, "s1")
        .await
        .into_iter()
        .filter(|event| !event.starts_with("__kimmy."))
        .collect();
    assert_eq!(
        replayed,
        vec![
            "shop.orders collectionReplaced null -".to_string(),
            "shop.orders insert 3 -".to_string(),
        ],
        "the replay after the first sentinel"
    );
}

/// Whether a hidden physical serves its name is asked at every event, also once it has: a stage
/// that served `orders`, met by both streams while it did, is buried by a second replacing `$out`'s
/// bind, and a write to it read after that bind is left out on both scopes, to root too. Neither
/// stage's writes made before its own bind arrive; the writes to the name after each bind do,
/// under the name.
#[tokio::test]
async fn a_stage_bound_away_after_a_stream_named_it_is_left_out_of_that_stream() {
    const SECOND: &str = "orders.__stg.p2";
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;
    let (_first_dir, first, staged) = a_peer_s_filled_stage(STAGE);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &first, &staged, STAGE);
    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 3})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 3 -".to_string(),
            ],
            "{scope}: the replacement event and the first stage met while it serves the name, above its bind"
        );
    }

    // A write to the first stage, then the second stage and its bind, with nothing awaited
    // between, so the streams read the write after the first stage is bound away.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let served = server.engine.resolve("shop", "orders").unwrap();
    assert_eq!(served.physical, STAGE, "premise: the first stage serves the name");
    server.engine.insert(&served.meta, bson::doc! { "_id": 7 }).unwrap();
    let (_second_dir, second, staged) = a_peer_s_filled_stage(SECOND);
    server.engine.apply_batch(&staged).unwrap();
    bind_the_stage(&server, &second, &staged, SECOND);

    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": 8})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s2"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s2").await;
        assert_eq!(
            shown,
            vec![
                "shop.orders collectionReplaced null -".to_string(),
                "shop.orders insert 8 -".to_string(),
            ],
            "{scope}: the second replacement event and the write to the name after the second bind, and not the first stage's write \
             or the second stage's writes before its bind"
        );
    }
}

/// A stream names a collection a client can name from what it kept when it first met it, and does
/// not ask again. One that met `items` goes on naming the events it reads of it after a plain drop
/// as `shop.items`, here a write made just before the drop and read after it. A replay opened after
/// the drop meets the collection only then and cannot name it: the database stream leaves it out,
/// and the cluster stream shows it unnamed, to a caller who may watch the system database alone.
#[tokio::test]
async fn an_open_stream_names_a_collection_dropped_after_it_met_it_as_it_did_then() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "items"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    let watcher = server
        .create_user(
            &root,
            "watcher",
            "watcher-password-long",
            json!([{"db": "*", "actions": ["watch"]}]),
        )
        .await;
    let mut database = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster = server.open_watch("/v1/watch", &root).await;
    let r = server.post("/v1/db/shop/coll/items/docs", Some(&root), json!({"_id": 1})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s0"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s0").await;
        assert_eq!(shown, vec!["shop.items insert 1 -".to_string()], "{scope}: met `items`");
    }

    // With nothing awaited, the streams read none of this before the drop.
    let items = server.engine.get_collection("shop", "items").unwrap();
    server.engine.insert(&items, bson::doc! { "_id": 9 }).unwrap();
    assert!(server.engine.drop_collection("shop", "items").unwrap());

    let mut replays = [
        ("database replay", server.open_watch("/v1/db/shop/watch?from_start=true", &root).await),
        ("cluster replay", server.open_watch("/v1/watch?from_start=true", &root).await),
        ("watcher's replay", server.open_watch("/v1/watch?from_start=true", &watcher).await),
    ];
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in [("database", &mut database), ("cluster", &mut cluster)] {
        let shown = events_until(socket, "s1").await;
        assert_eq!(
            shown,
            vec!["shop.items insert 9 -".to_string()],
            "{scope}: the dropped collection's write under the name the stream met it by"
        );
    }
    for (who, socket) in &mut replays {
        let mut shown = Vec::new();
        for sentinel in ["s0", "s1"] {
            let events: Vec<String> = events_until(socket, sentinel)
                .await
                .into_iter()
                .filter(|event| !event.starts_with("__kimmy."))
                .collect();
            shown.push(events);
        }
        let expected: Vec<Vec<String>> = match *who {
            "cluster replay" => {
                vec![vec!["-.- insert 1 -".to_string()], vec!["-.- insert 9 -".to_string()]]
            }
            _ => vec![vec![], vec![]],
        };
        assert_eq!(shown, expected, "{who}: the collection dropped before it opened");
    }
}

/// ADR-079, failing closed: an event of a collection this member can no longer name (here a
/// dropped collection of the system database) is not shown on the cluster scope to a caller
/// with `watch` over every database, and is shown to one who may watch all of `__kimmy`.
#[tokio::test]
async fn an_unnamed_collection_s_events_reach_only_a_caller_who_may_watch_the_system_database() {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    let watcher = server
        .create_user(
            &root,
            "watcher",
            "watcher-password-long",
            json!([{"db": "*", "actions": ["watch"]}]),
        )
        .await;
    let probe = server
        .engine
        .create_system_collection(kimmy_auth::SYSTEM_DB, "probe")
        .expect("a system collection");
    server.engine.insert(&probe, bson::doc! { "_id": "leak", "secret": "s" }).expect("a write");
    assert!(server.engine.drop_collection(kimmy_auth::SYSTEM_DB, "probe").unwrap());

    let mut watching = server.open_watch("/v1/watch?from_start=true", &watcher).await;
    let mut admin = server.open_watch("/v1/watch?from_start=true", &root).await;
    let r =
        server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": "sentinel"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (who, socket, shown) in [("watcher", &mut watching, false), ("admin", &mut admin, true)] {
        let mut seen = false;
        loop {
            let event = read_event(socket).await;
            seen |= event["documentKey"]["_id"] == json!("leak");
            if event["documentKey"]["_id"] == json!("sentinel") {
                break;
            }
        }
        assert_eq!(seen, shown, "{who}: the dropped system collection's write");
    }
}

async fn raw_events_until(socket: &mut TcpStream, sentinel: &str) -> Vec<serde_json::Value> {
    let mut seen = Vec::new();
    loop {
        let event = read_event(socket).await;
        if event["documentKey"]["_id"] == json!(sentinel) {
            return seen;
        }
        seen.push(event);
    }
}

fn stamp_text(stamp: &kimmy_core::Stamp) -> String {
    format!("{}-{}-{}", stamp.hlc, stamp.node, stamp.epoch.to_hex())
}

/// End-to-end WebSocket coverage of `collectionReplaced` on database and cluster streams:
/// 1. Live database and cluster streams deliver `collectionReplaced` once with `database`,
///    `collection`, `resumeToken`, `clusterTime`, and `bindingStamp`, stay open, and deliver the
///    post-flip sentinel; another database's stream sees nothing; a collection stream ends with
///    `invalidate` (`CollectionReplaced`) and never receives `collectionReplaced`.
/// 2. Resuming from the `collectionReplaced` event's `resumeToken` does not repeat it and delivers
///    the post-flip sentinel.
/// 3. Opening `from_start=true` after the flip delivers `collectionReplaced` once as history,
///    followed by the sentinel.
/// 4. A second flip delivers a second `collectionReplaced` with a distinct `bindingStamp`,
///    followed by the sentinel.
#[tokio::test]
async fn collection_replaced_event_on_database_and_cluster_streams_live_resume_history_and_two_flips()
 {
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;
    server.post("/v1/db/elsewhere/collections", Some(&root), json!({"name": "items"})).await;

    let mut db_live = server.open_watch("/v1/db/shop/watch", &root).await;
    let mut cluster_live = server.open_watch("/v1/watch", &root).await;
    let mut elsewhere_live = server.open_watch("/v1/db/elsewhere/watch", &root).await;
    let mut coll_live = server.open_watch("/v1/db/shop/coll/orders/watch", &root).await;

    // Pre-flip write, drained on all live streams before the bind buries the old physical.
    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": "pre"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    for (scope, socket) in
        [("database", &mut db_live), ("cluster", &mut cluster_live), ("collection", &mut coll_live)]
    {
        let pre = read_event(socket).await;
        assert_eq!(pre["operationType"], "insert", "{scope}: pre-flip write: {pre}");
        assert_eq!(pre["documentKey"]["_id"], "pre", "{scope}: pre-flip write: {pre}");
    }

    // Flip 1.
    let (_p1_dir, peer1, staged1) = a_peer_s_filled_stage("orders.__stg.cr_api_1");
    server.engine.apply_batch(&staged1).unwrap();
    let bind1 = bind_the_stage(&server, &peer1, &staged1, "orders.__stg.cr_api_1");

    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": "post1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r =
        server.post("/v1/db/elsewhere/coll/items/docs", Some(&root), json!({"_id": "se1"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    let mut db_cr_token = String::new();
    for (scope, socket) in [("database", &mut db_live), ("cluster", &mut cluster_live)] {
        let events = raw_events_until(socket, "s1").await;
        let relevant: Vec<&serde_json::Value> = events
            .iter()
            .filter(|e| e["database"] == "shop" && e["collection"] == "orders")
            .collect();
        let ops: Vec<&str> =
            relevant.iter().map(|e| e["operationType"].as_str().unwrap_or("")).collect();
        assert_eq!(
            ops,
            vec!["collectionReplaced", "insert"],
            "{scope}: one collectionReplaced, then post-flip write: {relevant:?}"
        );
        let cr = relevant[0];
        assert_eq!(cr["database"], "shop", "{scope}: {cr}");
        assert_eq!(cr["collection"], "orders", "{scope}: {cr}");
        assert_eq!(cr["bindingStamp"], stamp_text(&bind1), "{scope}: {cr}");
        assert!(cr["resumeToken"].is_string(), "{scope}: {cr}");
        assert!(cr["clusterTime"].is_string(), "{scope}: {cr}");
        assert!(cr.get("documentKey").is_none(), "{scope}: {cr}");
        if scope == "database" {
            db_cr_token = cr["resumeToken"].as_str().unwrap().to_string();
        }
    }

    // Other database saw nothing.
    let elsewhere_events = raw_events_until(&mut elsewhere_live, "se1").await;
    assert!(
        elsewhere_events.is_empty(),
        "elsewhere database must not receive shop.orders collectionReplaced: {elsewhere_events:?}"
    );

    // Collection stream ends with invalidate(CollectionReplaced) and never receives
    // collectionReplaced.
    let end_coll = read_event(&mut coll_live).await;
    assert_eq!(end_coll["operationType"], "invalidate");
    assert_eq!(end_coll["reason"], "CollectionReplaced");

    // 2. Resuming from the collectionReplaced resumeToken does not repeat it and delivers post1.
    let mut resumed =
        server.open_watch(&format!("/v1/db/shop/watch?resume_after={db_cr_token}"), &root).await;
    let after_resume = raw_events_until(&mut resumed, "s1").await;
    assert!(
        after_resume.iter().all(|e| e["operationType"] != "collectionReplaced"),
        "resume after collectionReplaced must not repeat it: {after_resume:?}"
    );
    assert!(
        after_resume
            .iter()
            .any(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == "post1"),
        "resume delivers post-flip write: {after_resume:?}"
    );

    // 3. from_start=true after flip delivers collectionReplaced once as history, then post1.
    let mut replay = server.open_watch("/v1/db/shop/watch?from_start=true", &root).await;
    let hist = raw_events_until(&mut replay, "s1").await;
    let hist_crs: Vec<&serde_json::Value> =
        hist.iter().filter(|e| e["operationType"] == "collectionReplaced").collect();
    assert_eq!(hist_crs.len(), 1, "from_start delivers collectionReplaced once: {hist:?}");
    assert_eq!(hist_crs[0]["bindingStamp"], stamp_text(&bind1));
    assert!(
        hist.iter().any(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == "post1"),
        "from_start delivers post-flip write after collectionReplaced: {hist:?}"
    );

    // 4. Flip 2: live stream and from_start both see two flips with distinct bindingStamps.
    let (_p2_dir, peer2, staged2) = a_peer_s_filled_stage("orders.__stg.cr_api_2");
    server.engine.apply_batch(&staged2).unwrap();
    let bind2 = bind_the_stage(&server, &peer2, &staged2, "orders.__stg.cr_api_2");
    assert_ne!(bind1, bind2);

    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": "post2"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r = server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s2"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    let live2 = raw_events_until(&mut db_live, "s2").await;
    let live2_crs: Vec<&serde_json::Value> =
        live2.iter().filter(|e| e["operationType"] == "collectionReplaced").collect();
    assert_eq!(live2_crs.len(), 1, "second flip delivers one more collectionReplaced: {live2:?}");
    assert_eq!(live2_crs[0]["bindingStamp"], stamp_text(&bind2));
    assert!(
        live2.iter().any(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == "post2")
    );

    let mut replay2 = server.open_watch("/v1/db/shop/watch?from_start=true", &root).await;
    let hist2 = raw_events_until(&mut replay2, "s2").await;
    let hist2_stamps: Vec<&str> = hist2
        .iter()
        .filter(|e| e["operationType"] == "collectionReplaced")
        .map(|e| e["bindingStamp"].as_str().unwrap())
        .collect();
    assert_eq!(
        hist2_stamps,
        vec![stamp_text(&bind1), stamp_text(&bind2)],
        "two flips deliver two collectionReplaced events with distinct bindingStamps"
    );
    assert!(
        hist2.iter().any(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == "post2")
    );
}

/// A parked binding emits no `collectionReplaced` on WebSocket streams while parked, and delivers
/// exactly one `collectionReplaced` once released and taking effect, followed by the post-flip
/// sentinel.
#[tokio::test]
async fn parked_binding_emits_collection_replaced_only_on_release_over_websocket() {
    use kimmy_core::{CollectionBind, CollectionId, Hlc, OpKind, OplogEntry, Stamp, VersionVector};
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "other"})).await;

    let (_peer_dir, peer, staged) = a_peer_s_filled_stage("orders.__stg.cr_park");
    server.engine.apply_batch(&staged).unwrap();
    let mut db_live = server.open_watch("/v1/db/shop/watch", &root).await;

    let last = staged.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();
    let wall = last.max(kimmy_storage::physical_now_ms()) + 5;
    let bind = OplogEntry {
        stamp: Stamp::new(Hlc::new(wall, 0), peer.node_id(), peer.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive("shop", "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: "shop".into(),
                name: "orders".into(),
                physical: "orders.__stg.cr_park".into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    // Park ahead of position.
    server.engine.apply_batch(std::slice::from_ref(&bind)).unwrap();
    let r =
        server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s_parked"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let while_parked = raw_events_until(&mut db_live, "s_parked").await;
    assert!(
        while_parked.iter().all(|e| e["operationType"] != "collectionReplaced"),
        "parked binding must not emit collectionReplaced: {while_parked:?}"
    );

    // Release in position.
    let mut theirs = VersionVector::default();
    for entry in &staged {
        theirs.observe(entry.stamp);
    }
    theirs.observe(bind.stamp);
    let mine = server.engine.witnessed_vector().unwrap();
    server
        .engine
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            std::slice::from_ref(&bind),
            kimmy_storage::PeerWindow {
                scanned_to: bind.stamp.hlc,
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut kimmy_storage::SyncOutcome::default(),
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(3));

    let r = server.post("/v1/db/shop/coll/orders/docs", Some(&root), json!({"_id": "post"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);
    let r =
        server.post("/v1/db/shop/coll/other/docs", Some(&root), json!({"_id": "s_released"})).await;
    assert_eq!(r.status, 200, "{:?}", r.body);

    let after = raw_events_until(&mut db_live, "s_released").await;
    let crs: Vec<&serde_json::Value> =
        after.iter().filter(|e| e["operationType"] == "collectionReplaced").collect();
    assert_eq!(crs.len(), 1, "released parked binding emits one collectionReplaced: {after:?}");
    assert_eq!(crs[0]["database"], "shop");
    assert_eq!(crs[0]["collection"], "orders");
    assert_eq!(crs[0]["bindingStamp"], stamp_text(&bind.stamp));
    assert!(
        after.iter().any(|e| e["operationType"] == "insert" && e["documentKey"]["_id"] == "post")
    );
}

#[tokio::test]
async fn live_websocket_parked_wakes_on_grant_release_without_later_write() {
    use kimmy_core::{CollectionBind, CollectionId, Hlc, OpKind, OplogEntry, Stamp, VersionVector};
    let server = Server::start().await;
    let root = server.root().await;
    server.post("/v1/db/shop/collections", Some(&root), json!({"name": "orders"})).await;

    let (_peer_dir, peer, staged) = a_peer_s_filled_stage("orders.__stg.cr_wake");
    server.engine.apply_batch(&staged).unwrap();
    let mut db_live = server.open_watch("/v1/db/shop/watch", &root).await;

    let last = staged.iter().map(|e| e.stamp.hlc.wall_ms).max().unwrap();
    let wall = last.max(kimmy_storage::physical_now_ms()) + 5;
    let bind = OplogEntry {
        stamp: Stamp::new(Hlc::new(wall, 0), peer.node_id(), peer.epoch()),
        kind: OpKind::BindCollection,
        collection: CollectionId::derive("shop", "orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: "shop".into(),
                name: "orders".into(),
                physical: "orders.__stg.cr_wake".into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    server.engine.apply_batch(std::slice::from_ref(&bind)).unwrap();

    // Park a WebSocket reader task on `read_event` before releasing via grant.
    let reader = tokio::spawn(async move {
        let ev = tokio::time::timeout(Duration::from_secs(3), read_event(&mut db_live)).await;
        (ev, db_live)
    });
    tokio::time::sleep(Duration::from_millis(60)).await;

    let mut vv = VersionVector::default();
    vv.observe(bind.stamp);
    server.engine.absorb_version_vector(&vv).unwrap();

    let (ev, _db_live) = reader.await.unwrap();
    let ev = ev.expect("live WebSocket must wake immediately on grant release with no later write");
    assert_eq!(ev["operationType"], "collectionReplaced", "{ev}");
    assert_eq!(ev["database"], "shop", "{ev}");
    assert_eq!(ev["collection"], "orders", "{ev}");
    assert_eq!(ev["bindingStamp"], stamp_text(&bind.stamp), "{ev}");
}
