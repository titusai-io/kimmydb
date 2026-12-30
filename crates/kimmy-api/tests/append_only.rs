//! End-to-end HTTP, RBAC, TTL, MCP-parity, and metrics tests for `appendOnly` collections.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_api::egress::{EgressPolicy, WEBHOOKS};
use kimmy_auth::{Action, Grant, Principal, TokenIssuer};
use kimmy_core::{DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};
use kimmy_storage::Engine;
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
    raw_body: String,
}

impl Server {
    async fn start() -> Self {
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
        let text = String::from_utf8_lossy(&raw).into_owned();
        let (head, raw_body) = text.split_once("\r\n\r\n").expect("http response");
        let status = head
            .lines()
            .next()
            .expect("status line")
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse::<u16>()
            .expect("u16");
        let body = serde_json::from_str(raw_body).unwrap_or(Value::Null);
        Res { status, body, raw_body: raw_body.to_string() }
    }

    async fn login(&self, user: &str, password: &str) -> String {
        let res = self
            .request(
                "POST",
                "/v1/auth/login",
                None,
                Some(json!({ "user": user, "password": password })),
            )
            .await;
        assert_eq!(res.status, 200, "login failed: {}", res.body);
        res.body["token"].as_str().expect("token").to_string()
    }

    async fn create_user(&self, root: &str, user: &str, password: &str, grants: Value) -> String {
        let res = self
            .request(
                "POST",
                "/v1/users",
                Some(root),
                Some(json!({ "user": user, "password": password, "grants": grants })),
            )
            .await;
        assert_eq!(res.status, 201, "create user failed: {}", res.body);
        self.login(user, password).await
    }
}

#[tokio::test]
async fn create_defaults_merge_policy_to_document_and_reports_append_only_in_create_and_describe() {
    let s = Server::start().await;
    let root = s.login("root", ROOT_PASSWORD).await;

    // 1. appendOnly: true with omitted mergePolicy -> defaults to document.
    let res = s
        .request(
            "POST",
            "/v1/db/shop/collections",
            Some(&root),
            Some(json!({ "name": "events", "appendOnly": true })),
        )
        .await;
    assert_eq!(res.status, 200, "{}", res.body);
    assert_eq!(res.body["appendOnly"], json!(true));
    assert_eq!(res.body["mergePolicy"], json!("document"));

    let desc = s.request("GET", "/v1/db/shop/coll/events/describe", Some(&root), None).await;
    assert_eq!(desc.status, 200, "{}", desc.body);
    assert_eq!(desc.body["appendOnly"], json!(true));
    assert_eq!(desc.body["mergePolicy"], json!("document"));

    // Immutable: attempting to recreate with appendOnly: false returns 409 conflict.
    let dup = s
        .request(
            "POST",
            "/v1/db/shop/collections",
            Some(&root),
            Some(json!({ "name": "events", "appendOnly": false })),
        )
        .await;
    assert_eq!(dup.status, 409, "{}", dup.body);

    // 2. Omitted appendOnly -> defaults to false and mergePolicy: field.
    let plain = s
        .request("POST", "/v1/db/shop/collections", Some(&root), Some(json!({ "name": "orders" })))
        .await;
    assert_eq!(plain.status, 200, "{}", plain.body);
    assert_eq!(plain.body["appendOnly"], json!(false));
    assert_eq!(plain.body["mergePolicy"], json!("field"));

    let desc_plain = s.request("GET", "/v1/db/shop/coll/orders/describe", Some(&root), None).await;
    assert_eq!(desc_plain.status, 200, "{}", desc_plain.body);
    assert_eq!(desc_plain.body["appendOnly"], json!(false));

    // 3. Explicit mergePolicy: "field" with appendOnly: true is honored.
    let explicit_field = s
        .request(
            "POST",
            "/v1/db/shop/collections",
            Some(&root),
            Some(json!({ "name": "events_field", "appendOnly": true, "mergePolicy": "field" })),
        )
        .await;
    assert_eq!(explicit_field.status, 200, "{}", explicit_field.body);
    assert_eq!(explicit_field.body["appendOnly"], json!(true));
    assert_eq!(explicit_field.body["mergePolicy"], json!("field"));
}

#[tokio::test]
async fn local_mutations_are_refused_400_while_inserts_succeed() {
    let s = Server::start().await;
    let root = s.login("root", ROOT_PASSWORD).await;
    let writer = s
        .create_user(
            &root,
            "writer",
            "writer-password",
            json!([{ "db": "shop", "collection": "*", "actions": ["write"] }]),
        )
        .await;

    s.request("POST", "/v1/db/shop/collections", Some(&root), Some(json!({ "name": "src" }))).await;
    s.request(
        "POST",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "events", "appendOnly": true })),
    )
    .await;
    s.request(
        "POST",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "empty_ao", "appendOnly": true })),
    )
    .await;

    // Seed source collection for $out/$merge tests.
    let ins_src = s
        .request(
            "POST",
            "/v1/db/shop/coll/src/docs",
            Some(&writer),
            Some(json!({ "_id": "s1", "kind": "order" })),
        )
        .await;
    assert_eq!(ins_src.status, 200, "{}", ins_src.body);

    // insert with publisher-minted _id succeeds; duplicate returns 409 duplicate_key.
    let ins1 = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/docs",
            Some(&writer),
            Some(json!({ "_id": "e1", "v": 1 })),
        )
        .await;
    assert_eq!(ins1.status, 200, "{}", ins1.body);
    let dup = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/docs",
            Some(&writer),
            Some(json!({ "_id": "e1", "v": 2 })),
        )
        .await;
    assert_eq!(dup.status, 409, "{}", dup.body);
    assert_eq!(dup.body["error"], json!("duplicate_key"));

    // insert_many succeeds.
    let bulk = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/bulk",
            Some(&writer),
            Some(json!([{ "_id": "e2", "v": 1 }, { "_id": "e3", "v": 1 }])),
        )
        .await;
    assert_eq!(bulk.status, 200, "{}", bulk.body);

    // update (single and multi) refused 400 append_only_collection.
    for multi in [false, true] {
        let upd = s
            .request(
                "POST",
                "/v1/db/shop/coll/events/update",
                Some(&writer),
                Some(json!({
                    "filter": { "_id": "e1" },
                    "update": { "$set": { "v": 99 } },
                    "multi": multi
                })),
            )
            .await;
        assert_eq!(upd.status, 400, "update multi={multi}: {}", upd.body);
        assert_eq!(upd.body["error"], json!("append_only_collection"));
        assert_eq!(upd.body["retry"], json!("no"));
    }

    // replace (with and without upsert) refused 400 append_only_collection.
    for url in ["/v1/db/shop/coll/events/docs/e1", "/v1/db/shop/coll/events/docs/e99?upsert=true"] {
        let rep = s.request("PUT", url, Some(&writer), Some(json!({ "_id": "e1", "v": 99 }))).await;
        assert_eq!(rep.status, 400, "replace {url}: {}", rep.body);
        assert_eq!(rep.body["error"], json!("append_only_collection"));
        assert_eq!(rep.body["retry"], json!("no"));
    }

    // find_and_modify (update and remove) refused 400 append_only_collection even for root.
    let fam_upd = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "e1" }, "update": { "$set": { "v": 99 } } })),
        )
        .await;
    assert_eq!(fam_upd.status, 400, "{}", fam_upd.body);
    assert_eq!(fam_upd.body["error"], json!("append_only_collection"));

    let fam_rem = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/find_and_modify",
            Some(&root),
            Some(json!({ "filter": { "_id": "e1" }, "remove": true })),
        )
        .await;
    assert_eq!(fam_rem.status, 400, "{}", fam_rem.body);
    assert_eq!(fam_rem.body["error"], json!("append_only_collection"));

    // $out into populated AND empty appendOnly collection refused 400 append_only_collection.
    for target in ["events", "empty_ao"] {
        let out_res = s
            .request(
                "POST",
                "/v1/db/shop/coll/src/aggregate",
                Some(&root),
                Some(json!({ "pipeline": [{ "$out": target }] })),
            )
            .await;
        assert_eq!(out_res.status, 400, "$out into {target}: {}", out_res.body);
        assert_eq!(out_res.body["error"], json!("append_only_collection"));
    }

    // $merge into appendOnly collection refused 400 append_only_collection.
    let merge_res = s
        .request(
            "POST",
            "/v1/db/shop/coll/src/aggregate",
            Some(&root),
            Some(json!({
                "pipeline": [{
                    "$merge": {
                        "into": "events",
                        "whenMatched": "keepExisting",
                        "whenNotMatched": "insert"
                    }
                }]
            })),
        )
        .await;
    assert_eq!(merge_res.status, 400, "$merge into events: {}", merge_res.body);
    assert_eq!(merge_res.body["error"], json!("append_only_collection"));

    // Verify stored document e1 is untouched.
    let got = s.request("GET", "/v1/db/shop/coll/events/docs/e1", Some(&writer), None).await;
    assert_eq!(got.status, 200);
    assert_eq!(got.body["v"], json!(1));
}

#[tokio::test]
async fn delete_requires_ddl_on_append_only_and_write_on_plain_collections() {
    let s = Server::start().await;
    let root = s.login("root", ROOT_PASSWORD).await;
    let reader = s
        .create_user(
            &root,
            "reader",
            "reader-password",
            json!([{ "db": "shop", "collection": "*", "actions": ["read"] }]),
        )
        .await;
    let writer = s
        .create_user(
            &root,
            "writer",
            "writer-password",
            json!([{ "db": "shop", "collection": "*", "actions": ["write"] }]),
        )
        .await;
    let ddl_only = s
        .create_user(
            &root,
            "eraser",
            "eraser-password",
            json!([{ "db": "shop", "collection": "*", "actions": ["ddl"] }]),
        )
        .await;

    s.request(
        "POST",
        "/v1/db/shop/collections",
        Some(&root),
        Some(json!({ "name": "events", "appendOnly": true })),
    )
    .await;
    s.request("POST", "/v1/db/shop/collections", Some(&root), Some(json!({ "name": "orders" })))
        .await;

    for id in ["e1", "e2", "e3"] {
        let r = s
            .request(
                "POST",
                "/v1/db/shop/coll/events/docs",
                Some(&writer),
                Some(json!({ "_id": id, "tag": "gdpr" })),
            )
            .await;
        assert_eq!(r.status, 200, "{}", r.body);
    }
    let r = s
        .request(
            "POST",
            "/v1/db/shop/coll/orders/docs",
            Some(&writer),
            Some(json!({ "_id": "o1" })),
        )
        .await;
    assert_eq!(r.status, 200, "{}", r.body);

    // 1. read-only caller gets 403 forbidden (never 400 append_only_collection).
    let r_del = s.request("DELETE", "/v1/db/shop/coll/events/docs/e1", Some(&reader), None).await;
    assert_eq!(r_del.status, 403, "{}", r_del.body);

    // 2. write-only caller gets 400 append_only_collection on DELETE by id and POST /delete.
    let w_del_id =
        s.request("DELETE", "/v1/db/shop/coll/events/docs/e1", Some(&writer), None).await;
    assert_eq!(w_del_id.status, 400, "{}", w_del_id.body);
    assert_eq!(w_del_id.body["error"], json!("append_only_collection"));

    let w_del_filter = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/delete",
            Some(&writer),
            Some(json!({ "filter": { "tag": "gdpr" }, "multi": true })),
        )
        .await;
    assert_eq!(w_del_filter.status, 400, "{}", w_del_filter.body);
    assert_eq!(w_del_filter.body["error"], json!("append_only_collection"));

    // 3. ddl-only caller CAN delete on appendOnly (GDPR erasure) by id AND by filter...
    let ddl_del_id =
        s.request("DELETE", "/v1/db/shop/coll/events/docs/e1", Some(&ddl_only), None).await;
    assert_eq!(ddl_del_id.status, 200, "{}", ddl_del_id.body);
    assert_eq!(ddl_del_id.body["deleted"], json!(1));

    let ddl_del_many = s
        .request(
            "POST",
            "/v1/db/shop/coll/events/delete",
            Some(&ddl_only),
            Some(json!({ "filter": { "tag": "gdpr" }, "multi": true })),
        )
        .await;
    assert_eq!(ddl_del_many.status, 200, "{}", ddl_del_many.body);
    assert_eq!(ddl_del_many.body["deleted"], json!(2));

    // ...and ddl-only caller is STILL refused 403 on a non-appendOnly collection.
    let ddl_plain =
        s.request("DELETE", "/v1/db/shop/coll/orders/docs/o1", Some(&ddl_only), None).await;
    assert_eq!(ddl_plain.status, 403, "{}", ddl_plain.body);
}

#[tokio::test]
async fn ttl_expiry_deletes_expired_docs_on_append_only_collection() {
    let s = Server::start().await;
    let root = s.login("root", ROOT_PASSWORD).await;

    let res = s
        .request(
            "POST",
            "/v1/db/shop/collections",
            Some(&root),
            Some(json!({ "name": "ephemeral_events", "appendOnly": true })),
        )
        .await;
    assert_eq!(res.status, 200, "{}", res.body);

    let idx = s
        .request(
            "POST",
            "/v1/db/shop/coll/ephemeral_events/indexes",
            Some(&root),
            Some(json!({
                "name": "ttl_at",
                "fields": [{ "path": "expiresAt" }],
                "expireAfterSeconds": 10
            })),
        )
        .await;
    assert_eq!(idx.status, 200, "{}", idx.body);

    let past = json!({ "$date": { "$numberLong": "1000000" } });
    let ins = s
        .request(
            "POST",
            "/v1/db/shop/coll/ephemeral_events/docs",
            Some(&root),
            Some(json!({ "_id": "old", "expiresAt": past })),
        )
        .await;
    assert_eq!(ins.status, 200, "{}", ins.body);

    let me = s.engine.node_id();
    let members: BTreeSet<NodeId> = [me].into_iter().collect();
    let outcome = kimmy_api::expiry::pass(&s.engine, me, &members, 2_000_000);
    assert_eq!(outcome.deleted, 1, "TTL expiry must delete expired docs on appendOnly collections");

    let got =
        s.request("GET", "/v1/db/shop/coll/ephemeral_events/docs/old", Some(&root), None).await;
    assert_eq!(got.status, 404);
}

#[tokio::test]
async fn mcp_shared_exec_enforces_append_only_and_metrics_exposes_replicated_mutation() {
    let s = Server::start().await;
    let root_auth = kimmy_api::state::Auth(Principal::new("root", vec![Grant::superuser()]));
    let writer_auth = kimmy_api::state::Auth(Principal::new(
        "writer",
        vec![Grant::new("shop", "*", vec![Action::Write])],
    ));
    let ddl_auth = kimmy_api::state::Auth(Principal::new(
        "eraser",
        vec![Grant::new("shop", "*", vec![Action::Ddl])],
    ));

    // Create append_only via shared exec (the exact path MCP tools call).
    let created = kimmy_api::exec::create_collection_with_options(
        &s.state,
        &root_auth,
        "shop",
        "events",
        None,
        kimmy_core::MergePolicy::Document,
        true,
    )
    .unwrap();
    assert_eq!(created["appendOnly"], json!(true));

    // Insert succeeds via exec.
    kimmy_api::exec::insert(
        &s.state,
        &writer_auth,
        "shop",
        "events",
        json!({ "_id": "m1", "v": 1 }),
    )
    .unwrap();

    // Update via exec fails with append_only_collection.
    let err = kimmy_api::exec::update(
        &s.state,
        &writer_auth,
        "shop",
        "events",
        &json!({ "$set": { "v": 2 } }),
        kimmy_api::exec::WriteParams { filter: Some(json!({ "_id": "m1" })), ..Default::default() },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, kimmy_api::error::ErrorCode::AppendOnlyCollection);

    // Delete via exec fails for writer, succeeds for ddl.
    let del_err = kimmy_api::exec::delete(
        &s.state,
        &writer_auth,
        "shop",
        "events",
        kimmy_api::exec::WriteParams { filter: Some(json!({ "_id": "m1" })), ..Default::default() },
    )
    .unwrap_err();
    assert_eq!(del_err.code, kimmy_api::error::ErrorCode::AppendOnlyCollection);

    // Replicated Replace arrives -> applied, and /metrics counter increments from 0 to 1.
    let meta = s.engine.get_collection("shop", "events").unwrap();
    let before = s.request("GET", "/metrics", None, None).await;
    assert_eq!(before.status, 200);
    assert!(before.raw_body.contains("kimmy_append_only_replicated_mutation_total 0\n"));

    let entry = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() + 100, 0),
            NodeId::generate(),
            Epoch::ZERO,
        ),
        kind: OpKind::Replace,
        collection: meta.id,
        doc_id: Some(DocId::String("m1".into())),
        body: Some(bson::serialize_to_vec(&doc! { "_id": "m1", "v": 42 }).unwrap()),
        meta: None,
    };
    assert!(s.engine.apply_remote(&meta, &entry).unwrap());

    let after = s.request("GET", "/metrics", None, None).await;
    assert_eq!(after.status, 200);
    assert!(
        after.raw_body.contains("kimmy_append_only_replicated_mutation_total 1\n"),
        "expected counter to increment to 1"
    );

    // ddl delete via exec succeeds.
    let deleted = kimmy_api::exec::delete(
        &s.state,
        &ddl_auth,
        "shop",
        "events",
        kimmy_api::exec::WriteParams { filter: Some(json!({ "_id": "m1" })), ..Default::default() },
    )
    .unwrap();
    assert_eq!(deleted["deleted"], json!(1));
}
