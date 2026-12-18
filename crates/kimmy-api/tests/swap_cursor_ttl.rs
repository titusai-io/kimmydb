//! Integration tests for paged cursors and TTL sweeps across replacing `$out` flips (ADR-272).

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use bson::doc;
use kimmy_api::state::{Auth, SharedState};
use kimmy_api::{RateLimits, expiry, router, state_with_egress};
use kimmy_auth::{Principal, TokenIssuer};
use kimmy_core::swap::CollectionBind;
use kimmy_core::{
    CollectionId, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, Stamp, VersionVector,
};
use kimmy_egress::EgressPolicy;
use kimmy_storage::{Engine, PeerWindow, SyncOutcome, WalkScope};
use serde_json::{Value, json};
use tower::ServiceExt;

fn state_for(dir: &tempfile::TempDir) -> SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("store.redb")).unwrap());
    let tokens = TokenIssuer::new("test-secret-for-swap-cursor-ttl-32bytes!", 3600).unwrap();
    state_with_egress(
        engine,
        tokens,
        true,
        RateLimits::disabled(),
        EgressPolicy::new(kimmy_api::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .unwrap()
}

async fn send(
    state: &SharedState,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let app = router(Arc::clone(state));
    let mut req = Request::builder().method(method).uri(uri);
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let resp = app.oneshot(req.body(body).unwrap()).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

/// A cursor the collection can no longer continue is a `400 bad_request`, as every refused cursor is,
/// and its message names the collection and says to restart without a cursor.
fn assert_replaced(status: StatusCode, err: &Value, db: &str, coll: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert_eq!(err["error"], "bad_request", "{err}");
    let message = err["message"].as_str().unwrap_or_default();
    assert!(message.contains(&format!("\"{db}\".\"{coll}\"")), "names the collection: {message}");
    assert!(message.contains("restart paging without a cursor"), "says what to do: {message}");
}

fn apply_entries(target: &Engine, entries: &[OplogEntry]) {
    let mut theirs = VersionVector::default();
    for entry in entries {
        theirs.observe(entry.stamp);
    }
    let mine = target.witnessed_vector().unwrap();
    let mut outcome = SyncOutcome::default();
    target
        .apply_peer_window_into(
            &theirs,
            Some(&mine),
            entries,
            PeerWindow {
                scanned_to: entries.last().map_or(Hlc::ZERO, |e| e.stamp.hlc),
                exhausted: true,
                passed_through: None,
                asked_partial: false,
            },
            &mut outcome,
        )
        .unwrap();
}

/// Create a stage on `author`, populate it via `populate`, replicate and bind it onto `targets`
/// (all targets receive the exact same `BindCollection` stamp so cross-node portability holds).
fn flip_collection(
    targets: &[&Engine],
    author: &Engine,
    db: &str,
    logical: &str,
    physical: &str,
    populate: impl FnOnce(&Engine, &kimmy_storage::CollectionMeta),
) -> Stamp {
    let stage = author
        .create_stage(db, physical, MergePolicy::Document, Hlc::new(u64::MAX / 2, 0))
        .unwrap();
    populate(author, &stage);
    let mut entries = author.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    let mut highest = entries.iter().map(|e| e.stamp.hlc).max().unwrap_or(Hlc::ZERO);
    for t in targets {
        let t_max = t
            .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
            .unwrap()
            .into_iter()
            .map(|e| e.stamp.hlc)
            .max()
            .unwrap_or(Hlc::ZERO);
        highest = highest.max(t_max);
    }
    let bind_stamp = Stamp::new(
        Hlc::new(highest.wall_ms.saturating_add(50), 0),
        author.node_id(),
        author.epoch(),
    );
    // A writer's own clock stamps its binding, so whatever it writes next is above it: the author's
    // must be too, or a stage it makes in the binding's millisecond takes the binding's stamp.
    author.advance_clock_past(&bind_stamp);
    entries.push(OplogEntry {
        stamp: bind_stamp,
        kind: OpKind::BindCollection,
        collection: CollectionId::derive(db, logical),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: db.into(),
                name: logical.into(),
                physical: physical.into(),
            })
            .unwrap(),
        ),
        meta: None,
    });
    for t in targets {
        apply_entries(t, &entries);
    }
    bind_stamp
}

#[tokio::test]
async fn find_cursor_is_refused_across_flips_and_recreation_and_portable_within_a_binding() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let a = state_for(&dir_a);
    let b = state_for(&dir_b);
    let author = state_for(&dir_author);

    let orders_a = a.engine.create_collection("shop", "orders").unwrap();
    for id in 1..=6i64 {
        a.engine.insert(&orders_a, doc! { "_id": id, "gen": "plain" }).unwrap();
    }
    // Replicate plain collection to B as well.
    let init = a.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&b.engine, &init);

    // Page 1 on plain collection yields a cursor.
    let (status, page1) =
        send(&a, Method::POST, "/v1/db/shop/coll/orders/find", Some(json!({ "limit": 2 }))).await;
    assert_eq!(status, StatusCode::OK, "{page1}");
    let plain_cursor = page1["nextCursor"].as_str().expect("page 1 yields nextCursor").to_string();

    // Plain cursor continues cleanly on plain collection before any flip.
    let (status, page2) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "limit": 2, "cursor": plain_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page2}");
    assert_eq!(page2["documents"][0]["_id"], 3);

    // Flip 1: bind stage 1 to shop.orders on BOTH A and B.
    flip_collection(
        &[&a.engine, &b.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.cursor1",
        |eng, stage| {
            for id in 10..=15i64 {
                eng.insert(stage, doc! { "_id": id, "gen": "stage1" }).unwrap();
            }
        },
    );

    // The plain cursor is refused with a 400 after flip 1.
    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "limit": 2, "cursor": plain_cursor })),
    )
    .await;
    assert_replaced(status, &err, "shop", "orders");

    // Page 1 on bound stage 1 (on member A) issues a bound cursor that continues on member B.
    let (status, s1_p1) =
        send(&a, Method::POST, "/v1/db/shop/coll/orders/find", Some(json!({ "limit": 2 }))).await;
    assert_eq!(status, StatusCode::OK, "{s1_p1}");
    assert_eq!(s1_p1["documents"][0]["_id"], 10);
    let stage1_cursor = s1_p1["nextCursor"].as_str().expect("stage 1 page 1 cursor").to_string();

    let (status, s1_p2_on_b) = send(
        &b,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "limit": 2, "cursor": stage1_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "bound cursor is portable across members: {s1_p2_on_b}");
    assert_eq!(s1_p2_on_b["documents"][0]["_id"], 12);
    assert_eq!(s1_p2_on_b["documents"][0]["gen"], "stage1");

    // Flip 2 binds stage 2 to shop.orders, and the stage 1 cursor is refused with a 400.
    flip_collection(
        &[&a.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.cursor2",
        |eng, stage| {
            for id in 20..=25i64 {
                eng.insert(stage, doc! { "_id": id, "gen": "stage2" }).unwrap();
            }
        },
    );

    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "limit": 2, "cursor": stage1_cursor })),
    )
    .await;
    assert_replaced(status, &err, "shop", "orders");

    // Page 1 on stage 2 yields a cursor; a drop and recreation refuses it with a 400.
    let (status, s2_p1) =
        send(&a, Method::POST, "/v1/db/shop/coll/orders/find", Some(json!({ "limit": 2 }))).await;
    assert_eq!(status, StatusCode::OK, "{s2_p1}");
    let stage2_cursor = s2_p1["nextCursor"].as_str().expect("stage 2 page 1 cursor").to_string();

    a.engine.drop_collection("shop", "orders").unwrap();
    a.engine.create_collection("shop", "orders").unwrap();
    let recreated = a.engine.resolve("shop", "orders").unwrap();
    for id in 30..=35i64 {
        a.engine.insert(&recreated.meta, doc! { "_id": id, "gen": "recreated" }).unwrap();
    }

    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "limit": 2, "cursor": stage2_cursor })),
    )
    .await;
    assert_replaced(status, &err, "shop", "orders");
}

#[tokio::test]
async fn validator_violations_and_unkeyed_cursors_are_refused_across_a_flip() {
    let dir = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let s = state_for(&dir);
    let author = state_for(&dir_author);

    s.engine.create_collection("shop", "items").unwrap();
    let idx = s
        .engine
        .create_index(
            "shop",
            "items",
            vec![
                kimmy_storage::IndexField::ascending("a"),
                kimmy_storage::IndexField::ascending("b"),
            ],
            false,
            Some("ab_idx".into()),
        )
        .unwrap();
    assert_eq!(idx.name, "ab_idx");

    let (status, resp) = send(
        &s,
        Method::PUT,
        "/v1/db/shop/coll/items/validator",
        Some(json!({
            "validator": { "$jsonSchema": { "required": ["mustExist"] } },
            "validationAction": "warn"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{resp}");

    // Replicate parallel-array documents (which also fail the warn-mode validator) from a peer
    // that does not hold `ab_idx` so `s` files them into the unkeyed run (ADR-139, ADR-258).
    let peer_dir = tempfile::tempdir().unwrap();
    let peer = state_for(&peer_dir);
    let peer_coll = peer.engine.create_collection("shop", "items").unwrap();
    for id in 1..=5i64 {
        peer.engine
            .insert(&peer_coll, doc! { "_id": id, "a": [1, 2], "b": [3, 4], "bad": true })
            .unwrap();
    }
    let peer_docs: Vec<_> = peer
        .engine
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::Insert)
        .collect();
    apply_entries(&s.engine, &peer_docs);

    // Get page 1 cursors from both violations and unkeyed before flip.
    let (status, v1) =
        send(&s, Method::GET, "/v1/db/shop/coll/items/validator/violations?limit=2", None).await;
    assert_eq!(status, StatusCode::OK, "{v1}");
    let v_cursor = v1["nextCursor"].as_str().expect("violations nextCursor").to_string();

    let (status, u1) =
        send(&s, Method::GET, "/v1/db/shop/coll/items/indexes/ab_idx/unkeyed?limit=2", None).await;
    assert_eq!(status, StatusCode::OK, "{u1}");
    let u_cursor = u1["nextCursor"].as_str().expect("unkeyed nextCursor").to_string();

    // Author creates an unbound stage (without ab_idx yet, so parallel-array docs insert cleanly),
    // then we bind it on `s` where `s` joins `ab_idx` and the validator onto the bound stage,
    // filing all 5 staged docs as both unkeyed and validator violations.
    flip_collection(
        &[&s.engine],
        &author.engine,
        "shop",
        "items",
        "items.__stg.valunkeyed1",
        |eng, stage| {
            for id in 10..=14i64 {
                eng.insert(stage, doc! { "_id": id, "a": [1, 2], "b": [3, 4], "bad": true })
                    .unwrap();
            }
        },
    );

    // Both old cursors are refused with a 400 after the flip.
    let (status, err) = send(
        &s,
        Method::GET,
        &format!("/v1/db/shop/coll/items/validator/violations?limit=2&cursor={v_cursor}"),
        None,
    )
    .await;
    assert_replaced(status, &err, "shop", "items");

    let (status, err) = send(
        &s,
        Method::GET,
        &format!("/v1/db/shop/coll/items/indexes/ab_idx/unkeyed?limit=2&cursor={u_cursor}"),
        None,
    )
    .await;
    assert_replaced(status, &err, "shop", "items");

    // Fresh page 1 -> page 2 on the bound stage succeeds for both endpoints.
    let (status, v_new1) =
        send(&s, Method::GET, "/v1/db/shop/coll/items/validator/violations?limit=2", None).await;
    assert_eq!(status, StatusCode::OK, "{v_new1}");
    let v_new_cursor = v_new1["nextCursor"].as_str().expect("bound violations cursor");
    let (status, v_new2) = send(
        &s,
        Method::GET,
        &format!("/v1/db/shop/coll/items/validator/violations?limit=2&cursor={v_new_cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{v_new2}");
    assert_eq!(v_new2["count"], 2);

    let (status, u_new1) =
        send(&s, Method::GET, "/v1/db/shop/coll/items/indexes/ab_idx/unkeyed?limit=2", None).await;
    assert_eq!(status, StatusCode::OK, "{u_new1}");
    let u_new_cursor = u_new1["nextCursor"].as_str().expect("bound unkeyed cursor");
    let (status, u_new2) = send(
        &s,
        Method::GET,
        &format!("/v1/db/shop/coll/items/indexes/ab_idx/unkeyed?limit=2&cursor={u_new_cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{u_new2}");
    assert_eq!(u_new2["count"], 2);
}

#[test]
fn ttl_pass_skips_unbound_stage_and_sweeps_bound_stage_fresh_after_flip() {
    let dir = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let s = state_for(&dir);
    let author = state_for(&dir_author);

    s.engine.create_collection("app", "sessions").unwrap();
    s.engine
        .create_index_with(
            "app",
            "sessions",
            vec![kimmy_storage::IndexField::ascending("seen")],
            false,
            kimmy_storage::Enforcement::Local,
            Some("ttl_seen".into()),
            Some(60),
            None,
        )
        .unwrap();
    let sessions = s.engine.get_collection("app", "sessions").unwrap();
    s.engine
        .insert(&sessions, doc! { "_id": 1i64, "seen": bson::DateTime::from_millis(0) })
        .unwrap();

    // Sync identity + TTL index to author, then create an UNBOUND stage with an expired doc.
    let init = s.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&author.engine, &init);

    let stage = author
        .engine
        .create_stage(
            "app",
            "sessions.__stg.ttlpass1",
            MergePolicy::Document,
            Hlc::new(u64::MAX / 2, 0),
        )
        .unwrap();
    author
        .engine
        .insert(&stage, doc! { "_id": 10i64, "seen": bson::DateTime::from_millis(0) })
        .unwrap();
    author
        .engine
        .insert(&stage, doc! { "_id": 11i64, "seen": bson::DateTime::from_millis(9_000_000_000) })
        .unwrap();
    let stage_entries =
        author.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&s.engine, &stage_entries);

    // Before flip: expiry::pass expires doc 1 on identity, leaves doc 10 on the unbound stage alone.
    let me = NodeId::generate();
    let members = BTreeSet::new();
    let before = expiry::pass(&s.engine, me, &members, 100_000);
    assert_eq!(before.deleted, 1, "only the visible identity expires before flip: {before:?}");
    let stage_on_s = s.engine.get_collection("app", &stage.name).unwrap();
    assert!(
        s.engine.get(&stage_on_s, &kimmy_core::DocId::Int64(10)).unwrap().is_some(),
        "unbound stage document must not expire before flip"
    );

    // Flip: bind stage to app.sessions.
    let mut all = stage_entries;
    let highest = all.iter().map(|e| e.stamp.hlc).max().unwrap_or(Hlc::ZERO);
    let bind_hlc = Hlc::new(highest.wall_ms + 50, 0);
    all.push(OplogEntry {
        stamp: Stamp::new(bind_hlc, author.engine.node_id(), author.engine.epoch()),
        kind: OpKind::BindCollection,
        collection: sessions.id,
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: "app".into(),
                name: "sessions".into(),
                physical: stage.name.clone(),
            })
            .unwrap(),
        ),
        meta: None,
    });
    apply_entries(&s.engine, &all);

    // After flip: expiry::pass sweeps the newly visible bound stage fresh, expiring doc 10 and
    // keeping fresh doc 11.
    let after = expiry::pass(&s.engine, me, &members, 100_000);
    assert_eq!(after.deleted, 1, "bound stage expires expired doc 10 fresh after flip: {after:?}");
    let resolved = s.engine.resolve("app", "sessions").unwrap();
    assert!(s.engine.get(&resolved.meta, &kimmy_core::DocId::Int64(10)).unwrap().is_none());
    assert!(s.engine.get(&resolved.meta, &kimmy_core::DocId::Int64(11)).unwrap().is_some());

    // A read through the executor sees the bound stage's surviving document and nothing else.
    let res = kimmy_api::exec::find(
        &s,
        &Auth(Principal::insecure_root()),
        "app",
        "sessions",
        Default::default(),
    )
    .unwrap();
    assert_eq!(res["count"], 1);
    assert_eq!(res["documents"][0]["_id"], 11);
}

#[tokio::test]
async fn a_cursor_from_a_member_ahead_is_a_503_until_this_member_has_caught_up() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let a = state_for(&dir_a);
    let b = state_for(&dir_b);
    let author = state_for(&dir_author);

    let orders = a.engine.create_collection("shop", "orders").unwrap();
    for id in 1..=3i64 {
        a.engine.insert(&orders, doc! { "_id": id, "gen": "plain" }).unwrap();
    }
    let init = a.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&b.engine, &init);

    // Both members hold the first flip; only A holds the second.
    flip_collection(
        &[&a.engine, &b.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.lag1",
        |eng, stage| {
            for id in 10..=15i64 {
                eng.insert(stage, doc! { "_id": id, "gen": "one" }).unwrap();
            }
        },
    );
    flip_collection(
        &[&a.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.lag2",
        |eng, stage| {
            for id in 20..=25i64 {
                eng.insert(stage, doc! { "_id": id, "gen": "two" }).unwrap();
            }
        },
    );

    let (status, page1) =
        send(&a, Method::POST, "/v1/db/shop/coll/orders/find", Some(json!({ "limit": 2 }))).await;
    assert_eq!(status, StatusCode::OK, "{page1}");
    assert_eq!(page1["documents"][0]["gen"], "two");
    let cursor = page1["nextCursor"].as_str().expect("a bound cursor").to_string();
    let next = json!({ "limit": 2, "cursor": cursor });

    // B is behind, not wrong: the answer is the one for a member that will serve it shortly, and
    // restarting the walk here would read the collection the name was served by before.
    let (status, err) =
        send(&b, Method::POST, "/v1/db/shop/coll/orders/find", Some(next.clone())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{err}");
    assert_eq!(err["error"], "swap_in_progress", "{err}");
    let message = err["message"].as_str().unwrap_or_default();
    assert!(message.contains("\"shop\".\"orders\""), "names the collection: {message}");

    // The same holds on the other two routes that page.
    let (status, err) = send(
        &b,
        Method::GET,
        &format!("/v1/db/shop/coll/orders/validator/violations?limit=2&cursor={cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{err}");
    assert_eq!(err["error"], "swap_in_progress", "{err}");

    // Once B holds the second flip, the same request is served and continues the walk.
    let all = a.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&b.engine, &all);
    let (status, page2) = send(&b, Method::POST, "/v1/db/shop/coll/orders/find", Some(next)).await;
    assert_eq!(status, StatusCode::OK, "{page2}");
    assert_eq!(page2["documents"][0]["_id"], 22);
    assert_eq!(page2["documents"][0]["gen"], "two");
}

#[tokio::test]
async fn a_bound_frame_on_a_name_without_events_waits_and_a_malformed_one_is_a_400() {
    let dir = tempfile::tempdir().unwrap();
    let s = state_for(&dir);
    let items = s.engine.create_collection("shop", "items").unwrap();
    for id in 1..=4i64 {
        s.engine.insert(&items, doc! { "_id": id }).unwrap();
    }
    // The bound framing on a name that holds no register event: the member cannot tell it from the
    // first flip it has not heard of, so it answers that it is behind.
    let key = kimmy_core::keyenc::encode(&bson::Bson::Int64(1)).unwrap();
    let stamp =
        Stamp::new(Hlc::new(5_000_000_000_000, 0), NodeId::generate(), kimmy_core::Epoch::ZERO);
    let forged = kimmy_core::Cursor::from_key_bound(key, Some(stamp)).encode();

    let (status, err) = send(
        &s,
        Method::POST,
        "/v1/db/shop/coll/items/find",
        Some(json!({ "limit": 2, "cursor": forged })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{err}");
    assert_eq!(err["error"], "swap_in_progress", "{err}");
    assert!(err["message"].as_str().unwrap_or_default().contains("\"shop\".\"items\""), "{err}");

    let (status, err) = send(
        &s,
        Method::GET,
        &format!("/v1/db/shop/coll/items/validator/violations?limit=2&cursor={forged}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{err}");
    assert_eq!(err["error"], "swap_in_progress", "{err}");
    assert!(err["message"].as_str().unwrap_or_default().contains("\"shop\".\"items\""), "{err}");

    // And the plain key it frames still pages, so the answer is the frame's and not the key's.
    let plain =
        kimmy_core::Cursor::from_key(kimmy_core::keyenc::encode(&bson::Bson::Int64(1)).unwrap())
            .encode();
    let (status, page) = send(
        &s,
        Method::POST,
        "/v1/db/shop/coll/items/find",
        Some(json!({ "limit": 2, "cursor": plain })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["documents"][0]["_id"], 2);

    // A frame that is not one is the client's mistake, wherever the member stands.
    for raw in
        [vec![0xFF, 0x01], vec![0xFF, 0x01, 0, 0, 0], vec![0xFF, 0x02, 0, 0, 0, 0, 0, 0, 0, 0]]
    {
        let bad = base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, &raw);
        let (status, err) = send(
            &s,
            Method::POST,
            "/v1/db/shop/coll/items/find",
            Some(json!({ "limit": 2, "cursor": bad })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{raw:?}: {err}");
        assert_eq!(err["error"], "bad_request", "{raw:?}: {err}");
    }
}

/// The author's clock moves past each binding `flip_collection` stamps for it, as a writer's clock
/// moves past the binding it mints: nothing the author writes after a flip can take the binding's
/// stamp or sort below it. A stage created in the binding's own millisecond took its stamp, its
/// creation replaced the binding in the target's log, and the next flip never took effect there.
#[test]
fn an_authors_write_after_a_flip_is_stamped_above_its_binding() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let a = state_for(&dir_a);
    let author = state_for(&dir_author);
    a.engine.create_collection("shop", "orders").unwrap();

    let bind = flip_collection(
        &[&a.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.mint1",
        |eng, stage| {
            eng.insert(stage, doc! { "_id": 1i64 }).unwrap();
        },
    );
    // What the author's clock has handed out or witnessed decides, not the wall clock.
    assert!(
        author.engine.logical_clock_wall_ms() >= bind.hlc.wall_ms,
        "the author's clock stands at {} below the binding it stamped, {:?}",
        author.engine.logical_clock_wall_ms(),
        bind.hlc
    );

    author
        .engine
        .create_stage(
            "shop",
            "orders.__stg.mint2",
            MergePolicy::Document,
            Hlc::new(u64::MAX / 2, 0),
        )
        .unwrap();
    let created = author
        .engine
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::CreateCollection)
        .map(|e| e.stamp)
        .max()
        .expect("the second stage's creation");
    assert!(
        created > bind,
        "a write after the flip at {created:?}, not above its binding {bind:?}"
    );
}
