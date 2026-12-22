//! Integration tests for ADR-293:
//! - Bounded single-snapshot inline covered exact-key `find` fast path and
//!   zero-copy raw-BSON -> JSON streaming parity with `exec::find`
//! - Exact `explain: true` contract preservation
//! - `404`-before-`400` error precedence on missing collections
//! - `walk_permits` semaphore gating general `blocking(...)` scans while
//!   bypassing `IdLookup`, inline covered exact-key `find`, and O(1) `live_count`,
//!   and cancelling cleanly under `enforce_timeout`.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt;
use kimmy_api::exec::{self, FindParams};
use kimmy_api::state::Auth;
use kimmy_auth::TokenIssuer;
use kimmy_storage::{Engine, IndexField};
use serde_json::{Value, json};
use tower::ServiceExt;

fn make_state(dir: &tempfile::TempDir) -> kimmy_api::SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens = TokenIssuer::new("an-adequately-long-test-secret-for-covered-find", 3600).unwrap();
    kimmy_api::state(engine, tokens, true, kimmy_api::RateLimits::disabled()).unwrap()
}

fn root() -> Auth {
    Auth(kimmy_auth::Principal::insecure_root())
}

async fn post_json(
    app: &axum::Router,
    uri: &str,
    body: Value,
) -> (StatusCode, Option<String>, Option<usize>, String) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let ct =
        res.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_owned);
    let cl = res
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<usize>().ok());
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, ct, cl, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn inline_covered_exact_find_matches_exec_find_byte_for_byte_and_preserves_explain() {
    let dir = tempfile::tempdir().unwrap();
    let state = make_state(&dir);
    let app = kimmy_api::router(Arc::clone(&state));

    state.engine.create_collection("app", "items").unwrap();
    state
        .engine
        .create_index(
            "app",
            "items",
            vec![IndexField { path: "tenant".into(), descending: false }],
            false,
            Some("by_tenant".into()),
        )
        .unwrap();
    let coll = state.engine.get_collection("app", "items").unwrap();

    let mut stamps = Vec::new();
    for i in 0..8i64 {
        let tenant = if i % 2 == 0 { "acme" } else { "other" };
        let mut doc = bson::Document::new();
        doc.insert("_id", i);
        doc.insert("z_key", format!("line\"{}\n\t\u{1f680}", i));
        doc.insert("tenant", tenant);
        doc.insert(
            "a_num",
            if i == 2 { bson::Bson::Double(f64::INFINITY) } else { bson::Bson::Int64(i * 10) },
        );
        doc.insert("oid", bson::oid::ObjectId::from_bytes([i as u8; 12]));
        doc.insert("dec", bson::Bson::Decimal128(format!("{i}.50").parse().unwrap()));
        let (_, ver) = state.engine.insert_versioned(&coll, doc).unwrap();
        stamps.push(ver.stamp().encode());
    }

    // 1. Page 1 via HTTP POST /find vs exec::find (with stamps & covers).
    let req_body = json!({
        "filter": { "tenant": "acme" },
        "limit": 2,
        "stamps": true,
        "covers": format!("{},{}", stamps[0], stamps[6]),
    });
    let (status, ct, cl, text) =
        post_json(&app, "/v1/db/app/coll/items/find", req_body.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ct.as_deref(), Some("application/json"));
    assert_eq!(cl, Some(text.len()));

    let expected = exec::find(
        &state,
        &root(),
        "app",
        "items",
        FindParams {
            filter: Some(json!({ "tenant": "acme" })),
            limit: Some(2),
            stamps: true,
            covers: Some(format!("{},{}", stamps[0], stamps[6])),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(text, serde_json::to_string(&expected).unwrap());

    // 2. Page 2 resuming from nextCursor matches exec::find byte-for-byte.
    let page1_val: Value = serde_json::from_str(&text).unwrap();
    let cursor = page1_val["nextCursor"].as_str().expect("nextCursor present").to_owned();
    let (status2, _, _, text2) = post_json(
        &app,
        "/v1/db/app/coll/items/find",
        json!({ "filter": { "tenant": "acme" }, "limit": 2, "cursor": cursor }),
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    let expected2 = exec::find(
        &state,
        &root(),
        "app",
        "items",
        FindParams {
            filter: Some(json!({ "tenant": "acme" })),
            limit: Some(2),
            cursor: Some(cursor),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(text2, serde_json::to_string(&expected2).unwrap());

    // 3. `explain: true` takes the general path and reports exact v0.70.1 explain shape.
    let (status_ex, _, _, text_ex) = post_json(
        &app,
        "/v1/db/app/coll/items/find",
        json!({ "filter": { "tenant": "acme" }, "limit": 2, "explain": true }),
    )
    .await;
    assert_eq!(status_ex, StatusCode::OK);
    let ex_val: Value = serde_json::from_str(&text_ex).unwrap();
    assert_eq!(ex_val["explain"]["strategy"], "index");
    assert_eq!(ex_val["explain"]["index"], "by_tenant");
    assert!(ex_val["explain"].get("indexCovered").is_none());
    assert_eq!(ex_val["explain"]["documentsExamined"], 2);
    assert_eq!(ex_val["explain"]["documentsMatched"], 2);
    assert_eq!(ex_val["explain"]["indexEntriesRead"], 2);
    assert_eq!(ex_val["explain"]["unkeyedCandidates"], 0);

    // 4. Non-existent collection with malformed filter still reports 404 ahead of 400.
    let (status_404, _, _, _) = post_json(
        &app,
        "/v1/db/app/coll/does_not_exist/find",
        json!({ "filter": { "$bogusOp": 1 } }),
    )
    .await;
    assert_eq!(status_404, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn walk_permits_gates_blocking_scans_bypasses_fast_paths_and_cancels_on_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let state = make_state(&dir);
    let app = kimmy_api::router_with_limits(
        Arc::clone(&state),
        None,
        kimmy_api::RequestLimits {
            request_timeout: Duration::from_millis(80),
            ..Default::default()
        },
    );

    state.engine.create_collection("app", "orders").unwrap();
    state
        .engine
        .create_index(
            "app",
            "orders",
            vec![IndexField { path: "status".into(), descending: false }],
            false,
            None,
        )
        .unwrap();
    let coll = state.engine.get_collection("app", "orders").unwrap();
    for i in 0..5i64 {
        state
            .engine
            .insert(&coll, bson::doc! { "_id": i, "status": "open", "total": i * 10 })
            .unwrap();
    }

    // Drain every permit from `walk_permits` so any request that awaits a permit must wait.
    let total_permits = state.walk_permits.available_permits();
    assert!(total_permits >= 2);
    let held = state.walk_permits.acquire_many(total_permits as u32).await.unwrap();
    assert_eq!(state.walk_permits.available_permits(), 0);

    // 1. Inline covered exact-key `find` bypasses `walk_permits` and answers 200 immediately.
    let (status, _, _, body) = post_json(
        &app,
        "/v1/db/app/coll/orders/find",
        json!({ "filter": { "status": "open" }, "limit": 5 }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "covered exact find blocked on walk_permits: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["count"], 5);

    // 2. Primary-key `IdLookup` `find` bypasses `walk_permits` and answers 200 immediately.
    let (status, _, _, body) =
        post_json(&app, "/v1/db/app/coll/orders/find", json!({ "filter": { "_id": 2 } })).await;
    assert_eq!(status, StatusCode::OK, "IdLookup find blocked on walk_permits: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["count"], 1);

    // 3. Unfiltered O(1) `live_count` bypasses `walk_permits` and answers 200 immediately.
    let (status, _, _, body) =
        post_json(&app, "/v1/db/app/coll/orders/count", json!({ "filter": {} })).await;
    assert_eq!(status, StatusCode::OK, "live_count blocked on walk_permits: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["count"], 5);

    // 4. Primary-key `IdLookup` `count` bypasses `walk_permits` and answers 200 immediately.
    let (status, _, _, body) =
        post_json(&app, "/v1/db/app/coll/orders/count", json!({ "filter": { "_id": 2 } })).await;
    assert_eq!(status, StatusCode::OK, "IdLookup count blocked on walk_permits: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["count"], 1);

    // 5. General blocking `find` (unindexed filter) awaits `walk_permits` and is cancelled
    //    cleanly by `enforce_timeout` with 503 timeout.
    let (status, _, _, body) = post_json(
        &app,
        "/v1/db/app/coll/orders/find",
        json!({ "filter": { "total": { "$gte": 10 } } }),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "expected 503 timeout: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"], "timeout");

    // 6. General blocking `count` (unindexed filter) awaits `walk_permits` and times out cleanly.
    let (status, _, _, body) = post_json(
        &app,
        "/v1/db/app/coll/orders/count",
        json!({ "filter": { "total": { "$gte": 10 } } }),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "expected 503 timeout: {body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["error"], "timeout");

    // Releasing held permits restores all permits with zero leaks and scans succeed again.
    drop(held);
    assert_eq!(state.walk_permits.available_permits(), total_permits);
    let (status, _, _, body) = post_json(
        &app,
        "/v1/db/app/coll/orders/find",
        json!({ "filter": { "total": { "$gte": 10 } } }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let v: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(v["count"], 4);
}
