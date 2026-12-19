//! End-to-end tests for sorted cursors (`[0xFF, 0x02]`):
//! - multi-page traversal across all 4 `(reverse, tie_descending)` directions,
//!   compound ESR prefixes, `$in` unions, projections dropping `_id`/sort fields,
//!   and exact-multiple page sizes matching the unindexed oracle 100%
//! - cross-format rejection (`[0xFF, 0x02]` vs raw/`[0xFF, 0x01]`), malformed
//!   tokens, and `skip` + `cursor` refusal
//! - `400` refusal on sort change, dropped/changed index, multikey flip, and
//!   non-empty `UNKEYED` run (plus Page-1 `TopK` fallback with no `nextCursor`)
//! - swap-flip binding (`400` replaced, `503 swap_in_progress` on lagging
//!   member, cross-node portability on same binding, fresh post-flip paging)
//! - concurrent insert/delete around the cursor boundary (never repeat, never
//!   miss unaffected documents)

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use bson::{Bson, Document, doc};
use kimmy_api::exec::{self, FindParams};
use kimmy_api::state::{Auth, SharedState};
use kimmy_api::{RateLimits, router, state_with_egress};
use kimmy_auth::{Principal, TokenIssuer};
use kimmy_core::swap::CollectionBind;
use kimmy_core::{CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, Stamp, VersionVector};
use kimmy_egress::EgressPolicy;
use kimmy_storage::{Engine, IndexField, PeerWindow, SyncOutcome, WalkScope};
use serde_json::{Value, json};
use tower::ServiceExt;

fn state_for(dir: &tempfile::TempDir) -> SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("store.redb")).unwrap());
    let tokens = TokenIssuer::new("test-secret-for-sorted-cursors-32bytes!", 3600).unwrap();
    state_with_egress(
        engine,
        tokens,
        true,
        RateLimits::disabled(),
        EgressPolicy::new(kimmy_api::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .unwrap()
}

fn root_auth() -> Auth {
    Auth(Principal::insecure_root())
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

fn ids_of(body: &Value) -> Vec<Value> {
    body["documents"].as_array().unwrap().iter().map(|d| d["_id"].clone()).collect()
}

/// Walk every page of a sorted `find` using `nextCursor`, verifying that every
/// resumed page uses index order (`sortByIndex: true`), examines at most `limit`
/// documents when `filter` has no residual rejects, and terminates cleanly.
fn walk_all_pages(
    state: &SharedState,
    coll: &str,
    filter: Option<Value>,
    sort: Value,
    projection: Option<Value>,
    page_size: usize,
    check_tight_examined: bool,
) -> Vec<Value> {
    let auth = root_auth();
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages <= 500, "sorted cursor pagination did not terminate");
        let resp = exec::find(
            state,
            &auth,
            "app",
            coll,
            FindParams {
                filter: filter.clone(),
                sort: Some(sort.clone()),
                projection: projection.clone(),
                limit: Some(page_size),
                explain: true,
                cursor: cursor.clone(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            resp["explain"].get("sortByIndex"),
            Some(&json!(true)),
            "page {pages} must run index-ordered: {}",
            resp["explain"]
        );
        let docs = resp["documents"].as_array().unwrap();
        if check_tight_examined {
            let examined = resp["explain"]["documentsExamined"].as_u64().unwrap() as usize;
            assert_eq!(
                examined,
                docs.len(),
                "page {pages} must seek directly without re-scanning earlier pages (examined={examined}, docs={})",
                docs.len()
            );
        }
        all.extend(docs.iter().cloned());
        if docs.len() < page_size {
            assert!(
                resp.get("nextCursor").is_none(),
                "short/empty final page must omit nextCursor"
            );
            break;
        }
        cursor = Some(
            resp["nextCursor"]
                .as_str()
                .expect("full eligible sorted page must emit nextCursor")
                .to_string(),
        );
    }
    all
}

#[test]
fn multi_page_traversal_matches_unindexed_oracle_across_all_four_directions_and_page_sizes() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let auth = root_auth();

    for coll in ["events", "control"] {
        state.engine.create_collection("app", coll).unwrap();
    }
    state
        .engine
        .create_index("app", "events", vec![IndexField::ascending("ts")], false, None)
        .unwrap();
    state
        .engine
        .create_index(
            "app",
            "events",
            vec![
                IndexField::ascending("tenant"),
                IndexField::descending("score"),
                IndexField::ascending("tag"),
            ],
            false,
            None,
        )
        .unwrap();

    // 18 documents with repeated sort keys, nulls, missing fields, and mixed numeric spellings.
    let mut docs: Vec<Document> = Vec::new();
    for i in 1..=18i64 {
        let mut d = doc! {
            "_id": i,
            "ts": (i % 5) * 10,
            "tenant": if i % 2 == 0 { "acme" } else { "beta" },
            "tag": format!("t{}", i % 3),
            "label": format!("doc-{i}"),
        };
        match i % 6 {
            0 => {}
            1 => {
                d.insert("score", Bson::Null);
            }
            2 => {
                d.insert("score", ((i % 4) * 5) as f64);
            }
            _ => {
                d.insert("score", (i % 4) * 5);
            }
        }
        docs.push(d);
    }
    for coll in ["events", "control"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state.engine.insert_many(&meta, docs.clone()).unwrap();
    }

    // All 4 `(reverse, tie_descending)` combinations on single-field index, compound ESR, and `$in`.
    let cases: Vec<(Option<Value>, Value, bool)> = vec![
        // (false, false): ts ASC, _id ASC
        (None, json!({ "ts": 1 }), true),
        // (false, true): ts ASC, _id DESC
        (None, json!({ "ts": 1, "_id": -1 }), true),
        // (true, false): ts DESC, _id ASC
        (None, json!({ "ts": -1 }), true),
        // (true, true): ts DESC, _id DESC
        (None, json!({ "ts": -1, "_id": -1 }), true),
        // Compound ESR forward & reverse with tie directions
        (Some(json!({ "tenant": "acme" })), json!({ "score": -1, "tag": 1 }), true),
        (Some(json!({ "tenant": "acme" })), json!({ "score": 1, "tag": -1 }), true),
        (Some(json!({ "tenant": "acme" })), json!({ "score": -1, "tag": 1, "_id": -1 }), true),
        (Some(json!({ "tenant": "acme" })), json!({ "score": 1, "tag": -1, "_id": -1 }), true),
        // `$in` union on leading sort field (forward & reverse)
        (Some(json!({ "ts": { "$in": [0, 20, 40] } })), json!({ "ts": 1 }), true),
        (Some(json!({ "ts": { "$in": [0, 20, 40] } })), json!({ "ts": -1 }), true),
        (Some(json!({ "ts": { "$in": [0, 20, 40] } })), json!({ "ts": -1, "_id": -1 }), true),
        // Residual filter on an unindexed field that rejects half the candidates
        (
            Some(
                json!({ "label": { "$in": ["doc-1", "doc-3", "doc-5", "doc-7", "doc-9", "doc-11", "doc-13", "doc-15", "doc-17"] } }),
            ),
            json!({ "ts": -1 }),
            false,
        ),
    ];

    for (filter, sort, tight_examined) in cases {
        let oracle = exec::find(
            &state,
            &auth,
            "app",
            "control",
            FindParams {
                filter: filter.clone(),
                sort: Some(sort.clone()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .unwrap();
        let expected = oracle["documents"].as_array().unwrap().clone();
        assert!(!expected.is_empty());

        // Page sizes 1, 2, 3, and exact multiple (expected.len()).
        for page_size in [1usize, 2, 3, expected.len()] {
            let got = walk_all_pages(
                &state,
                "events",
                filter.clone(),
                sort.clone(),
                None,
                page_size,
                tight_examined,
            );
            assert_eq!(
                got, expected,
                "mismatch for filter={filter:?} sort={sort} page_size={page_size}"
            );
        }
    }

    // Projection dropping both `_id` and the sort field still walks every page cleanly.
    let oracle_proj = exec::find(
        &state,
        &auth,
        "app",
        "control",
        FindParams {
            sort: Some(json!({ "ts": -1 })),
            projection: Some(json!({ "_id": 0, "label": 1 })),
            limit: Some(100),
            ..Default::default()
        },
    )
    .unwrap();
    let got_proj = walk_all_pages(
        &state,
        "events",
        None,
        json!({ "ts": -1 }),
        Some(json!({ "_id": 0, "label": 1 })),
        4,
        true,
    );
    assert_eq!(got_proj, *oracle_proj["documents"].as_array().unwrap());

    // `skip > 0` and `limit == 0` emit no `nextCursor`.
    let skipped = exec::find(
        &state,
        &auth,
        "app",
        "events",
        FindParams {
            sort: Some(json!({ "ts": 1 })),
            skip: Some(2),
            limit: Some(3),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(skipped["count"], 3);
    assert!(skipped.get("nextCursor").is_none());

    let zero = exec::find(
        &state,
        &auth,
        "app",
        "events",
        FindParams { sort: Some(json!({ "ts": 1 })), limit: Some(0), ..Default::default() },
    )
    .unwrap();
    assert_eq!(zero["count"], 0);
    assert!(zero.get("nextCursor").is_none());
}

#[tokio::test]
async fn cross_format_malformed_sort_change_index_change_multikey_and_unkeyed_return_400() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    state.engine.create_collection("app", "items").unwrap();
    state
        .engine
        .create_index(
            "app",
            "items",
            vec![IndexField::ascending("ts")],
            false,
            Some("by_ts".into()),
        )
        .unwrap();
    state
        .engine
        .create_index("app", "items", vec![IndexField::ascending("other")], false, None)
        .unwrap();
    let meta = state.engine.get_collection("app", "items").unwrap();
    for i in 1..=8i64 {
        state.engine.insert(&meta, doc! { "_id": i, "ts": i * 10, "other": 100 - i }).unwrap();
    }

    // Mint both a plain _id cursor and a sorted [0xFF, 0x02] cursor.
    let (status, id_p1) =
        send(&state, Method::POST, "/v1/db/app/coll/items/find", Some(json!({ "limit": 2 }))).await;
    assert_eq!(status, StatusCode::OK, "{id_p1}");
    let id_cursor = id_p1["nextCursor"].as_str().unwrap().to_string();

    let (status, sorted_p1) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{sorted_p1}");
    let sorted_cursor = sorted_p1["nextCursor"].as_str().unwrap().to_string();

    // 1. Cross-format rejections.
    for (body, why) in [
        (json!({ "limit": 2, "cursor": sorted_cursor }), "sorted cursor without sort"),
        (
            json!({ "sort": { "_id": 1 }, "limit": 2, "cursor": sorted_cursor }),
            "sorted cursor on _id:1 sort",
        ),
        (json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": id_cursor }), "id cursor on sorted"),
        (
            json!({ "sort": { "ts": 1 }, "limit": 2, "skip": 1, "cursor": sorted_cursor }),
            "skip + sorted cursor",
        ),
        (
            json!({ "filter": { "_id": 1 }, "sort": { "ts": 1 }, "limit": 2, "cursor": sorted_cursor }),
            "primary-key lookup with sorted cursor",
        ),
    ] {
        let (status, err) =
            send(&state, Method::POST, "/v1/db/app/coll/items/find", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{why}: {err}");
        assert_eq!(err["error"], "bad_request", "{why}: {err}");
    }

    // Sorted cursor rejected on _id-only pagination routes (violations and unkeyed).
    let (status, err) = send(
        &state,
        Method::GET,
        &format!("/v1/db/app/coll/items/validator/violations?limit=2&cursor={sorted_cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "violations must reject sorted cursor: {err}");
    let (status, err) = send(
        &state,
        Method::GET,
        &format!("/v1/db/app/coll/items/indexes/by_ts/unkeyed?limit=2&cursor={sorted_cursor}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "unkeyed must reject sorted cursor: {err}");

    // 2. Malformed [0xFF, 0x02] tokens.
    let valid_raw = URL_SAFE_NO_PAD.decode(&sorted_cursor).unwrap();
    assert_eq!(&valid_raw[..2], &[0xFF, 0x02]);
    let mut bad_trailing = valid_raw.clone();
    bad_trailing.push(0x42);
    let mut bad_flags = valid_raw.clone();
    bad_flags[2] = 0x09;
    for raw in [
        vec![0xFF, 0x02],
        vec![0xFF, 0x02, 0x00, 0x01, 0x02],
        valid_raw[..valid_raw.len() - 1].to_vec(),
        bad_trailing,
        bad_flags,
    ] {
        let tok = URL_SAFE_NO_PAD.encode(&raw);
        let (status, err) = send(
            &state,
            Method::POST,
            "/v1/db/app/coll/items/find",
            Some(json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": tok })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{raw:?}: {err}");
        assert_eq!(err["error"], "bad_request", "{raw:?}: {err}");
    }

    // 3. Sort changes -> 400.
    for new_sort in [
        json!({ "ts": -1 }),
        json!({ "ts": 1, "_id": -1 }),
        json!({ "other": 1 }),
        json!({ "unindexed": 1 }),
    ] {
        let (status, err) = send(
            &state,
            Method::POST,
            "/v1/db/app/coll/items/find",
            Some(json!({ "sort": new_sort, "limit": 2, "cursor": sorted_cursor })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "sort {new_sort}: {err}");
        assert_eq!(err["error"], "bad_request", "sort {new_sort}: {err}");
    }

    // 4. Dropping the backing index -> 400.
    state.engine.drop_index("app", "items", "by_ts").unwrap();
    let (status, err) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": sorted_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "dropped index: {err}");
    assert_eq!(err["error"], "bad_request", "dropped index: {err}");

    // 5. Recreating the index with the SAME name but DIFFERENT direction ({ts: -1}) -> 400.
    state
        .engine
        .create_index(
            "app",
            "items",
            vec![IndexField::descending("ts")],
            false,
            Some("by_ts".into()),
        )
        .unwrap();
    let (status, err) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": sorted_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "recreated with flipped direction: {err}");
    assert_eq!(err["error"], "bad_request", "recreated with flipped direction: {err}");

    // 6. Recreating with a DIFFERENT name (same fields) -> 400 (index id changed).
    state.engine.drop_index("app", "items", "by_ts").unwrap();
    state
        .engine
        .create_index(
            "app",
            "items",
            vec![IndexField::ascending("ts")],
            false,
            Some("by_ts_v2".into()),
        )
        .unwrap();
    let (status, err) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": sorted_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "recreated with different name: {err}");
    assert_eq!(err["error"], "bad_request", "recreated with different name: {err}");

    // 7. Multikey mid-pagination: mint fresh cursor on by_ts_v2, then insert an array value.
    let (status, mk_p1) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{mk_p1}");
    let pre_mk_cursor = mk_p1["nextCursor"].as_str().unwrap().to_string();

    let meta = state.engine.get_collection("app", "items").unwrap();
    state.engine.insert(&meta, doc! { "_id": 99i64, "ts": [15i64, 25i64] }).unwrap();

    // Page 1 on a multikey index falls back to TopK and emits NO nextCursor.
    let (status, mk_fallback) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2, "explain": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{mk_fallback}");
    assert!(mk_fallback.get("nextCursor").is_none(), "multikey Page 1 must omit nextCursor");
    assert!(mk_fallback["explain"].get("sortByIndex").is_none());

    // Passing the pre-multikey cursor now refuses with 400.
    let (status, err) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/items/find",
        Some(json!({ "sort": { "ts": 1 }, "limit": 2, "cursor": pre_mk_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "multikey mid-pagination: {err}");
    assert_eq!(err["error"], "bad_request", "multikey mid-pagination: {err}");

    // 8. Non-empty UNKEYED run (`unkeyed_count > 0`) while `multikey == false`:
    //    Page 1 falls back to TopK without nextCursor, and passing a cursor minted before the
    //    unkeyed doc arrived refuses with 400 (NOT silent fallback).
    state.engine.create_collection("app", "uk").unwrap();
    state
        .engine
        .create_index(
            "app",
            "uk",
            vec![IndexField::ascending("a.0"), IndexField::ascending("b")],
            false,
            Some("a0b_idx".into()),
        )
        .unwrap();
    let uk_meta = state.engine.get_collection("app", "uk").unwrap();
    for i in 1..=6i64 {
        state.engine.insert(&uk_meta, doc! { "_id": i, "a": { "0": 1i64 }, "b": i * 10 }).unwrap();
    }
    let (status, uk_p1) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/uk/find",
        Some(json!({ "filter": { "a.0": 1 }, "sort": { "b": -1 }, "limit": 2, "explain": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{uk_p1}");
    assert_eq!(uk_p1["explain"].get("sortByIndex"), Some(&json!(true)));
    let pre_uk_cursor = uk_p1["nextCursor"].as_str().unwrap().to_string();

    // Apply a replicated ambiguous-position document so `a0b_idx` files it into `UNKEYED` while
    // keeping `multikey == false` (isolating the storage snapshot unkeyed refusal).
    let ambig = OplogEntry {
        stamp: Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() + 10_000, 1),
            kimmy_core::NodeId::from_bytes([8; 16]),
            kimmy_core::Epoch::ZERO,
        ),
        kind: OpKind::Insert,
        collection: CollectionId::derive("app", "uk"),
        doc_id: Some(DocId::Int64(99)),
        body: Some(
            bson::serialize_to_vec(&doc! { "_id": 99i64, "a": [{ "0": 2i64 }], "b": 20i64 })
                .unwrap(),
        ),
        meta: None,
    };
    state.engine.apply_remote(&uk_meta, &ambig).unwrap();

    let uk_meta_after = state.engine.get_collection("app", "uk").unwrap();
    let a0b_idx = uk_meta_after.index("a0b_idx").unwrap();
    assert!(!a0b_idx.multikey, "ambiguous position must leave index non-multikey");
    assert_eq!(state.engine.unkeyed_count(&uk_meta_after, a0b_idx.id).unwrap(), 1);

    // Page 1 falls back to TopK and emits NO nextCursor.
    let (status, uk_fallback) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/uk/find",
        Some(json!({ "filter": { "a.0": 1 }, "sort": { "b": -1 }, "limit": 2, "explain": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{uk_fallback}");
    assert!(uk_fallback.get("nextCursor").is_none(), "unkeyed Page 1 must omit nextCursor");
    assert!(uk_fallback["explain"].get("sortByIndex").is_none());

    // Passing the pre-unkeyed cursor refuses with 400 (NOT silent fallback).
    let (status, err) = send(
        &state,
        Method::POST,
        "/v1/db/app/coll/uk/find",
        Some(json!({ "filter": { "a.0": 1 }, "sort": { "b": -1 }, "limit": 2, "cursor": pre_uk_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "unkeyed mid-pagination: {err}");
    assert_eq!(err["error"], "bad_request", "unkeyed mid-pagination: {err}");
    assert!(
        err["message"].as_str().unwrap_or_default().contains("unkeyed"),
        "refusal message should explain unkeyed/multikey/changed index: {err}"
    );
}

#[tokio::test]
async fn sorted_cursor_respects_swap_flips_recreation_and_cross_node_portability() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let dir_author = tempfile::tempdir().unwrap();
    let a = state_for(&dir_a);
    let b = state_for(&dir_b);
    let author = state_for(&dir_author);

    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![IndexField::ascending("score")],
            false,
            Some("by_score".into()),
        )
        .unwrap();
    let orders_a = a.engine.get_collection("shop", "orders").unwrap();
    for i in 1..=6i64 {
        a.engine.insert(&orders_a, doc! { "_id": i, "score": i * 10, "gen": "plain" }).unwrap();
    }
    let init = a.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&b.engine, &init);

    // Page 1 on plain collection yields an unbound [0xFF, 0x02] cursor.
    let (status, p1) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{p1}");
    assert_eq!(ids_of(&p1), vec![json!(6), json!(5)]);
    let plain_sorted_cursor = p1["nextCursor"].as_str().unwrap().to_string();

    // Flip 1 onto BOTH A and B (bound stage inherits `by_score`).
    flip_collection(
        &[&a.engine, &b.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.sc1",
        |eng, stage| {
            for i in 10..=15i64 {
                eng.insert(stage, doc! { "_id": i, "score": i * 10, "gen": "stage1" }).unwrap();
            }
        },
    );

    // Plain sorted cursor is refused with 400 (matching [0xFF, 0x01] check_cursor_binding).
    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": plain_sorted_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert_eq!(err["error"], "bad_request", "{err}");
    let msg = err["message"].as_str().unwrap_or_default();
    assert!(msg.contains("\"shop\".\"orders\""), "names collection: {msg}");
    assert!(msg.contains("restart paging without a cursor"), "{msg}");

    // Fresh post-flip Page 1 on A issues a bound [0xFF, 0x02] cursor portable to B.
    let (status, s1_p1) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{s1_p1}");
    assert_eq!(ids_of(&s1_p1), vec![json!(15), json!(14)]);
    let s1_cursor = s1_p1["nextCursor"].as_str().unwrap().to_string();

    let (status, s1_p2_b) = send(
        &b,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": s1_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "portable across members: {s1_p2_b}");
    assert_eq!(ids_of(&s1_p2_b), vec![json!(13), json!(12)]);
    assert_eq!(s1_p2_b["documents"][0]["gen"], "stage1");

    // Flip 2 on A only: B is lagging.
    flip_collection(
        &[&a.engine],
        &author.engine,
        "shop",
        "orders",
        "orders.__stg.sc2",
        |eng, stage| {
            for i in 20..=25i64 {
                eng.insert(stage, doc! { "_id": i, "score": i * 10, "gen": "stage2" }).unwrap();
            }
        },
    );

    // Stage 1 sorted cursor is refused with 400 on A after Flip 2.
    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": s1_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert_eq!(err["error"], "bad_request", "{err}");

    // Stage 2 sorted cursor issued by A returns 503 swap_in_progress on lagging B, then 200 once B catches up.
    let (status, s2_p1) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{s2_p1}");
    assert_eq!(ids_of(&s2_p1), vec![json!(25), json!(24)]);
    let s2_cursor = s2_p1["nextCursor"].as_str().unwrap().to_string();

    let (status, err) = send(
        &b,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": s2_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{err}");
    assert_eq!(err["error"], "swap_in_progress", "{err}");

    let all = a.engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    apply_entries(&b.engine, &all);
    let (status, s2_p2_b) = send(
        &b,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": s2_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{s2_p2_b}");
    assert_eq!(ids_of(&s2_p2_b), vec![json!(23), json!(22)]);

    // Drop and recreate after a swap refuses Stage 2's sorted cursor with 400.
    a.engine.drop_collection("shop", "orders").unwrap();
    a.engine.create_collection("shop", "orders").unwrap();
    a.engine
        .create_index(
            "shop",
            "orders",
            vec![IndexField::ascending("score")],
            false,
            Some("by_score".into()),
        )
        .unwrap();
    let (status, err) = send(
        &a,
        Method::POST,
        "/v1/db/shop/coll/orders/find",
        Some(json!({ "sort": { "score": -1 }, "limit": 2, "cursor": s2_cursor })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{err}");
    assert_eq!(err["error"], "bad_request", "{err}");
}

#[test]
fn concurrent_inserts_and_deletes_around_cursor_boundary_never_repeat_or_miss_unaffected_docs() {
    let dir = tempfile::tempdir().unwrap();
    let state = state_for(&dir);
    let auth = root_auth();

    for (idx_i, sort) in [
        json!({ "k": 1 }),
        json!({ "k": 1, "_id": -1 }),
        json!({ "k": -1 }),
        json!({ "k": -1, "_id": -1 }),
    ]
    .into_iter()
    .enumerate()
    {
        let coll = format!("mut_{idx_i}");
        state.engine.create_collection("app", &coll).unwrap();
        state
            .engine
            .create_index("app", &coll, vec![IndexField::ascending("k")], false, None)
            .unwrap();
        let meta = state.engine.get_collection("app", &coll).unwrap();

        // 12 initial docs: 4 tie groups of 3 docs each (k = 10, 20, 30, 40).
        for id in 1..=12i64 {
            let k = ((id - 1) / 3 + 1) * 10;
            state.engine.insert(&meta, doc! { "_id": id, "k": k }).unwrap();
        }

        // Page 1 (limit 4 -> lands in the middle of the 2nd tie group).
        let p1 = exec::find(
            &state,
            &auth,
            "app",
            &coll,
            FindParams { sort: Some(sort.clone()), limit: Some(4), ..Default::default() },
        )
        .unwrap();
        let p1_ids: Vec<i64> = p1["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|d| d["_id"].as_i64().unwrap())
            .collect();
        assert_eq!(p1_ids.len(), 4);
        let cursor1 = p1["nextCursor"].as_str().unwrap().to_string();
        let boundary_id = *p1_ids.last().unwrap();

        // Mutate around the cursor boundary:
        // - Delete the exact document at the cursor boundary.
        // - Delete one doc already returned on Page 1.
        // - Insert new docs at k=5 (far end), k=20 (same tie group), and k=45 (other far end).
        state.engine.delete(&meta, &DocId::Int64(boundary_id)).unwrap();
        state.engine.delete(&meta, &DocId::Int64(p1_ids[0])).unwrap();
        state.engine.insert(&meta, doc! { "_id": 100i64, "k": 5i64 }).unwrap();
        state.engine.insert(&meta, doc! { "_id": 101i64, "k": 20i64 }).unwrap();
        state.engine.insert(&meta, doc! { "_id": 102i64, "k": 45i64 }).unwrap();

        // Unaffected initial docs that must be seen across the full walk (either on Page 1 or later).
        let deleted: BTreeSet<i64> = [boundary_id, p1_ids[0]].into_iter().collect();
        let unaffected: BTreeSet<i64> = (1..=12i64).filter(|id| !deleted.contains(id)).collect();

        // Drain the rest of the walk with page size 3.
        let mut seen = p1_ids.clone();
        let mut cursor = Some(cursor1);
        while let Some(c) = cursor {
            let page = exec::find(
                &state,
                &auth,
                "app",
                &coll,
                FindParams {
                    sort: Some(sort.clone()),
                    limit: Some(3),
                    cursor: Some(c),
                    ..Default::default()
                },
            )
            .unwrap();
            let ids: Vec<i64> = page["documents"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d["_id"].as_i64().unwrap())
                .collect();
            seen.extend_from_slice(&ids);
            cursor = page.get("nextCursor").and_then(Value::as_str).map(String::from);
        }

        // Guarantee 1: ZERO duplicates across the entire walk.
        let unique: BTreeSet<i64> = seen.iter().copied().collect();
        assert_eq!(unique.len(), seen.len(), "sort {sort}: duplicate doc returned: {seen:?}");

        // Guarantee 2: EVERY unaffected document was returned.
        for id in &unaffected {
            assert!(
                unique.contains(id),
                "sort {sort}: unaffected doc {id} was missed: seen={seen:?}"
            );
        }
    }
}
