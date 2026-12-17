//! End-to-end tests for index-ordered sorted `find`: early-stop bounds,
//! exact oracle agreement with unindexed `TopK` (ties, compound ESR, `$in`,
//! ranges, projections, `stamps`), and multikey / unkeyed / partial fallbacks.

use std::sync::Arc;

use bson::{Bson, Document, doc};
use kimmy_api::exec::{self, FindParams};
use kimmy_api::state::{Auth, SharedState};
use kimmy_core::{CollectionId, DocId, Epoch, Hlc, NodeId, OpKind, OplogEntry, Stamp};
use kimmy_storage::{Enforcement, Engine, IndexField};
use serde_json::{Value, json};

fn open_state(dir: &tempfile::TempDir) -> (SharedState, Auth) {
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens =
        kimmy_auth::TokenIssuer::new("an-adequately-long-test-secret-for-hs256", 3600).unwrap();
    let state = kimmy_api::state(engine, tokens, false, kimmy_api::RateLimits::disabled()).unwrap();
    let auth = Auth(kimmy_auth::Principal::insecure_root());
    (state, auth)
}

fn find(state: &SharedState, auth: &Auth, coll: &str, params: FindParams) -> Value {
    exec::find(state, auth, "app", coll, params).unwrap()
}

fn ids_of(body: &Value) -> Vec<Value> {
    body["documents"].as_array().unwrap().iter().map(|d| d["_id"].clone()).collect()
}

#[test]
fn early_stop_bounds_examined_documents_for_forward_and_reverse_sorts() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);
    state.engine.create_collection("app", "events").unwrap();
    state.engine.create_collection("app", "control").unwrap();
    state
        .engine
        .create_index("app", "events", vec![IndexField::ascending("ts")], false, None)
        .unwrap();

    // 500 documents with repeated timestamps so ties are exercised too.
    let docs: Vec<Document> = (1..=500i64)
        .map(
            |i| doc! { "_id": i, "ts": (i * 37) % 120, "kind": if i % 2 == 0 { "a" } else { "b" } },
        )
        .collect();
    for coll in ["events", "control"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state.engine.insert_many(&meta, docs.clone()).unwrap();
    }

    for (sort, skip, limit) in [
        (json!({ "ts": 1 }), 0usize, 5usize),
        (json!({ "ts": -1 }), 0, 5),
        (json!({ "ts": -1 }), 10, 5),
        (json!({ "ts": 1, "_id": -1 }), 3, 7),
        (json!({ "ts": -1, "_id": -1 }), 4, 6),
    ] {
        let indexed = find(
            &state,
            &auth,
            "events",
            FindParams {
                sort: Some(sort.clone()),
                skip: Some(skip),
                limit: Some(limit),
                explain: true,
                ..Default::default()
            },
        );
        let control = find(
            &state,
            &auth,
            "control",
            FindParams {
                sort: Some(sort.clone()),
                skip: Some(skip),
                limit: Some(limit),
                explain: true,
                ..Default::default()
            },
        );

        assert_eq!(
            ids_of(&indexed),
            ids_of(&control),
            "sort {sort}, skip {skip}, limit {limit}: indexed must match unindexed oracle"
        );
        assert_eq!(indexed["explain"]["strategy"], "index");
        assert_eq!(indexed["explain"]["sortByIndex"], json!(true));
        let examined = indexed["explain"]["documentsExamined"].as_u64().unwrap() as usize;
        assert_eq!(examined, skip + limit, "early stop must examine exactly skip + limit");
        assert_eq!(control["explain"]["documentsExamined"], 500);
        assert!(control["explain"].get("sortByIndex").is_none());
    }
}

#[test]
fn indexed_sorts_match_unindexed_oracle_across_esr_ranges_in_and_projections() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);
    for coll in ["indexed", "control"] {
        state.engine.create_collection("app", coll).unwrap();
    }
    state
        .engine
        .create_index(
            "app",
            "indexed",
            vec![
                IndexField::ascending("tenant"),
                IndexField::descending("score"),
                IndexField::ascending("name"),
            ],
            false,
            None,
        )
        .unwrap();
    state
        .engine
        .create_index("app", "indexed", vec![IndexField::ascending("cat")], false, None)
        .unwrap();

    // Mixed types, nulls, missing fields, ties on `(tenant, score, name)`.
    let mut docs = Vec::new();
    for i in 1..=180i64 {
        let tenant = match i % 3 {
            0 => "acme",
            1 => "beta",
            _ => "gamma",
        };
        let mut d = doc! {
            "_id": i,
            "tenant": tenant,
            "cat": format!("c{}", i % 5),
            "flag": i % 4 == 0,
        };
        match i % 7 {
            0 => {}
            1 => {
                d.insert("score", Bson::Null);
            }
            2 => {
                d.insert("score", (i % 11) as f64);
            }
            _ => {
                d.insert("score", i % 11);
            }
        }
        if i % 5 != 0 {
            d.insert("name", format!("n{}", i % 6));
        }
        docs.push(d);
    }
    for coll in ["indexed", "control"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state.engine.insert_many(&meta, docs.clone()).unwrap();
    }

    let cases: Vec<(Option<Value>, Value, usize, usize, bool)> = vec![
        // Equality prefix + compound forward & reverse
        (Some(json!({ "tenant": "acme" })), json!({ "score": -1, "name": 1 }), 0, 15, true),
        (Some(json!({ "tenant": "acme" })), json!({ "score": 1, "name": -1 }), 5, 12, true),
        (
            Some(json!({ "tenant": "acme" })),
            json!({ "score": -1, "name": 1, "_id": -1 }),
            2,
            10,
            true,
        ),
        // Equality prefix + residual filter (early stop stops once enough match the residual)
        (
            Some(json!({ "tenant": "beta", "flag": true })),
            json!({ "score": -1, "name": 1 }),
            1,
            5,
            true,
        ),
        // Equality prefix + range on sort field
        (
            Some(json!({ "tenant": "acme", "score": { "$gte": 2, "$lte": 8 } })),
            json!({ "score": -1, "name": 1 }),
            0,
            20,
            true,
        ),
        (
            Some(json!({ "tenant": "acme", "score": { "$gte": 2, "$lte": 8 } })),
            json!({ "score": 1, "name": -1 }),
            3,
            10,
            true,
        ),
        // `$in` union on leading sort field (forward & reverse)
        (Some(json!({ "cat": { "$in": ["c1", "c3", "c0"] } })), json!({ "cat": 1 }), 2, 10, true),
        (Some(json!({ "cat": { "$in": ["c1", "c3", "c0"] } })), json!({ "cat": -1 }), 2, 10, true),
        // Empty `$in`
        (Some(json!({ "cat": { "$in": [] } })), json!({ "cat": 1 }), 0, 10, true),
        // Non-uniform direction flip => falls back cleanly to TopK, still exact
        (Some(json!({ "tenant": "acme" })), json!({ "score": -1, "name": -1 }), 0, 15, false),
    ];

    for (filter, sort, skip, limit, expect_index_sort) in cases {
        let indexed = find(
            &state,
            &auth,
            "indexed",
            FindParams {
                filter: filter.clone(),
                sort: Some(sort.clone()),
                projection: Some(json!({ "tenant": 1, "score": 1, "name": 1, "cat": 1 })),
                skip: Some(skip),
                limit: Some(limit),
                explain: true,
                stamps: true,
                ..Default::default()
            },
        );
        let control = find(
            &state,
            &auth,
            "control",
            FindParams {
                filter: filter.clone(),
                sort: Some(sort.clone()),
                projection: Some(json!({ "tenant": 1, "score": 1, "name": 1, "cat": 1 })),
                skip: Some(skip),
                limit: Some(limit),
                explain: true,
                stamps: true,
                ..Default::default()
            },
        );
        assert_eq!(
            indexed["documents"], control["documents"],
            "mismatch for filter={filter:?} sort={sort} skip={skip} limit={limit}"
        );
        assert_eq!(
            indexed["stamps"].as_array().unwrap().len(),
            indexed["documents"].as_array().unwrap().len()
        );
        assert_eq!(
            indexed["explain"].get("sortByIndex") == Some(&json!(true)),
            expect_index_sort,
            "sortByIndex expectation for filter={filter:?} sort={sort}: {:?}",
            indexed["explain"]
        );
    }
}

#[test]
fn multikey_unkeyed_and_partial_indexes_fall_back_safely_and_match_oracle() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);
    for coll in ["mk", "mk_ctrl"] {
        state.engine.create_collection("app", coll).unwrap();
    }
    state.engine.create_index("app", "mk", vec![IndexField::ascending("v")], false, None).unwrap();

    // Array values including empty array, numbers, strings, booleans: B-tree key order of
    // whole-array keys (`0x50`) disagrees with `shape::compare`'s min/max element order.
    let mk_docs = vec![
        doc! { "_id": 1i64, "v": [] },
        doc! { "_id": 2i64, "v": Bson::Null },
        doc! { "_id": 3i64, "v": [10i64, 1i64] },
        doc! { "_id": 4i64, "v": 5i64 },
        doc! { "_id": 5i64, "v": true },
        doc! { "_id": 6i64, "v": "hello" },
    ];
    for coll in ["mk", "mk_ctrl"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state.engine.insert_many(&meta, mk_docs.clone()).unwrap();
    }
    for sort in [json!({ "v": 1 }), json!({ "v": -1 })] {
        let got = find(
            &state,
            &auth,
            "mk",
            FindParams { sort: Some(sort.clone()), explain: true, ..Default::default() },
        );
        let expected = find(
            &state,
            &auth,
            "mk_ctrl",
            FindParams { sort: Some(sort.clone()), explain: true, ..Default::default() },
        );
        assert_eq!(
            ids_of(&got),
            ids_of(&expected),
            "multikey fallback must match oracle for {sort}"
        );
        assert!(got["explain"].get("sortByIndex").is_none());
    }

    // Partial index: skipped on unfiltered sort, used when filter proves containment.
    state.engine.create_collection("app", "part").unwrap();
    state
        .engine
        .create_index_with(
            "app",
            "part",
            vec![IndexField::descending("ts")],
            false,
            Enforcement::Local,
            None,
            None,
            Some(doc! { "active": true }),
        )
        .unwrap();
    let part_meta = state.engine.get_collection("app", "part").unwrap();
    state
        .engine
        .insert_many(
            &part_meta,
            vec![
                doc! { "_id": 1i64, "active": true, "ts": 10i64 },
                doc! { "_id": 2i64, "active": false, "ts": 30i64 },
                doc! { "_id": 3i64, "active": true, "ts": 20i64 },
            ],
        )
        .unwrap();
    let unfiltered = find(
        &state,
        &auth,
        "part",
        FindParams { sort: Some(json!({ "ts": -1 })), explain: true, ..Default::default() },
    );
    assert_eq!(ids_of(&unfiltered), vec![json!(2), json!(3), json!(1)]);
    assert!(unfiltered["explain"].get("sortByIndex").is_none());

    let filtered = find(
        &state,
        &auth,
        "part",
        FindParams {
            filter: Some(json!({ "active": true })),
            sort: Some(json!({ "ts": -1 })),
            explain: true,
            ..Default::default()
        },
    );
    assert_eq!(ids_of(&filtered), vec![json!(3), json!(1)]);
    assert_eq!(filtered["explain"]["sortByIndex"], json!(true));

    // Unkeyed document from replicated parallel arrays: falls back to TopK cleanly.
    state.engine.create_collection("app", "unkeyed").unwrap();
    state
        .engine
        .create_index(
            "app",
            "unkeyed",
            vec![IndexField::ascending("a"), IndexField::ascending("b")],
            false,
            None,
        )
        .unwrap();
    let uk_meta = state.engine.get_collection("app", "unkeyed").unwrap();
    state.engine.insert(&uk_meta, doc! { "_id": 1i64, "a": 1i64, "b": 1i64 }).unwrap();
    let now_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as u64;
    let replicated = OplogEntry {
        stamp: Stamp::new(Hlc::new(now_ms, 1), NodeId::from_bytes([7; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: CollectionId::derive("app", "unkeyed"),
        doc_id: Some(DocId::Int64(2)),
        body: Some(
            bson::serialize_to_vec(&doc! { "_id": 2i64, "a": [1i64, 2i64], "b": [3i64, 4i64] })
                .unwrap(),
        ),
        meta: None,
    };
    state.engine.apply_remote(&uk_meta, &replicated).unwrap();
    // Parallel-array sort on `{a, b}` refuses with 400 (via TopK / shape::sort_keys), not
    // silently returning wrong order from the index.
    let err = exec::find(
        &state,
        &auth,
        "app",
        "unkeyed",
        FindParams { sort: Some(json!({ "a": 1, "b": 1 })), ..Default::default() },
    )
    .unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
    assert!(err.message.contains("parallel arrays"), "{}", err.message);
}
