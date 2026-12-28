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

#[tokio::test]
async fn aggregate_index_ordered_sort_streams_and_stops_early_above_max_documents() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);

    state.engine.create_collection("app", "events").unwrap();
    state.engine.create_collection("app", "events_ctl").unwrap();
    state
        .engine
        .create_index("app", "events", vec![IndexField::descending("ts")], false, None)
        .unwrap();

    let indexed = state.engine.get_collection("app", "events").unwrap();
    let control = state.engine.get_collection("app", "events_ctl").unwrap();
    let docs: Vec<bson::Document> = (0..500_i64)
        .map(|i| {
            let ts = (i * 37) % 100;
            doc! { "_id": i, "ts": ts, "v": i * 3 }
        })
        .collect();
    state.engine.insert_many(&indexed, docs.clone()).unwrap();
    state.engine.insert_many(&control, docs).unwrap();

    // Limit max_documents far below collection size (500): an index-ordered `$sort` followed by
    // `$limit` streams without holding the source and stops as soon as `$limit` is full.
    let mut small = state.aggregate_limits();
    small.max_documents = Some(20);

    for (pipeline, expected_bound) in [
        (json!([{ "$sort": { "ts": -1 } }, { "$limit": 5 }]), 5_u64),
        (json!([{ "$sort": { "ts": 1 } }, { "$skip": 3 }, { "$limit": 5 }]), 8_u64),
        (json!([{ "$sort": { "ts": -1 } }, { "$project": { "ts": 1 } }, { "$limit": 4 }]), 4_u64),
    ] {
        let exp = kimmy_api::explain::aggregate_explain_with_limits(
            &state,
            &auth,
            "app",
            "events",
            &pipeline,
            small.clone(),
        )
        .unwrap();
        assert_eq!(exp["explain"]["source"]["sortByIndex"], json!(true), "{pipeline}");
        assert_eq!(exp["explain"]["source"]["stages"], json!(1), "{pipeline}");
        assert_eq!(exp["explain"]["source"]["streams"], json!(true), "{pipeline}");
        assert_eq!(exp["explain"]["source"]["sourceBound"], json!(expected_bound), "{pipeline}");
        assert!(exp["explain"]["source"].get("indexRange").is_none(), "{pipeline}");
        assert!(exp["explain"]["source"]["note"].as_str().unwrap().contains("falls back"));

        let got =
            exec::aggregate_with_limits(&state, &auth, "app", "events", &pipeline, small.clone())
                .await
                .unwrap();
        let oracle = exec::aggregate(&state, &auth, "app", "events_ctl", &pipeline).await.unwrap();
        assert_eq!(got["documents"], oracle["documents"], "pipeline {pipeline}");
    }

    // A `$sort` followed by `$group` normally blocks and fails `400` above `max_documents` (20)
    // on a 500-document collection; when `$sort` is satisfied by the index, `$group` streams
    // directly over the sorted index entries (only 5 groups <= 20) and succeeds.
    let sort_then_group = json!([
        { "$sort": { "ts": -1 } },
        { "$group": { "_id": { "$mod": ["$ts", 5] }, "firstId": { "$first": "$_id" } } },
        { "$sort": { "_id": 1 } }
    ]);
    let got_grp = exec::aggregate_with_limits(
        &state,
        &auth,
        "app",
        "events",
        &sort_then_group,
        small.clone(),
    )
    .await
    .unwrap();
    let oracle_grp =
        exec::aggregate(&state, &auth, "app", "events_ctl", &sort_then_group).await.unwrap();
    assert_eq!(got_grp["documents"], oracle_grp["documents"]);
    // Confirm the unindexed control collection DOES refuse with 400 under the same 20-doc ceiling.
    let ctl_err = exec::aggregate_with_limits(
        &state,
        &auth,
        "app",
        "events_ctl",
        &sort_then_group,
        small.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(ctl_err.status, axum::http::StatusCode::BAD_REQUEST);

    // Without a `$limit` (`rest = []`), `streams` is false and `max_documents` still guards the
    // source read: succeeds when collection <= max_documents and refuses 400 when above.
    let full_sort = json!([{ "$sort": { "ts": -1 } }]);
    let got_full = exec::aggregate(&state, &auth, "app", "events", &full_sort).await.unwrap();
    let oracle_full =
        exec::aggregate(&state, &auth, "app", "events_ctl", &full_sort).await.unwrap();
    assert_eq!(got_full["documents"], oracle_full["documents"]);
    let err =
        exec::aggregate_with_limits(&state, &auth, "app", "events", &full_sort, small.clone())
            .await
            .unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn aggregate_indexed_sorts_match_unindexed_oracle_across_esr_ranges_in_and_ties() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);

    state.engine.create_collection("app", "items").unwrap();
    state.engine.create_collection("app", "items_ctl").unwrap();
    state
        .engine
        .create_index(
            "app",
            "items",
            vec![
                IndexField::ascending("a"),
                IndexField::descending("b"),
                IndexField::ascending("c"),
            ],
            false,
            None,
        )
        .unwrap();

    let indexed = state.engine.get_collection("app", "items").unwrap();
    let control = state.engine.get_collection("app", "items_ctl").unwrap();
    let cats = ["alpha", "beta", "gamma"];
    let docs: Vec<bson::Document> = (0..120_i64)
        .map(|i| {
            let a = cats[(i as usize) % cats.len()];
            let b = (i / 3) % 7;
            let c = (i * 5) % 4;
            doc! { "_id": i, "a": a, "b": b, "c": c, "tag": format!("t{}", i % 5) }
        })
        .collect();
    state.engine.insert_many(&indexed, docs.clone()).unwrap();
    state.engine.insert_many(&control, docs).unwrap();

    let cases = vec![
        // ESR forward & reverse with `$skip`/`$limit`/`$project`.
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": -1, "c": 1 } },
                { "$limit": 10 }
            ]),
            true,
        ),
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": 1, "c": -1 } },
                { "$skip": 4 },
                { "$limit": 8 },
                { "$project": { "a": 1, "b": 1, "c": 1 } }
            ]),
            true,
        ),
        // Range on sort column + residual filter recheck.
        (
            json!([
                { "$match": { "a": "beta", "b": { "$gte": 2, "$lte": 5 }, "tag": "t1" } },
                { "$sort": { "b": -1, "c": 1 } },
                { "$limit": 12 }
            ]),
            true,
        ),
        // `$in` on leading column + sort on full prefix.
        (
            json!([
                { "$match": { "a": { "$in": ["alpha", "gamma"] } } },
                { "$sort": { "a": 1, "b": -1, "c": 1 } },
                { "$limit": 15 }
            ]),
            true,
        ),
        // Explicit `_id: -1` tie-break on reverse scan.
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": 1, "c": -1, "_id": -1 } },
                { "$limit": 10 }
            ]),
            true,
        ),
        // `$match` written after `$sort` is hoisted before `$sort` and planned together.
        (
            json!([
                { "$sort": { "b": -1, "c": 1 } },
                { "$match": { "a": "alpha" } },
                { "$limit": 10 }
            ]),
            true,
        ),
        // Fused `$group` consuming sorted stream (`$first` depends on exact input order).
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": -1, "c": 1 } },
                { "$group": { "_id": "$b", "firstId": { "$first": "$_id" } } },
                { "$sort": { "_id": 1 } }
            ]),
            true,
        ),
        // Window taking nothing (`$limit 3, $skip 5` -> `$limit 0`): returns empty without scanning.
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": -1, "c": 1 } },
                { "$limit": 3 },
                { "$skip": 5 }
            ]),
            true,
        ),
        // Mixed directions incompatible with index: falls back to in-memory `$sort`.
        (
            json!([
                { "$match": { "a": "alpha" } },
                { "$sort": { "b": -1, "c": -1 } },
                { "$limit": 10 }
            ]),
            false,
        ),
    ];

    for (pipeline, expect_sort_by_index) in cases {
        let exp = kimmy_api::explain::aggregate_explain(&state, &auth, "app", "items", &pipeline)
            .unwrap();
        assert_eq!(
            exp["explain"]["source"].get("sortByIndex") == Some(&json!(true)),
            expect_sort_by_index,
            "sortByIndex mismatch for {pipeline}: {exp}"
        );
        let got = exec::aggregate(&state, &auth, "app", "items", &pipeline).await.unwrap();
        let oracle = exec::aggregate(&state, &auth, "app", "items_ctl", &pipeline).await.unwrap();
        assert_eq!(got["documents"], oracle["documents"], "result mismatch for {pipeline}");
    }
}

#[tokio::test]
async fn aggregate_multikey_unkeyed_and_partial_indexes_fall_back_safely() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);

    // Multikey index: falls back to in-memory `$sort` and matches unindexed oracle.
    state.engine.create_collection("app", "mk").unwrap();
    state.engine.create_collection("app", "mk_ctl").unwrap();
    state
        .engine
        .create_index("app", "mk", vec![IndexField::ascending("tags")], false, None)
        .unwrap();
    let mk_meta = state.engine.get_collection("app", "mk").unwrap();
    let mk_ctl = state.engine.get_collection("app", "mk_ctl").unwrap();
    let mk_docs = vec![
        doc! { "_id": 1i64, "tags": ["c", "a"] },
        doc! { "_id": 2i64, "tags": ["b"] },
        doc! { "_id": 3i64, "tags": ["d", "b"] },
    ];
    state.engine.insert_many(&mk_meta, mk_docs.clone()).unwrap();
    state.engine.insert_many(&mk_ctl, mk_docs).unwrap();

    for dir_val in [1, -1] {
        let pipeline = json!([{ "$sort": { "tags": dir_val } }, { "$limit": 3 }]);
        let exp =
            kimmy_api::explain::aggregate_explain(&state, &auth, "app", "mk", &pipeline).unwrap();
        assert!(exp["explain"]["source"].get("sortByIndex").is_none());
        let got = exec::aggregate(&state, &auth, "app", "mk", &pipeline).await.unwrap();
        let oracle = exec::aggregate(&state, &auth, "app", "mk_ctl", &pipeline).await.unwrap();
        assert_eq!(got["documents"], oracle["documents"]);
    }

    // Partial index: skipped on unfiltered `$sort`, used when `$match` proves containment.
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
    let unfiltered_p = json!([{ "$sort": { "ts": -1 } }]);
    let exp_unfiltered =
        kimmy_api::explain::aggregate_explain(&state, &auth, "app", "part", &unfiltered_p).unwrap();
    assert!(exp_unfiltered["explain"]["source"].get("sortByIndex").is_none());
    let unfiltered = exec::aggregate(&state, &auth, "app", "part", &unfiltered_p).await.unwrap();
    assert_eq!(ids_of(&unfiltered), vec![json!(2), json!(3), json!(1)]);

    let filtered_p = json!([{ "$match": { "active": true } }, { "$sort": { "ts": -1 } }]);
    let exp_filtered =
        kimmy_api::explain::aggregate_explain(&state, &auth, "app", "part", &filtered_p).unwrap();
    assert_eq!(exp_filtered["explain"]["source"]["sortByIndex"], json!(true));
    let filtered = exec::aggregate(&state, &auth, "app", "part", &filtered_p).await.unwrap();
    assert_eq!(ids_of(&filtered), vec![json!(3), json!(1)]);

    // Unkeyed document from replicated parallel arrays: snapshot recheck returns `Ok(None)` and
    // falls back cleanly to in-memory `$sort`, which refuses with 400 (parallel arrays).
    state.engine.create_collection("app", "uk").unwrap();
    state
        .engine
        .create_index(
            "app",
            "uk",
            vec![IndexField::ascending("a"), IndexField::ascending("b")],
            false,
            None,
        )
        .unwrap();
    let uk_meta = state.engine.get_collection("app", "uk").unwrap();
    state.engine.insert(&uk_meta, doc! { "_id": 1i64, "a": 1i64, "b": 1i64 }).unwrap();
    let now_ms =
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
            as u64;
    let replicated = OplogEntry {
        stamp: Stamp::new(Hlc::new(now_ms, 1), NodeId::from_bytes([7; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: CollectionId::derive("app", "uk"),
        doc_id: Some(DocId::Int64(2)),
        body: Some(
            bson::serialize_to_vec(&doc! { "_id": 2i64, "a": [1i64, 2i64], "b": [3i64, 4i64] })
                .unwrap(),
        ),
        meta: None,
    };
    state.engine.apply_remote(&uk_meta, &replicated).unwrap();
    let err =
        exec::aggregate(&state, &auth, "app", "uk", &json!([{ "$sort": { "a": 1, "b": 1 } }]))
            .await
            .unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
    assert!(err.message.contains("parallel arrays"), "{}", err.message);

    // Snapshot-level `Ok(None)` fallback while `index.multikey == false`: a replicated document
    // with an ambiguous position at `a.0` lands in `UNKEYED` without setting `multikey`, so
    // `plan_sort_access` selects the index for `$match { "a.0": 1 } + $sort { "b": -1 }` and the
    // read snapshot rejects it via `Ok(None)`, falling back cleanly to the in-memory `$sort`
    // (tested for both non-streaming and streaming downstream pipelines).
    state.engine.create_collection("app", "uk_scalar").unwrap();
    state
        .engine
        .create_index(
            "app",
            "uk_scalar",
            vec![IndexField::ascending("a.0"), IndexField::descending("b")],
            false,
            None,
        )
        .unwrap();
    let uks_meta = state.engine.get_collection("app", "uk_scalar").unwrap();
    state
        .engine
        .insert_many(
            &uks_meta,
            vec![
                doc! { "_id": 1i64, "a": { "0": 1i64 }, "b": 10i64 },
                doc! { "_id": 3i64, "a": { "0": 1i64 }, "b": 30i64 },
            ],
        )
        .unwrap();
    let ambig = OplogEntry {
        stamp: Stamp::new(Hlc::new(now_ms + 1, 1), NodeId::from_bytes([8; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: CollectionId::derive("app", "uk_scalar"),
        doc_id: Some(DocId::Int64(2)),
        body: Some(
            bson::serialize_to_vec(&doc! { "_id": 2i64, "a": [{ "0": 2i64 }], "b": 20i64 })
                .unwrap(),
        ),
        meta: None,
    };
    state.engine.apply_remote(&uks_meta, &ambig).unwrap();
    let uks_meta = state.engine.get_collection("app", "uk_scalar").unwrap();
    let idx = uks_meta.indexes.first().unwrap();
    assert!(!idx.multikey, "ambiguous position leaves index non-multikey");
    assert_eq!(state.engine.unkeyed_count(&uks_meta, idx.id).unwrap(), 1);
    for pipeline in [
        json!([{ "$match": { "a.0": 1 } }, { "$sort": { "b": -1 } }]),
        json!([{ "$match": { "a.0": 1 } }, { "$sort": { "b": -1 } }, { "$limit": 2 }]),
    ] {
        let fallback_out =
            exec::aggregate(&state, &auth, "app", "uk_scalar", &pipeline).await.unwrap();
        assert_eq!(ids_of(&fallback_out), vec![json!(3), json!(1)], "{pipeline}");
    }
}

#[tokio::test]
async fn post_id_sort_keys_fall_back_and_preserve_parallel_array_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let (state, auth) = open_state(&dir);

    // 1) Parallel arrays in two sort keys after `_id`: both `find` and `aggregate` must
    // refuse with 400 identically to an unindexed collection.
    state.engine.create_collection("app", "post_id_idx").unwrap();
    state.engine.create_collection("app", "post_id_raw").unwrap();
    state
        .engine
        .create_index("app", "post_id_idx", vec![IndexField::ascending("ts")], false, None)
        .unwrap();
    for coll in ["post_id_idx", "post_id_raw"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state
            .engine
            .insert(&meta, doc! { "_id": 1i64, "ts": 10i64, "p": [1i64, 2i64], "q": [3i64, 4i64] })
            .unwrap();
    }

    let sort_after_id = json!({ "ts": 1, "_id": 1, "p": 1, "q": 1 });
    for coll in ["post_id_idx", "post_id_raw"] {
        let err = exec::find(
            &state,
            &auth,
            "app",
            coll,
            FindParams { sort: Some(sort_after_id.clone()), ..Default::default() },
        )
        .unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "find on {coll}");
        assert!(err.message.contains("parallel arrays"), "find on {coll}: {}", err.message);

        let pipeline = json!([{ "$sort": sort_after_id.clone() }, { "$limit": 5 }]);
        let agg_err = exec::aggregate(&state, &auth, "app", coll, &pipeline).await.unwrap_err();
        assert_eq!(agg_err.status, axum::http::StatusCode::BAD_REQUEST, "agg on {coll}");
        assert!(agg_err.message.contains("parallel arrays"), "agg on {coll}: {}", agg_err.message);
    }
    let exp = kimmy_api::explain::aggregate_explain(
        &state,
        &auth,
        "app",
        "post_id_idx",
        &json!([{ "$sort": sort_after_id }]),
    )
    .unwrap();
    assert!(exp["explain"]["source"].get("sortByIndex").is_none());

    // 2) Equality filter on `ts` with `sort: { _id: 1, p: 1, q: 1 }`: must refuse with 400
    // on both `find` and `aggregate`.
    let filter_eq = json!({ "ts": 10 });
    let sort_id_pq = json!({ "_id": 1, "p": 1, "q": 1 });
    for coll in ["post_id_idx", "post_id_raw"] {
        let err = exec::find(
            &state,
            &auth,
            "app",
            coll,
            FindParams {
                filter: Some(filter_eq.clone()),
                sort: Some(sort_id_pq.clone()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "filtered find on {coll}");
        assert!(
            err.message.contains("parallel arrays"),
            "filtered find on {coll}: {}",
            err.message
        );

        let pipeline = json!([{ "$match": filter_eq.clone() }, { "$sort": sort_id_pq.clone() }]);
        let agg_err = exec::aggregate(&state, &auth, "app", coll, &pipeline).await.unwrap_err();
        assert_eq!(agg_err.status, axum::http::StatusCode::BAD_REQUEST, "filtered agg on {coll}");
        assert!(
            agg_err.message.contains("parallel arrays"),
            "filtered agg on {coll}: {}",
            agg_err.message
        );
    }

    // 3) Single-element array on an indexed field paired with a single key after `_id`:
    // `{ a: [{ x: 1 }], p: [1, 2] }` with index `{ "a.x": 1 }` (non-multikey because `a` has
    // only one element) and `sort: { "a.x": 1, _id: 1, p: 1 }` must refuse with 400 on both
    // `find` and `aggregate`, matching unindexed execution.
    state.engine.create_collection("app", "single_elem_idx").unwrap();
    state.engine.create_collection("app", "single_elem_raw").unwrap();
    state
        .engine
        .create_index("app", "single_elem_idx", vec![IndexField::ascending("a.x")], false, None)
        .unwrap();
    for coll in ["single_elem_idx", "single_elem_raw"] {
        let meta = state.engine.get_collection("app", coll).unwrap();
        state
            .engine
            .insert(&meta, doc! { "_id": 1i64, "a": [{ "x": 1i64 }], "p": [1i64, 2i64] })
            .unwrap();
    }
    let idx_meta = state.engine.get_collection("app", "single_elem_idx").unwrap();
    assert!(!idx_meta.indexes[0].multikey, "single-element array leaves index non-multikey");

    let sort_ax_id_p = json!({ "a.x": 1, "_id": 1, "p": 1 });
    for coll in ["single_elem_idx", "single_elem_raw"] {
        let err = exec::find(
            &state,
            &auth,
            "app",
            coll,
            FindParams { sort: Some(sort_ax_id_p.clone()), ..Default::default() },
        )
        .unwrap_err();
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST, "single-elem find on {coll}");
        assert!(
            err.message.contains("parallel arrays"),
            "single-elem find on {coll}: {}",
            err.message
        );

        let pipeline = json!([{ "$sort": sort_ax_id_p.clone() }]);
        let agg_err = exec::aggregate(&state, &auth, "app", coll, &pipeline).await.unwrap_err();
        assert_eq!(
            agg_err.status,
            axum::http::StatusCode::BAD_REQUEST,
            "single-elem agg on {coll}"
        );
        assert!(
            agg_err.message.contains("parallel arrays"),
            "single-elem agg on {coll}: {}",
            agg_err.message
        );
    }
}
