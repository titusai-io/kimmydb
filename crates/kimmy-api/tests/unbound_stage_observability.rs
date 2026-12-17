//! Integration tests for unbound-stage observability in `/metrics` and `describe`
//! (ADR-272, decision 15).

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use bson::doc;
use kimmy_api::state::SharedState;
use kimmy_api::{RateLimits, router, state_with_egress};
use kimmy_auth::TokenIssuer;
use kimmy_core::swap::{CollectionBind, StageAbandon};
use kimmy_core::{CollectionId, Hlc, OpKind, OplogEntry, Stamp, VersionVector};
use kimmy_egress::EgressPolicy;
use kimmy_storage::{Engine, PeerWindow, SyncOutcome, WalkScope};
use serde_json::Value;
use tower::ServiceExt;

fn state_for(dir: &tempfile::TempDir) -> SharedState {
    let engine = Arc::new(Engine::open(&dir.path().join("store.redb")).unwrap());
    let tokens = TokenIssuer::new("test-secret-for-unbound-stage-obs-32b!", 3600).unwrap();
    state_with_egress(
        engine,
        tokens,
        true,
        RateLimits::disabled(),
        EgressPolicy::new(kimmy_api::egress::WEBHOOKS, vec!["127.0.0.1".into()]),
    )
    .unwrap()
}

async fn get_json(state: &SharedState, uri: &str) -> (StatusCode, Value) {
    let app = router(Arc::clone(state));
    let req = Request::builder().method(Method::GET).uri(uri).body(Body::empty()).unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn get_text(state: &SharedState, uri: &str) -> (StatusCode, String) {
    let app = router(Arc::clone(state));
    let req = Request::builder().method(Method::GET).uri(uri).body(Body::empty()).unwrap();
    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

fn gauge_value(metrics_page: &str, name: &str) -> u64 {
    let prefix = format!("{name} ");
    let line = metrics_page
        .lines()
        .find(|line| line.starts_with(&prefix))
        .unwrap_or_else(|| panic!("missing gauge `{name}` in /metrics output"));
    line[prefix.len()..]
        .trim()
        .parse::<u64>()
        .unwrap_or_else(|e| panic!("bad gauge `{name}` line `{line}`: {e}"))
}

fn all_oplog(engine: &Engine) -> Vec<OplogEntry> {
    engine.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Request).unwrap()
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

fn creation_stamp(engine: &Engine, db: &str, physical: &str) -> Stamp {
    let id = CollectionId::derive(db, physical);
    all_oplog(engine)
        .into_iter()
        .find(|e| e.kind == OpKind::CreateCollection && e.collection == id)
        .expect("stage creation in oplog")
        .stamp
}

fn bind_entry(by: &Engine, db: &str, logical: &str, physical: &str, above: Stamp) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(above.hlc.wall_ms + 10, 0), by.node_id(), by.epoch()),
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
    }
}

fn abandon_entry(by: &Engine, db: &str, physical: &str, above: Stamp) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(above.hlc.wall_ms + 20, 0), by.node_id(), by.epoch()),
        kind: OpKind::AbandonStage,
        collection: CollectionId::derive(db, physical),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&StageAbandon { db: db.into(), physical: physical.into() })
                .unwrap(),
        ),
        meta: None,
    }
}

#[tokio::test]
async fn metrics_and_describe_report_unbound_stages_and_clear_on_bind_and_abandon() {
    let dir_a = tempfile::tempdir().unwrap();
    let dir_b = tempfile::tempdir().unwrap();
    let state_a = state_for(&dir_a);
    let state_b = state_for(&dir_b);

    let orders = state_a.engine.create_collection("shop", "orders").unwrap();
    state_a.engine.insert(&orders, doc! { "_id": "orig", "qty": 1 }).unwrap();
    let other = state_a.engine.create_collection("shop", "customers").unwrap();
    state_a.engine.insert(&other, doc! { "_id": "c1", "name": "ada" }).unwrap();

    // At rest: all three gauges read 0 and `describe` omits `unboundStages`.
    let (status, page) = get_text(&state_a, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stages"), 0);
    assert_eq!(gauge_value(&page, "kimmy_out_oldest_unbound_stage_age_seconds"), 0);
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stage_bytes"), 0);

    let (status, desc) = get_json(&state_a, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(desc["collection"], "orders");
    assert!(desc.get("unboundStages").is_none(), "no unboundStages at rest: {desc}");

    // Create two unbound stages for `shop.orders` on member A:
    // - stage1 has deadline clamped to its creation HLC (already past deadline on next tick)
    // - stage2 has a future deadline (+10 minutes)
    let now_ms = kimmy_storage::physical_now_ms();
    let stage1_name = "orders.__stg.obs1";
    let stage2_name = "orders.__stg.obs2";
    let stage1 =
        state_a.engine.create_stage("shop", stage1_name, orders.merge_policy, Hlc::ZERO).unwrap();
    state_a.engine.insert(&stage1, doc! { "_id": "s1a", "sku": "bolt", "qty": 10 }).unwrap();
    state_a.engine.insert(&stage1, doc! { "_id": "s1b", "sku": "nut", "qty": 20 }).unwrap();

    let stage2 = state_a
        .engine
        .create_stage("shop", stage2_name, orders.merge_policy, Hlc::new(now_ms + 600_000, 0))
        .unwrap();
    state_a.engine.insert(&stage2, doc! { "_id": "s2a", "sku": "washer", "qty": 30 }).unwrap();

    // The bytes of a stage are measured at open and in each retention pass; here, once, as the pass would.
    state_a.engine.measure_unbound_stages().unwrap();

    let s1_created = creation_stamp(&state_a.engine, "shop", stage1_name);
    let s2_created = creation_stamp(&state_a.engine, "shop", stage2_name);

    // Replicate everything to member B so both members hold both unbound stages.
    apply_entries(&state_b.engine, &all_oplog(&state_a.engine));

    // Check `/metrics` on A: 2 unbound stages, bytes > 0, oldest age matches summary.
    let (status, page) = get_text(&state_a, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stages"), 2);
    let total_bytes = gauge_value(&page, "kimmy_out_unbound_stage_bytes");
    assert!(total_bytes > 0, "unbound stage bytes must reflect stored stage rows");

    // Check `describe` on `shop.orders`: lists both unbound stages with all required fields.
    let (status, desc) = get_json(&state_a, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(desc["collection"], "orders");
    let listed = desc["unboundStages"].as_array().expect("unboundStages array");
    assert_eq!(listed.len(), 2, "both unbound stages listed: {desc}");

    assert_eq!(listed[0]["physical"], stage1_name);
    assert_eq!(listed[0]["node"], s1_created.node.to_string());
    assert_eq!(listed[0]["epoch"], s1_created.epoch.to_hex());
    assert_eq!(listed[0]["created"], s1_created.hlc.to_string());
    // Hlc::ZERO clamps to the creation HLC.
    assert_eq!(listed[0]["deadline"], s1_created.hlc.to_string());
    assert!(listed[0]["agePastDeadlineSeconds"].is_u64());
    assert_eq!(listed[0]["documents"], 2);
    let b1 = listed[0]["bytes"].as_u64().unwrap();
    assert!(b1 > 0);
    assert_eq!(
        listed[0]["removal"],
        format!(
            "removed by the next `$out`, drop or creation of `orders` made after `{}`",
            s1_created.hlc
        )
    );

    let s2_deadline = Hlc::new(now_ms + 600_000, 0);
    assert_eq!(listed[1]["physical"], stage2_name);
    assert_eq!(listed[1]["node"], s2_created.node.to_string());
    assert_eq!(listed[1]["epoch"], s2_created.epoch.to_hex());
    assert_eq!(listed[1]["created"], s2_created.hlc.to_string());
    assert_eq!(listed[1]["deadline"], s2_deadline.to_string());
    assert_eq!(listed[1]["agePastDeadlineSeconds"], 0, "before future deadline");
    assert_eq!(listed[1]["documents"], 1);
    let b2 = listed[1]["bytes"].as_u64().unwrap();
    assert!(b2 > 0);
    assert_eq!(
        listed[1]["removal"],
        format!(
            "removed by the next `$out`, drop or creation of `orders` made after `{s2_deadline}`"
        )
    );
    assert_eq!(total_bytes, b1 + b2, "gauge bytes equals sum of unbound stage bytes");

    // Unrelated collection `customers` omits `unboundStages`.
    let (status, other_desc) = get_json(&state_a, "/v1/db/shop/coll/customers/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert!(other_desc.get("unboundStages").is_none());

    // Member B receives a valid binding for stage2 (which also dooms stage1 since stage1's
    // deadline is below the binding's stamp). Member A has not received it yet.
    let bind2 = bind_entry(&state_a.engine, "shop", "orders", stage2_name, s2_created);
    apply_entries(&state_b.engine, std::slice::from_ref(&bind2));

    // Per-member check: B now reports 0 unbound stages and serves `orders` from stage2, while
    // `describe` still reports `"collection": "orders"` (never the hidden stage physical name!).
    let (status, page_b) = get_text(&state_b, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page_b, "kimmy_out_unbound_stages"), 0);
    assert_eq!(gauge_value(&page_b, "kimmy_out_oldest_unbound_stage_age_seconds"), 0);
    assert_eq!(gauge_value(&page_b, "kimmy_out_unbound_stage_bytes"), 0);

    let (status, desc_b) = get_json(&state_b, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(desc_b["collection"], "orders", "describe must never leak the hidden stage name");
    assert_eq!(desc_b["documentCount"], 1, "describe reflects the bound stage's documents");
    assert!(desc_b.get("unboundStages").is_none(), "no unbound stages on B: {desc_b}");

    // Member A still holds both stages unbound until it receives the bind or abandon.
    let (status, page_a_still) = get_text(&state_a, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page_a_still, "kimmy_out_unbound_stages"), 2);

    // Abandon stage1 on A -> count drops from 2 to 1 and bytes drop to b2 alone.
    let abandon1 = abandon_entry(&state_a.engine, "shop", stage1_name, s2_created);
    apply_entries(&state_a.engine, &[abandon1]);

    let (status, page_a_one) = get_text(&state_a, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page_a_one, "kimmy_out_unbound_stages"), 1);
    assert_eq!(gauge_value(&page_a_one, "kimmy_out_unbound_stage_bytes"), b2);

    let (status, desc_a_one) = get_json(&state_a, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    let remaining = desc_a_one["unboundStages"].as_array().expect("one remaining stage");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0]["physical"], stage2_name);

    // Now apply bind2 on A -> A drops to 0 across all three gauges and `describe` omits `unboundStages`.
    apply_entries(&state_a.engine, &[bind2]);
    let (status, page_a_done) = get_text(&state_a, "/metrics").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(gauge_value(&page_a_done, "kimmy_out_unbound_stages"), 0);
    assert_eq!(gauge_value(&page_a_done, "kimmy_out_oldest_unbound_stage_age_seconds"), 0);
    assert_eq!(gauge_value(&page_a_done, "kimmy_out_unbound_stage_bytes"), 0);

    let (status, desc_a_done) = get_json(&state_a, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(desc_a_done["collection"], "orders");
    assert!(desc_a_done.get("unboundStages").is_none());
}

async fn metrics_status(st: &SharedState) -> StatusCode {
    let app = router(Arc::clone(st));
    let req = Request::builder().method(Method::GET).uri("/metrics").body(Body::empty()).unwrap();
    app.oneshot(req).await.unwrap().status()
}

/// A scrape reads what the member measured and measures nothing: two scrapes move no measure, and a held stage with one record that
/// does not decode, or a node that is draining, leaves the page answering.
#[tokio::test]
async fn a_scrape_measures_no_stage_and_is_not_failed_by_a_held_stage_or_a_drain() {
    let dir = tempfile::tempdir().unwrap();
    let st = state_for(&dir);
    let orders = st.engine.create_collection("shop", "orders").unwrap();
    st.engine.insert(&orders, doc! { "_id": "o1" }).unwrap();
    let now_ms = kimmy_storage::physical_now_ms();
    let stage = st
        .engine
        .create_stage(
            "shop",
            "orders.__stg.rv4",
            orders.merge_policy,
            Hlc::new(now_ms + 600_000, 0),
        )
        .unwrap();
    st.engine.insert(&stage, doc! { "_id": "s1" }).unwrap();
    st.engine.store_undecodable_doc_for_test(&stage, b"\x00broken");

    let measured = st.engine.unbound_stages_measurements();
    let (status, page) = get_text(&st, "/metrics").await;
    assert_eq!(status, StatusCode::OK, "one bad stage record fails no page");
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stages"), 1);
    get_text(&st, "/metrics").await;
    assert_eq!(st.engine.unbound_stages_measurements(), measured, "two scrapes measured no stage");

    st.engine.stop_walks();
    assert_eq!(
        metrics_status(&st).await,
        StatusCode::OK,
        "the stop signal fails no scrape while a stage is held"
    );
}

/// Describe names the logical collection for a plain name, a served stage and a recreation.
#[tokio::test]
async fn describe_names_the_logical_collection_and_the_physical_it_is_served_from() {
    let dir = tempfile::tempdir().unwrap();
    let st = state_for(&dir);
    let orders = st.engine.create_collection("shop", "orders").unwrap();
    st.engine.insert(&orders, doc! { "_id": "o1" }).unwrap();
    let (_, d) = get_json(&st, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(d["collection"], "orders", "plain name");
    let plain_id = d["physicalId"].as_str().expect("physicalId").to_string();
    assert_eq!(plain_id, format!("{:016x}", CollectionId::derive("shop", "orders").0));
    assert_eq!(plain_id.len(), 16);
    assert!(
        plain_id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "lowercase hex: {plain_id}"
    );

    let stage = "orders.__stg.rv1";
    let now_ms = kimmy_storage::physical_now_ms();
    let s = st
        .engine
        .create_stage("shop", stage, orders.merge_policy, Hlc::new(now_ms + 600_000, 0))
        .unwrap();
    st.engine.insert(&s, doc! { "_id": "s1" }).unwrap();
    let created = creation_stamp(&st.engine, "shop", stage);
    apply_entries(&st.engine, &[bind_entry(&st.engine, "shop", "orders", stage, created)]);
    assert_eq!(st.engine.resolve("shop", "orders").unwrap().physical, stage, "premise: bound");
    let (status, d) = get_json(&st, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(d["collection"], "orders", "a served stage: {d}");
    assert_eq!(d["physicalId"], format!("{:016x}", CollectionId::derive("shop", stage).0));
    assert_ne!(d["physicalId"], plain_id.as_str(), "a swap changes the id");
    assert!(
        d.get("unboundStages").is_none(),
        "the served stage is bound, so it is not listed: {d}"
    );
    let (_, page) = get_text(&st, "/metrics").await;
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stages"), 0, "and not counted");

    assert!(st.engine.drop_collection("shop", "orders").unwrap(), "premise: a logical drop");
    st.engine.create_collection("shop", "orders").unwrap();
    let phys = st.engine.resolve("shop", "orders").unwrap().physical;
    assert!(kimmy_core::swap::is_recreation_name(&phys), "premise: a recreation, got {phys}");
    let (status, d) = get_json(&st, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(d["collection"], "orders", "a recreation: {d}");
    assert_eq!(d["physicalId"], format!("{:016x}", CollectionId::derive("shop", &phys).0));
    assert_ne!(d["physicalId"], plain_id.as_str(), "a recreation changes the id");
}

/// Two members that serve the same physical report the same id.
#[tokio::test]
async fn two_members_serving_the_same_physical_report_the_same_id() {
    let (dir_a, dir_b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (a, b) = (state_for(&dir_a), state_for(&dir_b));
    let orders = a.engine.create_collection("shop", "orders").unwrap();
    let now_ms = kimmy_storage::physical_now_ms();
    a.engine
        .create_stage(
            "shop",
            "orders.__stg.rv9",
            orders.merge_policy,
            Hlc::new(now_ms + 600_000, 0),
        )
        .unwrap();
    let created = creation_stamp(&a.engine, "shop", "orders.__stg.rv9");
    let bind = bind_entry(&a.engine, "shop", "orders", "orders.__stg.rv9", created);
    apply_entries(&a.engine, &[bind]);
    apply_entries(&b.engine, &all_oplog(&a.engine));
    let (_, da) = get_json(&a, "/v1/db/shop/coll/orders/describe").await;
    let (_, db) = get_json(&b, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(da["physicalId"], db["physicalId"]);
}

/// The age gauge is measured from the stage's deadline: a stage within its deadline reads 0, however long it has existed.
#[tokio::test]
async fn the_age_gauge_reads_zero_for_a_stage_within_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let st = state_for(&dir);
    let orders = st.engine.create_collection("shop", "orders").unwrap();
    let now_ms = kimmy_storage::physical_now_ms();
    st.engine
        .create_stage(
            "shop",
            "orders.__stg.rv2",
            orders.merge_policy,
            Hlc::new(now_ms + 600_000, 0),
        )
        .unwrap();
    let (_, page) = get_text(&st, "/metrics").await;
    assert_eq!(gauge_value(&page, "kimmy_out_unbound_stages"), 1);
    assert_eq!(gauge_value(&page, "kimmy_out_oldest_unbound_stage_age_seconds"), 0);
    let (_, d) = get_json(&st, "/v1/db/shop/coll/orders/describe").await;
    assert_eq!(d["unboundStages"][0]["agePastDeadlineSeconds"], 0, "{d}");
}
