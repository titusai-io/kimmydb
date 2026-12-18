//! `collectionReplaced` observations on database and cluster change streams (ADR-272, decision 10).
//!
//! When a replacing `$out` binding takes effect and becomes visible on this member, the member
//! appends a member-local `OpKind::CollectionReplaced` observation in the settle transaction and
//! publishes it on commit. Database and cluster streams deliver it once per flip (and never on
//! collection streams, webhooks, or replication). Every test uses a post-flip sentinel write so
//! counts cannot be satisfied by a silent stream.

use std::time::Duration;

use bson::doc;
use kimmy_core::{
    CollectionBind, CollectionId, CollectionReplacedDetail, DocId, Hlc, MergePolicy, OpKind,
    OplogEntry, Stamp, VersionVector,
};

use crate::gone_arm_guard_tests::{engine, everything, window};
use crate::{
    ChangeEvent, ChangeStream, Engine, SnapshotProgress, WalkScope, WatchOptions, WatchScope,
    physical_now_ms,
};

const DB: &str = "app";
const FIRST: &str = "orders.__stg.cr1";
const SECOND: &str = "orders.__stg.cr2";

fn later() {
    std::thread::sleep(Duration::from_millis(3));
}

fn id(name: &str) -> CollectionId {
    CollectionId::derive(DB, name)
}

fn text(s: &str) -> Option<DocId> {
    Some(DocId::String(s.into()))
}

fn future() -> Hlc {
    Hlc::new(physical_now_ms() + 600_000, 0)
}

fn member_with_orders_and_other() -> (Engine, tempfile::TempDir) {
    let (m, d) = engine();
    let orders = m.create_collection(DB, "orders").unwrap();
    m.create_collection(DB, "other").unwrap();
    m.insert(&orders, doc! { "_id": "old" }).unwrap();
    (m, d)
}

fn write_to(e: &Engine, db: &str, name: &str, doc_id: &str) {
    let resolved = e.resolve(db, name).unwrap();
    e.insert(&resolved.meta, doc! { "_id": doc_id }).unwrap();
}

fn decode_detail(entry: &OplogEntry) -> CollectionReplacedDetail {
    bson::deserialize_from_slice(entry.body.as_deref().expect("body present"))
        .expect("CollectionReplacedDetail decodes")
}

/// Collect every `ChangeEvent::Change` up to the document write with `_id == sentinel`.
async fn entries_before(
    stream: &mut ChangeStream,
    e: &Engine,
    sentinel: &str,
) -> Vec<(OplogEntry, kimmy_core::ResumeToken)> {
    let mut seen = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), stream.next(e))
            .await
            .unwrap_or_else(|_| panic!("sentinel `{sentinel}` never arrived; saw {seen:?}"))
            .expect("stream stays open");
        match ev {
            ChangeEvent::Change { entry, token, .. } => {
                if entry.doc_id == text(sentinel) {
                    return seen;
                }
                seen.push(((*entry).clone(), token));
            }
            ChangeEvent::Invalidate { reason } => {
                panic!("stream invalidated ({reason:?}) before sentinel `{sentinel}`")
            }
        }
    }
}

fn make_peer_stage(peer: &Engine, stage: &str) -> Vec<OplogEntry> {
    peer.create_stage(DB, stage, MergePolicy::Document, future()).unwrap();
    let meta = peer.get_collection(DB, stage).unwrap();
    later();
    peer.insert(&meta, doc! { "_id": "staged" }).unwrap();
    everything(peer).into_iter().filter(|e| e.collection == id(stage)).collect()
}

fn bind_entry(peer: &Engine, stage: &str, wall_ms: u64) -> OplogEntry {
    OplogEntry {
        stamp: Stamp::new(Hlc::new(wall_ms, 0), peer.node_id(), peer.epoch()),
        kind: OpKind::BindCollection,
        collection: id("orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: stage.into(),
            })
            .unwrap(),
        ),
        meta: None,
    }
}

fn next_wall_above(e: &Engine) -> u64 {
    let max_log = everything(e).into_iter().map(|entry| entry.stamp.hlc.wall_ms).max().unwrap_or(0);
    max_log.max(physical_now_ms()) + 5
}

#[tokio::test]
async fn live_database_stream_delivers_collection_replaced_once_for_local_and_replicated_binds() {
    // 1. Local `$out` bind.
    {
        let (m, _d) = member_with_orders_and_other();
        let mut db_stream =
            m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
        write_to(&m, DB, "orders", "pre");
        // Drain the pre-flip write while the old physical still serves `orders`.
        match tokio::time::timeout(Duration::from_secs(5), db_stream.next(&m))
            .await
            .expect("pre-flip write arrives")
            .expect("stream stays open")
        {
            ChangeEvent::Change { entry, .. } => {
                assert_eq!((entry.kind, entry.doc_id.clone()), (OpKind::Insert, text("pre")));
            }
            other => panic!("expected pre-flip insert, got {other:?}"),
        }
        later();
        let pending =
            m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
        m.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
        later();
        let bind_stamp = m.bind_out_stage(pending).expect("local bind succeeds");
        // Live stream must wake and deliver CollectionReplaced immediately on commit, before any
        // subsequent write occurs.
        let replaced = match tokio::time::timeout(Duration::from_secs(3), db_stream.next(&m))
            .await
            .expect("CollectionReplaced wakes live stream immediately on commit")
            .expect("stream stays open")
        {
            ChangeEvent::Change { entry, .. } => (*entry).clone(),
            other => panic!("expected CollectionReplaced, got {other:?}"),
        };
        assert_eq!((replaced.kind, replaced.doc_id.clone()), (OpKind::CollectionReplaced, None));
        assert_eq!(replaced.collection, id("orders"));
        assert_eq!(
            decode_detail(&replaced),
            CollectionReplacedDetail {
                db: DB.into(),
                name: "orders".into(),
                binding_stamp: bind_stamp,
            }
        );
        later();
        write_to(&m, DB, "orders", "post");
        write_to(&m, DB, "other", "s1");

        let events = entries_before(&mut db_stream, &m, "s1").await;
        let summary: Vec<(OpKind, Option<DocId>)> =
            events.iter().map(|(e, _)| (e.kind, e.doc_id.clone())).collect();
        assert_eq!(
            summary,
            vec![(OpKind::Insert, text("post"))],
            "no duplicate CollectionReplaced before post-flip writes"
        );
    }

    // 2. Replicated in-position bind.
    {
        let (m, _d) = member_with_orders_and_other();
        let (peer, _dp) = engine();
        let mut db_stream =
            m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
        write_to(&m, DB, "orders", "pre");
        later();
        let staged = make_peer_stage(&peer, FIRST);
        window(&m, &staged);
        let bind = bind_entry(&peer, FIRST, next_wall_above(&m));
        window(&m, std::slice::from_ref(&bind));
        later();
        write_to(&m, DB, "orders", "post");
        write_to(&m, DB, "other", "s1");

        let events = entries_before(&mut db_stream, &m, "s1").await;
        let replaced_events: Vec<&OplogEntry> = events
            .iter()
            .map(|(e, _)| e)
            .filter(|e| e.kind == OpKind::CollectionReplaced)
            .collect();
        assert_eq!(replaced_events.len(), 1, "exactly one CollectionReplaced: {events:?}");
        assert_eq!(
            decode_detail(replaced_events[0]),
            CollectionReplacedDetail {
                db: DB.into(),
                name: "orders".into(),
                binding_stamp: bind.stamp,
            }
        );
        assert!(
            events.iter().any(|(e, _)| e.kind == OpKind::Insert && e.doc_id == text("post")),
            "post-flip sentinel delivered after CollectionReplaced: {events:?}"
        );
    }
}

#[tokio::test]
async fn resuming_from_collection_replaced_token_does_not_repeat_it_and_delivers_sentinel() {
    let (m, _d) = member_with_orders_and_other();
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
    let pending = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    m.bind_out_stage(pending).unwrap();
    later();
    write_to(&m, DB, "orders", "after");
    write_to(&m, DB, "other", "s1");

    let events = entries_before(&mut live, &m, "s1").await;
    let (_, cr_token) = events
        .iter()
        .find(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .expect("premise: live stream delivered CollectionReplaced");

    let mut resumed = m
        .watch(
            WatchScope::Database(DB.into()),
            WatchOptions { resume_after: Some(cr_token.clone()), ..Default::default() },
        )
        .expect("resume from CollectionReplaced token succeeds");
    let after = entries_before(&mut resumed, &m, "s1").await;
    assert_eq!(
        after.iter().map(|(e, _)| (e.kind, e.doc_id.clone())).collect::<Vec<_>>(),
        vec![(OpKind::Insert, text("after"))],
        "resuming after CollectionReplaced does not repeat it and delivers the post-flip write"
    );
}

#[tokio::test]
async fn from_start_after_flip_delivers_collection_replaced_once_as_history_then_sentinel() {
    let (m, _d) = member_with_orders_and_other();
    let pending = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    let bind_stamp = m.bind_out_stage(pending).unwrap();
    later();
    write_to(&m, DB, "orders", "after");
    write_to(&m, DB, "other", "s1");

    for scope in [WatchScope::Database(DB.into()), WatchScope::Cluster] {
        let mut replay = m
            .watch(scope.clone(), WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() })
            .unwrap();
        let events = entries_before(&mut replay, &m, "s1").await;
        let cr_positions: Vec<usize> = events
            .iter()
            .enumerate()
            .filter(|(_, (e, _))| e.kind == OpKind::CollectionReplaced)
            .map(|(i, _)| i)
            .collect();
        let after_pos = events
            .iter()
            .position(|(e, _)| e.kind == OpKind::Insert && e.doc_id == text("after"))
            .expect("post-flip write delivered");
        assert_eq!(cr_positions.len(), 1, "{scope:?}: exactly one CollectionReplaced in history");
        assert!(
            cr_positions[0] < after_pos,
            "{scope:?}: CollectionReplaced precedes post-flip write"
        );
        assert_eq!(
            decode_detail(&events[cr_positions[0]].0),
            CollectionReplacedDetail {
                db: DB.into(),
                name: "orders".into(),
                binding_stamp: bind_stamp,
            }
        );
    }
}

#[tokio::test]
async fn two_flips_deliver_two_collection_replaced_events_with_distinct_binding_stamps() {
    let (m, _d) = member_with_orders_and_other();
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

    let p1 = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(p1.stage_meta(), doc! { "_id": "s1_doc" }).unwrap();
    later();
    let b1 = m.bind_out_stage(p1).unwrap();
    later();
    write_to(&m, DB, "orders", "mid");
    later();

    let p2 = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(p2.stage_meta(), doc! { "_id": "s2_doc" }).unwrap();
    later();
    let b2 = m.bind_out_stage(p2).unwrap();
    assert_ne!(b1, b2, "premise: distinct binding stamps");
    later();
    write_to(&m, DB, "orders", "after");
    write_to(&m, DB, "other", "done");

    let events = entries_before(&mut live, &m, "done").await;
    let stamps: Vec<Stamp> = events
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e).binding_stamp)
        .collect();
    assert_eq!(stamps, vec![b1, b2], "two flips deliver two CollectionReplaced events in order");
    assert!(events.iter().any(|(e, _)| e.doc_id == text("after")), "post-flip write delivered");

    // Replay from start also delivers both events followed by the post-flip write.
    let mut replay = m
        .watch(
            WatchScope::Database(DB.into()),
            WatchOptions { start_at: Some(Hlc::ZERO), ..Default::default() },
        )
        .unwrap();
    let hist = entries_before(&mut replay, &m, "done").await;
    let hist_stamps: Vec<Stamp> = hist
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e).binding_stamp)
        .collect();
    assert_eq!(hist_stamps, vec![b1, b2], "replay delivers both CollectionReplaced events");
}

#[tokio::test]
async fn parked_binding_emits_nothing_while_parked_and_emits_once_when_released() {
    let (m, _d) = member_with_orders_and_other();
    let (peer, _dp) = engine();
    let staged = make_peer_stage(&peer, FIRST);
    window(&m, &staged);
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

    // Deliver the binding ahead of position (`apply_batch` -> `RegisterMode::Park`).
    let bind = bind_entry(&peer, FIRST, next_wall_above(&m));
    m.apply_batch(std::slice::from_ref(&bind)).expect("binding parks");
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        "orders",
        "premise: binding is parked and not yet visible"
    );
    write_to(&m, DB, "other", "s_parked");
    let while_parked = entries_before(&mut live, &m, "s_parked").await;
    assert!(
        while_parked.iter().all(|(e, _)| e.kind != OpKind::CollectionReplaced),
        "no CollectionReplaced while binding is parked: {while_parked:?}"
    );

    // Release the parked binding via a contiguous window.
    window(&m, std::slice::from_ref(&bind));
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        FIRST,
        "premise: released binding is now visible"
    );
    later();
    write_to(&m, DB, "orders", "post");
    write_to(&m, DB, "other", "s_released");

    let after_release = entries_before(&mut live, &m, "s_released").await;
    let crs: Vec<CollectionReplacedDetail> = after_release
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e))
        .collect();
    assert_eq!(
        crs,
        vec![CollectionReplacedDetail {
            db: DB.into(),
            name: "orders".into(),
            binding_stamp: bind.stamp,
        }],
        "released parked binding emits CollectionReplaced exactly once"
    );
    assert!(
        after_release.iter().any(|(e, _)| e.kind == OpKind::Insert && e.doc_id == text("post")),
        "post-flip sentinel delivered"
    );

    // Also verify release via version-vector grant (where no peer-window entry is published):
    // the live stream must wake immediately from `collection_replaced_written` alone.
    {
        let (m, _d) = member_with_orders_and_other();
        let (peer, _dp) = engine();
        let staged = make_peer_stage(&peer, SECOND);
        window(&m, &staged);
        let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
        let bind = bind_entry(&peer, SECOND, next_wall_above(&m));
        m.apply_batch(std::slice::from_ref(&bind)).expect("binding parks");
        let mut vv = VersionVector::default();
        vv.observe(bind.stamp);
        m.absorb_version_vector(&vv).expect("grant releases parked binding");
        let ev = tokio::time::timeout(Duration::from_secs(2), live.next(&m))
            .await
            .expect("grant release wakes live stream immediately without any later write")
            .expect("stream stays open");
        match ev {
            ChangeEvent::Change { entry, .. } => {
                assert_eq!(entry.kind, OpKind::CollectionReplaced);
                assert_eq!(decode_detail(&entry).binding_stamp, bind.stamp);
            }
            other => panic!("expected CollectionReplaced, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn abandoned_or_superseded_parked_binding_and_losing_binding_emit_nothing() {
    // 1. Parked binding whose stage is abandoned before release emits nothing.
    {
        let (m, _d) = member_with_orders_and_other();
        let (peer, _dp) = engine();
        let staged = make_peer_stage(&peer, FIRST);
        window(&m, &staged);
        let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

        let bind = bind_entry(&peer, FIRST, next_wall_above(&m) + 1_000);
        m.apply_batch(std::slice::from_ref(&bind)).expect("binding parks");

        // Peer abandons the stage at a lower stamp and delivers the abandon in position.
        assert!(peer.abandon_stage_of_this_origin(DB, FIRST, &|| true).unwrap());
        let abandon: Vec<OplogEntry> =
            everything(&peer).into_iter().filter(|e| e.kind == OpKind::AbandonStage).collect();
        window(&m, &abandon);
        // Release the parked binding via grant: stage is already abandoned, so it never takes effect.
        let mut vv = VersionVector::default();
        vv.observe(bind.stamp);
        m.absorb_version_vector(&vv).unwrap();
        assert_eq!(
            m.resolve(DB, "orders").unwrap().physical,
            "orders",
            "premise: identity still stands"
        );
        write_to(&m, DB, "other", "s1");
        let events = entries_before(&mut live, &m, "s1").await;
        assert!(
            events.iter().all(|(e, _)| e.kind != OpKind::CollectionReplaced),
            "abandoned parked binding emits no CollectionReplaced: {events:?}"
        );
    }

    // 2. Losing binding arriving below a newer visible binding emits nothing.
    {
        let (m, _d) = member_with_orders_and_other();
        let (p1, _dp1) = engine();
        let (p2, _dp2) = engine();
        window(&m, &make_peer_stage(&p1, FIRST));
        window(&m, &make_peer_stage(&p2, SECOND));
        let base = next_wall_above(&m);
        let bind_low = bind_entry(&p1, FIRST, base + 10);
        let bind_high = bind_entry(&p2, SECOND, base + 50);

        // Apply the newer binding first (takes effect and becomes visible).
        window(&m, std::slice::from_ref(&bind_high));
        assert_eq!(m.resolve(DB, "orders").unwrap().physical, SECOND);

        let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
        // Now the older losing binding arrives in position.
        window(&m, std::slice::from_ref(&bind_low));
        assert_eq!(
            m.resolve(DB, "orders").unwrap().physical,
            SECOND,
            "premise: newer binding still wins"
        );
        write_to(&m, DB, "other", "s2");
        let events = entries_before(&mut live, &m, "s2").await;
        assert!(
            events.iter().all(|(e, _)| e.kind != OpKind::CollectionReplaced),
            "losing binding below newer visible binding emits no CollectionReplaced: {events:?}"
        );
    }
}

#[tokio::test]
async fn snapshot_join_emits_no_collection_replaced() {
    let (src, _ds) = member_with_orders_and_other();
    let pending = src.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    src.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    src.bind_out_stage(pending).unwrap();
    assert_eq!(src.out_swaps(), 1, "premise: source counted its live swap");

    let (joiner, _dj) = engine();
    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = src.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        joiner.apply_snapshot_page(src.node_id(), &mut progress, &page).unwrap();
    }
    assert_eq!(joiner.out_swaps(), 0, "premise: snapshot join counts no live swap");
    let cr_in_log: Vec<OplogEntry> = joiner
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::CollectionReplaced)
        .collect();
    assert!(cr_in_log.is_empty(), "snapshot join writes no CollectionReplaced: {cr_in_log:?}");
}

#[tokio::test]
async fn scope_isolation_cluster_receives_other_db_and_collection_streams_do_not() {
    let (m, _d) = member_with_orders_and_other();
    let other_db_coll = m.create_collection("other_db", "items").unwrap();

    let mut cluster = m.watch(WatchScope::Cluster, WatchOptions::default()).unwrap();
    let mut other_db =
        m.watch(WatchScope::Database("other_db".into()), WatchOptions::default()).unwrap();
    let mut coll = m.watch(WatchScope::Collection(id("orders")), WatchOptions::default()).unwrap();

    let pending = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    let bind_stamp = m.bind_out_stage(pending).unwrap();
    later();
    write_to(&m, DB, "orders", "post");
    write_to(&m, DB, "other", "s_cluster");
    m.insert(&other_db_coll, doc! { "_id": "s_other_db" }).unwrap();

    // Cluster stream delivers CollectionReplaced and continues to post-flip write.
    let cluster_events = entries_before(&mut cluster, &m, "s_cluster").await;
    let crs: Vec<CollectionReplacedDetail> = cluster_events
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e))
        .collect();
    assert_eq!(
        crs,
        vec![CollectionReplacedDetail {
            db: DB.into(),
            name: "orders".into(),
            binding_stamp: bind_stamp,
        }]
    );
    assert!(
        cluster_events.iter().any(|(e, _)| e.kind == OpKind::Insert && e.doc_id == text("post")),
        "cluster stream continues to post-flip write"
    );

    // Other database stream receives nothing before its sentinel.
    let other_events = entries_before(&mut other_db, &m, "s_other_db").await;
    assert!(other_events.is_empty(), "other_db must not see app.orders flip: {other_events:?}");

    // Collection stream ends with Invalidate { reason: CollectionReplaced } and never receives
    // OpKind::CollectionReplaced.
    let mut coll_kinds = Vec::new();
    let ended = loop {
        match tokio::time::timeout(Duration::from_secs(3), coll.next(&m)).await {
            Err(_) | Ok(None) => break None,
            Ok(Some(ChangeEvent::Change { entry, .. })) => coll_kinds.push(entry.kind),
            Ok(Some(ChangeEvent::Invalidate { reason })) => break Some(reason),
        }
    };
    assert_eq!(ended, Some(crate::InvalidateReason::CollectionReplaced));
    assert!(
        !coll_kinds.contains(&OpKind::CollectionReplaced),
        "collection stream must never deliver non-terminal CollectionReplaced: {coll_kinds:?}"
    );
}

#[test]
fn peer_and_webhook_scans_never_include_collection_replaced_and_bad_body_is_ignored() {
    let (m, _d) = member_with_orders_and_other();
    let pending = m.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    m.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    let bind_stamp = m.bind_out_stage(pending).unwrap();

    let all = m.read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background).unwrap();
    assert_eq!(
        all.iter().filter(|e| e.kind == OpKind::CollectionReplaced).count(),
        1,
        "premise: CollectionReplaced is recorded in the local oplog"
    );
    let for_peer = m.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries;
    assert!(
        for_peer.iter().all(|e| e.kind != OpKind::CollectionReplaced),
        "CollectionReplaced must never replicate to peers"
    );
    let for_webhooks =
        m.entries_for_delivery(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries;
    assert!(
        for_webhooks.iter().all(|e| e.kind != OpKind::CollectionReplaced),
        "CollectionReplaced must never be delivered to webhooks"
    );

    // Malformed / missing body is rejected on every scope.
    for scope in
        [WatchScope::Cluster, WatchScope::Database(DB.into()), WatchScope::Collection(id("orders"))]
    {
        let stream = m.watch(scope.clone(), WatchOptions::default()).unwrap();
        for body in [None, Some(vec![1, 2, 3])] {
            let bad = OplogEntry {
                stamp: bind_stamp,
                kind: OpKind::CollectionReplaced,
                collection: id("orders"),
                doc_id: None,
                body: body.clone(),
                meta: None,
            };
            assert!(
                !stream.collection_replaced_in_scope(&bad).unwrap(),
                "{scope:?} must reject malformed CollectionReplaced body {body:?}"
            );
        }
    }
}

#[tokio::test]
async fn two_parked_bindings_with_history_duplicate_released_together_emit_for_visible() {
    let (m, _d) = member_with_orders_and_other();
    let (p1, _dp1) = engine();
    let (p2, _dp2) = engine();
    let staged1 = make_peer_stage(&p1, FIRST);
    let staged2 = make_peer_stage(&p2, SECOND);
    window(&m, &staged1);
    window(&m, &staged2);
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

    let base = next_wall_above(&m);
    // Park a later duplicate binding of FIRST and a binding of SECOND ahead of position, then
    // deliver the earlier binding of FIRST in position so both parked bindings wait for the grant.
    let bind1_early = bind_entry(&p1, FIRST, base + 5);
    let bind2 = bind_entry(&p2, SECOND, base + 10);
    let bind1_dup = bind_entry(&p1, FIRST, base + 20);
    m.apply_batch(std::slice::from_ref(&bind1_dup)).expect("dup parks");
    m.apply_batch(std::slice::from_ref(&bind2)).expect("bind2 parks");
    window(&m, std::slice::from_ref(&bind1_early));
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, FIRST);
    assert_eq!(m.out_swaps(), 1);

    match tokio::time::timeout(Duration::from_secs(2), live.next(&m)).await.unwrap().unwrap() {
        ChangeEvent::Change { entry, .. } => {
            assert_eq!(entry.kind, OpKind::CollectionReplaced);
            assert_eq!(decode_detail(&entry).binding_stamp, bind1_early.stamp);
        }
        other => panic!("expected first CollectionReplaced, got {other:?}"),
    }

    // Release both bind2 (becomes visible) and bind1_dup (history) in one grant transaction.
    let mut vv = VersionVector::default();
    vv.observe(bind2.stamp);
    vv.observe(bind1_dup.stamp);
    m.absorb_version_vector(&vv).expect("grant releases both");
    assert_eq!(
        m.resolve(DB, "orders").unwrap().physical,
        SECOND,
        "premise: SECOND became visible via bind2"
    );

    write_to(&m, DB, "other", "s_done");
    let events = entries_before(&mut live, &m, "s_done").await;
    let crs: Vec<CollectionReplacedDetail> = events
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e))
        .collect();
    assert_eq!(
        crs,
        vec![CollectionReplacedDetail {
            db: DB.into(),
            name: "orders".into(),
            binding_stamp: bind2.stamp,
        }],
        "bind2 became visible and must emit CollectionReplaced; out_swaps={}",
        m.out_swaps()
    );
    assert_eq!(m.out_swaps(), 2, "bind2 became visible and must count a swap");
}

#[tokio::test]
async fn two_distinct_parked_stages_released_together_emit_collection_replaced_for_visible() {
    let (m, _d) = member_with_orders_and_other();
    let (p1, _dp1) = engine();
    let (p2, _dp2) = engine();
    let staged1 = make_peer_stage(&p1, FIRST);
    let staged2 = make_peer_stage(&p2, SECOND);
    window(&m, &staged1);
    window(&m, &staged2);
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

    let base = next_wall_above(&m);
    let bind1 = bind_entry(&p1, FIRST, base + 20);
    let bind2 = bind_entry(&p2, SECOND, base + 10);
    m.apply_batch(std::slice::from_ref(&bind1)).expect("bind1 parks");
    m.apply_batch(std::slice::from_ref(&bind2)).expect("bind2 parks");

    let abandon1 = OplogEntry {
        stamp: Stamp::new(Hlc::new(base + 15, 0), p1.node_id(), p1.epoch()),
        kind: OpKind::AbandonStage,
        collection: id(FIRST),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&kimmy_core::StageAbandon {
                db: DB.into(),
                physical: FIRST.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    window(&m, std::slice::from_ref(&abandon1));

    // Grant releases both bind2 (visible) and bind1 (history above abandon1) in one transaction.
    let mut vv = VersionVector::default();
    vv.observe(bind2.stamp);
    vv.observe(bind1.stamp);
    m.absorb_version_vector(&vv).expect("grant releases both");
    assert_eq!(m.resolve(DB, "orders").unwrap().physical, SECOND, "premise: SECOND is visible");

    write_to(&m, DB, "other", "s_distinct");
    let events = entries_before(&mut live, &m, "s_distinct").await;
    let crs: Vec<CollectionReplacedDetail> = events
        .iter()
        .filter(|(e, _)| e.kind == OpKind::CollectionReplaced)
        .map(|(e, _)| decode_detail(e))
        .collect();
    assert_eq!(
        crs,
        vec![CollectionReplacedDetail {
            db: DB.into(),
            name: "orders".into(),
            binding_stamp: bind2.stamp,
        }],
        "bind2 became visible and must emit CollectionReplaced; out_swaps={}",
        m.out_swaps()
    );
    assert_eq!(m.out_swaps(), 1, "bind2 became visible and must count 1 swap");
}

#[tokio::test]
async fn snapshot_join_with_prior_parked_binding_emits_no_collection_replaced() {
    let (src, _ds) = member_with_orders_and_other();
    let (joiner, _dj) = engine();
    let _ = joiner.create_collection(DB, "orders").unwrap();
    let _ = joiner.create_collection(DB, "other").unwrap();

    let pending = src.begin_out_stage(DB, "orders", MergePolicy::Document, future(), true).unwrap();
    src.insert(pending.stage_meta(), doc! { "_id": "staged" }).unwrap();
    later();
    let bind_stamp = src.bind_out_stage(pending).unwrap();

    // Joiner receives the stage entries and parks the bind ahead of position before snapshot join.
    let src_entries = everything(&src);
    let stage_entries: Vec<_> = src_entries
        .iter()
        .filter(|e| e.collection == id(&src.resolve(DB, "orders").unwrap().physical))
        .cloned()
        .collect();
    let bind_entry = src_entries
        .iter()
        .find(|e| e.kind == OpKind::BindCollection && e.stamp == bind_stamp)
        .cloned()
        .unwrap();
    joiner.apply_batch(&stage_entries).unwrap();
    joiner.apply_batch(std::slice::from_ref(&bind_entry)).unwrap();

    let mut progress = SnapshotProgress::whole_database();
    while !progress.is_complete() {
        let page = src.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        joiner.apply_snapshot_page(src.node_id(), &mut progress, &page).unwrap();
    }
    assert_eq!(joiner.out_swaps(), 0, "snapshot join must count no live swap");
    let cr_in_log: Vec<OplogEntry> = joiner
        .read_oplog_from(Hlc::ZERO, 10_000, WalkScope::Background)
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == OpKind::CollectionReplaced)
        .collect();
    assert!(cr_in_log.is_empty(), "snapshot join must write no CollectionReplaced: {cr_in_log:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_parked_stream_wakes_immediately_on_grant_release() {
    let (m, _d) = member_with_orders_and_other();
    let m = std::sync::Arc::new(m);
    let (peer, _dp) = engine();
    let staged = make_peer_stage(&peer, FIRST);
    window(&m, &staged);
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();
    let bind = bind_entry(&peer, FIRST, next_wall_above(&m));
    m.apply_batch(std::slice::from_ref(&bind)).expect("binding parks");

    let m_reader = std::sync::Arc::clone(&m);
    let waiter = tokio::spawn(async move {
        tokio::time::timeout(Duration::from_secs(2), live.next(&m_reader)).await
    });
    // Let the spawned task enter `rx.recv().await` before releasing.
    tokio::time::sleep(Duration::from_millis(60)).await;

    let mut vv = VersionVector::default();
    vv.observe(bind.stamp);
    m.absorb_version_vector(&vv).expect("grant releases parked binding");

    let ev = waiter
        .await
        .expect("task joins")
        .expect("stream must wake immediately without any subsequent write")
        .expect("stream stays open");
    match ev {
        ChangeEvent::Change { entry, .. } => {
            assert_eq!(entry.kind, OpKind::CollectionReplaced);
            assert_eq!(decode_detail(&entry).binding_stamp, bind.stamp);
        }
        other => panic!("expected CollectionReplaced, got {other:?}"),
    }
}

#[tokio::test]
async fn aborted_write_txn_publishes_no_collection_replaced_and_corrupt_body_skips() {
    let (m, _d) = member_with_orders_and_other();
    let mut live = m.watch(WatchScope::Database(DB.into()), WatchOptions::default()).unwrap();

    // Abort a WriteTxn after noting a CollectionReplaced.
    let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
    let bogus = OplogEntry {
        stamp: m.next_stamp(),
        kind: OpKind::CollectionReplaced,
        collection: id("orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionReplacedDetail {
                db: DB.into(),
                name: "orders".into(),
                binding_stamp: m.next_stamp(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    crate::engine::append_oplog(&txn, &bogus).unwrap();
    txn.note_collection_replaced(bogus.clone());
    txn.abort().unwrap();

    // Append a corrupt CollectionReplaced body via committed WriteTxn and verify the live stream
    // skips it without panicking or stopping, then delivers a sentinel.
    let txn = m.begin_write(crate::WriterHolder::Ddl).unwrap();
    let corrupt_cr = OplogEntry {
        stamp: m.next_stamp(),
        kind: OpKind::CollectionReplaced,
        collection: id("orders"),
        doc_id: None,
        body: Some(vec![0xff, 0x00, 0x01]),
        meta: None,
    };
    crate::engine::append_oplog(&txn, &corrupt_cr).unwrap();
    txn.note_collection_replaced(corrupt_cr);
    txn.commit().unwrap();

    later();
    write_to(&m, DB, "orders", "after_bad");
    write_to(&m, DB, "other", "s_bad");

    let events = entries_before(&mut live, &m, "s_bad").await;
    assert_eq!(
        events.iter().map(|(e, _)| (e.kind, e.doc_id.clone())).collect::<Vec<_>>(),
        vec![(OpKind::Insert, text("after_bad"))],
        "aborted tx published nothing and corrupt CollectionReplaced was safely skipped"
    );
}

#[test]
fn own_origin_bind_window_preserves_bind_entry_and_stamps_observation_above_binding() {
    // Own-origin replay whose BindCollection stamp equals what `next_stamp()` would hand out next
    // must never have its oplog row overwritten by the member-local CollectionReplaced observation,
    // and the observation must sort strictly above the binding stamp even when the binding sits
    // ahead of physical time.
    let (m, _d) = member_with_orders_and_other();
    m.create_stage(DB, FIRST, MergePolicy::Document, future()).unwrap();

    // Advance the clock ahead of wall time so `next_stamp()` deterministically yields `base.successor()`.
    let base = Hlc::new(physical_now_ms() + 2_000, 0);
    m.advance_clock_past(&Stamp::new(base, m.node_id(), m.epoch()));
    let exact_next = Stamp::new(base.successor(), m.node_id(), m.epoch());
    let bind1 = OplogEntry {
        stamp: exact_next,
        kind: OpKind::BindCollection,
        collection: id("orders"),
        doc_id: None,
        body: Some(
            bson::serialize_to_vec(&CollectionBind {
                db: DB.into(),
                name: "orders".into(),
                physical: FIRST.into(),
            })
            .unwrap(),
        ),
        meta: None,
    };
    window(&m, std::slice::from_ref(&bind1));

    let peer_entries = everything(&m);
    assert!(
        peer_entries.iter().any(|e| e.kind == OpKind::BindCollection && e.stamp == bind1.stamp),
        "BindCollection at exact_next must survive in OPLOG and remain shippable to peers"
    );
    let arrival = m.read_arrival_from(0, 1000).unwrap();
    let cr1 = arrival
        .iter()
        .find(|e| {
            e.kind == OpKind::CollectionReplaced && decode_detail(e).binding_stamp == bind1.stamp
        })
        .expect("CollectionReplaced emitted for bind1");
    assert!(
        cr1.stamp > bind1.stamp,
        "CollectionReplaced stamp {:?} must sort strictly above binding stamp {:?}",
        cr1.stamp,
        bind1.stamp
    );

    // A remote binding ahead of physical time must also stamp CollectionReplaced strictly above the bind.
    let (peer, _dp) = engine();
    let staged2 = make_peer_stage(&peer, SECOND);
    window(&m, &staged2);
    let bind2 = bind_entry(&peer, SECOND, base.wall_ms + 1_000);
    window(&m, std::slice::from_ref(&bind2));
    let arrival2 = m.read_arrival_from(0, 1000).unwrap();
    let cr2 = arrival2
        .iter()
        .find(|e| {
            e.kind == OpKind::CollectionReplaced && decode_detail(e).binding_stamp == bind2.stamp
        })
        .expect("CollectionReplaced emitted for bind2");
    assert!(
        cr2.stamp > bind2.stamp,
        "CollectionReplaced stamp {:?} must sort strictly above remote binding stamp {:?}",
        cr2.stamp,
        bind2.stamp
    );
}
