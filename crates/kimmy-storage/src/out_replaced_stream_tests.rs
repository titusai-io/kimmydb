//! Who is told of a write a replacing `$out` made late (ADR-272, decision 8): the stream of the whole node, of the database and of the
//! collection the name serves. By the time the member tells it, the identity the write was addressed to is buried and the register has no
//! answer for it, so the observation is the stream's by the names it carries.

use bson::doc;
use kimmy_core::{DocId, OpKind};

use crate::gone_arm_guard_tests::{flipped, identity, stage_id, window, world, write_to};
use crate::{ChangeEvent, Engine, WatchOptions, WatchScope};

const DB: &str = "app";

/// What `scope`'s stream tells of what follows its opening: the late write to `app.orders` and then a marker write to a collection
/// of every scope's reach, read up to the marker.
async fn told(scope: WatchScope, other_database: bool) -> Vec<OpKind> {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let marker =
        m.create_collection(if other_database { "elsewhere" } else { DB }, "marker").unwrap();
    let mut stream = m.watch(scope, WatchOptions::default()).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    m.insert(&marker, doc! { "_id": 1 }).unwrap();
    read_to(&mut stream, &m, marker.id).await
}

async fn read_to(
    stream: &mut crate::ChangeStream,
    engine: &Engine,
    marker: kimmy_core::CollectionId,
) -> Vec<OpKind> {
    let mut seen = Vec::new();
    for _ in 0..50 {
        let next = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(engine))
            .await
            .expect("the stream delivers");
        let Some(ChangeEvent::Change { entry, .. }) = next else { break };
        if entry.collection == marker {
            break;
        }
        seen.push(entry.kind);
    }
    seen
}

#[tokio::test]
async fn a_cluster_stream_is_told_of_a_late_write_to_a_name_the_swap_buried() {
    assert_eq!(told(WatchScope::Cluster, false).await, vec![OpKind::OutReplaced]);
}

#[tokio::test]
async fn a_database_stream_is_told_of_it_though_the_identity_is_buried() {
    assert_eq!(told(WatchScope::Database(DB.into()), false).await, vec![OpKind::OutReplaced]);
}

#[tokio::test]
async fn a_stream_of_another_database_is_not_told() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let marker = m.create_collection("elsewhere", "marker").unwrap();
    let mut stream =
        m.watch(WatchScope::Database("elsewhere".into()), WatchOptions::default()).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    m.insert(&marker, doc! { "_id": 1 }).unwrap();
    assert_eq!(read_to(&mut stream, &m, marker.id).await, Vec::<OpKind>::new());
}

#[tokio::test]
async fn the_stream_of_the_collection_the_name_now_serves_is_told() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let marker = m.create_collection(DB, "marker").unwrap();
    let mut stream = m.watch(WatchScope::Collection(stage_id()), WatchOptions::default()).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    // the stream's own collection is quiet: a write of it ends the read
    let served = m.resolve(DB, "orders").unwrap().meta;
    m.insert(&served, doc! { "_id": 9 }).unwrap();
    let mut kinds = Vec::new();
    for _ in 0..3 {
        let next = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&m))
            .await
            .expect("the stream delivers");
        let Some(ChangeEvent::Change { entry, .. }) = next else { break };
        kinds.push((entry.kind, entry.doc_id.clone()));
        if entry.kind.is_document() {
            break;
        }
    }
    let _ = marker;
    assert_eq!(
        kinds,
        vec![(OpKind::OutReplaced, Some(DocId::Int64(1))), (OpKind::Insert, Some(DocId::Int64(9)))]
    );
}

#[tokio::test]
async fn the_stream_of_an_unrelated_collection_is_not_told() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let other = m.create_collection(DB, "other").unwrap();
    let mut stream = m.watch(WatchScope::Collection(other.id), WatchOptions::default()).unwrap();
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    m.insert(&other, doc! { "_id": 2 }).unwrap();
    let next = tokio::time::timeout(std::time::Duration::from_secs(5), stream.next(&m))
        .await
        .expect("the stream delivers");
    let Some(ChangeEvent::Change { entry, .. }) = next else { panic!("an event") };
    assert_eq!(entry.kind, OpKind::Insert, "the first event is its own collection's write");
}

/// A consumer that reads the log for webhooks is handed the observation, the one local observation it is: a violation entry's
/// observation is still not.
#[tokio::test]
async fn the_log_a_webhook_reads_holds_the_observation_and_the_one_a_peer_reads_does_not() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let late = write_to(&w, identity(), bind.stamp.hlc.wall_ms + 5);
    window(&m, std::slice::from_ref(&late));
    let kinds = |entries: Vec<kimmy_core::OplogEntry>| -> Vec<OpKind> {
        entries.into_iter().map(|e| e.kind).filter(|k| *k == OpKind::OutReplaced).collect()
    };
    let delivered = m
        .entries_for_delivery(kimmy_core::Hlc::ZERO, 10_000, crate::WalkScope::Background)
        .unwrap()
        .entries;
    assert_eq!(kinds(delivered), vec![OpKind::OutReplaced]);
    let served = m
        .entries_for_peer(kimmy_core::Hlc::ZERO, 10_000, crate::WalkScope::Background)
        .unwrap()
        .entries;
    assert!(kinds(served).is_empty(), "a peer is never served this member's own observation");
}

/// An observation whose body does not decode names nothing, so it is no stream's, whatever the stream's scope.
#[tokio::test]
async fn an_observation_that_names_nothing_is_no_streams() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let observation = |body: Option<Vec<u8>>| kimmy_core::OplogEntry {
        stamp: bind.stamp,
        kind: OpKind::OutReplaced,
        collection: identity(),
        doc_id: Some(DocId::Int64(1)),
        body,
        meta: None,
    };
    for scope in
        [WatchScope::Cluster, WatchScope::Database(DB.into()), WatchScope::Collection(stage_id())]
    {
        let mut stream = m.watch(scope.clone(), WatchOptions::default()).unwrap();
        for body in [None, Some(vec![1, 2, 3])] {
            assert!(
                !stream.out_replaced_in_scope(&m, &observation(body.clone())).unwrap(),
                "{scope:?} takes an observation whose body is {body:?}"
            );
        }
    }
}

/// A collection stream is told by the database and the name together: a collection of the same name in another database, and another
/// name in the same database, are not the name the write was addressed to.
#[tokio::test]
async fn a_collection_stream_is_told_only_for_the_database_and_the_name_it_serves() {
    let w = world();
    let (m, _d, bind) = flipped(&w);
    let namesake = m.create_collection("elsewhere", "orders").unwrap();
    let neighbour = m.create_collection(DB, "other").unwrap();
    let loss = kimmy_core::OutLoss {
        db: DB.into(),
        name: "orders".into(),
        physical: identity(),
        loser: bind.stamp,
        image: None,
        cut: false,
        cell: None,
    };
    let observation = kimmy_core::OplogEntry {
        stamp: bind.stamp,
        kind: OpKind::OutReplaced,
        collection: identity(),
        doc_id: Some(DocId::Int64(1)),
        body: Some(bson::serialize_to_vec(&loss).unwrap()),
        meta: None,
    };
    let told_to = |id: kimmy_core::CollectionId| {
        let mut stream = m.watch(WatchScope::Collection(id), WatchOptions::default()).unwrap();
        stream.out_replaced_in_scope(&m, &observation).unwrap()
    };
    assert!(told_to(stage_id()), "premise: the collection the name is served from is told");
    assert!(!told_to(namesake.id), "the same name in another database is not");
    assert!(!told_to(neighbour.id), "another name of the same database is not");
}

#[test]
fn a_consumer_is_handed_what_was_written_and_the_one_observation_of_a_late_write() {
    for kind in [OpKind::Insert, OpKind::Replace, OpKind::Delete, OpKind::OutReplaced] {
        assert!(crate::is_delivered_to_consumers(kind), "{kind:?} is delivered");
    }
    for kind in [OpKind::UniqueViolation, OpKind::UnkeyedDocument, OpKind::CollectionReplaced] {
        assert!(
            !crate::is_delivered_to_consumers(kind),
            "{kind:?} is this member's own and is not delivered"
        );
    }
}

/// The name a collection stream is told `outReplaced` events of is the one its collection was made for: a stage's and a recreation's
/// physical name give the logical name, and a vector shadow, which no lost write is addressed to, gives none.
#[test]
fn a_collection_stream_is_told_by_the_name_its_collection_was_made_for_and_a_vector_shadow_by_none()
{
    let named = |name: &str| crate::watch::told_name_of(DB.into(), name);
    assert_eq!(named("orders"), Some((DB.into(), "orders".into())));
    assert_eq!(named("orders.__stg.0a1b"), Some((DB.into(), "orders".into())));
    assert_eq!(named("orders.__rc.0a1b"), Some((DB.into(), "orders".into())));
    assert_eq!(named("orders.__vectors"), None);
    assert_eq!(named("orders.__stg.0a1b.__vectors"), None);
}
