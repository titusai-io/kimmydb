//! Unit ST, row FS-1 (ST plan, draft 13b, 4.3): the tester's probe of what a change stream hands a consumer on a
//! `field` collection after two concurrent writes (unitSW/evidence/fieldStream/probe-field-stream.patch, 06b3d903),
//! CHANGED as the plan says: its consumer reads the EVENT's name and document (`ChangeEvent::shown`), not the entry's.
//! Each member has one live stream over the collection. A consumer that keeps a copy of the document from the events
//! (`delete` removes it; any other event with a document sets it) should end holding what its member holds. Members
//! replicate with the transport's own `sync_once`, on command: both writes are made before either member takes the
//! other's. Claims are written as WHAT SHOULD HOLD. A failure at a "premise:" line says nothing about the product.

use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{DocId, MergePolicy};
use kimmy_storage::{
    ChangeEvent, ChangeStream, CollectionMeta, Engine, Shown, WatchOptions, WatchScope,
};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";

fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap()), dir)
}

async fn listen(engine: &Arc<Engine>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let tls = Arc::new(kimmy_cluster::tls::ClusterTls::new().expect("cluster TLS"));
    tokio::spawn(serve_with(
        Arc::clone(engine),
        listener,
        SECRET.to_string(),
        None,
        None,
        None,
        tls,
        None,
    ));
    addr
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn behind(to: &Engine, from: &Engine) -> bool {
    to.witnessed_vector().unwrap().behind(&from.version_vector().unwrap()).is_some()
}

/// The transport's own pull, until `to` has nothing left to take from the member at `addr`.
async fn pull(to: &Arc<Engine>, from: &Arc<Engine>, addr: std::net::SocketAddr) {
    for _ in 0..20 {
        if !behind(to, from) {
            return;
        }
        sync_once(to, addr, SECRET, None).await.expect("premise: a pull");
    }
    panic!("premise: the pull reaches the sender's tail");
}

fn coll(e: &Engine, name: &str) -> CollectionMeta {
    e.get_collection("shop", name).unwrap()
}

fn held(e: &Engine, id: &DocId) -> Option<Document> {
    e.get(&coll(e, "orders"), id).unwrap()
}

/// A write of the whole document, as a client holding it would send it back with one field changed.
fn set(e: &Engine, id: &DocId, field: &str, value: &str) {
    let mut document = held(e, id).expect("premise: the document to change");
    document.insert(field, value);
    e.replace(&coll(e, "orders"), id, document, false).unwrap();
}

/// Every document event for `id` the stream has to give, until it has been quiet for two seconds.
async fn drain(stream: &mut ChangeStream, e: &Engine, id: &DocId) -> Vec<Shown> {
    let mut events = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(2), stream.next(e)).await {
            Ok(Some(event)) => {
                let ChangeEvent::Change { entry, .. } = &event else {
                    panic!("premise: the stream stays open: {event:?}");
                };
                if entry.doc_id.as_ref() == Some(id)
                    && let Some(shown) = event.shown()
                {
                    events.push(shown);
                }
            }
            Ok(None) => panic!("premise: the stream stays open"),
            Err(_) => return events,
        }
    }
}

/// What a consumer that keeps a copy from the events holds after them.
fn mirrored(start: Option<Document>, events: &[Shown]) -> Option<Document> {
    events.iter().fold(start, |copy, event| match (event.operation, &event.document) {
        ("delete", _) => None,
        (_, Some(document)) => Some(document.clone()),
        (_, None) => copy,
    })
}

#[derive(Clone, Copy, Debug)]
enum Writes {
    /// A changes the text; B, not having taken that, changes the tag.
    DifferentFields,
    /// A deletes; B, not having taken that, changes the tag afterwards.
    DeleteThenUpdateElsewhere,
    /// B changes the tag; A, not having taken that, deletes afterwards.
    UpdateElsewhereThenDelete,
    /// B sets the tag; A, not having taken that, sets the same tag afterwards.
    SameField,
    /// B inserts a new `_id`; A, not having taken that, inserts the same `_id` afterwards.
    TwoInserts,
    /// A changes the text, B takes it, then B changes the tag. No concurrent writes.
    OneAfterTheOther,
}

/// The writes, the exchange, and at the end each member's events, its consumer's copy and what the member holds.
async fn run(what: &str, policy: MergePolicy, writes: Writes) {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let a_addr = listen(&a).await;
    let b_addr = listen(&b).await;

    a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.create_collection_with_policy("shop", "other", policy, None).unwrap();
    a.insert(&coll(&a, "orders"), doc! { "_id": 1i64, "text": "original", "tag": "x" }).unwrap();
    pull(&b, &a, a_addr).await;
    let id = DocId::Int64(if matches!(writes, Writes::TwoInserts) { 2 } else { 1 });
    let start = held(&a, &id);
    assert_eq!(held(&b, &id), start, "premise: the members start alike");

    let watch = |e: &Engine| {
        e.watch(WatchScope::Collection(coll(e, "orders").id), WatchOptions::default()).unwrap()
    };
    let (mut on_a, mut on_b) = (watch(&a), watch(&b));
    later();

    match writes {
        Writes::DifferentFields => {
            set(&a, &id, "text", "NEW");
            later();
            set(&b, &id, "tag", "y");
        }
        Writes::DeleteThenUpdateElsewhere => {
            assert!(a.delete(&coll(&a, "orders"), &id).unwrap(), "premise: A deletes");
            later();
            set(&b, &id, "tag", "y");
        }
        Writes::UpdateElsewhereThenDelete => {
            set(&b, &id, "tag", "y");
            later();
            assert!(a.delete(&coll(&a, "orders"), &id).unwrap(), "premise: A deletes");
        }
        Writes::SameField => {
            set(&b, &id, "tag", "from B, the older");
            later();
            set(&a, &id, "tag", "from A, the newer");
        }
        Writes::TwoInserts => {
            b.insert(&coll(&b, "orders"), doc! { "_id": 2i64, "tag": "from B, the older" })
                .unwrap();
            later();
            a.insert(&coll(&a, "orders"), doc! { "_id": 2i64, "tag": "from A, the newer" })
                .unwrap();
        }
        Writes::OneAfterTheOther => {
            set(&a, &id, "text", "NEW");
            later();
            pull(&b, &a, a_addr).await;
            set(&b, &id, "tag", "y");
        }
    }
    for _ in 0..2 {
        pull(&a, &b, b_addr).await;
        pull(&b, &a, a_addr).await;
    }
    assert_eq!(held(&a, &id), held(&b, &id), "premise: the members agree at the end");

    let mut before_a = drain(&mut on_a, &a, &id).await;
    let mut before_b = drain(&mut on_b, &b, &id).await;
    println!(
        "PROBE stream {what}: before any further write: events on A {}, on B {}",
        before_a.len(),
        before_b.len()
    );
    // A write elsewhere on each member, which wakes its stream: whatever is appended and was not announced.
    a.insert(&coll(&a, "other"), doc! { "_id": "wake A" }).unwrap();
    b.insert(&coll(&b, "other"), doc! { "_id": "wake B" }).unwrap();
    before_a.extend(drain(&mut on_a, &a, &id).await);
    before_b.extend(drain(&mut on_b, &b, &id).await);

    let mut got = Vec::new();
    let mut want = Vec::new();
    for (name, e, events) in [("A", &a, before_a), ("B", &b, before_b)] {
        let stored = held(e, &id);
        let copy = mirrored(start.clone(), &events);
        println!("PROBE stream {what}: {name} holds {stored:?}");
        for (n, event) in events.iter().enumerate() {
            println!("PROBE stream {what}: {name} event {}: {event:?}", n + 1);
        }
        println!("PROBE stream {what}: {name}'s consumer ends with {copy:?}");
        got.push((name, copy));
        want.push((name, stored));
    }
    assert_eq!(got, want, "CLAIM: each member's consumer ends holding what its member holds");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_different_fields() {
    run("field_different_fields", MergePolicy::Field, Writes::DifferentFields).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_delete_then_update_elsewhere() {
    run(
        "field_delete_then_update_elsewhere",
        MergePolicy::Field,
        Writes::DeleteThenUpdateElsewhere,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_update_elsewhere_then_delete() {
    run(
        "field_update_elsewhere_then_delete",
        MergePolicy::Field,
        Writes::UpdateElsewhereThenDelete,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_same_field() {
    run("field_same_field", MergePolicy::Field, Writes::SameField).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_two_inserts() {
    run("field_two_inserts", MergePolicy::Field, Writes::TwoInserts).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_field_control_one_after_the_other() {
    run("field_control_one_after_the_other", MergePolicy::Field, Writes::OneAfterTheOther).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_document_control_different_fields() {
    run("document_control_different_fields", MergePolicy::Document, Writes::DifferentFields).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_document_control_delete_then_update_elsewhere() {
    run(
        "document_control_delete_then_update_elsewhere",
        MergePolicy::Document,
        Writes::DeleteThenUpdateElsewhere,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_document_control_update_elsewhere_then_delete() {
    run(
        "document_control_update_elsewhere_then_delete",
        MergePolicy::Document,
        Writes::UpdateElsewhereThenDelete,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_document_control_same_field() {
    run("document_control_same_field", MergePolicy::Document, Writes::SameField).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fs1_document_control_two_inserts() {
    run("document_control_two_inserts", MergePolicy::Document, Writes::TwoInserts).await;
}
