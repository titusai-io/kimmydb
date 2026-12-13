//! The routes of a collection's vectors, and what they leave on every member.
//!
//! A client's delete of a document's vectors, made through a member that does not hold the set the client means to
//! delete, must end that set everywhere: the member that holds the document answers for it, whether or not it holds a
//! chunk. A member that does not hold the document at all cannot say what it is deleting, and asks to be tried again.
//!
//! A vector collection is the server's: a client reads it by name, but changes it only through the vectors routes of
//! its collection. An insert, an update or a delete by the name of the vector collection, and a TTL index on it, are
//! refused, and leave it as it was. Reads, aggregations and the drop of it by name go on.
//!
//! Each member is an engine with the real router over it, driven in process. Members exchange by hand, as a pull does.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use bson::doc;
use http_body_util::BodyExt as _;
use kimmy_api::{RateLimits, RequestLimits};
use kimmy_auth::TokenIssuer;
use kimmy_core::{
    ChunkSource, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, Stamp, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};
use serde_json::{Value, json};
use tower::ServiceExt as _;

const TEXT: &str = "the text of the document";

/// A provider with no network.
struct Embeds;

#[async_trait::async_trait]
impl kimmy_vector::EmbeddingProvider for Embeds {
    async fn embed(&self, texts: &[String]) -> kimmy_vector::Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|_| vec![1.0, 0.0, 0.0]).collect())
    }

    fn dim(&self) -> usize {
        3
    }

    fn name(&self) -> &'static str {
        "embeds"
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Vectors {
    /// The server makes them.
    Server,
    /// A client puts them.
    Client,
}

fn config(vectors: Vectors) -> kimmy_core::VectorConfig {
    kimmy_core::VectorConfig {
        fields: vec!["text".into()],
        provider: match vectors {
            Vectors::Server => kimmy_core::ProviderConfig::Ollama {
                model: "embeds".into(),
                endpoint: "http://127.0.0.1:9".into(),
            },
            Vectors::Client => kimmy_core::ProviderConfig::Byo {},
        },
        dim: 3,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn later() {
    std::thread::sleep(Duration::from_millis(10));
}

struct Member {
    engine: Arc<Engine>,
    app: Router,
    _dir: tempfile::TempDir,
}

/// A member with nothing in it, served by the real router with no authentication.
fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    let tokens = TokenIssuer::new("an-adequately-long-test-secret-value", 3600).unwrap();
    let state =
        kimmy_api::state(Arc::clone(&engine), tokens, true, RateLimits::disabled()).unwrap();
    let app = kimmy_api::router_with_limits(
        state,
        None,
        RequestLimits { request_timeout: Duration::from_secs(3600), ..RequestLimits::default() },
    );
    Member { engine, app, _dir: dir }
}

/// A member with `shop.docs` and its vectors configured.
fn member_with_the_collection(vectors: Vectors) -> Member {
    let m = member();
    m.engine.create_collection_with_policy("shop", "docs", MergePolicy::Document, None).unwrap();
    m.engine.configure_vectors("shop", "docs", config(vectors)).unwrap();
    m
}

impl Member {
    async fn call(&self, method: &str, path: &str, body: Option<Value>) -> (u16, Value) {
        let payload = body.map(|b| b.to_string()).unwrap_or_default();
        let request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header("content-type", "application/json")
            .body(axum::body::Body::from(payload))
            .unwrap();
        let response = self.app.clone().oneshot(request).await.expect("router");
        let status = response.status().as_u16();
        let bytes = response.into_body().collect().await.expect("body").to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    /// The client's put of three chunks of document 1.
    async fn the_client_puts_three_chunks(&self) {
        let chunks: Vec<Value> = ["client zero", "client one", "client two"]
            .iter()
            .enumerate()
            .map(|(n, text)| json!({ "chunk": n, "vector": [0.0, 1.0, 0.0], "text": text }))
            .collect();
        let (status, body) =
            self.call("PUT", "/v1/db/shop/coll/docs/docs/1/vectors", Some(json!(chunks))).await;
        assert_eq!(status, 200, "premise: the client's vectors are taken: {body:?}");
    }

    async fn the_client_deletes_the_vectors(&self) -> (u16, Value) {
        self.call("DELETE", "/v1/db/shop/coll/docs/docs/1/vectors", None).await
    }

    fn docs(&self) -> CollectionMeta {
        self.engine.get_collection("shop", "docs").unwrap()
    }

    fn shadow(&self) -> CollectionMeta {
        self.engine
            .vector_collection("shop", "docs")
            .unwrap()
            .expect("premise: a vector collection")
    }

    fn insert_the_document(&self) {
        self.engine.insert(&self.docs(), doc! { "_id": 1i64, "text": TEXT }).unwrap();
    }

    /// The texts of document 1's chunks, in the order of their numbers.
    fn texts(&self) -> Vec<String> {
        match self.engine.vector_collection("shop", "docs").unwrap() {
            Some(shadow) => self
                .engine
                .get_vectors(&shadow, &DocId::Int64(1))
                .unwrap()
                .into_iter()
                .map(|r| r.text)
                .collect(),
            None => Vec::new(),
        }
    }

    fn log(&self) -> Vec<OplogEntry> {
        everything(&self.engine)
    }
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn takes(to: &Member, entries: &[OplogEntry]) {
    to.engine.apply_batch(entries).expect("premise: the batch is applied");
}

fn takes_all_of(to: &Member, from: &Member) {
    takes(to, &from.log());
}

/// Both ways, twice: nothing is left that either could still send.
fn exchange(a: &Member, b: &Member) {
    for _ in 0..2 {
        takes_all_of(a, b);
        takes_all_of(b, a);
    }
}

fn key(n: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&DocId::Int64(1)), n)
}

/// The members exchange until each holds `want` of document 1, or fifteen seconds have passed.
async fn level_until(a: &Member, b: &Member, want: &[String]) {
    let started = Instant::now();
    loop {
        exchange(a, b);
        if (a.texts().as_slice(), b.texts().as_slice()) == (want, want)
            || started.elapsed() > Duration::from_secs(15)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn the_text(s: &str) -> Vec<String> {
    vec![s.to_string()]
}

/// The embedding worker of `m`, running until the test ends.
struct Worker(tokio::task::JoinHandle<()>);

impl Drop for Worker {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn start_the_worker(m: &Member) -> Worker {
    let mut worker = kimmy_vector::EmbeddingWorker::new(Arc::clone(&m.engine));
    let id = kimmy_core::CollectionId::derive("shop", "docs");
    worker.set_provider(id.0, Arc::new(Embeds));
    Worker(tokio::spawn(async move {
        let ended = worker.run().await;
        println!("the worker ended: {ended:?}");
    }))
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(30), "premise: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// -- A client's delete through a member that does not hold the set ---------------------------------------------

/// O holds the collection and the document, and has a client's three chunks of it; M holds the collection and the
/// document and has not received the chunks.
async fn o_has_the_set_and_m_holds_the_document(vectors: Vectors) -> (Member, Member) {
    let o = member_with_the_collection(vectors);
    o.insert_the_document();
    let m = member();
    takes_all_of(&m, &o);
    assert!(
        m.engine.get(&m.docs(), &DocId::Int64(1)).unwrap().is_some(),
        "premise: M holds the document"
    );
    later();
    o.the_client_puts_three_chunks().await;
    later();
    assert_eq!(
        (o.texts().len(), m.texts()),
        (3, Vec::<String>::new()),
        "premise: O holds the client's three chunks, and M none"
    );
    (o, m)
}

#[tokio::test]
async fn a_clients_delete_through_a_member_that_holds_no_chunk_ends_the_set_on_every_member() {
    let (o, m) = o_has_the_set_and_m_holds_the_document(Vectors::Client).await;
    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "premise: the delete is answered: {body:?}");
    exchange(&o, &m);
    assert_eq!(
        (o.texts(), m.texts()),
        (Vec::<String>::new(), Vec::<String>::new()),
        "CLAIM: no member holds a chunk of the client's set after the exchange"
    );
}

/// VS-15 (d), the guard: where the set is held by M and O alike, a client's delete through M ends it on both. Today's
/// route; it must stay as it is with writes by name refused.
#[tokio::test]
async fn a_clients_delete_through_a_member_that_holds_the_set_ends_it_on_every_member() {
    let (o, m) = o_has_the_set_and_m_holds_the_document(Vectors::Client).await;
    exchange(&o, &m);
    assert_eq!(
        (o.texts().len(), m.texts().len()),
        (3, 3),
        "premise: O and M alike hold the client's three chunks"
    );
    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "premise: the delete is answered: {body:?}");
    exchange(&o, &m);
    assert_eq!(
        (o.texts(), m.texts()),
        (Vec::<String>::new(), Vec::<String>::new()),
        "CLAIM (VS-15 (d)): no member holds a chunk of the client's set after the exchange"
    );
}

#[tokio::test]
async fn a_clients_delete_through_a_member_that_holds_an_older_tombstone_at_chunk_zero_ends_the_set_on_every_member()
 {
    let o = member_with_the_collection(Vectors::Client);
    o.insert_the_document();
    let m = member();
    takes_all_of(&m, &o);
    // A chunk, then its removal by name, so that M holds a tombstone at chunk 0's key and no live chunk.
    o.the_client_puts_three_chunks().await;
    takes_all_of(&m, &o);
    later();
    assert!(o.engine.delete(&o.shadow(), &key(0)).unwrap(), "premise: chunk 0 is removed");
    for n in [1, 2] {
        assert!(o.engine.delete(&o.shadow(), &key(n)).unwrap(), "premise: chunk {n} is removed");
    }
    takes_all_of(&m, &o);
    assert_eq!(m.texts(), Vec::<String>::new(), "premise: M holds no live chunk");
    assert!(
        m.log().iter().any(|e| e.kind == OpKind::Delete && e.doc_id.as_ref() == Some(&key(0))),
        "premise: M has taken the removal of chunk 0"
    );
    later();
    o.the_client_puts_three_chunks().await;
    later();
    assert_eq!(
        (o.texts().len(), m.texts()),
        (3, Vec::<String>::new()),
        "premise: O holds the client's set, and M holds no live chunk"
    );

    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "premise: the delete is answered: {body:?}");
    exchange(&o, &m);
    assert_eq!(
        (o.texts(), m.texts()),
        (Vec::<String>::new(), Vec::<String>::new()),
        "CLAIM: no member holds a chunk of the client's set after the exchange"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clients_delete_through_a_member_that_holds_no_chunk_ends_with_the_servers_vectors_on_every_member()
 {
    let (o, m) = o_has_the_set_and_m_holds_the_document(Vectors::Server).await;
    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "premise: the delete is answered: {body:?}");
    // The worker of M comes to the document only now.
    let _worker = start_the_worker(&m);
    level_until(&o, &m, &the_text(TEXT)).await;
    assert_eq!(
        (o.texts(), m.texts()),
        (the_text(TEXT), the_text(TEXT)),
        "CLAIM: no chunk of the client's set is held, and both members hold the server's vector of the text"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clients_delete_through_a_member_that_holds_one_server_chunk_of_three_ends_with_the_servers_vectors_on_every_member()
 {
    let m = member_with_the_collection(Vectors::Server);
    m.insert_the_document();
    let _worker = start_the_worker(&m);
    until("the worker embeds the document", || m.texts() == the_text(TEXT)).await;
    let o = member();
    takes_all_of(&o, &m);
    assert_eq!(o.texts(), the_text(TEXT), "premise: both hold the server's chunk");
    later();
    o.the_client_puts_three_chunks().await;
    later();
    assert_eq!(
        (o.texts().len(), m.texts()),
        (3, the_text(TEXT)),
        "premise: O holds the client's three chunks and M the server's one"
    );

    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(
        (status, body["deleted"].as_u64()),
        (200, Some(1)),
        "premise: the delete removed M's chunk: {body:?}"
    );
    level_until(&o, &m, &the_text(TEXT)).await;
    assert_eq!(
        (o.texts(), m.texts()),
        (the_text(TEXT), the_text(TEXT)),
        "CLAIM: no chunk of the client's set is held, and both members hold the server's vector of the text"
    );
}

#[tokio::test]
async fn a_clients_delete_through_a_member_that_holds_no_record_of_the_document_asks_to_be_tried_again()
 {
    let o = member_with_the_collection(Vectors::Client);
    let m = member();
    takes_all_of(&m, &o);
    o.insert_the_document();
    later();
    o.the_client_puts_three_chunks().await;
    later();
    assert!(
        m.engine.get(&m.docs(), &DocId::Int64(1)).unwrap().is_none()
            && m.engine.document_stamp(&m.docs(), &DocId::Int64(1)).unwrap().is_none(),
        "premise: M holds no record of the document, live or a tombstone"
    );
    let before = m.log().len();

    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(
        (status, body["error"].as_str(), body["retry"].as_str()),
        (503, Some("document_not_here"), Some("wait")),
        "CLAIM: the delete is refused and asked to be retried: {body:?}"
    );
    assert_eq!(m.log().len(), before, "CLAIM: nothing is written on M");

    // M takes the document and not the chunks, and the same delete is answered.
    let shadow = o.shadow().id;
    let the_document: Vec<OplogEntry> =
        o.log().into_iter().filter(|e| !(e.collection == shadow && e.kind.is_document())).collect();
    takes(&m, &the_document);
    assert!(
        m.engine.get(&m.docs(), &DocId::Int64(1)).unwrap().is_some(),
        "premise: M has the document"
    );
    let (status, body) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "CLAIM: and the same delete is answered: {body:?}");
    exchange(&o, &m);
    assert_eq!(
        (o.texts(), m.texts()),
        (Vec::<String>::new(), Vec::<String>::new()),
        "CLAIM: and then no member holds a chunk of the client's set"
    );
}

// -- Writes by the name of a vector collection -------------------------------------------------------------------

const SHADOW: &str = "/v1/db/shop/coll/docs.__vectors";

/// A member with one document and one chunk of it, and no other record in the vector collection.
async fn one_chunk_is_held() -> Member {
    let m = member_with_the_collection(Vectors::Client);
    m.engine.insert(&m.docs(), doc! { "_id": 0i64, "text": TEXT }).unwrap();
    let (status, body) = m
        .call(
            "PUT",
            "/v1/db/shop/coll/docs/docs/0/vectors",
            Some(json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "the chunk" }])),
        )
        .await;
    assert_eq!(status, 200, "premise: the chunk is stored: {body:?}");
    m
}

/// What stands in the vector collection: every record as stored, and what the collection's definition holds.
fn the_vector_collection_as_it_stands(m: &Member) -> (Vec<(String, Value)>, usize) {
    let shadow = m.shadow();
    let mut stored = Vec::new();
    m.engine
        .for_each_doc(&shadow, WalkScope::Request, |id, document| {
            stored.push((format!("{id:?}"), serde_json::to_value(&document).unwrap()));
            Ok(true)
        })
        .unwrap();
    (stored, shadow.indexes.len())
}

async fn a_write_by_name_is_refused(path: String, body: Value, route: &str, method: &str) {
    let m = one_chunk_is_held().await;
    let before = the_vector_collection_as_it_stands(&m);
    assert_eq!(before.0.len(), 1, "premise: one record");
    let (status, answer) = m.call(method, &format!("{SHADOW}{path}"), Some(body)).await;
    println!("{route}: {status} {answer:?}");
    assert!(
        (400..500).contains(&status),
        "CLAIM: {route} by the name of the vector collection is refused with a client error: {status} {answer:?}"
    );
    assert_eq!(
        the_vector_collection_as_it_stands(&m),
        before,
        "CLAIM: {route} leaves the vector collection as it was"
    );
}

#[tokio::test]
async fn an_insert_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused("/docs".into(), json!({ "_id": "added" }), "an insert", "POST")
        .await;
}

#[tokio::test]
async fn an_update_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/update".into(),
        json!({ "filter": { "_id": "0#0" }, "update": { "$set": { "text": "changed" } } }),
        "an update",
        "POST",
    )
    .await;
}

#[tokio::test]
async fn a_delete_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/delete".into(),
        json!({ "filter": { "_id": "0#0" } }),
        "a delete",
        "POST",
    )
    .await;
}

#[tokio::test]
async fn a_ttl_index_on_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/indexes".into(),
        json!({ "name": "ttl_text", "fields": [{ "path": "text" }], "expireAfterSeconds": 3600 }),
        "creating a TTL index",
        "POST",
    )
    .await;
}

/// A unique index there would let a client fail the server's own vector writes, and on a replicated apply it would turn
/// into merges of vector records that nothing traced: the vector collection is the server's, so a unique index on it is
/// refused as a TTL index is. An index that is not unique is not.
#[tokio::test]
async fn a_unique_index_on_a_vector_collection_is_refused_and_one_that_is_not_unique_is_not() {
    let m = one_chunk_is_held().await;
    let before = the_vector_collection_as_it_stands(&m);
    let (status, answer) = m
        .call(
            "POST",
            &format!("{SHADOW}/indexes"),
            Some(json!({ "name": "unique_text", "fields": [{ "path": "text" }], "unique": true })),
        )
        .await;
    assert_eq!(
        status, 400,
        "CLAIM: a unique index on the vector collection is refused: {answer:?}"
    );
    assert_eq!(
        answer["error"], "bad_request",
        "CLAIM: by the code a client branches on: {answer:?}"
    );
    assert!(
        answer["message"].as_str().is_some_and(|message| message.contains("/vectors")),
        "CLAIM: and the refusal names the route that writes the vector collection: {answer:?}"
    );
    assert_eq!(
        the_vector_collection_as_it_stands(&m),
        before,
        "CLAIM: the refusal leaves the vector collection as it was"
    );

    let (status, answer) = m
        .call(
            "POST",
            &format!("{SHADOW}/indexes"),
            Some(json!({ "name": "plain_text", "fields": [{ "path": "text" }] })),
        )
        .await;
    assert!(
        (200..300).contains(&status),
        "CLAIM: an index that is not unique is taken: {status} {answer:?}"
    );
    assert_eq!(
        the_vector_collection_as_it_stands(&m).1,
        before.1 + 1,
        "CLAIM: and it stands in the vector collection's definition"
    );
}

#[tokio::test]
async fn a_bulk_insert_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/bulk".into(),
        json!([{ "_id": "added one" }, { "_id": "added two" }]),
        "a bulk insert",
        "POST",
    )
    .await;
}

#[tokio::test]
async fn a_replace_by_id_in_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/docs/0%230".into(),
        json!({ "text": "replaced" }),
        "a replace by id",
        "PUT",
    )
    .await;
}

#[tokio::test]
async fn a_delete_by_id_in_a_vector_collection_is_refused() {
    a_write_by_name_is_refused("/docs/0%230".into(), json!({}), "a delete by id", "DELETE").await;
}

#[tokio::test]
async fn a_find_and_modify_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/find_and_modify".into(),
        json!({ "filter": { "_id": "0#0" }, "update": { "$set": { "text": "changed" } } }),
        "a find and modify",
        "POST",
    )
    .await;
}

/// A removal by find and modify, and an upsert by it, are writes too.
#[tokio::test]
async fn a_find_and_modify_that_removes_or_upserts_by_the_name_of_a_vector_collection_is_refused() {
    a_write_by_name_is_refused(
        "/find_and_modify".into(),
        json!({ "filter": { "_id": "0#0" }, "remove": true }),
        "a find and remove",
        "POST",
    )
    .await;
    a_write_by_name_is_refused(
        "/find_and_modify".into(),
        json!({ "filter": { "_id": "new" }, "update": { "$set": { "text": "x" } }, "upsert": true }),
        "a find and modify that upserts",
        "POST",
    )
    .await;
}

/// `$out` and `$merge` into the name are refused already, by the name's own rule: a guard that they stay refused.
#[tokio::test]
async fn an_out_or_a_merge_into_a_vector_collection_is_refused() {
    for stage in
        [json!({ "$out": "docs.__vectors" }), json!({ "$merge": { "into": "docs.__vectors" } })]
    {
        let m = one_chunk_is_held().await;
        let before = the_vector_collection_as_it_stands(&m);
        m.engine.insert(&m.docs(), doc! { "_id": 7i64, "text": "to copy" }).unwrap();
        let (status, answer) = m
            .call(
                "POST",
                "/v1/db/shop/coll/docs/aggregate",
                Some(json!({ "pipeline": [{ "$match": { "_id": 7 } }, stage.clone()] })),
            )
            .await;
        assert_eq!(
            status, 400,
            "CLAIM: {stage} into the vector collection is refused: {status} {answer:?}"
        );
        assert_eq!(
            answer["error"], "bad_request",
            "CLAIM: by the code of an invalid name: {answer:?}"
        );
        assert!(
            answer["message"].as_str().is_some_and(|message| message.contains(".__vectors")),
            "CLAIM: and by the reason the name is refused for: {answer:?}"
        );
        assert_eq!(
            the_vector_collection_as_it_stands(&m),
            before,
            "CLAIM: {stage} leaves the vector collection as it was"
        );
    }
}

/// The refusal is the same whatever the vector collection's state: a name that no collection stands under is refused
/// as a write by name too, and answers a client error and not `503 vectors_settling`.
#[tokio::test]
async fn a_write_by_the_name_of_a_vector_collection_is_refused_before_it_is_settled() {
    let m = member_with_the_collection(Vectors::Client);
    let (status, answer) =
        m.call("POST", &format!("{SHADOW}/docs"), Some(json!({ "_id": "added" }))).await;
    assert_eq!(status, 400, "CLAIM: the write is refused, not asked to wait: {answer:?}");
    assert_eq!(
        answer["error"], "bad_request",
        "CLAIM: by the code a client branches on: {answer:?}"
    );
}

/// A read by an id that is not there, and the vectors route's own writes, are not what it refuses: the route of a
/// document's vectors writes the vector collection through the server, and goes on.
#[tokio::test]
async fn the_vectors_route_still_writes_the_vector_collection() {
    let m = one_chunk_is_held().await;
    let (status, body) = m
        .call(
            "PUT",
            "/v1/db/shop/coll/docs/docs/0/vectors",
            Some(json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "the new chunk" }])),
        )
        .await;
    assert_eq!(status, 200, "CLAIM: a client's put through the route is taken: {body:?}");
    assert_eq!(m.engine.get_vectors(&m.shadow(), &DocId::Int64(0)).unwrap().len(), 1);
    let (status, body) = m.call("DELETE", "/v1/db/shop/coll/docs/docs/0/vectors", None).await;
    assert_eq!(status, 200, "CLAIM: and so is its delete: {body:?}");
}

#[tokio::test]
async fn a_vector_collection_is_still_read_and_aggregated_by_name() {
    let m = one_chunk_is_held().await;
    let (status, found) = m.call("POST", &format!("{SHADOW}/find"), Some(json!({}))).await;
    assert_eq!(
        (status, found["documents"].as_array().map(Vec::len)),
        (200, Some(1)),
        "a find by name reads the chunk: {found:?}"
    );
    let (status, got) = m.call("GET", &format!("{SHADOW}/docs/0%230"), None).await;
    assert_eq!((status, got["text"].as_str()), (200, Some("the chunk")), "a read by id: {got:?}");
    let pipeline = json!({ "pipeline": [{ "$match": { "text": "the chunk" } }] });
    let (status, aggregated) = m.call("POST", &format!("{SHADOW}/aggregate"), Some(pipeline)).await;
    assert_eq!(
        (status, aggregated["documents"].as_array().map(Vec::len)),
        (200, Some(1)),
        "an aggregation by name reads the chunk: {aggregated:?}"
    );
}

#[tokio::test]
async fn a_vector_collection_can_still_be_dropped_by_name() {
    let m = one_chunk_is_held().await;
    let (status, answer) = m.call("DELETE", SHADOW, None).await;
    assert_eq!(status, 200, "the drop by name is answered: {answer:?}");
    assert!(
        m.engine.get_collection("shop", "docs.__vectors").is_err(),
        "the vector collection is gone"
    );
}

// -- The empty set, and a put or a delete that is lower than the set held ------------------------------------------

const VECTORS_OF_ONE: &str = "/v1/db/shop/coll/docs/docs/1/vectors";

/// The row of chunk 0 of document 1 as another member wrote it: a set made from the version of the document `above`
/// milliseconds above the one held here, with the id of the set `above` too, at a row stamp a little in the past.
fn a_set_from_above(m: &Member, above: u64) -> OplogEntry {
    let stored = m.engine.document_stamp(&m.docs(), &DocId::Int64(1)).unwrap().unwrap().hlc;
    let version = Hlc::new(stored.wall_ms + above, 0);
    let record = VectorRecord {
        source: DocId::Int64(1),
        chunk: 0,
        source_hlc: version,
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: version,
        vector: vec![0.0, 0.0, 1.0],
        text: "from another member".into(),
        config: None,
        source_oldest: None,
        text_fp: None,
    };
    let mut body = doc! { "_id": key(0).to_string() };
    let mut fields = bson::serialize_to_document(&record).unwrap();
    fields.insert("set", bson::serialize_to_bson(&version).unwrap());
    body.extend(fields);
    OplogEntry {
        stamp: Stamp::new(
            Hlc::new(kimmy_storage::physical_now_ms() - 1_000, 0),
            NodeId::from_bytes([9; 16]),
            Epoch::ZERO,
        ),
        kind: OpKind::Insert,
        collection: m.shadow().id,
        doc_id: Some(key(0)),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }
}

#[tokio::test]
async fn a_put_of_no_chunks_and_a_delete_leave_an_empty_set_and_the_mark_where_the_server_embeds() {
    for put_of_none in [true, false] {
        let m = member_with_the_collection(Vectors::Server);
        m.insert_the_document();
        later();
        m.the_client_puts_three_chunks().await;
        m.engine.clear_vector_rescan(m.docs().id).unwrap();
        later();
        let (status, answer) = if put_of_none {
            m.call("PUT", VECTORS_OF_ONE, Some(json!([]))).await
        } else {
            m.the_client_deletes_the_vectors().await
        };
        assert_eq!(status, 200, "premise: the route answers: {answer:?}");
        let left = m.engine.get(&m.shadow(), &key(0)).unwrap();
        let empty = left.as_ref().is_some_and(|row| {
            row.get_array("vector").is_ok_and(Vec::is_empty)
                && row.get("text_fp") == Some(&bson::Bson::Null)
                && row.get("config").is_none_or(|config| config == &bson::Bson::Null)
        });
        assert_eq!(
            (empty, m.engine.vector_rescan(m.docs().id).unwrap().is_some(), m.texts()),
            (true, true, Vec::<String>::new()),
            "CLAIM (put of none: {put_of_none}): one empty set with no fingerprints stands at chunk 0, the \
             collection is marked for the server's vectors, and nothing is shown: {left:?}"
        );
    }
}

#[tokio::test]
async fn a_put_and_a_delete_lower_than_the_set_held_are_refused_and_change_nothing() {
    let m = member_with_the_collection(Vectors::Client);
    m.insert_the_document();
    takes(&m, &[a_set_from_above(&m, 60_000)]);
    let before = the_vector_collection_as_it_stands(&m);
    assert_eq!(
        before.0.len(),
        1,
        "premise: the member holds the set from above its stored document"
    );
    let put = json!([{ "chunk": 0, "vector": [1.0, 0.0, 0.0], "text": "the client's" }]);
    let answers =
        [m.call("PUT", VECTORS_OF_ONE, Some(put)).await, m.the_client_deletes_the_vectors().await];
    let shown: Vec<_> = answers
        .iter()
        .map(|(status, body)| {
            (
                *status,
                body["error"].as_str().map(str::to_string),
                body["retry"].as_str().map(str::to_string),
            )
        })
        .collect();
    let refused = (503, Some("document_not_here".to_string()), Some("wait".to_string()));
    assert_eq!(
        (shown, the_vector_collection_as_it_stands(&m)),
        (vec![refused.clone(), refused], before),
        "CLAIM: a put and a delete that are lower than the set held answer 503 document_not_here, and the set is unchanged"
    );
}

#[tokio::test]
async fn a_vectors_fetch_does_not_show_an_empty_set() {
    let m = member_with_the_collection(Vectors::Client);
    m.insert_the_document();
    later();
    m.the_client_puts_three_chunks().await;
    later();
    let (status, answer) = m.the_client_deletes_the_vectors().await;
    assert_eq!(status, 200, "premise: the delete is answered: {answer:?}");
    let (status, got) = m.call("GET", VECTORS_OF_ONE, None).await;
    assert_eq!(
        (status, got["count"].as_u64(), m.engine.get(&m.shadow(), &key(0)).unwrap().is_some()),
        (200, Some(0), true),
        "CLAIM: the fetch shows no chunk, though the empty set stands at chunk 0: {got:?}"
    );
}

/// A member with `shop.docs` under merge policy `field` and its vectors configured.
fn member_with_a_field_collection(vectors: Vectors) -> Member {
    let m = member();
    m.engine.create_collection_with_policy("shop", "docs", MergePolicy::Field, None).unwrap();
    m.engine.configure_vectors("shop", "docs", config(vectors)).unwrap();
    m
}

/// The `source_lives` of the row at chunk `n` of document 1, as stored.
fn the_lives_stored_at(m: &Member, n: u32) -> Option<Vec<bson::Bson>> {
    m.engine
        .get(&m.shadow(), &key(n))
        .unwrap()
        .map(|row| row.get_array("source_lives").expect("CLAIM: the key is stored").clone())
}

/// A client never supplies the lives its vectors were made from, and the server fills them from the document it reads:
/// a body that names them is refused, and a put that does not is stored with the lives alive in the document's state
/// (none for a `document` collection).
#[tokio::test]
async fn the_lives_of_a_clients_vectors_are_the_servers_and_a_client_cannot_supply_them() {
    for field in [true, false] {
        let m = if field {
            member_with_a_field_collection(Vectors::Client)
        } else {
            member_with_the_collection(Vectors::Client)
        };
        m.insert_the_document();
        later();
        let supplied = json!([{
            "chunk": 0,
            "vector": [0.0, 1.0, 0.0],
            "text": "client zero",
            "source_lives": [],
        }]);
        let (status, body) = m.call("PUT", VECTORS_OF_ONE, Some(supplied)).await;
        assert_eq!(
            (status, body["error"].as_str(), the_lives_stored_at(&m, 0)),
            (422, Some("bad_request"), None),
            "CLAIM (field: {field}): a body that names the lives is refused, and nothing is stored: {body:?}"
        );
        // The refusal is the one every field the route does not define gets, not one made for this name.
        let (status, body) = m
            .call(
                "PUT",
                VECTORS_OF_ONE,
                Some(json!([{ "chunk": 0, "vector": [0.0, 1.0, 0.0], "text": "x", "nope": 1 }])),
            )
            .await;
        assert_eq!(
            (status, body["error"].as_str(), the_lives_stored_at(&m, 0)),
            (422, Some("bad_request"), None),
            "CLAIM (field: {field}): another field the route does not define is refused the same way: {body:?}"
        );
        m.the_client_puts_three_chunks().await;
        let life = m.engine.read_source(&m.docs(), &DocId::Int64(1), &[]).unwrap().unwrap().lives;
        assert_eq!(life.len(), usize::from(field), "premise: a field document has one life");
        let want: Vec<bson::Bson> =
            life.iter().map(|stamp| bson::serialize_to_bson(stamp).unwrap()).collect();
        assert_eq!(
            (0..3).map(|n| the_lives_stored_at(&m, n)).collect::<Vec<_>>(),
            vec![Some(want.clone()); 3],
            "CLAIM (field: {field}): every stored chunk names the lives alive in the document's state"
        );
        let (status, answer) = m.the_client_deletes_the_vectors().await;
        assert_eq!(status, 200, "premise: the delete is answered: {answer:?}");
        assert_eq!(
            the_lives_stored_at(&m, 0),
            Some(want),
            "CLAIM (field: {field}): so does the client's empty set"
        );
    }
}
