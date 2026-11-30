//! Server-made vectors on a `field` collection are made from the document the member stores, not from the copy that came
//! with a change (ADR-231).
//!
//! The embedding worker took its text from the change it was handed. For a replicated change that is the writer's own
//! copy of the document, while the member stores the merge of both. Two edits made inside the replication lag left a
//! vector of text that had been replaced, or none where there should be one, and an edit from a member that had not
//! heard a collection's drop brought removed text back into a vector. A delivered delete removed every vector of a
//! document that the merge had left alive.
//!
//! An entry that the worker's saved position covers, and that the member did not hold, was passed over by the resumed
//! worker, so the document it changed kept its old vectors.
//!
//! The rows here are SWT-11, SWT-12, SWT-13's two arrival orders, SWT-14's two legs and SWT-24's legs (a), (a2), (b)
//! and (e).

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ProviderConfig, ResumeToken, Stamp,
    VectorConfig, VectorRecord, VersionVector,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope};
use kimmy_vector::search::{SearchOptions, vector_search};
use kimmy_vector::worker::CONSUMER;
use kimmy_vector::{EmbeddingProvider, EmbeddingWorker, Result};
use tokio::net::TcpListener;

const SECRET: &str = "a-shared-cluster-secret";
const OLD_TEXT: &str = "OLD CONTENT, DELETED BY THE CLIENT";
const ORIGINAL: &str = "original text";
const NEW: &str = "NEW TEXT, which replaced the original";
const WITNESS: &str = "witness";

/// A provider with no network that keeps every text it is asked to embed, in order.
#[derive(Default)]
struct Recorder {
    inputs: Mutex<Vec<String>>,
}

impl Recorder {
    fn asked(&self) -> usize {
        self.inputs.lock().unwrap().len()
    }

    /// What was asked from position `mark` on, the witness's own documents left out.
    fn asked_since(&self, mark: usize) -> Vec<String> {
        let inputs = self.inputs.lock().unwrap();
        inputs[mark..].iter().filter(|text| !text.starts_with(WITNESS)).cloned().collect()
    }
}

#[async_trait::async_trait]
impl EmbeddingProvider for Recorder {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.inputs.lock().unwrap().extend(texts.iter().cloned());
        Ok(texts.iter().map(|_| vec![1.0, 0.0, 0.0, 0.0]).collect())
    }

    fn dim(&self) -> usize {
        4
    }

    fn name(&self) -> &'static str {
        "recorder"
    }
}

fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap()), dir)
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

/// Vectors made by the server. The provider built from this is replaced by the recorder.
fn made_by_the_server(fields: &[&str]) -> VectorConfig {
    VectorConfig {
        fields: fields.iter().map(ToString::to_string).collect(),
        provider: ProviderConfig::Ollama {
            model: "recorder".into(),
            endpoint: "http://127.0.0.1:9".into(),
        },
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn supplied_by_the_client(fields: &[&str]) -> VectorConfig {
    VectorConfig { provider: ProviderConfig::Byo {}, ..made_by_the_server(fields) }
}

fn orders_of(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn orders_id() -> CollectionId {
    CollectionId::derive("shop", "orders")
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn stored(e: &Engine) -> Document {
    e.get(&orders_of(e), &one()).unwrap().expect("premise: document 1")
}

fn stored_text(e: &Engine) -> Option<String> {
    stored(e).get_str("text").ok().map(String::from)
}

fn stored_stamp(e: &Engine) -> Hlc {
    e.document_stamp(&orders_of(e), &one()).unwrap().expect("premise: document 1").hlc
}

fn records_of(e: &Engine, collection: &str, id: &DocId) -> Vec<VectorRecord> {
    let name = kimmy_core::vector_meta::shadow_name(collection);
    let Ok(shadow) = e.get_collection("shop", &name) else { return Vec::new() };
    e.get_vectors(&shadow, id).unwrap()
}

/// The texts of document 1's stored chunks.
fn chunks(e: &Engine) -> Vec<String> {
    records_of(e, "orders", &one()).into_iter().map(|record| record.text).collect()
}

/// A write of the whole document, as a client holding it would send it back with one field changed.
fn set(e: &Engine, field: &str, value: &str) {
    let mut held = stored(e);
    held.insert(field, value);
    e.replace(&orders_of(e), &one(), held, false).unwrap();
}

fn entries(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// What a member wrote itself to `orders`' documents.
fn own_writes(e: &Engine) -> Vec<OplogEntry> {
    entries(e)
        .into_iter()
        .filter(|entry| entry.stamp.node == e.node_id())
        .filter(|entry| entry.collection == orders_id() && entry.kind.is_document())
        .collect()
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

/// A member's own embedding worker, running, with a second collection `guard` whose vectors show how far the worker has
/// read: it takes its stream in arrival order in one task, so a later write seen embedded means the earlier changes were
/// handled.
struct Worker {
    provider: Arc<Recorder>,
    written: i64,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Worker {
    /// Started on a member that is the owner of every collection (no owner check is set).
    fn start(on: &Arc<Engine>) -> Self {
        on.create_collection("shop", "guard").unwrap();
        on.configure_vectors("shop", "guard", made_by_the_server(&["text"])).unwrap();
        Self::run(on, Arc::new(Recorder::default()), 0)
    }

    /// A new run on the same member, which resumes from what the last one saved.
    fn run(on: &Arc<Engine>, provider: Arc<Recorder>, written: i64) -> Self {
        let mut worker = EmbeddingWorker::new(Arc::clone(on));
        for name in ["orders", "guard"] {
            worker.set_provider(CollectionId::derive("shop", name).0, provider.clone());
        }
        let task = tokio::spawn(async move {
            let ended = worker.run().await;
            println!("the worker ended: {ended:?}");
        });
        Self { provider, written, task }
    }

    /// Stop the run, and hand back what a new one needs.
    async fn stop(mut self) -> (Arc<Recorder>, i64) {
        self.task.abort();
        let _ = (&mut self.task).await;
        (Arc::clone(&self.provider), self.written)
    }

    /// Two writes in turn, each seen embedded: whatever was handed to the worker before the call has been handled.
    async fn has_caught_up(&mut self, on: &Engine) {
        for _ in 0..2 {
            self.written += 1;
            let id = self.written;
            let guard = on.get_collection("shop", "guard").unwrap();
            on.insert(&guard, doc! { "_id": id, "text": format!("{WITNESS} {id}") }).unwrap();
            until("premise: the worker embeds the witness", || {
                !records_of(on, "guard", &DocId::Int64(id)).is_empty()
            })
            .await;
        }
    }
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(30), "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Wait until the worker has asked its provider for nothing for two seconds.
async fn settled(provider: &Recorder) {
    let (mut count, mut since) = (usize::MAX, Instant::now());
    let started = Instant::now();
    while since.elapsed() < Duration::from_secs(2) {
        assert!(started.elapsed() < Duration::from_secs(40), "premise: the worker comes to rest");
        let now = provider.asked();
        if now != count {
            (count, since) = (now, Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Two members that replicate with the transport's own pull, so that each write can be made before the other member has
/// taken the last one.
struct Pair {
    a: Arc<Engine>,
    b: Arc<Engine>,
    a_addr: std::net::SocketAddr,
    b_addr: std::net::SocketAddr,
    worker: Worker,
    _dirs: [tempfile::TempDir; 2],
}

/// Both members hold a `field` collection with server-made vectors and `document`, and A's worker is running.
async fn pair(document: Document) -> Pair {
    let (a, da) = engine();
    let (b, db) = engine();
    let a_addr = listen(&a).await;
    let b_addr = listen(&b).await;
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", made_by_the_server(&["text"])).unwrap();
    a.insert(&orders_of(&a), document).unwrap();
    pull(&b, &a, a_addr).await;
    let mut worker = Worker::start(&a);
    worker.has_caught_up(&a).await;
    later();
    Pair { a, b, a_addr, b_addr, worker, _dirs: [da, db] }
}

// SWT-12

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_edit_of_another_field_does_not_bring_back_the_replaced_text() {
    let mut p = pair(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).await;
    assert_eq!(chunks(&p.a), [ORIGINAL], "premise: A's worker embedded the document");
    set(&p.a, "text", NEW);
    until("premise: A's worker embeds the new text", || chunks(&p.a) == [NEW]).await;
    later();
    assert_eq!(stored_text(&p.b).as_deref(), Some(ORIGINAL), "premise: B has not taken it");
    set(&p.b, "tag", "y");
    p.worker.has_caught_up(&p.a).await;
    let mark = p.worker.provider.asked();
    pull(&p.a, &p.b, p.b_addr).await;
    assert_eq!(
        (stored_text(&p.a).as_deref(), stored(&p.a).get_str("tag").ok()),
        (Some(NEW), Some("y")),
        "premise: A holds both edits"
    );
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    pull(&p.b, &p.a, p.a_addr).await;
    let mut asked = p.worker.provider.asked_since(mark);
    asked.dedup();
    assert_eq!(
        (asked, chunks(&p.a), chunks(&p.b)),
        (vec![NEW.to_string()], vec![NEW.to_string()], vec![NEW.to_string()]),
        "CLAIM: the provider is given the stored text and no other, and every member's vector is of it"
    );
}

// SWT-13: text that the later copy lacks, in both arrival orders.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_copy_without_the_text_does_not_remove_the_vector_of_it() {
    let mut p = pair(doc! { "_id": 1i64, "tag": "x" }).await;
    set(&p.a, "text", NEW);
    until("premise: A's worker embeds the added text", || chunks(&p.a) == [NEW]).await;
    later();
    assert_eq!(stored_text(&p.b), None, "premise: B has not taken it");
    set(&p.b, "tag", "y");
    pull(&p.a, &p.b, p.b_addr).await;
    assert_eq!(stored_text(&p.a).as_deref(), Some(NEW), "premise: A keeps the text");
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    assert_eq!(chunks(&p.a), [NEW], "CLAIM: the document has a vector of the text it stores");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_added_by_an_older_edit_that_arrives_last_is_embedded_and_kept() {
    let mut p = pair(doc! { "_id": 1i64, "tag": "x" }).await;
    set(&p.b, "text", NEW);
    later();
    set(&p.a, "tag", "y");
    let record = stored_stamp(&p.a);
    p.worker.has_caught_up(&p.a).await;
    assert_eq!(
        (stored_text(&p.a), chunks(&p.a)),
        (None, Vec::new()),
        "premise: A's worker has handled the later edit, with no text to embed"
    );
    let mark = p.worker.provider.asked();
    pull(&p.a, &p.b, p.b_addr).await;
    assert_eq!(stored_text(&p.a).as_deref(), Some(NEW), "premise: A takes the older edit's text");
    assert_eq!(stored_stamp(&p.a), record, "premise: the record's stamp is the later edit's");
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    let held: Vec<(String, Hlc)> = records_of(&p.a, "orders", &one())
        .into_iter()
        .map(|chunk| (chunk.text, chunk.source_hlc))
        .collect();
    assert_eq!(
        (p.worker.provider.asked_since(mark).contains(&NEW.to_string()), held),
        (true, vec![(NEW.to_string(), record)]),
        "CLAIM: the provider is asked with the stored document, and its vector is stored under the record's stamp"
    );
}

// SWT-11: two embedded fields, and an edit from a member that has not heard the collection's drop.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_edit_from_a_member_that_has_not_heard_the_drop_does_not_embed_the_removed_text() {
    let (a, _da) = engine();
    let (w, _dw) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": OLD_TEXT, "note": "old note" }).unwrap();
    w.apply_batch(&entries(&a)).unwrap();
    later();
    assert!(a.drop_collection("shop", "orders").unwrap(), "premise: the drop on A");
    a.finish_purges_now().unwrap();
    let dropped = a.collection_dropped_at(orders_id()).unwrap().expect("premise: its record");
    later();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", made_by_the_server(&["text", "note"])).unwrap();
    let mut worker = Worker::start(&a);
    worker.has_caught_up(&a).await;
    later();
    set(&w, "note", "new note");
    let edit = own_writes(&w);
    assert_eq!(edit.len(), 1, "premise: one write of W's own: {edit:?}");
    assert!(edit[0].stamp.hlc > dropped.hlc, "premise: stamped above the drop");
    a.apply_batch(&edit).unwrap();
    assert_eq!(
        (stored_text(&a), stored(&a).get_str("note").ok().map(String::from)),
        (None, Some("new note".to_string())),
        "premise: A holds the document thinned: the new note, and no text"
    );
    until("premise: A's worker stores a vector of the document", || !chunks(&a).is_empty()).await;
    worker.has_caught_up(&a).await;
    settled(&worker.provider).await;
    assert_eq!(
        chunks(&a),
        ["new note"],
        "CLAIM: the stored chunks are of the stored document: the note alone, with none of the removed text"
    );
    let shadow = a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let served: Vec<String> =
        vector_search(&a, &shadow, &[1.0, 0.0, 0.0, 0.0], &SearchOptions::default(), None)
            .unwrap()
            .into_iter()
            .map(|hit| hit.text)
            .collect();
    assert_eq!(served, ["new note"], "CLAIM: a search serves the note alone");
}

// SWT-14: a delete that leaves the document alive. HAND-DELIVERED: two `apply_batch` calls, the later insert and then
// the older delete.

struct Alive {
    a: Arc<Engine>,
    /// B's delete, older than the insert A holds.
    delete: Vec<OplogEntry>,
    insert: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 3],
}

/// A, B and C hold a `field` collection under `config`. B inserts document 1 and deletes it; C takes both, and later
/// inserts it again. A holds none of it yet. **C must have taken the delete:** under merge policy `field` a delete ends
/// every life that has not seen it, however late that life began, so only an insert made having taken it is left alive.
fn an_insert_later_than_a_delete(config: VectorConfig) -> Alive {
    let (a, da) = engine();
    let (b, db) = engine();
    let (c, dc) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", config).unwrap();
    b.apply_batch(&entries(&a)).unwrap();
    c.apply_batch(&entries(&a)).unwrap();
    later();
    b.insert(&orders_of(&b), doc! { "_id": 1i64, "text": "from B" }).unwrap();
    assert!(b.delete(&orders_of(&b), &one()).unwrap(), "premise: B deletes it");
    let delete: Vec<OplogEntry> =
        own_writes(&b).into_iter().filter(|e| e.kind == OpKind::Delete).collect();
    assert_eq!(delete.len(), 1, "premise: one delete: {delete:?}");
    c.apply_batch(&own_writes(&b)).unwrap();
    assert_eq!(c.get(&orders_of(&c), &one()).unwrap(), None, "premise: C has taken the delete");
    later();
    c.insert(&orders_of(&c), doc! { "_id": 1i64, "text": "from C" }).unwrap();
    let insert = own_writes(&c);
    assert_eq!(insert.len(), 1, "premise: one insert: {insert:?}");
    assert!(insert[0].stamp.hlc > delete[0].stamp.hlc, "premise: the insert is the later one");
    Alive { a, delete, insert, _dirs: [da, db, dc] }
}

/// A takes the older delete. The document stays, and the delete is in A's log.
fn takes_the_delete(world: &Alive) {
    world.a.apply_batch(&world.delete).unwrap();
    assert_eq!(stored_text(&world.a).as_deref(), Some("from C"), "premise: the document is alive");
    assert!(
        entries(&world.a)
            .iter()
            .any(|e| e.collection == orders_id() && e.stamp == world.delete[0].stamp),
        "premise: the delete is in A's log"
    );
}

/// The deletes A made itself of chunks in the shadow.
fn own_chunk_deletes(e: &Engine) -> usize {
    let shadow = CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"));
    entries(e)
        .iter()
        .filter(|entry| {
            entry.stamp.node == e.node_id()
                && entry.collection == shadow
                && entry.kind == OpKind::Delete
        })
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_delete_that_leaves_the_document_alive_removes_no_server_made_vector() {
    let world = an_insert_later_than_a_delete(made_by_the_server(&["text"]));
    let mut worker = Worker::start(&world.a);
    worker.has_caught_up(&world.a).await;
    world.a.apply_batch(&world.insert).unwrap();
    until("premise: A's worker embeds the insert", || chunks(&world.a) == ["from C"]).await;
    assert!(
        records_of(&world.a, "orders", &one())
            .iter()
            .all(|chunk| chunk.source_hlc > world.delete[0].stamp.hlc),
        "premise: the chunks were made after the later insert"
    );
    worker.has_caught_up(&world.a).await;
    assert_eq!(own_chunk_deletes(&world.a), 0, "premise: nothing removed so far");
    let mark = worker.provider.asked();
    takes_the_delete(&world);
    worker.has_caught_up(&world.a).await;
    settled(&worker.provider).await;
    assert_eq!(
        (worker.provider.asked_since(mark), own_chunk_deletes(&world.a), chunks(&world.a)),
        (Vec::new(), 0, vec!["from C".to_string()]),
        "CLAIM: nothing is removed and nothing is embedded again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_delete_that_leaves_the_document_alive_removes_no_client_vector() {
    let world = an_insert_later_than_a_delete(supplied_by_the_client(&["text"]));
    let mut worker = Worker::start(&world.a);
    worker.has_caught_up(&world.a).await;
    world.a.apply_batch(&world.insert).unwrap();
    worker.has_caught_up(&world.a).await;
    let shadow = world
        .a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let record = VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: stored_stamp(&world.a),
        source_oldest: Some(stored_stamp(&world.a)),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "the client's".into(),
        config: None,
    };
    world.a.put_vectors(&shadow, &one(), &[record]).unwrap();
    assert_eq!(chunks(&world.a), ["the client's"], "premise: the client's vector is stored");
    worker.has_caught_up(&world.a).await;
    takes_the_delete(&world);
    worker.has_caught_up(&world.a).await;
    assert_eq!(chunks(&world.a), ["the client's"], "CLAIM: the client's vector stays");
}

// SWT-24: an entry that the saved position covers, and that the member did not hold, reaches a resumed worker.
// A PLANTED DIVERGENCE: A's witnessed position is raised over a write of W's that A's log and document lack.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arrives {
    AfterTheResume,
    WhileTheWorkerIsStopped,
}

/// Whose stream the saved position says it was issued by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum IssuedBy {
    ThisMember,
    AnotherMember,
}

fn saved_position_covers(e: &Engine, stamp: Stamp) -> bool {
    e.consumer_position(CONSUMER)
        .unwrap()
        .and_then(|token| token.issued)
        .is_some_and(|issued| issued.delivered.get(stamp.origin()) >= stamp.hlc)
}

/// A takes the covered write, as a window from below brings it: it takes a place in A's log that it did not have.
fn takes_the_covered_write(a: &Engine, write: &[OplogEntry]) {
    assert!(!a.has_oplog_entry(&write[0].stamp).unwrap(), "premise: A does not hold it yet");
    a.apply_batch(write).unwrap();
    assert!(a.has_oplog_entry(&write[0].stamp).unwrap(), "premise: A's log has it now");
    assert_eq!(stored_text(a).as_deref(), Some(NEW), "premise: A's document has its text");
    assert!(a.vector_rescans().unwrap().is_empty(), "premise: the apply stored no mark");
}

async fn a_covered_write_reaches_a_resumed_worker(
    policy: MergePolicy,
    arrives: Arrives,
    issued_by: IssuedBy,
) {
    let (a, _da) = engine();
    let (w, _dw) = engine();
    a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
    a.configure_vectors("shop", "orders", made_by_the_server(&["text"])).unwrap();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": ORIGINAL }).unwrap();
    w.apply_batch(&entries(&a)).unwrap();
    later();
    set(&w, "text", NEW);
    let write = own_writes(&w);
    assert_eq!(write.len(), 1, "premise: one write of W's own: {write:?}");
    let covered = write[0].stamp;
    let mut claimed = VersionVector::new();
    claimed.observe(covered);
    a.absorb_witnessed(&claimed).unwrap();
    assert!(!a.has_oplog_entry(&covered).unwrap(), "premise: A's log lacks it");
    assert_eq!(stored_text(&a).as_deref(), Some(ORIGINAL), "premise: and so does its document");

    let mut worker = Worker::start(&a);
    until("premise: A's worker embeds the document", || chunks(&a) == [ORIGINAL]).await;
    worker.has_caught_up(&a).await;
    until("premise: the worker saves a position that covers the write", || {
        saved_position_covers(&a, covered)
    })
    .await;
    let (provider, written) = worker.stop().await;
    let saved = a.consumer_position(CONSUMER).unwrap().expect("premise: a saved position");
    let issued = saved.issued.clone().expect("premise: an issued token");
    assert_eq!(issued.by, a.origin(), "premise: issued by this member");
    assert!(issued.delivered.get(covered.origin()) >= covered.hlc, "premise: it covers the write");
    if issued_by == IssuedBy::AnotherMember {
        let theirs = ResumeToken::issued(saved.to_stamp(), w.origin(), issued.delivered.clone());
        a.put_consumer_position(CONSUMER, theirs).unwrap();
    }
    assert!(a.vector_rescans().unwrap().is_empty(), "premise: no mark is stored");
    if arrives == Arrives::WhileTheWorkerIsStopped {
        takes_the_covered_write(&a, &write);
    }
    let mut worker = Worker::run(&a, provider, written);
    worker.has_caught_up(&a).await;
    if arrives == Arrives::AfterTheResume {
        takes_the_covered_write(&a, &write);
    }
    worker.has_caught_up(&a).await;
    settled(&worker.provider).await;
    assert_eq!(chunks(&a), [NEW], "CLAIM: the document is embedded as it is now stored");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_write_that_comes_after_the_resume_is_embedded() {
    a_covered_write_reaches_a_resumed_worker(
        MergePolicy::Field,
        Arrives::AfterTheResume,
        IssuedBy::ThisMember,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_write_that_comes_while_the_worker_is_stopped_is_embedded() {
    a_covered_write_reaches_a_resumed_worker(
        MergePolicy::Field,
        Arrives::WhileTheWorkerIsStopped,
        IssuedBy::ThisMember,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_write_is_embedded_after_a_resume_from_another_members_position() {
    a_covered_write_reaches_a_resumed_worker(
        MergePolicy::Field,
        Arrives::AfterTheResume,
        IssuedBy::AnotherMember,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_covered_write_of_a_document_collection_is_embedded_too() {
    a_covered_write_reaches_a_resumed_worker(
        MergePolicy::Document,
        Arrives::AfterTheResume,
        IssuedBy::ThisMember,
    )
    .await;
}
