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
//! and (e); and, for a document the worker is not to send until it is clean and must be brought back to, SWT-16,
//! SWT-19, SWT-20's second, third and fourth legs, SWT-22's first two, SWT-8's two worker rows (a mark written behind
//! a running scan, and one written between the worker's look and a batch it holds), and a batch held for its provider
//! across a drop. And SWT-15 and SWT-17, what a delete takes of a document's vectors, and SWT-8's forced mark held
//! over to a new run.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bson::{Document, doc};
use kimmy_cluster::transport::{serve_with, sync_once};
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ProviderConfig, ResumeToken, Stamp,
    Unstamped, VectorConfig, VectorRecord, VersionVector,
};
use kimmy_storage::{CollectionMeta, Engine, WalkScope, source_version, text_fingerprint};
use kimmy_vector::search::{SearchOptions, vector_search};
use kimmy_vector::worker::CONSUMER;
use kimmy_vector::{
    BatchSettings, EmbeddingProvider, EmbeddingWorker, Result, VectorError, WorkerCounters,
};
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
    /// While set, every call fails in a way a later one may not.
    failing: std::sync::atomic::AtomicBool,
    /// While set, a call that carries more than one text is refused for good.
    refuses_batches: std::sync::atomic::AtomicBool,
    /// While set, a call that carries a text holding the key is refused for good: the input is at fault.
    refuses: Mutex<Option<&'static str>>,
    /// Run during the first call that is given a text holding the key; where it answers `true`, that call fails.
    during: Mutex<Option<(&'static str, During)>>,
}

type During = Box<dyn FnOnce() -> bool + Send>;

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
        let during = {
            let mut during = self.during.lock().unwrap();
            match &*during {
                Some((key, _)) if texts.iter().any(|text| text.contains(key)) => during.take(),
                _ => None,
            }
        };
        let fails_this_call = during.is_some_and(|(_, during)| during());
        if fails_this_call || self.failing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(VectorError::ProviderRejected {
                provider: "recorder",
                status: 503,
                detail: "down".into(),
            });
        }
        let at_fault = self
            .refuses
            .lock()
            .unwrap()
            .is_some_and(|key| texts.iter().any(|text| text.contains(key)));
        let one_at_a_time =
            texts.len() > 1 && self.refuses_batches.load(std::sync::atomic::Ordering::SeqCst);
        if at_fault || one_at_a_time {
            return Err(VectorError::ProviderRejected {
                provider: "recorder",
                status: 400,
                detail: "one at a time".into(),
            });
        }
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

/// The lives alive in document 1's stored state: what a record made from it carries as `source_lives`.
fn lives_of(e: &Engine) -> Vec<kimmy_core::Stamp> {
    e.read_source(&orders_of(e), &one(), &[]).unwrap().expect("premise: document 1").lives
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
    counters: Arc<WorkerCounters>,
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
        Self::run_in_batches(on, provider, written, BatchSettings::default())
    }

    /// A run of a member that owns the witness's collection and not `orders`.
    fn run_not_owning_orders(on: &Arc<Engine>, provider: Arc<Recorder>, written: i64) -> Self {
        Self::run_set_up(on, provider, written, |worker| {
            worker.set_owner_check(Box::new(|collection: &str| collection != "shop/orders"));
        })
    }

    fn run_in_batches(
        on: &Arc<Engine>,
        provider: Arc<Recorder>,
        written: i64,
        batches: BatchSettings,
    ) -> Self {
        Self::run_set_up(on, provider, written, |worker| worker.set_batching(batches))
    }

    fn run_set_up(
        on: &Arc<Engine>,
        provider: Arc<Recorder>,
        written: i64,
        set_up: impl FnOnce(&mut EmbeddingWorker),
    ) -> Self {
        let mut worker = EmbeddingWorker::new(Arc::clone(on));
        set_up(&mut worker);
        for name in ["orders", "guard"] {
            worker.set_provider(CollectionId::derive("shop", name).0, provider.clone());
        }
        let counters = worker.counters();
        let task = tokio::spawn(async move {
            let ended = worker.run().await;
            println!("the worker ended: {ended:?}");
        });
        Self { provider, counters, written, task }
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
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: lives_of(&world.a),
        marker: false,
        set: stored_stamp(&world.a),
        source_oldest: Some(stored_stamp(&world.a)),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "the client's".into(),
        config: None,
        text_fp: None,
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

// -- A document the worker does not send until it is clean, and is brought back to ---------------------------------
//
// The member's walks are stopped only while no worker runs, since a worker's stream is a background walk.

const KEPT: &str = "kept";

/// M made `shop.orders`, a `field` collection with vectors the server makes of `text` and `note`, after another
/// member's drop of the name, and holds document 1 of the dropped life with a `note` written on M after the drop. A
/// third member holds that life too. M has not heard the drop.
struct Unheard {
    m: Arc<Engine>,
    p: Arc<Engine>,
    the_drop: Vec<OplogEntry>,
    _dirs: [tempfile::TempDir; 3],
}

/// `between` runs on the third member after the drop and before M's `note`: what it writes is stamped above the drop
/// and below M's record of the document.
fn a_document_of_a_dropped_life_written_since(between: impl FnOnce(&Engine)) -> Unheard {
    a_dropped_life_whose_text_is(bson::Bson::String(OLD_TEXT.into()), between)
}

/// [`a_document_of_a_dropped_life_written_since`], the dropped life's `text` being `old`.
fn a_dropped_life_whose_text_is(old: bson::Bson, between: impl FnOnce(&Engine)) -> Unheard {
    let (o, d_o) = engine();
    let (m, dm) = engine();
    let (p, dp) = engine();
    let first =
        o.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    o.insert(&first, doc! { "_id": 1i64, "text": old }).unwrap();
    let before_the_drop = entries(&o);
    p.apply_batch(&before_the_drop).unwrap();
    later();
    assert!(o.drop_collection("shop", "orders").unwrap(), "premise: the drop");
    let the_drop: Vec<OplogEntry> = entries(&o)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(the_drop.len(), 1, "premise: one entry for the drop");
    later();
    between(&p);
    later();
    m.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.configure_vectors("shop", "orders", made_by_the_server(&["text", "note"])).unwrap();
    m.apply_batch(&before_the_drop).unwrap();
    later();
    set(&m, "note", KEPT);
    Unheard { m, p, the_drop, _dirs: [d_o, dm, dp] }
}

/// M hears the drop with its walks stopped: the drop is recorded, which bounds the collection, and the sweep stops
/// before it begins. No worker may be running.
fn hears_the_drop_with_its_sweep_held(world: &Unheard) {
    hears_the_drop_walks_stopped(world);
    assert_eq!(
        stored(&world.m),
        doc! { "_id": 1i64, "text": OLD_TEXT, "note": KEPT },
        "premise: document 1 is not yet thinned"
    );
}

fn hears_the_drop_walks_stopped(world: &Unheard) {
    world.m.stop_walks();
    let heard = world.m.apply_batch(&world.the_drop);
    assert!(matches!(heard, Err(kimmy_storage::StorageError::Stopping(_))), "premise: {heard:?}");
    world.m.lift_stops_for_test();
}

fn orders_mark(e: &Engine) -> Option<(bool, u64)> {
    e.vector_rescan(orders_id()).unwrap()
}

fn not_sent(worker: &Worker) -> u64 {
    worker.counters.removed_text_not_sent.load(std::sync::atomic::Ordering::SeqCst)
}

/// Whether `done` comes true within thirty seconds. For a claim whose failure is that it never does.
async fn eventually(mut done: impl FnMut() -> bool) -> bool {
    let started = Instant::now();
    while !done() {
        if started.elapsed() > Duration::from_secs(30) {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    true
}

/// CLAIM, first: nothing of document 1 was sent, and what was not sent is counted.
fn claim_not_sent(m: &Engine, worker: &Worker) {
    assert_eq!(chunks(m), Vec::<String>::new(), "CLAIM: no vector of document 1 is stored");
    assert!(not_sent(worker) >= 1, "CLAIM: what was not sent is counted");
}

/// The sweep that was held, run on the live member as a start runs it.
fn the_held_sweep_runs(m: &Engine) {
    m.reconcile_late_drops().unwrap();
    assert_eq!(stored(m), doc! { "_id": 1i64, "note": KEPT }, "premise: document 1 is thinned");
}

/// CLAIM: the worker, brought back to document 1, embeds what is stored of it.
async fn claim_embedded_clean(m: &Engine, how: &str) {
    claim_embedded_as(m, KEPT, how).await;
}

async fn claim_embedded_as(m: &Engine, text: &str, how: &str) {
    assert!(
        eventually(|| chunks(m) == [text]).await,
        "CLAIM, {how}: document 1 is embedded as it is now stored: {:?}",
        chunks(m)
    );
}

/// SWT-16 (a): the document's own entry brings it to the worker. Nothing of it is sent while it holds removed text;
/// the sweep that then thins it leaves the mark that brings the worker back, with no restart and no entry for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_text_is_not_sent_for_a_documents_own_entry_and_the_sweep_brings_the_worker_back() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    hears_the_drop_with_its_sweep_held(&world);
    let mut worker = Worker::start(&world.m);
    worker.has_caught_up(&world.m).await;
    settled(&worker.provider).await;
    assert_eq!(worker.provider.asked_since(0), Vec::<String>::new(), "CLAIM: nothing is sent");
    claim_not_sent(&world.m, &worker);
    assert_eq!(orders_mark(&world.m), None, "premise: no mark is stored for the collection");
    the_held_sweep_runs(&world.m);
    claim_embedded_clean(&world.m, "after the sweep").await;
}

/// SWT-16 (b): a scan brings the document to the worker, not its entry: the worker's saved position is past every
/// entry, and the collection is marked as a held batch marks it. Another document, made after the drop, shows that the
/// scan ran.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_text_is_not_sent_by_a_scan_either() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    hears_the_drop_with_its_sweep_held(&world);
    let m = &world.m;
    later();
    m.insert(&orders_of(m), doc! { "_id": 2i64, "text": "made after the drop" }).unwrap();
    let newest = entries(m).pop().expect("premise: an entry");
    assert_eq!(newest.doc_id, Some(DocId::Int64(2)), "premise: the newest is document 2's");
    m.put_consumer_position(CONSUMER, ResumeToken::new(newest.stamp.hlc, newest.stamp.origin()))
        .unwrap();
    m.put_vector_rescan(orders_id(), false).unwrap();
    let mut worker = Worker::start(m);
    assert!(
        eventually(|| !records_of(m, "orders", &DocId::Int64(2)).is_empty()).await,
        "premise: the scan embeds document 2"
    );
    assert!(eventually(|| orders_mark(m).is_none()).await, "premise: the scan ends");
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    assert_eq!(
        worker.provider.asked_since(0),
        ["made after the drop"],
        "CLAIM: the scan sends document 2 and nothing of document 1"
    );
    claim_not_sent(m, &worker);
    the_held_sweep_runs(m);
    claim_embedded_clean(m, "after the sweep").await;
}

/// SWT-20, the second leg: a snapshot page thins the document, with no entry, before the sweep reaches it, and the
/// sweep then finds nothing of it to thin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_back_document_a_page_cleans_is_embedded() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    // A fourth member holds M's life as it stands before M hears the drop, and sends the page.
    let (q, _dq) = engine();
    q.apply_batch(&entries(&world.m)).unwrap();
    assert_eq!(stored(&q), stored(&world.m), "premise: the sender holds the same document");
    hears_the_drop_with_its_sweep_held(&world);
    let m = &world.m;
    let mut worker = Worker::start(m);
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    claim_not_sent(m, &worker);
    assert_eq!(orders_mark(m), None, "premise: no mark is stored for the collection");
    let of_document_1 = |e: &Engine| {
        entries(e).iter().filter(|x| x.collection == orders_id() && x.doc_id == Some(one())).count()
    };
    let before = of_document_1(m);
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = q.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            m.apply_snapshot_page(q.node_id(), &mut progress, &page).unwrap(),
        );
    }
    assert_eq!(stored(m), doc! { "_id": 1i64, "note": KEPT }, "premise: the page thins it");
    assert_eq!(of_document_1(m), before, "premise: and appends no entry of it");
    the_held_sweep_runs(m);
    claim_embedded_clean(m, "after the page and the sweep").await;
}

/// SWT-22, the first leg: an entry this member already holds is delivered again, after the bound has risen and before
/// the sweep reaches the document. The apply thins the stored document and gives the entry no new place in the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_entry_delivered_again_that_thins_the_document_brings_the_worker_back() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    let note = entries(&world.m)
        .into_iter()
        .rfind(|e| e.stamp.node == world.m.node_id() && e.doc_id == Some(one()))
        .expect("premise: M's own write of the note");
    hears_the_drop_with_its_sweep_held(&world);
    let m = &world.m;
    let mut worker = Worker::start(m);
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    claim_not_sent(m, &worker);
    assert_eq!(orders_mark(m), None, "premise: no mark is stored for the collection");
    let arrivals = || m.read_arrival_from(0, 100_000).unwrap().len();
    let held = arrivals();
    m.apply_batch(std::slice::from_ref(&note)).unwrap();
    assert_eq!(stored(m), doc! { "_id": 1i64, "note": KEPT }, "premise: the apply thins it");
    // The witnesses' writes are arrivals too: the count is read before the next one.
    assert_eq!(arrivals(), held, "premise: and the log takes nothing in");
    claim_embedded_clean(m, "with the sweep still held").await;
}

/// SWT-19: a vector made from the dropped life is held, and an entry stamped above the drop and below the record's
/// stamp thins the document as it is applied, which leaves the record's version where it was. What the drop takes here
/// gave the vector no text (a number in an embedded field), so the text stays as well, and the worker reads the vector as
/// current. (Where the thinning moves the text, the vector is of another text and is made again for that.) The sweep
/// then finds nothing to thin, and the vector goes with the shadow's own sweep: that removal is what must bring the
/// worker back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_removed_after_the_worker_read_it_as_current_brings_the_worker_back() {
    let world = a_dropped_life_whose_text_is(bson::Bson::Int64(7), |p| {
        set(p, "tag", "from the third member");
    });
    let late: Vec<OplogEntry> = own_writes(&world.p);
    assert_eq!(late.len(), 1, "premise: one write of the third member's: {late:?}");
    let dropped = world.the_drop[0].stamp.hlc;
    assert!(late[0].stamp.hlc > dropped, "premise: above the drop");
    let m = &world.m;
    let mut worker = Worker::start(m);
    assert!(eventually(|| !chunks(m).is_empty()).await, "premise: the document is embedded");
    worker.has_caught_up(m).await;
    let (provider, written) = worker.stop().await;
    hears_the_drop_walks_stopped(&world);
    assert_eq!(
        stored(m),
        doc! { "_id": 1i64, "text": 7i64, "note": KEPT },
        "premise: document 1 is not yet thinned"
    );
    let oldest_of_the_vector = || {
        records_of(m, "orders", &one())
            .into_iter()
            .map(|record| record.source_oldest)
            .collect::<Vec<_>>()
    };
    assert_eq!(chunks(m), [KEPT], "premise: the vector's text is the note alone");
    assert!(
        oldest_of_the_vector().iter().all(|oldest| oldest.is_some_and(|oldest| oldest <= dropped)),
        "premise: and it is made from what the drop ended: {:?}",
        oldest_of_the_vector()
    );
    let mut worker = Worker::run(m, provider, written);
    worker.has_caught_up(m).await;
    let version = stored_stamp(m);
    assert!(late[0].stamp.hlc < version, "premise: below the record's stamp");
    let mark = worker.provider.asked();
    m.apply_batch(&late).unwrap();
    assert_eq!(stored_stamp(m), version, "premise: the record's stamp stays");
    assert_eq!(stored(m).get("text"), None, "premise: and the document is thinned");
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    assert_eq!(
        (worker.provider.asked_since(mark), orders_mark(m), chunks(m).len()),
        (Vec::new(), None, 1),
        "premise: the worker read the vector as current, and nothing is marked"
    );
    m.reconcile_late_drops().unwrap();
    // The vector held until now has the same text, so its text cannot say whether the worker came back. The claim waits
    // on what only that brings: a new ask, and a vector made from what came after the drop.
    let brought_back = || {
        let held = records_of(m, "orders", &one())
            .into_iter()
            .map(|record| {
                (record.text, record.source_oldest.is_some_and(|oldest| oldest > dropped))
            })
            .collect::<Vec<_>>();
        (worker.provider.asked_since(mark), held)
    };
    let wanted = (vec![KEPT.to_string()], vec![(KEPT.to_string(), true)]);
    assert!(
        eventually(|| brought_back() == wanted).await,
        "CLAIM, after the vector is removed: the worker is brought back, asks for the note again, and the vector held is \
         made from what came after the drop: (asked, [(text, made after the drop)]) = {:?}",
        brought_back()
    );
}

// -- Text a drop removes while a batch waits for its provider -----------------------------------------------------

/// A batch whose call failed is held and sent again, for as long as the provider fails. A drop that bounds its text
/// arrives meanwhile and is swept. What is held is asked again at the send, and none of the removed text goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_batch_does_not_send_text_a_drop_removed_while_it_waited() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    let m = &world.m;
    m.create_collection("shop", "guard").unwrap();
    m.configure_vectors("shop", "guard", made_by_the_server(&["text"])).unwrap();
    let provider = Arc::new(Recorder::default());
    provider.failing.store(true, std::sync::atomic::Ordering::SeqCst);
    let _worker = Worker::run(m, Arc::clone(&provider), 0);
    until("premise: the call carrying the old text is made, and fails", || {
        provider.asked_since(0).iter().any(|text| text.contains(OLD_TEXT))
    })
    .await;
    m.apply_batch(&world.the_drop).unwrap();
    assert_eq!(
        stored(m),
        doc! { "_id": 1i64, "note": KEPT },
        "premise: the drop is swept while the batch is held"
    );
    assert_eq!(chunks(m), Vec::<String>::new(), "premise: nothing is stored");
    let mark = provider.asked();
    provider.failing.store(false, std::sync::atomic::Ordering::SeqCst);
    until("premise: the collection is embedded once the provider answers", || chunks(m) == [KEPT])
        .await;
    settled(&provider).await;
    let sent = provider.asked_since(mark);
    assert!(
        !sent.iter().any(|text| text.contains(OLD_TEXT)),
        "CLAIM: once the drop is swept the provider is never sent the removed text: {sent:?}"
    );
}

/// A page of `orders` from `from`, applied whole.
fn takes_a_page_of_orders(m: &Engine, from: &Engine) {
    let mut progress = kimmy_storage::SnapshotProgress::of_collection(orders_id());
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            m.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
}

/// How many entries of document 1 the log holds.
fn entries_of_document_1(e: &Engine) -> usize {
    entries(e).iter().filter(|x| x.collection == orders_id() && x.doc_id == Some(one())).count()
}

/// SWT-20, the fourth leg: the page that thins the document also brings a record of a write that lost, which this
/// member tells by an entry of its own naming the document. That entry brings the worker to nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loss_entry_naming_a_cleaned_document_does_not_stand_for_the_mark() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    let (q, _dq) = engine();
    let (r, _dr) = engine();
    for other in [&q, &r] {
        other.apply_batch(&entries(&world.m)).unwrap();
    }
    later();
    set(&q, "tag", "q");
    later();
    set(&r, "tag", "r");
    q.apply_batch(&own_writes(&r)).unwrap();
    hears_the_drop_with_its_sweep_held(&world);
    let m = &world.m;
    let mut worker = Worker::start(m);
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    claim_not_sent(m, &worker);
    assert_eq!(orders_mark(m), None, "premise: no mark is stored for the collection");
    let held = m.read_arrival_from(0, 100_000).unwrap().len();
    takes_a_page_of_orders(m, &q);
    let of_document_1: Vec<(OpKind, bool)> = m.read_arrival_from(0, 100_000).unwrap()[held..]
        .iter()
        .filter(|x| x.collection == orders_id() && x.doc_id == Some(one()))
        .map(|x| (x.kind, x.stamp.node == m.node_id()))
        .collect();
    assert!(
        !of_document_1.is_empty()
            && of_document_1.iter().all(|new| *new == (OpKind::LossRecord, true)),
        "premise: what the page adds to the log under document 1 is M's own loss entries: {of_document_1:?}"
    );
    assert_eq!(stored(m).get_str("text").ok(), None, "premise: the page thins it");
    claim_embedded_clean(m, "after the page, with the sweep still held").await;
}

// -- A string over a child of a dropped life ---------------------------------------------------------------------

const A_STRING: &str = "a string of the new life";

/// M made `shop.orders`, a `field` collection with vectors of `a`, after another member's drop of the name. It holds
/// document 1 with a child `a.x` written before the drop and, over it, a string at `a` written since by a member that
/// holds the document and never saw the child, so unset nothing. M has not heard the drop. Returns the string's write
/// too.
fn a_string_over_a_child_of_a_dropped_life() -> (Unheard, OplogEntry) {
    let (o, d_o) = engine();
    let (m, dm) = engine();
    let (w, dw) = engine();
    let first =
        o.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    o.insert(&first, doc! { "_id": 1i64 }).unwrap();
    // W takes the document before it has an `a`, and nothing of the child written next.
    w.apply_batch(&entries(&o)).unwrap();
    later();
    o.replace(&first, &one(), doc! { "a": { "x": OLD_TEXT } }, false).unwrap();
    let before_the_drop = entries(&o);
    later();
    assert!(o.drop_collection("shop", "orders").unwrap(), "premise: the drop");
    let the_drop: Vec<OplogEntry> = entries(&o)
        .into_iter()
        .filter(|e| e.kind == OpKind::DropCollection && e.collection == orders_id())
        .collect();
    assert_eq!(the_drop.len(), 1, "premise: one entry for the drop");
    later();
    m.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    m.configure_vectors("shop", "orders", made_by_the_server(&["a"])).unwrap();
    m.apply_batch(&before_the_drop).unwrap();
    later();
    assert_eq!(stored(&w), doc! { "_id": 1i64 }, "premise: W holds the document with no `a`");
    set(&w, "a", A_STRING);
    let string = own_writes(&w);
    assert_eq!(string.len(), 1, "premise: one write of the string's writer: {string:?}");
    m.apply_batch(&string).unwrap();
    assert_eq!(stored(&m), doc! { "_id": 1i64, "a": A_STRING }, "premise: the string shows");
    assert!(
        oldest_of_a(&m).is_some_and(|oldest| oldest <= the_drop[0].stamp.hlc),
        "premise: and under it the state still holds a cell from before the drop"
    );
    let string = string[0].clone();
    (Unheard { m, p: w, the_drop, _dirs: [d_o, dm, dw] }, string)
}

/// The oldest cell of what a vector of `a` would be made from, as stored.
fn oldest_of_a(m: &Engine) -> Option<Hlc> {
    m.read_source(&orders_of(m), &one(), &["a".to_string()]).unwrap().expect("premise").oldest
}

/// M hears the drop with the sweep held, and a worker holds document 1 back for the hidden cell alone.
async fn held_back_for_the_hidden_child(world: &Unheard) -> Worker {
    hears_the_drop_walks_stopped(world);
    let (m, dropped) = (&world.m, world.the_drop[0].stamp.hlc);
    assert_eq!(stored(m), doc! { "_id": 1i64, "a": A_STRING }, "premise: the string shows");
    assert!(
        oldest_of_a(m).is_some_and(|oldest| oldest <= dropped),
        "premise: the state holds a cell under `a` from before the drop"
    );
    let mut worker = Worker::start(m);
    worker.has_caught_up(m).await;
    settled(&worker.provider).await;
    assert_eq!(worker.provider.asked_since(0), Vec::<String>::new(), "premise: nothing is sent");
    claim_not_sent(m, &worker);
    assert_eq!(orders_mark(m), None, "premise: no mark is stored for the collection");
    worker
}

/// The hidden cell is gone, and nothing a reader sees has moved.
fn only_the_state_moved(world: &Unheard) {
    let m = &world.m;
    assert_eq!(
        stored(m),
        doc! { "_id": 1i64, "a": A_STRING },
        "premise: the document is unchanged"
    );
    assert!(
        oldest_of_a(m).is_some_and(|oldest| oldest > world.the_drop[0].stamp.hlc),
        "premise: and nothing under `a` is from before the drop"
    );
}

/// SWT-20, the third leg: the page thins only what is hidden.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_that_cleans_only_the_hidden_state_brings_the_worker_back() {
    let (world, _) = a_string_over_a_child_of_a_dropped_life();
    let (q, _dq) = engine();
    q.apply_batch(&entries(&world.m)).unwrap();
    let worker = held_back_for_the_hidden_child(&world).await;
    let m = &world.m;
    let before = entries_of_document_1(m);
    takes_a_page_of_orders(m, &q);
    assert_eq!(entries_of_document_1(m), before, "premise: the page appends no entry of it");
    only_the_state_moved(&world);
    claim_embedded_as(m, A_STRING, "after the page, with the sweep still held").await;
    drop(worker);
}

/// SWT-22, the second leg: the string's own write, held, is delivered again. The apply thins only what is hidden.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_entry_that_cleans_only_the_hidden_state_brings_the_worker_back() {
    let (world, string) = a_string_over_a_child_of_a_dropped_life();
    let worker = held_back_for_the_hidden_child(&world).await;
    let m = &world.m;
    let arrivals = || m.read_arrival_from(0, 100_000).unwrap().len();
    let held = arrivals();
    m.apply_batch(std::slice::from_ref(&string)).unwrap();
    assert_eq!(arrivals(), held, "premise: the log takes nothing in");
    only_the_state_moved(&world);
    claim_embedded_as(m, A_STRING, "with the sweep still held").await;
    drop(worker);
}

// -- A mark and the scan it asks for -------------------------------------------------------------------------------

/// M's `shop.orders`, whose vectors the server makes of `text`, holds `documents` written before the worker's saved
/// position, so that only a scan finds them. `shop.guard` is there for the worker's witnesses.
fn documents_only_a_scan_finds(documents: &[&str]) -> (Arc<Engine>, tempfile::TempDir) {
    let (m, dm) = engine();
    for name in ["guard", "orders"] {
        m.create_collection("shop", name).unwrap();
        m.configure_vectors("shop", name, made_by_the_server(&["text"])).unwrap();
    }
    for (id, text) in documents.iter().enumerate() {
        m.insert(&orders_of(&m), doc! { "_id": id as i64 + 1, "text": *text }).unwrap();
    }
    let newest = entries(&m).pop().expect("premise: an entry");
    m.put_consumer_position(CONSUMER, ResumeToken::new(newest.stamp.hlc, newest.stamp.origin()))
        .unwrap();
    (m, dm)
}

fn vectors_of(m: &Engine, id: i64) -> usize {
    records_of(m, "orders", &DocId::Int64(id)).len()
}

/// SWT-8 (a): while a scan runs, the store marks the collection again for a document the scan has passed. The scan
/// ends by forgetting the mark it ran for, and that one stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mark_written_behind_a_running_scan_is_scanned_for_again() {
    let (m, _dm) = documents_only_a_scan_finds(&["first", "second"]);
    m.put_vector_rescan(orders_id(), false).unwrap();
    let provider = Arc::new(Recorder::default());
    let behind = Arc::clone(&m);
    let written = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = Arc::clone(&written);
    *provider.during.lock().unwrap() = Some((
        "second",
        Box::new(move || {
            let shadow = behind
                .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
                .unwrap();
            let parent = behind.get_collection("shop", "orders").unwrap();
            let removed =
                behind.delete_vectors_of_a_client(&parent, &shadow, &DocId::Int64(1)).unwrap();
            behind.put_vector_rescan(orders_id(), false).unwrap();
            seen.store(removed == 1, std::sync::atomic::Ordering::SeqCst);
            false
        }),
    ));
    let one_at_a_time = BatchSettings { max_chunks: 1, ..BatchSettings::default() };
    let mut worker = Worker::run_in_batches(&m, provider, 0, one_at_a_time);
    until("premise: the scan embeds the second document", || vectors_of(&m, 2) == 1).await;
    assert!(
        written.load(std::sync::atomic::Ordering::SeqCst),
        "premise: the first had its vector, which went during the second's call, and the mark was written then"
    );
    worker.has_caught_up(&m).await;
    assert!(
        eventually(|| vectors_of(&m, 1) == 1).await,
        "CLAIM: the collection is scanned again, and the first document has its vector"
    );
}

/// SWT-8 (c): the store marks the collection after the worker last looked, and the batch then at the provider fails and
/// is held. The mark the worker writes for the held batch replaces the store's, which it had not read: the scan the
/// store asked for is still run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mark_the_worker_replaces_unread_is_still_scanned_for() {
    let (m, _dm) = documents_only_a_scan_finds(&["only a scan finds this one"]);
    let provider = Arc::new(Recorder::default());
    let store = Arc::clone(&m);
    *provider.during.lock().unwrap() = Some((
        "written while the worker runs",
        Box::new(move || {
            store.put_vector_rescan(orders_id(), false).unwrap();
            true
        }),
    ));
    let mut worker = Worker::run(&m, Arc::clone(&provider), 0);
    worker.has_caught_up(&m).await;
    assert_eq!((vectors_of(&m, 1), orders_mark(&m)), (0, None), "premise: no scan is owed");
    m.insert(&orders_of(&m), doc! { "_id": 2i64, "text": "written while the worker runs" })
        .unwrap();
    until("premise: the held batch goes through when it is sent again", || vectors_of(&m, 2) == 1)
        .await;
    assert!(
        provider.during.lock().unwrap().is_none(),
        "premise: the mark was written during the call that failed"
    );
    worker.has_caught_up(&m).await;
    assert!(
        eventually(|| vectors_of(&m, 1) == 1).await,
        "CLAIM: the collection is scanned, and the document only a scan finds has its vector"
    );
}

/// A batch the provider refuses for good is taken apart and its documents sent one by one. A drop that bounds one of
/// them arrives after the batch was refused: that document is asked again before it is sent alone, and is not sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_taken_apart_does_not_send_text_a_drop_removed_meanwhile() {
    let world = a_document_of_a_dropped_life_written_since(|_| {});
    let m = &world.m;
    later();
    m.insert(&orders_of(m), doc! { "_id": 0i64, "text": "made after the drop" }).unwrap();
    m.create_collection("shop", "guard").unwrap();
    m.configure_vectors("shop", "guard", made_by_the_server(&["text"])).unwrap();
    // Past every entry of `orders`: one scan reads both documents, in one batch.
    let newest = entries(m).pop().expect("premise: an entry");
    m.put_consumer_position(CONSUMER, ResumeToken::new(newest.stamp.hlc, newest.stamp.origin()))
        .unwrap();
    m.put_vector_rescan(orders_id(), false).unwrap();
    let provider = Arc::new(Recorder::default());
    provider.refuses_batches.store(true, std::sync::atomic::Ordering::SeqCst);
    let (hearing, the_drop) = (Arc::clone(m), world.the_drop.clone());
    *provider.during.lock().unwrap() = Some((
        "made after the drop",
        Box::new(move || {
            hearing.apply_batch(&the_drop).unwrap();
            false
        }),
    ));
    let _worker = Worker::run(m, Arc::clone(&provider), 0);
    until("premise: the other document is embedded alone", || {
        !records_of(m, "orders", &DocId::Int64(0)).is_empty()
    })
    .await;
    settled(&provider).await;
    let batch: Vec<String> = provider.asked_since(0).into_iter().take(2).collect();
    assert!(
        batch[0] == "made after the drop" && batch[1].contains(OLD_TEXT),
        "premise: the first call is the batch of both, the document with the old text second: {batch:?}"
    );
    assert!(provider.during.lock().unwrap().is_none(), "premise: the drop arrived during it");
    assert_eq!(stored(m), doc! { "_id": 1i64, "note": KEPT }, "premise: and is swept");
    let after_the_batch = provider.asked_since(2);
    assert!(
        !after_the_batch.iter().any(|text| text.contains(OLD_TEXT)),
        "CLAIM: the document is never sent alone with the removed text: {after_the_batch:?}"
    );
}

/// SWT-8 (b), the worker's half: a mark that asks for a forced scan is forced still when a new run of the worker takes
/// it, though the store marked the collection for a check after it. What a force changes is how a vector with no
/// configuration fingerprint is read where none is recorded for the collection: a check takes it as current by its
/// version, a forced scan asks the provider for the document again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forced_mark_is_scanned_by_force_by_a_new_run() {
    let (m, _dm) = documents_only_a_scan_finds(&[ORIGINAL]);
    // A vector stored by hand: of the stored version, with no fingerprint.
    the_client_puts_a_vector(&m);
    assert_eq!(
        records_of(&m, "orders", &one()).iter().map(|r| r.config).collect::<Vec<_>>(),
        [None],
        "premise: the vector has no fingerprint"
    );
    assert_eq!(m.vector_fingerprint(orders_id()).unwrap(), None, "premise: and none is recorded");
    m.put_vector_rescan(orders_id(), true).unwrap();
    m.put_vector_rescan(orders_id(), false).unwrap();
    assert_eq!(orders_mark(&m).map(|(force, _)| force), Some(true), "premise: still forced");
    let provider = Arc::new(Recorder::default());
    let mut worker = Worker::run(&m, Arc::clone(&provider), 0);
    assert!(
        eventually(|| provider.asked_since(0) == [ORIGINAL]).await,
        "CLAIM: the provider is asked for the document again: {:?}",
        provider.asked_since(0)
    );
    worker.has_caught_up(&m).await;
}

// -- What a delete takes of a document's vectors ------------------------------------------------------------------

/// A client's vector of document 1 as it is stored: with no configuration fingerprint.
fn the_client_puts_a_vector(m: &Engine) {
    let shadow = m
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let record = VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: stored_stamp(m),
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: lives_of(m),
        marker: false,
        set: m.new_vector_set(),
        source_oldest: None,
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "the client's".to_string(),
        config: None,
        text_fp: None,
    };
    assert_eq!(m.put_vectors(&shadow, &one(), &[record]).unwrap(), 1, "premise: stored");
}

/// The worker is held back while document 1 is deleted and its `_id` inserted again. It reads the delete with a live
/// record under it.
async fn deleted_and_inserted_again(m: &Arc<Engine>, mut worker: Worker, refused: bool) -> Worker {
    worker.has_caught_up(m).await;
    let (provider, written) = worker.stop().await;
    m.delete(&orders_of(m), &one()).unwrap();
    later();
    m.insert(&orders_of(m), doc! { "_id": 1i64, "text": NEW }).unwrap();
    if refused {
        *provider.refuses.lock().unwrap() = Some(NEW);
    }
    Worker::run(m, provider, written)
}

/// SWT-15: the provider refuses the new document, so nothing is made that would replace the deleted one's vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_read_after_a_new_insert_still_takes_the_deleted_documents_vector() {
    let (m, _dm) = engine();
    m.create_collection("shop", "orders").unwrap();
    m.configure_vectors("shop", "orders", made_by_the_server(&["text"])).unwrap();
    let worker = Worker::start(&m);
    m.insert(&orders_of(&m), doc! { "_id": 1i64, "text": ORIGINAL }).unwrap();
    until("premise: the first document is embedded", || chunks(&m) == [ORIGINAL]).await;
    let mark = worker.provider.asked();
    let mut worker = deleted_and_inserted_again(&m, worker, true).await;
    worker.has_caught_up(&m).await;
    settled(&worker.provider).await;
    assert!(
        worker.provider.asked_since(mark).iter().any(|text| text == NEW),
        "premise: the provider is asked with the new document, and refuses it"
    );
    assert_eq!(chunks(&m), Vec::<String>::new(), "CLAIM: nothing of the deleted document is held");
}

/// SWT-15 for a client's vectors: the client has put none for the new document.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_read_after_a_new_insert_still_takes_a_clients_vector_of_the_deleted_one() {
    let (m, _dm) = engine();
    m.create_collection("shop", "orders").unwrap();
    m.configure_vectors("shop", "orders", supplied_by_the_client(&["text"])).unwrap();
    m.insert(&orders_of(&m), doc! { "_id": 1i64, "text": ORIGINAL }).unwrap();
    the_client_puts_a_vector(&m);
    let worker = Worker::start(&m);
    let mut worker = deleted_and_inserted_again(&m, worker, false).await;
    worker.has_caught_up(&m).await;
    assert_eq!(chunks(&m), Vec::<String>::new(), "CLAIM: nothing of the deleted document is held");
}

/// SWT-17: under merge policy `field` an edit from a member that had not heard a delete, stamped above it, shows until
/// the delete arrives, and is vectored meanwhile. The delete then removes the document, and every vector of it goes,
/// the one made from the newer edit with the rest.
async fn a_delete_that_removes_the_document(config: VectorConfig) {
    let by_the_client = !config.provider.embeds_server_side();
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (c, _dc) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", config).unwrap();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": ORIGINAL }).unwrap();
    for other in [&b, &c] {
        other.apply_batch(&entries(&a)).unwrap();
    }
    later();
    b.delete(&orders_of(&b), &one()).unwrap();
    later();
    set(&c, "text", NEW);
    let (deletion, edit) = (own_writes(&b), own_writes(&c));
    assert_eq!((deletion.len(), edit.len()), (1, 1), "premise: one write each");
    assert!(edit[0].stamp.hlc > deletion[0].stamp.hlc, "premise: the edit is above the delete");
    let mut worker = Worker::start(&a);
    worker.has_caught_up(&a).await;
    a.apply_batch(&edit).unwrap();
    if by_the_client {
        the_client_puts_a_vector(&a);
    } else {
        until("premise: the edit is embedded", || chunks(&a) == [NEW]).await;
    }
    let made_from: Vec<Hlc> =
        records_of(&a, "orders", &one()).into_iter().map(|chunk| chunk.source_hlc).collect();
    assert_eq!(made_from, [edit[0].stamp.hlc], "premise: its vector is of the edit's version");
    a.apply_batch(&deletion).unwrap();
    assert_eq!(a.get(&orders_of(&a), &one()).unwrap(), None, "premise: the document is gone");
    worker.has_caught_up(&a).await;
    assert_eq!(chunks(&a), Vec::<String>::new(), "CLAIM: no vector of the document is held");
}

/// The leg a build that removes only the older vectors fails on: nothing else takes a client's vector.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_removes_a_document_takes_every_vector_of_it_a_clients() {
    a_delete_that_removes_the_document(supplied_by_the_client(&["text"])).await;
}

/// A guard of the outcome where the server makes the vectors: the worker's own look at the record removes them too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_delete_that_removes_a_document_leaves_no_vector_the_server_made() {
    a_delete_that_removes_the_document(made_by_the_server(&["text"])).await;
}

// -- An edit that moves no stamp still has the vector made again -------------------------------------------------
//
// Under merge policy `field` a record's stamp is the newest write merged into it. An older edit of the embedded text
// that arrives after a newer edit of another field changes the text and leaves the stamp, so the stamp alone cannot
// say that a vector is out of date.

fn shadow_id() -> CollectionId {
    CollectionId::derive("shop", &kimmy_core::vector_meta::shadow_name("orders"))
}

/// What a member wrote itself to the vector collection of `orders`.
fn own_vector_writes(e: &Engine) -> Vec<OplogEntry> {
    entries(e)
        .into_iter()
        .filter(|entry| entry.collection == shadow_id() && entry.stamp.node == e.node_id())
        .collect()
}

/// The text a written row of a vector collection holds. `None` for a removal.
fn text_written(entry: &OplogEntry) -> Option<String> {
    let row: Document = bson::deserialize_from_slice(entry.body.as_ref()?).expect("premise: a row");
    Some(row.get_str("text").expect("premise: a row of a vector collection").to_string())
}

/// A pull of one collection's pages, applied whole, and the collection of every document and removal they carried.
fn takes_pages(
    into: &Engine,
    from: &Engine,
    mut progress: kimmy_storage::SnapshotProgress,
) -> Vec<CollectionId> {
    let mut carried = Vec::new();
    let mut pages_applied = 0;
    while !progress.is_complete() {
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        carried.extend(page.documents.iter().map(|row| row.collection));
        carried.extend(page.deleted_documents.iter().map(|row| row.collection));
        kimmy_storage::test_pull::counted(
            &mut pages_applied,
            8,
            into.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap(),
        );
    }
    carried
}

/// A page of `orders` alone: none of its vectors.
fn takes_a_page_of_orders_alone(m: &Engine, from: &Engine) {
    let of_orders = kimmy_storage::SnapshotProgress::of_collection(orders_id());
    let carried = takes_pages(m, from, of_orders);
    assert!(
        !carried.is_empty() && carried.iter().all(|collection| *collection == orders_id()),
        "premise: the page carries rows of `orders` and no vector: {carried:?}"
    );
}

/// A holds a later edit of another field and a vector made at that record's stamp, of the older text. B's edit of the
/// text, the older of the two, is still to come to A.
async fn an_older_edit_of_the_text_still_to_come() -> (Pair, Hlc) {
    let mut p = pair(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).await;
    set(&p.b, "text", NEW);
    later();
    set(&p.a, "tag", "y");
    let record = stored_stamp(&p.a);
    until("premise: A's worker embeds the document at its new stamp", || {
        let held = records_of(&p.a, "orders", &one());
        held.len() == 1 && held[0].text == ORIGINAL && held[0].source_hlc == record
    })
    .await;
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    assert!(p.a.vector_rescans().unwrap().is_empty(), "premise: no mark is stored");
    (p, record)
}

fn the_older_edit_is_taken(a: &Engine, record: Hlc) {
    assert_eq!(
        (stored_text(a).as_deref(), stored(a).get_str("tag").ok(), stored_stamp(a)),
        (Some(NEW), Some("y"), record),
        "premise: A holds both edits, under the later one's stamp"
    );
}

async fn claim_the_vector_is_of_the_stored_text(a: &Engine, worker: &mut Worker, mark: usize) {
    worker.has_caught_up(a).await;
    settled(&worker.provider).await;
    assert_eq!(
        (worker.provider.asked_since(mark).contains(&NEW.to_string()), chunks(a)),
        (true, vec![NEW.to_string()]),
        "CLAIM: the provider is given the stored text, and the document's vector is of it"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_edit_of_the_text_that_arrives_last_is_embedded_by_its_entry() {
    let (mut p, record) = an_older_edit_of_the_text_still_to_come().await;
    let mark = p.worker.provider.asked();
    pull(&p.a, &p.b, p.b_addr).await;
    the_older_edit_is_taken(&p.a, record);
    claim_the_vector_is_of_the_stored_text(&p.a, &mut p.worker, mark).await;
}

/// The same edit, taken while no worker runs, and its entry collected before one runs again, so that only the scan
/// can find the document. **The lost position is made by hand:** a token of A's own that names an entry its log does
/// not hold, which a new run answers by scanning. **The retention pass is run by hand,** at a time past every entry's
/// retention; it keeps the log's newest entry, so a write to another collection is made first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_edit_of_the_text_is_embedded_after_a_lost_position() {
    let (p, record) = an_older_edit_of_the_text_still_to_come().await;
    let Pair { a, b, b_addr, worker, _dirs, .. } = p;
    let (provider, written) = worker.stop().await;
    pull(&a, &b, b_addr).await;
    the_older_edit_is_taken(&a, record);
    later();
    a.create_collection("shop", "elsewhere").unwrap();
    let a_year_on = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap()
        + Duration::from_secs(365 * 24 * 60 * 60);
    a.collect_garbage_at(
        u64::try_from(a_year_on.as_millis()).unwrap(),
        kimmy_storage::RetentionPolicy::new(24 * 60 * 60, 24 * 60 * 60),
    )
    .unwrap();
    assert_eq!(entries_of_document_1(&a), 0, "premise: no entry of the document is left");
    assert!(a.vector_rescans().unwrap().is_empty(), "premise: and no mark is stored");
    let own = a.origin();
    let lost = Stamp::new(Hlc::new(1, 0), own.node, own.epoch);
    assert!(!a.has_oplog_entry(&lost).unwrap(), "premise: the log holds no such entry");
    a.put_consumer_position(CONSUMER, ResumeToken::issued(lost, own, VersionVector::new()))
        .unwrap();
    let mark = provider.asked();
    let mut worker = Worker::run(&a, provider, written);
    claim_the_vector_is_of_the_stored_text(&a, &mut worker, mark).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_edit_of_the_text_taken_by_a_page_is_embedded() {
    let (mut p, record) = an_older_edit_of_the_text_still_to_come().await;
    let of_the_document = entries_of_document_1(&p.a);
    let mark = p.worker.provider.asked();
    takes_a_page_of_orders_alone(&p.a, &p.b);
    the_older_edit_is_taken(&p.a, record);
    assert_eq!(entries_of_document_1(&p.a), of_the_document, "premise: and no entry of it");
    claim_the_vector_is_of_the_stored_text(&p.a, &mut p.worker, mark).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_replaced_by_an_older_edit_during_the_provider_call_is_not_stored() {
    let mut p = pair(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).await;
    set(&p.b, "text", NEW);
    let edit = own_writes(&p.b);
    assert_eq!(edit.len(), 1, "premise: one write of B's own: {edit:?}");
    later();
    // The vector rows A held when it took the edit, set by the call it took it in.
    let held_at_the_edit: Arc<Mutex<Option<Vec<Stamp>>>> = Arc::default();
    let (a, seen) = (Arc::clone(&p.a), Arc::clone(&held_at_the_edit));
    *p.worker.provider.during.lock().unwrap() = Some((
        ORIGINAL,
        Box::new(move || {
            a.apply_batch(&edit).unwrap();
            *seen.lock().unwrap() =
                Some(own_vector_writes(&a).iter().map(|entry| entry.stamp).collect());
            false
        }),
    ));
    let mark = p.worker.provider.asked();
    set(&p.a, "tag", "y");
    let record = stored_stamp(&p.a);
    until("premise: A takes the edit during a call", || held_at_the_edit.lock().unwrap().is_some())
        .await;
    the_older_edit_is_taken(&p.a, record);
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    assert_eq!(
        p.worker.provider.asked_since(mark).first().map(String::as_str),
        Some(ORIGINAL),
        "premise: the call in flight carried the old text"
    );
    let before = held_at_the_edit.lock().unwrap().clone().unwrap();
    let stored_after: Vec<String> = own_vector_writes(&p.a)
        .iter()
        .filter(|entry| !before.contains(&entry.stamp))
        .filter_map(text_written)
        .collect();
    assert!(
        !stored_after.contains(&ORIGINAL.to_string()),
        "CLAIM: no vector of the replaced text is stored after the edit: {stored_after:?}"
    );
    assert_eq!(chunks(&p.a), [NEW], "CLAIM: and the document's vector is of the stored text");
}

// -- A vector that comes from another member ----------------------------------------------------------------------

/// How another member's vector rows reach the owner.
#[derive(Clone, Copy, Debug)]
enum Route {
    Entry,
    Page,
    Converge,
}

fn hands_over(o: &Engine, l: &Engine, route: Route, rows: &[OplogEntry]) {
    match route {
        Route::Entry => {
            o.apply_batch(rows).unwrap();
        }
        Route::Page => {
            let pages = kimmy_storage::SnapshotProgress::of_collection(shadow_id());
            takes_pages(o, l, pages);
        }
        Route::Converge => {
            let pages = kimmy_storage::SnapshotProgress::of_collection_converging(
                shadow_id(),
                VersionVector::new(),
            );
            takes_pages(o, l, pages);
        }
    }
}

/// O, which owns, L, which lags, and W, which writes. W's edits of the text are older than O's edit of another field.
struct Three {
    o: Arc<Engine>,
    l: Arc<Engine>,
    w: Arc<Engine>,
    _dirs: [tempfile::TempDir; 3],
}

fn three_that_hold(document: Document) -> Three {
    let (o, d_o) = engine();
    let (l, d_l) = engine();
    let (w, d_w) = engine();
    o.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    o.configure_vectors("shop", "orders", made_by_the_server(&["text"])).unwrap();
    o.insert(&orders_of(&o), document).unwrap();
    l.apply_batch(&entries(&o)).unwrap();
    w.apply_batch(&entries(&o)).unwrap();
    later();
    Three { o, l, w, _dirs: [d_o, d_l, d_w] }
}

/// O edits another field, L takes that edit, and O takes what W wrote before it. -> O's stamp, which L stores too.
fn o_edits_another_field_and_takes_ws_writes(three: &Three, ws: &[OplogEntry]) -> Hlc {
    later();
    set(&three.o, "tag", "y");
    let record = stored_stamp(&three.o);
    let edit: Vec<OplogEntry> =
        own_writes(&three.o).into_iter().filter(|entry| entry.stamp.hlc == record).collect();
    assert_eq!(edit.len(), 1, "premise: O's one edit: {edit:?}");
    three.l.apply_batch(&edit).unwrap();
    three.o.apply_batch(ws).unwrap();
    assert_eq!(
        (stored_text(&three.o).as_deref(), stored_stamp(&three.o), stored_stamp(&three.l)),
        (Some(NEW), record, record),
        "premise: O holds both edits, and L stores the same stamp"
    );
    record
}

/// O's worker, started once O holds both edits, with its vector of the text O stores.
async fn o_embeds(o: &Arc<Engine>) -> Worker {
    let mut worker = Worker::start(o);
    until("premise: O's worker embeds the stored text", || chunks(o) == [NEW]).await;
    worker.has_caught_up(o).await;
    settled(&worker.provider).await;
    worker
}

/// O's vector is of the text it stores; L's rows reach it; O's document and its stamp do not move.
async fn claim_os_vector_ends_of_its_text(
    three: &Three,
    mut worker: Worker,
    route: Route,
    ls: &[OplogEntry],
) {
    let o = &three.o;
    until("premise: O has no mark left", || o.vector_rescans().unwrap().is_empty()).await;
    let held = (stored(o), stored_stamp(o));
    let theirs = ls.last().expect("premise: a row of L's").stamp;
    assert!(
        own_vector_writes(o).iter().all(|entry| entry.stamp < theirs),
        "premise: L's row is newer than every vector row O wrote"
    );
    hands_over(o, &three.l, route, ls);
    assert!(o.has_oplog_entry(&theirs).unwrap(), "premise: O takes L's row ({route:?})");
    assert_eq!((stored(o), stored_stamp(o)), held, "premise: O's document does not move");
    worker.has_caught_up(o).await;
    settled(&worker.provider).await;
    assert_eq!(chunks(o), [NEW], "CLAIM: O's vector ends of the text O stores ({route:?})");
}

/// L's worker embeds the text L stores, which lacks W's edit, at O's stamp. Its vector is then handed to O.
async fn a_lagging_members_vector_reaches_the_owner(route: Route) {
    let three = three_that_hold(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" });
    set(&three.w, "text", NEW);
    let record = o_edits_another_field_and_takes_ws_writes(&three, &own_writes(&three.w));
    assert_eq!(stored_text(&three.l).as_deref(), Some(ORIGINAL), "premise: L lacks W's edit");
    let worker = o_embeds(&three.o).await;
    later();
    let mut ls_worker = Worker::start(&three.l);
    until("premise: L's worker embeds the text L stores", || {
        let held = records_of(&three.l, "orders", &one());
        held.len() == 1 && held[0].text == ORIGINAL && held[0].source_hlc == record
    })
    .await;
    ls_worker.has_caught_up(&three.l).await;
    ls_worker.stop().await;
    let rows = own_vector_writes(&three.l);
    claim_os_vector_ends_of_its_text(&three, worker, route, &rows).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_of_an_older_text_that_arrives_by_its_entry_is_made_again() {
    a_lagging_members_vector_reaches_the_owner(Route::Entry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_of_an_older_text_that_arrives_by_a_page_is_made_again() {
    a_lagging_members_vector_reaches_the_owner(Route::Page).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_of_an_older_text_that_arrives_by_a_converging_page_is_made_again() {
    a_lagging_members_vector_reaches_the_owner(Route::Converge).await;
}

/// L holds an earlier vector and, of W's two edits, the first alone, which empties the text. L's worker removes its
/// vector, and the removal is then handed to O, which stores the text W wrote second.
async fn a_lagging_members_removal_reaches_the_owner(route: Route) {
    let three = three_that_hold(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" });
    let mut ls_worker = Worker::start(&three.l);
    until("premise: L's worker embeds the document", || chunks(&three.l) == [ORIGINAL]).await;
    ls_worker.has_caught_up(&three.l).await;
    let (provider, written) = ls_worker.stop().await;
    later();
    set(&three.w, "text", "");
    let emptied = own_writes(&three.w);
    assert_eq!(emptied.len(), 1, "premise: W's first edit: {emptied:?}");
    later();
    set(&three.w, "text", NEW);
    o_edits_another_field_and_takes_ws_writes(&three, &own_writes(&three.w));
    three.l.apply_batch(&emptied).unwrap();
    assert_eq!(stored_text(&three.l).as_deref(), Some(""), "premise: L stores no text");
    let worker = o_embeds(&three.o).await;
    later();
    let ls_worker = Worker::run(&three.l, provider, written);
    until("premise: L's worker removes its vector", || chunks(&three.l).is_empty()).await;
    ls_worker.stop().await;
    let removals: Vec<OplogEntry> = own_vector_writes(&three.l)
        .into_iter()
        .filter(|entry| text_written(entry).as_deref() == Some(""))
        .collect();
    assert_eq!(removals.len(), 1, "premise: one removal of L's, its empty set: {removals:?}");
    claim_os_vector_ends_of_its_text(&three, worker, route, &removals).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_by_a_lagging_member_that_arrives_by_its_entry_is_made_good() {
    a_lagging_members_removal_reaches_the_owner(Route::Entry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_by_a_lagging_member_that_arrives_by_a_page_is_made_good() {
    a_lagging_members_removal_reaches_the_owner(Route::Page).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removal_by_a_lagging_member_that_arrives_by_a_converging_page_is_made_good() {
    a_lagging_members_removal_reaches_the_owner(Route::Converge).await;
}

// -- A set with a chunk of each of two texts ----------------------------------------------------------------------

/// A set of two chunks, **MADE BY HAND**: chunk 0 of the text the document stores and chunk 1 of the one it is about
/// to store, both at the record's stamp.
fn stores_a_mixed_set(a: &Engine) {
    let shadow = a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let stamp = a.document_stamp(&orders_of(a), &one()).unwrap().expect("premise: document 1");
    let record = stamp.hlc;
    let config = orders_of(a).vector.expect("premise: configured").fingerprint();
    // One set, minted now, so that it replaces the set the worker made.
    let set = a.new_vector_set();
    let chunk = |chunk: u32, text: &str| VectorRecord {
        source: one(),
        chunk,
        source_hlc: record,
        source_node: stamp.node,
        source_epoch: stamp.epoch,
        source_lives: lives_of(a),
        marker: false,
        set,
        source_oldest: Some(record),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: text.into(),
        config: Some(config),
        text_fp: Some(text_fingerprint(text)),
    };
    a.put_vectors(&shadow, &one(), &[chunk(0, ORIGINAL), chunk(1, NEW)]).unwrap();
    assert_eq!(chunks(a), [ORIGINAL, NEW], "premise: the mixed set is stored");
}

/// How many chunks of document 1's set are of the version `a` stores: its stamp, its text and the configuration.
fn current_chunks(a: &Engine) -> usize {
    let config = orders_of(a).vector.expect("premise: configured");
    let document = a.get(&orders_of(a), &one()).unwrap().expect("premise: the document");
    let version = source_version(stored_stamp(a), &document, &config);
    records_of(a, "orders", &one())
        .iter()
        .filter(|record| !record.is_stale(version, config.fingerprint(), Unstamped::ByVersion))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_with_one_chunk_of_the_new_text_is_made_again_after_a_page() {
    let (mut p, record) = an_older_edit_of_the_text_still_to_come().await;
    stores_a_mixed_set(&p.a);
    takes_a_page_of_orders_alone(&p.a, &p.b);
    the_older_edit_is_taken(&p.a, record);
    assert_eq!(current_chunks(&p.a), 1, "premise: one chunk of the two is current after the page");
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    assert_eq!(chunks(&p.a), [NEW], "CLAIM: every chunk ends of the stored text");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_set_that_turns_mixed_during_the_provider_call_is_made_again() {
    let mut p = pair(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).await;
    set(&p.b, "text", NEW);
    later();
    let done: Arc<Mutex<Option<usize>>> = Arc::default();
    let (a, b, seen) = (Arc::clone(&p.a), Arc::clone(&p.b), Arc::clone(&done));
    *p.worker.provider.during.lock().unwrap() = Some((
        ORIGINAL,
        Box::new(move || {
            stores_a_mixed_set(&a);
            takes_a_page_of_orders_alone(&a, &b);
            *seen.lock().unwrap() = Some(current_chunks(&a));
            false
        }),
    ));
    let mark = p.worker.provider.asked();
    set(&p.a, "tag", "y");
    let record = stored_stamp(&p.a);
    until("premise: the set turns mixed and A takes the page during a call", || {
        done.lock().unwrap().is_some()
    })
    .await;
    assert_eq!(
        *done.lock().unwrap(),
        Some(1),
        "premise: one chunk of the two is current after the page"
    );
    the_older_edit_is_taken(&p.a, record);
    p.worker.has_caught_up(&p.a).await;
    settled(&p.worker.provider).await;
    assert_eq!(
        p.worker.provider.asked_since(mark).first().map(String::as_str),
        Some(ORIGINAL),
        "premise: the call in flight carried the old text"
    );
    assert_eq!(chunks(&p.a), [NEW], "CLAIM: every chunk ends of the stored text");
}

// -- A document left with no text -----------------------------------------------------------------------------------

/// The mark is read by its sequence, with no worker running, so a mark made and cleared would be seen.
#[test]
fn a_page_that_leaves_a_document_with_no_text_and_no_vector_stores_no_mark() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", made_by_the_server(&["text"])).unwrap();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" }).unwrap();
    b.apply_batch(&entries(&a)).unwrap();
    later();
    set(&b, "text", "");
    later();
    set(&a, "tag", "y");
    let record = stored_stamp(&a);
    assert!(chunks(&a).is_empty(), "premise: no vector of the document is held");
    let marks = a.vector_rescan_sequence().unwrap();
    takes_a_page_of_orders_alone(&a, &b);
    assert_eq!(
        (stored_text(&a).as_deref(), stored_stamp(&a)),
        (Some(""), record),
        "premise: the page empties the text, and the stamp stays"
    );
    assert_eq!(a.vector_rescan_sequence().unwrap(), marks, "CLAIM: no mark is stored");
}

// -- The lagging new owner ----------------------------------------------------------------------------------------

/// L comes to own while it lacks W's edit of the text, at the stamp it shares with O. Handed O's vector of the newer
/// text, L makes its own of the older one over it, rightly by what it stores; the edit it lacked then reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_new_owner_ends_with_the_newer_text_once_the_edit_reaches_it() {
    let three = three_that_hold(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" });
    set(&three.w, "text", NEW);
    let ws = own_writes(&three.w);
    let record = o_edits_another_field_and_takes_ws_writes(&three, &ws);
    let mut ls_worker = Worker::start(&three.l);
    until("premise: L's worker embeds the text L stores", || chunks(&three.l) == [ORIGINAL]).await;
    ls_worker.has_caught_up(&three.l).await;
    later();
    let os_worker = o_embeds(&three.o).await;
    os_worker.stop().await;
    let rows = own_vector_writes(&three.o);
    let mark = ls_worker.provider.asked();
    three.l.apply_batch(&rows).unwrap();
    assert!(
        three.l.has_oplog_entry(&rows.last().expect("premise: a row").stamp).unwrap(),
        "premise: L takes O's row"
    );
    ls_worker.has_caught_up(&three.l).await;
    settled(&ls_worker.provider).await;
    assert_eq!(
        (ls_worker.provider.asked_since(mark).first().map(String::as_str), chunks(&three.l)),
        (Some(ORIGINAL), vec![ORIGINAL.to_string()]),
        "premise: L makes its older text's vector over O's"
    );
    three.l.apply_batch(&ws).unwrap();
    assert_eq!(
        (stored_text(&three.l).as_deref(), stored_stamp(&three.l)),
        (Some(NEW), record),
        "premise: L takes W's edit, and its stamp stays"
    );
    ls_worker.has_caught_up(&three.l).await;
    settled(&ls_worker.provider).await;
    assert_eq!(chunks(&three.l), [NEW], "CLAIM: the chunks are of the newer text");
}

// -- No door asks the text ----------------------------------------------------------------------------------------

/// L lacks W's edit and holds its own vector of the older text. O's vector of the newer one, at the same stamp, is
/// taken: a door that compared the text would refuse it, and L would never be sent it again.
async fn a_member_that_lags_takes_a_chunk_of_a_text_it_does_not_store(route: Route) {
    let three = three_that_hold(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" });
    set(&three.w, "text", NEW);
    let record = o_edits_another_field_and_takes_ws_writes(&three, &own_writes(&three.w));
    let mut ls_worker = Worker::start(&three.l);
    until("premise: L's worker embeds the text L stores", || chunks(&three.l) == [ORIGINAL]).await;
    ls_worker.has_caught_up(&three.l).await;
    ls_worker.stop().await;
    later();
    let os_worker = o_embeds(&three.o).await;
    os_worker.stop().await;
    assert_eq!(
        (stored_text(&three.l).as_deref(), stored_stamp(&three.l)),
        (Some(ORIGINAL), record),
        "premise: L stores the older text under the same stamp"
    );
    hands_over(&three.l, &three.o, route, &own_vector_writes(&three.o));
    assert_eq!(chunks(&three.l), [NEW], "CLAIM: the chunk is accepted ({route:?})");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_door_refuses_a_chunk_for_its_text_by_an_entry() {
    a_member_that_lags_takes_a_chunk_of_a_text_it_does_not_store(Route::Entry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_door_refuses_a_chunk_for_its_text_by_a_page() {
    a_member_that_lags_takes_a_chunk_of_a_text_it_does_not_store(Route::Page).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_door_refuses_a_chunk_for_its_text_by_a_converging_page() {
    a_member_that_lags_takes_a_chunk_of_a_text_it_does_not_store(Route::Converge).await;
}

// -- Nothing more is asked ----------------------------------------------------------------------------------------

/// A second scan over documents that have not changed asks the provider nothing: what is compared is what was written.
/// The scan is a check, not a forced one, and has run to its end when its mark is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_of_unchanged_documents_asks_the_provider_nothing() {
    let two_fields = made_by_the_server(&["text", "note"]);
    let mut with_a_prefix = made_by_the_server(&["text"]);
    with_a_prefix.document_prefix = Some("passage: ".into());
    for policy in [MergePolicy::Field, MergePolicy::Document] {
        for config in [two_fields.clone(), with_a_prefix.clone()] {
            let (a, _da) = engine();
            a.create_collection_with_policy("shop", "orders", policy, None).unwrap();
            a.configure_vectors("shop", "orders", config.clone()).unwrap();
            let mut worker = Worker::start(&a);
            worker.has_caught_up(&a).await;
            a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": ORIGINAL, "note": "a note" })
                .unwrap();
            until("premise: the first embedding", || !chunks(&a).is_empty()).await;
            worker.has_caught_up(&a).await;
            settled(&worker.provider).await;
            let mark = worker.provider.asked();
            assert!(mark > 0, "premise: the provider was asked");
            a.put_vector_rescan(orders_id(), false).unwrap();
            until("premise: the scan runs to its end", || a.vector_rescans().unwrap().is_empty())
                .await;
            worker.has_caught_up(&a).await;
            settled(&worker.provider).await;
            assert_eq!(
                worker.provider.asked_since(mark),
                Vec::<String>::new(),
                "CLAIM: the provider is asked nothing ({policy:?}, {config:?})"
            );
        }
    }
}

// -- What leaves no mark ------------------------------------------------------------------------------------------

/// A and B hold document 1 of a `field` collection under `config`, with no worker on either.
fn two_that_hold(
    text: &str,
    config: VectorConfig,
) -> (Arc<Engine>, Arc<Engine>, [tempfile::TempDir; 2]) {
    let (a, da) = engine();
    let (b, db) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", config).unwrap();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": text, "tag": "x" }).unwrap();
    b.apply_batch(&entries(&a)).unwrap();
    later();
    (a, b, [da, db])
}

/// Store on `a` a set of two chunks of the version it holds, **made by hand**, as one write of the server's would.
fn stores_a_current_set(a: &Engine) {
    let shadow = a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let config = orders_of(a).vector.expect("premise: configured");
    let document = a.get(&orders_of(a), &one()).unwrap().expect("premise: the document");
    let record = stored_stamp(a);
    let version = source_version(record, &document, &config);
    let chunk = |chunk: u32| VectorRecord {
        source: one(),
        chunk,
        source_hlc: record,
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: lives_of(a),
        marker: false,
        set: record,
        source_oldest: Some(record),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: format!("chunk {chunk}"),
        config: Some(config.fingerprint()),
        text_fp: Some(version.text),
    };
    a.put_vectors(&shadow, &one(), &[chunk(0), chunk(1)]).unwrap();
    assert_eq!(current_chunks(a), 2, "premise: the set is current");
}

/// What `from` wrote after `held` of its own entries, in one run.
fn vector_rows_after(from: &Engine, held: usize) -> Vec<OplogEntry> {
    let rows: Vec<OplogEntry> = own_vector_writes(from).into_iter().skip(held).collect();
    assert!(!rows.is_empty(), "premise: rows to give");
    rows
}

#[test]
fn a_run_that_brings_a_whole_current_set_stores_no_mark() {
    let (a, b, _dirs) = two_that_hold(ORIGINAL, made_by_the_server(&["text"]));
    stores_a_current_set(&a);
    b.apply_batch(&vector_rows_after(&a, 0)).unwrap();
    let held = own_vector_writes(&a).len();
    set(&a, "text", NEW);
    let edit: Vec<OplogEntry> =
        own_writes(&a).into_iter().filter(|entry| entry.stamp.hlc == stored_stamp(&a)).collect();
    b.apply_batch(&edit).unwrap();
    stores_a_current_set(&a);
    assert_eq!(current_chunks(&b), 0, "premise: B's set is of the older text");
    let marks = b.vector_rescan_sequence().unwrap();
    b.apply_batch(&vector_rows_after(&a, held)).unwrap();
    assert_eq!(current_chunks(&b), 2, "premise: the run brings the whole set");
    assert_eq!(b.vector_rescan_sequence().unwrap(), marks, "CLAIM: no mark is stored");
}

#[test]
fn a_chunk_made_from_a_stamp_above_the_stored_one_leaves_no_mark() {
    let (a, b, _dirs) = two_that_hold(ORIGINAL, made_by_the_server(&["text"]));
    set(&a, "text", NEW);
    stores_a_current_set(&a);
    assert!(stored_stamp(&b) < stored_stamp(&a), "premise: B lags");
    let marks = b.vector_rescan_sequence().unwrap();
    b.apply_batch(&vector_rows_after(&a, 0)).unwrap();
    assert_eq!(records_of(&b, "orders", &one()).len(), 2, "premise: B takes the rows");
    assert_eq!(b.vector_rescan_sequence().unwrap(), marks, "CLAIM: no mark is stored");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_does_not_own_is_asked_nothing_for_a_stale_set_it_takes() {
    let (a, b, _dirs) = two_that_hold(ORIGINAL, made_by_the_server(&["text"]));
    stores_a_current_set(&a);
    later();
    set(&b, "tag", "y");
    b.create_collection("shop", "guard").unwrap();
    b.configure_vectors("shop", "guard", made_by_the_server(&["text"])).unwrap();
    let mut worker = Worker::run_not_owning_orders(&b, Arc::new(Recorder::default()), 0);
    worker.has_caught_up(&b).await;
    let mark = worker.provider.asked();
    let marks = b.vector_rescan_sequence().unwrap();
    b.apply_batch(&vector_rows_after(&a, 0)).unwrap();
    assert_eq!(current_chunks(&b), 0, "premise: the set B takes is stale there");
    assert!(
        b.vector_rescan_sequence().unwrap() > marks,
        "premise: a mark is stored for the rows B takes"
    );
    until("premise: B has no mark left", || b.vector_rescans().unwrap().is_empty()).await;
    worker.has_caught_up(&b).await;
    settled(&worker.provider).await;
    assert_eq!(
        worker.provider.asked_since(mark),
        Vec::<String>::new(),
        "CLAIM: the provider is asked nothing"
    );
}

#[test]
fn a_byo_collection_that_takes_a_stale_chunk_stores_no_mark() {
    let (a, b, _dirs) = two_that_hold(ORIGINAL, supplied_by_the_client(&["text"]));
    stores_a_current_set(&a);
    later();
    set(&b, "tag", "y");
    let marks = b.vector_rescan_sequence().unwrap();
    b.apply_batch(&vector_rows_after(&a, 0)).unwrap();
    assert_eq!(current_chunks(&b), 0, "premise: the set B takes is behind what B stores");
    assert_eq!(b.vector_rescan_sequence().unwrap(), marks, "CLAIM: no mark is stored");
}

/// The document's stored text is empty, and the removals of its chunks arrive together, leaving no set.
#[test]
fn removals_that_leave_no_set_beside_no_text_store_no_mark() {
    let (a, b, _dirs) = two_that_hold(ORIGINAL, made_by_the_server(&["text"]));
    stores_a_current_set(&a);
    b.apply_batch(&vector_rows_after(&a, 0)).unwrap();
    set(&a, "text", "");
    let edit: Vec<OplogEntry> =
        own_writes(&a).into_iter().filter(|entry| entry.stamp.hlc == stored_stamp(&a)).collect();
    b.apply_batch(&edit).unwrap();
    assert_eq!(
        (stored_text(&b).as_deref(), records_of(&b, "orders", &one()).len()),
        (Some(""), 2),
        "premise: B stores no text, and holds the chunks"
    );
    let held = own_vector_writes(&a).len();
    let shadow = a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    // The owner's own "no vectors" for a document with no text: it replaces both chunks with the empty set of this
    // version, made against the text and the configuration it holds.
    let config = orders_of(&a).vector.expect("premise: a configuration").fingerprint();
    assert!(
        a.put_an_empty_set_of_the_owner(
            &shadow,
            &one(),
            a.document_stamp(&orders_of(&a), &one()).unwrap().expect("premise: document 1"),
            a.read_source(&orders_of(&a), &one(), &[]).unwrap().expect("premise: document 1").lives,
            config,
            kimmy_storage::text_fingerprint("")
        )
        .unwrap(),
        "premise: A writes its empty set"
    );
    assert_eq!(records_of(&a, "orders", &one()).len(), 0, "premise: A holds no chunk");
    let marks = b.vector_rescan_sequence().unwrap();
    b.apply_batch(&vector_rows_after(&a, held)).unwrap();
    assert_eq!(records_of(&b, "orders", &one()).len(), 0, "premise: no chunk is left");
    assert_eq!(b.vector_rescan_sequence().unwrap(), marks, "CLAIM: no mark is stored");
}

#[test]
fn a_page_that_gives_a_document_with_no_vector_a_text_stores_a_mark() {
    let (a, b, _dirs) = two_that_hold("", made_by_the_server(&["text"]));
    set(&a, "text", NEW);
    assert_eq!(records_of(&b, "orders", &one()).len(), 0, "premise: no chunk is held");
    let marks = b.vector_rescan_sequence().unwrap();
    takes_a_page_of_orders_alone(&b, &a);
    assert_eq!(stored_text(&b).as_deref(), Some(NEW), "premise: the page gives the text");
    assert!(b.vector_rescan_sequence().unwrap() > marks, "CLAIM: the mark is stored");
}

// -- A chunk from ahead of the owner ------------------------------------------------------------------------------

/// L is ahead of O by a write of another field and lacks W's edit of the text. Its vector, stamped above O's document,
/// replaces O's and leaves no mark; then the write O lacked reaches O.
async fn a_chunk_from_ahead_is_set_right_when_the_document_arrives(route: Route) {
    let three = three_that_hold(doc! { "_id": 1i64, "text": ORIGINAL, "tag": "x" });
    set(&three.w, "text", NEW);
    three.o.apply_batch(&own_writes(&three.w)).unwrap();
    let mut worker = o_embeds(&three.o).await;
    later();
    set(&three.l, "tag", "y");
    let ahead = stored_stamp(&three.l);
    assert!(ahead > stored_stamp(&three.o), "premise: L is ahead of O");
    let mut ls_worker = Worker::start(&three.l);
    until("premise: L's worker embeds the text L stores", || {
        let held = records_of(&three.l, "orders", &one());
        held.len() == 1 && held[0].text == ORIGINAL && held[0].source_hlc == ahead
    })
    .await;
    ls_worker.has_caught_up(&three.l).await;
    ls_worker.stop().await;
    let marks = three.o.vector_rescan_sequence().unwrap();
    three.o.apply_batch(&own_vector_writes(&three.l)).unwrap();
    assert_eq!(
        (chunks(&three.o), three.o.vector_rescan_sequence().unwrap()),
        (vec![ORIGINAL.to_string()], marks),
        "premise: L's chunk replaces O's, and no mark is stored"
    );
    let write: Vec<OplogEntry> =
        own_writes(&three.l).into_iter().filter(|entry| entry.stamp.hlc == ahead).collect();
    match route {
        Route::Entry => {
            three.o.apply_batch(&write).unwrap();
        }
        _ => takes_a_page_of_orders_alone(&three.o, &three.l),
    }
    assert_eq!(
        (stored_text(&three.o).as_deref(), stored_stamp(&three.o)),
        (Some(NEW), ahead),
        "premise: O holds both edits, under L's stamp"
    );
    worker.has_caught_up(&three.o).await;
    settled(&worker.provider).await;
    assert_eq!(chunks(&three.o), [NEW], "CLAIM: O's chunks end of O's stored text ({route:?})");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_from_ahead_is_set_right_when_the_write_arrives_by_its_entry() {
    a_chunk_from_ahead_is_set_right_when_the_document_arrives(Route::Entry).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_from_ahead_is_set_right_when_the_write_arrives_by_a_page() {
    a_chunk_from_ahead_is_set_right_when_the_document_arrives(Route::Page).await;
}

// The WAKE-UP reader, the worker, is judged by neither N1
// nor N1-D. Guards: what a stream shown to a client must not be sent, the worker must still be handed.

/// A `byo` `document` collection on A with document 1 and the client's vector of it; the worker has handled both, and
/// stopped. Answers A, the provider and witness count for a new run, and the chunk's source time.
async fn a_client_vector_and_a_stopped_worker()
-> (Arc<Engine>, Arc<Recorder>, i64, Hlc, tempfile::TempDir) {
    let (a, da) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.configure_vectors("shop", "orders", supplied_by_the_client(&["text"])).unwrap();
    let mut worker = Worker::start(&a);
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": ORIGINAL }).unwrap();
    let source = stored_stamp(&a);
    let shadow = a
        .get_collection("shop", &kimmy_core::vector_meta::shadow_name("orders"))
        .expect("premise: a shadow");
    let record = VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: source,
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: source,
        source_oldest: Some(source),
        vector: vec![1.0, 0.0, 0.0, 0.0],
        text: "the client's".into(),
        config: None,
        text_fp: None,
    };
    a.put_vectors(&shadow, &one(), &[record]).unwrap();
    assert_eq!(chunks(&a), ["the client's"], "premise: the client's vector is stored");
    worker.has_caught_up(&a).await;
    let (provider, written) = worker.stop().await;
    assert!(
        a.consumer_position(CONSUMER).unwrap().is_some(),
        "premise: the worker saved a position"
    );
    (a, provider, written, source, da)
}

/// NR-18: the worker's position saved; then document 1 is deleted and its `_id` inserted again, both ahead of the
/// worker (premises: the delete lies below the next run's resume boundary; its stamp below the stored record's). The
/// worker started from its saved position is handed the delete, and the old chunk goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_worker_is_handed_a_delete_older_than_the_document_that_stands() {
    let (a, provider, written, source, _da) = a_client_vector_and_a_stopped_worker().await;
    assert!(a.delete(&orders_of(&a), &one()).unwrap(), "premise: document 1 deleted");
    let deleted = own_writes(&a).into_iter().rfind(|e| e.kind == OpKind::Delete).unwrap().stamp;
    later();
    a.insert(&orders_of(&a), doc! { "_id": 1i64, "text": NEW }).unwrap();
    assert!(deleted.hlc < stored_stamp(&a), "premise: the delete is older than the stored record");
    // The next run's boundary is the arrival position its one read finds, above every entry held before it starts.
    assert!(
        a.read_arrival_from(0, 100_000).unwrap().iter().any(|entry| entry.stamp == deleted),
        "premise: the delete lies below the next run's resume boundary"
    );

    let mut worker = Worker::run(&a, provider, written);
    worker.has_caught_up(&a).await;
    settled(&worker.provider).await;

    assert!(
        records_of(&a, "orders", &one()).iter().all(|chunk| chunk.source_hlc != source),
        "CLAIM: the worker was handed the delete, and the old chunk is gone: {:?}",
        chunks(&a)
    );
}

/// NR-18's leg: a saved position another member issued, whose delivered vector names an origin this member's witnessed
/// vector lacks (premise): a token with no H, which a stream shown to a client would judge by that vector. The worker
/// is never answered "not yet": a new run resumes from it and goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_worker_is_never_answered_not_yet() {
    let (a, provider, written, _source, _da) = a_client_vector_and_a_stopped_worker().await;
    let (w, _dw) = engine();
    let saved = a.consumer_position(CONSUMER).unwrap().expect("premise: a saved position");
    let mut delivered = saved.issued.clone().expect("premise: an issued token").delivered;
    let lacked = Hlc::new(kimmy_storage::physical_now_ms(), 0);
    delivered.insert(w.origin(), lacked);
    let theirs = ResumeToken::issued(saved.to_stamp(), w.origin(), delivered);
    assert!(theirs.issued.as_ref().is_some_and(|i| i.h.is_none()), "premise: a token with no H");
    assert!(
        a.witnessed_vector().unwrap().get(w.origin()) < lacked,
        "premise: A's witnessed vector lacks an origin of the token's vector"
    );
    a.put_consumer_position(CONSUMER, theirs).unwrap();

    let mut worker = Worker::run(&a, provider, written);
    worker.written += 1;
    let id = worker.written;
    let guard = a.get_collection("shop", "guard").unwrap();
    a.insert(&guard, doc! { "_id": id, "text": format!("{WITNESS} {id}") }).unwrap();
    let resumed = eventually(|| !records_of(&a, "guard", &DocId::Int64(id)).is_empty()).await;

    assert!(resumed, "CLAIM: the worker resumed from the position and embedded a later write");
}
