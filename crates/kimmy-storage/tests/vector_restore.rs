//! A point-in-time restore and a document's vectors.
//!
//! The route is the one of `kimmyd restore --until`: a backup, a restore of it into a new file, an open, a rewind to
//! `T`, and an open again. One member, `shop.orders`, with vectors, one document or many.
//!
//! What must hold, and does today: a document that is put back to `T` comes back with the vectors it had at `T`,
//! whether they were rewritten shorter after `T`, or the document was deleted and its vectors removed, or the client
//! numbered its chunks 5 and 7.
//!
//! What must hold where the vectors of a document at `T` cannot be had (retention has collected the entries that wrote
//! them, and they were rewritten after `T`): where the server makes the vectors, the restore goes on without them, and
//! they are made again; where the client supplies them, the restore stops and names every document it cannot put back.
//!
//! Public API only. The server's vectors are written with the records a worker writes (a configuration fingerprint);
//! a client's with the records its route writes.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bson::{Document, doc};
use kimmy_core::{
    ChunkConfig, ChunkSource, DocId, Hlc, MergePolicy, OpKind, OplogEntry, ProviderConfig,
    VectorConfig, VectorRecord,
};
use kimmy_storage::rewind::RewindOutcome;
use kimmy_storage::{
    CollectionMeta, Engine, RetentionPolicy, StorageError, WalkScope, physical_now_ms,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Vectors {
    /// The server makes them.
    Server,
    /// A client puts them.
    Client,
}

fn config(vectors: Vectors) -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: match vectors {
            Vectors::Server => ProviderConfig::Ollama {
                model: "counting".into(),
                endpoint: "http://127.0.0.1:9".into(),
            },
            Vectors::Client => ProviderConfig::Byo {},
        },
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig { max_chars: 20, overlap: 0, max_tokens: None },
    }
}

fn later() {
    std::thread::sleep(Duration::from_millis(10));
}

/// A millisecond with nothing written in it, or within ten of it on either side.
fn a_quiet_millisecond() -> u64 {
    later();
    let now = physical_now_ms();
    later();
    now
}

struct Member {
    engine: Arc<Engine>,
    vectors: Vectors,
    _dir: tempfile::TempDir,
}

/// A member with the collection, its vectors configured, and no document.
fn member(vectors: Vectors) -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    engine.configure_vectors("shop", "orders", config(vectors)).unwrap();
    Member { engine, vectors, _dir: dir }
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn doc_id(n: i64) -> DocId {
    DocId::Int64(n)
}

fn one() -> DocId {
    doc_id(1)
}

/// Document 1 where there is one document, and `doc-NN` where there are many.
fn id_of(n: i64, count: i64) -> DocId {
    if count == 1 { doc_id(1) } else { DocId::String(format!("doc-{n:02}")) }
}

fn id_bson(id: &DocId) -> bson::Bson {
    match id {
        DocId::Int64(n) => bson::Bson::Int64(*n),
        DocId::String(s) => bson::Bson::String(s.clone()),
        other => panic!("premise: an id the test does not make: {other:?}"),
    }
}

/// The key a chunk of `source` is stored under.
fn key_of(source: &DocId, chunk: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(source), chunk)
}

/// One chunk as it is served: its number, its text, its vector, and the version of the document it was made from.
type Chunk = (u32, String, Vec<f32>, Hlc);

/// What stands in a store of document 1 and of its vectors.
#[derive(Clone, Debug, PartialEq)]
struct Held {
    document: Option<Document>,
    /// The chunks of document 1, in the order of their numbers.
    chunks: Vec<Chunk>,
    /// How many live records the vector collection has, whatever is in them.
    stored: u64,
}

impl Held {
    fn numbers(&self) -> Vec<u32> {
        self.chunks.iter().map(|c| c.0).collect()
    }
}

fn held(e: &Engine) -> Held {
    let chunks = e.get_vectors(&shadow(e), &one()).unwrap();
    Held {
        document: e.get(&orders(e), &one()).unwrap(),
        chunks: chunks.into_iter().map(|r| (r.chunk, r.text, r.vector, r.source_hlc)).collect(),
        stored: e.count(&shadow(e), WalkScope::Request).unwrap(),
    }
}

/// The records of `source` as the member stores them now: the chunks `(number, text)`, made from the stored document.
fn records_of(m: &Member, source: &DocId, chunks: &[(u32, &str)]) -> Vec<VectorRecord> {
    let e = &m.engine;
    let read = e.read_source(&orders(e), source, &[]).unwrap().expect("premise: the document");
    chunks
        .iter()
        .map(|(chunk, text)| VectorRecord {
            source: source.clone(),
            chunk: *chunk,
            source_hlc: read.stamp.hlc,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: read.stamp.hlc,
            vector: vec![*chunk as f32, 1.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: Some(config(m.vectors).fingerprint()),
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect()
}

/// A put of these chunks of `source`, which replaces the set it had.
fn puts(m: &Member, source: &DocId, chunks: &[(u32, &str)]) {
    let e = &m.engine;
    assert_eq!(
        e.put_vectors(&shadow(e), source, &records_of(m, source, chunks)).unwrap(),
        chunks.len(),
        "premise: the vectors are stored"
    );
}

/// The target of the restore, and what stands at it.
struct Target {
    t: Hlc,
    held: Held,
    entries: usize,
}

fn the_target(e: &Engine) -> Target {
    let t = Hlc::new(a_quiet_millisecond(), 0);
    let entries = everything(e);
    assert!(entries.iter().all(|x| x.stamp.hlc < t), "premise: all there is was written before T");
    Target { t, held: held(e), entries: entries.len() }
}

/// After T the document is deleted and the vectors it ended are removed, as the embedding worker does.
fn deleted_by_mistake(m: &Member) {
    let e = &m.engine;
    assert!(e.delete(&orders(e), &one()).unwrap(), "premise: the delete");
    let the_delete = everything(e)
        .into_iter()
        .filter(|x| x.collection == orders(e).id && x.kind == OpKind::Delete)
        .max_by_key(|x| x.stamp)
        .expect("premise: the delete's entry");
    later();
    e.delete_vectors_a_delete_ends(&orders(e), &shadow(e), &one(), the_delete.stamp).unwrap();
    // Not how many records are left: what stands where a set was is the product's own affair.
    let now = held(e);
    assert_eq!(
        (now.document, now.chunks),
        (None, Vec::new()),
        "premise: the document and its chunks are gone"
    );
}

/// What a backup of `e` taken now holds when it is restored, what a rewind of that to T answers, and what stands
/// after.
fn restored(
    e: &Engine,
    target: &Target,
) -> (Held, std::result::Result<RewindOutcome, StorageError>, Held) {
    let log = everything(e);
    assert_eq!(
        log.iter().filter(|x| x.stamp.hlc <= target.t).count(),
        target.entries,
        "premise: what came after T is stamped after T"
    );
    assert!(log.len() > target.entries, "premise: something came after T");

    let mut backup = Vec::new();
    e.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path: &Path = &dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(path, &mut backup.as_slice()).expect("premise: a restore");
    let (before, answer) = {
        let store = Engine::open(path).expect("premise: the restored store opens");
        (held(&store), store.rewind_to(target.t))
    };
    assert_eq!(before, held(e), "premise: the restored store holds what the member holds");
    // A rewound store is opened again before it is used, as the command does.
    let store = Engine::open(path).expect("premise: the store opens after the rewind");
    let after = held(&store);
    (before, answer, after)
}

/// The claim of the three guards. The count of the stored records is part of it, so nothing more stands than stood at T.
fn all_is_back(world: &str, e: &Engine, target: &Target) {
    let (before, answer, after) = restored(e, target);
    println!(
        "restore {world}: the rewind answers {answer:?}\n  at T:    {:?}\n  backup:  {before:?}\n  after:   {after:?}",
        target.held
    );
    assert!(answer.is_ok(), "CLAIM: the store can be put back to T: {answer:?}");
    assert_eq!(
        after, target.held,
        "CLAIM: after the restore the document stands as it was at T, with every chunk it had at T, and no other"
    );
}

const LONG: &str = "aaaaaaaaaaaaaaaaaaaabbbbbbbbbbbbbbbbbbbbcccccccccc";
const SHORT: &str = "dddddddddd";

// -- What a restore puts back, and does today -----------------------------------------------------------------

fn the_shorter_rewrite(vectors: Vectors) {
    let m = member(vectors);
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": LONG }).unwrap();
    puts(&m, &one(), &[(0, "first"), (1, "second"), (2, "third")]);
    let target = the_target(&m.engine);
    assert_eq!(target.held.numbers(), vec![0, 1, 2], "premise: three chunks at T");

    let shorter = doc! { "_id": 1i64, "text": SHORT };
    let wrote = m.engine.replace(&orders(&m.engine), &one(), shorter, false).unwrap();
    assert!(wrote.modified, "premise: the rewrite");
    puts(&m, &one(), &[(0, "only")]);
    let now = held(&m.engine);
    assert_eq!(now.numbers(), vec![0], "premise: one chunk after the rewrite");
    assert_ne!(now.chunks[0], target.held.chunks[0], "premise: and it is another one");

    all_is_back(&format!("the shorter rewrite, {vectors:?}"), &m.engine, &target);
}

#[test]
fn a_restore_puts_back_every_chunk_of_a_set_that_was_rewritten_shorter_where_the_server_makes_them()
{
    the_shorter_rewrite(Vectors::Server);
}

#[test]
fn a_restore_puts_back_every_chunk_of_a_set_that_was_rewritten_shorter_where_the_client_puts_them()
{
    the_shorter_rewrite(Vectors::Client);
}

fn the_document_deleted_by_mistake(vectors: Vectors) {
    let m = member(vectors);
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": LONG }).unwrap();
    puts(&m, &one(), &[(0, "first"), (1, "second"), (2, "third")]);
    let target = the_target(&m.engine);
    assert_eq!(target.held.numbers(), vec![0, 1, 2], "premise: three chunks at T");
    deleted_by_mistake(&m);

    all_is_back(&format!("the document deleted by mistake, {vectors:?}"), &m.engine, &target);
}

#[test]
fn a_restore_puts_back_a_document_deleted_by_mistake_with_the_vectors_the_server_made() {
    the_document_deleted_by_mistake(Vectors::Server);
}

#[test]
fn a_restore_puts_back_a_document_deleted_by_mistake_with_the_vectors_its_client_put() {
    the_document_deleted_by_mistake(Vectors::Client);
}

#[test]
fn a_restore_puts_back_a_clients_chunks_numbered_5_and_7() {
    let m = member(Vectors::Client);
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": LONG }).unwrap();
    puts(&m, &one(), &[(5, "five"), (7, "seven")]);
    let target = the_target(&m.engine);
    assert_eq!(target.held.numbers(), vec![5, 7], "premise: the client's two chunks at T");
    deleted_by_mistake(&m);

    all_is_back("a client's chunks 5 and 7", &m.engine, &target);
}

// -- Vectors that cannot be put back --------------------------------------------------------------------------

/// A collection with `count` documents, each with one chunk written before `T`; retention then takes the chunks'
/// entries and not the documents', and after `T` each document's chunk is written again with another text.
fn vectors_collected_before_the_target_and_rewritten_after_it(
    vectors: Vectors,
    count: i64,
) -> (Member, Target) {
    let m = member(vectors);
    let e = Arc::clone(&m.engine);
    let ids: Vec<DocId> = (1..=count).map(|n| id_of(n, count)).collect();
    for id in &ids {
        e.insert(&orders(&e), doc! { "_id": id_bson(id), "text": LONG }).unwrap();
        puts(&m, id, &[(0, "text before")]);
    }
    let chunk_entries: Vec<_> = ids
        .iter()
        .map(|id| {
            e.document_stamp(&shadow(&e), &key_of(id, 0)).unwrap().expect("premise: the chunk")
        })
        .collect();
    assert!(
        chunk_entries.iter().all(|s| e.has_oplog_entry(s).unwrap()),
        "premise: the log holds the chunks' entries"
    );

    // The documents are written again and their vectors are not, and retention takes what is older than that.
    let between = a_quiet_millisecond();
    for id in &ids {
        let again = doc! { "_id": id_bson(id), "text": SHORT };
        assert!(e.replace(&orders(&e), id, again, false).unwrap().modified, "premise: the write");
    }
    let document_entry =
        e.document_stamp(&orders(&e), &ids[0]).unwrap().expect("premise: the document");
    let took = e
        .collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX))
        .expect("premise: a retention pass");
    assert!(took.oplog_removed > 0, "premise: it collected: {took:?}");
    assert!(
        chunk_entries.iter().all(|s| !e.has_oplog_entry(s).unwrap()),
        "premise: the chunks' entries are collected"
    );
    assert!(e.has_oplog_entry(&document_entry).unwrap(), "premise: the document's entry is not");

    let target = the_target(&e);
    assert!(
        e.oplog_collected_through().unwrap() <= target.t,
        "premise: T is within the reach of the log"
    );
    later();
    // After T every document's vectors are made again from the text it has.
    for id in &ids {
        puts(&m, id, &[(0, "text after")]);
    }
    (m, target)
}

/// The vectors of every document, as `(id, texts)`.
fn every_documents_texts(e: &Engine, count: i64) -> Vec<(String, Vec<String>)> {
    (1..=count)
        .map(|n| {
            let id = id_of(n, count);
            let texts = e
                .get_vectors(&shadow(e), &id)
                .unwrap()
                .into_iter()
                .map(|r| r.text)
                .collect::<Vec<_>>();
            (format!("doc-{n:02}"), texts)
        })
        .collect()
}

#[test]
#[ignore = "red until M3: RW-4(b), RW-35"]
fn a_restore_where_the_server_makes_the_vectors_goes_on_without_the_vectors_it_cannot_put_back() {
    let (m, target) =
        vectors_collected_before_the_target_and_rewritten_after_it(Vectors::Server, 1);
    let (_before, answer, after) = restored(&m.engine, &target);
    println!(
        "restore of vectors that cannot be put back, the server makes them: {answer:?}\n  after: {after:?}"
    );
    assert!(
        answer.is_ok(),
        "CLAIM: the restore goes on, and the vectors are made again from the document: {answer:?}"
    );
    assert_eq!(after.document, target.held.document, "CLAIM: the document stands as it was at T");
    assert!(
        after.chunks.iter().all(|c| c.1 != "text after"),
        "CLAIM: no vector made after T is left: {:?}",
        after.chunks
    );
}

#[test]
#[ignore = "red until M3: RW-37"]
fn a_restore_where_the_client_puts_the_vectors_names_every_document_it_cannot_put_back() {
    const COUNT: i64 = 25;
    let (m, target) =
        vectors_collected_before_the_target_and_rewritten_after_it(Vectors::Client, COUNT);
    let (before, answer, after) = restored(&m.engine, &target);
    let said = match &answer {
        Ok(done) => panic!("CLAIM: the restore is stopped, and it went on: {done:?}"),
        Err(refused) => refused.to_string(),
    };
    println!("restore of vectors that cannot be put back, the client puts them: {said}");
    let named: Vec<String> = (1..=COUNT)
        .map(|n| format!("doc-{n:02}"))
        .filter(|name| said.contains(name.as_str()))
        .collect();
    assert_eq!(
        named.len(),
        COUNT as usize,
        "CLAIM: all {COUNT} documents are named, and {} are: {said}",
        named.len()
    );
    assert_eq!(after, before, "CLAIM: a restore that is stopped writes nothing");
    assert_eq!(
        every_documents_texts(&m.engine, COUNT)
            .iter()
            .filter(|(_, t)| t == &["text after"])
            .count(),
        COUNT as usize,
        "premise: the member's own vectors are the later ones"
    );
}
