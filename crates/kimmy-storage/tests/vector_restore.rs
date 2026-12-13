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

// -- Helpers for RW-20, RW-31..RW-48 -------------------------------------------------------------------------

fn vector_entries_of(m: &Member) -> Vec<OplogEntry> {
    let id = shadow(&m.engine).id;
    everything(&m.engine)
        .into_iter()
        .filter(|e| {
            e.collection == id && e.stamp.node == m.engine.node_id() && e.kind.is_document()
        })
        .collect()
}

/// Apply every row of `from`'s vector collection to `to` via snapshot page(s) (no oplog entry on `to`).
fn by_a_page(to: &Engine, from: &Engine, converging: bool) {
    let id = shadow(from).id;
    let mut progress = if converging {
        kimmy_storage::SnapshotProgress::of_collection_converging(
            id,
            from.version_vector().unwrap(),
        )
    } else {
        kimmy_storage::SnapshotProgress::of_collection(id)
    };
    for _ in 0..8 {
        if progress.is_complete() {
            break;
        }
        let page = from.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.apply_snapshot_page(from.node_id(), &mut progress, &page).unwrap();
    }
    assert!(progress.is_complete(), "premise: pages complete");
}

/// Read the raw stored `VectorRecord` at chunk `n` of `source`, including an empty set.
fn raw_record(e: &Engine, source: &DocId, chunk: u32) -> Option<VectorRecord> {
    e.get(&shadow(e), &key_of(source, chunk))
        .unwrap()
        .map(|doc| bson::deserialize_from_document::<VectorRecord>(doc).unwrap())
}

/// Records with a real source stamp (node + epoch) and fresh set id.
fn puts_real(m: &Member, source: &DocId, chunks: &[(u32, &str)]) {
    let e = &m.engine;
    let read = e.read_source(&orders(e), source, &[]).unwrap().expect("premise: the document");
    let set = e.new_vector_set();
    let cfg = config(m.vectors);
    let text_fp = (m.vectors == Vectors::Server)
        .then(|| read.document.as_ref().map(|d| kimmy_storage::extract_text(d, &cfg)))
        .flatten()
        .map(|t| kimmy_storage::text_fingerprint(&t));
    let records: Vec<VectorRecord> = chunks
        .iter()
        .map(|(chunk, text)| VectorRecord {
            source: source.clone(),
            chunk: *chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: Vec::new(),
            marker: false,
            set,
            vector: vec![*chunk as f32, 1.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: Some(cfg.fingerprint()),
            source_oldest: read.oldest,
            text_fp,
        })
        .collect();
    assert_eq!(e.put_vectors(&shadow(e), source, &records).unwrap(), chunks.len());
}

/// Backup, restore, rewind with `options`, reopen, optionally pay `vectors_owed`.
fn restore_rewind_and_pay(
    e: &Engine,
    until: Hlc,
    options: kimmy_storage::rewind::RewindOptions,
    pay: bool,
) -> (tempfile::TempDir, std::path::PathBuf, std::result::Result<RewindOutcome, StorageError>) {
    let mut backup = Vec::new();
    e.backup_to(&mut backup, WalkScope::Request).expect("premise: backup");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).expect("premise: restore");
    let answer = {
        let store = Engine::open(&path).expect("premise: open for rewind");
        store.rewind_to_with(until, options)
    };
    if answer.is_ok() && pay {
        let store = Engine::open(&path).expect("premise: open to pay");
        store.pay_vectors_owed().expect("premise: pay vectors owed");
    }
    (dir, path, answer)
}

/// Sync two members' `orders` and shadow collections.
fn share_base(from: &Member, to: &Member) {
    to.engine.apply_batch(&everything(&from.engine)).unwrap();
}

/// RW-20 (a): Entry door. S2 (newer version) and S1 (older) are both refused under S3. Retention
/// takes S2's entry and keeps S1's. At T < S3:
/// - `byo` leg: refused, document named, nothing written, S1 NOT put back;
/// - server leg: given up, S1 NOT put back, empty set written on pay and collection marked.
#[test]
fn rw20a_refused_collected_higher_set_blocks_restoring_lower_kept_set() {
    for vectors in [Vectors::Client, Vectors::Server] {
        let a = member(vectors);
        let b = member(vectors);
        let c = member(vectors);
        let z = member(vectors);

        // Doc version 1 -> A makes S1 (older version).
        a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        share_base(&a, &b);
        share_base(&a, &c);
        share_base(&a, &z);
        later();

        // Doc version 2 -> B makes S2 (newer version, stamped BEFORE A's S1 so retention can collect S2 while keeping S1).
        b.engine
            .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
            .unwrap();
        puts_real(&b, &one(), &[(0, "s2")]);
        let s2_entries = vector_entries_of(&b);
        assert_eq!(s2_entries.len(), 1);
        let s2_stamp = s2_entries[0].stamp;
        let between_s2_and_s1 = a_quiet_millisecond();

        // A makes S1 from v1 (row stamp > S2's row stamp, but version v1 < v2!).
        puts_real(&a, &one(), &[(0, "s1")]);
        let s1_entries = vector_entries_of(&a);
        assert_eq!(s1_entries.len(), 1);
        let s1_stamp = s1_entries[0].stamp;
        assert!(s1_stamp.hlc > s2_stamp.hlc, "premise: S1 stamped after S2");
        let t = Hlc::new(a_quiet_millisecond(), 0);

        // C makes doc version 3 and S3 (after T).
        c.engine
            .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": "v3" }, false)
            .unwrap();
        puts_real(&c, &one(), &[(0, "s3")]);
        let s3_entries = vector_entries_of(&c);

        // Z takes doc v2 and S3, then refuses S2 and S1 (both logged as unapplied and named in VECTOR_REMOVALS).
        let b_doc_entries: Vec<_> = everything(&b.engine)
            .into_iter()
            .filter(|e| e.collection == orders(&b.engine).id)
            .collect();
        z.engine.apply_batch(&b_doc_entries).unwrap();
        z.engine.apply_batch(&s3_entries).unwrap();
        z.engine.apply_batch(&s2_entries).unwrap();
        z.engine.apply_batch(&s1_entries).unwrap();
        assert_eq!(
            z.engine.get_vectors(&shadow(&z.engine), &one()).unwrap()[0].text,
            "s3",
            "premise: Z holds S3"
        );

        // Retention collects S2's entry while keeping S1's entry AND the refusal record (minted after S1).
        z.engine
            .collect_garbage_at(between_s2_and_s1 + 1_000, RetentionPolicy::new(1, u64::MAX))
            .unwrap();
        assert!(!z.engine.has_oplog_entry(&s2_stamp).unwrap(), "premise: S2 entry collected");
        assert!(z.engine.has_oplog_entry(&s1_stamp).unwrap(), "premise: S1 entry kept");

        let (_dir, path, answer) = restore_rewind_and_pay(
            &z.engine,
            t,
            kimmy_storage::rewind::RewindOptions::default(),
            true,
        );
        let after = Engine::open(&path).unwrap();
        match vectors {
            Vectors::Client => {
                let err = answer.expect_err("CLAIM (byo): refused because S2 cannot be had");
                assert!(err.to_string().contains("shop.orders 1"), "names doc 1: {err}");
                assert_eq!(
                    after.get_vectors(&shadow(&after), &one()).unwrap()[0].text,
                    "s3",
                    "CLAIM (byo): nothing written, S1 NOT put back"
                );
            }
            Vectors::Server => {
                let out = answer.expect("CLAIM (server): given up and rewind goes on");
                assert_eq!(out.vectors_given_up_server.len(), 1);
                assert!(
                    after.get_vectors(&shadow(&after), &one()).unwrap().is_empty(),
                    "CLAIM (server): S1 is NOT put back"
                );
                let empty = raw_record(&after, &one(), 0).expect("CLAIM: empty set paid");
                assert!(empty.is_empty_set() && empty.config.is_none() && empty.text_fp.is_none());
                assert!(
                    after.vector_rescan(orders(&after).id).unwrap().is_some(),
                    "CLAIM (server): collection marked for re-embedding"
                );
            }
        }
    }
}

/// RW-20 (b): Refused row that was never owed to the log (its stamp is at or below what retention
/// already collected for its origin) is still named in VECTOR_REMOVALS:
/// - `byo`: stops the rewind and names the document;
/// - server: gives up the document and writes no old chunk back.
#[test]
fn rw20b_refused_row_never_owed_to_the_log_still_refuses_rewind() {
    for vectors in [Vectors::Client, Vectors::Server] {
        let a = member(vectors);
        let b = member(vectors);
        a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        share_base(&a, &b);
        later();
        puts_real(&a, &one(), &[(0, "s1")]);
        let s1_entries = vector_entries_of(&a);
        let s1_stamp = s1_entries[0].stamp;
        later();
        // A writes an unrelated doc 2 after S1; B applies & collects doc 2, advancing
        // `OPLOG_COLLECTED` for A's origin past S1's stamp so S1 is never owed to B's log!
        a.engine.insert(&orders(&a.engine), doc! { "_id": 2i64, "text": "marker" }).unwrap();
        let a_doc2: Vec<_> = everything(&a.engine)
            .into_iter()
            .filter(|e| e.doc_id == Some(DocId::Int64(2)))
            .collect();
        b.engine.apply_batch(&a_doc2).unwrap();
        let after_doc2 = a_quiet_millisecond();
        // Keep B's parent doc 1 entry above the retention cutoff.
        b.engine
            .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v1-b" }, false)
            .unwrap();
        let t = Hlc::new(a_quiet_millisecond(), 0);

        // B writes doc v2 and S2 after T, then collects past `after_doc2` (raising OPLOG_COLLECTED[A] > s1_stamp).
        b.engine
            .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
            .unwrap();
        puts_real(&b, &one(), &[(0, "s2")]);
        b.engine.collect_garbage_at(after_doc2 + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
        // Now S1 arrives on B: refused under S2, never owed to B's log, yet named in VECTOR_REMOVALS!
        b.engine.apply_batch(&s1_entries).unwrap();
        assert!(!b.engine.has_oplog_entry(&s1_stamp).unwrap(), "premise: S1 never owed to log");
        assert!(!b.engine.vector_removals().unwrap().is_empty(), "premise: S1 refusal named");

        let (_dir, path, answer) = restore_rewind_and_pay(
            &b.engine,
            t,
            kimmy_storage::rewind::RewindOptions::default(),
            true,
        );
        match vectors {
            Vectors::Client => {
                let err =
                    answer.expect_err("CLAIM (byo): stops because S1 is named and absent from log");
                assert!(err.to_string().contains("shop.orders 1"), "{err}");
            }
            Vectors::Server => {
                let out = answer.expect("CLAIM (server): given up");
                assert_eq!(out.vectors_given_up_server.len(), 1);
                let after = Engine::open(&path).unwrap();
                assert!(raw_record(&after, &one(), 0).is_some_and(|r| r.is_empty_set()));
            }
        }
    }
}

/// RW-20 (d): Rewind to T strictly below a refused row's own stamp restores what stood at T and is
/// NOT refused (`byo`).
#[test]
fn rw20d_target_below_refused_rows_stamp_restores_without_refusal() {
    let a = member(Vectors::Client);
    let b = member(Vectors::Client);
    let c = member(Vectors::Client);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v0" }).unwrap();
    puts_real(&a, &one(), &[(0, "s0")]);
    share_base(&a, &b);
    share_base(&a, &c);
    let t = Hlc::new(a_quiet_millisecond(), 0);

    // After T: B writes S1 (page-refused on A), C writes S2 (held on A).
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v1" }, false)
        .unwrap();
    puts_real(&b, &one(), &[(0, "s1")]);
    later();
    c.engine
        .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
        .unwrap();
    puts_real(&c, &one(), &[(0, "s2")]);

    a.engine.apply_batch(&vector_entries_of(&c)).unwrap();
    by_a_page(&a.engine, &b.engine, false); // refuses S1 by page (stamp > T)
    assert!(!a.engine.vector_removals().unwrap().is_empty(), "premise: refusal named");

    let (_dir, path, answer) =
        restore_rewind_and_pay(&a.engine, t, kimmy_storage::rewind::RewindOptions::default(), true);
    assert!(answer.is_ok(), "CLAIM: T is below S1's stamp, so S1 is not read: {answer:?}");
    let after = Engine::open(&path).unwrap();
    assert_eq!(
        after.get_vectors(&shadow(&after), &one()).unwrap()[0].text,
        "s0",
        "CLAIM: S0 is restored"
    );
}

/// RW-20 (e) & RW-35 leg 2: A refused set of two rows where chunk 0's entry was collected and chunk
/// 1's entry was kept:
/// - `byo` leg: refused and NOT one row of the set is put back;
/// - server leg: given up, NO part of the set put back, empty set paid with no fingerprints + mark.
#[test]
fn rw20e_and_rw35_leg2_partial_collected_refused_set_puts_no_part_back() {
    for vectors in [Vectors::Client, Vectors::Server] {
        let a = member(vectors);
        let b = member(vectors);
        a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        share_base(&a, &b);
        later();

        // A creates a 2-chunk set S1 across two timestamps by writing chunk 0 early, collecting it,
        // and having chunk 1 in the same set stamped later (via a two-chunk put where we keep both
        // entries and collect only chunk 0's by stamping chunk 1 on a second member with same set!).
        let read = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
        let set_id = a.engine.new_vector_set();
        let mk = |chunk: u32, text: &str| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: Vec::new(),
            marker: false,
            set: set_id,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.into(),
            config: Some(config(vectors).fingerprint()),
            source_oldest: read.oldest,
            text_fp: None,
        };
        // Put chunk 0 on A (early stamp).
        a.engine.put_vectors(&shadow(&a.engine), &one(), &[mk(0, "part zero")]).unwrap();
        let c0_entry = vector_entries_of(&a).into_iter().next().unwrap();
        let between = a_quiet_millisecond();
        // Put chunk 1 on a third member with the SAME set rank and a later row stamp!
        let a2 = member(vectors);
        share_base(&a, &a2);
        a2.engine.put_vectors(&shadow(&a2.engine), &one(), &[mk(1, "part one")]).unwrap();
        let c1_entry = vector_entries_of(&a2).into_iter().next().unwrap();
        assert!(c1_entry.stamp.hlc > c0_entry.stamp.hlc, "premise: chunk 1 stamped after chunk 0");
        // Keep B's parent doc 1 entry AFTER `between` so retention collects only chunk 0, not parent doc 1!
        b.engine
            .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v1-b" }, false)
            .unwrap();
        let t = Hlc::new(a_quiet_millisecond(), 0);

        // B moves doc to v2 and puts S2 after T, then refuses S1.0 and S1.1.
        b.engine
            .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
            .unwrap();
        puts_real(&b, &one(), &[(0, "s2")]);
        b.engine.apply_batch(&[c0_entry.clone(), c1_entry.clone()]).unwrap();
        // Collect chunk 0's entry, keeping chunk 1's entry and the refusal record!
        b.engine.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
        assert!(!b.engine.has_oplog_entry(&c0_entry.stamp).unwrap(), "premise: chunk 0 collected");
        assert!(b.engine.has_oplog_entry(&c1_entry.stamp).unwrap(), "premise: chunk 1 kept");

        let (_dir, path, answer) = restore_rewind_and_pay(
            &b.engine,
            t,
            kimmy_storage::rewind::RewindOptions::default(),
            true,
        );
        let after = Engine::open(&path).unwrap();
        match vectors {
            Vectors::Client => {
                assert!(answer.is_err(), "CLAIM (byo): refused");
                let held_texts: Vec<String> = after
                    .get_vectors(&shadow(&after), &one())
                    .unwrap()
                    .into_iter()
                    .map(|r| r.text)
                    .collect();
                assert_eq!(held_texts, ["s2"], "CLAIM (byo): no part of S1 put back");
            }
            Vectors::Server => {
                let out = answer.expect("CLAIM (server): given up");
                assert_eq!(out.vectors_given_up_server.len(), 1);
                assert!(
                    after.get_vectors(&shadow(&after), &one()).unwrap().is_empty(),
                    "CLAIM (server): NO part of S1 (not even chunk 1) is put back"
                );
                let empty = raw_record(&after, &one(), 0).expect("empty set paid");
                assert!(empty.is_empty_set() && empty.config.is_none() && empty.text_fp.is_none());
                assert!(after.vector_rescan(orders(&after).id).unwrap().is_some());
            }
        }
    }
}

/// RW-20 (f) legs 1, 2, 4: An empty set refused at a page door under a later set (and two copies of
/// one empty set, and an owner's empty set with fingerprints) is restored field-for-field and not
/// refused (`byo`). Kills Mutant M6.
#[test]
fn rw20f_refused_empty_set_restores_field_for_field_including_fingerprints() {
    // Leg 1 + Leg 4: owner's empty set with BOTH `config` and `text_fp` fingerprints refused by page.
    let a = member(Vectors::Client);
    let b = member(Vectors::Client);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    puts_real(&a, &one(), &[(0, "old chunk")]);
    share_base(&a, &b);
    later();

    // B moves doc to v2 and writes an owner's empty set with explicit fingerprints.
    b.engine.replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "" }, false).unwrap();
    let v2 = b.engine.document_stamp(&orders(&b.engine), &one()).unwrap().unwrap();
    let fp_config = 0xDEAD_BEEF_CAFE_BABEu64;
    let fp_text = [7u8; 16];
    assert!(
        b.engine
            .put_an_empty_set_of_the_owner(
                &shadow(&b.engine),
                &one(),
                v2,
                Vec::new(),
                fp_config,
                fp_text
            )
            .unwrap()
    );
    let owners_empty = raw_record(&b.engine, &one(), 0).expect("premise: owner's empty set");
    assert_eq!(owners_empty.config, Some(fp_config));
    assert_eq!(owners_empty.text_fp, Some(fp_text));
    let t = Hlc::new(a_quiet_millisecond(), 0);

    // A moves doc to v3 after T and puts a real chunk set S3.
    a.engine
        .replace(&orders(&a.engine), &one(), doc! { "_id": 1i64, "text": "v3" }, false)
        .unwrap();
    puts_real(&a, &one(), &[(0, "s3")]);
    // B's owner empty set arrives at A by a page (refused under S3, kept whole in VECTOR_REMOVALS).
    by_a_page(&a.engine, &b.engine, false);

    // Rewind A to T (between B's empty set and A's S3): the owner's empty set stands, field-for-field!
    let (_dir, path, answer) =
        restore_rewind_and_pay(&a.engine, t, kimmy_storage::rewind::RewindOptions::default(), true);
    assert!(answer.is_ok(), "CLAIM: not refused, empty set kept whole: {answer:?}");
    let after = Engine::open(&path).unwrap();
    assert!(
        after.get_vectors(&shadow(&after), &one()).unwrap().is_empty(),
        "CLAIM: old vectors are not back"
    );
    let restored_empty = raw_record(&after, &one(), 0).expect("CLAIM: empty set stands");
    assert_eq!(
        restored_empty, owners_empty,
        "CLAIM (leg 4, M6): restored owner's empty set equals the refused one field by field"
    );

    // Leg 2: two copies of the same empty set (same version & set id), earlier by a page (clause ii).
    let x = member(Vectors::Client);
    let y = member(Vectors::Client);
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    share_base(&x, &y);
    let v1 = x.engine.document_stamp(&orders(&x.engine), &one()).unwrap().unwrap();
    let shared_set = x.engine.new_vector_set();
    let e_copy = VectorRecord::empty_set(
        one(),
        v1,
        shared_set,
        None,
        Vec::new(),
        Some(fp_config),
        Some(fp_text),
    );
    // Earlier copy on X, later copy on Y (same version & set id, higher row stamp on Y).
    x.engine.put_vectors(&shadow(&x.engine), &one(), std::slice::from_ref(&e_copy)).unwrap();
    let t_between = Hlc::new(a_quiet_millisecond(), 0);
    y.engine.put_vectors(&shadow(&y.engine), &one(), std::slice::from_ref(&e_copy)).unwrap();
    // X's earlier copy arrives at Y by a page -> loses by row stamp (clause ii), kept whole!
    by_a_page(&y.engine, &x.engine, false);
    let (_dir2, path2, ans2) = restore_rewind_and_pay(
        &y.engine,
        t_between,
        kimmy_storage::rewind::RewindOptions::default(),
        true,
    );
    assert!(ans2.is_ok(), "CLAIM (leg 2): clause (ii) empty set restores cleanly: {ans2:?}");
    let after2 = Engine::open(&path2).unwrap();
    assert_eq!(raw_record(&after2, &one(), 0), Some(e_copy));
}

/// RW-31 leg 1: Retention collects a refusal name by its record's time, not its row's stamp; a T
/// between the two still refuses while the record stands.
#[test]
fn rw31_leg1_refusal_name_survives_past_row_stamp_until_record_time() {
    let a = member(Vectors::Client);
    let b = member(Vectors::Client);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    share_base(&a, &b);
    later();
    puts_real(&a, &one(), &[(0, "s1")]);
    let s1_entries = vector_entries_of(&a);
    let s1_stamp = s1_entries[0].stamp;
    let t = Hlc::new(a_quiet_millisecond(), 0);

    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
        .unwrap();
    puts_real(&b, &one(), &[(0, "s2")]);
    // Wait so refusal record time is strictly above `t`, then refuse S1 by page (no entry).
    later();
    by_a_page(&b.engine, &a.engine, false);
    let rec_time = b.engine.vector_removals().unwrap()[0].time;
    assert!(rec_time > s1_stamp.hlc);

    // Collect past S1's row stamp, but below the refusal record's time (and below T).
    b.engine
        .collect_garbage_at(s1_stamp.hlc.wall_ms + 1_002, RetentionPolicy::new(1, u64::MAX))
        .unwrap();
    assert_eq!(b.engine.vector_removals().unwrap().len(), 1, "premise: record stays");

    let (_dir, _path, ans) =
        restore_rewind_and_pay(&b.engine, t, kimmy_storage::rewind::RewindOptions::default(), true);
    assert!(ans.is_err(), "CLAIM: refusal name still stands and stops rewind to T");
}

/// RW-32: Two rewinds. A page's row P is refused under S1 and S3. Rewind 1 goes to S1's time;
/// Rewind 2 goes below S1: refused for P (`byo`) / given up (server), and S0 below P is NOT put back.
#[test]
fn rw32_two_rewinds_preserve_refusal_names_at_or_below_first_target() {
    for vectors in [Vectors::Client, Vectors::Server] {
        let a = member(vectors);
        let p_member = member(vectors);
        let s1_member = member(vectors);
        let s3_member = member(vectors);

        // S0 at v0 on A.
        a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v0" }).unwrap();
        puts_real(&a, &one(), &[(0, "s0")]);
        share_base(&a, &p_member);
        share_base(&a, &s1_member);
        share_base(&a, &s3_member);
        later();

        // P at v1 on p_member.
        p_member
            .engine
            .replace(&orders(&p_member.engine), &one(), doc! { "_id": 1i64, "text": "v1" }, false)
            .unwrap();
        puts_real(&p_member, &one(), &[(0, "p")]);
        let t2 = Hlc::new(a_quiet_millisecond(), 0);

        // S1 at v2 on s1_member, applied to A.
        s1_member
            .engine
            .replace(&orders(&s1_member.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
            .unwrap();
        puts_real(&s1_member, &one(), &[(0, "s1")]);
        a.engine.apply_batch(&everything(&s1_member.engine)).unwrap();
        let t1 = Hlc::new(a_quiet_millisecond(), 0);

        // S3 at v3 on s3_member, applied to A after T1.
        s3_member
            .engine
            .replace(&orders(&s3_member.engine), &one(), doc! { "_id": 1i64, "text": "v3" }, false)
            .unwrap();
        puts_real(&s3_member, &one(), &[(0, "s3")]);
        a.engine.apply_batch(&everything(&s3_member.engine)).unwrap();

        // P arrives at A by a page AFTER T1 (refused under S3, P's own stamp <= T2 < T1).
        by_a_page(&a.engine, &p_member.engine, false);

        // Rewind 1 to T1: restores S1, and RW7(b) keeps P's refusal name (since P.stamp <= T1)!
        a.engine.rewind_to(t1).expect("premise: rewind 1 to T1 succeeds");
        assert_eq!(a.engine.get_vectors(&shadow(&a.engine), &one()).unwrap()[0].text, "s1");

        // Rewind 2 to T2 (< S1, >= P): must see P's refusal name and NOT put S0 back!
        let ans2 = a.engine.rewind_to(t2);
        match vectors {
            Vectors::Client => {
                assert!(ans2.is_err(), "CLAIM (byo): rewind 2 refuses for P");
                assert_eq!(
                    a.engine.get_vectors(&shadow(&a.engine), &one()).unwrap()[0].text,
                    "s1",
                    "CLAIM (byo): S0 NOT put back"
                );
            }
            Vectors::Server => {
                let out = ans2.expect("CLAIM (server): rewind 2 gives up for P");
                assert_eq!(out.vectors_given_up_server.len(), 1);
                assert!(
                    a.engine.get_vectors(&shadow(&a.engine), &one()).unwrap().is_empty(),
                    "CLAIM (server): S0 NOT put back"
                );
            }
        }
    }
}

/// RW-33: A named refused row made from text that a late drop ended is struck as history: nothing of
/// it is back, and it refuses nothing (`byo`).
#[test]
fn rw33_refused_row_from_dropped_life_is_struck_as_history_and_refuses_nothing() {
    let a = member(Vectors::Client);
    let b = member(Vectors::Client);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "old life" }).unwrap();
    puts_real(&a, &one(), &[(0, "from old life")]);
    share_base(&a, &b);
    later();

    // B drops and recreates `shop.orders` BEFORE T!
    assert!(b.engine.drop_collection("shop", "orders").unwrap());
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let purger = tokio::spawn(Arc::clone(&b.engine).run_drop_purger());
        let started = std::time::Instant::now();
        while b
            .engine
            .create_collection_with_policy("shop", "orders", MergePolicy::Document, None)
            .is_err()
        {
            assert!(started.elapsed() < Duration::from_secs(30), "premise: drop purged");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        purger.abort();
    });
    later();
    b.engine.configure_vectors("shop", "orders", config(Vectors::Client)).unwrap();
    b.engine.insert(&orders(&b.engine), doc! { "_id": 1i64, "text": "new life" }).unwrap();
    puts_real(&b, &one(), &[(0, "new life v1")]);
    let t = Hlc::new(a_quiet_millisecond(), 0);

    // After T: B updates vectors to v2; then A's old-life row arrives via page -> refused as history
    // (or even if named by hand in VECTOR_REMOVALS, RW3 strikes it by `source_oldest <= bound`).
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "new life 2" }, false)
        .unwrap();
    puts_real(&b, &one(), &[(0, "new life v2")]);
    by_a_page(&b.engine, &a.engine, false);

    let (_dir, path, ans) =
        restore_rewind_and_pay(&b.engine, t, kimmy_storage::rewind::RewindOptions::default(), true);
    assert!(ans.is_ok(), "CLAIM: old-life row refuses nothing: {ans:?}");
    let after = Engine::open(&path).unwrap();
    assert_eq!(
        after.get_vectors(&shadow(&after), &one()).unwrap()[0].text,
        "new life v1",
        "CLAIM: new life v1 is restored, old life row struck"
    );
}

/// RW-35: Case (b), one node: server embeds, rewind goes on, writes empty set with NO fingerprints
/// and sets the rescan mark; `vectors_are_stale` reports true so the worker re-embeds from text at T.
/// Kills Mutant M8.
#[test]
fn rw35_case_b_one_node_writes_unfingerprinted_empty_set_and_marks_rescan() {
    let (m, target) =
        vectors_collected_before_the_target_and_rewritten_after_it(Vectors::Server, 1);
    let (_dir, path, answer) = restore_rewind_and_pay(
        &m.engine,
        target.t,
        kimmy_storage::rewind::RewindOptions::default(),
        true,
    );
    let out = answer.expect("CLAIM: server-embedded rewind goes on");
    assert_eq!(out.vectors_given_up_server.len(), 1);
    assert_eq!(out.vectors_given_up_server[0].id, one());

    let after = Engine::open(&path).unwrap();
    let empty = raw_record(&after, &one(), 0).expect("CLAIM: empty set stands");
    assert!(empty.is_empty_set(), "CLAIM: empty set");
    assert_eq!(empty.config, None, "CLAIM (M8): no config fingerprint");
    assert_eq!(empty.text_fp, None, "CLAIM (M8): no text fingerprint");
    assert!(
        after.vector_rescan(orders(&after).id).unwrap().is_some(),
        "CLAIM (M8): collection marked for rescan"
    );
    let doc = after.get(&orders(&after), &one()).unwrap().expect("doc at T");
    let stamp = after.document_stamp(&orders(&after), &one()).unwrap().unwrap().hlc;
    let ver = kimmy_storage::source_version(stamp, &doc, &config(Vectors::Server));
    assert!(
        after
            .vectors_are_stale(
                &shadow(&after),
                &one(),
                ver,
                config(Vectors::Server).fingerprint(),
                kimmy_core::Unstamped::ByVersion,
            )
            .unwrap(),
        "CLAIM (M8): worker reads the unfingerprinted empty set as stale and re-embeds"
    );
}

/// RW-36: Case (b), three members rewound; one (not the owner) lacks the set, pays empty set (id > T),
/// replicates to the owner which ends its kept copy, marks rescan, embeds a new set (id > T), and
/// all three converge on the owner's new set.
#[test]
fn rw36_three_members_non_owner_gives_up_and_all_end_with_owners_new_set() {
    let owner = member(Vectors::Server);
    let peer = member(Vectors::Server);
    let loser = member(Vectors::Server);

    owner.engine.insert(&orders(&owner.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    puts_real(&owner, &one(), &[(0, "s1")]);
    share_base(&owner, &peer);
    share_base(&owner, &loser);
    let between = a_quiet_millisecond();

    // Loser collects S1's entry while owner & peer keep it.
    loser
        .engine
        .replace(&orders(&loser.engine), &one(), doc! { "_id": 1i64, "text": "v1-b" }, false)
        .unwrap();
    let doc_v1b: Vec<_> = everything(&loser.engine)
        .into_iter()
        .filter(|e| e.collection == orders(&loser.engine).id)
        .collect();
    owner.engine.apply_batch(&doc_v1b).unwrap();
    peer.engine.apply_batch(&doc_v1b).unwrap();
    loser.engine.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let t = Hlc::new(a_quiet_millisecond(), 0);

    // After T: all three get S2.
    puts_real(&owner, &one(), &[(0, "s2")]);
    let s2 = vector_entries_of(&owner);
    peer.engine.apply_batch(&s2).unwrap();
    loser.engine.apply_batch(&s2).unwrap();

    // All three rewind to T and pay.
    let (_d1, p_owner, a1) = restore_rewind_and_pay(&owner.engine, t, Default::default(), true);
    let (_d2, p_peer, a2) = restore_rewind_and_pay(&peer.engine, t, Default::default(), true);
    let (_d3, p_loser, a3) = restore_rewind_and_pay(&loser.engine, t, Default::default(), true);
    assert!(a1.is_ok() && a2.is_ok() && a3.is_ok());

    let e_owner = Engine::open(&p_owner).unwrap();
    let e_peer = Engine::open(&p_peer).unwrap();
    let e_loser = Engine::open(&p_loser).unwrap();
    e_owner.clear_vector_rescan(orders(&e_owner).id).unwrap();

    // Loser's paid empty set replicates to owner and peer.
    let loser_empty_entries: Vec<_> = everything(&e_loser)
        .into_iter()
        .filter(|e| e.collection == shadow(&e_loser).id && e.stamp.node == e_loser.node_id())
        .collect();
    assert!(!loser_empty_entries.is_empty(), "premise: loser wrote empty set");
    e_owner.apply_batch(&loser_empty_entries).unwrap();
    e_peer.apply_batch(&loser_empty_entries).unwrap();

    assert!(
        e_owner.vector_rescan(orders(&e_owner).id).unwrap().is_some(),
        "CLAIM: arriving empty set marks the owner for rescan"
    );
    // Owner re-embeds doc 1 with a fresh set id > T.
    let read = e_owner.read_source(&orders(&e_owner), &one(), &[]).unwrap().unwrap();
    let new_set = e_owner.new_vector_set();
    assert!(new_set > t, "CLAIM: owner's new set id is above T");
    let cfg = config(Vectors::Server);
    let new_rec = VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: read.stamp.hlc,
        source_node: read.stamp.node,
        source_epoch: read.stamp.epoch,
        source_lives: Vec::new(),
        marker: false,
        set: new_set,
        vector: vec![0.0, 1.0, 0.0, 0.0],
        text: "re-embedded".into(),
        config: Some(cfg.fingerprint()),
        source_oldest: read.oldest,
        text_fp: Some(kimmy_storage::text_fingerprint("v1-b")),
    };
    assert_eq!(e_owner.put_vectors(&shadow(&e_owner), &one(), &[new_rec]).unwrap(), 1);
    let owner_new: Vec<_> = everything(&e_owner)
        .into_iter()
        .filter(|e| e.collection == shadow(&e_owner).id && e.stamp.node == e_owner.node_id())
        .collect();
    e_peer.apply_batch(&owner_new).unwrap();
    e_loser.apply_batch(&owner_new).unwrap();

    for (who, e) in [("owner", &e_owner), ("peer", &e_peer), ("loser", &e_loser)] {
        let got = e.get_vectors(&shadow(e), &one()).unwrap();
        assert_eq!(got.len(), 1, "{who}");
        assert_eq!(got[0].text, "re-embedded", "CLAIM: {who} holds owner's new set");
        assert!(got[0].set > t, "CLAIM: {who}'s set id is above T");
    }
}

/// RW-37: Case (c), 25 missing-vector docs + 1 intact doc:
/// - without flag: stops, all 25 named, nothing written (kills Mutant M9);
/// - with `--allow-missing-vectors`: goes on, all 25 listed, each gets empty set on pay, and the
///   26th intact doc keeps its vectors as at T.
#[test]
fn rw37_case_c_with_and_without_allow_missing_vectors_flag() {
    const COUNT: i64 = 25;
    let m = member(Vectors::Client);
    let e = &m.engine;
    let ids: Vec<DocId> = (1..=COUNT).map(|n| id_of(n, COUNT)).collect();
    for id in &ids {
        e.insert(&orders(e), doc! { "_id": id_bson(id), "text": LONG }).unwrap();
        puts(&m, id, &[(0, "text before")]);
    }
    let between = a_quiet_millisecond();
    for id in &ids {
        e.replace(&orders(e), id, doc! { "_id": id_bson(id), "text": SHORT }, false).unwrap();
    }
    // Add a 26th document AFTER `between` so its vectors survive retention!
    let intact = DocId::String("intact-doc".into());
    e.insert(&orders(e), doc! { "_id": "intact-doc", "text": "intact" }).unwrap();
    puts(&m, &intact, &[(0, "intact before")]);
    e.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let target_t = Hlc::new(a_quiet_millisecond(), 0);
    for id in &ids {
        puts(&m, id, &[(0, "text after")]);
    }
    puts(&m, &intact, &[(0, "intact after")]);

    // Without flag: stopped, all 25 named, nothing written.
    let (_d1, p1, stopped) = restore_rewind_and_pay(
        e,
        target_t,
        kimmy_storage::rewind::RewindOptions { allow_missing_vectors: false },
        true,
    );
    let err = stopped.expect_err("CLAIM: stopped without flag").to_string();
    for n in 1..=COUNT {
        assert!(err.contains(&format!("doc-{n:02}")), "CLAIM (M9): doc-{n:02} named: {err}");
    }
    assert!(!err.contains("intact-doc"), "CLAIM: intact doc is NOT listed");
    let unchanged = Engine::open(&p1).unwrap();
    assert_eq!(
        unchanged.get_vectors(&shadow(&unchanged), &intact).unwrap()[0].text,
        "intact after"
    );

    // With flag: goes on, all 25 listed & paid empty sets, intact doc restored to "intact before".
    let (_d2, p2, allowed) = restore_rewind_and_pay(
        e,
        target_t,
        kimmy_storage::rewind::RewindOptions { allow_missing_vectors: true },
        true,
    );
    let out = allowed.expect("CLAIM: allowed with flag");
    assert_eq!(out.vectors_given_up_client.len(), COUNT as usize);
    let after = Engine::open(&p2).unwrap();
    assert_eq!(
        after.get_vectors(&shadow(&after), &intact).unwrap()[0].text,
        "intact before",
        "CLAIM: flag does not give up documents that could be restored"
    );
    for n in 1..=COUNT {
        let id = id_of(n, COUNT);
        assert!(after.get_vectors(&shadow(&after), &id).unwrap().is_empty());
        let empty = raw_record(&after, &id, 0).expect("CLAIM: empty set paid");
        assert!(empty.is_empty_set() && empty.config.is_none() && empty.text_fp.is_none());
    }
}

/// RW-38: Second restore after a giving up (three targets relative to first target T1 and pay time e).
#[test]
fn rw38_second_restore_after_giving_up_three_targets() {
    let a = member(Vectors::Client);
    let b = member(Vectors::Client);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v0" }).unwrap();
    puts_real(&a, &one(), &[(0, "s0")]);
    share_base(&a, &b);
    let t_below = Hlc::new(a_quiet_millisecond(), 0);

    // S1 (two chunks: chunk 0 collected, chunk 1 kept) stamped after t_below.
    a.engine
        .replace(&orders(&a.engine), &one(), doc! { "_id": 1i64, "text": "v1" }, false)
        .unwrap();
    let read = a.engine.read_source(&orders(&a.engine), &one(), &[]).unwrap().unwrap();
    let set_id = a.engine.new_vector_set();
    let mk = |chunk: u32, text: &str| VectorRecord {
        source: one(),
        chunk,
        source_hlc: read.stamp.hlc,
        source_node: read.stamp.node,
        source_epoch: read.stamp.epoch,
        source_lives: Vec::new(),
        marker: false,
        set: set_id,
        vector: vec![chunk as f32, 1.0, 0.0, 0.0],
        text: text.into(),
        config: None,
        source_oldest: read.oldest,
        text_fp: None,
    };
    a.engine.put_vectors(&shadow(&a.engine), &one(), &[mk(0, "s1-0")]).unwrap();
    let c0 = vector_entries_of(&a).into_iter().max_by_key(|e| e.stamp).unwrap();
    let between = a_quiet_millisecond();
    let a2 = member(Vectors::Client);
    share_base(&a, &a2);
    a2.engine.put_vectors(&shadow(&a2.engine), &one(), &[mk(1, "s1-1")]).unwrap();
    let c1 = vector_entries_of(&a2).into_iter().max_by_key(|e| e.stamp).unwrap();
    // Keep B's parent doc 1 entry after `between` so retention collects only S1.0, not parent doc 1.
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v1-b" }, false)
        .unwrap();
    let t1 = Hlc::new(a_quiet_millisecond(), 0);

    // B moves to v2 & S2 after T1, refuses S1.0 and S1.1, collects S1.0.
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
        .unwrap();
    puts_real(&b, &one(), &[(0, "s2")]);
    b.engine.apply_batch(&[c0.clone(), c1.clone()]).unwrap();
    b.engine.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();

    // First restore to T1 with `--allow-missing-vectors`, and pay at wall time `e`.
    let (_d1, p1, ans1) = restore_rewind_and_pay(
        &b.engine,
        t1,
        kimmy_storage::rewind::RewindOptions { allow_missing_vectors: true },
        true,
    );
    assert!(ans1.is_ok());
    let paid_store = Engine::open(&p1).unwrap();
    let empty_stamp =
        paid_store.document_stamp(&shadow(&paid_store), &key_of(&one(), 0)).unwrap().unwrap().hlc;
    let at_or_above_e = Hlc::new(a_quiet_millisecond(), 0);
    assert!(at_or_above_e > empty_stamp);

    // Target 1: at or above `e` -> NOT stopped; empty set stands; no row of S1 is back.
    let (_d2, p2, r_above) =
        restore_rewind_and_pay(&paid_store, at_or_above_e, Default::default(), true);
    assert!(r_above.is_ok(), "CLAIM (target >= e): not stopped: {r_above:?}");
    let s_above = Engine::open(&p2).unwrap();
    assert!(s_above.get_vectors(&shadow(&s_above), &one()).unwrap().is_empty());
    assert!(raw_record(&s_above, &one(), 0).is_some_and(|r| r.is_empty_set()));

    // Target 2: between T1 and `e` -> empty set discarded, S1 chosen again -> `byo` stops again!
    let between_t1_and_e = Hlc::new((t1.wall_ms + empty_stamp.wall_ms) / 2, 0);
    assert!(between_t1_and_e >= t1 && between_t1_and_e < empty_stamp);
    let (_d3, _p3, r_mid) =
        restore_rewind_and_pay(&paid_store, between_t1_and_e, Default::default(), true);
    assert!(r_mid.is_err(), "CLAIM (T1 <= target < e): byo stops again");

    // Target 3: below T1 (at t_below) -> S0 stands! (Or if S0 was collected, stops.)
    let (_d4, _p4, r_low) = restore_rewind_and_pay(&paid_store, t_below, Default::default(), true);
    // S0 was before `between`, so its entry was also collected; either way it is consistent with first restore!
    assert!(r_low.is_err(), "CLAIM (below T1): same answer as first restore");
}

/// RW-39: Case (a) asks "tombstone at or above lost set's version" of the document AS THE REWIND
/// LEAVES IT, in both directions:
/// - Leg 1: tombstone at T, live today -> goes on, nothing left, NOT listed, nothing owed.
/// - Leg 2: live at T, deleted (tombstone) today -> NOT Case (a); goes to (b) or (c)!
#[test]
fn rw39_case_a_judges_parent_as_the_rewind_leaves_it_both_directions() {
    // Leg 1: tombstone at T, live today (test both Client and Server).
    for vectors in [Vectors::Client, Vectors::Server] {
        let m = member(vectors);
        let e = &m.engine;
        e.insert(&orders(e), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        puts_real(&m, &one(), &[(0, "s1")]);
        let between = a_quiet_millisecond();
        // Delete doc 1 BEFORE T (without cleaning up vectors yet), then collect S1's entry!
        assert!(e.delete(&orders(e), &one()).unwrap());
        e.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
        let t = Hlc::new(a_quiet_millisecond(), 0);

        // After T: re-insert doc 1 (so it is LIVE today) and replace chunk 0 with S2!
        e.insert(&orders(e), doc! { "_id": 1i64, "text": "v2 live today" }).unwrap();
        puts_real(&m, &one(), &[(0, "s2")]);
        assert!(e.get(&orders(e), &one()).unwrap().is_some(), "premise: live today");

        let (_dir, path, answer) = restore_rewind_and_pay(e, t, Default::default(), true);
        let out = answer.expect("CLAIM (leg 1): tombstone at T -> Case (a), goes on even for byo");
        assert!(out.vectors_given_up_server.is_empty(), "CLAIM (leg 1): not listed");
        assert!(out.vectors_given_up_client.is_empty(), "CLAIM (leg 1): not listed");
        let after = Engine::open(&path).unwrap();
        assert_eq!(after.get(&orders(&after), &one()).unwrap(), None, "premise: tombstone at T");
        assert!(after.get_vectors(&shadow(&after), &one()).unwrap().is_empty());
        assert!(
            raw_record(&after, &one(), 0).is_none(),
            "CLAIM (leg 1): nothing left, no empty set"
        );
        assert_eq!(after.vectors_owed_count().unwrap(), 0, "CLAIM (leg 1): nothing owed");
        assert_eq!(after.vector_rescan(orders(&after).id).unwrap(), None, "CLAIM (leg 1): no mark");
    }

    // Leg 2: live at T, deleted (tombstone) today (test both Client and Server).
    for vectors in [Vectors::Client, Vectors::Server] {
        let m = member(vectors);
        let e = &m.engine;
        e.insert(&orders(e), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        puts_real(&m, &one(), &[(0, "s1")]);
        let between = a_quiet_millisecond();
        e.replace(&orders(e), &one(), doc! { "_id": 1i64, "text": "v2" }, false).unwrap();
        e.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
        let t = Hlc::new(a_quiet_millisecond(), 0);

        // After T: delete doc 1 AND clean up its vectors (so doc 1 is a TOMBSTONE today!).
        deleted_by_mistake(&m);
        assert!(e.get(&orders(e), &one()).unwrap().is_none(), "premise: deleted today");

        let (_dir, path, answer) = restore_rewind_and_pay(e, t, Default::default(), true);
        match vectors {
            Vectors::Client => {
                assert!(
                    answer.is_err(),
                    "CLAIM (leg 2, byo): live at T -> Case (c), MUST STOP even though deleted today"
                );
            }
            Vectors::Server => {
                let out = answer.expect("CLAIM (leg 2, server): Case (b), given up");
                assert_eq!(
                    out.vectors_given_up_server.len(),
                    1,
                    "CLAIM (leg 2, server): listed as given up, NOT Case (a)"
                );
                let after = Engine::open(&path).unwrap();
                assert!(raw_record(&after, &one(), 0).is_some_and(|r| r.is_empty_set()));
                assert!(after.vector_rescan(orders(&after).id).unwrap().is_some());
            }
        }
    }
}

/// RW-40: Vectors turned off while the vector collection still stands is read as Case (c) (not (b)).
#[test]
fn rw40_vectors_turned_off_while_shadow_stands_is_case_c() {
    let m = member(Vectors::Server);
    let e = &m.engine;
    e.insert(&orders(e), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    puts_real(&m, &one(), &[(0, "s1")]);
    let between = a_quiet_millisecond();
    // Turn vectors OFF BEFORE T (keeping the shadow!), and collect S1's entry.
    assert!(e.disable_vectors("shop", "orders", false).unwrap());
    e.replace(&orders(e), &one(), doc! { "_id": 1i64, "text": "v2" }, false).unwrap();
    e.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let t = Hlc::new(a_quiet_millisecond(), 0);

    // After T: put S2 directly into the standing shadow.
    let shadow_meta = e.get_collection("shop", "orders.__vectors").unwrap();
    let read = e.read_source(&orders(e), &one(), &[]).unwrap().unwrap();
    let rec = VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: read.stamp.hlc,
        source_node: read.stamp.node,
        source_epoch: read.stamp.epoch,
        source_lives: Vec::new(),
        marker: false,
        set: e.new_vector_set(),
        vector: vec![0.0, 1.0, 0.0, 0.0],
        text: "s2".into(),
        config: None,
        source_oldest: read.oldest,
        text_fp: None,
    };
    e.put_vectors(&shadow_meta, &one(), &[rec]).unwrap();

    let (_dir, _path, ans) = restore_rewind_and_pay(e, t, Default::default(), true);
    assert!(
        ans.is_err(),
        "CLAIM (RW-40): vectors turned off while shadow stands is Case (c) and stops without flag"
    );
}

/// RW-41: After a giving up and pay on a non-owner, a late row of the lost set arrives by an entry:
/// refused and named, and the empty set stands.
#[test]
fn rw41_late_row_of_lost_set_after_giving_up_is_refused_and_empty_set_stands() {
    let a = member(Vectors::Server);
    let b = member(Vectors::Server);
    a.engine.insert(&orders(&a.engine), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    share_base(&a, &b);
    later();
    // B writes S1 and collects it; A independently writes a copy of v1's vectors that B never witnessed.
    puts_real(&b, &one(), &[(0, "s1-b")]);
    puts_real(&a, &one(), &[(0, "s1-a")]);
    let s1_entries = vector_entries_of(&a);
    let between = a_quiet_millisecond();
    b.engine
        .replace(&orders(&b.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
        .unwrap();
    b.engine.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let t = Hlc::new(a_quiet_millisecond(), 0);
    puts_real(&b, &one(), &[(0, "s2")]);

    let (_dir, path, ans) = restore_rewind_and_pay(&b.engine, t, Default::default(), true);
    assert!(ans.is_ok());
    let after = Engine::open(&path).unwrap();
    let empty_before = raw_record(&after, &one(), 0).expect("premise: empty set stands");
    assert!(empty_before.is_empty_set());

    // Now a row of the lost set S1 arrives on `after` by an entry.
    after.apply_batch(&s1_entries).unwrap();
    assert_eq!(raw_record(&after, &one(), 0), Some(empty_before), "CLAIM: empty set stands");
    assert!(
        after.vector_removals().unwrap().iter().any(|rec| !rec.removal.refused.is_empty()),
        "CLAIM: late row of lost set is refused and named"
    );
}

/// RW-43: Engine::open does NOT pay `vectors_owed`; a node's start calls `pay_vectors_owed()`,
/// writes the empty set, and clears the list so a second open + pay writes nothing new.
#[test]
fn rw43_open_never_pays_startup_pays_once_and_clears_list() {
    let (m, target) =
        vectors_collected_before_the_target_and_rewritten_after_it(Vectors::Server, 1);
    // Do NOT pay during restore_rewind_and_pay!
    let (_dir, path, ans) = restore_rewind_and_pay(&m.engine, target.t, Default::default(), false);
    assert!(ans.is_ok());

    // Reopen without calling pay: list is STILL pending and NO empty set was written by `open`!
    {
        let opened = Engine::open(&path).unwrap();
        assert_eq!(opened.vectors_owed_count().unwrap(), 1, "CLAIM: open does not pay");
        assert!(raw_record(&opened, &one(), 0).is_none(), "CLAIM: no empty set before pay");

        // Node startup pays the list.
        assert_eq!(opened.pay_vectors_owed().unwrap(), 1);
        assert_eq!(opened.vectors_owed_count().unwrap(), 0, "CLAIM: list cleared");
    }

    // Reopen once more and record the empty set stamp; calling pay again writes nothing new.
    let again = Engine::open(&path).unwrap();
    let stamp1 = again.document_stamp(&shadow(&again), &key_of(&one(), 0)).unwrap().unwrap();
    assert_eq!(again.pay_vectors_owed().unwrap(), 0, "CLAIM: nothing left to pay");
    let stamp2 = again.document_stamp(&shadow(&again), &key_of(&one(), 0)).unwrap().unwrap();
    assert_eq!(stamp1, stamp2, "CLAIM: nothing new written on second start");
}

/// RW-44: Two legs on a non-owner: (1) stored doc is older than lost set V' (V < V');
/// (2) document is not here at all.
/// - With `byo`: named and stopped in BOTH legs.
/// - With server-embeds: empty set carries version V' (NOT V! Kills Mutant M7), beats the owner's
///   kept copy of V', owner marks rescan & re-embeds, all members converge on owner's new set.
#[test]
fn rw44_older_or_absent_document_uses_lost_sets_version_and_is_not_case_a() {
    for absent_on_loser in [false, true] {
        for vectors in [Vectors::Client, Vectors::Server] {
            let owner = member(vectors);
            let loser = member(vectors);

            if !absent_on_loser {
                owner
                    .engine
                    .insert(&orders(&owner.engine), doc! { "_id": 1i64, "text": "v1" })
                    .unwrap();
                share_base(&owner, &loser);
            } else {
                // Loser has the collection + shadow, but NEVER received document 1.
                owner
                    .engine
                    .insert(&orders(&owner.engine), doc! { "_id": 1i64, "text": "v1" })
                    .unwrap();
            }
            later();
            // Owner updates doc 1 to v2 (V') and embeds S' (2 chunks). Loser does NOT get doc v2!
            owner
                .engine
                .replace(&orders(&owner.engine), &one(), doc! { "_id": 1i64, "text": "v2" }, false)
                .unwrap();
            let v_prime =
                owner.engine.document_stamp(&orders(&owner.engine), &one()).unwrap().unwrap();
            puts_real(&owner, &one(), &[(0, "s_prime_0"), (1, "s_prime_1")]);
            let t = Hlc::new(a_quiet_millisecond(), 0);

            // A third member writes v3 & S3 after T; loser takes S3 and refuses owner's S' via page.
            let c = member(vectors);
            share_base(&owner, &c);
            c.engine
                .replace(&orders(&c.engine), &one(), doc! { "_id": 1i64, "text": "v3" }, false)
                .unwrap();
            puts_real(&c, &one(), &[(0, "s3")]);
            loser.engine.apply_batch(&vector_entries_of(&c)).unwrap();
            by_a_page(&loser.engine, &owner.engine, false); // refuses S' (version V') by page!

            let (_dir, path, ans) =
                restore_rewind_and_pay(&loser.engine, t, Default::default(), true);
            match vectors {
                Vectors::Client => {
                    let err = ans.expect_err("CLAIM (byo): must stop (absent/older is NOT Case a)");
                    assert!(err.to_string().contains("shop.orders 1"), "{err}");
                }
                Vectors::Server => {
                    let out = ans.expect("CLAIM (server): given up");
                    assert_eq!(out.vectors_given_up_server.len(), 1);
                    let e_loser = Engine::open(&path).unwrap();
                    let empty = raw_record(&e_loser, &one(), 0).expect("CLAIM: empty set paid");
                    assert_eq!(
                        empty.source_stamp(),
                        v_prime,
                        "CLAIM (M7): empty set carries lost set's version V', not stored doc's older/absent version"
                    );
                    // Replicate loser's empty set to owner: MUST beat owner's kept S' of version V'!
                    let loser_entries: Vec<_> = everything(&e_loser)
                        .into_iter()
                        .filter(|e| {
                            e.collection == shadow(&e_loser).id && e.stamp.node == e_loser.node_id()
                        })
                        .collect();
                    owner.engine.clear_vector_rescan(orders(&owner.engine).id).unwrap();
                    owner.engine.apply_batch(&loser_entries).unwrap();
                    assert!(
                        owner
                            .engine
                            .get_vectors(&shadow(&owner.engine), &one())
                            .unwrap()
                            .is_empty(),
                        "CLAIM (M7): empty set at V' ended owner's kept copy S'"
                    );
                    assert!(
                        owner.engine.vector_rescan(orders(&owner.engine).id).unwrap().is_some(),
                        "CLAIM (M7): owner marked to re-embed"
                    );
                }
            }
        }
    }
}

/// RW-45: Two rewinds on one engine before `pay_vectors_owed`: the second rewind to an earlier T0
/// where S0 can be had strikes the planned document from `vectors_owed` so S0 stands after pay,
/// while an unplanned document stays on the list and is paid.
#[test]
fn rw45_second_rewind_before_pay_strikes_planned_doc_and_keeps_unplanned_doc() {
    let m = member(Vectors::Server);
    let e = &m.engine;
    let doc1 = DocId::Int64(1);
    let doc2 = DocId::Int64(2);
    let peer = member(Vectors::Server);
    e.insert(&orders(e), doc! { "_id": 1i64, "text": "d1-v0" }).unwrap();
    e.insert(&orders(e), doc! { "_id": 2i64, "text": "d2-v0" }).unwrap();
    share_base(&m, &peer);
    // Doc 2's chunk written BEFORE retention cutoff (will be collected).
    puts_real(&m, &doc2, &[(0, "d2-old")]);
    let between = a_quiet_millisecond();
    // Doc 1's S0 and parent doc updates written AFTER retention cutoff (will survive!).
    e.replace(&orders(e), &doc1, doc! { "_id": 1i64, "text": "d1-v0b" }, false).unwrap();
    puts_real(&m, &doc1, &[(0, "d1-s0")]);
    e.replace(&orders(e), &doc2, doc! { "_id": 2i64, "text": "d2-v1" }, false).unwrap();
    e.collect_garbage_at(between + 1_000, RetentionPolicy::new(1, u64::MAX)).unwrap();
    let t0 = Hlc::new(a_quiet_millisecond(), 0);

    // Between T0 and T1: doc 1 gets a page-only S1 (refused under S2 later) so Rewind 1 to T1 gives up doc 1.
    peer.engine
        .replace(&orders(&peer.engine), &doc1, doc! { "_id": 1i64, "text": "d1-v1" }, false)
        .unwrap();
    puts_real(&peer, &doc1, &[(0, "d1-s1")]);
    let t1 = Hlc::new(a_quiet_millisecond(), 0);

    // After T1: doc 1 gets S2 and refuses peer's S1 by page; doc 2 gets rewritten after T1.
    e.replace(&orders(e), &doc1, doc! { "_id": 1i64, "text": "d1-v2" }, false).unwrap();
    puts_real(&m, &doc1, &[(0, "d1-s2")]);
    by_a_page(e, &peer.engine, false);
    puts_real(&m, &doc2, &[(0, "d2-after")]);

    // Rewind 1 to T1 (without paying!): gives up BOTH doc 1 and doc 2.
    let out1 = e.rewind_to(t1).expect("premise: rewind 1 succeeds");
    assert_eq!(out1.vectors_given_up_server.len(), 2, "premise: both doc 1 and doc 2 given up");
    assert_eq!(e.vectors_owed_count().unwrap(), 2);

    // Rewind 2 to T0 BEFORE paying: doc 1 is planned and S0 is restored (struck from vectors_owed!);
    // doc 2 had NO change between T0 and T1 (its entries > T1 were already discarded by Rewind 1!),
    // so doc 2 is NOT planned by Rewind 2 and STAYS on `vectors_owed`!
    let out2 = e.rewind_to(t0).expect("premise: rewind 2 succeeds");
    assert!(out2.vectors_given_up_server.is_empty());
    assert_eq!(e.vectors_owed_count().unwrap(), 1, "CLAIM: doc 1 struck, unplanned doc 2 stays");

    // Now pay! Doc 1 MUST keep S0; doc 2 gets its empty set!
    assert_eq!(e.pay_vectors_owed().unwrap(), 1);
    assert_eq!(
        e.get_vectors(&shadow(e), &doc1).unwrap()[0].text,
        "d1-s0",
        "CLAIM (RW-45): pay does not delete S0 that second rewind restored"
    );
    assert!(raw_record(e, &doc2, 0).is_some_and(|r| r.is_empty_set()), "CLAIM: doc 2 paid");
}

/// RW-48: (1) Pay interrupted after first batch resumes cleanly and pays none twice;
/// (2) Rewind before `write_replay_floor` leaves `own_position_at_open()` untouched because `open`
/// never pays `vectors_owed`.
#[test]
fn rw48_batched_pay_resumes_cleanly_and_open_preserves_replay_floor() {
    const COUNT: i64 = 5;
    let (m, target) =
        vectors_collected_before_the_target_and_rewritten_after_it(Vectors::Server, COUNT);
    let (_dir, path, ans) = restore_rewind_and_pay(&m.engine, target.t, Default::default(), false);
    assert!(ans.is_ok());

    // Open (simulating restore before write_replay_floor): `own_position_at_open()` is captured
    // BEFORE paying, and `open` wrote NO empty sets.
    let pos_at_open = {
        let store = Engine::open(&path).unwrap();
        assert_eq!(store.vectors_owed_count().unwrap(), COUNT as usize);
        let pos = store.own_position_at_open();
        // Pay only the first batch of 2, then "crash" (drop store).
        assert_eq!(store.pay_vectors_owed_batch(2).unwrap(), 2);
        assert_eq!(store.vectors_owed_count().unwrap(), (COUNT - 2) as usize);
        pos
    };

    // Record stamps of the first 2 paid empty sets.
    let restarted = Engine::open(&path).unwrap();
    let paid_first: Vec<(DocId, kimmy_core::Stamp)> = (1..=COUNT)
        .filter_map(|n| {
            let id = id_of(n, COUNT);
            restarted.document_stamp(&shadow(&restarted), &key_of(&id, 0)).unwrap().map(|s| (id, s))
        })
        .collect();
    assert_eq!(paid_first.len(), 2, "premise: exactly 2 paid in first batch");
    for (_, stamp) in &paid_first {
        assert!(
            stamp.hlc > pos_at_open,
            "CLAIM (RW-48): paid empty set is strictly above pre-pay replay floor"
        );
    }

    // Node start pays the remaining 3, touching none of the first 2.
    assert_eq!(restarted.pay_vectors_owed().unwrap(), (COUNT - 2) as usize);
    assert_eq!(restarted.vectors_owed_count().unwrap(), 0);
    for (id, old_stamp) in &paid_first {
        let now = restarted.document_stamp(&shadow(&restarted), &key_of(id, 0)).unwrap().unwrap();
        assert_eq!(now, *old_stamp, "CLAIM (RW-48): first batch was not paid twice");
    }
    for n in 1..=COUNT {
        assert!(raw_record(&restarted, &id_of(n, COUNT), 0).is_some_and(|r| r.is_empty_set()));
    }
}
