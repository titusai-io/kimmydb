//! A document's vectors are one set at a time on every member.
//!
//! Two members write vectors for one document without having heard of each other: three chunks on one, and one
//! chunk on the other. After they have exchanged everything, each must hold the later write alone, whatever the
//! order and whatever the door the older chunks come in by: an entry, a page of a snapshot, or a converge's page. A
//! later set that is shorter must never leave the longer set's extra chunks behind, and a member that removes the
//! vectors of a deleted document late must never remove vectors that were written after the delete.
//!
//! Public API only. A client's vectors are put with `Engine::put_vectors`, as the vectors route does; where the
//! server makes them, the records are the ones its worker writes (a configuration fingerprint, and the version of
//! the document). The members exchange by hand, as a pull does: everything one holds, applied to the other.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Epoch, Hlc, MergePolicy, NodeId, OpKind, OplogEntry, ProviderConfig, Stamp,
    VectorConfig, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine, SnapshotProgress, WalkScope};

const OLD: &str = "the old text of the document";
const NEW: &str = "the NEW text of the document, written later";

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
        chunk: Default::default(),
    }
}

fn later() {
    std::thread::sleep(Duration::from_millis(10));
}

struct Member {
    engine: Arc<Engine>,
    vectors: Vectors,
    _dir: tempfile::TempDir,
}

/// A member with no collection yet.
fn member(vectors: Vectors) -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    Member { engine, vectors, _dir: dir }
}

/// A member that has `shop.orders` with its vectors configured and nothing in it.
fn the_one_with_the_collection(vectors: Vectors) -> Member {
    let m = member(vectors);
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config(vectors)).unwrap();
    m
}

/// Everything a member's log holds, in stamp order.
fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

/// `to` takes everything `from` holds, in one batch, as a pull does.
fn takes_all_of(to: &Member, from: &Member) {
    to.engine.apply_batch(&everything(&from.engine)).expect("premise: the batch is applied");
}

/// Both ways, twice: nothing is left that either could still send.
fn exchange(a: &Member, b: &Member) {
    for _ in 0..2 {
        takes_all_of(a, b);
        takes_all_of(b, a);
    }
}

fn orders(e: &Engine) -> CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn one() -> DocId {
    DocId::Int64(1)
}

/// The key chunk `n` of document 1 is stored under.
fn key(n: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&one()), n)
}

fn insert_the_document(m: &Member, text: &str) {
    m.engine.insert(&orders(&m.engine), doc! { "_id": 1i64, "text": text }).unwrap();
}

fn rewrite_the_document(m: &Member, text: &str) {
    let wrote = m
        .engine
        .replace(&orders(&m.engine), &one(), doc! { "_id": 1i64, "text": text }, false)
        .unwrap();
    assert!(wrote.modified, "premise: the document is rewritten");
}

/// The records of a set of chunks `(number, text)` of document 1, made from the document as this member stores it now.
fn the_set(m: &Member, chunks: &[(u32, &str)]) -> Vec<VectorRecord> {
    let read = m
        .engine
        .read_source(&orders(&m.engine), &one(), &[])
        .unwrap()
        .expect("premise: document 1 is held");
    let set = m.engine.new_vector_set();
    chunks
        .iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk: *chunk,
            source_hlc: read.stamp.hlc,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set,
            vector: vec![*chunk as f32, 1.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: Some(config(m.vectors).fingerprint()),
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect()
}

fn writes(m: &Member, chunks: &[(u32, &str)]) {
    let records = the_set(m, chunks);
    assert_eq!(
        m.engine.put_vectors(&shadow(&m.engine), &one(), &records).unwrap(),
        chunks.len(),
        "premise: the set is stored"
    );
}

/// The texts of document 1's chunks, in the order of their numbers.
fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

fn the_text(s: &str) -> Vec<String> {
    vec![s.to_string()]
}

fn strings(of: &[&str]) -> Vec<String> {
    of.iter().map(|s| s.to_string()).collect()
}

/// Two members that hold the collection and the document, with no vectors on either.
fn two_with_the_document(vectors: Vectors) -> (Member, Member) {
    let a = the_one_with_the_collection(vectors);
    insert_the_document(&a, OLD);
    let b = member(vectors);
    takes_all_of(&b, &a);
    assert_eq!(
        b.engine.get(&orders(&b.engine), &one()).unwrap(),
        Some(doc! { "_id": 1i64, "text": OLD }),
        "premise: both hold the document"
    );
    assert_eq!(texts(&b.engine), Vec::<String>::new(), "premise: no vectors yet");
    (a, b)
}

/// Three chunks written on A, then, before they reach B, one chunk written on B for the same version of the document.
fn three_on_a_and_one_on_b(vectors: Vectors) -> (Member, Member) {
    let (a, b) = two_with_the_document(vectors);
    writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    writes(&b, &[(0, "new zero")]);
    assert_eq!(
        (texts(&a.engine), texts(&b.engine)),
        (strings(&["old zero", "old one", "old two"]), the_text("new zero")),
        "premise: each holds its own set, and neither has heard of the other"
    );
    (a, b)
}

#[test]
fn a_shorter_set_written_later_on_another_member_replaces_the_longer_one_on_both() {
    for vectors in [Vectors::Server, Vectors::Client] {
        let (a, b) = three_on_a_and_one_on_b(vectors);
        exchange(&a, &b);
        assert_eq!(
            (texts(&a.engine), texts(&b.engine)),
            (the_text("new zero"), the_text("new zero")),
            "CLAIM ({vectors:?}): both members hold the later set alone, with no chunk of the replaced one"
        );
    }
}

#[test]
fn no_chunk_of_the_replaced_set_is_found_by_its_text_after_the_exchange() {
    let (a, b) = three_on_a_and_one_on_b(Vectors::Client);
    exchange(&a, &b);
    let mut found = Vec::new();
    for (name, e) in [("A", &a.engine), ("B", &b.engine)] {
        e.for_each_vector(&shadow(e), WalkScope::Request, |_, record| {
            if record.text.starts_with("old") {
                found.push(format!("{name} holds {:?}", record.text));
            }
            Ok(true)
        })
        .unwrap();
    }
    assert_eq!(
        found,
        Vec::<String>::new(),
        "CLAIM: a scan of the vectors finds no text of the replaced set on either member"
    );
}

#[test]
fn a_shorter_set_made_from_a_newer_version_of_the_document_replaces_the_longer_one_on_both() {
    for vectors in [Vectors::Server, Vectors::Client] {
        let (a, b) = two_with_the_document(vectors);
        writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
        later();
        // The document is changed on B before B has the chunks, and B's one chunk is made from that version.
        rewrite_the_document(&b, NEW);
        writes(&b, &[(0, "new zero")]);
        assert_eq!(
            (texts(&a.engine), texts(&b.engine)),
            (strings(&["old zero", "old one", "old two"]), the_text("new zero")),
            "premise: each holds its own set"
        );
        exchange(&a, &b);
        assert_eq!(
            (a.engine.get(&orders(&a.engine), &one()).unwrap(), texts(&a.engine), texts(&b.engine)),
            (Some(doc! { "_id": 1i64, "text": NEW }), the_text("new zero"), the_text("new zero")),
            "CLAIM ({vectors:?}): both hold the newer document and the set made from it alone"
        );
    }
}

/// B holds the later set and the document. A's older set arrives by an entry after it.
fn b_holds_the_later_set_and_a_has_the_older_one() -> (Member, Member) {
    let (a, b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    rewrite_the_document(&b, NEW);
    writes(&b, &[(0, "new zero")]);
    (a, b)
}

#[test]
fn the_rest_of_an_older_set_arriving_after_a_newer_one_is_refused() {
    let (a, b) = b_holds_the_later_set_and_a_has_the_older_one();
    takes_all_of(&b, &a);
    assert_eq!(
        texts(&b.engine),
        the_text("new zero"),
        "CLAIM: B holds the newer set alone; no chunk of the older set that arrived after it is held"
    );
}

#[test]
fn a_newer_sets_chunk_removes_the_chunks_of_the_older_set_held_in_the_batch_it_arrives_in() {
    let (a, b) = b_holds_the_later_set_and_a_has_the_older_one();
    let third = member(Vectors::Client);
    takes_all_of(&third, &a);
    assert_eq!(texts(&third.engine).len(), 3, "premise: the third member holds the older set");
    takes_all_of(&third, &b);
    assert_eq!(
        texts(&third.engine),
        the_text("new zero"),
        "CLAIM: after the batch with the newer set, no chunk of the older one is held"
    );
}

#[test]
fn one_batch_that_brings_the_newer_sets_chunk_and_then_the_rest_of_the_older_set_holds_none_of_it()
{
    let (a, b) = b_holds_the_later_set_and_a_has_the_older_one();
    // A fresh member takes the collection and the documents first; the vectors come in one batch, newer set first.
    let third = member(Vectors::Client);
    let shadow_id = shadow(&a.engine);
    let in_the_shadow =
        |e: &OplogEntry, shadow: &CollectionMeta| e.collection == shadow.id && e.kind.is_document();
    let definitions: Vec<OplogEntry> = everything(&a.engine)
        .into_iter()
        .chain(everything(&b.engine))
        .filter(|e| !in_the_shadow(e, &shadow_id))
        .collect();
    let mut sorted = definitions;
    sorted.sort_by_key(|e| e.stamp);
    third.engine.apply_batch(&sorted).expect("premise: the definitions and the documents");
    assert_eq!(texts(&third.engine), Vec::<String>::new(), "premise: no vector held");

    let newer: Vec<OplogEntry> =
        everything(&b.engine).into_iter().filter(|e| in_the_shadow(e, &shadow_id)).collect();
    let older: Vec<OplogEntry> = everything(&a.engine)
        .into_iter()
        .filter(|e| in_the_shadow(e, &shadow_id) && e.doc_id.as_ref() != Some(&key(0)))
        .collect();
    assert_eq!((newer.len(), older.len()), (1, 2), "premise: one newer entry, two older entries");
    let batch: Vec<OplogEntry> = newer.into_iter().chain(older).collect();
    third.engine.apply_batch(&batch).expect("premise: the vectors are applied");
    assert_eq!(
        texts(&third.engine),
        the_text("new zero"),
        "CLAIM: the older set's entries, after the newer set's entry in one batch, are not held"
    );
}

/// The vector collection of `from`, taken by a snapshot's page into `to`.
fn the_vector_collection_by_a_page(to: &Member, from: &Member) {
    let mut progress = SnapshotProgress::of_collection(shadow(&from.engine).id);
    for _ in 0..8 {
        if progress.is_complete() {
            return;
        }
        let page = from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
    }
    assert!(progress.is_complete(), "premise: the pages end");
}

/// The same, as the repair of a finding does it.
fn the_vector_collection_by_a_converge(to: &Member, from: &Member) {
    let cut = from.engine.version_vector().unwrap();
    let mut progress = SnapshotProgress::of_collection_converging(shadow(&from.engine).id, cut);
    for _ in 0..8 {
        if progress.is_complete() {
            return;
        }
        let page = from.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
        to.engine.apply_snapshot_page(from.engine.node_id(), &mut progress, &page).unwrap();
    }
    assert!(progress.is_complete(), "premise: the pages end");
}

/// Each holds the document and a set of its own; B's is the later. Only the definitions and the documents are
/// exchanged.
fn each_with_its_own_set() -> (Member, Member) {
    let (a, b) = b_holds_the_later_set_and_a_has_the_older_one();
    assert_eq!(
        (texts(&a.engine).len(), texts(&b.engine).len()),
        (3, 1),
        "premise: three on A, one on B"
    );
    (a, b)
}

#[test]
fn the_rest_of_an_older_set_in_a_page_is_refused_by_a_member_that_holds_a_newer_one() {
    let (a, b) = each_with_its_own_set();
    the_vector_collection_by_a_page(&b, &a);
    assert_eq!(
        texts(&b.engine),
        the_text("new zero"),
        "CLAIM: the page's records of the older set are not stored beside the newer set"
    );
}

#[test]
fn a_page_with_a_newer_sets_chunk_removes_the_older_sets_other_chunks() {
    let (a, b) = each_with_its_own_set();
    the_vector_collection_by_a_page(&a, &b);
    assert_eq!(
        texts(&a.engine),
        the_text("new zero"),
        "CLAIM: the member that held the older set holds the newer set alone after the page"
    );
}

#[test]
fn the_rest_of_an_older_set_in_a_converge_is_refused_by_a_member_that_holds_a_newer_one() {
    let (a, b) = each_with_its_own_set();
    the_vector_collection_by_a_converge(&b, &a);
    assert_eq!(
        texts(&b.engine),
        the_text("new zero"),
        "CLAIM: the converge does not store the older set's records beside the newer set"
    );
}

#[test]
fn a_converge_with_a_newer_sets_chunk_removes_the_older_sets_other_chunks() {
    let (a, b) = each_with_its_own_set();
    the_vector_collection_by_a_converge(&a, &b);
    assert_eq!(
        texts(&a.engine),
        the_text("new zero"),
        "CLAIM: the member that held the older set holds the newer set alone after the converge"
    );
}

/// Chunks 0, 1, 2 are held, and one chunk is written: the writer's own tail is not sent as deletes.
#[test]
fn a_shorter_rewrite_sends_no_delete_for_the_chunks_it_leaves_out_and_they_are_gone() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    writes(&a, &[(0, "new zero")]);
    let tail = [key(1), key(2)];
    let deletes: Vec<DocId> = everything(&a.engine)
        .into_iter()
        .filter(|e| e.kind == OpKind::Delete && e.collection == shadow(&a.engine).id)
        .filter_map(|e| e.doc_id)
        .filter(|id| tail.contains(id))
        .collect();
    assert_eq!(
        (texts(&a.engine), deletes),
        (the_text("new zero"), Vec::<DocId>::new()),
        "CLAIM: the chunks of the longer set are gone, and no delete of them is in the log: the newer set's \
         own entries tell the other members"
    );
    let records = a.engine.vector_removals().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|r| r.removal.rows.iter().map(|row| row.id.clone()).collect::<Vec<_>>())
            .collect::<Vec<_>>(),
        vec![tail.to_vec()],
        "CLAIM: one removal record names the two rows the rewrite left out"
    );
}

// -- A delete that is read late -------------------------------------------------------------------------------

/// What the late removal is of: a member L that has taken another member's log up to and including the delete of the
/// document, and reads the delete only after O has written new vectors for the document inserted again.
fn a_late_removal(vectors: Vectors) {
    let o = the_one_with_the_collection(vectors);
    let l = member(vectors);
    insert_the_document(&o, OLD);
    writes(&o, &[(0, OLD)]);
    later();

    assert!(o.engine.delete(&orders(&o.engine), &one()).unwrap(), "premise: the delete");
    let log = everything(&o.engine);
    let the_delete = log
        .iter()
        .filter(|e| e.collection == orders(&o.engine).id && e.kind == OpKind::Delete)
        .max_by_key(|e| e.stamp)
        .cloned()
        .expect("premise: the delete's entry");
    later();
    // O's own cleanup of the delete.
    o.engine
        .delete_vectors_a_delete_ends(
            &orders(&o.engine),
            &shadow(&o.engine),
            &one(),
            the_delete.stamp,
        )
        .unwrap();
    assert_eq!(texts(&o.engine), Vec::<String>::new(), "premise: O's old chunk is gone");

    // L takes O's log up to and including the delete, and no further.
    let cut = log.iter().position(|e| e.stamp == the_delete.stamp).expect("premise: in the log");
    l.engine.apply_batch(&log[..=cut]).expect("premise: L takes the prefix");
    assert!(l.engine.get(&orders(&l.engine), &one()).unwrap().is_none(), "premise: gone on L");
    assert_eq!(texts(&l.engine), the_text(OLD), "premise: L still holds the old chunk");

    // The document is inserted again on O, with new vectors, which L has not received.
    later();
    insert_the_document(&o, NEW);
    writes(&o, &[(0, NEW)]);
    let written = o
        .engine
        .document_stamp(&shadow(&o.engine), &key(0))
        .unwrap()
        .expect("premise: O's new chunk");
    later();
    assert!(
        l.engine.document_stamp(&shadow(&l.engine), &key(0)).unwrap() != Some(written),
        "premise: L has not received it"
    );

    // L's worker reads the delete now, and removes what it held. The premise asks the state, and not the log.
    l.engine
        .delete_vectors_a_delete_ends(
            &orders(&l.engine),
            &shadow(&l.engine),
            &one(),
            the_delete.stamp,
        )
        .unwrap();
    assert_eq!(texts(&l.engine), Vec::<String>::new(), "premise: L's old chunk is gone");

    exchange(&o, &l);
    for m in [&o, &l] {
        assert_eq!(
            m.engine.get(&orders(&m.engine), &one()).unwrap(),
            Some(doc! { "_id": 1i64, "text": NEW }),
            "premise: both members hold the new document"
        );
    }
    let held = (
        texts(&o.engine),
        o.engine.document_stamp(&shadow(&o.engine), &key(0)).unwrap(),
        texts(&l.engine),
        l.engine.document_stamp(&shadow(&l.engine), &key(0)).unwrap(),
    );
    assert_eq!(
        held,
        (the_text(NEW), Some(written), the_text(NEW), Some(written)),
        "CLAIM ({vectors:?}): at chunk 0 both members hold the new vector, under the stamp O wrote it with"
    );
}

#[test]
fn a_late_removal_of_a_deleted_documents_server_made_vectors_leaves_the_vectors_written_after_the_delete()
 {
    a_late_removal(Vectors::Server);
}

#[test]
fn a_late_removal_of_a_deleted_documents_client_vectors_leaves_the_vectors_written_after_the_delete()
 {
    a_late_removal(Vectors::Client);
}

// -- Rows another member wrote: the order of the sets, and the empty set ------------------------------------------
//
// A row that arrives is built by hand, so that the version it was made from, the id of its set and its own row stamp
// are each chosen: `at(n)` is a time `n` milliseconds after a point a little in the past, the same for the whole test
// run, so that every stamp is one this member accepts and the numbers read as an order.

fn base() -> u64 {
    static BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *BASE.get_or_init(|| kimmy_storage::physical_now_ms() - 120_000)
}

fn at(n: u64) -> Hlc {
    Hlc::new(base() + n, 0)
}

/// What a set is made from and called: the version of the document, and the id of the set.
#[derive(Clone, Copy)]
struct SetOf {
    version: Hlc,
    id: Hlc,
}

fn a_record(vectors: Vectors, chunk: u32, text: &str, version: Hlc) -> VectorRecord {
    VectorRecord {
        source: one(),
        chunk,
        source_hlc: version,
        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
        source_epoch: kimmy_core::Epoch::ZERO,
        source_lives: Vec::new(),
        marker: false,
        set: version,
        vector: vec![chunk as f32, 1.0, 0.0, 0.0],
        text: text.to_string(),
        config: Some(config(vectors).fingerprint()),
        source_oldest: None,
        text_fp: None,
    }
}

/// The entry of one row of document 1's vectors, written by another member at the row stamp `row`.
fn row_entry(m: &Member, of: SetOf, record: VectorRecord, row: Hlc) -> OplogEntry {
    let chunk = record.chunk;
    let mut body = doc! { "_id": key(chunk).to_string() };
    let mut fields = bson::serialize_to_document(&record).unwrap();
    fields.insert("set", bson::serialize_to_bson(&of.id).unwrap());
    body.extend(fields);
    OplogEntry {
        stamp: Stamp::new(row, NodeId::from_bytes([9; 16]), Epoch::ZERO),
        kind: OpKind::Insert,
        collection: shadow(&m.engine).id,
        doc_id: Some(key(chunk)),
        body: Some(bson::serialize_to_vec(&body).unwrap()),
        meta: None,
    }
}

/// A chunk of a set, as another member wrote it.
fn chunk_of(m: &Member, of: SetOf, chunk: u32, text: &str, row: Hlc) -> OplogEntry {
    row_entry(m, of, a_record(m.vectors, chunk, text, of.version), row)
}

/// The empty set of a set's version and id, with the fingerprints given.
fn empty_set_of(
    m: &Member,
    of: SetOf,
    row: Hlc,
    config: Option<u64>,
    text_fp: Option<[u8; 16]>,
) -> OplogEntry {
    let record = VectorRecord {
        vector: Vec::new(),
        text: String::new(),
        config,
        text_fp,
        ..a_record(m.vectors, 0, "", of.version)
    };
    row_entry(m, of, record, row)
}

fn arrive(m: &Member, entries: Vec<OplogEntry>) {
    let mut entries = entries;
    entries.sort_by_key(|e| e.stamp);
    m.engine.apply_batch(&entries).expect("premise: the rows are applied");
}

/// The chunk `n`'s row as stored, whoever it names.
fn row(e: &Engine, n: u32) -> Option<bson::Document> {
    e.get(&shadow(e), &key(n)).unwrap()
}

/// The `wall_ms` of an Hlc field of a stored row.
fn wall(row: &bson::Document, field: &str) -> Option<u64> {
    row.get_document(field).ok().and_then(|h| h.get_i64("wall_ms").ok()).map(|ms| ms as u64)
}

fn is_empty_set(row: &bson::Document) -> bool {
    row.get_array("vector").is_ok_and(|v| v.is_empty())
}

fn a_member_with(vectors: Vectors) -> Member {
    the_one_with_the_collection(vectors)
}

#[test]
fn a_vector_record_carries_the_id_of_its_set_and_one_without_it_does_not_decode() {
    let record = a_record(Vectors::Client, 0, "zero", at(10));
    let mut stored = bson::serialize_to_document(&record).unwrap();
    assert!(stored.contains_key("set"), "CLAIM: the record carries the id of its set: {stored:?}");
    stored.remove("set");
    assert!(
        bson::deserialize_from_document::<VectorRecord>(stored).is_err(),
        "CLAIM: a record without it does not decode"
    );
}

#[test]
fn a_vector_record_carries_the_node_and_epoch_of_its_source_and_one_without_them_does_not_decode() {
    let record = a_record(Vectors::Client, 0, "zero", at(10));
    let stored = bson::serialize_to_document(&record).unwrap();
    for field in ["source_node", "source_epoch"] {
        assert!(stored.contains_key(field), "CLAIM: the record carries `{field}`: {stored:?}");
        let mut without = stored.clone();
        without.remove(field);
        assert!(
            bson::deserialize_from_document::<VectorRecord>(without).is_err(),
            "CLAIM: a record without `{field}` does not decode"
        );
    }
}

#[test]
fn a_put_of_chunks_made_from_two_stamps_of_one_version_is_refused() {
    let m = a_member_with(Vectors::Client);
    insert_the_document(&m, OLD);
    let (zero, mut one_chunk) =
        (a_record(Vectors::Client, 0, "zero", at(10)), a_record(Vectors::Client, 1, "one", at(10)));
    // The same Hlc and the same set, from a different node.
    one_chunk.source_node = NodeId::from_bytes([7; 16]);
    one_chunk.set = zero.set;
    let put = m.engine.put_vectors(&shadow(&m.engine), &one(), &[zero, one_chunk]);
    assert!(put.is_err(), "CLAIM: chunks that name two source stamps are not one set");
    assert!(texts(&m.engine).is_empty(), "CLAIM: none of them is stored");
}

#[test]
fn a_higher_sets_chunk_that_comes_first_removes_the_lower_set_and_is_kept() {
    let m = a_member_with(Vectors::Client);
    let (lower, higher) =
        (SetOf { version: at(100), id: at(200) }, SetOf { version: at(100), id: at(400) });
    arrive(
        &m,
        vec![
            chunk_of(&m, lower, 0, "old zero", at(301)),
            chunk_of(&m, lower, 1, "old one", at(302)),
            chunk_of(&m, lower, 2, "old two", at(303)),
        ],
    );
    assert_eq!(texts(&m.engine).len(), 3, "premise: the lower set is held");
    arrive(&m, vec![chunk_of(&m, higher, 2, "new two", at(500))]);
    assert_eq!(
        texts(&m.engine),
        the_text("new two"),
        "CLAIM: the higher set's chunk 2 came before its chunk 0, it is kept, and no chunk of the lower set is held"
    );
}

#[test]
fn a_lower_sets_row_with_a_later_row_stamp_is_refused_beside_a_higher_set() {
    let m = a_member_with(Vectors::Client);
    let (lower, higher) =
        (SetOf { version: at(100), id: at(200) }, SetOf { version: at(100), id: at(400) });
    arrive(&m, vec![chunk_of(&m, higher, 0, "new zero", at(300))]);
    arrive(
        &m,
        vec![
            chunk_of(&m, lower, 0, "old zero", at(600)),
            chunk_of(&m, lower, 1, "old one", at(601)),
        ],
    );
    assert_eq!(
        texts(&m.engine),
        the_text("new zero"),
        "CLAIM: the order of the sets is asked before the row stamps: the lower set's rows are refused, \
         whatever their stamps"
    );
}

#[test]
fn sets_are_ordered_by_the_version_of_the_document_before_the_ids_of_the_sets() {
    let newer_version = SetOf { version: at(200), id: at(300) };
    let later_id = SetOf { version: at(100), id: at(900) };
    // The set of the newer version first, then the set of the older version with the later id.
    let first = a_member_with(Vectors::Client);
    arrive(&first, vec![chunk_of(&first, newer_version, 0, "newer version", at(400))]);
    arrive(
        &first,
        vec![
            chunk_of(&first, later_id, 0, "later id zero", at(800)),
            chunk_of(&first, later_id, 1, "later id one", at(801)),
        ],
    );
    // And the other way round.
    let second = a_member_with(Vectors::Client);
    arrive(
        &second,
        vec![
            chunk_of(&second, later_id, 0, "later id zero", at(800)),
            chunk_of(&second, later_id, 1, "later id one", at(801)),
        ],
    );
    arrive(&second, vec![chunk_of(&second, newer_version, 0, "newer version", at(400))]);
    assert_eq!(
        (texts(&first.engine), texts(&second.engine)),
        (the_text("newer version"), the_text("newer version")),
        "CLAIM: the newer version's set stands on both members, whatever the order they arrive in"
    );
}

#[test]
fn a_clients_sets_with_other_chunk_numbers_each_replace_the_set_before_them() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(5, "five"), (7, "seven")]);
    later();
    writes(&a, &[(0, "zero")]);
    assert_eq!(texts(&a.engine), the_text("zero"), "CLAIM: {{0}} replaces {{5, 7}}");
    later();
    writes(&a, &[(0, "a"), (1, "b")]);
    later();
    writes(&a, &[(5, "five"), (7, "seven")]);
    assert_eq!(texts(&a.engine), strings(&["five", "seven"]), "CLAIM: {{5, 7}} replaces {{0, 1}}");
}

#[test]
fn a_longer_later_set_stays_whole_and_another_documents_chunk_in_the_run_is_not_removed() {
    // Document "a" and document "a#1": the chunk id `a#1#0` is inside the run that begins `a#`.
    let m = a_member_with(Vectors::Client);
    let orders = orders(&m.engine);
    let (a, a_hash_one) = (DocId::String("a".into()), DocId::String("a#1".into()));
    for id in [&a, &a_hash_one] {
        m.engine.insert(&orders, doc! { "_id": id.to_string() }).unwrap();
    }
    let put = |id: &DocId, chunks: &[(u32, &str)]| {
        let stamp = m.engine.document_stamp(&orders, id).unwrap().unwrap().hlc;
        let records: Vec<VectorRecord> = chunks
            .iter()
            .map(|(n, text)| VectorRecord {
                source: id.clone(),
                ..a_record(m.vectors, *n, text, stamp)
            })
            .collect();
        m.engine.put_vectors(&shadow(&m.engine), id, &records).unwrap();
    };
    put(&a_hash_one, &[(0, "the other document")]);
    later();
    put(&a, &[(0, "one")]);
    later();
    put(&a, &[(0, "one"), (1, "two"), (2, "three")]);
    let held = |id: &DocId| {
        m.engine
            .get_vectors(&shadow(&m.engine), id)
            .unwrap()
            .into_iter()
            .map(|r| r.text)
            .collect::<Vec<_>>()
    };
    assert_eq!(
        (held(&a), held(&a_hash_one)),
        (strings(&["one", "two", "three"]), the_text("the other document")),
        "CLAIM: the longer later set stands whole, and the other document's chunk is not removed"
    );
}

/// A removal writes no tombstone, and a page does not carry one.
#[test]
fn a_removal_by_a_shorter_set_leaves_no_tombstone_and_a_page_carries_none() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    writes(&a, &[(0, "new zero")]);
    let progress = SnapshotProgress::of_collection(shadow(&a.engine).id);
    let page = a.engine.snapshot_page(progress.after().cloned(), progress.scope()).unwrap();
    assert_eq!(
        (page.documents.len(), page.deleted_documents.len()),
        (1, 0),
        "CLAIM: the page carries the one chunk and no tombstone"
    );
}

// -- The cleanup after a delete, and the empty set ---------------------------------------------------------------

/// A time for a delete that no member holds a record of.
fn delete_time() -> Stamp {
    Stamp::new(
        Hlc::new(kimmy_storage::physical_now_ms() - 1_000, 0),
        NodeId::from_bytes([0; 16]),
        Epoch::ZERO,
    )
}

/// Document 1 is deleted on `m`: the stamp of the delete, which the cleanup is made for.
fn the_document_is_deleted(m: &Member) -> Stamp {
    assert!(m.engine.delete(&orders(&m.engine), &one()).unwrap(), "premise: the delete");
    everything(&m.engine)
        .into_iter()
        .filter(|e| e.collection == orders(&m.engine).id && e.kind == OpKind::Delete)
        .max_by_key(|e| e.stamp)
        .expect("premise: the delete's entry")
        .stamp
}

#[test]
fn a_cleanup_leaves_one_empty_set_at_the_first_chunks_key_stamped_as_the_delete() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    let delete = the_document_is_deleted(&a);
    later();
    let removed = a
        .engine
        .delete_vectors_a_delete_ends(&orders(&a.engine), &shadow(&a.engine), &one(), delete)
        .unwrap();
    assert!(removed > 0, "premise: the cleanup removes the old set");
    let left = row(&a.engine, 0);
    assert!(
        left.as_ref().is_some_and(is_empty_set),
        "CLAIM: one live record with an empty vector stands at chunk 0's key: {left:?}"
    );
    let left = left.unwrap();
    assert_eq!(
        (wall(&left, "source_hlc"), wall(&left, "set")),
        (Some(delete.hlc.wall_ms), Some(delete.hlc.wall_ms)),
        "CLAIM: it is the empty set (D, D) of the delete"
    );
    assert_eq!(
        (row(&a.engine, 1), row(&a.engine, 2), texts(&a.engine)),
        (None, None, Vec::<String>::new()),
        "CLAIM: no other chunk stands and no reader shows it"
    );
    let deletes = everything(&a.engine)
        .into_iter()
        .filter(|e| e.kind == OpKind::Delete && e.collection == shadow(&a.engine).id)
        .count();
    assert_eq!(deletes, 0, "CLAIM: the cleanup sent no delete of a chunk");
    let records = a.engine.vector_removals().unwrap();
    assert_eq!(
        records.iter().map(|r| r.removal.rows.len()).collect::<Vec<_>>(),
        vec![2],
        "CLAIM: one removal record, naming the two chunks the empty set did not take the place of"
    );
}

#[test]
fn a_cleanup_of_a_member_that_holds_no_record_of_the_document_writes_no_empty_set() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    let removed = a
        .engine
        .delete_vectors_a_delete_ends(&orders(&a.engine), &shadow(&a.engine), &one(), delete_time())
        .unwrap();
    assert_eq!((removed, row(&a.engine, 0)), (0, None), "CLAIM: nothing removed, nothing written");
}

#[test]
fn two_cleanups_of_one_delete_on_two_members_meet_as_the_same_record() {
    let (a, b) = two_with_the_document(Vectors::Client);
    writes(&a, &[(0, "old zero"), (1, "old one")]);
    exchange(&a, &b);
    assert_eq!(texts(&b.engine).len(), 2, "premise: both hold the set");
    later();
    let delete = the_document_is_deleted(&a);
    exchange(&a, &b);
    later();
    for m in [&a, &b] {
        m.engine
            .delete_vectors_a_delete_ends(&orders(&m.engine), &shadow(&m.engine), &one(), delete)
            .unwrap();
    }
    exchange(&a, &b);
    let held: Vec<_> = [&a, &b]
        .iter()
        .map(|m| {
            (
                row(&m.engine, 0).is_some_and(|r| is_empty_set(&r)),
                row(&m.engine, 1),
                m.engine.document_stamp(&shadow(&m.engine), &key(0)).unwrap(),
            )
        })
        .collect();
    assert_eq!(
        (held[0].0, held[1].0, held[0].1.clone(), held[1].1.clone(), held[0].2 == held[1].2),
        (true, true, None, None, true),
        "CLAIM: both members hold the empty set alone, the same record, with the same stamp"
    );
}

#[test]
fn a_higher_empty_set_whose_row_stamp_is_below_the_held_rows_is_stored_and_the_lower_set_goes() {
    let m = a_member_with(Vectors::Client);
    let (lower, higher) =
        (SetOf { version: at(100), id: at(200) }, SetOf { version: at(100), id: at(400) });
    arrive(
        &m,
        vec![
            chunk_of(&m, lower, 0, "old zero", at(300)),
            chunk_of(&m, lower, 1, "old one", at(301)),
        ],
    );
    arrive(&m, vec![empty_set_of(&m, higher, at(250), None, None)]);
    assert_eq!(
        (row(&m.engine, 0).is_some_and(|r| is_empty_set(&r)), row(&m.engine, 1)),
        (true, None),
        "CLAIM: the higher empty set is stored at chunk 0, under a row stamp below the held row's, and chunk 1 of \
         the lower set is gone"
    );
}

/// Door and removal see an empty set, and the readers do not show it.
#[test]
fn an_empty_set_refuses_a_lower_set_and_is_removed_by_a_higher_one() {
    let m = a_member_with(Vectors::Client);
    let (low, mid, high) = (
        SetOf { version: at(100), id: at(200) },
        SetOf { version: at(100), id: at(400) },
        SetOf { version: at(100), id: at(600) },
    );
    arrive(&m, vec![empty_set_of(&m, mid, at(300), None, None)]);
    arrive(&m, vec![chunk_of(&m, low, 1, "lower one", at(900))]);
    assert_eq!(
        row(&m.engine, 1),
        None,
        "CLAIM: a set lower than the empty set held is refused at the door"
    );
    arrive(&m, vec![chunk_of(&m, high, 1, "higher one", at(901))]);
    assert_eq!(
        (row(&m.engine, 0), texts(&m.engine)),
        (None, the_text("higher one")),
        "CLAIM: a higher set removes the empty set"
    );
}

#[test]
fn no_reader_of_vectors_shows_an_empty_set() {
    let m = a_member_with(Vectors::Client);
    let held = SetOf { version: at(100), id: at(200) };
    arrive(&m, vec![empty_set_of(&m, held, at(300), None, None)]);
    assert!(row(&m.engine, 0).is_some_and(|r| is_empty_set(&r)), "premise: the empty set is held");
    let (mut scanned, mut of_one) = (0, 0);
    m.engine
        .for_each_vector(&shadow(&m.engine), WalkScope::Request, |_, _| {
            scanned += 1;
            Ok(true)
        })
        .unwrap();
    m.engine
        .for_each_vector_of(&shadow(&m.engine), &one(), |_| {
            of_one += 1;
            Ok(true)
        })
        .unwrap();
    assert_eq!(
        (texts(&m.engine).len(), scanned, of_one),
        (0, 0, 0),
        "CLAIM: the fetch of a document's vectors, the scan of the collection and the walk of one document show none"
    );
}

/// The places that decode a row of a vector collection, by file and function. A new one is a reader or a writer
/// that must say what it does with an empty set.
#[test]
fn every_function_that_decodes_a_vector_collections_rows_is_listed() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut functions: std::collections::BTreeMap<String, String> = Default::default();
    for krate in std::fs::read_dir(&root).unwrap().flatten() {
        let mut stack = vec![krate.path().join("src")];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else { continue };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    stack.push(path);
                    continue;
                }
                let name = path.file_name().unwrap().to_string_lossy().into_owned();
                if !name.ends_with(".rs") || name.ends_with("_tests.rs") || name == "tests.rs" {
                    continue;
                }
                let text = std::fs::read_to_string(&path).unwrap();
                let production = text.split("#[cfg(test)]\nmod ").next().unwrap_or("");
                let file = path
                    .strip_prefix(&root)
                    .unwrap()
                    .to_string_lossy()
                    .trim_start_matches("./")
                    .to_string();
                let mut current = String::new();
                for line in production.lines() {
                    let trimmed = line.trim_start();
                    if trimmed.starts_with("//") {
                        continue;
                    }
                    if let Some(at) = trimmed.find("fn ")
                        && !trimmed[..at].contains('"')
                    {
                        let name: String = trimmed[at + 3..]
                            .chars()
                            .take_while(|c| c.is_alphanumeric() || *c == '_')
                            .collect();
                        if !name.is_empty() {
                            current = format!("{file}::{name}");
                        }
                    }
                    if !current.is_empty() {
                        let body = functions.entry(current.clone()).or_default();
                        body.push_str(line);
                        body.push('\n');
                    }
                }
            }
        }
    }
    let found: Vec<&str> = functions
        .iter()
        .filter(|(_, body)| {
            body.contains("decode_vector(")
                || (body.contains("deserialize_from_") && body.contains("VectorRecord"))
        })
        .map(|(name, _)| name.as_str())
        .collect();
    assert_eq!(
        found, LISTED_DECODERS,
        "CLAIM: the functions that decode a vector collection's rows are the listed ones"
    );
}

const LISTED_DECODERS: &[&str] = &[
    "kimmy-api/src/semantic.rs::decode_vector_entry",
    "kimmy-storage/src/docs.rs::apply_remote_in_txn",
    "kimmy-storage/src/empty_collector.rs::empty_set_of",
    "kimmy-storage/src/late_drop.rs::walk_the_shadows_sources",
    "kimmy-storage/src/rewind.rs::rewind_to_with",
    "kimmy-storage/src/vector_aside.rs::read_row",
    "kimmy-storage/src/vector_aside.rs::vector_records_aside",
    "kimmy-storage/src/vector_rewind.rs::entry_source",
    "kimmy-storage/src/vector_rewind.rs::plan_vector_documents",
    "kimmy-storage/src/vector_set.rs::read_run_from_docs",
    "kimmy-storage/src/vector_set.rs::vector_record_of",
    "kimmy-storage/src/vector_source.rs::chunk_source_is_history",
    "kimmy-storage/src/vector_source.rs::classify_vector_body",
    "kimmy-storage/src/vector_source.rs::is_a_chunk_entry",
    "kimmy-storage/src/vector_source.rs::set_in",
    "kimmy-storage/src/vector_source.rs::sources_of",
    "kimmy-storage/src/vector_source.rs::visit_run",
    "kimmy-storage/src/vectors.rs::classify_shadow_record",
    "kimmy-storage/src/vectors.rs::decode_vector",
    "kimmy-storage/src/vectors.rs::for_each_vector",
    "kimmy-storage/src/vectors.rs::hydrate_vector_record",
    "kimmy-storage/src/vectors.rs::names",
    "kimmy-storage/src/vectors.rs::read",
    "kimmy-storage/src/vectors_owed.rs::pay_vectors_owed_batch",
    "kimmy-vector/src/search.rs::hydrate_winners",
];

// -- The ordinary indexes of a vector collection ------------------------------------------------------------------

#[test]
fn a_removal_by_a_higher_set_takes_the_index_entries_of_the_rows_it_removes() {
    let m = a_member_with(Vectors::Client);
    m.engine
        .create_index(
            "shop",
            "orders.__vectors",
            vec![kimmy_storage::IndexField { path: "text".into(), descending: false }],
            true,
            None,
        )
        .expect("premise: a unique index on the vector collection's text");
    let (first, second) =
        (SetOf { version: at(100), id: at(200) }, SetOf { version: at(100), id: at(400) });
    arrive(&m, vec![chunk_of(&m, first, 0, "a", at(300)), chunk_of(&m, first, 1, "b", at(301))]);
    arrive(&m, vec![chunk_of(&m, second, 0, "b", at(500))]);
    assert_eq!(
        (texts(&m.engine), m.engine.unique_violations()),
        (the_text("b"), 0),
        "CLAIM: the second set's `b` at chunk 0 is stored, the first set's `b` is gone with its index entry, and \
         no unique violation is recorded"
    );
}

// -- A refusal is in the log and is covered; a page's adds no entry ------------------------------------------------

#[test]
fn a_refused_entry_stays_in_the_log_and_is_covered_and_a_pages_refusal_adds_no_entry() {
    let m = a_member_with(Vectors::Client);
    let (lower, higher) =
        (SetOf { version: at(100), id: at(200) }, SetOf { version: at(100), id: at(400) });
    arrive(&m, vec![chunk_of(&m, higher, 0, "new zero", at(300))]);
    let refused = chunk_of(&m, lower, 1, "old one", at(700));
    arrive(&m, vec![refused.clone()]);
    let in_the_log = everything(&m.engine).iter().any(|e| e.stamp == refused.stamp);
    let covered =
        m.engine.version_vector().unwrap().get(refused.stamp.origin()) >= refused.stamp.hlc;
    assert_eq!(
        (texts(&m.engine), in_the_log, covered),
        (the_text("new zero"), true, true),
        "CLAIM: the entry is refused, and the log holds it and the version vector covers it"
    );
    // A page of the vector collection from a member that holds the lower set, taken by one that holds the higher.
    let (lower_member, higher_member) =
        (a_member_with(Vectors::Client), a_member_with(Vectors::Client));
    arrive(&lower_member, vec![chunk_of(&lower_member, lower, 1, "old one", at(710))]);
    arrive(&higher_member, vec![chunk_of(&higher_member, higher, 0, "new zero", at(300))]);
    let before = everything(&higher_member.engine).len();
    the_vector_collection_by_a_page(&higher_member, &lower_member);
    assert_eq!(
        (texts(&higher_member.engine), everything(&higher_member.engine).len()),
        (the_text("new zero"), before),
        "CLAIM: the page's row of the lower set is refused, and adds no entry to the log"
    );
}

// -- An empty set is current only with both fingerprints -----------------------------------------------------------

type Case = (&'static str, u64, Option<u64>, Option<[u8; 16]>, bool);

#[test]
fn an_empty_set_is_current_only_with_both_fingerprints_of_the_stored_document() {
    let fingerprint = config(Vectors::Server).fingerprint();
    let text = kimmy_storage::text_fingerprint(&kimmy_storage::extract_text(
        &doc! { "_id": 1i64, "text": OLD },
        &config(Vectors::Server),
    ));
    // (what the set is, how far above the stored version it was made from, its configuration and text fingerprints,
    // and whether the stored set's rule calls it stale)
    let cases: [Case; 6] = [
        ("the owner's own", 0, Some(fingerprint), Some(text), false),
        ("a client's, with neither", 0, None, None, true),
        ("another configuration's", 0, Some(fingerprint ^ 1), Some(text), true),
        ("one with no text fingerprint", 0, Some(fingerprint), None, true),
        ("one of another text", 0, Some(fingerprint), Some([7; 16]), true),
        ("one from above the stored version", 60_000, None, None, false),
    ];
    let mut wrong = Vec::new();
    for (n, (what, above, config, text_fp, want)) in cases.into_iter().enumerate() {
        let m = a_member_with(Vectors::Server);
        insert_the_document(&m, OLD);
        let stored = m.engine.document_stamp(&orders(&m.engine), &one()).unwrap().unwrap().hlc;
        let set = SetOf { version: Hlc::new(stored.wall_ms + above, 0), id: at(1_000 + n as u64) };
        arrive(&m, vec![empty_set_of(&m, set, at(2_000 + n as u64), config, text_fp)]);
        let got = m
            .engine
            .vectors_are_stale(
                &shadow(&m.engine),
                &one(),
                kimmy_core::SourceVersion { stamp: stored, text },
                fingerprint,
                kimmy_core::Unstamped::ByVersion,
            )
            .unwrap();
        if got != want {
            wrong.push(format!("{what}: stale is {got}, wanted {want}"));
        }
    }
    assert!(wrong.is_empty(), "CLAIM: an empty set is judged by both fingerprints: {wrong:?}");
}

/// A row of a vector collection that another member wrote leaves a mark where it leaves the document's set stale.
#[test]
fn an_empty_set_that_arrives_marks_the_collection_unless_it_is_from_above() {
    let marked = |above: u64| {
        let m = a_member_with(Vectors::Server);
        insert_the_document(&m, OLD);
        let stored = m.engine.document_stamp(&orders(&m.engine), &one()).unwrap().unwrap().hlc;
        let set = SetOf { version: Hlc::new(stored.wall_ms + above, 0), id: at(1_000) };
        arrive(&m, vec![empty_set_of(&m, set, at(2_000), None, None)]);
        m.engine.vector_rescan(orders(&m.engine).id).unwrap().is_some()
    };
    assert_eq!(
        (marked(60_000), marked(0)),
        (false, true),
        "CLAIM: an empty set from above the stored version leaves no mark, and a client's of the stored version does"
    );
}

/// A's three chunks, a client's delete (an empty set after them), and C's three after that, with one row of A's stamped
/// after C's rows: every member holds C's three, whatever the order the rows reach it in.
#[test]
fn the_latest_of_three_sets_stands_whatever_the_row_stamps_and_the_order_of_arrival() {
    let sets = |m: &Member| {
        let (a, delete, c) = (
            SetOf { version: at(100), id: at(200) },
            SetOf { version: at(100), id: at(300) },
            SetOf { version: at(100), id: at(500) },
        );
        let from_a = vec![
            chunk_of(m, a, 0, "A zero", at(301)),
            chunk_of(m, a, 1, "A one", at(600)),
            chunk_of(m, a, 2, "A two", at(303)),
        ];
        let the_delete = vec![empty_set_of(m, delete, at(400), None, None)];
        let from_c = vec![
            chunk_of(m, c, 0, "C zero", at(510)),
            chunk_of(m, c, 1, "C one", at(511)),
            chunk_of(m, c, 2, "C two", at(512)),
        ];
        (from_a, the_delete, from_c)
    };
    let (first, second) = (a_member_with(Vectors::Client), a_member_with(Vectors::Client));
    let (from_a, the_delete, from_c) = sets(&first);
    for rows in [from_a, the_delete, from_c] {
        arrive(&first, rows);
    }
    let (from_a, the_delete, from_c) = sets(&second);
    for rows in [from_c, the_delete, from_a] {
        arrive(&second, rows);
    }
    let c = strings(&["C zero", "C one", "C two"]);
    assert_eq!(
        (texts(&first.engine), texts(&second.engine)),
        (c.clone(), c),
        "CLAIM: both members hold C's three, in either order"
    );
}

// -- The owner's empty set -----------------------------------------------------------------------------------------

/// What the owner of a document with no text writes for it: its empty set of the stored version, made against the
/// text and the configuration it holds. `true` where one was written.
fn the_owner_has_no_vectors_to_make(m: &Member, version: Stamp) -> bool {
    let fingerprint = config(m.vectors).fingerprint();
    m.engine
        .put_an_empty_set_of_the_owner(
            &shadow(&m.engine),
            &one(),
            version,
            Vec::new(),
            fingerprint,
            kimmy_storage::text_fingerprint(""),
        )
        .unwrap()
}

#[test]
fn the_owner_writes_its_empty_set_once_with_both_fingerprints_and_not_over_its_own_or_one_from_above()
 {
    let m = a_member_with(Vectors::Server);
    insert_the_document(&m, "");
    let stored = m.engine.document_stamp(&orders(&m.engine), &one()).unwrap().unwrap();
    let (commits, set) = (m.engine.commits(), || row(&m.engine, 0).and_then(|r| wall(&r, "set")));

    assert!(the_owner_has_no_vectors_to_make(&m, stored), "premise: the first is written");
    let first = row(&m.engine, 0).expect("CLAIM: an empty set stands at chunk 0");
    assert!(
        is_empty_set(&first)
            && !matches!(first.get("config"), None | Some(bson::Bson::Null))
            && !matches!(first.get("text_fp"), None | Some(bson::Bson::Null)),
        "CLAIM: it is empty and carries both fingerprints: {first:?}"
    );
    let written = set();

    let commits_after = m.engine.commits();
    assert!(
        !the_owner_has_no_vectors_to_make(&m, stored),
        "CLAIM: over its own empty set of the stored version nothing is written"
    );
    assert_eq!(
        (set(), m.engine.commits()),
        (written, commits_after),
        "CLAIM: the set is the same and no commit was made"
    );
    assert!(commits_after > commits, "premise: the first write committed");

    // An empty set from above the stored version, which another member made, is left.
    let above = SetOf { version: Hlc::new(stored.hlc.wall_ms + 60_000, 0), id: at(5_000) };
    arrive(&m, vec![empty_set_of(&m, above, at(6_000), None, None)]);
    let held = set();
    assert!(
        !the_owner_has_no_vectors_to_make(&m, stored),
        "CLAIM: over an empty set from above the stored version nothing is written"
    );
    assert_eq!(set(), held, "CLAIM: and the one from above stands");
}

#[test]
fn the_owner_replaces_a_clients_empty_set_of_the_same_version_with_its_own() {
    let m = a_member_with(Vectors::Server);
    insert_the_document(&m, "");
    let stored = m.engine.document_stamp(&orders(&m.engine), &one()).unwrap().unwrap();
    let client = SetOf { version: stored.hlc, id: at(1_000) };
    arrive(&m, vec![empty_set_of(&m, client, at(2_000), None, None)]);
    assert!(
        the_owner_has_no_vectors_to_make(&m, stored),
        "CLAIM: the client's empty set carries no fingerprint, so the owner writes its own"
    );
    let now = row(&m.engine, 0).expect("an empty set stands");
    assert!(
        wall(&now, "set").is_some_and(|set| set != at(1_000).wall_ms)
            && !matches!(now.get("text_fp"), None | Some(bson::Bson::Null)),
        "CLAIM: the owner's own stands, with its fingerprints: {now:?}"
    );
}

#[test]
fn a_document_the_provider_refuses_for_good_keeps_its_vectors_made_under_the_current_configuration_only()
 {
    let m = a_member_with(Vectors::Server);
    insert_the_document(&m, OLD);
    let stored = m.engine.document_stamp(&orders(&m.engine), &one()).unwrap().unwrap();
    let current = config(m.vectors).fingerprint();
    let text_fp = kimmy_storage::text_fingerprint(OLD);
    let replace = |config: u64| {
        m.engine
            .replace_vectors_made_under_another(
                &shadow(&m.engine),
                &one(),
                stored,
                Vec::new(),
                config,
                text_fp,
                kimmy_core::Unstamped::Stale,
            )
            .unwrap()
    };
    // Made under the current configuration: kept.
    writes(&m, &[(0, "mine")]);
    assert_eq!(replace(current), 0, "CLAIM: vectors under the current configuration are kept");
    assert_eq!(texts(&m.engine), the_text("mine"));
    // Under another: replaced by the owner's empty set.
    assert_eq!(replace(current ^ 1), 1, "CLAIM: vectors made under another are replaced");
    let left = row(&m.engine, 0).expect("an empty set stands");
    assert!(
        is_empty_set(&left) && texts(&m.engine).is_empty(),
        "CLAIM: an empty set stands in their place and no reader shows it: {left:?}"
    );
}

// -- CB-3: sets are ordered by the whole source stamp, then the set id ---------------------------------------------

/// A one-chunk set of document 1 made from the version `(source_hlc, node, epoch)`, with the set id `set_ms`. Hand-made,
/// so that two sets can share a source hlc and differ in the rest of the stamp.
fn a_set_made_from(
    source_hlc: u64,
    node: u8,
    epoch: u64,
    set_ms: u64,
    text: &str,
) -> Vec<VectorRecord> {
    vec![VectorRecord {
        source: one(),
        chunk: 0,
        source_hlc: Hlc::new(source_hlc, 0),
        source_node: NodeId::from_bytes([node; 16]),
        source_epoch: Epoch::from_u64(epoch),
        source_lives: Vec::new(),
        marker: false,
        set: Hlc::new(set_ms, 0),
        vector: vec![1.0, 1.0, 0.0, 0.0],
        text: text.to_string(),
        config: Some(config(Vectors::Client).fingerprint()),
        source_oldest: None,
        text_fp: None,
    }]
}

fn puts(m: &Member, records: &[VectorRecord]) -> usize {
    m.engine.put_vectors(&shadow(&m.engine), &one(), records).unwrap()
}

/// The two stamps CB-3 asks about: `(winner, loser)` by `(node, epoch)`, each with the set id that would make the
/// loser win under the old order. The winner has the lower set id.
/// A name, then the `(node, epoch)` of the winner and of the loser.
type Pair = (&'static str, (u8, u64), (u8, u64));

fn the_pairs() -> [Pair; 2] {
    [("node", (9, 0), (1, 0)), ("epoch", (5, 7), (5, 2))]
}

/// A holds the set that wins by the whole stamp, B the set that has the higher id and the lower stamp.
fn a_holds_the_winner_and_b_the_one_with_the_higher_id(
    which: usize,
) -> (Member, Member, &'static str) {
    let (name, (wn, we), (ln, le)) = the_pairs()[which];
    let (a, b) = two_with_the_document(Vectors::Client);
    assert_eq!(puts(&a, &a_set_made_from(5_000, wn, we, 7_000, "winner")), 1, "premise: A's set");
    later();
    assert_eq!(puts(&b, &a_set_made_from(5_000, ln, le, 9_000, "loser")), 1, "premise: B's set");
    (a, b, name)
}

#[test]
fn of_two_sets_made_from_one_hlc_the_higher_node_or_epoch_wins_by_entry_on_both_members() {
    for which in 0..2 {
        let (a, b, name) = a_holds_the_winner_and_b_the_one_with_the_higher_id(which);
        exchange(&a, &b);
        assert_eq!(
            (texts(&a.engine), texts(&b.engine)),
            (the_text("winner"), the_text("winner")),
            "CLAIM (CB-3, {name}): both hold the set made from the higher stamp, whatever the set ids"
        );
    }
}

#[test]
fn of_two_sets_made_from_one_hlc_the_higher_node_or_epoch_wins_by_a_page_and_by_a_converge() {
    for which in 0..2 {
        let (a, b, name) = a_holds_the_winner_and_b_the_one_with_the_higher_id(which);
        the_vector_collection_by_a_page(&b, &a);
        the_vector_collection_by_a_page(&a, &b);
        assert_eq!(
            (texts(&a.engine), texts(&b.engine)),
            (the_text("winner"), the_text("winner")),
            "CLAIM (CB-3, {name}, by a page): both hold the set made from the higher stamp"
        );
        let (a, b, _) = a_holds_the_winner_and_b_the_one_with_the_higher_id(which);
        the_vector_collection_by_a_converge(&b, &a);
        the_vector_collection_by_a_converge(&a, &b);
        assert_eq!(
            (texts(&a.engine), texts(&b.engine)),
            (the_text("winner"), the_text("winner")),
            "CLAIM (CB-3, {name}, by a converge): both hold the set made from the higher stamp"
        );
    }
}

#[test]
fn a_local_put_of_a_set_from_a_lower_node_or_epoch_at_one_hlc_is_refused_whatever_its_id() {
    for which in 0..2 {
        let (name, (wn, we), (ln, le)) = the_pairs()[which];
        let (a, _b) = two_with_the_document(Vectors::Client);
        assert_eq!(puts(&a, &a_set_made_from(5_000, wn, we, 7_000, "winner")), 1, "premise");
        later();
        assert_eq!(
            puts(&a, &a_set_made_from(5_000, ln, le, 9_000, "loser")),
            0,
            "CLAIM (CB-3, {name}): the put of the lower stamp stores nothing"
        );
        assert_eq!(
            texts(&a.engine),
            the_text("winner"),
            "CLAIM (CB-3, {name}): the set held stands"
        );
        // And the other way: the higher stamp with the lower id takes the held set's place.
        let (b, _c) = two_with_the_document(Vectors::Client);
        assert_eq!(puts(&b, &a_set_made_from(5_000, ln, le, 9_000, "loser")), 1, "premise");
        later();
        assert_eq!(puts(&b, &a_set_made_from(5_000, wn, we, 7_000, "winner")), 1, "{name}");
        assert_eq!(
            texts(&b.engine),
            the_text("winner"),
            "CLAIM (CB-3, {name}): the higher stamp replaces"
        );
    }
}

#[test]
fn a_set_made_from_a_lower_hlc_with_a_higher_id_still_loses_and_the_same_set_is_the_same() {
    let (a, _b) = two_with_the_document(Vectors::Client);
    assert_eq!(puts(&a, &a_set_made_from(5_000, 1, 0, 7_000, "held")), 1, "premise");
    later();
    assert_eq!(puts(&a, &a_set_made_from(4_000, 9, 9, 9_000, "lower")), 0, "a lower hlc loses");
    // The same set again (the same stamp and id): stored over itself, as the row stamps decide.
    assert_eq!(puts(&a, &a_set_made_from(5_000, 1, 0, 7_000, "held again")), 1, "the same set");
    assert_eq!(
        texts(&a.engine),
        the_text("held again"),
        "CLAIM: the same set is stored, not refused"
    );
}
