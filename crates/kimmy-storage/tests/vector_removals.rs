//! What a member removed of a document's vectors is named in a record of its own.
//!
//! A removal of a vector row writes no tombstone and no log entry: what travels is the writer's own rows. So that the
//! member's own past can be read, every transaction that removes rows names them in one record per document, minted
//! after the last of them; a backup carries it, retention collects it when the oplog horizon reaches its own time, and a
//! watcher of the vector collection is told in the same commit that a key was left empty. Public API only.

use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    ChunkSource, DocId, Hlc, MergePolicy, OplogEntry, ProviderConfig, RemovalRecord, VectorConfig,
    VectorRecord,
};
use kimmy_storage::gc::RetentionPolicy;
use kimmy_storage::{
    ChangeEvent, CollectionMeta, Engine, WalkScope, WatchOptions, WatchScope, physical_now_ms,
};

fn config() -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider: ProviderConfig::Byo {},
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
    _dir: tempfile::TempDir,
}

fn member() -> Member {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    Member { engine, _dir: dir }
}

fn the_member_with_the_collection() -> Member {
    let m = member();
    m.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    m.engine.configure_vectors("shop", "orders", config()).unwrap();
    m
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

fn key(of: i64, chunk: u32) -> DocId {
    VectorRecord::id(&ChunkSource::from(&doc_id(of)), chunk)
}

fn texts(e: &Engine, of: i64) -> Vec<String> {
    e.get_vectors(&shadow(e), &doc_id(of)).unwrap().into_iter().map(|r| r.text).collect()
}

/// A set of chunks of document `of`, made from the document as `m` stores it.
fn set_of(m: &Member, of: i64, chunks: &[(u32, &str)]) {
    let read =
        m.engine.read_source(&orders(&m.engine), &doc_id(of), &[]).unwrap().expect("premise");
    let set = m.engine.new_vector_set();
    let records: Vec<VectorRecord> = chunks
        .iter()
        .map(|(chunk, text)| VectorRecord {
            source: doc_id(of),
            chunk: *chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: Vec::new(),
            marker: false,
            set,
            vector: vec![*chunk as f32, 1.0, 0.0, 0.0],
            text: (*text).to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    assert_eq!(
        m.engine.put_vectors(&shadow(&m.engine), &doc_id(of), &records).unwrap(),
        chunks.len(),
        "premise: the set is stored"
    );
}

/// Two members that hold documents 1 and 2 and no vectors.
fn two_with_documents() -> (Member, Member) {
    let x = the_member_with_the_collection();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 2i64, "text": "the other text" }).unwrap();
    let y = member();
    y.engine.apply_batch(&everything(&x.engine)).unwrap();
    later();
    (x, y)
}

/// The entries of the vector collection that `m` wrote itself.
fn vector_entries_of(m: &Member) -> Vec<OplogEntry> {
    let id = shadow(&m.engine).id;
    everything(&m.engine)
        .into_iter()
        .filter(|e| e.collection == id && e.stamp.node == m.engine.node_id())
        .collect()
}

fn records(e: &Engine) -> Vec<RemovalRecord> {
    e.vector_removals().unwrap()
}

/// The ids of the rows a record names, in the order named.
fn named(record: &RemovalRecord) -> Vec<DocId> {
    let mut ids: Vec<DocId> = record.removal.rows.iter().map(|row| row.id.clone()).collect();
    ids.sort_by_key(|id| id.to_string());
    ids
}

// -- RW-11: one record per transaction and document ---------------------------------------------------------------

#[test]
fn a_put_over_nothing_names_no_record() {
    let (x, _y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    assert_eq!(
        records(&x.engine),
        Vec::<RemovalRecord>::new(),
        "CLAIM: a set stored over nothing removed nothing, and no record names it"
    );
}

#[test]
fn an_arrival_that_removes_two_rows_names_them_in_one_record_minted_after_the_last_row() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    let held_stamps: Vec<_> = (0..3)
        .map(|n| x.engine.document_stamp(&shadow(&x.engine), &key(1, n)).unwrap().expect("premise"))
        .collect();
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(texts(&x.engine, 1), ["y zero"], "premise: X holds Y's set alone");
    let held = records(&x.engine);
    assert_eq!(held.len(), 1, "CLAIM: one record for the one document: {held:?}");
    let record = &held[0];
    assert_eq!(
        (named(record), record.collection, &record.removal.source),
        (vec![key(1, 1), key(1, 2)], shadow(&x.engine).id, &doc_id(1)),
        "CLAIM: it names the two rows no key of Y's set rewrote, in the collection and of the document"
    );
    for row in &record.removal.rows {
        let n = if row.id == key(1, 1) { 1 } else { 2 };
        assert_eq!(row.stamp, held_stamps[n], "CLAIM: each names the row stamp it held");
        assert!(row.empty_set.is_none(), "a chunk is not kept whole");
    }
    let newest_row = held_stamps.iter().map(|s| s.hlc).max().unwrap();
    assert!(
        record.time > newest_row,
        "CLAIM: the record is minted after the last row of the transaction: {:?} <= {newest_row:?}",
        record.time
    );
}

#[test]
fn two_documents_removed_in_one_transaction_are_two_records_of_one_time() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
    set_of(&x, 2, &[(0, "x two zero"), (1, "x two one")]);
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    set_of(&y, 2, &[(0, "y two zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    let held = records(&x.engine);
    let by_document: Vec<(DocId, Vec<DocId>)> =
        held.iter().map(|r| (r.removal.source.clone(), named(r))).collect();
    assert_eq!(
        by_document,
        vec![(doc_id(1), vec![key(1, 1)]), (doc_id(2), vec![key(2, 1)])],
        "CLAIM: one record per document, each naming its own removed row: {held:?}"
    );
    assert_eq!(held[0].time, held[1].time, "CLAIM: one transaction, one time");
}

#[test]
fn an_arrival_that_rewrites_the_same_keys_names_no_record_and_ends_no_stream() {
    let x = {
        let (x, y) = two_with_documents();
        set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
        later();
        set_of(&y, 1, &[(0, "y zero"), (1, "y one")]);
        let ys = vector_entries_of(&y);
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let ended = rt.block_on(async {
            let mut stream = x
                .engine
                .watch(WatchScope::Collection(shadow(&x.engine).id), WatchOptions::default())
                .expect("premise: the vector collection's stream opens");
            while tokio::time::timeout(Duration::from_millis(300), stream.next(&x.engine))
                .await
                .is_ok()
            {}
            x.engine.apply_batch(&ys).unwrap();
            let mut ended = false;
            while let Ok(Some(event)) =
                tokio::time::timeout(Duration::from_millis(600), stream.next(&x.engine)).await
            {
                ended |= matches!(event, ChangeEvent::Invalidate { .. });
            }
            ended
        });
        assert_eq!(texts(&x.engine, 1), ["y zero", "y one"], "premise: X holds Y's set");
        assert!(!ended, "CLAIM: a rewrite to the same keys ends no stream");
        x
    };
    assert_eq!(
        records(&x.engine),
        Vec::<RemovalRecord>::new(),
        "CLAIM: and no key was left empty, so no record names a removal"
    );
}

// -- RW-13: retention ---------------------------------------------------------------------------------------------

#[test]
fn retention_takes_the_record_below_the_horizon_by_its_own_time_and_keeps_the_one_above() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    let record = records(&x.engine).remove(0);
    // A pass whose oplog cutoff is the record's own millisecond: the rows' stamps are below it, the record's is not.
    x.engine.collect_garbage_at(record.time.wall_ms, RetentionPolicy::new(0, 0)).unwrap();
    assert_eq!(
        records(&x.engine),
        vec![record.clone()],
        "CLAIM: the cutoff is above the rows' stamps and not above the record's own time: the record stays"
    );
    x.engine.collect_garbage_at(record.time.wall_ms + 1_000, RetentionPolicy::new(0, 0)).unwrap();
    assert_eq!(
        records(&x.engine),
        Vec::<RemovalRecord>::new(),
        "CLAIM: the horizon has passed the record's own time: it is collected"
    );
}

// -- RW-12: a backup carries the record --------------------------------------------------------------------------

#[test]
fn a_backup_carries_the_record_and_a_restore_keeps_it() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    let before = records(&x.engine);
    assert_eq!(before.len(), 1, "premise: one record");
    assert!(
        before[0].removal.rows.iter().all(|row| row.cause.is_some()),
        "premise: every row names its cause, which the backup must carry"
    );
    let mut backup = Vec::new();
    x.engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(&path, &mut backup.as_slice()).expect("premise: a restore");
    let restored = Engine::open(&path).expect("premise: the restored store opens");
    assert_eq!(
        records(&restored),
        before,
        "CLAIM: the restored member holds the record the source held"
    );
}

#[test]
fn the_time_of_a_record_is_now_and_not_the_row_stamp() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    let before = physical_now_ms();
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    let record = records(&x.engine).remove(0);
    assert!(
        record.time.wall_ms >= before,
        "CLAIM: the record is minted when the removal is made, not at a row's older stamp"
    );
}

// -- VS-52, VS-59 and the local leg of RW-11 ----------------------------------------------------------------------

/// Whether the stream of the vector collection is ended with a reason while `f` runs.
fn the_stream_ends_while(x: &Member, f: impl FnOnce()) -> bool {
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let mut stream = x
            .engine
            .watch(WatchScope::Collection(shadow(&x.engine).id), WatchOptions::default())
            .expect("premise: the vector collection's stream opens");
        while tokio::time::timeout(Duration::from_millis(300), stream.next(&x.engine)).await.is_ok()
        {
        }
        f();
        let mut ended = false;
        while let Ok(Some(event)) =
            tokio::time::timeout(Duration::from_millis(600), stream.next(&x.engine)).await
        {
            ended |= matches!(event, ChangeEvent::Invalidate { .. });
        }
        ended
    })
}

#[test]
fn a_shorter_rewrite_names_the_rows_it_left_out_in_one_record_and_ends_the_stream() {
    let (x, _y) = two_with_documents();
    set_of(&x, 1, &[(0, "old zero"), (1, "old one"), (2, "old two")]);
    later();
    let ended = the_stream_ends_while(&x, || set_of(&x, 1, &[(0, "new zero")]));
    assert_eq!(texts(&x.engine, 1), ["new zero"], "premise: the shorter set stands");
    let held = records(&x.engine);
    assert_eq!(
        held.iter().map(named).collect::<Vec<_>>(),
        vec![vec![key(1, 1), key(1, 2)]],
        "CLAIM: one record, naming the two rows the rewrite left out"
    );
    assert!(ended, "CLAIM: the removal left keys with no record, so the stream ends with a reason");
}

#[test]
fn a_local_rewrite_to_the_same_keys_names_no_record_and_ends_no_stream() {
    let (x, _y) = two_with_documents();
    set_of(&x, 1, &[(0, "old zero"), (1, "old one")]);
    later();
    let ended = the_stream_ends_while(&x, || set_of(&x, 1, &[(0, "new zero"), (1, "new one")]));
    assert_eq!(texts(&x.engine, 1), ["new zero", "new one"], "premise: the set was rewritten");
    assert_eq!(records(&x.engine), Vec::<RemovalRecord>::new(), "CLAIM: no record");
    assert!(!ended, "CLAIM: a rewrite to the same keys ends no stream");
}

#[test]
fn collecting_a_record_and_the_log_raises_no_mark_of_the_vector_collection() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
    later();
    set_of(&y, 1, &[(0, "y zero")]);
    x.engine.apply_batch(&vector_entries_of(&y)).unwrap();
    assert_eq!(records(&x.engine).len(), 1, "premise: a record is held");
    let ended = the_stream_ends_while(&x, || {
        x.engine
            .collect_garbage_at(physical_now_ms() + 3_600_000, RetentionPolicy::new(0, 0))
            .unwrap();
    });
    assert_eq!(records(&x.engine), Vec::<RemovalRecord>::new(), "premise: the record is collected");
    assert!(!ended, "CLAIM: retention takes records and tombstones and ends no stream");
}

// -- RW-15, the writers that tombstone: a delete of a vector row by name, and a replicated Delete entry ----------------

/// The general delete and the entry door's Delete arm do reach a row of a vector collection (the storage API takes any
/// collection; the API refuses writes by name). Neither is a removal that goes unsaid: each writes a tombstone and its own
/// Delete entry, and the log is the record of it. Nothing is named, and the rewind reads the log as it always has.
#[test]
fn a_delete_of_a_vector_row_by_name_and_a_replicated_delete_of_it_are_logged_not_recorded() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
    y.engine.apply_batch(&vector_entries_of(&x)).unwrap();
    let id = shadow(&x.engine).id;
    let deletes = |m: &Member| {
        everything(&m.engine)
            .into_iter()
            .filter(|e| e.collection == id && e.kind == kimmy_core::OpKind::Delete)
            .count()
    };
    later();
    assert!(
        x.engine.delete(&shadow(&x.engine), &key(1, 1)).unwrap(),
        "premise: the delete by name"
    );
    assert_eq!(
        (texts(&x.engine, 1), deletes(&x), records(&x.engine).len()),
        (vec!["x zero".to_string()], 1, 0),
        "CLAIM: the general delete tombstones the row and logs its own Delete entry, and names no record"
    );
    let entry = everything(&x.engine)
        .into_iter()
        .find(|e| e.collection == id && e.kind == kimmy_core::OpKind::Delete)
        .expect("premise: the Delete entry");
    y.engine.apply_batch(&[entry]).unwrap();
    assert_eq!(
        (texts(&y.engine, 1), deletes(&y), records(&y.engine).len()),
        (vec!["x zero".to_string()], 1, 0),
        "CLAIM: the entry door's Delete arm tombstones the row and appends the entry, and names no record"
    );
}

/// The rewind leg of the same: both writers log a Delete entry, so a rewind to a time before it gives the row back
/// from the log as it does for any delete, with no record to read. A rewind that skipped the Delete entries of vector
/// rows would lose it.
#[test]
fn a_rewind_to_before_a_delete_of_a_vector_row_by_name_or_by_entry_gives_the_row_back() {
    let (x, y) = two_with_documents();
    set_of(&x, 1, &[(0, "x zero"), (1, "x one")]);
    y.engine.apply_batch(&vector_entries_of(&x)).unwrap();
    later();
    let t = Hlc::new(physical_now_ms(), 0);
    later();
    assert!(
        x.engine.delete(&shadow(&x.engine), &key(1, 1)).unwrap(),
        "premise: the delete by name"
    );
    assert_eq!(texts(&x.engine, 1), ["x zero"], "premise: the row is gone on X");
    let entry = everything(&x.engine)
        .into_iter()
        .find(|e| e.collection == shadow(&x.engine).id && e.kind == kimmy_core::OpKind::Delete)
        .expect("premise: the Delete entry");
    y.engine.apply_batch(&[entry]).unwrap();
    assert_eq!(texts(&y.engine, 1), ["x zero"], "premise: the replicated delete took the row on Y");
    for (name, member) in [("the writer of the delete", &x), ("the member that took its entry", &y)]
    {
        member.engine.rewind_to(t).unwrap();
        assert_eq!(
            texts(&member.engine, 1),
            ["x zero", "x one"],
            "CLAIM: a rewind to before the delete gives the row back, on {name}"
        );
    }
}
