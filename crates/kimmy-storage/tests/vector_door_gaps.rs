//! What a set that arrives and removes the rows of a lower set leaves undone, while the arrival's removal is physical.
//!
//! A writer that never held the older set sends no delete for its rows, and the arrival removes them with no entry. So
//! a rewind to a time before the newer set puts the older set back at the keys the newer one writes and nowhere else,
//! and a watcher of the vector collection is told of no removal of those rows. Public API only.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bson::doc;
use kimmy_core::{
    DocId, Hlc, MergePolicy, OpKind, OplogEntry, ProviderConfig, VectorConfig, VectorRecord,
};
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

fn a_quiet_millisecond() -> u64 {
    later();
    let now = physical_now_ms();
    later();
    now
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

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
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

fn texts(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

fn set_of(m: &Member, chunks: &[(u32, &str)]) {
    let read = m.engine.read_source(&orders(&m.engine), &one(), &[]).unwrap().expect("premise");
    let set = m.engine.new_vector_set();
    let records: Vec<VectorRecord> = chunks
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
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    assert_eq!(m.engine.put_vectors(&shadow(&m.engine), &one(), &records).unwrap(), chunks.len());
}

struct World {
    /// Holds the three chunks, then takes the writer's one chunk, which removes two of them.
    x: Member,
    /// The time between the three chunks and the one.
    t: Hlc,
    _y: Member,
}

/// X holds three chunks of document 1. Y, which never held them, writes one chunk for the same version later, and X takes it.
fn the_door_removes_two_rows_no_writer_deletes() -> World {
    let x = member();
    x.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    x.engine.configure_vectors("shop", "orders", config()).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    let base = everything(&x.engine);
    let y = member();
    y.engine.apply_batch(&base).unwrap();
    later();
    set_of(&x, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    let t = Hlc::new(a_quiet_millisecond(), 0);
    later();
    set_of(&y, &[(0, "y zero")]);
    let ys: Vec<OplogEntry> = everything(&y.engine)
        .into_iter()
        .filter(|e| e.collection == shadow(&y.engine).id && e.stamp.node == y.engine.node_id())
        .collect();
    assert_eq!(ys.len(), 1, "premise: one entry of Y's: {ys:?}");
    x.engine.apply_batch(&ys).unwrap();
    assert_eq!(texts(&x.engine), ["y zero"], "premise: X holds Y's set alone");
    World { x, t, _y: y }
}

/// a rewind to T, before Y's set, puts all three of X's chunks back.
#[test]
fn a_rewind_to_before_a_set_that_removed_rows_by_arrival_puts_back_every_chunk() {
    let w = the_door_removes_two_rows_no_writer_deletes();
    let mut backup = Vec::new();
    w.x.engine.backup_to(&mut backup, WalkScope::Request).expect("premise: a backup");
    let dir = tempfile::tempdir().unwrap();
    let path: &Path = &dir.path().join("kimmy.redb");
    kimmy_storage::backup::restore(path, &mut backup.as_slice()).expect("premise: a restore");
    let answer = {
        let store = Engine::open(path).expect("premise: the restored store opens");
        store.rewind_to(w.t)
    };
    let store = Engine::open(path).expect("premise: the store opens after the rewind");
    let after = texts(&store);
    println!("the rewind answers {answer:?}; after: {after:?}");
    assert!(
        answer.is_ok() && after == ["x zero", "x one", "x two"],
        "CLAIM: the rewind goes through and puts back all three chunks, from the log: {answer:?} {after:?}"
    );
}

/// a watcher of the vector collection is told that the rows the arrival removed are gone: a delete of each, or the
/// end of its stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_watcher_of_the_vector_collection_is_told_of_rows_an_arrival_removed() {
    let x = member();
    x.engine.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    x.engine.configure_vectors("shop", "orders", config()).unwrap();
    x.engine.insert(&orders(&x.engine), doc! { "_id": 1i64, "text": "the text" }).unwrap();
    let base = everything(&x.engine);
    let y = member();
    y.engine.apply_batch(&base).unwrap();
    later();
    set_of(&x, &[(0, "x zero"), (1, "x one"), (2, "x two")]);
    later();
    set_of(&y, &[(0, "y zero")]);
    let ys: Vec<OplogEntry> = everything(&y.engine)
        .into_iter()
        .filter(|e| e.collection == shadow(&y.engine).id && e.stamp.node == y.engine.node_id())
        .collect();
    let mut stream = x
        .engine
        .watch(WatchScope::Collection(shadow(&x.engine).id), WatchOptions::default())
        .expect("premise: the vector collection's stream opens");
    // Everything X holds is delivered first; the stream then goes idle.
    while tokio::time::timeout(Duration::from_millis(500), stream.next(&x.engine)).await.is_ok() {}
    x.engine.apply_batch(&ys).unwrap();
    let mut told_of_deletes = 0;
    let mut ended = false;
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(1500), stream.next(&x.engine)).await
    {
        match event {
            ChangeEvent::Change { entry, .. } if entry.kind == OpKind::Delete => {
                told_of_deletes += 1
            }
            ChangeEvent::Change { .. } => {}
            ChangeEvent::Invalidate { .. } => ended = true,
        }
    }
    assert!(
        ended || told_of_deletes == 2,
        "CLAIM: the watcher is told of the two rows that went: {told_of_deletes} deletes, ended {ended}"
    );
}
