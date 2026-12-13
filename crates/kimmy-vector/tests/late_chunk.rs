//! A chunk of a deleted document's vectors that reaches a member after the cleanup of the delete.
//!
//! The cleanup after a delete removes the chunks it finds and leaves the empty set of the delete where the first of
//! them was. A chunk of the set it ended that arrives later is made from a version at the delete's own stamp, and its
//! set id is above the empty set's, so the door stores it over the empty set and the tombstone. A vector row wakes no
//! cleanup for a document that is not live, and the worker passes over the entries of vector collections, so nothing
//! removes it. The member runs the worker as in production and takes everything by entries.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::doc;
use kimmy_core::{
    CollectionId, DocId, Hlc, MergePolicy, OplogEntry, ProviderConfig, VectorConfig, VectorRecord,
};
use kimmy_storage::{Engine, WalkScope};
use kimmy_vector::{EmbeddingProvider, EmbeddingWorker, Result};

/// A provider with no network, for the collection that shows how far the worker has read.
struct Fixed;

#[async_trait::async_trait]
impl EmbeddingProvider for Fixed {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        Ok(texts.iter().map(|_| vec![1.0, 0.0, 0.0, 0.0]).collect())
    }

    fn dim(&self) -> usize {
        4
    }

    fn name(&self) -> &'static str {
        "fixed"
    }
}

fn configuration(provider: ProviderConfig) -> VectorConfig {
    VectorConfig {
        fields: vec!["text".into()],
        provider,
        dim: 4,
        metric: Default::default(),
        document_prefix: None,
        query_prefix: None,
        chunk: Default::default(),
    }
}

fn engine() -> (Arc<Engine>, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    (Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap()), dir)
}

fn later() {
    std::thread::sleep(Duration::from_millis(5));
}

fn one() -> DocId {
    DocId::Int64(1)
}

fn orders(e: &Engine) -> kimmy_storage::CollectionMeta {
    e.get_collection("shop", "orders").unwrap()
}

fn shadow(e: &Engine) -> kimmy_storage::CollectionMeta {
    e.vector_collection("shop", "orders").unwrap().expect("premise: a vector collection")
}

fn everything(e: &Engine) -> Vec<OplogEntry> {
    e.entries_for_peer(Hlc::ZERO, 10_000, WalkScope::Background).unwrap().entries
}

fn takes(e: &Engine, entries: &[OplogEntry]) {
    e.apply_batch(entries).expect("premise: the batch is applied");
}

/// The text of the chunks of document 1 that a reader finds.
fn chunks(e: &Engine) -> Vec<String> {
    e.get_vectors(&shadow(e), &one()).unwrap().into_iter().map(|r| r.text).collect()
}

/// The first chunk's row as stored, whoever it names.
fn first_row(e: &Engine) -> Option<bson::Document> {
    e.get(&shadow(e), &VectorRecord::id(&kimmy_core::ChunkSource::from(&one()), 0)).unwrap()
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let started = Instant::now();
    while !done() {
        assert!(started.elapsed() < Duration::from_secs(30), "{what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chunk_of_the_set_a_cleanup_ended_that_arrives_later_is_not_left_standing() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (m, _dm) = engine();
    // Under merge policy `field` an edit stamped above a delete that its member had not heard shows until the delete
    // arrives, and the tombstone then takes the edit's stamp. The vectors are the client's.
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "old" }).unwrap();
    for other in [&b, &m] {
        takes(other, &everything(&a));
    }
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap(), "premise: the delete");
    later();
    b.replace(&orders(&b), &one(), doc! { "_id": 1i64, "text": "new" }, false).unwrap();
    let own = |e: &Engine, a_delete: bool| {
        everything(e)
            .into_iter()
            .filter(|x| x.collection == orders(e).id && x.stamp.node == e.node_id())
            .filter(|x| a_delete == (x.kind == kimmy_core::OpKind::Delete))
            .max_by_key(|x| x.stamp)
            .expect("premise: an entry")
    };
    let (delete, edit) = (own(&a, true), own(&b, false));
    assert!(edit.stamp.hlc > delete.stamp.hlc, "premise: the edit is above the delete");
    // B makes a set of two chunks from the edit's version.
    later();
    let read = b.read_source(&orders(&b), &one(), &[]).unwrap().expect("premise: the document");
    let set = b.new_vector_set();
    let records: Vec<VectorRecord> = [(0u32, "zero"), (1, "one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    b.put_vectors(&shadow(&b), &one(), &records).unwrap();
    let shadow_id = shadow(&b).id;
    let mut made: Vec<OplogEntry> = everything(&b)
        .into_iter()
        .filter(|x| x.collection == shadow_id && x.stamp.node == b.node_id())
        .collect();
    made.sort_by_key(|x| x.stamp);
    assert_eq!(made.len(), 2, "premise: two chunks: {made:?}");

    // M has the document and the first chunk, and runs its worker.
    takes(&m, std::slice::from_ref(&edit));
    takes(&m, &made[..1]);
    assert_eq!(chunks(&m), ["zero"], "premise: M holds the first chunk");
    m.create_collection("shop", "guard").unwrap();
    m.configure_vectors(
        "shop",
        "guard",
        configuration(ProviderConfig::Ollama {
            model: "fixed".into(),
            endpoint: "http://127.0.0.1:9".into(),
        }),
    )
    .unwrap();
    let mut worker = EmbeddingWorker::new(Arc::clone(&m));
    worker.set_provider(CollectionId::derive("shop", "guard").0, Arc::new(Fixed));
    let task = tokio::spawn(async move {
        let _ = worker.run().await;
    });
    // The delete reaches M. Its worker reads the entry and cleans up after it.
    takes(&m, std::slice::from_ref(&delete));
    assert!(m.get(&orders(&m), &one()).unwrap().is_none(), "premise: the document is gone on M");
    until("premise: the worker's cleanup leaves the empty set", || {
        first_row(&m).is_some_and(|row| row.get_array("vector").is_ok_and(|v| v.is_empty()))
    })
    .await;
    assert!(chunks(&m).is_empty(), "premise: no chunk after the cleanup");

    // The second chunk of the same set reaches M, late.
    takes(&m, &made[1..]);
    // Whatever the arrival wakes has run: two writes of the guard collection, each seen embedded.
    let guard = m.get_collection("shop", "guard").unwrap();
    for id in 1..=2i64 {
        m.insert(&guard, doc! { "_id": id, "text": format!("witness {id}") }).unwrap();
        until("premise: the worker embeds the witness", || {
            m.get_vectors(&shadow_of_guard(&m), &DocId::Int64(id)).is_ok_and(|r| !r.is_empty())
        })
        .await;
    }
    task.abort();
    assert_eq!(
        chunks(&m),
        Vec::<String>::new(),
        "CLAIM: no chunk of the deleted document stands on M, which holds its tombstone"
    );
}

fn shadow_of_guard(e: &Engine) -> kimmy_storage::CollectionMeta {
    e.vector_collection("shop", "guard").unwrap().expect("premise: the guard's vectors")
}

/// Start a real embedding worker with a `shop.guard` witness collection so tests can wait until
/// the worker has processed every pending event and gone idle.
fn start_worker_with_guard(m: &Arc<Engine>) -> tokio::task::JoinHandle<()> {
    m.create_collection("shop", "guard").unwrap();
    m.configure_vectors(
        "shop",
        "guard",
        configuration(ProviderConfig::Ollama {
            model: "fixed".into(),
            endpoint: "http://127.0.0.1:9".into(),
        }),
    )
    .unwrap();
    let mut worker = EmbeddingWorker::new(Arc::clone(m));
    worker.set_provider(CollectionId::derive("shop", "guard").0, Arc::new(Fixed));
    tokio::spawn(async move {
        let _ = worker.run().await;
    })
}

async fn witness_worker_idle(m: &Engine, start_id: i64) {
    let guard = m.get_collection("shop", "guard").unwrap();
    for id in start_id..start_id + 2 {
        m.insert(&guard, doc! { "_id": id, "text": format!("witness {id}") }).unwrap();
        until("premise: the worker embeds the witness", || {
            m.get_vectors(&shadow_of_guard(m), &DocId::Int64(id)).is_ok_and(|r| !r.is_empty())
        })
        .await;
    }
}

fn make_two_chunks(e: &Engine) -> Vec<OplogEntry> {
    let read = e.read_source(&orders(e), &one(), &[]).unwrap().expect("premise: the document");
    let set = e.new_vector_set();
    let records: Vec<VectorRecord> = [(0u32, "zero"), (1, "one")]
        .into_iter()
        .map(|(chunk, text)| VectorRecord {
            source: one(),
            chunk,
            source_hlc: read.stamp.hlc,
            source_node: read.stamp.node,
            source_epoch: read.stamp.epoch,
            source_lives: read.lives.clone(),
            marker: false,
            set,
            vector: vec![chunk as f32, 1.0, 0.0, 0.0],
            text: text.to_string(),
            config: None,
            source_oldest: read.oldest,
            text_fp: None,
        })
        .collect();
    e.put_vectors(&shadow(e), &one(), &records).unwrap();
    let shadow_id = shadow(e).id;
    let mut made: Vec<OplogEntry> = everything(e)
        .into_iter()
        .filter(|x| {
            x.collection == shadow_id && x.stamp.node == e.node_id() && x.kind.is_document()
        })
        .collect();
    made.sort_by_key(|x| x.stamp);
    assert_eq!(made.len(), 2, "premise: two chunks: {made:?}");
    made
}

/// Second leg of late-chunk cleanup under `field`: M holds the tombstone and NO marker at all; a
/// late chunk of the ended set arrives, and after the worker goes idle no chunk stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_chunk_with_no_marker_held_is_removed_by_the_worker() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (m, _dm) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "old" }).unwrap();
    takes(&b, &everything(&a));
    takes(&m, &everything(&a));
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap());
    later();
    b.replace(&orders(&b), &one(), doc! { "_id": 1i64, "text": "new" }, false).unwrap();
    let made = make_two_chunks(&b);

    // M takes the delete with no vector row held (so no marker is written).
    takes(&m, &everything(&a));
    assert!(m.get(&orders(&m), &one()).unwrap().is_none(), "premise: tombstone on M");
    assert!(first_row(&m).is_none(), "premise: no marker held on M");

    let task = start_worker_with_guard(&m);
    witness_worker_idle(&m, 1).await;

    // Now a late chunk of the ended life arrives at M.
    takes(&m, &made[..1]);
    witness_worker_idle(&m, 10).await;
    task.abort();
    assert!(
        chunks(&m).is_empty(),
        "CLAIM: late chunk arriving over a tombstone with no marker is cleaned up by the worker"
    );
}

/// Real-worker fence: X holds a delete `d` and a concurrent write `W` to the old life (a tombstone
/// stamped with `W`'s stamp) and no vector row. `N`, a set made from a new life stamped below `W`,
/// arrives at X; X's real worker goes idle; then the new insert arrives. X must hold `N` whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_lifes_set_stamped_below_a_tombstone_is_kept_when_the_worker_cleans_up() {
    let (a, _da) = engine();
    let (b, _db) = engine();
    let (x, _dx) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "old life" }).unwrap();
    takes(&b, &everything(&a));
    takes(&x, &everything(&a));

    later();
    assert!(a.delete(&orders(&a), &one()).unwrap(), "premise: delete d");
    let delete_entry = everything(&a)
        .into_iter()
        .filter(|e| e.collection == orders(&a).id && e.kind == kimmy_core::OpKind::Delete)
        .max_by_key(|e| e.stamp)
        .unwrap();

    // A (having seen d) re-inserts doc 1 -> new life L2, stamped at T1, and makes set N from L2.
    later();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "new life" }).unwrap();
    let reinsert_entry = everything(&a)
        .into_iter()
        .filter(|e| {
            e.collection == orders(&a).id
                && e.kind == kimmy_core::OpKind::Insert
                && e.stamp > delete_entry.stamp
        })
        .max_by_key(|e| e.stamp)
        .unwrap();
    let n_entries = make_two_chunks(&a);

    // B (not having seen d) edits the old life -> write W stamped at T2 > T1.
    later();
    b.replace(&orders(&b), &one(), doc! { "_id": 1i64, "text": "old life edit" }, false).unwrap();
    let w_entry = everything(&b)
        .into_iter()
        .filter(|e| e.collection == orders(&b).id && e.stamp.node == b.node_id())
        .max_by_key(|e| e.stamp)
        .unwrap();
    assert!(
        w_entry.stamp > reinsert_entry.stamp,
        "premise: W's stamp is above the new life's stamp, so X's tombstone outranks N by stamp"
    );

    // X holds d and W (tombstone stamped with W's stamp) and no vector row.
    takes(&x, &[delete_entry, w_entry]);
    let tomb = x.read_source(&orders(&x), &one(), &[]).unwrap().expect("premise: tombstone");
    assert!(tomb.document.is_none(), "premise: X holds a tombstone");
    assert!(
        tomb.stamp >= reinsert_entry.stamp,
        "premise: tombstone stamp is at or above N's source stamp"
    );
    assert!(first_row(&x).is_none(), "premise: X holds no vector row");

    let task = start_worker_with_guard(&x);
    witness_worker_idle(&x, 1).await;

    // N arrives at X; the worker runs its due cleanup and goes idle.
    takes(&x, &n_entries);
    witness_worker_idle(&x, 10).await;

    // The re-insert arrives at X.
    takes(&x, &[reinsert_entry]);
    witness_worker_idle(&x, 20).await;
    task.abort();

    assert_eq!(
        chunks(&x),
        chunks(&a),
        "CLAIM: X holds N whole, matching A, because N names a new life not ended on X"
    );
    assert_eq!(chunks(&x), vec!["zero".to_string(), "one".to_string()]);
}

/// Under `document` policy, a member holding a tombstone with no marker cleans up a late chunk of
/// the ended set once its worker goes idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_chunk_of_a_deleted_document_under_document_policy_with_no_marker_is_removed() {
    let (a, _da) = engine();
    let (m, _dm) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    let made = make_two_chunks(&a);
    takes(
        &m,
        &everything(&a)
            .into_iter()
            .filter(|e| e.collection != shadow(&a).id || !e.kind.is_document())
            .collect::<Vec<_>>(),
    );
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap());
    takes(
        &m,
        &everything(&a)
            .into_iter()
            .filter(|e| e.collection == orders(&a).id && e.kind == kimmy_core::OpKind::Delete)
            .collect::<Vec<_>>(),
    );
    assert!(m.get(&orders(&m), &one()).unwrap().is_none(), "premise: tombstone on M");
    assert!(first_row(&m).is_none(), "premise: no marker held on M");

    let task = start_worker_with_guard(&m);
    witness_worker_idle(&m, 1).await;

    // A late chunk of the ended version arrives at M.
    takes(&m, &made[..1]);
    witness_worker_idle(&m, 10).await;
    task.abort();

    assert!(
        chunks(&m).is_empty(),
        "CLAIM: under `document` policy, due cleanup removes a late chunk over a tombstone with no marker"
    );
}

/// Due-ness is durable: a late chunk arriving over a tombstone while no worker is running survives
/// closing and reopening the store, and a newly started worker cleans it up immediately.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_cleanup_survives_a_restart_and_runs_when_the_worker_starts() {
    let (a, _da) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    let made = make_two_chunks(&a);
    let doc_ddl_and_insert: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.collection != shadow(&a).id || !e.kind.is_document())
        .collect();
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap());
    let delete_entry: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.collection == orders(&a).id && e.kind == kimmy_core::OpKind::Delete)
        .collect();

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kimmy.redb");
    {
        let m = Arc::new(Engine::open(&path).unwrap());
        takes(&m, &doc_ddl_and_insert);
        takes(&m, &delete_entry);
        // Late chunk arrives with NO worker running.
        takes(&m, &made[..1]);
        assert_eq!(chunks(&m), ["zero"], "premise: chunk stored before restart");
        assert!(
            !m.vector_cleanups_due(10).unwrap().is_empty(),
            "premise: due-ness recorded durably before restart"
        );
    }

    // Reopen from disk and start a worker.
    let reopened = Arc::new(Engine::open(&path).unwrap());
    assert!(
        !reopened.vector_cleanups_due(10).unwrap().is_empty(),
        "CLAIM: due-ness survived restart"
    );
    let task = start_worker_with_guard(&reopened);
    witness_worker_idle(&reopened, 1).await;
    task.abort();
    assert!(
        chunks(&reopened).is_empty(),
        "CLAIM: worker cleaned up the due document after restart"
    );
    assert!(
        reopened.vector_cleanups_due(10).unwrap().is_empty(),
        "CLAIM: due-ness cleared after cleanup"
    );
}

/// Running the cleanup clears its due-ness in the same transaction so the worker does not repeat
/// it on subsequent turns, and a cleanup under `field` never removes its own marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cleanup_clears_its_due_ness_and_preserves_its_own_marker() {
    // Part 1 (under `document`): late chunk arriving over a tombstone sets due-ness, and cleanup
    // removes the chunk and clears due-ness in one atomic commit.
    {
        let (a, _da) = engine();
        let (m, _dm) = engine();
        a.create_collection_with_policy("shop", "orders", MergePolicy::Document, None).unwrap();
        a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
        a.insert(&orders(&a), doc! { "_id": 1i64, "text": "v1" }).unwrap();
        let made = make_two_chunks(&a);
        let doc_ddl_and_insert: Vec<OplogEntry> = everything(&a)
            .into_iter()
            .filter(|e| e.collection != shadow(&a).id || !e.kind.is_document())
            .collect();
        later();
        assert!(a.delete(&orders(&a), &one()).unwrap());
        let delete_entry: Vec<OplogEntry> = everything(&a)
            .into_iter()
            .filter(|e| e.collection == orders(&a).id && e.kind == kimmy_core::OpKind::Delete)
            .collect();

        takes(&m, &doc_ddl_and_insert);
        takes(&m, &delete_entry);
        takes(&m, &made[..1]);
        assert_eq!(m.vector_cleanups_due(10).unwrap().len(), 1, "premise: one due cleanup");

        let parent = orders(&m);
        let vec_coll = shadow(&m);
        let commits_before = m.commits();
        let removed = m.delete_vectors_of_a_gone_document(&parent, &vec_coll, &one()).unwrap();
        assert_eq!(removed, 1, "premise: chunk removed");
        assert_eq!(
            m.commits() - commits_before,
            1,
            "CLAIM: cleanup and clearing due-ness are one atomic commit"
        );
        assert!(
            m.vector_cleanups_due(10).unwrap().is_empty(),
            "CLAIM: due-ness cleared in the cleanup's own transaction"
        );
    }

    // Part 2 (under `field`): a cleanup removes chunks held before the delete, leaves its own
    // marker, and repeated cleanup calls on either arm preserve the marker with zero commits.
    let (a, _da) = engine();
    let (m, _dm) = engine();
    a.create_collection_with_policy("shop", "orders", MergePolicy::Field, None).unwrap();
    a.configure_vectors("shop", "orders", configuration(ProviderConfig::Byo {})).unwrap();
    a.insert(&orders(&a), doc! { "_id": 1i64, "text": "v1" }).unwrap();
    let made = make_two_chunks(&a);
    let doc_ddl_and_insert: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.collection != shadow(&a).id || !e.kind.is_document())
        .collect();
    later();
    assert!(a.delete(&orders(&a), &one()).unwrap());
    let delete_entry: Vec<OplogEntry> = everything(&a)
        .into_iter()
        .filter(|e| e.collection == orders(&a).id && e.kind == kimmy_core::OpKind::Delete)
        .collect();

    takes(&m, &doc_ddl_and_insert);
    takes(&m, &made[..1]);
    takes(&m, &delete_entry);

    let parent = orders(&m);
    let vec_coll = shadow(&m);
    let removed = m.delete_vectors_of_a_gone_document(&parent, &vec_coll, &one()).unwrap();
    assert_eq!(removed, 1, "premise: chunk removed");
    assert!(
        first_row(&m).is_some_and(|row| row.get_array("vector").is_ok_and(|v| v.is_empty())),
        "premise: cleanup left its empty-set marker"
    );

    let commits_after = m.commits();
    assert_eq!(
        m.delete_vectors_of_a_gone_document(&parent, &vec_coll, &one()).unwrap(),
        0,
        "CLAIM: gone-document arm does not remove the cleanup's own marker"
    );
    assert_eq!(
        m.delete_vectors_a_delete_ends(&parent, &vec_coll, &one(), delete_entry[0].stamp).unwrap(),
        0,
        "CLAIM: delete arm does not remove the cleanup's own marker"
    );
    assert_eq!(
        m.commits(),
        commits_after,
        "CLAIM: repeated cleanup over its own marker commits nothing"
    );
    assert!(
        first_row(&m).is_some_and(|row| row.get_array("vector").is_ok_and(|v| v.is_empty())),
        "CLAIM: the cleanup's own marker still stands"
    );
}
