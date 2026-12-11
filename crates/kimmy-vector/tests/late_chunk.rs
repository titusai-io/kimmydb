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
#[ignore = "red until M2: CB-k"]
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
