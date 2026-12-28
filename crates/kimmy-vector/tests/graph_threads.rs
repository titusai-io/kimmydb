//! What a graph leaves behind when it is dropped (ADR-316). Its own binary with one test, so that no other test's threads are
//! counted.
#![cfg(target_os = "linux")]

use std::sync::Arc;
use std::time::{Duration, Instant};

use kimmy_core::{
    ChunkConfig, DocId, Epoch, Metric, NodeId, ProviderConfig, VectorConfig, VectorRecord,
};
use kimmy_storage::Engine;
use kimmy_vector::{Access, IndexCache};

const DIM: usize = 8;

fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

/// A graph is taken apart on threads that end with it. The library did that on a pool with a thread for each processor, which
/// panics where the system refuses one: in a drop, where a second panic ends the process.
#[test]
fn a_graph_that_is_dropped_has_started_no_pool_of_threads() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
    engine.create_collection("app", "docs").unwrap();
    let config = VectorConfig {
        fields: vec!["body".into()],
        provider: ProviderConfig::Byo {},
        dim: DIM,
        metric: Metric::Cosine,
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig::default(),
    };
    engine.configure_vectors("app", "docs", config).unwrap();
    let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
    let hlc = shadow.created.successor();
    // Enough of them that several threads take it apart. The chunks of one document, so one write.
    let source = DocId::Int64(1);
    let records: Vec<_> = (0..2_500_u32)
        .map(|chunk| VectorRecord {
            source: source.clone(),
            chunk,
            source_hlc: hlc,
            source_node: NodeId::from_bytes([0; 16]),
            source_epoch: Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: hlc,
            source_oldest: None,
            vector: (0..DIM as u32).map(|d| ((chunk * 7 + d * 13) % 97) as f32).collect(),
            text: "t".into(),
            config: None,
            text_fp: None,
        })
        .collect();
    engine.put_vectors(&shadow, &source, &records).unwrap();

    let before = threads();
    let cache = IndexCache::new();
    cache.set_min_vectors(2_500);
    assert!(matches!(cache.access(&engine, &shadow, Metric::Cosine, DIM), Access::Building));
    let patience = Instant::now() + Duration::from_secs(20);
    while cache.builds_pending() > 0 && Instant::now() < patience {
        std::thread::sleep(Duration::from_millis(5));
    }
    let graph = cache.access(&engine, &shadow, Metric::Cosine, DIM);
    assert!(matches!(graph, Access::Approximate(_)), "the premise: there is a graph");
    drop(graph);
    drop(cache);

    // The builder's own thread ends by itself.
    let patience = Instant::now() + Duration::from_secs(20);
    while threads() > before && Instant::now() < patience {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(threads() <= before, "{} threads, {before} before the graph", threads());
}
