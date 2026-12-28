//! What a graph gives back when it is dropped (ADR-316), counted by the allocator and not by the cache.
//!
//! Its own binary with one test, so that nothing else allocates beside it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use kimmy_core::{
    ChunkConfig, DocId, Epoch, Metric, NodeId, ProviderConfig, VectorConfig, VectorRecord,
};
use kimmy_storage::Engine;
use kimmy_vector::HnswIndex;

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size(), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const DIM: usize = 8;
/// Enough of them that several threads take a graph apart.
const POINTS: u32 = 2_500;
const KIB: usize = 1024;
/// Set for the run of this test that gets no thread.
const ALONE: &str = "KIMMY_TEST_NO_THREADS";

/// The points of a graph hold one another, so what a drop does not take apart stays for ever: of every graph that is
/// rebuilt or evicted, until the process ends. Also where the system refuses the threads that take it apart.
#[test]
fn a_dropped_graph_gives_its_memory_back() {
    let alone = std::env::var_os(ALONE).is_some();
    let refused = std::thread::Builder::new().spawn(|| ()).is_err();
    assert_eq!(refused, alone, "the premise");

    let dir = tempfile::tempdir().unwrap();
    // A page cache of nothing to speak of, so that what is counted is the graph.
    let engine = Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(256 * KIB)).unwrap();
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
    // The chunks of one document, so one write.
    let source = DocId::Int64(1);
    let records: Vec<_> = (0..POINTS)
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
    drop(records);

    for round in 0..if alone { 1 } else { 2 } {
        let before = HELD.load(Ordering::Relaxed);
        let graph = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let held = HELD.load(Ordering::Relaxed) - before;
        drop(graph);
        let left = HELD.load(Ordering::Relaxed).saturating_sub(before);
        println!("round {round}: {} KiB held, {} KiB left", held / KIB, left / KIB);
        assert!(held > POINTS as usize * 512, "the premise: {held} bytes held");
        assert!(left < held / 10, "round {round}: {left} bytes left of {held}");
    }

    if !alone {
        let run = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_dropped_graph_gives_its_memory_back", "--nocapture"])
            // More than there are addresses for: every thread is refused.
            .envs([(ALONE, "1".to_string()), ("RUST_MIN_STACK", (1_u64 << 47).to_string())])
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&run.stdout);
        let error = String::from_utf8_lossy(&run.stderr);
        assert!(run.status.success() && said.contains("1 passed"), "{said}{error}");
    }
}
