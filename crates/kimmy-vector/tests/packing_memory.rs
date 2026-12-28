//! What exact searches of several collections hold together while they pack them (ADR-316), counted by the allocator and not
//! by the cache.
//!
//! Its own binary with one test, so that nothing else allocates beside it.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Barrier;
use std::sync::atomic::{AtomicUsize, Ordering};

use kimmy_core::{
    ChunkConfig, DocId, Epoch, Metric, NodeId, ProviderConfig, VectorConfig, VectorRecord,
};
use kimmy_storage::{CollectionMeta, Engine};
use kimmy_vector::{IndexCache, SearchOptions, vector_search};

struct Counting;

static HELD: AtomicUsize = AtomicUsize::new(0);
static MOST: AtomicUsize = AtomicUsize::new(0);

// A buffer that grows is a new one, a copy and a free, as with `kimmyd`'s allocator: that is what `realloc` does by default.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        MOST.fetch_max(held, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

const DIM: usize = 512;
const VECTORS: usize = 800;
const COLLECTIONS: usize = 4;
const SEARCHES: usize = 24;
const KIB: usize = 1024;

/// A collection of `VECTORS` vectors under `_id`s of some length.
fn collection(engine: &Engine, name: &str) -> CollectionMeta {
    engine.create_collection("app", name).unwrap();
    let config = VectorConfig {
        fields: vec!["body".into()],
        provider: ProviderConfig::Byo {},
        dim: DIM,
        metric: Metric::Dot,
        document_prefix: None,
        query_prefix: None,
        chunk: ChunkConfig::default(),
    };
    engine.configure_vectors("app", name, config).unwrap();
    let shadow = engine.vector_collection("app", name).unwrap().unwrap();
    let hlc = shadow.created.successor();
    for i in 0..VECTORS {
        let source = DocId::String(format!("{name}/{i:0>90}"));
        let record = VectorRecord {
            source: source.clone(),
            chunk: 0,
            source_hlc: hlc,
            source_node: NodeId::from_bytes([0; 16]),
            source_epoch: Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: hlc,
            source_oldest: None,
            vector: (0..DIM).map(|d| ((i * 7 + d) % 97) as f32).collect(),
            text: "t".into(),
            config: None,
            text_fp: None,
        };
        engine.put_vectors(&shadow, &source, &[record]).unwrap();
    }
    shadow
}

#[test]
fn searches_that_pack_at_the_same_time_stay_within_the_budget() {
    let dir = tempfile::tempdir().unwrap();
    // A page cache of nothing to speak of, so that what is counted is what the searches hold.
    let engine = Engine::open_with_cache(&dir.path().join("kimmy.redb"), Some(256 * KIB)).unwrap();
    let shadows: Vec<_> = (0..COLLECTIONS).map(|i| collection(&engine, &format!("c{i}"))).collect();
    let query: Vec<f32> = (0..DIM).map(|d| (d % 13) as f32).collect();
    let options = SearchOptions { k: 10, metric: Metric::Dot, per_document: 1 };
    let expected: Vec<_> = shadows
        .iter()
        .map(|shadow| vector_search(&engine, shadow, &query, &options, None).unwrap())
        .collect();
    let one = VECTORS * DIM * 4;
    // What a search holds beside a copy, and the pages: the same without packing anything.
    let beside = 1_536 * KIB;

    // Room for two copies of four and a bit, then for all of them.
    for copies in [2, 5] {
        let cache = IndexCache::new();
        let budget = copies * (one + 300 * VECTORS) + 100 * KIB;
        cache.set_max_bytes(budget as u64);
        for round in 0..4 {
            let start = Barrier::new(SEARCHES);
            let before = HELD.load(Ordering::Relaxed);
            // Beside what is resident already.
            let resident = cache.resident_bytes() as usize;
            MOST.store(before, Ordering::Relaxed);
            std::thread::scope(|scope| {
                for n in 0..SEARCHES {
                    let (cache, engine, start) = (&cache, &engine, &start);
                    let (query, options) = (&query, &options);
                    let (shadow, expected) =
                        (&shadows[n % COLLECTIONS], &expected[n % COLLECTIONS]);
                    scope.spawn(move || {
                        start.wait();
                        let hits = cache
                            .exact_search_until(engine, shadow, query, options, None, None)
                            .unwrap();
                        assert_eq!(&hits, expected, "the answer is the same, packed or not");
                    });
                }
            });
            let most = MOST.load(Ordering::Relaxed) - before + resident;
            println!("{copies} copies, round {round}: {} KiB of {}", most / KIB, budget / KIB);
            assert!(most <= budget + beside, "{} KiB of {}", most / KIB, budget / KIB);
        }
        let (kept, budget) = (cache.resident_bytes() as usize, budget);
        assert!(kept <= budget && kept >= copies.min(COLLECTIONS) * one, "{kept} of {budget}");
        // What the cache says it holds is what it holds.
        let before = HELD.load(Ordering::Relaxed);
        drop(cache);
        let real = before - HELD.load(Ordering::Relaxed);
        assert!(real <= kept && kept - real <= kept / 10, "{kept} counted, {real} held");
    }
}
