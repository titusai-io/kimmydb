//! Approximate nearest-neighbour indexing.
//!
//! Exact search ([`crate::search`]) scores every vector: O(n) per query, no
//! recall loss. HNSW trades a little recall for a large speedup by walking a
//! navigable graph instead.
//!
//! Because the exact path already exists, recall is **measurable** rather than
//! assumed — the tests below compare HNSW's results against the exact answer
//! and assert a floor. That is the one genuine benefit of having built exact
//! search first.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use hnsw_rs::prelude::Hnsw;
use kimmy_core::{DocId, Hlc, Metric, VectorRecord, similarity};
use kimmy_storage::{CollectionMeta, Engine};
use tracing::debug;

use crate::error::{Result, VectorError};
use crate::search::{Hit, SearchOptions};

/// Snapshot-compatible 8-lane SIMD-friendly cosine distance (`1 - cos`,
/// clamped to `>= 0.0`, returning `0.0` on zero norm).
///
/// Named `DistCosine` deliberately: both `vendor/hnsw_rs/src/hnswio.rs` and
/// [`crate::dump::check`] match serialized distance type names by their last
/// path segment (`rsplit("::").next()`), so snapshots dumped with
/// `anndists::dist::DistCosine` and with this type are mutually compatible
/// under `SNAPSHOT_FORMAT = 3` without editing `vendor/hnsw_rs`.
#[derive(Default, Copy, Clone)]
struct DistCosine;

impl hnsw_rs::anndists::dist::Distance<f32> for DistCosine {
    #[inline]
    fn eval(&self, va: &[f32], vb: &[f32]) -> f32 {
        let n = va.len().min(vb.len());
        let (a_chunks, a_rem) = va[..n].as_chunks::<8>();
        let (b_chunks, b_rem) = vb[..n].as_chunks::<8>();
        let mut d = [0.0f32; 8];
        let mut na = [0.0f32; 8];
        let mut nb = [0.0f32; 8];
        for (ac, bc) in a_chunks.iter().zip(b_chunks) {
            for i in 0..8 {
                let x = ac[i];
                let y = bc[i];
                d[i] += x * y;
                na[i] += x * x;
                nb[i] += y * y;
            }
        }
        let mut dot_sum = ((d[0] + d[1]) + (d[2] + d[3])) + ((d[4] + d[5]) + (d[6] + d[7]));
        let mut na_sum = ((na[0] + na[1]) + (na[2] + na[3])) + ((na[4] + na[5]) + (na[6] + na[7]));
        let mut nb_sum = ((nb[0] + nb[1]) + (nb[2] + nb[3])) + ((nb[4] + nb[5]) + (nb[6] + nb[7]));
        for (&x, &y) in a_rem.iter().zip(b_rem) {
            dot_sum += x * y;
            na_sum += x * x;
            nb_sum += y * y;
        }
        let denom = na_sum.sqrt() * nb_sum.sqrt();
        if denom == 0.0 || !denom.is_finite() {
            return 0.0;
        }
        let cos = dot_sum / denom;
        if cos.is_nan() {
            return 0.0;
        }
        (1.0 - cos).clamp(0.0, 2.0)
    }
}

/// Snapshot-compatible 8-lane SIMD-friendly Euclidean (L2) distance
/// (`sqrt(sum((a - b)^2))`, guaranteed non-negative and finite).
///
/// Named `DistL2` for bidirectional `SNAPSHOT_FORMAT = 3` compatibility with
/// `anndists::dist::DistL2`.
#[derive(Default, Copy, Clone)]
struct DistL2;

impl hnsw_rs::anndists::dist::Distance<f32> for DistL2 {
    #[inline]
    fn eval(&self, va: &[f32], vb: &[f32]) -> f32 {
        let n = va.len().min(vb.len());
        let (a_chunks, a_rem) = va[..n].as_chunks::<8>();
        let (b_chunks, b_rem) = vb[..n].as_chunks::<8>();
        let mut s = [0.0f32; 8];
        for (ac, bc) in a_chunks.iter().zip(b_chunks) {
            for i in 0..8 {
                let diff = ac[i] - bc[i];
                s[i] += diff * diff;
            }
        }
        let mut sum = ((s[0] + s[1]) + (s[2] + s[3])) + ((s[4] + s[5]) + (s[6] + s[7]));
        for (&x, &y) in a_rem.iter().zip(b_rem) {
            let diff = x - y;
            sum += diff * diff;
        }
        if !sum.is_finite() || sum <= 0.0 {
            return if sum.is_infinite() { f32::MAX } else { 0.0 };
        }
        sum.sqrt()
    }
}

/// Minimum vector count before HNSW insertion fans out across worker threads.
/// Below this threshold insertion stays sequential, preserving deterministic
/// graph shape for small-fixture tests.
const PARALLEL_BUILD_MIN_VECTORS: usize = 500;
/// What a build takes on a small node, where half of the processors would be less than it can use well.
const BUILD_THREADS_SMALL_NODE: usize = 4;
/// Number of points each parallel build worker claims per atomic fetch.
const BUILD_CHUNK_SIZE: usize = 16;
/// Number of initial points inserted sequentially before parallel workers fan
/// out, establishing a deterministic upper-layer skeleton without early-graph
/// lock contention (ADR-298).
const PARALLEL_BUILD_WARMUP: usize = 64;

/// Graph tuning. These are the values the HNSW paper and most
/// implementations use as defaults; they trade build time and memory for
/// recall, and are only worth changing with recall measurements to hand.
const MAX_CONNECTIONS: usize = 16;
const EF_CONSTRUCTION: usize = 200;
const MAX_LAYERS: usize = 16;

/// How much wider than `k` to explore at query time. Higher means better
/// recall and slower queries.
const EF_SEARCH_FACTOR: usize = 4;
const MIN_EF_SEARCH: usize = 50;
/// Minimum `ef` beam width for [`HnswIndex::search`] walks (ADR-298).
/// Paired with SIMD `DistCosine`/`DistL2` and `PARALLEL_BUILD_WARMUP`, `ef = 200`
/// holds isotropic 384D Recall@10 `>= 0.91` at 10k vectors (`>= 0.96` at 4k)
/// and latent-24D Recall@10 `>= 0.999` while keeping 1c p50 `< 2 ms`.
const MIN_EF_SEARCH_WALK: usize = 200;

/// How many stored vectors a finished build asks to find themselves.
///
/// Sized from the measurement rather than picked. A catastrophic build orphans
/// a tenth of the collection or more, which even 32 probes catch essentially
/// always. What slipped through at 32 was *mild* orphaning of a few percent,
/// where detection is `1 - 0.97^n`: 62% at 32, and 98% at 128. The cost is a
/// fixed number of searches against an O(n log n) build, so the wider net is
/// close to free; exhaustive checking would cost as much as the build itself.
const REACHABILITY_SAMPLE: usize = 128;

/// What a sampled probe found, split by what the answer means.
///
/// The split is the point. A missed probe is two different events added
/// together — a search that ran out of budget, and a point the graph cannot
/// reach at all — and only the second is data loss. An ordinary search explores
/// a fixed amount, so the first grows as a collection does while the second
/// does not, and adding them gave a threshold that could not hold at more than
/// one collection size.
#[derive(Default, Debug, Clone, Copy)]
struct Reachability {
    /// Points probed. Zero for a collection too small to sample.
    sampled: usize,
    /// Probes that did not return their own point at ordinary search effort.
    missed: usize,
    /// Of those, the ones still missing when effort stops being the limit.
    unreachable: usize,
    /// Edges the build added at layer 0 to link points it had cut off
    /// ([`link_cut_off`]).
    linked: usize,
    /// Points still cut off at layer 0 after the linking: a build to retry.
    cut_off: usize,
}

/// How hard a second look is, before a miss is called data loss.
///
/// Sized from the plateau, which is also what proved the original diagnosis:
/// re-probing the missed points at 200, 400, 800 and 1600 changes the answer
/// between 200 and 800 and then stops. Past the plateau more exploration buys
/// nothing, because no amount of exploring crosses into a part of the graph
/// that has no edges leading to it. (That was `hnsw_rs` 0.3.4's graph, whose
/// losses were points with no edge into them. On a linked graph a point still
/// missed here is reachable and hard to find: on uniformly random
/// 384-dimensional vectors, 60% to 85% of them are found at four times the
/// effort.)
const REACHABILITY_CONFIRM_EF: usize = 800;

/// How many neighbours the second look asks for.
///
/// Not one. Identical vectors are all at distance zero, so a `k` of one can
/// return a different point that is exactly as close and report a miss that is
/// not one.
const REACHABILITY_CONFIRM_K: usize = 32;

/// How many unreachable points in a sample make a build warn that searches of
/// its collection may miss near neighbours.
///
/// **A warning, not a retry, since 0.52.0** (ADR-241). Until then it
/// separated `hnsw_rs` 0.3.4's routine orphaning (0.8% to 3% of every graph,
/// sampled scores 0 to 7) from its catastrophic draws (10% to 35%, scores 13
/// and up). 0.3.5 stores reverse edges at the right layer, and the build
/// links every point its insertion still cuts off ([`link_cut_off`]), so no
/// point is left that a search cannot reach, and what a probe can still miss
/// is a reachable point the confirming search ran out of effort for.
/// Measured with every point checked, after the linking:
///
/// | vectors × dim | data | builds | not found at [`REACHABILITY_CONFIRM_EF`] | sampled score |
/// |---|---|---|---|---|
/// | 400 to 1,000, 16 and 384 dims | uniform, latent | 108 | none | 0 |
/// | 4,000 × 384 | uniform | 4 | up to 0.17% | 0 |
/// | 4,000 × 384 | latent | 4 | up to 0.03% | 0 |
/// | 10,000 × 384 | uniform | 2 | 0.9%–1.1% | 1–3 |
/// | 10,000 × 384 | latent | 2 | 0.01% | 0–1 |
/// | 100,000 × 384 | latent | 1 | 0.02% | 0 |
/// | 100,000 × 384 | uniform | 1 | 10.8% | 13 |
///
/// "Latent" is 24 dimensions projected into 384 with noise, nearer what an
/// embedding model writes than independent uniform coordinates are, which
/// are HNSW's hardest case. **Eight sits above every score measured on data
/// of realistic intrinsic dimension and below a graph that loses a tenth of
/// itself**, which expects 13 of 128. Uniformly random 384-dimensional
/// vectors at 100,000 score above it with every point linked. A build is
/// retried only when the linking leaves a point cut off
/// ([`MAX_BUILD_ATTEMPTS`]): a high score with nothing cut off is a
/// collection that is hard to search, which another insertion order does not
/// change, and retrying it tripled the build cost on exactly those builds.
///
/// **This was 3, sized against a 400-vector, 16-dimensional fixture, and the
/// shape depends on both.** At 384 dimensions — the realistic embedding width —
/// misses grow steeply with collection size, so `3` fired on 7 builds in 10 at
/// 4,000 vectors: every such build was discarded, rebuilt twice, and then
/// reported as losing data. A 3× cost and a false alarm, on a healthy graph.
/// [`REACHABILITY_CONFIRM_EF`] removes most of that growth and this threshold
/// covers the rest.
const REACHABILITY_MAX_UNREACHABLE: usize = 8;

/// How many times a build is retried when its linking leaves a point cut off
/// at layer 0 ([`link_cut_off`]), logged at `ERROR`.
///
/// No measured build has: an edge is only ever added, and every cut-off point
/// had a linked point near it. Each attempt inserts in its own order
/// ([`insertion_order`]), the only draw `hnsw_rs` 0.3.5 leaves to vary, so a
/// retry is another graph. It is bounded because an index that genuinely
/// cannot be built well — a pathological collection rather than an unlucky
/// draw — must still return something rather than loop.
const MAX_BUILD_ATTEMPTS: usize = 2;

/// How many of a cut-off point's nearest linked points get an edge into it
/// ([`link_cut_off`]). Two, so that one later removal of a list entry cannot
/// cut it off again; one more edge each costs nothing measurable.
const LINK_EDGES: usize = 2;

/// How wide the search for a cut-off point's nearest linked points looks.
/// The candidates only have to be near and linked, not the true nearest: an
/// edge from any linked point makes the point reachable.
const LINK_CANDIDATES: usize = 16;
const LINK_EF: usize = 100;

/// How many rounds of linking a build makes before it stops. Every measured
/// build needed one: an edge is only ever added, so a point linked stays
/// linked, and a round can only leave a point cut off whose candidates were
/// all cut off too.
const LINK_ROUNDS: usize = 4;

/// What a snapshot must say about itself to be trusted.
///
/// The keys ride along because graph ids are dense integers whose meaning
/// lives in this map — a graph without it can find neighbours but cannot name
/// them.
#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotMeta {
    format: u32,
    metric: Metric,
    dim: usize,
    /// The `created` stamp of the shadow collection this graph was built from
    /// — *which* collection it describes, not merely which name.
    ///
    /// A collection id is derived from its name, so a name that is dropped and
    /// created again gets the same id, the same snapshot path, and would adopt
    /// its predecessor's graph. `CollectionMeta` already carries `created` for
    /// exactly this reason and `sync.rs` already discriminates a stale drop by
    /// it; this is the same discriminator at the snapshot's trust boundary.
    /// `created` rather than `incarnation_floor`, which is `None` on a first
    /// creation and so cannot tell two incarnations apart when it matters
    /// most.
    created: Hlc,
    keys: Vec<String>,
    /// [`Engine::vector_renames`] of the shadow when the graph was built: a
    /// move of chunks to other ids since (a put that removed an id it did not
    /// rewrite) can keep the count and change the keys, so a previous
    /// process's graph is judged by this as well as by the count (ADR-239).
    renames: u64,
}

/// The snapshot layout; a snapshot of another format is refused and rebuilt on
/// its first access, not migrated.
const SNAPSHOT_FORMAT: u32 = 3;

/// What the snapshot at `dir` says it was built for, read from its
/// `meta.json` and nothing else: which incarnation, and at which shape.
///
/// For the cache's reconciliation passes, which need to know whether a
/// directory belongs to the collection standing under its id — and, since a
/// reconfiguration keeps the collection, whether it describes the shape that
/// collection now has — *without* loading the graph: a load is the cost the
/// snapshot exists to avoid, and a sweep at startup would pay it once per
/// directory. `None` when the file is missing or does not parse; what the
/// caller does with that is its own decision, and `load` refuses such a
/// snapshot in any case.
pub(crate) fn snapshot_identity(dir: &std::path::Path) -> Option<SnapshotIdentity> {
    let raw = std::fs::read(dir.join("meta.json")).ok()?;
    let meta: SnapshotMeta = serde_json::from_slice(&raw).ok()?;
    Some(SnapshotIdentity { created: meta.created, metric: meta.metric, dim: meta.dim })
}

/// The part of a snapshot's `meta.json` that says *what* it is a snapshot
/// of, for [`snapshot_identity`]. The rest of the file (format, keys) is
/// `load`'s concern.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SnapshotIdentity {
    /// The incarnation of the shadow collection the graph was built from.
    pub(crate) created: Hlc,
    /// The metric the graph scores with.
    pub(crate) metric: Metric,
    /// The width of every vector in it.
    pub(crate) dim: usize,
}

/// Reload one graph from a leaked io handle, once [`crate::dump::check`] has
/// passed its files, containing `hnsw_rs`'s panics.
///
/// The library `unwrap`s and asserts on a corrupt dump, and a torn file on
/// disk must cost a rebuild, never the node. Found by the corrupt-snapshot
/// test, the same way `DistDot`'s assert was found: by testing the failure
/// path rather than trusting the library's. **`catch_unwind` is not enough on
/// its own** (ADR-241): the loader also ends the process (`exit(1)`) and
/// aborts it (an allocation of a declared size), which no unwind sees, and so
/// the files are checked first, by `check`. The catch stays for whatever that
/// check does not foresee. `AssertUnwindSafe` is sound here: the closure
/// touches only the leaked io and the files it reads — no engine state a
/// mid-load panic could tear.
fn load_graph<D>(dir: &std::path::Path) -> std::result::Result<Hnsw<'static, f32, D>, String>
where
    D: hnsw_rs::anndists::dist::Distance<f32> + Default + Send + Sync,
{
    let dir = dir.to_path_buf();
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        // The io handle is leaked *inside* the closure — a captured `&mut`
        // reborrows at the closure's lifetime, which the invariant
        // `Hnsw<'static>` refuses; a local born `'static` does not have that
        // problem. One small allocation per collection per process, bounded
        // and deliberate, in exchange for not pulling in a
        // self-referential-struct dependency to hold the pair.
        let io = Box::leak(Box::new(hnsw_rs::hnswio::HnswIo::new(&dir, crate::dump::BASENAME)));
        io.load_hnsw::<f32, D>().map_err(|e| e.to_string())
    }))
    .unwrap_or_else(|_| Err("reload panicked; the file is corrupt".to_string()))
}

/// The graph, one variant per distance.
///
/// `hnsw_rs` takes the distance as a type parameter, so the choice has to be
/// made at construction rather than carried as data.
enum Graph {
    Cosine(Hnsw<'static, f32, DistCosine>),
    Euclidean(Hnsw<'static, f32, DistL2>),
}

/// What one graph node costs beyond its vector, approximately.
///
/// **Measured, not derived** — see [Benchmarks](../../../docs/benchmarks.md).
/// Building 20,000 pseudo-random vectors under a counting allocator, the
/// graph held 6,512 bytes per node at 384 dimensions and 5,315 at 64. Take
/// the vector out of each (1,536 and 256 bytes) and what is left is the same
/// in both — 4,976 and 5,059 — which is `hnsw_rs`'s bookkeeping: the node (a
/// `Vec` of sixteen per-layer neighbour lists, allocated for every point
/// whatever its level), the neighbour lists themselves (up to
/// `2 × MAX_CONNECTIONS` at layer 0, each an `Arc` to a small heap cell, in
/// `Vec`s that grow by doubling), and the layer tables. It does not depend on
/// the width, which is why it is a constant added to `dim × 4` rather than a
/// multiplier; at 4,000 vectors it measured within 1% of the 20,000 figure.
///
/// The figure is for the graph the build produces; a snapshot reloaded from
/// disk has the same shape. It is an estimate for a budget, not an
/// accounting — the allocator's own overhead and fragmentation sit on top.
const NODE_OVERHEAD_BYTES: usize = 5_000;

/// Estimated resident bytes of a graph over `keys`, at `dim` dimensions.
///
/// `n × (dim × 4 + NODE_OVERHEAD_BYTES) + Σ (key length + 24)`: the vectors
/// the graph copies in, the per-node bookkeeping above, and the key table
/// that names each node (a `String` is 24 bytes of header plus its bytes).
/// The same formula is documented in `docs/vectors.md`, so an operator can
/// size `vector.index_cache.max_bytes` from a chunk count.
fn estimate_bytes(keys: &[String], dim: usize) -> usize {
    let key_bytes: usize = keys.iter().map(|k| k.len() + 24).sum();
    keys.len() * bytes_per_vector(dim) + key_bytes
}

/// What each vector of a graph takes, but for its key.
pub(crate) const fn bytes_per_vector(dim: usize) -> usize {
    dim * 4 + NODE_OVERHEAD_BYTES
}

/// Layer 0 of a graph, read from its structure: for each graph id, whether
/// no edge leads into it, and whether the entry point's component at layer 0
/// does not hold it (no path of edges leads to it from the entry point).
///
/// Every search ends its descent at some point of layer 0 and walks the edges
/// from there, so a point with no edge into it is returned only when a
/// descent ends on it, and a point outside the entry point's component only
/// from a descent that ends inside its own. Either is a point the graph has
/// lost. The entry point is the one the library itself starts from. It is not
/// always the first point placed on the top level: of two inserted there at the
/// same time, it is the one whose insertion ended first (ADR-316).
struct Layer0 {
    no_edge_in: Vec<bool>,
    outside: Vec<bool>,
    /// Each point's layer-0 edges, by graph id.
    edges: Vec<Vec<usize>>,
}

impl Layer0 {
    fn read<D>(graph: &Hnsw<'static, f32, D>) -> Self
    where
        D: hnsw_rs::anndists::dist::Distance<f32> + Send + Sync,
    {
        let n = graph.get_nb_point();
        if n == 0 {
            // The library's point iterator unwraps the entry point, which an
            // empty graph does not have.
            return Self { no_edge_in: Vec::new(), outside: Vec::new(), edges: Vec::new() };
        }
        let mut edges: Vec<Vec<usize>> = vec![Vec::new(); n];
        for point in graph.get_point_indexation() {
            let at = point.get_origin_id();
            if at < n {
                edges[at] = point.get_neighborhood_id()[0].iter().map(|e| e.d_id).collect();
            }
        }
        let mut into = vec![false; n];
        for (at, out) in edges.iter().enumerate() {
            for &to in out {
                if to != at && to < n {
                    into[to] = true;
                }
            }
        }
        let mut reached = vec![false; n];
        if let Some(entry) = graph.get_entry_point_id().filter(|&entry| entry < n) {
            // The entry point needs no edge into it: every search starts there.
            into[entry] = true;
            reached[entry] = true;
            let mut stack = vec![entry];
            while let Some(at) = stack.pop() {
                for &to in &edges[at] {
                    if to < n && !std::mem::replace(&mut reached[to], true) {
                        stack.push(to);
                    }
                }
            }
        }
        Self {
            no_edge_in: into.iter().map(|linked| !linked).collect(),
            outside: reached.iter().map(|r| !r).collect(),
            edges,
        }
    }

    /// The graph ids the graph has lost, in id order.
    fn cut_off(&self) -> Vec<usize> {
        (0..self.outside.len()).filter(|&i| self.no_edge_in[i] || self.outside[i]).collect()
    }
}

/// The threads that build a graph of `vectors` on this node: one below
/// [`PARALLEL_BUILD_MIN_VECTORS`], so that a small graph is the same on every build.
fn build_threads(vectors: usize) -> usize {
    #[cfg(test)]
    if let Some(threads) = BUILD_THREADS.with(|t| t.get()) {
        return threads;
    }
    if vectors < PARALLEL_BUILD_MIN_VECTORS {
        return 1;
    }
    threads(std::thread::available_parallelism().map_or(1, usize::from))
}

/// The most threads one build takes on a node with so many processors: half of them, which leaves the others to its
/// clients, and all but one, up to [`BUILD_THREADS_SMALL_NODE`], where that is more.
fn threads(processors: usize) -> usize {
    (processors / 2).max(processors.saturating_sub(1).clamp(1, BUILD_THREADS_SMALL_NODE))
}

/// Insert the vectors of `order` into `graph`, each under its place in it, on `threads` threads.
///
/// With more than one, the first [`PARALLEL_BUILD_WARMUP`] go in one after the other, and the threads then take the others
/// [`BUILD_CHUNK_SIZE`] at a time (ADR-294, ADR-298). The calling thread is one of them, so a system that refuses the others,
/// at its limit of threads, makes the build slower and nothing else. The node's stop and a panic of one end them all.
fn insert<'v, D>(
    graph: &Hnsw<'static, f32, D>,
    engine: &Engine,
    order: &[usize],
    vector: impl Fn(usize) -> &'v [f32] + Sync,
    threads: usize,
) -> Result<()>
where
    D: hnsw_rs::anndists::dist::Distance<f32> + Default + Send + Sync,
{
    let first = if threads > 1 { PARALLEL_BUILD_WARMUP.min(order.len()) } else { order.len() };
    for (id, &src) in order[..first].iter().enumerate() {
        engine.check_walk(kimmy_storage::WalkScope::Background)?;
        graph.insert((vector(src), id));
    }
    if first == order.len() {
        return Ok(());
    }
    let next_id = AtomicUsize::new(first);
    let stopped = AtomicBool::new(false);
    let stop_err: parking_lot::Mutex<Option<kimmy_storage::StorageError>> =
        parking_lot::Mutex::new(None);
    /// Sets the flag when the thread it is on panics.
    struct PanicStops<'a>(&'a AtomicBool);
    impl Drop for PanicStops<'_> {
        fn drop(&mut self) {
            if std::thread::panicking() {
                self.0.store(true, Ordering::Relaxed);
            }
        }
    }
    let work = || {
        let _panic_stops = PanicStops(&stopped);
        while !stopped.load(Ordering::Relaxed) {
            if let Err(e) = engine.check_walk(kimmy_storage::WalkScope::Background) {
                stopped.store(true, Ordering::Relaxed);
                stop_err.lock().get_or_insert(e);
                return;
            }
            let start = next_id.fetch_add(BUILD_CHUNK_SIZE, Ordering::Relaxed);
            if start >= order.len() {
                return;
            }
            let end = (start + BUILD_CHUNK_SIZE).min(order.len());
            for (id, &src) in order.iter().enumerate().take(end).skip(start) {
                graph.insert((vector(src), id));
            }
        }
    };
    std::thread::scope(|scope| {
        for others in 0..threads - 1 {
            let thread = std::thread::Builder::new();
            #[cfg(test)]
            let thread = refused_from(thread, others);
            // UNSUPERVISED: it ends within this scope, which joins it and passes its panic on to the supervised builder.
            if let Err(e) = thread.spawn_scoped(scope, work) {
                debug!(error = %e, threads = others + 1, wanted = threads, "a graph is built on the threads there are");
                break;
            }
        }
        work();
    });
    match stop_err.into_inner() {
        Some(e) => Err(e.into()),
        None => Ok(()),
    }
}

/// Give every point a build left cut off at layer 0 ([`Layer0`]) an edge into
/// it from [`LINK_EDGES`] of its nearest linked points, until none is cut off
/// (ADR-241). Returns how many edges were added, and how many points are still
/// cut off (none, in every build measured).
///
/// The nearest linked points come from a search of [`LINK_CANDIDATES`]. A
/// point whose candidates are all cut off themselves, which a component of
/// more than that many points out of the entry point's reach can leave, is
/// bridged instead ([`bridges`]).
///
/// **Why a build leaves any.** `hnsw_rs` adds a new point to each of its
/// neighbours' lists and, when a list is over its cap, drops the farthest
/// entry, which can be the new point; a point dropped by every neighbour has
/// no edge into it. 0.3.5 left 0.1% of a collection of low intrinsic
/// dimension like that at 10,000 to 100,000 vectors, and 1.5% to 8% of
/// uniformly random 384-dimensional ones; no search returns them. The edge is
/// added past the cap, never by displacing another (`add_layer0_edges`, which
/// kimmydb's copy of the library adds), so no point loses an
/// edge into it, and every measured build was linked in one round, in under a
/// second at 100,000 vectors of realistic data.
fn link_cut_off<D>(graph: &Hnsw<'static, f32, D>, engine: &Engine) -> Result<(usize, usize)>
where
    D: hnsw_rs::anndists::dist::Distance<f32> + Default + Send + Sync,
{
    let mut added = 0;
    for _ in 0..LINK_ROUNDS {
        // A builder's work, which the node's stop ends, as the inserts.
        engine.check_walk(kimmy_storage::WalkScope::Background)?;
        let layer0 = Layer0::read(graph);
        let cut = layer0.cut_off();
        if cut.is_empty() {
            return Ok((added, 0));
        }
        let lost: HashSet<usize> = cut.iter().copied().collect();
        let mut vectors: Vec<Option<Vec<f32>>> = vec![None; layer0.outside.len()];
        for point in graph.get_point_indexation() {
            let at = point.get_origin_id();
            if lost.contains(&at) {
                vectors[at] = Some(point.get_v().to_vec());
            }
        }
        let mut edges = Vec::with_capacity(cut.len() * LINK_EDGES);
        // Edges given so far, by the point they leave: of a cut-off point's
        // candidates, the least given win, nearest first among equals. Many
        // copies of one vector all find the same few linked candidates, and
        // would otherwise hang every edge on one of them.
        let mut given: std::collections::HashMap<usize, usize> = Default::default();
        let mut stranded = false;
        for (at, &point) in cut.iter().enumerate() {
            // One search per cut-off point, which on uniform data at a million
            // vectors is tens of thousands: the stop is looked at between them,
            // as the bridge's pass looks at it.
            if at > 0 && at % BRIDGE_STOP_STRIDE == 0 {
                #[cfg(test)]
                LINK_PASS_HOOK.with(|hook| {
                    if let Some(hook) = hook.borrow().as_ref() {
                        hook();
                    }
                });
                engine.check_walk(kimmy_storage::WalkScope::Background)?;
            }
            let Some(vector) = vectors[point].as_deref() else { continue };
            let mut candidates: Vec<(usize, usize)> = graph
                .search(vector, LINK_CANDIDATES, LINK_EF)
                .iter()
                .map(|n| n.d_id)
                .filter(|&from| from != point && !lost.contains(&from))
                .enumerate()
                .map(|(rank, from)| {
                    (given.get(&from).copied().unwrap_or(0) * LINK_CANDIDATES + rank, from)
                })
                .collect();
            candidates.sort_unstable();
            stranded |= candidates.is_empty();
            for &(_, from) in candidates.iter().take(LINK_EDGES) {
                *given.entry(from).or_default() += 1;
                edges.push((from, point));
            }
        }
        let mut linked = graph.add_layer0_edges(&edges);
        if stranded {
            let bridged =
                bridges(graph, &Layer0::read(graph), engine, kimmy_storage::WalkScope::Background)?;
            linked += graph.add_layer0_edges(&bridged);
        }
        if linked == 0 {
            // Nothing could be linked: a graph with no linked point at all.
            // Another round would find the same.
            return Ok((added, cut.len()));
        }
        added += linked;
    }
    Ok((added, Layer0::read(graph).cut_off().len()))
}

/// Edges into and out of each component of cut-off points that no search's
/// candidates reach (ADR-241): a component of more than [`LINK_CANDIDATES`]
/// points out of the entry point's reach, whose searches return only one
/// another. One point of each weakly connected component of cut-off points,
/// one that no other cut-off point has an edge into when the component has
/// one, is joined both ways to its [`LINK_EDGES`] nearest linked points,
/// found by reading every linked point. Whatever of the component that point
/// does not reach is linked by the next round's search, or bridged again: in
/// every graph measured within two of the [`LINK_ROUNDS`], and a component
/// left after them is the build's structural retry. The cost is one pass over
/// the graph's vectors,
/// scoring each against one point per component, which looks at the node's
/// stop as it goes; and nothing when no point was stranded.
fn bridges<D>(
    graph: &Hnsw<'static, f32, D>,
    layer0: &Layer0,
    engine: &Engine,
    scope: kimmy_storage::WalkScope,
) -> Result<Vec<(usize, usize)>>
where
    D: hnsw_rs::anndists::dist::Distance<f32> + Default + Send + Sync,
{
    let cut = layer0.cut_off();
    let n = layer0.outside.len();
    let mut lost = vec![false; n];
    for &point in &cut {
        lost[point] = true;
    }
    // The weakly connected components of the cut-off points, by union-find
    // over the layer-0 edges between them.
    let mut parent: Vec<usize> = (0..n).collect();
    fn root(parent: &mut [usize], mut at: usize) -> usize {
        while parent[at] != at {
            parent[at] = parent[parent[at]];
            at = parent[at];
        }
        at
    }
    let mut fed = vec![false; n];
    for &from in &cut {
        for &to in &layer0.edges[from] {
            if to < n && to != from && lost[to] {
                fed[to] = true;
                let (a, b) = (root(&mut parent, from), root(&mut parent, to));
                if a != b {
                    parent[a.max(b)] = a.min(b);
                }
            }
        }
    }
    // One head per component: its first point no other cut-off point has an
    // edge into, when it has one, else its first point. The preference only
    // spares rounds: a head with an edge into it from the component reaches
    // less of it, and the next round links or bridges the rest.
    let mut head_of: std::collections::BTreeMap<usize, usize> = Default::default();
    for &point in &cut {
        let component = root(&mut parent, point);
        let head = head_of.entry(component).or_insert(point);
        if fed[*head] && !fed[point] {
            *head = point;
        }
    }
    let heads: Vec<usize> = head_of.into_values().collect();
    #[cfg(test)]
    BRIDGE_HEADS.with(|h| h.set(h.get() + heads.len()));
    if heads.is_empty() {
        return Ok(Vec::new());
    }
    let mut vectors: Vec<Option<Vec<f32>>> = vec![None; heads.len()];
    let slot: std::collections::HashMap<usize, usize> =
        heads.iter().enumerate().map(|(i, &h)| (h, i)).collect();
    for point in graph.get_point_indexation() {
        if let Some(&i) = slot.get(&point.get_origin_id()) {
            vectors[i] = Some(point.get_v().to_vec());
        }
    }
    let distance = D::default();
    let mut nearest: Vec<Vec<(f32, usize)>> = vec![Vec::new(); heads.len()];
    for (read, point) in graph.get_point_indexation().into_iter().enumerate() {
        if read % BRIDGE_STOP_STRIDE == 0 {
            #[cfg(test)]
            BRIDGE_PASS_HOOK.with(|hook| {
                if let Some(hook) = hook.borrow().as_ref() {
                    hook();
                }
            });
            engine.check_walk(scope)?;
        }
        let from = point.get_origin_id();
        if from >= n || lost[from] {
            continue;
        }
        for (i, vector) in vectors.iter().enumerate() {
            let Some(vector) = vector else { continue };
            let near = &mut nearest[i];
            near.push((distance.eval(vector, point.get_v()), from));
            if near.len() > LINK_EDGES {
                near.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
                near.truncate(LINK_EDGES);
            }
        }
    }
    let mut edges = Vec::new();
    for (&head, near) in heads.iter().zip(&nearest) {
        for &(_, from) in near {
            edges.push((from, head));
            edges.push((head, from));
        }
    }
    Ok(edges)
}

/// How many vectors the bridge's pass reads, and how many cut-off points the
/// linking searches for, between looks at the node's stop.
const BRIDGE_STOP_STRIDE: usize = 4_096;

#[cfg(test)]
thread_local! {
    /// How many heads the bridges made on this thread have joined.
    static BRIDGE_HEADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Called on this thread at each of the bridge pass's looks at the stop,
    /// just before it looks.
    static BRIDGE_PASS_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
    /// The same, for the linking's looks between its searches.
    static LINK_PASS_HOOK: std::cell::RefCell<Option<Box<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
thread_local! {
    /// Builds on this thread skip the linking, so a test can make a build
    /// that leaves points cut off.
    static SKIP_LINKING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// How many build attempts this thread has made.
    static BUILD_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many threads a build on this thread takes, whatever the node and the size.
    static BUILD_THREADS: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// How many threads beside this one the system gives a build on this thread.
    static THREADS_GIVEN: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// `thread` as it is, or from [`THREADS_GIVEN`] on one that the system refuses, for want of memory for its stack.
#[cfg(test)]
fn refused_from(thread: std::thread::Builder, at: usize) -> std::thread::Builder {
    if at < THREADS_GIVEN.with(|t| t.get()) { thread } else { thread.stack_size(1 << 47) }
}

/// fsync a file or a directory: what [`HnswIndex::save`] writes, and the
/// directory entries that name it.
fn sync(path: &std::path::Path) -> std::io::Result<()> {
    std::fs::File::open(path)?.sync_all()
}

/// Put `items` in the order build `attempt` inserts them (ADR-241).
///
/// **The order is the draw.** `hnsw_rs` 0.3.5 gives each point the next level
/// of one generator that every graph seeds with the constant 397, and has no
/// way to seed it otherwise: the point inserted `i`-th always gets the `i`-th
/// level of the same sequence. So the same records inserted in the same order
/// build the same graph, level for level and edge for edge, and a retry that
/// kept the order would rebuild exactly the graph it was retrying (0.3.4 drew
/// levels from an unseeded generator, which is what made its retries
/// independent). Each attempt therefore inserts in another order.
///
/// The scheme: a Fisher–Yates shuffle of the walk's order (the chunk keys in
/// key order), driven by SplitMix64 seeded with the attempt number, every
/// attempt the first included. It is a function of the records and the
/// attempt alone, so a collection's graph is reproducible on every member and
/// across restarts, and two attempts differ. Shuffling the first attempt as
/// well keeps the key order out of the build: a key order that tracks the
/// vectors (ids that grow with time while what is written drifts) is an
/// insertion order HNSW builds poorer graphs from.
fn insertion_order<T>(items: &mut [T], attempt: usize) {
    let mut state = attempt as u64;
    let mut next = move || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    for i in (1..items.len()).rev() {
        // Lemire's multiply-shift: an index in 0..=i without a modulo's bias.
        let j = ((u128::from(next()) * (i as u128 + 1)) >> 64) as usize;
        items.swap(i, j);
    }
}

/// Collect direct `Arc<Point>` handles indexed by `origin_id` for zero-copy
/// in-RAM re-scoring via `Point::get_v()`.
fn collect_points(graph: &Graph, n: usize) -> Vec<Option<Arc<hnsw_rs::hnsw::Point<'static, f32>>>> {
    let mut points = vec![None; n];
    if n == 0 {
        return points;
    }
    match graph {
        Graph::Cosine(g) => {
            for point in g.get_point_indexation() {
                let at = point.get_origin_id();
                if at < n {
                    points[at] = Some(point);
                }
            }
        }
        Graph::Euclidean(g) => {
            for point in g.get_point_indexation() {
                let at = point.get_origin_id();
                if at < n {
                    points[at] = Some(point);
                }
            }
        }
    }
    points
}

/// An approximate index over one collection's vectors.
pub struct HnswIndex {
    /// Direct handles to the points stored inside `graph`, indexed by graph id
    /// (`origin_id`), for zero-copy in-RAM re-scoring when the graph is fresh.
    ///
    /// **MUST remain declared before `graph`** so every `Arc<Point>` clone held
    /// here drops before `graph` drops its own `PointIndexation` (zero `Arc`
    /// cycle retention).
    points: Vec<Option<Arc<hnsw_rs::hnsw::Point<'static, f32>>>>,
    graph: Graph,
    /// Graph ids are dense integers, so this maps them back to chunk keys.
    keys: Vec<String>,
    /// Flat pre-encoded `DOCS` keys (`RawVector::stored_key`) parallel to `keys`
    /// for in-process builds, enabling zero-allocation `hydrate_vector_hits_by_keys`
    /// on the fresh in-RAM path. Empty for reloaded disk snapshots or on `u32`
    /// offset overflow (cleanly falling back to `hydrate_vector_hits_by_ids`).
    key_bytes: Vec<u8>,
    key_offsets: Vec<u32>,
    /// Source document id per graph id, parallel to `keys` (populated for
    /// in-process builds; empty for reloaded disk snapshots).
    sources: Vec<DocId>,
    /// Chunk index per graph id, parallel to `keys`.
    chunks: Vec<u32>,
    /// Whether any source document in this build had more than one chunk (or
    /// chunk index > 0); conservative `true` for reloaded snapshots.
    has_multi_chunk: bool,
    /// Shadow vector generation captured before the build walk (`Some(gen)`
    /// for in-process builds; `None` for reloaded disk snapshots).
    built_generation: Option<u64>,
    metric: Metric,
    dim: usize,
    /// The shadow collection incarnation this was built from. Persisted, and
    /// checked on load — see [`SnapshotMeta::created`].
    created: Hlc,
    /// [`estimate_bytes`] at construction, so the cache can budget without
    /// recomputing it on every install.
    bytes: usize,
    /// [`SnapshotMeta::renames`]: the shadow's moves of chunk ids when this was
    /// built, read before its walk.
    renames: u64,
    /// The build check's sampled score ([`Reachability::unreachable`]); 0 for
    /// a graph loaded from a snapshot, which was not sampled here.
    unreached: usize,
}

impl HnswIndex {
    /// Whether this metric can be indexed approximately.
    ///
    /// `Dot` cannot. The underlying `anndists::DistDot` computes `1 - dot` and
    /// **asserts the result is non-negative**, which only holds for unit-length
    /// vectors. An embedding with magnitude greater than one would panic the
    /// process — an unacceptable crash path from user data — so dot-product
    /// collections use the exact scan instead.
    ///
    /// Normalizing vectors on the way in would make `Dot` usable, but it would
    /// also silently change what a dot-product search *means*, which is the
    /// one thing a caller choosing that metric did not ask for.
    pub fn supports(metric: Metric) -> bool {
        !matches!(metric, Metric::Dot)
    }

    /// Build an index, and **verify it can find its own data**.
    ///
    /// O(n log n). Callers cache the result; see [`Self::needs_rebuild`].
    ///
    /// # Why a build is checked rather than trusted
    ///
    /// HNSW's graph is built from a randomised layer assignment, and about
    /// **one build in 250 orphans a large part of the collection**: measured at
    /// 400 vectors, a bad build left 40–96 of them — 10% to 24% — unable to
    /// retrieve themselves even when queried with their own exact vector.
    /// Those documents cannot be returned by any search, at any `k`, until
    /// something rebuilds the index.
    ///
    /// It is not a tuning problem, and both obvious knobs were measured and
    /// rejected. `keep_pruned` improves the bulk of the distribution (median
    /// recall 0.990 → 1.000) and leaves the failures untouched. Widening the
    /// search helps partially and then **plateaus** — failures 5/800 at
    /// `ef=50`, 2/800 at `ef=100`, and 2/800 again at `ef=200` — which is what
    /// a genuinely disconnected component looks like: exploring further cannot
    /// reach it.
    ///
    /// So the graph is checked against the property that matters, by asking a
    /// sample of stored vectors to find themselves.
    ///
    /// **Those measurements were `hnsw_rs` 0.3.4's** (ADR-241), whose
    /// misplaced reverse edges were most of what the check caught. 0.3.5
    /// places them right, and the build now links every point its insertion
    /// still cuts off ([`link_cut_off`]). A build that leaves one cut off even
    /// so is discarded and rebuilt in another insertion order
    /// ([`insertion_order`]); a sample that scores high with nothing cut off
    /// warns ([`REACHABILITY_MAX_UNREACHABLE`]) and is served.
    pub fn build(
        engine: &Engine,
        shadow: &CollectionMeta,
        metric: Metric,
        dim: usize,
    ) -> Result<Self> {
        let mut attempt = 0;
        loop {
            let (mut index, reach) = Self::build_once(engine, shadow, metric, dim, attempt)?;
            index.unreached = reach.unreachable;
            if reach.cut_off == 0 || attempt == MAX_BUILD_ATTEMPTS {
                if reach.cut_off > 0 {
                    // Never fail: a graph still answers, and refusing to build
                    // one would take vector search down over a quality problem.
                    tracing::error!(
                        collection = %shadow.name,
                        vectors = index.keys.len(),
                        cut_off = reach.cut_off,
                        attempts = attempt + 1,
                        "HNSW graph still has points no search reaches after linking, in every \
                         insertion order tried; searches on this collection may miss them"
                    );
                }
                if reach.unreachable >= REACHABILITY_MAX_UNREACHABLE {
                    // Not retried: every point is linked, so these are points
                    // a search of the check's effort misses, and another
                    // order does not make the collection easier to search.
                    tracing::warn!(
                        collection = %shadow.name,
                        vectors = index.keys.len(),
                        unreachable = reach.unreachable,
                        sampled = reach.sampled,
                        "HNSW graph: sampled vectors could not find themselves at the build \
                         check's search effort though every point is linked; searches on this \
                         collection may miss near neighbours"
                    );
                }
                return Ok(index);
            }
            tracing::error!(
                collection = %shadow.name,
                vectors = index.keys.len(),
                cut_off = reach.cut_off,
                attempt,
                "HNSW build left points no search reaches after linking them; rebuilding in \
                 another insertion order"
            );
            attempt += 1;
        }
    }

    /// One build, with the count of sampled vectors that could not find
    /// themselves.
    ///
    /// Self-retrieval is the strongest query a stored vector has: its own
    /// value, exactly. A point that does not come back for it is unreachable
    /// from the entry point, which is precisely the failure this guards. The
    /// count is zero for an index too small to sample — a graph nothing can
    /// check is not one to rebuild forever.
    ///
    /// Sampled rather than exhaustive because the failure is not subtle: a bad
    /// build orphans a *tenth* of the collection or more, so a spread sample of
    /// [`REACHABILITY_SAMPLE`] finds one with overwhelming probability while
    /// costing a few dozen searches against an O(n log n) build.
    fn build_once(
        engine: &Engine,
        shadow: &CollectionMeta,
        metric: Metric,
        dim: usize,
        attempt: usize,
    ) -> Result<(Self, Reachability)> {
        if !Self::supports(metric) {
            return Err(VectorError::MalformedResponse {
                provider: "hnsw",
                detail: format!("{metric:?} has no approximate index; searches use an exact scan"),
            });
        }
        // Collected first, for two reasons: the expected element count is
        // known before the graph allocates its tables, and the read
        // transaction closes before the O(n log n) build starts rather than
        // pinning the store's pages for the seconds it takes.
        //
        // Only the key and the vector are kept. A `VectorRecord` also carries
        // the chunk's text, which the graph never looks at, and holding every
        // record whole meant the build's peak was the graph *plus* a copy of
        // the entire shadow collection — text included — until the
        // reachability probe below had finished with it. That was most of the
        // headroom a rebuild needed, paid every `MAX_STALENESS` under writes.
        //
        // The key is the id the chunk is stored under, never one recomputed
        // from the record (ADR-239), so a graph and its documents agree on
        // the key by construction. A record stored under an id that is not
        // a String (a client's insert into the shadow) has no key a load
        // can name, and is left out.
        // Read before the walk, so a write or move that lands during it makes
        // the graph read as behind, never as fresh.
        let built_generation = engine.vector_generation(shadow.id);
        let renames = engine.vector_renames(shadow.id)?;
        let mut raw_keys: Vec<String> = Vec::new();
        let mut raw_key_bytes: Vec<u8> = Vec::new();
        let mut raw_key_offsets: Vec<u32> = vec![0];
        let mut raw_keys_flat_ok = true;
        let mut raw_sources: Vec<Option<DocId>> = Vec::new();
        let mut raw_chunks: Vec<u32> = Vec::new();
        let mut flat_vectors: Vec<f32> = Vec::new();
        let mut seen_sources: HashSet<DocId> = HashSet::new();
        let mut has_multi_chunk = false;
        let mut scratch: Vec<f32> = Vec::with_capacity(dim);
        // A builder's walk, off every request (ADR-241), which the node's
        // stop ends.
        engine.for_each_vector_raw(shadow, kimmy_storage::WalkScope::Background, |raw| {
            let Some(key) = raw.stored_id_str() else {
                return Ok(true);
            };
            // A wrong width belongs to a different model and would corrupt
            // every distance the graph computes.
            match raw.decode_vector_into(Some(dim), &mut scratch) {
                Ok(true) => {
                    let source = raw.source();
                    let chunk = raw.chunk();
                    if chunk > 0 || !seen_sources.insert(source.clone()) {
                        has_multi_chunk = true;
                    }
                    if raw_keys_flat_ok {
                        let stored_key = raw.stored_key();
                        if let Ok(next_off) =
                            u32::try_from(raw_key_bytes.len().saturating_add(stored_key.len()))
                        {
                            raw_key_bytes.extend_from_slice(stored_key);
                            raw_key_offsets.push(next_off);
                        } else {
                            raw_keys_flat_ok = false;
                            raw_key_bytes.clear();
                            raw_key_offsets.clear();
                        }
                    }
                    raw_keys.push(key.to_owned());
                    raw_sources.push(Some(source));
                    raw_chunks.push(chunk);
                    flat_vectors.extend_from_slice(&scratch);
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(
                        collection = %shadow.name,
                        document = %key,
                        error = %e,
                        "skipping a document in a vector collection that is not a vector record"
                    );
                }
            }
            Ok(true)
        })?;
        drop(seen_sources);

        let n = raw_keys.len();
        // The library draws every level from one fixed seed, so the order is
        // the only thing that tells two attempts apart ([`insertion_order`]).
        let mut order: Vec<usize> = (0..n).collect();
        insertion_order(&mut order, attempt);

        let mut keys = Vec::with_capacity(n);
        let mut key_bytes =
            if raw_keys_flat_ok { Vec::with_capacity(raw_key_bytes.len()) } else { Vec::new() };
        let mut key_offsets = if raw_keys_flat_ok {
            let mut v = Vec::with_capacity(n + 1);
            v.push(0u32);
            v
        } else {
            Vec::new()
        };
        let mut sources = Vec::with_capacity(n);
        let mut chunks = Vec::with_capacity(n);
        for &src in &order {
            keys.push(std::mem::take(&mut raw_keys[src]));
            if raw_keys_flat_ok {
                let start = raw_key_offsets[src] as usize;
                let end = raw_key_offsets[src + 1] as usize;
                key_bytes.extend_from_slice(&raw_key_bytes[start..end]);
                key_offsets.push(key_bytes.len() as u32);
            }
            sources.push(raw_sources[src].take().expect("unique index in permutation"));
            chunks.push(raw_chunks[src]);
        }
        drop(raw_keys);
        drop(raw_key_bytes);
        drop(raw_key_offsets);
        drop(raw_sources);
        drop(raw_chunks);

        let expected = n.max(1);
        let graph = match metric {
            Metric::Cosine => Graph::Cosine(Hnsw::new(
                MAX_CONNECTIONS,
                expected,
                MAX_LAYERS,
                EF_CONSTRUCTION,
                DistCosine {},
            )),
            Metric::Euclidean => Graph::Euclidean(Hnsw::new(
                MAX_CONNECTIONS,
                expected,
                MAX_LAYERS,
                EF_CONSTRUCTION,
                DistL2 {},
            )),
            // Unreachable: `supports` gates this, and build() returns early.
            Metric::Dot => unreachable!("dot is not supported; see HnswIndex::supports"),
        };

        // The probe below needs a few vectors to query with. They are copied
        // out now — a spread sample of at most `REACHABILITY_SAMPLE` — so
        // `flat_vectors` can be dropped immediately after insertion finishes.
        let probes: Vec<(usize, Vec<f32>)> = if n >= REACHABILITY_SAMPLE {
            let stride = (n / REACHABILITY_SAMPLE).max(1);
            (0..n)
                .step_by(stride)
                .take(REACHABILITY_SAMPLE)
                .map(|i| {
                    let src = order[i];
                    (i, flat_vectors[src * dim..(src + 1) * dim].to_vec())
                })
                .collect()
        } else {
            Vec::new()
        };

        let build_threads = build_threads(n);
        let vector = |src: usize| &flat_vectors[src * dim..(src + 1) * dim];
        match &graph {
            Graph::Cosine(g) => insert(g, engine, &order, vector, build_threads)?,
            Graph::Euclidean(g) => insert(g, engine, &order, vector, build_threads)?,
        }
        drop(flat_vectors);
        drop(order);

        // Link what the insertion left where no search reaches (ADR-241).
        #[cfg(test)]
        let unlinked = SKIP_LINKING.with(|skip| skip.get());
        #[cfg(not(test))]
        let unlinked = false;
        let (linked, cut_off) = match &graph {
            _ if unlinked => (0, 0),
            Graph::Cosine(g) => link_cut_off(g, engine)?,
            Graph::Euclidean(g) => link_cut_off(g, engine)?,
        };
        #[cfg(test)]
        let cut_off = if unlinked {
            match &graph {
                Graph::Cosine(g) => Layer0::read(g).cut_off().len(),
                Graph::Euclidean(g) => Layer0::read(g).cut_off().len(),
            }
        } else {
            cut_off
        };
        #[cfg(test)]
        BUILD_ATTEMPTS.with(|n| n.set(n.get() + 1));

        debug!(vectors = keys.len(), linked, build_threads, "built HNSW index");
        let points = collect_points(&graph, keys.len());
        let bytes = estimate_bytes(&keys, dim);
        let index = Self {
            points,
            graph,
            keys,
            key_bytes,
            key_offsets,
            sources,
            chunks,
            has_multi_chunk,
            built_generation: Some(built_generation),
            metric,
            dim,
            created: shadow.created,
            bytes,
            renames,
            unreached: 0,
        };

        // Ask the sampled vectors to find themselves. A few dozen searches
        // against an O(n log n) build, and no extra reads.
        let mut reach = Reachability { linked, cut_off, ..Reachability::default() };
        for (i, vector) in &probes {
            reach.sampled += 1;
            let found = index.search_keys(vector, 1)?;
            if found.first() == index.keys.get(*i) {
                continue;
            }
            reach.missed += 1;
            // Asked again with a much larger budget. An ordinary search is a
            // fixed amount of exploration, so as a collection grows the same
            // budget covers less of it and a reachable point starts being
            // missed for want of looking — which is a fact about the query,
            // not about the graph. Only a point that stays missing when the
            // budget stops mattering is one the graph has lost.
            if !index.finds_itself(vector, *i) {
                reach.unreachable += 1;
            }
        }
        Ok((index, reach))
    }

    /// Whether `id` comes back for its own vector when effort stops being the
    /// limit.
    ///
    /// `k` above one matters as much as the wide `ef`: two identical vectors
    /// are both at distance zero, so a `k` of one can return the other and
    /// report a miss that has nothing to do with reachability.
    fn finds_itself(&self, query: &[f32], id: usize) -> bool {
        self.finds_itself_at(query, id, REACHABILITY_CONFIRM_EF)
    }

    /// [`Self::finds_itself`] at a chosen effort.
    fn finds_itself_at(&self, query: &[f32], id: usize, ef: usize) -> bool {
        let neighbours = match &self.graph {
            Graph::Cosine(g) => g.search(query, REACHABILITY_CONFIRM_K, ef),
            Graph::Euclidean(g) => g.search(query, REACHABILITY_CONFIRM_K, ef),
        };
        neighbours.iter().any(|n| n.d_id == id)
    }

    /// Whether the collection has drifted far enough to justify a rebuild.
    ///
    /// The graph is built from a snapshot and does not track later writes, so
    /// this is how a caller knows its cached index has gone stale.
    pub fn needs_rebuild(&self, current_vectors: usize) -> bool {
        let built = self.keys.len();
        // A quarter drift, or any change at all on a tiny index.
        current_vectors.abs_diff(built) > (built / 4).max(1)
    }

    /// The metric the graph was built for. Its walk chooses candidates by
    /// this, and [`Self::search`] scores them by this too — from the stored
    /// vectors, but with the graph's own metric — so a graph of one metric
    /// answering a query configured for another orders the results wrongly.
    pub fn metric(&self) -> Metric {
        self.metric
    }

    /// The width every vector in the graph has. A query of another width is
    /// refused by [`Self::search_keys`].
    pub fn dim(&self) -> usize {
        self.dim
    }

    pub fn len(&self) -> usize {
        self.keys.len()
    }

    /// The shadow's moves of chunk ids when this graph was built
    /// ([`Engine::vector_renames`]).
    pub(crate) fn renames(&self) -> u64 {
        self.renames
    }

    /// The build check's sampled score for this graph; 0 for one loaded from
    /// a snapshot.
    pub fn unreached(&self) -> usize {
        self.unreached
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Approximately how many bytes this graph keeps resident.
    ///
    /// An estimate from the node count, the width and the key table — the
    /// formula is on [`NODE_OVERHEAD_BYTES`] — not a measurement of the heap.
    /// It is what the index cache budgets against.
    pub fn approx_bytes(&self) -> usize {
        self.bytes
    }

    /// Persist this index into `dir`, atomically.
    ///
    /// Written beside the data rather than in it: redb stores the vectors —
    /// the *source* — and the graph is derived state, exactly like the index
    /// entries a secondary index derives from documents. The difference is
    /// that this derivation costs O(n log n) and seconds, which is what makes
    /// persisting it worth a file where a secondary index rebuild would not
    /// be.
    ///
    /// Atomic by staging: the dump lands in a `.build` sibling that replaces
    /// the real directory only once every file is on disk. A crash mid-save
    /// leaves the previous snapshot (or none), never a torn one — and the
    /// loader refuses anything unreadable anyway ([`crate::dump::check`]).
    ///
    /// **On disk means synced** (ADR-241). The files, then the staging
    /// directory, are fsynced before the rename, and the parent after it.
    /// Without that a rename can reach the disk before the data it names: a
    /// crash then leaves the new name over files cut short, which `hnsw_rs`
    /// answered by ending the process at the collection's first search, on
    /// every restart, until the dump check refused them.
    pub fn save(&self, dir: &std::path::Path) -> Result<()> {
        use hnsw_rs::api::AnnT;

        let io = |e: std::io::Error| VectorError::Snapshot(e.to_string());
        let staging = dir.with_extension("build");
        let _ = std::fs::remove_dir_all(&staging);
        std::fs::create_dir_all(&staging).map_err(io)?;

        match &self.graph {
            Graph::Cosine(g) => g.file_dump(&staging, crate::dump::BASENAME),
            Graph::Euclidean(g) => g.file_dump(&staging, crate::dump::BASENAME),
        }
        .map_err(|e| VectorError::Snapshot(e.to_string()))?;

        let meta = SnapshotMeta {
            format: SNAPSHOT_FORMAT,
            metric: self.metric,
            dim: self.dim,
            created: self.created,
            keys: self.keys.clone(),
            renames: self.renames,
        };
        std::fs::write(
            staging.join("meta.json"),
            serde_json::to_vec(&meta).map_err(|e| VectorError::Snapshot(e.to_string()))?,
        )
        .map_err(io)?;
        for file in [
            format!("{}.hnsw.graph", crate::dump::BASENAME),
            format!("{}.hnsw.data", crate::dump::BASENAME),
            "meta.json".to_string(),
        ] {
            sync(&staging.join(file)).map_err(io)?;
        }
        sync(&staging).map_err(io)?;

        let _ = std::fs::remove_dir_all(dir);
        std::fs::rename(&staging, dir).map_err(io)?;
        if let Some(parent) = dir.parent() {
            sync(parent).map_err(io)?;
        }
        debug!(vectors = self.keys.len(), ?dir, "saved HNSW snapshot");
        Ok(())
    }

    /// Load a snapshot from `dir`, refusing one that describes a different
    /// index than the caller wants.
    ///
    /// The metric, dimension and incarnation checks are the trust boundary. A
    /// snapshot written under an old vector configuration would compute every
    /// distance wrongly, which is worse than the rebuild it saves; a snapshot
    /// left behind by a *previous collection of the same name* describes
    /// chunks that no longer exist, and because ids are derived from names it
    /// is sitting at exactly the path the new collection's graph would use.
    /// Any other failure — missing files, torn writes, a format this build
    /// does not speak — is a plain `Err`, and the caller discards the snapshot
    /// and rebuilds. Correctness never depends on a load succeeding.
    pub fn load(dir: &std::path::Path, metric: Metric, dim: usize, created: Hlc) -> Result<Self> {
        let corrupt = |detail: String| VectorError::Snapshot(detail);

        let raw = std::fs::read(dir.join("meta.json")).map_err(|e| corrupt(e.to_string()))?;
        let meta: SnapshotMeta =
            serde_json::from_slice(&raw).map_err(|e| corrupt(e.to_string()))?;
        if meta.format != SNAPSHOT_FORMAT {
            return Err(corrupt(format!(
                "snapshot format {} is not {SNAPSHOT_FORMAT}",
                meta.format
            )));
        }
        if meta.metric != metric || meta.dim != dim {
            return Err(corrupt(format!(
                "snapshot is {:?}/{}d, wanted {:?}/{}d — a reconfigured collection's snapshot \
                 must not be trusted",
                meta.metric, meta.dim, metric, dim
            )));
        }
        if meta.created != created {
            return Err(corrupt(format!(
                "snapshot was built for the collection created at {:?}, not the one created \
                 at {created:?} — a previous collection of this name left it behind",
                meta.created
            )));
        }

        // Before the library sees a byte of the dump: it ends the process on
        // some of what a corrupt or foreign file holds (ADR-241).
        let distance = match metric {
            Metric::Cosine => std::any::type_name::<DistCosine>(),
            Metric::Euclidean => std::any::type_name::<DistL2>(),
            Metric::Dot => return Err(corrupt("dot has no approximate index".to_string())),
        };
        let expect = crate::dump::Expect {
            points: meta.keys.len(),
            dim,
            connections: MAX_CONNECTIONS as u8,
            distance,
        };
        crate::dump::check(dir, &expect).map_err(|e| corrupt(format!("graph dump: {e}")))?;

        let graph = match metric {
            Metric::Cosine => load_graph::<DistCosine>(dir).map(Graph::Cosine),
            Metric::Euclidean => load_graph::<DistL2>(dir).map(Graph::Euclidean),
            Metric::Dot => Err("dot has no approximate index".to_string()),
        }
        .map_err(|e| corrupt(format!("graph reload: {e}")))?;

        debug!(vectors = meta.keys.len(), ?dir, "loaded HNSW snapshot");
        let bytes = estimate_bytes(&meta.keys, dim);
        Ok(Self {
            points: Vec::new(),
            graph,
            keys: meta.keys,
            key_bytes: Vec::new(),
            key_offsets: Vec::new(),
            sources: Vec::new(),
            chunks: Vec::new(),
            has_multi_chunk: true,
            built_generation: None,
            metric,
            dim,
            created: meta.created,
            bytes,
            renames: meta.renames,
            unreached: 0,
        })
    }

    /// Approximate k-nearest neighbours, as chunk keys: the `k` nearest the
    /// graph finds, whatever document each belongs to.
    pub fn search_keys(&self, query: &[f32], k: usize) -> Result<Vec<String>> {
        if query.len() != self.dim {
            return Err(VectorError::DimensionMismatch { expected: self.dim, found: query.len() });
        }
        if self.keys.is_empty() {
            return Ok(Vec::new());
        }

        let ef = (k * EF_SEARCH_FACTOR).max(MIN_EF_SEARCH);
        let neighbours = match &self.graph {
            Graph::Cosine(g) => g.search(query, k, ef),
            Graph::Euclidean(g) => g.search(query, k, ef),
        };
        Ok(neighbours.into_iter().filter_map(|n| self.keys.get(n.d_id).cloned()).collect())
    }

    /// Internal graph walk returning valid graph ids (`< self.keys.len()`)
    /// with an explicit beam width `ef`.
    fn search_ids_with_ef(&self, query: &[f32], width: usize, ef: usize) -> Result<Vec<usize>> {
        if query.len() != self.dim {
            return Err(VectorError::DimensionMismatch { expected: self.dim, found: query.len() });
        }
        if self.keys.is_empty() || width == 0 {
            return Ok(Vec::new());
        }
        let ef = ef.max(width);
        let neighbours = match &self.graph {
            Graph::Cosine(g) => g.search(query, width, ef),
            Graph::Euclidean(g) => g.search(query, width, ef),
        };
        Ok(neighbours.into_iter().map(|n| n.d_id).filter(|&id| id < self.keys.len()).collect())
    }

    /// Approximate search returning full hits.
    ///
    /// Over-fetches from the graph, because the per-document cap can collapse
    /// several chunks of one document into a single result and would otherwise
    /// return fewer than `k`.
    ///
    /// `allowed` holds *document* ids. A candidate is admitted only once its
    /// record is loaded, by the document the record names (ADR-239): a key
    /// names a slot, not who holds it, and debris would be admitted under one
    /// document and returned as another. **What is loaded is chosen by the key
    /// first** ([`may_hold`]): only a key that can hold an admitted document's
    /// chunk, so a filtered search reads what it reads unfiltered scaled by the
    /// filter, not every candidate of the widened walk.
    ///
    /// **A filtered search returns as many hits as the admitted documents can
    /// give, up to `k`** (ADR-241). Filtering happens after the walk, so the
    /// walk is widened by how much of the collection the filter admits
    /// ([`filtered_width`]). A walk that still comes back short is retried
    /// once, widened by the share of its own candidates the filter admitted
    /// ([`retry_width`]): a filter that tracks the vectors, and admits much
    /// of the collection but little near the query, is widened by what the
    /// walk saw rather than by the collection's ratio. A second short walk
    /// gives way to reading the admitted documents' chunks by key, which is
    /// exact and stops at `deadline` ([`VectorError::DeadlineExceeded`]).
    /// With a fixed width a filter admitting 1% of 100,000 documents
    /// returned four hits of ten.
    pub fn search(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
    ) -> Result<Vec<Hit>> {
        self.search_until(engine, shadow, query, options, allowed, None)
    }

    /// [`Self::search`], with the request's deadline for the keyed join a
    /// filtered search can give way to.
    pub fn search_until(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        deadline: Option<std::time::Instant>,
    ) -> Result<Vec<Hit>> {
        let (hits, _) =
            self.search_live_until(engine, shadow, query, options, allowed, deadline, None, None)?;
        Ok(hits)
    }

    /// [`Self::search_until`], optionally accepting an already-read shadow
    /// `known_generation` (avoiding a redundant `vector_generation` mutex lock)
    /// and a `live_source` collection whose document liveness is verified in
    /// the same hydration read transaction.
    ///
    /// Returns `(hits, liveness_checked)`: when `liveness_checked` is `true`,
    /// every returned hit has already been verified live in `live_source`
    /// inside the hydration transaction (the caller still applies
    /// `source_walk_owed` filtering).
    #[allow(clippy::too_many_arguments)]
    pub fn search_live_until(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        deadline: Option<std::time::Instant>,
        live_source: Option<&CollectionMeta>,
        known_generation: Option<u64>,
    ) -> Result<(Vec<Hit>, bool)> {
        let first = allowed
            .map(|allowed| filtered_width(options.k, self.keys.len(), allowed.len()))
            .unwrap_or_default();
        self.search_with_live(
            engine,
            shadow,
            query,
            options,
            allowed,
            first,
            FILTERED_WIDTH_CAP,
            deadline,
            live_source,
            known_generation,
        )
    }

    /// [`Self::search_until`] with the first filtered walk's width and the
    /// widest as parameters, so a test can make a first walk short, and reach
    /// the keyed join, on a collection small enough to build.
    #[cfg_attr(not(test), allow(dead_code))]
    #[allow(clippy::too_many_arguments)]
    fn search_with(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        first: usize,
        cap: usize,
        deadline: Option<std::time::Instant>,
    ) -> Result<Vec<Hit>> {
        let (hits, _) = self.search_with_live(
            engine, shadow, query, options, allowed, first, cap, deadline, None, None,
        )?;
        Ok(hits)
    }

    #[allow(clippy::too_many_arguments)]
    fn search_with_live(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        first: usize,
        cap: usize,
        deadline: Option<std::time::Instant>,
        live_source: Option<&CollectionMeta>,
        known_generation: Option<u64>,
    ) -> Result<(Vec<Hit>, bool)> {
        let fresh_gen = self.built_generation.filter(|&built| {
            let current = known_generation.unwrap_or_else(|| engine.vector_generation(shadow.id));
            built == current
        });
        let Some(allowed) = allowed else {
            let width = if fresh_gen.is_some() && !self.has_multi_chunk {
                (options.k * 2).max(16)
            } else {
                walk_width(options.k, false)
            };
            let ef = (options.k * 8).max(MIN_EF_SEARCH_WALK).max(width);
            let walked = self.walk_with(
                engine,
                shadow,
                query,
                options,
                None,
                width,
                ef,
                fresh_gen,
                live_source,
            )?;
            return Ok((walked.hits, walked.liveness_checked));
        };
        // As many as the admitted documents can give: the per-document cap
        // bounds each document's share.
        let wanted = options.k.min(allowed.len().saturating_mul(options.per_document.max(1)));
        let cap = cap.max(walk_width(options.k, true));
        let first = first.clamp(walk_width(options.k, true), cap);
        let walked = self.walk_with(
            engine,
            shadow,
            query,
            options,
            Some(allowed),
            first,
            first.max(MIN_EF_SEARCH_WALK),
            fresh_gen,
            live_source,
        )?;
        if walked.hydrated >= wanted {
            return Ok((walked.hits, walked.liveness_checked));
        }
        #[cfg(test)]
        FILTERED_RETRIES.with(|n| n.set(n.get() + 1));
        let wider = retry_width(options.k, first, &walked, cap);
        if wider > first {
            let walked = self.walk_with(
                engine,
                shadow,
                query,
                options,
                Some(allowed),
                wider,
                wider.max(MIN_EF_SEARCH_WALK),
                fresh_gen,
                live_source,
            )?;
            if walked.hydrated >= wanted {
                return Ok((walked.hits, walked.liveness_checked));
            }
        }
        #[cfg(test)]
        KEYED_FALLBACKS.with(|n| n.set(n.get() + 1));
        let ids: Vec<DocId> = allowed.iter().cloned().collect();
        let hits = crate::search::vector_search_among_until(
            engine, shadow, query, options, &ids, deadline,
        )?;
        Ok((hits, false))
    }

    #[inline]
    fn key_at(&self, id: usize) -> &[u8] {
        let start = self.key_offsets[id] as usize;
        let end = self.key_offsets[id + 1] as usize;
        &self.key_bytes[start..end]
    }

    /// One walk of `width` candidates with beam width `ef`, admitted and
    /// ranked, with how many of its candidates the filter admitted.
    ///
    /// When the graph is fresh (`fresh_gen == Some(built_gen)`), candidates are
    /// re-scored directly in RAM via `Point::get_v()` and only the winning
    /// `<= k` rows are hydrated from storage in a single generation-checked
    /// read transaction (using flat pre-encoded keys when available, and
    /// folding `live_source` checks into the same transaction). If a write
    /// raced, or the graph is stale or reloaded from a disk snapshot, falls
    /// back to raw-BSON candidate scoring and lightweight winner hydration.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    fn walk(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        width: usize,
        ef: usize,
    ) -> Result<Walked> {
        let fresh_gen = self.built_generation.filter(|&g| g == engine.vector_generation(shadow.id));
        self.walk_with(engine, shadow, query, options, allowed, width, ef, fresh_gen, None)
    }

    #[allow(clippy::too_many_arguments)]
    fn walk_with(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        width: usize,
        ef: usize,
        fresh_gen: Option<u64>,
        live_source: Option<&CollectionMeta>,
    ) -> Result<Walked> {
        let candidate_ids = self.search_ids_with_ef(query, width, ef)?;
        let candidates = candidate_ids.len();

        if let Some(built_gen) = fresh_gen
            && self.points.len() == self.keys.len()
            && self.sources.len() == self.keys.len()
            && self.chunks.len() == self.keys.len()
        {
            struct InRamCandidate<'a> {
                graph_id: usize,
                source: &'a DocId,
                chunk: u32,
                score: f32,
            }
            impl crate::search::Rankable for InRamCandidate<'_> {
                fn score(&self) -> f32 {
                    self.score
                }
                fn source(&self) -> &DocId {
                    self.source
                }
                fn chunk(&self) -> u32 {
                    self.chunk
                }
            }

            let mut admitted = 0usize;
            let winners: Vec<InRamCandidate<'_>> = if !self.has_multi_chunk {
                let mut top: crate::search::UniqueTopK<InRamCandidate<'_>> =
                    crate::search::UniqueTopK::new(options.k);
                for &id in &candidate_ids {
                    if let Some(allowed) = allowed
                        && !allowed.contains(&self.sources[id])
                    {
                        continue;
                    }
                    let Some(point) = self.points[id].as_deref() else {
                        continue;
                    };
                    admitted += 1;
                    let score = similarity(query, point.get_v(), self.metric);
                    if !top.would_consider(score) {
                        continue;
                    }
                    top.offer(InRamCandidate {
                        graph_id: id,
                        source: &self.sources[id],
                        chunk: self.chunks[id],
                        score,
                    });
                }
                top.into_items()
            } else {
                let mut top: crate::search::TopK<InRamCandidate<'_>> =
                    crate::search::TopK::new(options);
                for &id in &candidate_ids {
                    if let Some(allowed) = allowed
                        && !allowed.contains(&self.sources[id])
                    {
                        continue;
                    }
                    let Some(point) = self.points[id].as_deref() else {
                        continue;
                    };
                    admitted += 1;
                    let score = similarity(query, point.get_v(), self.metric);
                    if !top.would_consider(score) {
                        continue;
                    }
                    top.offer(InRamCandidate {
                        graph_id: id,
                        source: &self.sources[id],
                        chunk: self.chunks[id],
                        score,
                    });
                }
                top.into_items()
            };

            let hydrated_rows = if self.key_offsets.len() == self.keys.len() + 1 {
                let winner_keys: Vec<&[u8]> =
                    winners.iter().map(|c| self.key_at(c.graph_id)).collect();
                engine.hydrate_vector_hits_by_keys_with_live(
                    shadow,
                    &winner_keys,
                    Some(built_gen),
                    live_source,
                )?
            } else {
                let winner_ids: Vec<DocId> =
                    winners.iter().map(|c| DocId::String(self.keys[c.graph_id].clone())).collect();
                engine.hydrate_vector_hits_by_ids(shadow, &winner_ids, Some(built_gen))?.map(
                    |rows| {
                        rows.into_iter()
                            .map(|opt| {
                                opt.map(|hit| kimmy_storage::LiveHydratedVectorHit {
                                    hit,
                                    is_live: true,
                                })
                            })
                            .collect()
                    },
                )
            };
            let checked_live =
                live_source.is_some() && self.key_offsets.len() == self.keys.len() + 1;

            if let Some(hydrated) = hydrated_rows {
                let hydrated_count = hydrated.len();
                let mut hits = Vec::with_capacity(hydrated_count);
                let mut complete = true;
                for (winner, maybe_hit) in winners.into_iter().zip(hydrated) {
                    let Some(kimmy_storage::LiveHydratedVectorHit { hit, is_live }) = maybe_hit
                    else {
                        // A winning row vanished or failed raw hydration despite matching
                        // generation; fall through to storage re-scoring rather than
                        // silently returning fewer than `k` hits.
                        complete = false;
                        break;
                    };
                    if is_live {
                        hits.push(Hit {
                            id: hit.source,
                            score: winner.score,
                            chunk: hit.chunk,
                            text: hit.text,
                            source_oldest: hit.source_oldest,
                        });
                    }
                }
                if complete {
                    return Ok(Walked {
                        hits,
                        hydrated: hydrated_count,
                        admitted,
                        candidates,
                        liveness_checked: checked_live,
                    });
                }
            }
        }

        // Stale, reloaded from snapshot, or concurrent write raced: score
        // candidates via raw BSON and hydrate only the winning `<= k` rows.
        struct FallbackCandidate {
            stored_key: Vec<u8>,
            source: DocId,
            chunk: u32,
            score: f32,
        }
        impl crate::search::Rankable for FallbackCandidate {
            fn score(&self) -> f32 {
                self.score
            }
            fn source(&self) -> &DocId {
                &self.source
            }
            fn chunk(&self) -> u32 {
                self.chunk
            }
        }
        struct FallbackState {
            top: crate::search::TopK<FallbackCandidate>,
            scratch: Vec<f32>,
            admitted: usize,
        }

        let ids: Vec<DocId> = candidate_ids
            .into_iter()
            .filter_map(|id| self.keys.get(id))
            .filter(|key| allowed.is_none_or(|a| may_hold(a, key)))
            .map(|key| DocId::String(key.clone()))
            .collect();

        let state = FallbackState {
            top: crate::search::TopK::new(options),
            scratch: Vec::with_capacity(query.len()),
            admitted: 0,
        };
        let (admitted, hydrated) = engine.score_vectors_by_ids_and_hydrate(
            shadow,
            &ids,
            state,
            |state, raw| {
                if !raw.is_admitted(allowed) {
                    return Ok(true);
                }
                match raw.decode_vector_into(Some(query.len()), &mut state.scratch) {
                    Ok(true) => {}
                    Ok(false) => return Ok(true),
                    Err(e) => {
                        tracing::warn!(
                            collection = %shadow.name,
                            document = %raw.display_id(),
                            error = %e,
                            "skipping a document in a vector collection that is not a vector record"
                        );
                        return Ok(true);
                    }
                }
                state.admitted += 1;
                let score = similarity(query, &state.scratch, self.metric);
                if !state.top.would_consider(score) {
                    return Ok(true);
                }
                state.top.offer(FallbackCandidate {
                    stored_key: raw.stored_key().to_vec(),
                    source: raw.source(),
                    chunk: raw.chunk(),
                    score,
                });
                Ok(true)
            },
            |state| {
                let winners: Vec<(Vec<u8>, f32)> =
                    state.top.into_items().into_iter().map(|c| (c.stored_key, c.score)).collect();
                Ok((state.admitted, winners))
            },
        )?;
        let hits: Vec<Hit> = hydrated
            .into_iter()
            .map(|(score, hit)| Hit {
                id: hit.source,
                score,
                chunk: hit.chunk,
                text: hit.text,
                source_oldest: hit.source_oldest,
            })
            .collect();
        let hydrated_count = hits.len();
        Ok(Walked { hits, hydrated: hydrated_count, admitted, candidates, liveness_checked: false })
    }
}

/// What one walk found: its ranked hits, how many rows hydrated before any
/// inline liveness filtering, and how many of its candidates the filter
/// admitted, of how many it walked.
struct Walked {
    hits: Vec<Hit>,
    hydrated: usize,
    admitted: usize,
    candidates: usize,
    liveness_checked: bool,
}

/// The width of the one retry of a short filtered walk of `first`
/// candidates: wide enough to expect `FILTERED_MARGIN × k` admitted ones at
/// the share of its candidates the first walk found admitted, the whole cap
/// when it found none, and never less than [`FILTERED_RETRY_FACTOR`] times
/// the first. The collection's ratio is a guess when the filter tracks the
/// vectors; what the walk saw near the query is not.
fn retry_width(k: usize, first: usize, walked: &Walked, cap: usize) -> usize {
    let observed = match walked.admitted {
        0 => cap,
        admitted => (FILTERED_MARGIN * k).saturating_mul(walked.candidates).div_ceil(admitted),
    };
    observed.max(first.saturating_mul(FILTERED_RETRY_FACTOR)).min(cap)
}

#[cfg(test)]
thread_local! {
    /// How many filtered searches on this thread gave way to the keyed join.
    pub(crate) static KEYED_FALLBACKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// How many filtered searches on this thread found their first walk short.
    static FILTERED_RETRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The widest walk a filtered search makes before reading the admitted
/// documents by key. Measured at 100,000 × 384, a walk of 8,000 candidates
/// costs about 50 ms. A filter independent of the vectors reaches it only
/// when it admits at most one document in 400; one that tracks the vectors
/// (it admits most of the collection, and little near the query) can reach
/// it at any selectivity, and then the keyed join reads every admitted
/// document, about 30 to 45 µs each at 384 dimensions, up to the request's
/// deadline.
const FILTERED_WIDTH_CAP: usize = 8_000;

/// How much wider than the admitted share a filtered walk looks: a walk of
/// `2 × k × chunks / admitted` candidates expects `2k` admitted ones.
const FILTERED_MARGIN: usize = 2;

/// How much wider the one retry of a short filtered walk looks.
const FILTERED_RETRY_FACTOR: usize = 4;

/// The first walk of a search whose filter admits `admitted` documents of a
/// graph of `chunks` chunks: wide enough to expect `FILTERED_MARGIN × k`
/// admitted candidates, and never narrower than an unadapted filtered walk
/// ([`walk_width`]), which is what a filter admitting most of the collection
/// still gets.
fn filtered_width(k: usize, chunks: usize, admitted: usize) -> usize {
    (FILTERED_MARGIN * k).saturating_mul(chunks).div_ceil(admitted.max(1)).max(walk_width(k, true))
}

/// How many candidates [`HnswIndex::search`] asks the graph walk for, for `k`
/// hits.
fn walk_width(k: usize, filtered: bool) -> usize {
    // Over-fetch: the per-document cap can collapse several chunks of one
    // document into a single result, which would otherwise return under k.
    let over_fetch = (k * 4).max(k + 10);
    // A post-filter discards results after the walk, so a selective filter
    // needs a much wider search to still return k.
    if filtered { over_fetch * 8 } else { over_fetch }
}

/// Whether the chunk at `key` can be an admitted document's, judged before it
/// is loaded: its id parses to a source of one (a binary's under its own
/// subtype). That is exactly the place a document's own read covers, its run,
/// so no chunk of an admitted document is passed over; whether a loaded chunk
/// is that document's is still the record's to say.
fn may_hold(allowed: &HashSet<DocId>, key: &str) -> bool {
    VectorRecord::parse_key(key)
        .and_then(|(source, _)| source.document())
        .is_some_and(|document| allowed.contains(&document))
}

#[cfg(test)]
mod tests {
    use kimmy_core::{ChunkConfig, ChunkSource, Hlc, ProviderConfig, VectorConfig};

    use super::*;

    fn config(dim: usize) -> VectorConfig {
        VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim,
            metric: Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: ChunkConfig::default(),
        }
    }

    /// Deterministic pseudo-random vectors, so recall numbers are reproducible.
    fn pseudo_random(seed: u64, dim: usize) -> Vec<f32> {
        let mut state = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        (0..dim)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                ((state >> 33) as f32 / (u32::MAX as f32)) - 0.5
            })
            .collect()
    }

    fn setup(count: usize, dim: usize) -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(dim)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        for i in 0..count {
            let source = DocId::Int64(i as i64);
            let record = VectorRecord {
                source: source.clone(),
                chunk: 0,
                source_hlc: Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(1, 0),
                source_oldest: None,
                vector: pseudo_random(i as u64 + 1, dim),
                text: format!("document {i}"),
                config: None,
                text_fp: None,
            };
            engine.put_vectors(&shadow, &source, &[record]).unwrap();
        }
        (engine, shadow, dir)
    }

    /// `setup`'s shape at sizes where a commit per document is minutes: the
    /// same records, written a few thousand to a commit, with `fixture`
    /// choosing another set of vectors (`0` is `setup`'s).
    fn setup_bulk(
        count: usize,
        dim: usize,
        fixture: u64,
    ) -> (Engine, CollectionMeta, tempfile::TempDir) {
        const PER_COMMIT: usize = 5_000;
        // `KIMMY_REACH_LATENT=d` draws each vector from `d` dimensions mapped
        // into `dim` by one fixed projection, plus a little noise: data of
        // intrinsic dimension `d`, nearer what an embedding model produces
        // than `dim` independent coordinates are.
        let latent: Option<usize> =
            std::env::var("KIMMY_REACH_LATENT").ok().and_then(|d| d.parse().ok());
        let projection: Vec<Vec<f32>> = latent
            .map(|d| (0..dim).map(|row| pseudo_random(0xfeed_0000 + row as u64, d)).collect())
            .unwrap_or_default();
        let vector = |i: usize| {
            let seed = (fixture << 32) | (i as u64 + 1);
            match latent {
                None => pseudo_random(seed, dim),
                Some(d) => {
                    let z = pseudo_random(seed, d);
                    let noise = pseudo_random(seed ^ 0x5eed_5eed_5eed_5eed, dim);
                    projection
                        .iter()
                        .zip(noise)
                        .map(|(row, e)| {
                            row.iter().zip(&z).map(|(p, x)| p * x).sum::<f32>() + 0.05 * e
                        })
                        .collect()
                }
            }
        };
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(dim)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        for start in (0..count).step_by(PER_COMMIT) {
            engine
                .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                    for i in start..(start + PER_COMMIT).min(count) {
                        let source = DocId::Int64(i as i64);
                        let record = VectorRecord {
                            source: source.clone(),
                            chunk: 0,
                            source_hlc: Hlc::new(1, 0),
                            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                            source_epoch: kimmy_core::Epoch::ZERO,
                            source_lives: Vec::new(),
                            marker: false,
                            set: Hlc::new(1, 0),
                            source_oldest: None,
                            vector: vector(i),
                            text: format!("document {i}"),
                            config: None,
                            text_fp: None,
                        };
                        let write = kimmy_storage::VectorWrite::encode(
                            &source,
                            &ChunkSource::from(&source),
                            &[record],
                        )?;
                        scope.put_vectors(&shadow, write)?;
                    }
                    Ok(())
                })
                .unwrap();
        }
        (engine, shadow, dir)
    }

    /// Every stored vector by the key the graph names it by.
    fn vectors_by_key(
        engine: &Engine,
        shadow: &CollectionMeta,
    ) -> std::collections::HashMap<String, Vec<f32>> {
        let mut vectors = std::collections::HashMap::new();
        engine
            .for_each_vector(shadow, kimmy_storage::WalkScope::Request, |id, record| {
                if let DocId::String(key) = id {
                    vectors.insert(key.clone(), record.vector);
                }
                Ok(true)
            })
            .unwrap();
        vectors
    }

    /// The graph's structure, read rather than searched: how many points have
    /// no edge into them at layer 0, and how many layer 0 does not link to
    /// the entry point at all, directly or through other points. Every
    /// search's walk at layer 0 is a walk along those edges from the point
    /// its descent ends at, so a point with no edge into it is returned only
    /// when the descent ends on it, and a point outside the entry point's
    /// component only from a descent that ends inside its own.
    fn cut_off(index: &HnswIndex) -> (usize, usize) {
        let (no_edge_in, outside) = cut_off_points(index);
        (no_edge_in.iter().filter(|c| **c).count(), outside.iter().filter(|c| **c).count())
    }

    /// [`cut_off`] point by point: whether each graph id has no layer-0 edge
    /// into it, and whether it is outside the entry point's component.
    fn cut_off_points(index: &HnswIndex) -> (Vec<bool>, Vec<bool>) {
        let layer0 = match &index.graph {
            Graph::Cosine(g) => Layer0::read(g),
            Graph::Euclidean(g) => Layer0::read(g),
        };
        (layer0.no_edge_in, layer0.outside)
    }

    /// How many of the graph's points do not come back for their own vector
    /// when effort stops being the limit: every point checked, not a sample.
    /// The ground truth a sampled score is judged against.
    fn truly_orphaned(
        index: &HnswIndex,
        vectors: &std::collections::HashMap<String, Vec<f32>>,
    ) -> usize {
        (0..index.keys.len()).filter(|&i| !index.finds_itself(&vectors[&index.keys[i]], i)).count()
    }

    #[test]
    fn an_index_builds_over_stored_vectors() {
        let (engine, shadow, _dir) = setup(50, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        assert_eq!(index.len(), 50);
        assert!(!index.is_empty());
    }

    #[test]
    fn an_empty_collection_yields_an_empty_index() {
        let (engine, shadow, _dir) = setup(0, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        assert!(index.is_empty());
        assert!(index.search_keys(&pseudo_random(1, 8), 5).unwrap().is_empty());
    }

    #[test]
    fn a_query_of_the_wrong_width_is_rejected() {
        let (engine, shadow, _dir) = setup(10, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        assert!(matches!(
            index.search_keys(&[0.0; 4], 5).err(),
            Some(VectorError::DimensionMismatch { .. })
        ));
    }

    /// A graph at a realistic embedding width loses nothing, and is not
    /// treated as broken.
    ///
    /// The threshold this guards was once sized against a 400-vector,
    /// 16-dimensional fixture, and at 384 dimensions a fixed search budget
    /// covers proportionally less of a growing collection, so ordinary misses
    /// climbed with size until *every* build at 4,000 vectors was discarded,
    /// rebuilt twice, and then reported as losing data. Hence 384 dimensions.
    ///
    /// **And it is the realistic-width half of the regression test for
    /// `hnsw_rs` 0.3.4** (ADR-241). Measured with every point checked, at this
    /// size and width:
    ///
    /// | library | draws | truly orphaned | cut off at layer 0 |
    /// |---|---|---|---|
    /// | 0.3.4 | 12 | 0.8%–2.1%, and 34.6% in one | up to 800 |
    /// | 0.3.5 | 52 | 0–0.2% | up to 2 |
    /// | 0.3.5, linked | 24 | none | none |
    ///
    /// Each draw is built by 4 threads and by 64, more than a node of today has
    /// for one build (ADR-316). The threads take the points in the order of the
    /// draw, but which of them is in first differs a little from run to run.
    ///
    /// **Ignored, and run by its own CI job in release.** A 384-dimensional
    /// graph costs 146 seconds to build in a debug profile against 21 in
    /// release, and doubling the default suite to hold one property is a good
    /// way to have the property removed later. Same arrangement, and the same
    /// reasoning, as the cluster harness. Checking every point adds about eight
    /// seconds a draw there.
    #[test]
    #[ignore = "384-dimensional builds are minutes in debug; CI runs this in release"]
    fn a_healthy_graph_at_a_realistic_width_is_not_rebuilt() {
        const COUNT: usize = 1_000;
        const DIM: usize = 384;
        const DRAWS: usize = 3;

        let (engine, shadow, _dir) = setup(COUNT, DIM);
        let vectors = vectors_by_key(&engine, &shadow);

        for (draw, threads) in (0..DRAWS).flat_map(|draw| [(draw, 4), (draw, 64)]) {
            BUILD_THREADS.with(|t| t.set(Some(threads)));
            let (index, reach) =
                HnswIndex::build_once(&engine, &shadow, Metric::Cosine, DIM, draw).unwrap();
            BUILD_THREADS.with(|t| t.set(None));
            assert_eq!(reach.sampled, REACHABILITY_SAMPLE, "the sample must be full at this size");
            assert!(
                reach.unreachable <= reach.missed,
                "a confirmed loss is a subset of the misses it was found among"
            );
            assert_eq!(
                cut_off(&index),
                (0, 0),
                "draw {draw}: points with no layer-0 edge into them, and points outside the \
                 entry point's component"
            );
            // Every point, not the sample: the ground truth the score is
            // judged against.
            let orphaned = truly_orphaned(&index, &vectors);
            assert_eq!(
                orphaned, 0,
                "draw {draw}: {DIM}-dimensional vectors of {COUNT} that cannot find themselves"
            );
            assert!(
                reach.unreachable < REACHABILITY_MAX_UNREACHABLE,
                "draw {draw}: a healthy {DIM}-dimensional graph of {COUNT} vectors scored {} \
                 unreachable of {} sampled ({} missed at ordinary effort) and would be \
                 discarded and rebuilt",
                reach.unreachable,
                reach.sampled,
                reach.missed,
            );
        }
    }

    /// Every vector can be found, in every build: the regression test for
    /// `hnsw_rs` 0.3.4 in the default suite (ADR-241).
    ///
    /// 0.3.4 wrote a reverse edge at the new point's top layer rather than
    /// the layer the edge was found on, so a point drawn above layer 0 could
    /// be left with no edge into it at layer 0, and no search could return it.
    /// At this size it left 0.25% to 3% of every graph out of reach (one of
    /// thirty draws reached all); 0.3.5 left none in 315 draws. The build's
    /// linking would repair such points too, which would hide the library
    /// going back, so each draw is held twice: the library's insertion alone,
    /// with the linking skipped, must cut nothing off; and the build as it
    /// ships must leave every vector able to find itself, checked by search
    /// and by the graph's own edges. The draws are attempts, so they are the
    /// same eight graphs on every run.
    #[test]
    fn every_vector_is_reachable_in_every_build() {
        const COUNT: usize = 400;
        const DIM: usize = 16;
        const DRAWS: usize = 8;
        let (engine, shadow, _dir) = setup(COUNT, DIM);
        let vectors = vectors_by_key(&engine, &shadow);
        for draw in 0..DRAWS {
            SKIP_LINKING.with(|skip| skip.set(true));
            let library = HnswIndex::build_once(&engine, &shadow, Metric::Cosine, DIM, draw);
            SKIP_LINKING.with(|skip| skip.set(false));
            assert_eq!(
                cut_off(&library.unwrap().0),
                (0, 0),
                "draw {draw}: the library's insertion left points with no layer-0 edge into \
                 them, or outside the entry point's component"
            );
            let (index, _) =
                HnswIndex::build_once(&engine, &shadow, Metric::Cosine, DIM, draw).unwrap();
            assert_eq!(index.len(), COUNT);
            assert_eq!(cut_off(&index), (0, 0), "draw {draw}: cut off after the build");
            assert_eq!(
                truly_orphaned(&index, &vectors),
                0,
                "draw {draw}: vectors that cannot find themselves"
            );
        }
    }

    /// The distribution the reachability constants are sized from.
    ///
    /// Ignored because it builds hundreds of graphs and takes minutes. It
    /// exists so the numbers in those constants can be re-derived rather than
    /// trusted — this project has now set them wrongly twice, both times by
    /// picking a value without knowing the shape of what it bounds, and the
    /// second time the shape turned out to depend on collection size.
    ///
    /// ```bash
    /// cargo test -p kimmy-vector --release -- --ignored --nocapture reachability
    /// ```
    #[test]
    #[ignore = "builds hundreds of graphs; run it when changing a reachability constant"]
    fn reachability_distribution_by_collection_size() {
        // Both axes, because the first cut of this measurement swept only
        // collection size at 16 dimensions and concluded the miss rate was
        // flat. It is not. Width drives it far harder than count does, and 384
        // is the realistic embedding width — the regime that matters is the one
        // a 16-dimensional fixture does not show.
        //
        // A build is a function of its records and its attempt (see
        // `insertion_order`), so the draws are the attempts over several
        // fixtures, and every point of every build is checked: the true
        // orphaned count beside the sampled score the threshold judges.
        // `KIMMY_REACH_SIZES` (`dim:count:fixtures:attempts,...`) runs a
        // chosen grid instead; `row,` lines are the raw data.
        let grid: Vec<(usize, usize, u64, usize)> = match std::env::var("KIMMY_REACH_SIZES") {
            Ok(spec) => spec
                .split(',')
                .map(|cell| {
                    let v: Vec<usize> = cell.split(':').map(|x| x.parse().unwrap()).collect();
                    (v[0], v[1], v[2] as u64, v[3])
                })
                .collect(),
            Err(_) => vec![
                (8, 50, 10, 20),
                (8, 100, 10, 20),
                (16, 200, 10, 20),
                (16, 400, 10, 30),
                (16, 500, 10, 20),
                (16, 4_000, 4, 5),
                (384, 500, 6, 10),
                (384, 1_000, 5, 8),
                (384, 2_000, 4, 5),
                (384, 4_000, 3, 4),
                (384, 10_000, 2, 3),
            ],
        };
        for (dim, count, fixtures, attempts) in grid {
            let mut orphaned = Vec::new();
            let mut cut_offs = Vec::new();
            let mut no_edges_in = Vec::new();
            let mut lost_wider = Vec::new();
            let mut missed = Vec::new();
            let mut unreachable = Vec::new();
            for fixture in 0..fixtures {
                let (engine, shadow, _dir) = setup_bulk(count, dim, fixture);
                let vectors = vectors_by_key(&engine, &shadow);
                for attempt in 0..attempts {
                    let started = std::time::Instant::now();
                    let (index, reach) =
                        HnswIndex::build_once(&engine, &shadow, Metric::Cosine, dim, attempt)
                            .unwrap();
                    let built = started.elapsed();
                    let lost = truly_orphaned(&index, &vectors);
                    // Of those, the ones the graph's structure cuts off, and
                    // the ones still missing at four times the effort: a
                    // point found there, or linked, is hard to find rather
                    // than lost.
                    let (no_edge_in, cut) = cut_off(&index);
                    // Lost although layer 0 links it in: what a repair of the
                    // structure, or an exact look at the cut-off points,
                    // would still leave.
                    let (none_in, outside) = cut_off_points(&index);
                    let linked_lost = (0..index.keys.len())
                        .filter(|&i| !none_in[i] && !outside[i])
                        .filter(|&i| !index.finds_itself(&vectors[&index.keys[i]], i))
                        .count();
                    let wider = (0..index.keys.len())
                        .filter(|&i| {
                            !index.finds_itself(&vectors[&index.keys[i]], i)
                                && !index.finds_itself_at(&vectors[&index.keys[i]], i, 3_200)
                        })
                        .count();
                    println!(
                        "row,{dim},{count},{fixture},{attempt},{lost},{},{},{},{},{cut},{wider},{no_edge_in},{linked_lost}",
                        reach.sampled,
                        reach.missed,
                        reach.unreachable,
                        built.as_millis()
                    );
                    cut_offs.push(cut);
                    no_edges_in.push(no_edge_in);
                    lost_wider.push(wider);
                    orphaned.push(lost);
                    missed.push(reach.missed);
                    unreachable.push(reach.unreachable);
                }
            }
            for v in [
                &mut orphaned,
                &mut cut_offs,
                &mut no_edges_in,
                &mut lost_wider,
                &mut missed,
                &mut unreachable,
            ] {
                v.sort_unstable();
            }
            let builds = orphaned.len();
            let median = |v: &Vec<usize>| v[v.len() / 2];
            let over = |v: &Vec<usize>, t: usize| v.iter().filter(|&&x| x >= t).count();
            println!(
                "dim={dim:<4} n={count:<6} builds={builds:<4} \
                 truly orphaned: median={} max={} ({:.2}%) builds with any={} | \
                 outside the entry's component: max={} | no edge in: max={} | \
                 lost at ef 3200: max={} | \
                 missed: median={:<3} max={:<3} | unreachable: median={:<3} max={:<3} \
                 >=1:{:<3} >=2:{:<3} >=3:{:<3} >=8:{}",
                median(&orphaned),
                orphaned.last().unwrap(),
                100.0 * *orphaned.last().unwrap() as f64 / count as f64,
                over(&orphaned, 1),
                cut_offs.last().unwrap(),
                no_edges_in.last().unwrap(),
                lost_wider.last().unwrap(),
                median(&missed),
                missed.last().unwrap(),
                median(&unreachable),
                unreachable.last().unwrap(),
                over(&unreachable, 1),
                over(&unreachable, 2),
                over(&unreachable, 3),
                over(&unreachable, 8),
            );
        }
    }

    /// The vectors that the thread counts are compared on, `i` of them being a query beyond the collection.
    #[derive(Clone, Copy, Debug)]
    enum Shape384 {
        /// Every coordinate by itself: the hardest there is for a graph.
        Uniform,
        /// 24 dimensions in 384, and a little noise: nearer what an embedding model writes.
        Latent,
        /// 40 tight clusters, far from each other: what leaves parts of a graph without a way to the others.
        Clustered,
    }

    impl Shape384 {
        const DIM: usize = 384;

        fn vectors(self, count: usize) -> Vec<Vec<f32>> {
            let of = |seed: u64| pseudo_random(seed, Self::DIM);
            let seed = |i: usize| (7 << 40) | (i as u64 + 1);
            let projection: Vec<Vec<f32>> =
                (0..Self::DIM).map(|row| pseudo_random(0xfeed_0000 + row as u64, 24)).collect();
            let centres: Vec<Vec<f32>> = (0..40).map(|c| of(0xce57_0000 + c)).collect();
            (0..count)
                .map(|i| match self {
                    Shape384::Uniform => of(seed(i)),
                    Shape384::Latent => {
                        let z = pseudo_random(seed(i), 24);
                        let noise = of(seed(i) ^ 0x5eed_5eed_5eed_5eed);
                        let row =
                            |row: &Vec<f32>| row.iter().zip(&z).map(|(p, x)| p * x).sum::<f32>();
                        projection.iter().zip(noise).map(|(r, e)| row(r) + 0.05 * e).collect()
                    }
                    Shape384::Clustered => {
                        let centre = &centres
                            [(seed(i).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 33) as usize % 40];
                        centre.iter().zip(of(seed(i))).map(|(c, e)| c + 0.2 * e).collect()
                    }
                })
                .collect()
        }
    }

    /// [`DistCosine`], for which a thread that inserts gives way after every 16 distances. Its insertion takes some hundred
    /// times that, so as many are under way at once as there are threads, on a machine with fewer processors too.
    #[derive(Default, Clone, Copy)]
    struct GivingWay;

    static GIVE_WAY: AtomicBool = AtomicBool::new(false);
    thread_local! {
        static DISTANCES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    impl hnsw_rs::anndists::dist::Distance<f32> for GivingWay {
        fn eval(&self, a: &[f32], b: &[f32]) -> f32 {
            if GIVE_WAY.load(Ordering::Relaxed) {
                let n = DISTANCES.with(|n| n.replace(n.get() + 1));
                if n % 16 == 0 {
                    std::thread::yield_now();
                }
            }
            DistCosine.eval(a, b)
        }
    }

    /// A graph of `vectors` by themselves, inserted as a build does, on `threads` threads, then linked. With it the edges that
    /// the linking added, the points it left cut off, and the time of the insertion.
    fn graph_of<D>(
        engine: &Engine,
        vectors: &[Vec<f32>],
        attempt: usize,
        threads: usize,
    ) -> (Hnsw<'static, f32, D>, usize, usize, std::time::Duration)
    where
        D: hnsw_rs::anndists::dist::Distance<f32> + Default + Send + Sync,
    {
        let mut order: Vec<usize> = (0..vectors.len()).collect();
        insertion_order(&mut order, attempt);
        let graph =
            Hnsw::new(MAX_CONNECTIONS, vectors.len(), MAX_LAYERS, EF_CONSTRUCTION, D::default());
        let started = std::time::Instant::now();
        insert(&graph, engine, &order, |src| vectors[src].as_slice(), threads).unwrap();
        let took = started.elapsed();
        let (linked, cut_off) = link_cut_off(&graph, engine).unwrap();
        (graph, linked, cut_off, took)
    }

    fn numbers(name: &str, default: &[usize]) -> Vec<usize> {
        match std::env::var(name) {
            Ok(list) => list.split(',').map(|n| n.parse().unwrap()).collect(),
            Err(_) => default.to_vec(),
        }
    }

    /// Whether more threads make a poorer graph: its recall of the 10 nearest at the effort of a search and at a quarter of
    /// it, every point asked for itself, and what the linking had to do. A row for each shape, size and number of threads.
    #[test]
    #[ignore = "a measurement: run it in release when the threads of a build change"]
    fn a_graph_by_the_threads_that_built_it() {
        let engine_dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&engine_dir.path().join("kimmy.redb")).unwrap();
        let draws = numbers("KIMMY_BUILD_DRAWS", &[5])[0];
        for count in numbers("KIMMY_BUILD_SIZES", &[500, 600, 1_000, 2_000, 4_000]) {
            for shape in [Shape384::Uniform, Shape384::Latent, Shape384::Clustered] {
                const QUERIES: usize = 200;
                let mut all = shape.vectors(count + QUERIES);
                let queries = all.split_off(count);
                let vectors = all;
                let nearest: Vec<HashSet<usize>> = queries
                    .iter()
                    .map(|q| {
                        let mut by: Vec<(f32, usize)> = vectors
                            .iter()
                            .enumerate()
                            .map(|(i, v)| (kimmy_core::similarity(q, v, Metric::Cosine), i))
                            .collect();
                        by.sort_by(|a, b| b.0.total_cmp(&a.0));
                        by.iter().take(10).map(|(_, i)| *i).collect()
                    })
                    .collect();
                for threads in numbers("KIMMY_BUILD_THREADS", &[1, 4, 8, 16, 32, 64]) {
                    let (mut at_200, mut at_50) = (Vec::new(), Vec::new());
                    let (mut lost, mut sampled, mut edges, mut cut) = (0, 0, 0, 0);
                    let mut took = Vec::new();
                    for draw in 0..draws {
                        let mut order: Vec<usize> = (0..count).collect();
                        insertion_order(&mut order, draw);
                        GIVE_WAY.store(threads > 1, Ordering::Relaxed);
                        let (graph, linked, cut_off, time) =
                            graph_of::<GivingWay>(&engine, &vectors, draw, threads);
                        GIVE_WAY.store(false, Ordering::Relaxed);
                        let recall = |ef: usize| {
                            let found: usize = queries
                                .iter()
                                .zip(&nearest)
                                .map(|(q, near)| {
                                    let found = graph.search(q, 20.max(ef / 10), ef);
                                    found
                                        .iter()
                                        .take(10)
                                        .filter(|n| near.contains(&order[n.d_id]))
                                        .count()
                                })
                                .sum();
                            found as f64 / (10 * QUERIES) as f64
                        };
                        at_200.push(recall(MIN_EF_SEARCH_WALK));
                        at_50.push(recall(50));
                        let itself = |id: usize| {
                            graph
                                .search(
                                    &vectors[order[id]],
                                    REACHABILITY_CONFIRM_K,
                                    REACHABILITY_CONFIRM_EF,
                                )
                                .iter()
                                .any(|n| n.d_id == id)
                        };
                        let missing: Vec<usize> = (0..count).filter(|id| !itself(*id)).collect();
                        lost += missing.len();
                        let stride = count / REACHABILITY_SAMPLE;
                        sampled = sampled.max(
                            missing
                                .iter()
                                .filter(|id| {
                                    **id % stride == 0 && **id / stride < REACHABILITY_SAMPLE
                                })
                                .count(),
                        );
                        edges += linked;
                        cut += cut_off;
                        took.push(time.as_millis());
                    }
                    let of = |v: &[f64]| {
                        let min = v.iter().copied().fold(1.0, f64::min);
                        format!("{:.4} (min {min:.4})", v.iter().sum::<f64>() / v.len() as f64)
                    };
                    println!(
                        "{shape:?} n={count} threads={threads} draws={draws}: recall {} at ef 50 {} | not found by itself \
                         {lost}, most sampled {sampled} | linked {edges}, left cut off {cut} | ms {took:?}",
                        of(&at_200),
                        of(&at_50),
                    );
                }
            }
        }
    }

    #[test]
    fn a_larger_node_builds_on_more_of_its_processors() {
        // Up to 8 processors what it was: all but one, and at most 4.
        let of = [
            (1, 1),
            (2, 1),
            (3, 2),
            (4, 3),
            (5, 4),
            (8, 4),
            (9, 4),
            (10, 5),
            (16, 8),
            (64, 32),
            (192, 96),
        ];
        for (processors, expected) in of {
            assert_eq!(threads(processors), expected, "of {processors}");
        }
        let here = threads(std::thread::available_parallelism().unwrap().get());
        assert_eq!(build_threads(PARALLEL_BUILD_MIN_VECTORS), here);
        assert_eq!(build_threads(PARALLEL_BUILD_MIN_VECTORS - 1), 1);
    }

    /// A graph is as good from many threads as from one, with as many insertions under way as there can be at this size, in a
    /// collection of the size where the threads begin. The full comparison is `a_graph_by_the_threads_that_built_it`.
    #[test]
    fn a_small_graph_from_many_threads_finds_what_one_from_a_single_thread_finds() {
        let engine_dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&engine_dir.path().join("kimmy.redb")).unwrap();
        const COUNT: usize = 600;
        const QUERIES: usize = 50;
        for clusters in [0, 12] {
            let centre =
                |i: usize| pseudo_random(0xce57_0000 + (i * 31 % clusters.max(1)) as u64, 64);
            let vector = |i: usize| -> Vec<f32> {
                let own = pseudo_random(i as u64 + 1, 64);
                match clusters {
                    0 => own,
                    _ => centre(i).iter().zip(own).map(|(c, e)| c + 0.2 * e).collect(),
                }
            };
            let vectors: Vec<Vec<f32>> = (0..COUNT).map(vector).collect();
            let queries: Vec<Vec<f32>> = (COUNT..COUNT + QUERIES).map(vector).collect();
            let found = |threads: usize| {
                GIVE_WAY.store(threads > 1, Ordering::Relaxed);
                let (graph, _, cut_off, _) = graph_of::<GivingWay>(&engine, &vectors, 0, threads);
                GIVE_WAY.store(false, Ordering::Relaxed);
                assert_eq!(cut_off, 0, "{threads} threads, {clusters} clusters");
                let mut order: Vec<usize> = (0..COUNT).collect();
                insertion_order(&mut order, 0);
                for (id, &src) in order.iter().enumerate() {
                    let near = graph.search(
                        &vectors[src],
                        REACHABILITY_CONFIRM_K,
                        REACHABILITY_CONFIRM_EF,
                    );
                    assert!(near.iter().any(|n| n.d_id == id), "{threads} threads lost {id}");
                }
                let hits: usize = queries
                    .iter()
                    .map(|query| {
                        let mut exact: Vec<usize> = (0..COUNT).collect();
                        let score = |i: &usize| {
                            kimmy_core::similarity(query, &vectors[order[*i]], Metric::Cosine)
                        };
                        exact.sort_by(|a, b| score(b).total_cmp(&score(a)));
                        let near = graph.search(query, 10, 50);
                        near.iter().filter(|n| exact[..10].contains(&n.d_id)).count()
                    })
                    .sum();
                hits as f64 / (10 * QUERIES) as f64
            };
            let (one, many) = (found(1), found(64));
            assert!(many >= one - 0.02 && many > 0.95, "{clusters} clusters: {many} after {one}");
        }
    }

    thread_local! {
        /// What the next distance that this thread asks for waits for.
        static HELD: std::cell::RefCell<Option<std::sync::mpsc::Receiver<()>>> =
            const { std::cell::RefCell::new(None) };
    }

    #[derive(Default, Clone, Copy)]
    struct Holding;

    impl hnsw_rs::anndists::dist::Distance<f32> for Holding {
        fn eval(&self, a: &[f32], b: &[f32]) -> f32 {
            if let Some(release) = HELD.with(|held| held.borrow_mut().take()) {
                release.recv().unwrap();
            }
            DistL2.eval(a, b)
        }
    }

    /// Two points come to a new top layer at the same time, and the one placed there second is ready first: every search starts
    /// from it. The other one, far from all the rest, has lost every edge into it by the end. It has to be linked like any other
    /// point, although it is the first one of its layer (ADR-316).
    #[test]
    fn a_top_point_that_no_search_starts_from_is_linked_like_any_other() {
        let new = |n: usize| Hnsw::<f32, Holding>::new(4, n, MAX_LAYERS, 8, Holding {});
        // The library draws the levels in one order for every graph: find two that are the first on a top layer, with 60 points
        // after them that stay below it.
        let levels = new(1_000);
        (0..1_000).for_each(|id| levels.insert((&[id as f32, 0.0], id)));
        let mut level = vec![0; 1_000];
        for point in levels.get_point_indexation() {
            level[point.get_origin_id()] = point.get_point_id().0;
        }
        let (first, second) = (10..900)
            .find_map(|first| {
                let below = level[..first].iter().all(|&l| l < level[first]);
                let second = (first + 1..900).find(|&at| level[at] >= level[first])?;
                let alone = level[second + 1..second + 60].iter().all(|&l| l <= level[first]);
                (below && alone && level[second] == level[first]).then_some((first, second))
            })
            .expect("the levels hold such a pair");

        let vector = |id: usize| match id {
            _ if id == first => vec![1_000.0, 1_000.0],
            _ => pseudo_random(id as u64 + 1, 2),
        };
        let count = second + 60;
        let graph = new(count);
        (0..first).for_each(|id| graph.insert((&vector(id), id)));
        let (release, held) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                HELD.with(|at| *at.borrow_mut() = Some(held));
                graph.insert((&vector(first), first));
            });
            // It is in its layer before it asks for the first distance.
            while graph.get_nb_point() == first {
                std::thread::yield_now();
            }
            (first + 1..=second).for_each(|id| graph.insert((&vector(id), id)));
            release.send(()).unwrap();
        });
        (second + 1..count).for_each(|id| graph.insert((&vector(id), id)));

        let found = || graph.search(&vector(first), 32, 800).iter().any(|n| n.d_id == first);
        assert_eq!(graph.get_entry_point_id(), Some(second), "premise: the searches start there");
        assert!(!found(), "premise: it has lost every edge into it");
        assert!(Layer0::read(&graph).cut_off().contains(&first));
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        assert_eq!(link_cut_off(&graph, &engine).unwrap().1, 0);
        assert!(found());
    }

    /// How long a build takes by its threads, in turns, and beside it what the machine itself gives so many threads: as many
    /// graphs at once, one thread each, which share nothing.
    #[test]
    #[ignore = "a measurement: run it in release when the threads of a build change"]
    fn the_time_of_a_build_by_its_threads() {
        let engine_dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&engine_dir.path().join("kimmy.redb")).unwrap();
        let count = numbers("KIMMY_BUILD_SIZES", &[10_000])[0];
        let own = numbers("KIMMY_BUILD_OWN", &[2_000])[0];
        let turns = numbers("KIMMY_BUILD_DRAWS", &[5])[0];
        let threads = numbers("KIMMY_BUILD_THREADS", &[1, 4, 8]);
        for shape in [Shape384::Uniform, Shape384::Latent] {
            let vectors = shape.vectors(count);
            let mut together = vec![Vec::new(); threads.len()];
            let mut apart = vec![Vec::new(); threads.len()];
            for turn in 0..turns {
                for at in 0..threads.len() {
                    let at = if turn % 2 == 0 { at } else { threads.len() - 1 - at };
                    let (_, _, _, took) = graph_of::<DistCosine>(&engine, &vectors, 0, threads[at]);
                    together[at].push((count as f64 / took.as_secs_f64()).round());
                    let started = std::time::Instant::now();
                    std::thread::scope(|scope| {
                        for _ in 0..threads[at] {
                            scope.spawn(|| graph_of::<DistCosine>(&engine, &vectors[..own], 0, 1));
                        }
                    });
                    let took = started.elapsed().as_secs_f64();
                    apart[at].push(((own * threads[at]) as f64 / took).round());
                }
            }
            for (at, threads) in threads.iter().enumerate() {
                println!(
                    "{shape:?} threads={threads}: one graph of {count}: {:?} vectors/s | {threads} graphs of {own}: {:?} vectors/s",
                    together[at], apart[at]
                );
            }
        }
    }

    /// What the threshold actually has to separate.
    ///
    /// The distribution above says what a healthy build scores. It says
    /// nothing about what a *bad* one scores, and a threshold is a statement
    /// about the gap between the two — so assuming the bad side from a
    /// binomial argument would be picking a number without knowing the shape
    /// of what it bounds, one more time.
    ///
    /// So this builds many graphs at the size where the catastrophic failure
    /// is known to occur (~1 in 250 at 400 vectors), checks **every** point
    /// rather than a sample to get the true orphaned fraction, and prints the
    /// sampled score beside it. The two columns are what the threshold sits
    /// between.
    ///
    /// ```bash
    /// cargo test -p kimmy-vector --release -- --ignored --nocapture separates
    /// ```
    #[test]
    #[ignore = "builds ~600 graphs; run it when changing a reachability constant"]
    fn the_threshold_separates_catastrophic_builds_from_healthy_ones() {
        const COUNT: usize = 400;
        const DIM: usize = 16;
        const BUILDS: usize = 600;

        let (engine, shadow, _dir) = setup(COUNT, DIM);
        let vectors = vectors_by_key(&engine, &shadow);

        let mut healthy = Vec::new();
        let mut bad = Vec::new();
        for attempt in 0..BUILDS {
            let (index, reach) =
                HnswIndex::build_once(&engine, &shadow, Metric::Cosine, DIM, attempt).unwrap();
            // Every point, not a sample: this is the ground truth the sampled
            // score is being judged against.
            let truly = truly_orphaned(&index, &vectors);
            let fraction = truly as f64 / index.keys.len() as f64;
            if fraction >= 0.05 { &mut bad } else { &mut healthy }
                .push((fraction, reach.unreachable));
        }

        let summarize = |label: &str, v: &mut Vec<(f64, usize)>| {
            if v.is_empty() {
                println!("{label:<12} none observed in {BUILDS} builds");
                return;
            }
            v.sort_by_key(|a| a.1);
            let scores: Vec<usize> = v.iter().map(|(_, s)| *s).collect();
            println!(
                "{label:<12} builds={:<4} true orphaned {:.1}%-{:.1}%  \
                 sampled score: min={} median={} max={}",
                v.len(),
                v.first().unwrap().0 * 100.0,
                v.iter().map(|(f, _)| *f).fold(0.0, f64::max) * 100.0,
                scores.first().unwrap(),
                scores[scores.len() / 2],
                scores.last().unwrap(),
            );
        };
        summarize("healthy", &mut healthy);
        summarize("catastrophic", &mut bad);
    }

    /// The measurement that justifies using an approximate index at all.
    ///
    /// Recall is the fraction of the true top-k that HNSW also returns. A
    /// well-built graph should be near-perfect at this scale; a low number
    /// would mean the index is silently losing results.
    ///
    /// # This test was right, and it caught a real defect
    ///
    /// It failed CI once at **0.865**, and the tempting reading was that a
    /// randomised structure makes a hard threshold flaky. It is worth recording
    /// that the tempting reading was wrong. Measured over 1,500 builds the
    /// distribution was **bimodal** — median 0.995, and about one build in 250
    /// collapsing to 0.55 — and in those builds a tenth to a quarter of the
    /// collection could not retrieve *itself*. The test was reporting data loss,
    /// not noise.
    ///
    /// Averaging several graphs to quiet it down would have been exactly the
    /// wrong move: it hides a data-loss bug behind a statistic, and — because a
    /// mean of three draws three chances at a bad one — it fails *more* often,
    /// not less.
    ///
    /// [`HnswIndex::build`] now verifies a finished graph can find its own data
    /// and rebuilds one that cannot, so a single graph is a stable measurement
    /// again: over 2,500 builds with that check in place, the minimum was
    /// **0.96** and nothing fell below 0.95. The bar stays where it was.
    #[test]
    fn recall_against_exact_search_is_high() {
        const COUNT: usize = 400;
        const DIM: usize = 16;
        const K: usize = 10;
        const QUERIES: usize = 20;

        let (engine, shadow, _dir) = setup(COUNT, DIM);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: K, metric: Metric::Cosine, per_document: 1 };

        let mut total_recall = 0.0;
        for q in 0..QUERIES {
            let query = pseudo_random(10_000 + q as u64, DIM);

            let exact = crate::search::vector_search(&engine, &shadow, &query, &options, None)
                .unwrap()
                .into_iter()
                .map(|h| h.id.to_string())
                .collect::<HashSet<_>>();
            let approx = index
                .search(&engine, &shadow, &query, &options, None)
                .unwrap()
                .into_iter()
                .map(|h| h.id.to_string())
                .collect::<HashSet<_>>();

            total_recall += exact.intersection(&approx).count() as f64 / exact.len() as f64;
        }

        let recall = total_recall / QUERIES as f64;
        assert!(
            recall >= 0.90,
            "recall {recall:.3} is too low; the index is losing results a scan would find"
        );
    }

    #[test]
    fn recall_holds_at_a_realistic_embedding_width() {
        // The test above measures recall at 16 dimensions. Approximate search
        // gets *harder* as width grows — distances concentrate, and a greedy
        // graph walk has less signal to follow — so 16 is the flattering case
        // and no evidence about the widths anyone actually deploys.
        //
        // This matters more since `MIN_VECTORS_FOR_INDEX` dropped to 500: the
        // graph now serves collections that previously took the exact path, so
        // the recall claim covers more traffic than it used to.
        //
        // 384 is `all-MiniLM-L6-v2`, the narrowest width in common use.
        // Exactly at `MIN_VECTORS_FOR_INDEX`, so this is the boundary case:
        // the smallest collection the graph is now trusted to serve.
        const COUNT: usize = 500;
        const DIM: usize = 384;
        const K: usize = 10;

        let (engine, shadow, _dir) = setup(COUNT, DIM);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: K, metric: Metric::Cosine, per_document: 1 };

        let mut total_recall = 0.0;
        const QUERIES: usize = 10;
        for q in 0..QUERIES {
            let query = pseudo_random(20_000 + q as u64, DIM);

            let exact = crate::search::vector_search(&engine, &shadow, &query, &options, None)
                .unwrap()
                .into_iter()
                .map(|h| h.id.to_string())
                .collect::<HashSet<_>>();
            let approx = index
                .search(&engine, &shadow, &query, &options, None)
                .unwrap()
                .into_iter()
                .map(|h| h.id.to_string())
                .collect::<HashSet<_>>();

            total_recall += exact.intersection(&approx).count() as f64 / exact.len() as f64;
        }

        let recall = total_recall / QUERIES as f64;
        assert!(
            recall >= 0.90,
            "recall {recall:.3} at {DIM} dimensions is too low; the threshold that routes \
             collections to this index assumes the graph finds what a scan would"
        );
    }

    #[test]
    fn the_top_result_matches_exact_search() {
        // Recall can be high while the *ranking* is wrong; this checks the
        // nearest neighbour specifically.
        //
        // Nine of ten, not ten of ten — and the tolerance is principled, not a
        // shrug. Scores are recomputed from the stored vectors and sorted
        // (`scores_match_the_exact_path_exactly` pins that), so a disagreement
        // here can only mean the true nearest neighbour was not among the
        // graph's candidates — a recall miss, the bounded loss this index is
        // documented to trade. Graph construction is not deterministic: levels
        // are drawn from an RNG and insertion parallelism varies with core
        // count, which is how this failed on a two-core CI runner while
        // passing forty consecutive local runs. A *ranking* bug cannot hide in
        // the tolerance: with exact scores, misordering would break most
        // queries, not one. The 9/10 bar matches the ≥ 0.90 recall test above.
        let (engine, shadow, _dir) = setup(200, 16);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 16).unwrap();
        let options = SearchOptions { k: 5, metric: Metric::Cosine, per_document: 1 };

        let mut agreed = 0;
        for q in 0..10u64 {
            let query = pseudo_random(50_000 + q, 16);
            let exact =
                crate::search::vector_search(&engine, &shadow, &query, &options, None).unwrap();
            let approx = index.search(&engine, &shadow, &query, &options, None).unwrap();
            if approx[0].id == exact[0].id {
                agreed += 1;
            }
        }
        assert!(
            agreed >= 9,
            "only {agreed}/10 nearest neighbours agreed with the exact scan; one miss is a \
             recall roll, this is a ranking bug"
        );
    }

    #[test]
    fn scores_match_the_exact_path_exactly() {
        // Scores are recomputed rather than derived from graph distances, so
        // they must be byte-identical to what a scan reports.
        //
        // Compared **per document**, not per rank. This test used to assert
        // `approx[0].score == exact[0].score`, which holds only while the
        // approximate search happens to return the same top-1 as the scan —
        // and it is an approximate index over a graph built from a randomised
        // layer assignment (see `build`), so it does not always. When it did
        // not, this test failed with two unequal floats and the appearance of
        // a scoring bug, where the actual event was a recall roll that
        // `recall_against_exact_search_is_high` explicitly tolerates one of in
        // ten. It blocked a release that way.
        //
        // Per-document is also the stronger claim: it checks every result the
        // index returned rather than only the first, and it is what the
        // sentence above actually says.
        let (engine, shadow, _dir) = setup(50, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        let options = SearchOptions { k: 3, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(999, 8);

        let exact = crate::search::vector_search(&engine, &shadow, &query, &options, None).unwrap();
        let approx = index.search(&engine, &shadow, &query, &options, None).unwrap();

        assert!(!approx.is_empty(), "the index returned nothing to compare");
        let mut compared = 0;
        for hit in &approx {
            // A document the scan did not return at this `k` is a recall miss,
            // which is not what this test is about. Skipping it is not a hole:
            // the assertion below requires at least one comparison, and recall
            // itself is covered by its own tests.
            let Some(scanned) = exact.iter().find(|e| e.id == hit.id) else { continue };
            assert_eq!(
                hit.score, scanned.score,
                "document {} scored {} through the index and {} through the scan; scores are \
                 recomputed from the stored vector on both paths, so they must agree bit for bit",
                hit.id, hit.score, scanned.score
            );
            compared += 1;
        }
        assert!(
            compared > 0,
            "no document was returned by both paths, so nothing was actually compared — that is a \
             total recall failure rather than the scoring question this test asks"
        );
    }

    #[test]
    fn a_filter_restricts_the_results() {
        // Half of the documents are allowed, not two of them. The graph's
        // construction is randomised, and a point it leaves hard to reach is
        // a recall roll — the one-in-ten `recall_against_exact_search_is_high`
        // explicitly tolerates, and the roll `a_score_through_the_index…`
        // once blocked a release on. Allowing two ids out of a hundred made
        // this test a bet that neither was that point, and it lost on CI.
        // With fifty allowed, an empty result would need every one of them
        // unreachable, which is a broken graph rather than a roll. What the
        // test asserts is unchanged: nothing outside the filter comes back,
        // and the filter does not come back empty.
        let (engine, shadow, _dir) = setup(100, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        let options = SearchOptions { k: 5, metric: Metric::Cosine, per_document: 1 };

        let allowed: HashSet<DocId> = (0..100).filter(|i| i % 2 == 0).map(DocId::Int64).collect();
        let hits =
            index.search(&engine, &shadow, &pseudo_random(1, 8), &options, Some(&allowed)).unwrap();

        assert!(!hits.is_empty(), "the filter should not exclude everything");
        assert!(hits.len() <= options.k, "no more than k: {}", hits.len());
        for hit in &hits {
            assert!(allowed.contains(&hit.id), "{:?} was filtered out", hit.id);
        }
    }

    /// The admitted documents spread evenly over `setup_bulk`'s `count`, and
    /// how many filtered searches of `k` of them come back short, with how many
    /// gave way to the keyed join.
    fn filtered_rows(
        index: &HnswIndex,
        engine: &Engine,
        shadow: &CollectionMeta,
        count: usize,
        dim: usize,
        admitted: usize,
        queries: u64,
    ) -> (usize, usize, usize, f64) {
        let step = count / admitted;
        let allowed: HashSet<DocId> =
            (0..admitted).map(|i| DocId::Int64((i * step) as i64)).collect();
        let ids: Vec<DocId> = allowed.iter().cloned().collect();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let fallbacks = KEYED_FALLBACKS.with(|n| n.get());
        let retries = FILTERED_RETRIES.with(|n| n.get());
        let (mut short, mut recall) = (0, 0.0);
        for q in 0..queries {
            let query = pseudo_random(90_000 + q, dim);
            let hits = index.search(engine, shadow, &query, &options, Some(&allowed)).unwrap();
            assert!(hits.iter().all(|h| allowed.contains(&h.id)), "a hit outside the filter");
            if hits.len() < options.k {
                short += 1;
            }
            let exact: HashSet<DocId> =
                crate::search::vector_search_among(engine, shadow, &query, &options, &ids)
                    .unwrap()
                    .into_iter()
                    .map(|h| h.id)
                    .collect();
            recall +=
                hits.iter().filter(|h| exact.contains(&h.id)).count() as f64 / exact.len() as f64;
        }
        (
            short,
            FILTERED_RETRIES.with(|n| n.get()) - retries,
            KEYED_FALLBACKS.with(|n| n.get()) - fallbacks,
            recall / queries as f64,
        )
    }

    /// A filtered search returns `k` hits when `k` documents are admitted, at
    /// low selectivity too, and the graph answers it (ADR-241). At a fixed
    /// width of 320 candidates a filter admitting 1% of a collection expects
    /// three admitted among them, and returned four hits of ten at 100,000
    /// documents; the precondition shows this fixture is short the same way.
    #[test]
    fn a_filtered_search_returns_k_at_low_selectivity() {
        const COUNT: usize = 5_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };

        let allowed: HashSet<DocId> = (0..50).map(|i| DocId::Int64(i * 100)).collect();
        let fixed = index
            .walk(&engine, &shadow, &pseudo_random(90_000, DIM), &options, Some(&allowed), 320, 320)
            .unwrap()
            .hits;
        assert!(fixed.len() < 10, "the precondition: a fixed walk is short here ({})", fixed.len());

        for (percent, admitted) in [(1, 50), (2, 100), (3, 150)] {
            let (short, retries, fallbacks, recall) =
                filtered_rows(&index, &engine, &shadow, COUNT, DIM, admitted, 10);
            assert_eq!(short, 0, "{percent}% admitted: searches that came back short");
            assert_eq!(retries, 0, "{percent}% admitted: the first walk should be wide enough");
            assert_eq!(fallbacks, 0, "{percent}% admitted: the graph should answer it");
            assert!(recall >= 0.9, "{percent}% admitted: recall {recall:.3}");
        }
    }

    /// A filtered walk that is short at its widest gives way to the keyed
    /// join, which is exact, so the search is never short while `k`
    /// documents are admitted. A cap no wider than the unadapted walk makes
    /// the fallback reachable on a collection small enough to build.
    #[test]
    fn a_filtered_walk_short_at_its_widest_reads_the_admitted_documents() {
        const COUNT: usize = 5_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let allowed: HashSet<DocId> = (0..50).map(|i| DocId::Int64(i * 100)).collect();
        let ids: Vec<DocId> = allowed.iter().cloned().collect();
        let query = pseudo_random(90_000, DIM);
        let before = KEYED_FALLBACKS.with(|n| n.get());
        let hits = index
            .search_with(&engine, &shadow, &query, &options, Some(&allowed), 0, 0, None)
            .unwrap();
        assert_eq!(KEYED_FALLBACKS.with(|n| n.get()) - before, 1, "the keyed join answered");
        let exact =
            crate::search::vector_search_among(&engine, &shadow, &query, &options, &ids).unwrap();
        let ids_of = |hits: &[Hit]| hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids_of(&hits), ids_of(&exact), "exactly the keyed join's answer");
        assert_eq!(hits.len(), 10);
    }

    /// A first walk that comes back with some admitted hits but fewer than
    /// `k` is retried, widened by the share of its own candidates the filter
    /// admitted, and the retry answers with `k`: the search never answers
    /// short, and does not give way to the keyed join when a wider walk is
    /// enough. The first walk is held to the unadapted 320 candidates, and the
    /// admitted set is chosen so that it holds between half of `k` and `k − 1`
    /// admitted hits, which accepting a walk of half the hits wanted would
    /// pass.
    #[test]
    fn a_first_walk_short_of_k_is_retried_wider_and_answers_k() {
        const COUNT: usize = 5_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(90_000, DIM);
        // The first admitted set, spread evenly, whose 320-candidate walk holds
        // 5 to 9 admitted hits: the same one on every run.
        let (allowed, short) = (60..=200)
            .step_by(5)
            .find_map(|admitted: usize| {
                let step = COUNT / admitted;
                let allowed: HashSet<DocId> =
                    (0..admitted).map(|i| DocId::Int64((i * step) as i64)).collect();
                let hits = index
                    .walk(&engine, &shadow, &query, &options, Some(&allowed), 320, 320)
                    .unwrap()
                    .hits
                    .len();
                (5..10).contains(&hits).then_some((allowed, hits))
            })
            .expect("no admitted set leaves the first walk between half of k and k - 1");
        let (retries, fallbacks) =
            (FILTERED_RETRIES.with(|n| n.get()), KEYED_FALLBACKS.with(|n| n.get()));
        let hits = index
            .search_with(&engine, &shadow, &query, &options, Some(&allowed), 320, 8_000, None)
            .unwrap();
        assert_eq!(hits.len(), 10, "a first walk of {short} hits was answered short");
        assert!(hits.iter().all(|h| allowed.contains(&h.id)));
        assert_eq!(FILTERED_RETRIES.with(|n| n.get()) - retries, 1, "the short walk was retried");
        assert_eq!(KEYED_FALLBACKS.with(|n| n.get()) - fallbacks, 0, "the retry should answer it");
    }

    /// A first walk that admits a few candidates, fewer than `k`, is retried
    /// at the width its own admitted share asks for, not at four times the
    /// first (ADR-241). The filter admits the 3 nearest documents and every
    /// one from the 1,400th on: a 320-candidate walk sees 3 admitted, four
    /// times it (1,280) still 3, and the observed share's width
    /// (2 × 10 × 320 / 3 = 2,134) reaches the rest, so the retry answers and
    /// the keyed join is not needed.
    #[test]
    fn a_retry_is_widened_by_a_nonzero_observed_share() {
        const COUNT: usize = 5_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(90_000, DIM);
        let ranked: Vec<DocId> = crate::search::vector_search(
            &engine,
            &shadow,
            &query,
            &SearchOptions { k: COUNT, ..options },
            None,
        )
        .unwrap()
        .into_iter()
        .map(|h| h.id)
        .collect();
        let mut allowed: HashSet<DocId> = ranked[..3].iter().cloned().collect();
        allowed.extend(ranked[1_400..].iter().cloned());
        let walked =
            index.walk(&engine, &shadow, &query, &options, Some(&allowed), 320, 320).unwrap();
        assert!((1..10).contains(&walked.admitted), "the precondition: {}", walked.admitted);
        let (retries, fallbacks) =
            (FILTERED_RETRIES.with(|n| n.get()), KEYED_FALLBACKS.with(|n| n.get()));
        let hits = index.search(&engine, &shadow, &query, &options, Some(&allowed)).unwrap();
        assert_eq!(hits.len(), 10);
        assert_eq!(FILTERED_RETRIES.with(|n| n.get()) - retries, 1, "one retry");
        assert_eq!(
            KEYED_FALLBACKS.with(|n| n.get()) - fallbacks,
            0,
            "the retry at the observed share answered"
        );
    }

    /// A filter that tracks the vectors, admitting most of the collection but
    /// none of the query's neighbourhood, finds no admitted candidate in its
    /// first walk; the retry is widened by what that walk saw (none admitted,
    /// so the whole cap), not by four times the first, which would stay
    /// inside the excluded neighbourhood and leave the search to the keyed
    /// join over every admitted document.
    #[test]
    fn a_retry_is_widened_by_what_the_first_walk_saw() {
        const COUNT: usize = 5_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(90_000, DIM);
        // Every document but the 2,000 nearest the query: 60% admitted, so
        // the first walk is the floor's 320, and four times it, 1,280, is
        // still inside the excluded neighbourhood.
        let nearest: HashSet<DocId> = crate::search::vector_search(
            &engine,
            &shadow,
            &query,
            &SearchOptions { k: 2_000, ..options },
            None,
        )
        .unwrap()
        .into_iter()
        .map(|h| h.id)
        .collect();
        let allowed: HashSet<DocId> =
            (0..COUNT as i64).map(DocId::Int64).filter(|id| !nearest.contains(id)).collect();
        let walked =
            index.walk(&engine, &shadow, &query, &options, Some(&allowed), 1_280, 1_280).unwrap();
        assert_eq!(
            walked.admitted, 0,
            "the precondition: four times the floor finds none admitted"
        );
        let (retries, fallbacks) =
            (FILTERED_RETRIES.with(|n| n.get()), KEYED_FALLBACKS.with(|n| n.get()));
        let hits = index.search(&engine, &shadow, &query, &options, Some(&allowed)).unwrap();
        assert_eq!(hits.len(), 10);
        assert!(hits.iter().all(|h| allowed.contains(&h.id)));
        assert_eq!(FILTERED_RETRIES.with(|n| n.get()) - retries, 1);
        assert_eq!(
            KEYED_FALLBACKS.with(|n| n.get()) - fallbacks,
            0,
            "the retry should have answered, not the keyed join"
        );
    }

    /// The exact scan a search of a collection whose graph is being built
    /// is answered by stops at a passed deadline, having read no more than
    /// the rows between two looks at it rather than the whole collection, and
    /// answers exactly without one (ADR-245).
    #[test]
    fn an_exact_scan_stops_at_its_deadline() {
        const COUNT: usize = 2_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(90_000, DIM);
        let passed = std::time::Instant::now();
        crate::search::SCAN_ROWS.with(|n| n.set(0));
        assert!(matches!(
            crate::search::vector_search_until(
                &engine,
                &shadow,
                &query,
                &options,
                None,
                Some(passed)
            ),
            Err(VectorError::DeadlineExceeded)
        ));
        let read = crate::search::SCAN_ROWS.with(|n| n.get());
        assert!(read <= 256, "{read} of {COUNT} rows read past a passed deadline");
        let later = std::time::Instant::now() + std::time::Duration::from_secs(600);
        let ids = |hits: Vec<Hit>| hits.into_iter().map(|h| h.id).collect::<Vec<_>>();
        assert_eq!(
            ids(crate::search::vector_search_until(
                &engine,
                &shadow,
                &query,
                &options,
                None,
                Some(later)
            )
            .unwrap()),
            ids(crate::search::vector_search(&engine, &shadow, &query, &options, None).unwrap())
        );
    }

    /// The keyed join a filtered search gives way to stops at the request's
    /// deadline with [`VectorError::DeadlineExceeded`]: its cost is the
    /// admitted set, and a filter that tracks the vectors reaches it at any
    /// selectivity.
    #[test]
    fn the_keyed_join_stops_at_its_deadline() {
        const COUNT: usize = 2_000;
        const DIM: usize = 8;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: 10, metric: Metric::Cosine, per_document: 1 };
        let allowed: HashSet<DocId> = (0..COUNT as i64).map(DocId::Int64).collect();
        let ids: Vec<DocId> = allowed.iter().cloned().collect();
        let query = pseudo_random(90_000, DIM);
        let passed = std::time::Instant::now();
        assert!(matches!(
            crate::search::vector_search_among_until(
                &engine,
                &shadow,
                &query,
                &options,
                &ids,
                Some(passed)
            ),
            Err(VectorError::DeadlineExceeded)
        ));
        // Through the graph search, a filter that tracks the vectors: it
        // admits every document but the 400 nearest the query, so a walk of
        // the floor's 320 candidates finds none admitted, and at a cap no
        // wider the search gives way to the join, which the passed deadline
        // ends.
        let nearest: HashSet<DocId> = crate::search::vector_search(
            &engine,
            &shadow,
            &query,
            &SearchOptions { k: 400, ..options },
            None,
        )
        .unwrap()
        .into_iter()
        .map(|h| h.id)
        .collect();
        let far: HashSet<DocId> = allowed.difference(&nearest).cloned().collect();
        let walked = index.walk(&engine, &shadow, &query, &options, Some(&far), 320, 320).unwrap();
        assert_eq!(walked.admitted, 0, "the precondition: the walk finds none admitted");
        let late =
            index.search_with(&engine, &shadow, &query, &options, Some(&far), 0, 0, Some(passed));
        assert!(matches!(late, Err(VectorError::DeadlineExceeded)), "{:?}", late.map(|h| h.len()));
        // With no deadline, the same search is the join's exact answer.
        let exact: Vec<DocId> = far.iter().cloned().collect();
        let answer = index.search_with(&engine, &shadow, &query, &options, Some(&far), 0, 0, None);
        let want =
            crate::search::vector_search_among(&engine, &shadow, &query, &options, &exact).unwrap();
        let ids_of = |hits: &[Hit]| hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids_of(&answer.unwrap()), ids_of(&want));
    }

    /// [`a_filtered_search_returns_k_at_low_selectivity`] at the size the
    /// defect was measured at: 1%, 2% and 3% of 100,000 documents admitted.
    /// 16 dimensions, so that the build is a minute in release rather than
    /// ten; the selectivity, not the width, is what decides whether a fixed
    /// walk comes back short.
    ///
    /// ```bash
    /// cargo test -p kimmy-vector --release --lib -- --ignored --exact \
    ///     index::tests::a_filtered_search_returns_k_at_100k_documents
    /// ```
    #[test]
    #[ignore = "a 100,000-vector build; CI runs this in release"]
    fn a_filtered_search_returns_k_at_100k_documents() {
        const COUNT: usize = 100_000;
        const DIM: usize = 16;
        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        for (percent, admitted) in [(1, 1_000), (2, 2_000), (3, 3_000)] {
            let (short, retries, fallbacks, recall) =
                filtered_rows(&index, &engine, &shadow, COUNT, DIM, admitted, 20);
            println!(
                "{percent}% admitted ({admitted} of {COUNT}): short {short}/20, retried \
                 {retries}, keyed fallbacks {fallbacks}, recall {recall:.3}"
            );
            assert_eq!(short, 0, "{percent}% admitted: searches that came back short");
            assert_eq!(fallbacks, 0, "{percent}% admitted: the graph should answer it");
        }
    }

    #[test]
    fn growth_past_capacity_is_reported() {
        // Capacity is fixed at construction, so exceeding it must be visible
        // rather than silently dropping inserts.
        let (engine, shadow, _dir) = setup(20, 8);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 8).unwrap();
        assert!(!index.needs_rebuild(21), "a small change should not force a rebuild");
        assert!(index.needs_rebuild(10_000));
    }

    #[test]
    fn supported_metrics_build_and_search() {
        let (engine, shadow, _dir) = setup(40, 8);
        for metric in [Metric::Cosine, Metric::Euclidean] {
            assert!(HnswIndex::supports(metric));
            let index = HnswIndex::build(&engine, &shadow, metric, 8).unwrap();
            let options = SearchOptions { k: 3, metric, per_document: 1 };
            let hits =
                index.search(&engine, &shadow, &pseudo_random(5, 8), &options, None).unwrap();
            assert!(!hits.is_empty(), "{metric:?} returned nothing");
        }
    }

    #[test]
    fn dot_is_refused_rather_than_panicking() {
        // anndists::DistDot asserts `1 - dot >= 0`, which only holds for
        // unit-length vectors. Real embeddings routinely exceed that, and the
        // assert aborts the process rather than returning an error.
        assert!(!HnswIndex::supports(Metric::Dot));

        let (engine, shadow, _dir) = setup(20, 8);
        assert!(
            HnswIndex::build(&engine, &shadow, Metric::Dot, 8).is_err(),
            "building a dot index must fail cleanly, not panic later during a query"
        );
    }

    // -----------------------------------------------------------------------
    // Build attempts (ADR-241)
    // -----------------------------------------------------------------------

    /// What a graph is, named by keys rather than by the ids an insertion
    /// order assigns: each point's level and its neighbours at every layer.
    type Shape = std::collections::BTreeMap<String, (u8, Vec<Vec<String>>)>;

    fn shape(index: &HnswIndex) -> Shape {
        let Graph::Cosine(g) = &index.graph else { unimplemented!("cosine fixtures") };
        g.get_point_indexation()
            .into_iter()
            .map(|point| {
                let layers = point
                    .get_neighborhood_id()
                    .iter()
                    .map(|layer| {
                        let mut keys: Vec<String> =
                            layer.iter().map(|n| index.keys[n.d_id].clone()).collect();
                        keys.sort();
                        keys
                    })
                    .collect();
                (index.keys[point.get_origin_id()].clone(), (point.get_point_id().0, layers))
            })
            .collect()
    }

    /// An attempt builds one graph, and each retry another.
    ///
    /// hnsw_rs 0.3.5 seeds every graph's level draw with one constant, so the
    /// same records inserted in the same order build the same graph: the
    /// first assertion is that property, and the reason the second can fail.
    /// A retry that kept the order would rebuild the graph it was retrying.
    #[test]
    fn an_attempt_builds_one_graph_and_each_retry_another() {
        let (engine, shadow, _dir) = setup(200, 16);
        let built = |attempt| {
            shape(&HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 16, attempt).unwrap().0)
        };
        let attempts: Vec<Shape> = (0..=MAX_BUILD_ATTEMPTS).map(built).collect();
        assert_eq!(built(0), attempts[0], "one attempt, two graphs: the build is not reproducible");
        for (a, first) in attempts.iter().enumerate() {
            for (b, second) in attempts.iter().enumerate().skip(a + 1) {
                assert_ne!(first, second, "attempts {a} and {b} built the same graph");
            }
        }
    }

    /// 300 copies of one vector: a collection whose insertion cuts most
    /// points off at layer 0 (every list fills with copies at distance zero
    /// and drops the newcomer), and whose sampled probes cannot tell
    /// themselves from the copies, so its score is high whether or not the
    /// graph is linked.
    fn one_vector_repeated() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(4)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        engine
            .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                for i in 0..300 {
                    let source = DocId::Int64(i);
                    let record = VectorRecord {
                        source: source.clone(),
                        chunk: 0,
                        source_hlc: Hlc::new(1, 0),
                        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                        source_epoch: kimmy_core::Epoch::ZERO,
                        source_lives: Vec::new(),
                        marker: false,
                        set: Hlc::new(1, 0),
                        source_oldest: None,
                        vector: vec![1.0, 0.0, 0.0, 0.0],
                        text: "the same".into(),
                        config: None,
                        text_fp: None,
                    };
                    let write = kimmy_storage::VectorWrite::encode(
                        &source,
                        &ChunkSource::from(&source),
                        &[record],
                    )?;
                    scope.put_vectors(&shadow, write)?;
                }
                Ok(())
            })
            .unwrap();
        (engine, shadow, dir)
    }

    /// A build that leaves points cut off after linking is retried, each
    /// time in that attempt's order, and returns the last attempt's graph.
    /// No measured build has left one, so the test skips the linking to make
    /// one that does.
    #[test]
    fn a_build_left_cut_off_is_retried_in_each_attempts_order() {
        let (engine, shadow, _dir) = one_vector_repeated();
        SKIP_LINKING.with(|skip| skip.set(true));
        let (first, reach) = HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 4, 0).unwrap();
        assert!(reach.cut_off > 0, "the fixture must leave points cut off: {reach:?}");
        let last = HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 4, MAX_BUILD_ATTEMPTS)
            .unwrap()
            .0;
        let before = BUILD_ATTEMPTS.with(|n| n.get());
        let returned = HnswIndex::build(&engine, &shadow, Metric::Cosine, 4).unwrap();
        let attempts = BUILD_ATTEMPTS.with(|n| n.get()) - before;
        SKIP_LINKING.with(|skip| skip.set(false));
        assert_eq!(attempts, MAX_BUILD_ATTEMPTS + 1, "every attempt was made");
        assert_ne!(shape(&returned), shape(&first), "the retries rebuilt the first draw");
        assert_eq!(shape(&returned), shape(&last), "not the last attempt's graph");
    }

    /// A build whose sample scores high while every point is linked is not
    /// retried: what the probes missed is reachable, and another insertion
    /// order does not make the collection easier to search. It warns, and
    /// serves the first graph.
    #[test]
    fn a_high_sampled_score_with_nothing_cut_off_is_not_retried() {
        let (engine, shadow, _dir) = one_vector_repeated();
        let (first, reach) = HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 4, 0).unwrap();
        assert_eq!(reach.cut_off, 0, "linked: {reach:?}");
        assert!(
            reach.unreachable >= REACHABILITY_MAX_UNREACHABLE,
            "the fixture must score at or above the threshold: {reach:?}"
        );
        let before = BUILD_ATTEMPTS.with(|n| n.get());
        let returned = HnswIndex::build(&engine, &shadow, Metric::Cosine, 4).unwrap();
        assert_eq!(BUILD_ATTEMPTS.with(|n| n.get()) - before, 1, "retried");
        assert_eq!(shape(&returned), shape(&first));
    }

    /// A build links every point its insertion cut off at layer 0, so none is
    /// left that no search reaches (ADR-241).
    ///
    /// Two fixtures that the library's insertion cuts points off in, measured
    /// here first by inserting the same vectors in the same order with the
    /// same parameters and reading layer 0: 300 copies of one vector (every
    /// list fills with copies at distance zero and drops the newcomer: about
    /// two thirds are cut off), and 1,500 uniformly random 96-dimensional
    /// vectors (a few, in some orders). The build must leave none.
    #[test]
    fn a_build_links_every_point_its_insertion_cut_off() {
        for (name, count, dim, same) in
            [("one vector repeated", 300, 4, true), ("uniform 96-d", 1_500, 96, false)]
        {
            let dir = tempfile::tempdir().unwrap();
            let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            engine.create_collection("app", "docs").unwrap();
            engine.configure_vectors("app", "docs", config(dim)).unwrap();
            let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
            let vector = |i: usize| {
                if same {
                    let mut v = vec![0.0; dim];
                    v[0] = 1.0;
                    v
                } else {
                    pseudo_random(i as u64 + 1, dim)
                }
            };
            engine
                .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                    for i in 0..count {
                        let source = DocId::Int64(i as i64);
                        let record = VectorRecord {
                            source: source.clone(),
                            chunk: 0,
                            source_hlc: Hlc::new(1, 0),
                            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                            source_epoch: kimmy_core::Epoch::ZERO,
                            source_lives: Vec::new(),
                            marker: false,
                            set: Hlc::new(1, 0),
                            source_oldest: None,
                            vector: vector(i),
                            text: String::new(),
                            config: None,
                            text_fp: None,
                        };
                        let write = kimmy_storage::VectorWrite::encode(
                            &source,
                            &ChunkSource::from(&source),
                            &[record],
                        )?;
                        scope.put_vectors(&shadow, write)?;
                    }
                    Ok(())
                })
                .unwrap();

            // The precondition: the library's insertion alone cuts points off,
            // in the first attempt's order that does so (the same one on every
            // run: a build is a function of its records and its attempt).
            let mut walked: Vec<Vec<f32>> = Vec::new();
            engine
                .for_each_vector(&shadow, kimmy_storage::WalkScope::Request, |_, record| {
                    walked.push(record.vector);
                    Ok(true)
                })
                .unwrap();
            let cut_by_insertion = |attempt: usize| {
                let mut ordered = walked.clone();
                insertion_order(&mut ordered, attempt);
                let raw = Hnsw::<f32, DistCosine>::new(
                    MAX_CONNECTIONS,
                    count,
                    MAX_LAYERS,
                    EF_CONSTRUCTION,
                    DistCosine {},
                );
                for (i, v) in ordered.iter().enumerate() {
                    raw.insert((v.as_slice(), i));
                }
                Layer0::read(&raw).cut_off().len()
            };
            let Some((attempt, before)) =
                (0..32).map(|a| (a, cut_by_insertion(a))).find(|(_, cut)| *cut > 0)
            else {
                panic!("{name}: no order of 32 cuts a point off, so nothing tests the linking");
            };

            let (index, reach) =
                HnswIndex::build_once(&engine, &shadow, Metric::Cosine, dim, attempt).unwrap();
            assert_eq!(
                cut_off(&index),
                (0, 0),
                "{name}: {before} points cut off before linking; points with no layer-0 edge \
                 into them, and points outside the entry point's component, after it"
            );
            // Below `PARALLEL_BUILD_MIN_VECTORS`, insertion is deterministic and
            // matches `cut_by_insertion` edge-for-edge; above it, parallel
            // insertion may itself leave fewer (or zero) cut-off points before
            // `link_cut_off` runs, while `cut_off(&index) == (0, 0)` still holds.
            if count < PARALLEL_BUILD_MIN_VECTORS {
                assert!(reach.linked >= before, "{name}: {before} cut off, {} edges", reach.linked);
            }
        }
        // Also verify linking under the parallel build path (`>= PARALLEL_BUILD_MIN_VECTORS`):
        // 600 identical vectors always cut points off during insertion and must all be linked.
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(4)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        engine
            .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                for i in 0..600 {
                    let source = DocId::Int64(i as i64);
                    let record = VectorRecord {
                        source: source.clone(),
                        chunk: 0,
                        source_hlc: Hlc::new(1, 0),
                        source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                        source_epoch: kimmy_core::Epoch::ZERO,
                        source_lives: Vec::new(),
                        marker: false,
                        set: Hlc::new(1, 0),
                        source_oldest: None,
                        vector: vec![1.0, 0.0, 0.0, 0.0],
                        text: String::new(),
                        config: None,
                        text_fp: None,
                    };
                    let write = kimmy_storage::VectorWrite::encode(
                        &source,
                        &ChunkSource::from(&source),
                        &[record],
                    )?;
                    scope.put_vectors(&shadow, write)?;
                }
                Ok(())
            })
            .unwrap();
        let (index, reach) = HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 4, 0).unwrap();
        assert_eq!(cut_off(&index), (0, 0), "parallel repeated vectors must leave 0 cut off");
        assert!(reach.linked > 0, "parallel repeated vectors should require layer-0 linking");
    }

    /// The origin id of `graph`'s entry point, as the library itself dumps
    /// it: the graph file ends with it (`usize` origin id, `u8` layer, `i32`
    /// rank).
    fn library_entry_point(graph: &Hnsw<'static, f32, DistCosine>) -> usize {
        use hnsw_rs::api::AnnT;
        let dir = tempfile::tempdir().unwrap();
        graph.file_dump(dir.path(), crate::dump::BASENAME).unwrap();
        let file = dir.path().join(format!("{}.hnsw.graph", crate::dump::BASENAME));
        let bytes = std::fs::read(file).unwrap();
        let at = bytes.len() - 13;
        usize::from_ne_bytes(bytes[at..at + 8].try_into().unwrap())
    }

    /// Per point, whether `graph`'s layer-0 edges leave it unreached from
    /// `root`.
    fn unreached_from(graph: &Hnsw<'static, f32, DistCosine>, root: usize) -> Vec<bool> {
        let n = graph.get_nb_point();
        let mut edges: Vec<Vec<usize>> = vec![Vec::new(); n];
        for point in graph.get_point_indexation() {
            edges[point.get_origin_id()] =
                point.get_neighborhood_id()[0].iter().map(|e| e.d_id).collect();
        }
        let mut reached = vec![false; n];
        reached[root] = true;
        let mut stack = vec![root];
        while let Some(at) = stack.pop() {
            for &to in &edges[at] {
                if !std::mem::replace(&mut reached[to], true) {
                    stack.push(to);
                }
            }
        }
        reached.iter().map(|reached| !reached).collect()
    }

    /// The linking reaches a component the entry point does not, as well as
    /// points with no edge into them, judged from the entry point the library
    /// itself dumps (ADR-241). Two tight clusters at opposite ends, inserted
    /// one after the other with four connections a point and a construction
    /// effort of 8, leave half the second cluster with edges into it and out
    /// of the entry point's reach, half with no edge into it, and seven points
    /// at the top level whose reaches differ. So a wrong root, a cut-off point
    /// left out, or an edge from a cut-off candidate leaves a point cut off,
    /// or links in more than one round.
    #[test]
    fn the_linking_reaches_a_component_the_entry_point_does_not() {
        const DIM: usize = 8;
        let mut vectors = Vec::new();
        for (base, side) in [(70_001u64, 1.0f32), (71_000, -1.0)] {
            for i in 0..40 {
                let mut v = pseudo_random(base + i, DIM);
                v.iter_mut().for_each(|x| *x *= 0.05);
                v[0] += side;
                vectors.push(v);
            }
        }
        let graph = Hnsw::<f32, DistCosine>::new(4, vectors.len(), MAX_LAYERS, 8, DistCosine {});
        for (i, v) in vectors.iter().enumerate() {
            graph.insert((v.as_slice(), i));
        }
        let lost = |graph: &Hnsw<'static, f32, DistCosine>| {
            (0..vectors.len())
                .filter(|&i| !graph.search(&vectors[i], 32, 800).iter().any(|n| n.d_id == i))
                .count()
        };
        let entry = library_entry_point(&graph);
        let top = graph.get_max_level_observed();
        let tops: Vec<usize> = graph
            .get_point_indexation()
            .into_iter()
            .filter(|point| point.get_point_id().0 == top)
            .map(|point| point.get_origin_id())
            .collect();
        assert!(
            tops.iter()
                .any(|&other| unreached_from(&graph, other) != unreached_from(&graph, entry)),
            "the precondition: a top-level point other than the entry point reaches other points"
        );
        let before = Layer0::read(&graph);
        assert_eq!(before.outside, unreached_from(&graph, entry), "reach from the entry point");
        let islands =
            (0..vectors.len()).filter(|&i| before.outside[i] && !before.no_edge_in[i]).count();
        assert!(islands > 0, "the precondition: points with an edge into them that are cut off");
        assert!(lost(&graph) > 0, "the precondition: vectors that cannot find themselves");
        let cut = before.cut_off().len();

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (linked, left) = link_cut_off(&graph, &engine).unwrap();
        assert_eq!(left, 0, "points still cut off");
        assert_eq!(linked, LINK_EDGES * cut, "one round: two edges from linked points into each");
        assert_eq!(library_entry_point(&graph), entry, "the linking moves no entry point");
        assert!(
            unreached_from(&graph, entry).iter().all(|unreached| !unreached),
            "points the entry point does not reach after the linking"
        );
        assert_eq!(lost(&graph), 0, "vectors that cannot find themselves after the linking");
    }

    /// `graph`'s layer-0 edges, by the point they leave.
    fn layer0_edges(graph: &Hnsw<'static, f32, DistCosine>) -> Vec<HashSet<usize>> {
        let mut edges = vec![HashSet::new(); graph.get_nb_point()];
        for point in graph.get_point_indexation() {
            edges[point.get_origin_id()] =
                point.get_neighborhood_id()[0].iter().map(|e| e.d_id).collect();
        }
        edges
    }

    /// Two tight clusters of 40 at opposite ends, inserted one after the
    /// other with four connections a point and a construction effort of 8:
    /// the second cluster is cut off at layer 0, and every search for one of
    /// its points returns only its own cluster.
    fn stranded_clusters() -> (Hnsw<'static, f32, DistCosine>, Vec<Vec<f32>>) {
        const DIM: usize = 8;
        let mut vectors = Vec::new();
        for (base, side) in [(990_001u64, 1.0f32), (991_000, -1.0)] {
            for i in 0..40 {
                let mut v = pseudo_random(base + i, DIM);
                v.iter_mut().for_each(|x| *x *= 0.05);
                v[0] += side;
                vectors.push(v);
            }
        }
        let graph = Hnsw::<f32, DistCosine>::new(4, vectors.len(), MAX_LAYERS, 8, DistCosine {});
        for (i, v) in vectors.iter().enumerate() {
            graph.insert((v.as_slice(), i));
        }
        (graph, vectors)
    }

    /// The weakly connected components of the cut-off points of `layer0`,
    /// each as the set of its points: counted here on their own, to hold the
    /// bridge to one head per component.
    fn cut_off_components(layer0: &Layer0) -> Vec<HashSet<usize>> {
        let cut: HashSet<usize> = layer0.cut_off().into_iter().collect();
        let mut both: std::collections::HashMap<usize, Vec<usize>> = Default::default();
        for &from in &cut {
            for &to in &layer0.edges[from] {
                if to != from && cut.contains(&to) {
                    both.entry(from).or_default().push(to);
                    both.entry(to).or_default().push(from);
                }
            }
        }
        let mut seen = HashSet::new();
        let mut components = Vec::new();
        let mut ordered: Vec<usize> = cut.iter().copied().collect();
        ordered.sort_unstable();
        for start in ordered {
            if !seen.insert(start) {
                continue;
            }
            let mut component = HashSet::from([start]);
            let mut stack = vec![start];
            while let Some(at) = stack.pop() {
                for &to in both.get(&at).into_iter().flatten() {
                    if seen.insert(to) {
                        component.insert(to);
                        stack.push(to);
                    }
                }
            }
            components.push(component);
        }
        components
    }

    /// The bridge joins one point of each component of cut-off points to its
    /// two nearest linked points, one edge each way to each (ADR-241): read
    /// against the toy fixture's stranded cluster, every bridged point is in
    /// a component of its own, every component has one, and its two in-edges
    /// leave the two linked points nearest it.
    #[test]
    fn a_bridge_joins_one_point_per_component_to_its_two_nearest_linked_points() {
        let (graph, _) = stranded_clusters();
        let layer0 = Layer0::read(&graph);
        let components = cut_off_components(&layer0);
        let lost: HashSet<usize> = layer0.cut_off().into_iter().collect();
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let edges = bridges(&graph, &layer0, &engine, kimmy_storage::WalkScope::Request).unwrap();
        let heads: HashSet<usize> =
            edges.iter().flat_map(|&(a, b)| [a, b]).filter(|p| lost.contains(p)).collect();
        assert_eq!(heads.len(), components.len(), "one bridged point per component");
        for component in &components {
            assert_eq!(component.intersection(&heads).count(), 1, "{component:?}");
        }
        let vector_of = |id: usize| {
            graph
                .get_point_indexation()
                .into_iter()
                .find(|p| p.get_origin_id() == id)
                .map(|p| p.get_v().to_vec())
                .unwrap()
        };
        let distance = DistCosine {};
        for &head in &heads {
            let into: HashSet<usize> =
                edges.iter().filter(|&&(_, to)| to == head).map(|&(from, _)| from).collect();
            let out: HashSet<usize> =
                edges.iter().filter(|&&(from, _)| from == head).map(|&(_, to)| to).collect();
            assert_eq!(into.len(), LINK_EDGES, "two linked points into each");
            assert_eq!(out, into, "and an edge back to each");
            let mut linked: Vec<(f32, usize)> = (0..graph.get_nb_point())
                .filter(|p| !lost.contains(p))
                .map(|p| {
                    use hnsw_rs::anndists::dist::Distance;
                    (distance.eval(&vector_of(head), &vector_of(p)), p)
                })
                .collect();
            linked.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
            let nearest: HashSet<usize> = linked.iter().take(LINK_EDGES).map(|&(_, p)| p).collect();
            assert_eq!(into, nearest, "the nearest linked points");
        }
        // The stop ends background walks at once; a build's own scope is
        // looked at the same way.
        engine.stop_walks();
        assert!(
            bridges(&graph, &layer0, &engine, kimmy_storage::WalkScope::Background).is_err(),
            "the pass stops at the node's stop"
        );
    }

    /// The distance between two points, which panics at the evaluation that brings [`PANIC_IN`] to zero.
    #[derive(Default, Clone, Copy)]
    struct Panicking;

    static PANIC_IN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    impl hnsw_rs::anndists::dist::Distance<f32> for Panicking {
        fn eval(&self, a: &[f32], b: &[f32]) -> f32 {
            assert!(PANIC_IN.fetch_sub(1, Ordering::Relaxed) != 1, "as the library might");
            DistL2.eval(a, b)
        }
    }

    /// The node's stop ends an insert that several threads are at, with an error and without the rest of the points; so
    /// does a panic of one of them, which is the caller's.
    #[test]
    fn a_stop_and_a_panic_among_the_threads_end_the_insert() {
        const POINTS: usize = 12_000;
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let vectors: Vec<Vec<f32>> = (0..POINTS as u64).map(|i| pseudo_random(i + 1, 8)).collect();
        let order: Vec<usize> = (0..POINTS).collect();
        let empty = || Hnsw::new(MAX_CONNECTIONS, POINTS, MAX_LAYERS, EF_CONSTRUCTION, Panicking);
        let filled = |graph: &Hnsw<'static, f32, Panicking>| {
            insert(graph, &engine, &order, |src| vectors[src].as_slice(), 4)
        };

        let graph = empty();
        PANIC_IN.store(500_000, Ordering::Relaxed);
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| filled(&graph)));
        assert!(panicked.is_err());
        let points = graph.get_nb_point();
        assert!((64..POINTS / 2).contains(&points), "a panic, and {points} points all the same");

        PANIC_IN.store(u64::MAX, Ordering::Relaxed);
        let graph = empty();
        let ended = std::thread::scope(|scope| {
            let insert = scope.spawn(|| filled(&graph));
            while graph.get_nb_point() < 1_000 {
                std::thread::yield_now();
            }
            engine.stop_walks();
            insert.join().unwrap()
        });
        assert!(ended.is_err(), "a stopped insert is no graph");
        let points = graph.get_nb_point();
        assert!((1_000..POINTS / 2).contains(&points), "a stop, and {points} points all the same");
    }

    /// Threads that the system refuses cost a build time and nothing else.
    #[test]
    fn a_build_goes_on_with_the_threads_the_system_gives() {
        THREADS_GIVEN.with(|t| t.set(1));
        assert!(refused_from(std::thread::Builder::new(), 1).spawn(|| ()).is_err(), "the premise");
        let (engine, shadow, _dir) = setup(600, 16);
        BUILD_THREADS.with(|t| t.set(Some(8)));
        for given in [0, 1, 3] {
            THREADS_GIVEN.with(|t| t.set(given));
            let (index, reach) =
                HnswIndex::build_once(&engine, &shadow, Metric::Cosine, 16, 0).unwrap();
            assert_eq!((index.len(), reach.cut_off, reach.unreachable), (600, 0, 0), "{given}");
        }
        THREADS_GIVEN.with(|t| t.set(usize::MAX));
        BUILD_THREADS.with(|t| t.set(None));
    }

    /// A stop that lands during the bridge's pass, on a builder's thread,
    /// ends the build at the pass's next look at it (ADR-245): a builder's
    /// walks are background walks, which the stop ends at once, and a build
    /// that ends this way saves nothing.
    #[test]
    fn a_stop_during_the_bridge_pass_ends_the_build() {
        let (graph, _) = stranded_clusters();
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let (parked, in_the_pass) = std::sync::mpsc::channel();
        let (go, released) = std::sync::mpsc::channel::<()>();
        let builder = std::thread::spawn({
            let engine = std::sync::Arc::clone(&engine);
            move || {
                BRIDGE_PASS_HOOK.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        let _ = parked.send(());
                        let _ = released.recv();
                    }));
                });
                let ended = link_cut_off(&graph, &engine).is_err();
                (ended, Layer0::read(&graph).cut_off().len())
            }
        });
        in_the_pass.recv_timeout(std::time::Duration::from_secs(10)).expect("the pass began");
        engine.stop_walks();
        let stopped = std::time::Instant::now();
        go.send(()).unwrap();
        let (ended, cut) = builder.join().unwrap();
        assert!(ended, "the build ended at the stop");
        assert_eq!(cut, 40, "the pass bridged nothing once the stop had begun");
        assert!(
            stopped.elapsed() < std::time::Duration::from_millis(500),
            "the build ran on {:?} past the stop",
            stopped.elapsed()
        );
    }

    /// A stop that lands while the linking searches for its cut-off points
    /// ends the round at its next look (ADR-245), which comes every 4,096
    /// points, rather than after the round's last search: two tight
    /// clusters of 5,000 inserted in turn at toy parameters leave more than
    /// 4,096 cut off, and the stop arrives at the first look.
    #[test]
    fn a_stop_during_a_linking_round_ends_it() {
        const DIM: usize = 8;
        let mut vectors = Vec::new();
        for (base, side) in [(980_001u64, 1.0f32), (985_000, -1.0)] {
            for i in 0..5_000 {
                let mut v = pseudo_random(base + i, DIM);
                v.iter_mut().for_each(|x| *x *= 0.05);
                v[0] += side;
                vectors.push(v);
            }
        }
        let graph = Hnsw::<f32, DistCosine>::new(4, vectors.len(), MAX_LAYERS, 8, DistCosine {});
        for (i, v) in vectors.iter().enumerate() {
            graph.insert((v.as_slice(), i));
        }
        let before = Layer0::read(&graph).cut_off().len();
        assert!(before > BRIDGE_STOP_STRIDE, "the precondition: {before} cut off");
        let dir = tempfile::tempdir().unwrap();
        let engine = std::sync::Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let stopping = std::sync::Arc::clone(&engine);
        LINK_PASS_HOOK
            .with(|hook| *hook.borrow_mut() = Some(Box::new(move || stopping.stop_walks())));
        let ended = link_cut_off(&graph, &engine);
        LINK_PASS_HOOK.with(|hook| *hook.borrow_mut() = None);
        assert!(ended.is_err(), "the round ended at the stop");
        assert_eq!(Layer0::read(&graph).cut_off().len(), before, "and linked nothing after it");
    }

    /// The bridge's cost at scale: one pass per round scoring every vector
    /// against one point per component, not one per point no other cut-off
    /// point has an edge into (ADR-241). Five tight clusters of 20,000
    /// vectors of 384 dimensions, inserted in order at four connections and a
    /// construction effort of 8, strand most of the graph in many components;
    /// the pass must join one point of each and finish in seconds. Release
    /// only: `cargo test --release -p kimmy-vector --lib -- --ignored
    /// the_bridge_joins_one_point_per_component_at_100k`.
    #[test]
    #[ignore = "release-only measurement"]
    fn the_bridge_joins_one_point_per_component_at_100k() {
        const PER: usize = 20_000;
        const DIM: usize = 384;
        let mut vectors = Vec::with_capacity(5 * PER);
        for cluster in 0..5u64 {
            let mut centre = pseudo_random(cluster * 1_000_003 + 77, DIM);
            let norm = centre.iter().map(|x| x * x).sum::<f32>().sqrt();
            centre.iter_mut().for_each(|x| *x /= norm);
            for i in 0..PER as u64 {
                let noise = pseudo_random(cluster * 7_919_000 + i + 13, DIM);
                vectors
                    .push(centre.iter().zip(noise).map(|(c, e)| c + 0.05 * e).collect::<Vec<_>>());
            }
        }
        let graph = Hnsw::<f32, DistCosine>::new(4, vectors.len(), MAX_LAYERS, 8, DistCosine {});
        for (i, v) in vectors.iter().enumerate() {
            graph.insert((v.as_slice(), i));
        }
        let layer0 = Layer0::read(&graph);
        let components = cut_off_components(&layer0).len();
        let cut = layer0.cut_off().len();
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        BRIDGE_HEADS.with(|h| h.set(0));
        let started = std::time::Instant::now();
        bridges(&graph, &layer0, &engine, kimmy_storage::WalkScope::Request).unwrap();
        let took = started.elapsed();
        let heads = BRIDGE_HEADS.with(|h| h.get());
        println!("BRIDGE {cut} cut off in {components} components: {heads} heads, {took:?}");
        assert_eq!(heads, components, "one head per component");
        assert!(took < std::time::Duration::from_secs(120), "the pass took {took:?}");
    }

    /// The linking bridges a component of cut-off points that no search's
    /// candidates reach (ADR-241). Two tight clusters at opposite ends,
    /// inserted one after the other with four connections a point and a
    /// construction effort of 8, leave the second cluster's 40 points out of
    /// the entry point's reach at layer 0, and every search for one of them
    /// returns only its own cluster: a linking by candidates alone gives them
    /// no edge. Judged from the entry point the library dumps, and by search.
    #[test]
    fn the_linking_bridges_a_component_no_search_reaches() {
        let (graph, vectors) = stranded_clusters();
        let before = Layer0::read(&graph);
        let cut: HashSet<usize> = before.cut_off().into_iter().collect();
        assert_eq!(cut.len(), 40, "the precondition: the second cluster is cut off");
        let stranded = cut
            .iter()
            .filter(|&&p| {
                graph
                    .search(&vectors[p], LINK_CANDIDATES, LINK_EF)
                    .iter()
                    .all(|n| n.d_id == p || cut.contains(&n.d_id))
            })
            .count();
        assert_eq!(stranded, 40, "the precondition: no search finds them a linked candidate");
        let out_of = |graph: &Hnsw<'static, f32, DistCosine>| {
            let edges = layer0_edges(graph);
            cut.iter()
                .map(|&p| edges[p].iter().filter(|to| !cut.contains(to)).count())
                .sum::<usize>()
        };
        let out_before = out_of(&graph);

        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let (linked, left) = link_cut_off(&graph, &engine).unwrap();
        assert!(linked > 0);
        assert_eq!(left, 0, "points still cut off");
        assert!(
            out_of(&graph) > out_before,
            "the bridge leaves the component as well as entering it"
        );
        let entry = library_entry_point(&graph);
        assert!(
            unreached_from(&graph, entry).iter().all(|unreached| !unreached),
            "points the entry point does not reach after the linking"
        );
        let lost = (0..vectors.len())
            .filter(|&i| !graph.search(&vectors[i], 32, 800).iter().any(|n| n.d_id == i))
            .count();
        assert_eq!(lost, 0, "vectors that cannot find themselves after the linking");
    }

    // -----------------------------------------------------------------------
    // Chunk ids (ADR-239)
    // -----------------------------------------------------------------------

    /// `n` documents with UUID `_id`s (binary subtype 4), each chunk stored
    /// under its own id as the embedding worker stores it, the first at the
    /// query `[1, 0]` and the rest spread away from it.
    fn uuid_documents(n: u8) -> (Engine, CollectionMeta, Vec<DocId>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config(2)).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();
        let mut ids = Vec::new();
        for i in 0..n {
            let id = DocId::Binary { subtype: 4, bytes: vec![i; 16] };
            let angle = f32::from(i) * 0.05;
            put_as_uuid(&engine, &shadow, &id, vec![angle.cos(), angle.sin()], &format!("doc {i}"));
            ids.push(id);
        }
        (engine, shadow, ids, dir)
    }

    /// The graph's walk of `width` candidates for `query` returns the chunk
    /// key of each of `documents` (UUIDs, as `uuid_documents` stores them).
    /// A precondition: a test that asserts on hits holds the walk to this
    /// first, so that its own red names what the hits add, not graph recall.
    fn assert_walk_returns(index: &HnswIndex, query: &[f32], width: usize, documents: &[DocId]) {
        let walked = index.search_keys(query, width).unwrap();
        for document in documents {
            let DocId::Binary { bytes, .. } = document else { panic!("a binary") };
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            let key = format!("~b:{hex}.04#0");
            assert!(
                walked.contains(&key),
                "graph recall: the walk of {width} returned {} keys and not {key}",
                walked.len()
            );
        }
    }

    fn put_as_uuid(
        engine: &Engine,
        shadow: &CollectionMeta,
        id: &DocId,
        vector: Vec<f32>,
        text: &str,
    ) {
        let source = ChunkSource::from(id);
        let record = VectorRecord {
            source: id.clone(),
            chunk: 0,
            source_hlc: Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(1, 0),
            source_oldest: None,
            vector,
            text: text.into(),
            config: None,
            text_fp: None,
        };
        let write = kimmy_storage::VectorWrite::encode(id, &source, &[record]).unwrap();
        engine
            .write_batch(kimmy_storage::WriterHolder::Embedding, |scope| {
                scope.put_vectors(shadow, write)
            })
            .unwrap();
    }

    /// Test 18: the graph finds a subtype-4 document's chunks. Keyed by an id
    /// recomputed from the record, which carries no subtype, it named ids no
    /// chunk is stored under and loaded nothing.
    ///
    /// Deterministic: the graph is a function of the records and the attempt
    /// (`insertion_order`), so this builds one graph on every run. And the
    /// walk is checked first, so a red names graph recall, not the keys.
    #[test]
    fn the_graph_finds_the_chunks_of_a_uuid_document() {
        let (engine, shadow, ids, _dir) = uuid_documents(40);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 2).unwrap();
        assert_eq!(index.len(), 40);
        let hex: String = std::iter::repeat_n("00", 16).collect();
        assert!(index.keys.contains(&format!("~b:{hex}.04#0")), "keyed by the stored id");
        let options = SearchOptions { k: 3, metric: Metric::Cosine, per_document: 1 };
        assert_walk_returns(&index, &[1.0, 0.0], walk_width(options.k, false), &ids[..3]);
        let hits = index.search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].id, ids[0]);
        assert_eq!(hits[0].text, "doc 0");
    }

    /// Test 16, the graph's direction: a filtered search admits a candidate by
    /// the document its record names, after the load. The nearest chunk sits
    /// at an admitted document's id and names another one (debris); it is not
    /// returned, though its key names the admitted document.
    #[test]
    fn the_graph_admits_a_candidate_by_its_record_not_its_key() {
        let (engine, shadow, ids, _dir) = uuid_documents(40);
        let hex: String = std::iter::repeat_n("01", 16).collect();
        let debris = VectorRecord {
            source: ids[39].clone(),
            chunk: 1,
            source_hlc: Hlc::new(1, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(1, 0),
            source_oldest: None,
            vector: vec![1.0, 0.0],
            text: "debris".into(),
            config: None,
            text_fp: None,
        };
        let doc = bson::serialize_to_document(&debris).unwrap();
        engine.replace(&shadow, &DocId::String(format!("~b:{hex}.04#1")), doc, true).unwrap();
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 2).unwrap();
        let allowed: HashSet<DocId> = [ids[1].clone(), ids[2].clone()].into_iter().collect();
        let options = SearchOptions { k: 5, metric: Metric::Cosine, per_document: 3 };

        let graph = index.search(&engine, &shadow, &[1.0, 0.0], &options, Some(&allowed)).unwrap();
        let exact =
            crate::search::vector_search(&engine, &shadow, &[1.0, 0.0], &options, Some(&allowed))
                .unwrap();
        let keyed =
            crate::search::vector_search_among(&engine, &shadow, &[1.0, 0.0], &options, &ids[1..3])
                .unwrap();
        for (path, hits) in [("graph", graph), ("exact", exact), ("keyed", keyed)] {
            let got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
            assert_eq!(
                got,
                [(ids[1].clone(), "doc 1".to_string()), (ids[2].clone(), "doc 2".to_string())],
                "{path}"
            );
        }
    }

    /// Test 18: a snapshot of another format, whose keys were recomputed from
    /// the records, is refused, and so rebuilt.
    #[test]
    fn a_format_2_snapshot_is_refused() {
        let (engine, shadow, _ids, _dir) = uuid_documents(10);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 2).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("snapshot");
        index.save(&path).unwrap();
        assert!(HnswIndex::load(&path, Metric::Cosine, 2, shadow.created).is_ok(), "the control");

        let mut meta: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path.join("meta.json")).unwrap()).unwrap();
        meta["format"] = serde_json::json!(2);
        std::fs::write(path.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let refused = HnswIndex::load(&path, Metric::Cosine, 2, shadow.created);
        assert!(
            matches!(&refused, Err(VectorError::Snapshot(detail)) if detail.contains("format 2")),
            "a format-2 graph must not be adopted: {:?}",
            refused.as_ref().err()
        );
    }

    /// The filtered graph path loads a candidate only when its key can hold an
    /// admitted document's chunk: an admitted reserved String whose only chunk
    /// is at its run is found; another document's chunk is still refused by its
    /// record.
    #[test]
    fn the_filtered_graph_finds_a_reserved_string_whose_only_chunk_is_in_its_run() {
        let (engine, shadow, ids, _dir) = uuid_documents(40);
        let tilde = DocId::String("~x".into());
        {
            let record = VectorRecord {
                source: tilde.clone(),
                chunk: 0,
                source_hlc: Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![0.999, 0.04],
                text: "old tilde".into(),
                config: None,
                text_fp: None,
            };
            let doc = bson::serialize_to_document(&record).unwrap();
            engine.replace(&shadow, &DocId::String("~s:~x#0".into()), doc, true).unwrap();
        }
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 2).unwrap();
        let allowed: HashSet<DocId> = [tilde.clone(), ids[1].clone()].into_iter().collect();
        let options = SearchOptions { k: 5, metric: Metric::Cosine, per_document: 1 };
        // The walk returns every admitted chunk first, so a red below names
        // the key pre-filter or the admission, and a red here graph recall.
        // This test failed about one run in sixteen on hnsw_rs 0.3.4, whose
        // graph left `~s:~x#0` unreachable: that red was here, not below.
        let walked = index.search_keys(&[1.0, 0.0], walk_width(options.k, true)).unwrap();
        assert!(
            walked.iter().any(|k| k == "~s:~x#0"),
            "graph recall: the walk of {} returned {} keys and not ~s:~x#0",
            walk_width(options.k, true),
            walked.len()
        );
        assert_walk_returns(&index, &[1.0, 0.0], walk_width(options.k, true), &ids[1..3]);
        let hits = index.search(&engine, &shadow, &[1.0, 0.0], &options, Some(&allowed)).unwrap();
        let got: Vec<(DocId, String)> = hits.into_iter().map(|h| (h.id, h.text)).collect();
        assert_eq!(got, [(tilde, "old tilde".to_string()), (ids[1].clone(), "doc 1".to_string())]);
        // A 16-byte binary not admitted keeps its own chunks out.
        let only: HashSet<DocId> = [ids[2].clone()].into_iter().collect();
        let hits = index.search(&engine, &shadow, &[1.0, 0.0], &options, Some(&only)).unwrap();
        assert_eq!(hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>(), [ids[2].clone()]);
    }

    /// The key pre-filter loads what the filter can admit and nothing else:
    /// a candidate whose key names no admitted document, in its run, is never
    /// read.
    #[test]
    fn the_key_pre_filter_admits_by_run_only() {
        let allowed: HashSet<DocId> = [
            DocId::Binary { subtype: 4, bytes: vec![1; 16] },
            DocId::String("7".into()),
            DocId::Int64(9),
        ]
        .into_iter()
        .collect();
        let hex: String = std::iter::repeat_n("01", 16).collect();
        for (key, expected) in [
            (format!("~b:{hex}.04#0"), true),
            (format!("~b:{hex}.04#3"), true),
            (format!("~b:{hex}.00#3"), false),
            ("bin(16 bytes)#0".to_string(), false),
            ("~s:7#0".to_string(), true),
            ("7#0".to_string(), false),
            ("9#2".to_string(), true),
            ("8#0".to_string(), false),
            ("bin(8 bytes)#0".to_string(), false),
            ("~s:8#0".to_string(), false),
            ("junk".to_string(), false),
        ] {
            assert_eq!(may_hold(&allowed, &key), expected, "{key}");
        }
    }

    #[test]
    fn in_ram_rescoring_falls_back_on_write_and_snapshot_reload() {
        let (engine, shadow, dir) = setup_bulk(600, 16, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, 16).unwrap();
        assert!(index.built_generation.is_some());
        assert_eq!(index.points.len(), 600);
        assert!(!index.has_multi_chunk);
        assert_eq!(cut_off(&index), (0, 0), "parallel build must leave zero cut-off points");

        let options = SearchOptions { k: 5, metric: Metric::Cosine, per_document: 1 };
        let query = pseudo_random(1, 16); // matches doc 0 exactly
        let fresh = index.search(&engine, &shadow, &query, &options, None).unwrap();
        let exact = crate::search::vector_search(&engine, &shadow, &query, &options, None).unwrap();
        assert_eq!(fresh[0].id, DocId::Int64(0));
        assert_eq!(fresh[0].score.to_bits(), exact[0].score.to_bits());

        // Reloaded snapshot has `built_generation == None` and uses raw-BSON fallback.
        let snap = dir.path().join("snap");
        index.save(&snap).unwrap();
        let loaded = HnswIndex::load(&snap, Metric::Cosine, 16, shadow.created).unwrap();
        assert!(loaded.built_generation.is_none());
        let from_snap = loaded.search(&engine, &shadow, &query, &options, None).unwrap();
        assert_eq!(from_snap[0].id, DocId::Int64(0));
        assert_eq!(from_snap[0].score.to_bits(), exact[0].score.to_bits());

        // Overwrite doc 0 with the negated vector -> generation bumps -> fresh in-RAM path
        // must NOT be used; stale fallback recomputes from storage.
        let neg_query: Vec<f32> = query.iter().map(|x| -x).collect();
        let source0 = DocId::Int64(0);
        let updated = VectorRecord {
            source: source0.clone(),
            chunk: 0,
            source_hlc: Hlc::new(10, 0),
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: Hlc::new(10, 0),
            source_oldest: None,
            vector: neg_query,
            text: "negated".into(),
            config: None,
            text_fp: None,
        };
        engine.put_vectors(&shadow, &source0, &[updated]).unwrap();
        let after_write = index.search(&engine, &shadow, &query, &options, None).unwrap();
        assert!(
            after_write.iter().all(|h| h.id != source0 || h.score < 0.0),
            "stale HNSW graph must re-score updated vector from storage, got: {after_write:?}"
        );

        // If a winning row vanishes without a generation bump (simulated direct delete),
        // fresh in-RAM hydration detects the `None` slot and falls back to storage
        // re-scoring so all `k` remaining live hits are still returned.
        let index2 = HnswIndex::build(&engine, &shadow, Metric::Cosine, 16).unwrap();
        let top1 = index2.search(&engine, &shadow, &query, &options, None).unwrap()[0].id.clone();
        let chunk_id = VectorRecord::id(&ChunkSource::from(&top1), 0);
        assert!(engine.delete(&shadow, &chunk_id).unwrap());
        let after_vanished = index2.search(&engine, &shadow, &query, &options, None).unwrap();
        assert_eq!(after_vanished.len(), options.k);
        assert!(after_vanished.iter().all(|h| h.id != top1));
    }

    #[test]
    fn isotropic_384d_recall_at_2000_holds_above_90_percent() {
        // ADR-298 regression guard: isotropic 384D vectors are HNSW's hardest
        // case; with SIMD DistCosine, 64-point sequential warmup, and ef >= 200,
        // Recall@10 at N = 2,000 must stay comfortably >= 0.90.
        const COUNT: usize = 2_000;
        const DIM: usize = 384;
        const K: usize = 10;
        const QUERIES: usize = 20;

        let (engine, shadow, _dir) = setup_bulk(COUNT, DIM, 0);
        let index = HnswIndex::build(&engine, &shadow, Metric::Cosine, DIM).unwrap();
        let options = SearchOptions { k: K, metric: Metric::Cosine, per_document: 1 };

        let mut total_recall = 0.0;
        for q in 0..QUERIES {
            let query = pseudo_random(30_000 + q as u64, DIM);
            let exact: HashSet<DocId> =
                crate::search::vector_search(&engine, &shadow, &query, &options, None)
                    .unwrap()
                    .into_iter()
                    .map(|h| h.id)
                    .collect();
            let approx: HashSet<DocId> = index
                .search(&engine, &shadow, &query, &options, None)
                .unwrap()
                .into_iter()
                .map(|h| h.id)
                .collect();
            total_recall += exact.intersection(&approx).count() as f64 / exact.len() as f64;
        }
        let recall = total_recall / QUERIES as f64;
        assert!(
            recall >= 0.90,
            "isotropic 384D Recall@10 at N={COUNT} regressed to {recall:.3} (< 0.90)"
        );
    }

    #[test]
    fn simd_distances_preserve_snapshot_format_3_compatibility_and_invariants() {
        use hnsw_rs::anndists::dist::Distance;
        use hnsw_rs::api::AnnT;

        // 1. Distance type short names match what dump.rs and hnswio.rs expect.
        assert_eq!(std::any::type_name::<DistCosine>().rsplit("::").next(), Some("DistCosine"));
        assert_eq!(std::any::type_name::<DistL2>().rsplit("::").next(), Some("DistL2"));

        // 2. Distance edge cases: non-negative, finite, never NaN.
        let cos = DistCosine;
        let l2 = DistL2;
        let cases: &[(&[f32], &[f32])] = &[
            (&[0.0; 16], &[0.0; 16]),
            (&[0.0; 16], &[1.0; 16]),
            (&[1.0; 16], &[1.0; 16]),
            (&[1.0; 16], &[-1.0; 16]),
            (&[0.3; 19], &[0.3; 19]),   // non-multiple-of-8 tail
            (&[1e18; 16], &[1e18; 16]), // large searchable vectors
            (&[1e18; 16], &[-1e18; 16]),
        ];
        for (a, b) in cases {
            let dc = cos.eval(a, b);
            assert!(dc.is_finite() && (0.0..=2.0).contains(&dc), "bad DistCosine: {dc}");
            let dl = l2.eval(a, b);
            assert!(dl.is_finite() && dl >= 0.0, "bad DistL2: {dl}");
        }
        assert_eq!(cos.eval(&[0.0; 8], &[1.0; 8]), 0.0);
        assert_eq!(cos.eval(&[1.0; 8], &[1.0; 8]), 0.0);
        assert!((cos.eval(&[1.0; 8], &[-1.0; 8]) - 2.0).abs() < 1e-5);
        assert_eq!(l2.eval(&[1.0; 8], &[1.0; 8]), 0.0);

        // 3. Bidirectional SNAPSHOT_FORMAT = 3 compatibility with anndists for both Cosine & L2.
        for metric in [Metric::Cosine, Metric::Euclidean] {
            let (engine, shadow, _dir) = setup(80, 16);
            let index = HnswIndex::build(&engine, &shadow, metric, 16).unwrap();
            let snap_simd = tempfile::tempdir().unwrap();
            index.save(snap_simd.path()).unwrap();

            // SIMD dump loads cleanly into upstream anndists::DistCosine / DistL2.
            let mut io = hnsw_rs::hnswio::HnswIo::new(snap_simd.path(), crate::dump::BASENAME);
            match metric {
                Metric::Cosine => {
                    assert!(io.load_hnsw::<f32, hnsw_rs::prelude::DistCosine>().is_ok());
                }
                Metric::Euclidean => {
                    assert!(io.load_hnsw::<f32, hnsw_rs::prelude::DistL2>().is_ok());
                }
                Metric::Dot => unreachable!(),
            }

            // Upstream anndists dump loads cleanly into our SIMD HnswIndex::load.
            let snap_ann = tempfile::tempdir().unwrap();
            let raw_meta = std::fs::read(snap_simd.path().join("meta.json")).unwrap();
            std::fs::write(snap_ann.path().join("meta.json"), raw_meta).unwrap();
            let pts: Vec<Vec<f32>> =
                (0..index.len()).map(|i| pseudo_random(i as u64 + 1, 16)).collect();
            match metric {
                Metric::Cosine => {
                    let g = Hnsw::<f32, hnsw_rs::prelude::DistCosine>::new(
                        MAX_CONNECTIONS,
                        pts.len(),
                        MAX_LAYERS,
                        EF_CONSTRUCTION,
                        hnsw_rs::prelude::DistCosine {},
                    );
                    for (i, v) in pts.iter().enumerate() {
                        g.insert((v.as_slice(), i));
                    }
                    g.file_dump(snap_ann.path(), crate::dump::BASENAME).unwrap();
                }
                Metric::Euclidean => {
                    let g = Hnsw::<f32, hnsw_rs::prelude::DistL2>::new(
                        MAX_CONNECTIONS,
                        pts.len(),
                        MAX_LAYERS,
                        EF_CONSTRUCTION,
                        hnsw_rs::prelude::DistL2 {},
                    );
                    for (i, v) in pts.iter().enumerate() {
                        g.insert((v.as_slice(), i));
                    }
                    g.file_dump(snap_ann.path(), crate::dump::BASENAME).unwrap();
                }
                Metric::Dot => unreachable!(),
            }
            let reloaded = HnswIndex::load(snap_ann.path(), metric, 16, shadow.created)
                .expect("anndists dump must load into SIMD HnswIndex");
            assert_eq!(reloaded.len(), index.len());
            let q = pseudo_random(77_777, 16);
            assert!(!reloaded.search_keys(&q, 5).unwrap().is_empty());
        }
    }
}
