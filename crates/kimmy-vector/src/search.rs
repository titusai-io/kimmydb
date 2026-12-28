//! Vector and hybrid search.
//!
//! What is in this module is the **exact** path: every stored vector is scored
//! and the best `k` are kept. That is O(n) time per query but has no recall
//! loss and no index to keep consistent, which makes it both the path small
//! collections take and the oracle the approximate one is measured against.
//! Its memory is O(k): [`TopK`] holds the answer so far and nothing else.
//!
//! Choosing between the two lives in `crate::cache`, not here — this module is
//! deliberately unaware that an index exists. See `docs/vectors.md`.

use std::cmp::{Ordering, Reverse};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::time::Instant;

use kimmy_core::{DocId, Hlc, Metric, VectorRecord, cosine_with_norms, similarity, vector_norm};
use kimmy_storage::{CollectionMeta, Engine};

use crate::budget::Room;
use crate::cache::Packing;
use crate::error::{Result, VectorError};

/// One search result.
#[derive(Clone, Debug, PartialEq)]
pub struct Hit {
    /// The source document, not the chunk.
    pub id: DocId,
    /// Higher is better, whatever the metric.
    pub score: f32,
    /// Which chunk matched, and its text — so a caller can show *why*.
    pub chunk: u32,
    pub text: String,
    /// [`VectorRecord::source_oldest`] **of the record this hit's text was taken from**, so that what judges the hit
    /// judges that text, and not whatever is stored under its key by the time it is asked (ADR-231).
    pub source_oldest: Option<Hlc>,
}

/// Search options shared by both entry points.
#[derive(Clone, Debug)]
pub struct SearchOptions {
    pub k: usize,
    pub metric: Metric,
    /// Consider at most this many chunks per document.
    ///
    /// Without a cap, one long document can occupy every result slot with its
    /// own chunks and crowd out every other document.
    pub per_document: usize,
}

impl Default for SearchOptions {
    fn default() -> Self {
        Self { k: 10, metric: Metric::Cosine, per_document: 1 }
    }
}

/// Exact k-nearest-neighbour search over a collection's vectors.
///
/// `allowed` optionally restricts results to a set of document ids — the caller
/// computes it by running an ordinary filter first, so vector search composes
/// with the normal query language.
pub fn vector_search(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<&HashSet<DocId>>,
) -> Result<Vec<Hit>> {
    vector_search_until(engine, shadow, query, options, allowed, None)
}

/// How many vectors an exact scan reads between looks at its deadline.
const DEADLINE_STRIDE: usize = 256;

#[cfg(test)]
type ScanHook = Box<dyn Fn(usize)>;

#[cfg(test)]
thread_local! {
    /// Rows the exact scans on this thread have read.
    pub(crate) static SCAN_ROWS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    /// Called by the exact scans on this thread with each row's number, from 1, before the row is scored.
    pub(crate) static SCAN_HOOK: std::cell::RefCell<Option<ScanHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Compact candidate held during an exact scan so full `VectorRecord`s
/// (including `text`) are hydrated only for the winning `<= k` rows inside the
/// same read transaction.
struct ExactCandidate {
    stored_key: Vec<u8>,
    source: DocId,
    chunk: u32,
    score: f32,
}

impl Rankable for ExactCandidate {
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

/// Compact, generation-pinned in-RAM cache of a collection's vectors for fast
/// exact search without re-scanning redb or re-decoding BSON floats.
pub(crate) struct PackedVectors {
    data: Vec<f32>,
    norms: Vec<f32>,
    key_bytes: Vec<u8>,
    key_offsets: Vec<u32>,
    sources: Vec<DocId>,
    chunks: Vec<u32>,
    has_multi_chunk: bool,
    pub(crate) dim: usize,
    pub(crate) generation: u64,
    pub(crate) created: Hlc,
    /// What the above takes, given back when the last search that reads it is done. Declared last, so dropped last.
    room: Room,
}

impl PackedVectors {
    /// What the copy takes of the budget.
    pub(crate) fn bytes(&self) -> usize {
        self.room.bytes()
    }

    fn key_at(&self, row: usize) -> &[u8] {
        let start = self.key_offsets[row] as usize;
        let end = self.key_offsets[row + 1] as usize;
        &self.key_bytes[start..end]
    }

    /// Score all packed vectors in RAM and hydrate only the winning `<= k`
    /// rows from storage pinned to `self.generation`.
    ///
    /// Returns `Ok(None)` if a write moved the shadow's generation before
    /// hydration, signalling the caller to fall back to a storage scan.
    pub(crate) fn search_until(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        deadline: Option<Instant>,
    ) -> Result<Option<Vec<Hit>>> {
        self.search_live_until(engine, shadow, query, options, allowed, deadline, None)
    }

    /// [`Self::search_until`], optionally verifying source-document liveness
    /// in `live_source` inside the same hydration read transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn search_live_until(
        &self,
        engine: &Engine,
        shadow: &CollectionMeta,
        query: &[f32],
        options: &SearchOptions,
        allowed: Option<&HashSet<DocId>>,
        deadline: Option<Instant>,
        live_source: Option<&CollectionMeta>,
    ) -> Result<Option<Vec<Hit>>> {
        if query.len() != self.dim {
            return Ok(None);
        }
        // A new phase of work starts with a deadline check (ADR-266), so even
        // warm packed searches over `< DEADLINE_STRIDE` rows honour an already-
        // passed deadline.
        kimmy_core::deadline::check()?;
        if deadline.is_some_and(|d| Instant::now() >= d) {
            return Err(VectorError::DeadlineExceeded);
        }
        let query_norm =
            if matches!(options.metric, Metric::Cosine) { vector_norm(query) } else { 0.0 };
        let n = self.norms.len();
        let winners: Vec<PackedCandidate<'_>> = if !self.has_multi_chunk {
            let mut top: UniqueTopK<PackedCandidate<'_>> = UniqueTopK::new(options.k);
            for i in 0..n {
                if (i + 1).is_multiple_of(DEADLINE_STRIDE) {
                    kimmy_core::deadline::check()?;
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        return Err(VectorError::DeadlineExceeded);
                    }
                }
                if let Some(allowed) = allowed
                    && !allowed.contains(&self.sources[i])
                {
                    continue;
                }
                let vec_slice = &self.data[i * self.dim..(i + 1) * self.dim];
                let score = match options.metric {
                    Metric::Cosine => {
                        cosine_with_norms(query, query_norm, vec_slice, self.norms[i])
                    }
                    Metric::Dot | Metric::Euclidean => similarity(query, vec_slice, options.metric),
                };
                if !top.would_consider(score) {
                    continue;
                }
                top.offer(PackedCandidate {
                    row: i,
                    source: &self.sources[i],
                    chunk: self.chunks[i],
                    score,
                });
            }
            top.into_items()
        } else {
            let mut top: TopK<PackedCandidate<'_>> = TopK::new(options);
            for i in 0..n {
                if (i + 1).is_multiple_of(DEADLINE_STRIDE) {
                    kimmy_core::deadline::check()?;
                    if deadline.is_some_and(|d| Instant::now() >= d) {
                        return Err(VectorError::DeadlineExceeded);
                    }
                }
                if let Some(allowed) = allowed
                    && !allowed.contains(&self.sources[i])
                {
                    continue;
                }
                let vec_slice = &self.data[i * self.dim..(i + 1) * self.dim];
                let score = match options.metric {
                    Metric::Cosine => {
                        cosine_with_norms(query, query_norm, vec_slice, self.norms[i])
                    }
                    Metric::Dot | Metric::Euclidean => similarity(query, vec_slice, options.metric),
                };
                if !top.would_consider(score) {
                    continue;
                }
                top.offer(PackedCandidate {
                    row: i,
                    source: &self.sources[i],
                    chunk: self.chunks[i],
                    score,
                });
            }
            top.into_items()
        };
        if winners.is_empty() {
            if engine.vector_generation(shadow.id) != self.generation {
                return Ok(None);
            }
            return Ok(Some(Vec::new()));
        }
        let keys: Vec<&[u8]> = winners.iter().map(|c| self.key_at(c.row)).collect();
        let Some(hydrated) = engine.hydrate_vector_hits_by_keys_with_live(
            shadow,
            &keys,
            Some(self.generation),
            live_source,
        )?
        else {
            return Ok(None);
        };
        let mut hits = Vec::with_capacity(hydrated.len());
        for (winner, maybe_hit) in winners.into_iter().zip(hydrated) {
            let Some(kimmy_storage::LiveHydratedVectorHit { hit, is_live }) = maybe_hit else {
                // A winning row vanished or failed raw hydration despite matching
                // generation; fall back to a storage scan rather than silently
                // returning fewer than `k` hits.
                return Ok(None);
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
        Ok(Some(hits))
    }
}

struct PackedCandidate<'a> {
    row: usize,
    source: &'a DocId,
    chunk: u32,
    score: f32,
}

impl Rankable for PackedCandidate<'_> {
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

const NUMBER_BYTES: usize = std::mem::size_of::<f32>();
const BASE_BYTES: usize = std::mem::size_of::<PackedVectors>() + std::mem::size_of::<u32>();

/// What a packed vector takes, but for its `dim` numbers, its key and the bytes of its `_id`: the norm, the offset of the
/// key, the document, the chunk, and while it is being packed the document's hash.
const ROW_BYTES: usize =
    3 * std::mem::size_of::<u32>() + std::mem::size_of::<DocId>() + std::mem::size_of::<u64>();

/// Taken beforehand for the key and the `_id` of each vector. More is asked for when they are longer.
const ID_BYTES: usize = 64;

/// Packs the vectors that an unfiltered exact scan reads anyway (ADR-294).
///
/// **Everything it allocates has room in the budget first** (ADR-316). The number of records and the width say what the copy
/// takes, so that room is taken before the first vector is read, in one piece, and the buffers are made that long once and
/// never grow. Without room there is no builder, and the scan answers without one.
struct PackedBuilder<'a> {
    data: Vec<f32>,
    norms: Vec<f32>,
    key_bytes: Vec<u8>,
    key_offsets: Vec<u32>,
    sources: Vec<DocId>,
    chunks: Vec<u32>,
    /// One hash for each vector's document, while each document seen has the one chunk 0: two that are equal may be two
    /// chunks of one document.
    hashes: Vec<u64>,
    has_multi_chunk: bool,
    dim: usize,
    rows: usize,
    /// Room taken and not used yet.
    spare: usize,
    /// The heap of the `_id`s.
    id_heap: usize,
    packing: &'a Packing<'a>,
    /// Declared last, so given back after the buffers are gone.
    room: Room,
}

impl<'a> PackedBuilder<'a> {
    /// A builder for `rows` vectors of `dim` numbers, or `None` where the budget has no room for them.
    fn new(packing: &'a Packing<'a>, rows: u64, dim: usize) -> Option<Self> {
        let rows = usize::try_from(rows).ok().filter(|rows| *rows > 0)?;
        let row = dim.checked_mul(NUMBER_BYTES)?.checked_add(ROW_BYTES + ID_BYTES)?;
        let mut room = packing.room();
        if !packing.take(&mut room, rows.checked_mul(row)?.checked_add(BASE_BYTES)?) {
            return None;
        }
        /// An empty buffer for `len`, or `None` where the system has no memory for it.
        fn exactly<T>(len: usize) -> Option<Vec<T>> {
            let mut buffer = Vec::new();
            buffer.try_reserve_exact(len).ok()?;
            Some(buffer)
        }
        let mut key_offsets = exactly(rows + 1)?;
        key_offsets.push(0);
        Some(Self {
            data: exactly(rows * dim)?,
            norms: exactly(rows)?,
            key_bytes: Vec::new(),
            key_offsets,
            sources: exactly(rows)?,
            chunks: exactly(rows)?,
            hashes: exactly(rows)?,
            has_multi_chunk: false,
            dim,
            rows,
            spare: rows * ID_BYTES,
            id_heap: 0,
            packing,
            room,
        })
    }

    /// Room for `bytes` more of keys and `_id`s.
    fn spend(&mut self, bytes: usize) -> bool {
        if bytes > self.spare {
            if !self.packing.take(&mut self.room, bytes - self.spare) {
                return false;
            }
            self.spare = bytes;
        }
        self.spare -= bytes;
        true
    }

    /// Add a vector. `false` where it cannot be: the copy is then given up.
    fn push(&mut self, key: &[u8], source: DocId, chunk: u32, vector: &[f32], norm: f32) -> bool {
        // More records than were counted: some were written since, and the copy would not be served.
        if self.norms.len() == self.rows || self.packing.gives_way() {
            return false;
        }
        let id_heap = match &source {
            DocId::String(s) => s.capacity(),
            DocId::Binary { bytes, .. } => bytes.capacity(),
            DocId::ObjectId(_) | DocId::Int64(_) | DocId::Decimal128(_) => 0,
        };
        let key_len = self.key_bytes.len() + key.len();
        let Ok(offset) = u32::try_from(key_len) else {
            return false;
        };
        let keys = self.key_bytes.capacity();
        if key_len > keys {
            // The keys are the one buffer that grows. The old one is there until the new one is filled.
            let longer = key_len.max(2 * keys);
            if !self.spend(longer) {
                return false;
            }
            self.key_bytes.reserve_exact(longer - self.key_bytes.len());
            self.spare += keys;
        }
        if !self.spend(id_heap) {
            return false;
        }
        self.id_heap += id_heap;
        if !self.has_multi_chunk {
            if chunk > 0 {
                self.has_multi_chunk = true;
            } else {
                let mut hasher = DefaultHasher::new();
                source.hash(&mut hasher);
                self.hashes.push(hasher.finish());
            }
        }
        self.data.extend_from_slice(vector);
        self.norms.push(norm);
        self.key_bytes.extend_from_slice(key);
        self.key_offsets.push(offset);
        self.sources.push(source);
        self.chunks.push(chunk);
        true
    }

    fn finish(mut self, generation: u64, created: Hlc) -> Option<PackedVectors> {
        if self.norms.is_empty() {
            return None;
        }
        // Two documents of one hash would only send the search the way that caps the chunks of a document.
        self.hashes.sort_unstable();
        let has_multi_chunk =
            self.has_multi_chunk || self.hashes.windows(2).any(|two| two[0] == two[1]);
        drop(self.hashes);
        // What was asked for stays counted: some 70 bytes a vector are not used at the end. Not so where fewer vectors are of
        // this width than there are records. A shorter copy of each buffer needs room beside it, which there is while no more
        // than half of it is used.
        let used = self.norms.len();
        if used <= self.rows / 2 {
            self.data.shrink_to_fit();
            self.norms.shrink_to_fit();
            self.key_offsets.shrink_to_fit();
            self.sources.shrink_to_fit();
            self.chunks.shrink_to_fit();
            let ids = (self.key_bytes.capacity() + self.id_heap).max(used * ID_BYTES);
            self.room.keep(BASE_BYTES + used * (self.dim * NUMBER_BYTES + ROW_BYTES) + ids);
        }
        Some(PackedVectors {
            data: self.data,
            norms: self.norms,
            key_bytes: self.key_bytes,
            key_offsets: self.key_offsets,
            sources: self.sources,
            chunks: self.chunks,
            has_multi_chunk,
            dim: self.dim,
            generation,
            created,
            room: self.room,
        })
    }
}

/// [`vector_search`], stopped at `deadline` with
/// [`VectorError::DeadlineExceeded`] (ADR-245). For the scan that answers a
/// search of a collection whose graph is being built: it holds a thread for
/// as long as it reads, and the request's own timeout cannot end a thread
/// that does not yield, so the scan looks at the deadline itself, every
/// [`DEADLINE_STRIDE`] vectors.
pub fn vector_search_until(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<&HashSet<DocId>>,
    deadline: Option<Instant>,
) -> Result<Vec<Hit>> {
    let (hits, _) =
        vector_search_and_pack_until(engine, shadow, query, options, allowed, deadline, None)?;
    Ok(hits)
}

/// [`vector_search_until`], which also packs what it reads where `packing` is given and the budget has room for all of it.
/// The answer is the same either way.
pub(crate) fn vector_search_and_pack_until(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &[f32],
    options: &SearchOptions,
    allowed: Option<&HashSet<DocId>>,
    deadline: Option<Instant>,
    packing: Option<&Packing<'_>>,
) -> Result<(Vec<Hit>, Option<PackedVectors>)> {
    struct ScanState<'a> {
        top: TopK<ExactCandidate>,
        scratch: Vec<f32>,
        read: usize,
        late: bool,
        packed: Option<PackedBuilder<'a>>,
        query_norm: f32,
    }

    // Captured before `begin_read()` inside `scan_vectors_and_hydrate`: any
    // write whose generation bump already happened before this read is
    // guaranteed to be visible in the scan's read transaction.
    let gen_before = engine.vector_generation(shadow.id);
    // Counted after the generation was read: a record that comes in later moves the generation, and the copy is not kept.
    let packed = match packing {
        Some(packing) if allowed.is_none() && !query.is_empty() => {
            PackedBuilder::new(packing, engine.live_count(shadow)?, query.len())
        }
        _ => None,
    };
    let query_norm = if packed.is_some() && matches!(options.metric, Metric::Cosine) {
        vector_norm(query)
    } else {
        0.0
    };

    let state = ScanState {
        top: TopK::new(options),
        scratch: Vec::with_capacity(query.len()),
        read: 0,
        late: false,
        packed,
        query_norm,
    };

    let ((late, packed), hydrated) = engine.scan_vectors_and_hydrate(
        shadow,
        kimmy_storage::WalkScope::Request,
        state,
        |state, raw| {
            state.read += 1;
            #[cfg(test)]
            {
                SCAN_ROWS.with(|n| n.set(n.get() + 1));
                SCAN_HOOK.with(|hook| hook.borrow().iter().for_each(|hook| hook(state.read)));
            }
            if state.read.is_multiple_of(DEADLINE_STRIDE)
                && deadline.is_some_and(|deadline| Instant::now() >= deadline)
            {
                state.late = true;
                return Ok(false);
            }
            if !raw.is_admitted(allowed) {
                return Ok(true);
            }
            // A dimension mismatch means this vector was written under a different
            // model. Scoring it would produce a meaningless number rather than an
            // error, so it is skipped.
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
            let score = if let Some(builder) = state.packed.as_mut() {
                let norm = vector_norm(&state.scratch);
                let score = match options.metric {
                    Metric::Cosine => {
                        cosine_with_norms(query, state.query_norm, &state.scratch, norm)
                    }
                    Metric::Dot | Metric::Euclidean => {
                        similarity(query, &state.scratch, options.metric)
                    }
                };
                if !builder.push(raw.stored_key(), raw.source(), raw.chunk(), &state.scratch, norm)
                {
                    // No room any more: the copy goes now, and the scan goes on without it.
                    state.packed = None;
                }
                score
            } else {
                similarity(query, &state.scratch, options.metric)
            };
            if !state.top.would_consider(score) {
                return Ok(true);
            }
            state.top.offer(ExactCandidate {
                stored_key: raw.stored_key().to_vec(),
                source: raw.source(),
                chunk: raw.chunk(),
                score,
            });
            Ok(true)
        },
        |state| {
            if state.late {
                return Ok(((true, None), Vec::new()));
            }
            let packed = state.packed.and_then(|builder| {
                if engine.vector_generation(shadow.id) == gen_before {
                    builder.finish(gen_before, shadow.created)
                } else {
                    None
                }
            });
            let winners: Vec<(Vec<u8>, f32)> =
                state.top.into_items().into_iter().map(|c| (c.stored_key, c.score)).collect();
            Ok(((false, packed), winners))
        },
    )?;

    if late {
        return Err(VectorError::DeadlineExceeded);
    }

    let hits = hydrated
        .into_iter()
        .map(|(score, hit)| Hit {
            id: hit.source,
            score,
            chunk: hit.chunk,
            text: hit.text,
            source_oldest: hit.source_oldest,
        })
        .collect();
    Ok((hits, packed))
}

/// Whether `vector` can be scored without overflowing: its squared length,
/// summed in 32-bit floats as the exact scan sums it, is finite. A NaN or an
/// infinity fails, and so does a finite component of 2^64 or more, whose
/// square overflows (3e38 is finite and its square is not), and squares of
/// smaller components that sum past `f32::MAX` (two of 1.31e19). The exact
/// scan scores either kind 0. The graph's cosine distance multiplies in
/// 32-bit floats and sums in 64-bit, so it is NaN, which the library's
/// distance asserts against, only between two vectors with a component of
/// 2^64 or more: a search for such a vector itself panicked, as did a build
/// whose self-check or linking searched for it (ADR-241).
pub fn searchable(vector: &[f32]) -> bool {
    vector.iter().map(|x| x * x).sum::<f32>().is_finite()
}

/// Whether a filter's admitted set lets `record` into a search: `None` is no
/// filter and admits everything.
///
/// The one admission check of both halves of a hybrid search, the scan in
/// [`vector_search`] and the walk in [`keyword_search`], so that the two
/// cannot admit different documents, and of the graph's candidates once
/// loaded ([`crate::HnswIndex::search`]). A chunk is admitted by the document
/// its record names, as a `DocId` (ADR-239): never by a rendering of it, under
/// which every binary `_id` of one length was one document, and never by the
/// id the chunk is stored under, which names a slot and not who holds it.
pub(crate) fn admitted(allowed: Option<&HashSet<DocId>>, record: &VectorRecord) -> bool {
    allowed.is_none_or(|a| a.contains(&record.source))
}

/// Exact search over the chunks of the named documents only.
///
/// The other direction of the join `allowed` performs: instead of scanning
/// every stored vector and discarding those outside the set, each named
/// document's chunks are read by key and only those are scored. Same scores,
/// same order, same per-document cap as [`vector_search`] with `allowed` set
/// to these ids — the difference is that the cost is the size of the set, not
/// of the collection, and the answer is exact where the graph walk over a
/// small allowed set is not. Choosing the direction is the caller's job; see
/// `docs/vectors.md`.
pub fn vector_search_among(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &[f32],
    options: &SearchOptions,
    sources: &[DocId],
) -> Result<Vec<Hit>> {
    vector_search_among_until(engine, shadow, query, options, sources, None)
}

/// How many documents the keyed join reads between looks at its deadline:
/// about 3 ms of reads at 384 dimensions.
const KEYED_DEADLINE_STRIDE: usize = 64;

/// [`vector_search_among`], stopped at `deadline` with
/// [`VectorError::DeadlineExceeded`] (ADR-241). Its cost is the admitted set,
/// about 30 to 45 µs a document at 384 dimensions, and a graph search falls
/// back to it whatever the set's size, so it looks at the request's deadline
/// itself: the request's timeout cannot end a thread that does not yield.
pub fn vector_search_among_until(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &[f32],
    options: &SearchOptions,
    sources: &[DocId],
    deadline: Option<std::time::Instant>,
) -> Result<Vec<Hit>> {
    let mut top = TopK::new(options);
    for (read, source) in sources.iter().enumerate() {
        if read % KEYED_DEADLINE_STRIDE == KEYED_DEADLINE_STRIDE - 1
            && deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline)
        {
            return Err(VectorError::DeadlineExceeded);
        }
        engine.for_each_vector_of(shadow, source, |record: VectorRecord| {
            if record.vector.len() != query.len() {
                return Ok(true);
            }
            top.offer(Hit {
                score: similarity(query, &record.vector, options.metric),
                id: record.source,
                chunk: record.chunk,
                text: record.text,
                source_oldest: record.source_oldest,
            });
            Ok(true)
        })?;
    }
    Ok(top.into_hits())
}

/// Keep the best hits, capped per document, then truncated to `k`.
///
/// The same rule [`TopK`] applies as hits arrive, for a caller that already
/// holds a bounded list — the graph walk's candidates.
pub(crate) fn rank_hits(hits: Vec<Hit>, options: &SearchOptions) -> Vec<Hit> {
    let mut top = TopK::new(options);
    for hit in hits {
        top.offer(hit);
    }
    top.into_hits()
}

/// Where a hit stands relative to the others: score first, then the chunk's
/// key, so equal scores rank the same way on every run and on every path.
/// The document is its [`VectorRecord::source_key`], which tells every two
/// documents apart (ADR-239); `Display` made every binary `_id` of one length
/// one document here, sharing one per-document allowance.
///
/// Ordered so that the *worst* standing is the least — the one a full set
/// evicts — and the best is the greatest. `total_cmp` rather than
/// `partial_cmp`: a NaN would otherwise make the order inconsistent.
#[derive(Clone, Debug)]
struct Standing {
    score: f32,
    doc: String,
    chunk: u32,
}

impl Ord for Standing {
    fn cmp(&self, other: &Self) -> Ordering {
        // A lower score is worse. Among equal scores the larger key is worse,
        // so that the best-first order reads smallest key first.
        self.score
            .total_cmp(&other.score)
            .then_with(|| other.doc.cmp(&self.doc))
            .then_with(|| other.chunk.cmp(&self.chunk))
    }
}

impl PartialOrd for Standing {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Standing {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Standing {}

/// Anything that [`TopK`] can rank and cap per document.
pub(crate) trait Rankable {
    fn score(&self) -> f32;
    fn source(&self) -> &DocId;
    fn chunk(&self) -> u32;
}

impl Rankable for Hit {
    fn score(&self) -> f32 {
        self.score
    }

    fn source(&self) -> &DocId {
        &self.id
    }

    fn chunk(&self) -> u32 {
        self.chunk
    }
}

/// The best `k` items seen so far, with the per-document cap applied as they
/// arrive.
///
/// A scan offers every chunk it scores; this keeps at most `k` of them, so a
/// search's memory is the size of its answer rather than of the collection,
/// and the text of a chunk that will not be returned is dropped as soon as it
/// has been judged (ADR-102).
///
/// The cap is enforced on the way in rather than after ranking, because a
/// heap of size `k` capped afterwards is not bounded: a document with ten
/// thousand chunks better than everything else would need all of them held
/// to find the other documents. On the way in it is exact — a chunk of a
/// document already holding its allowance has to displace that document's
/// own worst, or it is out regardless of where it stands globally; and a
/// chunk that cannot beat the set's worst is out regardless of its document.
pub(crate) struct TopK<T = Hit> {
    k: usize,
    per_document: usize,
    /// Every held item, keyed by its standing; the first entry is the worst.
    ranked: BTreeMap<Standing, T>,
    /// The standings held per document, so a document's own worst is found
    /// without walking the set. Mirrors `ranked`, so it is bounded by `k`.
    per_doc: HashMap<String, BTreeSet<Standing>>,
}

impl<T: Rankable> TopK<T> {
    pub(crate) fn new(options: &SearchOptions) -> Self {
        Self {
            k: options.k,
            per_document: options.per_document.max(1),
            ranked: BTreeMap::new(),
            per_doc: HashMap::new(),
        }
    }

    /// Fast pre-check before allocating an owned candidate: returns `false`
    /// when `k == 0` or the set is full and `score` is strictly below the
    /// current worst score.
    pub(crate) fn would_consider(&self, score: f32) -> bool {
        if self.k == 0 {
            return false;
        }
        if self.ranked.len() >= self.k
            && let Some((worst, _)) = self.ranked.first_key_value()
            && score < worst.score
        {
            return false;
        }
        true
    }

    /// Consider one item. It is kept only if it belongs in the answer so far.
    pub(crate) fn offer(&mut self, item: T) {
        if self.k == 0 {
            return;
        }
        // The cheap rejection first, before the key is even rendered: a full
        // set whose worst member outscores this one outright.
        if self.ranked.len() >= self.k
            && let Some((worst, _)) = self.ranked.first_key_value()
            && item.score() < worst.score
        {
            return;
        }

        let standing = Standing {
            score: item.score(),
            doc: VectorRecord::source_key(item.source()),
            chunk: item.chunk(),
        };

        if let Some(mine) = self.per_doc.get(&standing.doc)
            && mine.len() >= self.per_document
        {
            // The document already holds its allowance; the new chunk has to
            // displace the document's own worst or it is out.
            let own_worst = mine.first().cloned().expect("a non-empty set has a first");
            if standing <= own_worst {
                return;
            }
            self.remove(&own_worst);
            self.insert(standing, item);
            return;
        }

        if self.ranked.len() >= self.k {
            let worst = self.ranked.first_key_value().map(|(s, _)| s.clone()).expect("full");
            if standing <= worst {
                return;
            }
            self.remove(&worst);
        }
        self.insert(standing, item);
    }

    /// Best first.
    pub(crate) fn into_items(self) -> Vec<T> {
        self.ranked.into_values().rev().collect()
    }

    fn insert(&mut self, standing: Standing, item: T) {
        self.per_doc.entry(standing.doc.clone()).or_default().insert(standing.clone());
        self.ranked.insert(standing, item);
    }

    fn remove(&mut self, standing: &Standing) {
        self.ranked.remove(standing);
        if let Some(mine) = self.per_doc.get_mut(&standing.doc) {
            mine.remove(standing);
            // Dropped when empty, so the map tracks documents in the answer
            // rather than every document ever seen.
            if mine.is_empty() {
                self.per_doc.remove(&standing.doc);
            }
        }
    }
}

impl TopK<Hit> {
    /// Best first.
    pub(crate) fn into_hits(self) -> Vec<Hit> {
        self.into_items()
    }
}

/// Compare two [`Rankable`] items using the exact same ordering as [`Standing`]:
/// higher score is better; ties break by smaller [`VectorRecord::source_key`],
/// then smaller chunk number. `VectorRecord::source_key` is formatted only on
/// exact `f32` score ties (zero allocations in the common non-tie path).
#[inline]
fn cmp_rankable<T: Rankable>(a: &T, b: &T) -> Ordering {
    a.score()
        .total_cmp(&b.score())
        .then_with(|| {
            VectorRecord::source_key(b.source()).cmp(&VectorRecord::source_key(a.source()))
        })
        .then_with(|| b.chunk().cmp(&a.chunk()))
}

struct UniqueItem<T>(T);

impl<T: Rankable> Ord for UniqueItem<T> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        cmp_rankable(&self.0, &other.0)
    }
}

impl<T: Rankable> PartialOrd for UniqueItem<T> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: Rankable> PartialEq for UniqueItem<T> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T: Rankable> Eq for UniqueItem<T> {}

/// Fast-path top-`k` collector for collections where every offered candidate
/// comes from a distinct source document (`!has_multi_chunk`).
///
/// Uses a single contiguous min-heap of size `<= k` (`BinaryHeap<Reverse<_>>`)
/// with zero `BTreeMap`, `HashMap`, `BTreeSet`, or per-candidate `String`
/// allocations, while preserving bit-identical score ordering and tie-breaking
/// with [`TopK`].
pub(crate) struct UniqueTopK<T> {
    k: usize,
    heap: BinaryHeap<Reverse<UniqueItem<T>>>,
}

impl<T: Rankable> UniqueTopK<T> {
    pub(crate) fn new(k: usize) -> Self {
        Self { k, heap: BinaryHeap::with_capacity(k.min(1024)) }
    }

    #[inline]
    pub(crate) fn would_consider(&self, score: f32) -> bool {
        if self.k == 0 {
            return false;
        }
        if self.heap.len() >= self.k
            && let Some(Reverse(worst)) = self.heap.peek()
            && score < worst.0.score()
        {
            return false;
        }
        true
    }

    #[inline]
    pub(crate) fn offer(&mut self, item: T) {
        if self.k == 0 {
            return;
        }
        if self.heap.len() < self.k {
            self.heap.push(Reverse(UniqueItem(item)));
            return;
        }
        let mut worst = self.heap.peek_mut().expect("non-empty heap");
        if item.score() < worst.0.0.score() {
            return;
        }
        if cmp_rankable(&item, &worst.0.0) == Ordering::Greater {
            *worst = Reverse(UniqueItem(item));
        }
    }

    /// Best first.
    pub(crate) fn into_items(self) -> Vec<T> {
        let mut items: Vec<T> = self.heap.into_vec().into_iter().map(|r| r.0.0).collect();
        items.sort_unstable_by(|a, b| cmp_rankable(b, a));
        items
    }
}

/// Combine two rankings by Reciprocal Rank Fusion.
///
/// RRF scores by *position* rather than raw score, which is what makes it
/// usable here: a cosine similarity and a keyword score are not on the same
/// scale, and normalizing them against each other requires assumptions about
/// their distributions that do not hold in general.
///
/// score(d) = Σ 1 / (k + rank(d))
///
/// This is [`weighted_reciprocal_rank_fusion`] with every weight at 1.
pub fn reciprocal_rank_fusion(rankings: &[Vec<Hit>], limit: usize) -> Vec<Hit> {
    let equal: Vec<(&[Hit], f32)> = rankings.iter().map(|r| (r.as_slice(), 1.0)).collect();
    weighted_reciprocal_rank_fusion(&equal, limit)
}

/// Reciprocal Rank Fusion with a weight per ranking.
///
/// score(d) = Σ w_i / (k + rank_i(d))
///
/// The weights say how much authority each ranking's *position* carries, which
/// is the one thing plain RRF fixes by fiat: it treats a rank of 3 in a
/// near-random ordering as exactly as informative as a rank of 3 in a good
/// one. Only the ratio between weights matters to the resulting order, since
/// scores are compared with each other and never with a threshold.
///
/// A ranking weighted zero contributes nothing and is skipped outright rather
/// than admitting its documents at score zero — so `(dense, 1), (lexical, 0)`
/// is the dense ranking, not the dense ranking followed by lexical stragglers.
/// Rejecting negative weights is the caller's job; here they would simply
/// subtract.
pub fn weighted_reciprocal_rank_fusion(rankings: &[(&[Hit], f32)], limit: usize) -> Vec<Hit> {
    /// Dampens the contribution of low-ranked results. 60 is the value from
    /// the original RRF paper and the common default.
    const RRF_K: f32 = 60.0;

    let mut fused: HashMap<String, (Hit, f32)> = HashMap::new();
    for (ranking, weight) in rankings {
        if *weight == 0.0 {
            continue;
        }
        for (position, hit) in ranking.iter().enumerate() {
            let contribution = weight / (RRF_K + position as f32 + 1.0);
            // By the injective key, so two documents never fuse into one
            // (ADR-239).
            fused
                .entry(VectorRecord::source_key(&hit.id))
                .and_modify(|(_, score)| *score += contribution)
                .or_insert_with(|| (hit.clone(), contribution));
        }
    }
    let mut out: Vec<Hit> = fused.into_values().map(|(hit, score)| Hit { score, ..hit }).collect();
    out.sort_by(|a, b| b.score.total_cmp(&a.score));
    out.truncate(limit);
    out
}

/// Okapi BM25 term-frequency saturation parameter.
const BM25_K1: f64 = 1.2;
/// Okapi BM25 document-length normalization parameter.
const BM25_B: f64 = 0.75;

/// Lucene non-negative IDF: `ln(1 + (N - df + 0.5) / (df + 0.5))`.
///
/// Always strictly positive for every `0 <= df <= N` (including `N = 1, df = 1`
/// and `df > N / 2`), avoiding negative scores on small collections or
/// selective filters.
fn bm25_idf(doc_count: u64, df: u64) -> f64 {
    let n = doc_count as f64;
    let df = df as f64;
    ((n - df + 0.5) / (df + 0.5)).ln_1p()
}

/// Compact per-chunk state kept during the single-pass BM25 scan so neither
/// chunk text nor embedding vectors are held in memory across the collection.
struct Bm25Candidate {
    stored_id: DocId,
    source: DocId,
    chunk: u32,
    dl: u32,
    /// `(term_idx, tf)` pairs for distinct query terms present in this chunk.
    tfs: Box<[(u32, u32)]>,
}

/// A scored candidate ranked by [`TopK`] before hydrating only the winning
/// `<= k` chunks by key.
struct ScoredCandidate {
    stored_id: DocId,
    source: DocId,
    chunk: u32,
    score: f32,
}

impl Rankable for ScoredCandidate {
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

/// Rank documents by Okapi BM25 over their stored chunk text.
///
/// Uses Okapi BM25 (`k1 = 1.2`, `b = 0.75`) with Lucene non-negative IDF
/// (`ln((N - df + 0.5) / (df + 0.5) + 1.0)`), computed over the admitted
/// non-empty chunks in a single scan. Only compact per-candidate term
/// frequencies are held during the scan; after scoring and per-document top-k
/// selection, only the winning `<= k` chunks are hydrated by key.
///
/// `min_overlap` is how many *distinct* query terms a chunk must contain to be
/// ranked at all. Admitted non-empty chunks with fewer matching terms still
/// contribute to corpus statistics (`N`, `avgdl`, and `df`) while being
/// excluded from the returned candidates. A query with fewer distinct terms
/// than `min_overlap` is held to its own count, so a one-word query is never
/// gated to nothing; `0` is treated as `1`.
///
/// `allowed` restricts both the candidates and the corpus statistics (`N`,
/// `avgdl`, `df`) to a filter's admitted documents, by the same check as
/// [`vector_search`], so a filtered hybrid search's two halves rank the same
/// documents and excluded tenants cannot influence scores. A set that admits
/// nothing returns nothing without walking.
pub fn keyword_search(
    engine: &Engine,
    shadow: &CollectionMeta,
    query: &str,
    options: &SearchOptions,
    min_overlap: usize,
    allowed: Option<&HashSet<DocId>>,
) -> Result<Vec<Hit>> {
    if options.k == 0 || allowed.is_some_and(|a| a.is_empty()) {
        return Ok(Vec::new());
    }
    let mut scratch = String::new();
    let mut distinct: Vec<String> = Vec::new();
    for_each_token(query, &mut scratch, |token| {
        distinct.push(token.to_owned());
    });
    if distinct.is_empty() {
        return Ok(Vec::new());
    }
    distinct.sort_unstable();
    distinct.dedup();
    let term_index: HashMap<&str, usize> =
        distinct.iter().enumerate().map(|(i, t)| (t.as_str(), i)).collect();
    let required = min_overlap.clamp(1, distinct.len());

    let mut doc_count: u64 = 0;
    let mut total_len: u64 = 0;
    let mut df: Vec<u64> = vec![0; distinct.len()];
    let mut chunk_tf: Vec<u32> = vec![0; distinct.len()];
    let mut touched: Vec<usize> = Vec::new();
    let mut candidates: Vec<Bm25Candidate> = Vec::new();

    engine.for_each_vector(shadow, kimmy_storage::WalkScope::Request, |stored_id, record| {
        // Pre-filter before tokenizing so excluded chunks cost nothing and do
        // not leak into corpus statistics (N, avgdl, df).
        if !admitted(allowed, &record) {
            return Ok(true);
        }
        let mut dl: u32 = 0;
        for_each_token(&record.text, &mut scratch, |token| {
            dl = dl.saturating_add(1);
            if let Some(&idx) = term_index.get(token) {
                if chunk_tf[idx] == 0 {
                    touched.push(idx);
                }
                chunk_tf[idx] = chunk_tf[idx].saturating_add(1);
            }
        });
        if dl == 0 {
            return Ok(true);
        }
        doc_count += 1;
        total_len += u64::from(dl);
        let overlap = touched.len();
        for &idx in &touched {
            df[idx] += 1;
        }
        if overlap >= required {
            let tfs: Box<[(u32, u32)]> =
                touched.iter().map(|&idx| (idx as u32, chunk_tf[idx])).collect();
            candidates.push(Bm25Candidate {
                stored_id: stored_id.clone(),
                source: record.source,
                chunk: record.chunk,
                dl,
                tfs,
            });
        }
        for idx in touched.drain(..) {
            chunk_tf[idx] = 0;
        }
        Ok(true)
    })?;

    if candidates.is_empty() || doc_count == 0 {
        return Ok(Vec::new());
    }

    let avgdl = total_len as f64 / doc_count as f64;
    let idfs: Vec<f64> = df.iter().map(|&d| bm25_idf(doc_count, d)).collect();

    let mut top: TopK<ScoredCandidate> = TopK::new(options);
    let mut ticker = kimmy_core::deadline::Ticker::new();
    for candidate in candidates {
        ticker.tick()?;
        let dl_norm = BM25_K1 * (1.0 - BM25_B + BM25_B * (f64::from(candidate.dl) / avgdl));
        let mut score = 0.0f64;
        for &(term_idx, tf) in &candidate.tfs {
            let tf = f64::from(tf);
            score += idfs[term_idx as usize] * (tf * (BM25_K1 + 1.0)) / (tf + dl_norm);
        }
        top.offer(ScoredCandidate {
            stored_id: candidate.stored_id,
            source: candidate.source,
            chunk: candidate.chunk,
            score: score as f32,
        });
    }

    hydrate_winners(engine, shadow, top.into_items(), allowed)
}

/// Load the stored text and `source_oldest` for each winning BM25 candidate
/// (ADR-231). Chunks deleted, replaced by an empty-set marker, or no longer
/// admitted between scan and hydration are skipped.
fn hydrate_winners(
    engine: &Engine,
    shadow: &CollectionMeta,
    winners: Vec<ScoredCandidate>,
    allowed: Option<&HashSet<DocId>>,
) -> Result<Vec<Hit>> {
    let mut hits = Vec::with_capacity(winners.len());
    let mut ticker = kimmy_core::deadline::Ticker::new();
    for winner in winners {
        ticker.tick()?;
        let Some(doc) = engine.get(shadow, &winner.stored_id)? else {
            continue;
        };
        let record: VectorRecord = match bson::deserialize_from_document(doc) {
            Ok(record) => record,
            Err(e) => {
                tracing::warn!(
                    collection = %shadow.name,
                    document = %winner.stored_id,
                    error = %e,
                    "skipping a document in a vector collection that is not a vector record"
                );
                continue;
            }
        };
        if record.is_empty_set()
            || !admitted(allowed, &record)
            || record.source != winner.source
            || record.chunk != winner.chunk
        {
            continue;
        }
        hits.push(Hit {
            id: record.source,
            score: winner.score,
            chunk: record.chunk,
            text: record.text,
            source_oldest: record.source_oldest,
        });
    }
    Ok(hits)
}

/// Stream lowercased alphanumeric tokens from `text`, reusing `scratch` on the
/// common ASCII path so scanning does not allocate per token or per chunk.
fn for_each_token(text: &str, scratch: &mut String, mut f: impl FnMut(&str)) {
    for raw in text.split(|c: char| !c.is_alphanumeric()).filter(|t| !t.is_empty()) {
        if raw.is_ascii() {
            scratch.clear();
            scratch.push_str(raw);
            scratch.make_ascii_lowercase();
            f(scratch.as_str());
        } else {
            let lowered = raw.to_lowercase();
            f(&lowered);
        }
    }
}

#[cfg(test)]
mod tests {
    use kimmy_core::{ChunkConfig, ProviderConfig, VectorConfig};

    use super::*;

    fn config() -> VectorConfig {
        VectorConfig {
            fields: vec!["body".into()],
            provider: ProviderConfig::Byo {},
            dim: 2,
            metric: Metric::Cosine,
            document_prefix: None,
            query_prefix: None,
            chunk: ChunkConfig::default(),
        }
    }

    /// An engine with vectors already stored, so search can be tested without
    /// running the worker.
    fn setup(
        vectors: &[(i64, u32, [f32; 2], &str)],
    ) -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let engine = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "docs").unwrap();
        engine.configure_vectors("app", "docs", config()).unwrap();
        let shadow = engine.vector_collection("app", "docs").unwrap().unwrap();

        let mut by_source: HashMap<i64, Vec<VectorRecord>> = HashMap::new();
        for (source, chunk, vector, text) in vectors {
            by_source.entry(*source).or_default().push(VectorRecord {
                source: DocId::Int64(*source),
                chunk: *chunk,
                source_hlc: kimmy_core::Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: kimmy_core::Hlc::new(1, 0),
                source_oldest: None,
                vector: vector.to_vec(),
                text: (*text).to_string(),
                config: None,
                text_fp: None,
            });
        }
        for (source, records) in by_source {
            engine.put_vectors(&shadow, &DocId::Int64(source), &records).unwrap();
        }
        (engine, shadow, dir)
    }

    fn ids(hits: &[Hit]) -> Vec<i64> {
        hits.iter()
            .map(|h| match h.id {
                DocId::Int64(n) => n,
                _ => panic!("unexpected id"),
            })
            .collect()
    }

    #[test]
    fn nearest_vectors_rank_first() {
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "east"),
            (2, 0, [0.0, 1.0], "north"),
            (3, 0, [-1.0, 0.0], "west"),
        ]);

        let hits =
            vector_search(&engine, &shadow, &[1.0, 0.0], &SearchOptions::default(), None).unwrap();
        assert_eq!(ids(&hits), vec![1, 2, 3], "closest first, opposite last");
        assert!(hits[0].score > hits[1].score);
    }

    #[test]
    fn k_limits_the_result_count() {
        let (engine, shadow, _dir) =
            setup(&[(1, 0, [1.0, 0.0], "a"), (2, 0, [0.9, 0.1], "b"), (3, 0, [0.0, 1.0], "c")]);
        let options = SearchOptions { k: 2, ..Default::default() };
        assert_eq!(vector_search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap().len(), 2);
    }

    #[test]
    fn one_document_cannot_monopolize_the_results() {
        // A long document produces many chunks; without a per-document cap it
        // would fill every slot and crowd out everything else.
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "a"),
            (1, 1, [0.99, 0.01], "b"),
            (1, 2, [0.98, 0.02], "c"),
            (2, 0, [0.9, 0.1], "d"),
        ]);

        let options = SearchOptions { k: 3, per_document: 1, ..Default::default() };
        let hits = vector_search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap();
        assert_eq!(ids(&hits), vec![1, 2], "each document should appear once");

        // Raising the cap lets more chunks of the same document through.
        let options = SearchOptions { k: 3, per_document: 3, ..Default::default() };
        let hits = vector_search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap();
        assert_eq!(hits.len(), 3);
        assert_eq!(ids(&hits)[0], 1);
    }

    #[test]
    fn a_filter_restricts_the_candidate_set() {
        // This is what lets vector search compose with the ordinary query
        // language: the filter runs first and its ids are passed in.
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "a"), (2, 0, [0.9, 0.1], "b")]);

        let allowed: HashSet<DocId> = [DocId::Int64(2)].into_iter().collect();
        let hits =
            vector_search(&engine, &shadow, &[1.0, 0.0], &SearchOptions::default(), Some(&allowed))
                .unwrap();
        assert_eq!(ids(&hits), vec![2], "the closer document was filtered out");
    }

    #[test]
    fn vectors_of_the_wrong_width_are_skipped_not_scored() {
        // They were written under a different model; scoring them would give a
        // meaningless number rather than an error.
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "right")]);
        let hits =
            vector_search(&engine, &shadow, &[1.0, 0.0, 0.0], &SearchOptions::default(), None)
                .unwrap();
        assert!(hits.is_empty());
    }

    #[test]
    fn searching_an_empty_collection_returns_nothing() {
        let (engine, shadow, _dir) = setup(&[]);
        assert!(
            vector_search(&engine, &shadow, &[1.0, 0.0], &SearchOptions::default(), None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn hits_report_which_chunk_matched() {
        // Showing a user *why* something matched needs the chunk text.
        let (engine, shadow, _dir) =
            setup(&[(1, 0, [0.0, 1.0], "far"), (1, 1, [1.0, 0.0], "near")]);
        let hits =
            vector_search(&engine, &shadow, &[1.0, 0.0], &SearchOptions::default(), None).unwrap();
        assert_eq!(hits[0].chunk, 1);
        assert_eq!(hits[0].text, "near");
    }

    // -----------------------------------------------------------------------
    // Keyword and hybrid
    // -----------------------------------------------------------------------

    #[test]
    fn keyword_search_matches_terms_case_insensitively() {
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "The Quick Brown Fox"),
            (2, 0, [0.0, 1.0], "a slow green turtle"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "quick fox", &SearchOptions::default(), 1, None)
                .unwrap();
        assert_eq!(ids(&hits), vec![1]);
    }

    #[test]
    fn keyword_search_ignores_punctuation_and_empty_queries() {
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "hello, world!")]);
        assert_eq!(
            ids(&keyword_search(&engine, &shadow, "world", &SearchOptions::default(), 1, None)
                .unwrap()),
            vec![1]
        );
        assert!(
            keyword_search(&engine, &shadow, "   ", &SearchOptions::default(), 1, None)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn fusion_rewards_documents_ranked_well_by_both() {
        // Doc 2 is second in each ranking; doc 1 is first in one and absent
        // from the other. Appearing in both should win.
        let hit = |id: i64, score: f32| Hit {
            id: DocId::Int64(id),
            score,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let vector = vec![hit(1, 0.9), hit(2, 0.8)];
        let keyword = vec![hit(3, 0.9), hit(2, 0.8)];

        let fused = reciprocal_rank_fusion(&[vector, keyword], 10);
        assert_eq!(ids(&fused)[0], 2, "the consistently-ranked document should lead");
    }

    #[test]
    fn fusion_ignores_incomparable_raw_scores() {
        // A cosine similarity and a keyword score are on different scales.
        // RRF uses position only, so a tiny keyword score still contributes.
        let hit = |id: i64, score: f32| Hit {
            id: DocId::Int64(id),
            score,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let vector = vec![hit(1, 0.99)];
        let keyword = vec![hit(2, 0.0001)];

        let fused = reciprocal_rank_fusion(&[vector, keyword], 10);
        assert_eq!(fused.len(), 2);
        // Both were rank 1 in their own list, so they tie rather than the
        // larger raw score dominating.
        assert!((fused[0].score - fused[1].score).abs() < 1e-6);
    }

    #[test]
    fn fusion_truncates_to_the_limit() {
        let hit = |id: i64| Hit {
            id: DocId::Int64(id),
            score: 1.0,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let ranking: Vec<Hit> = (1..=10).map(hit).collect();
        assert_eq!(reciprocal_rank_fusion(&[ranking], 3).len(), 3);
    }

    // -----------------------------------------------------------------------
    // The bounded top-k
    // -----------------------------------------------------------------------

    /// The rule the bounded set must reproduce, written the slow way: sort
    /// every hit by score then key, apply the per-document cap, take `k`.
    fn reference_rank(mut hits: Vec<Hit>, options: &SearchOptions) -> Vec<Hit> {
        hits.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| VectorRecord::source_key(&a.id).cmp(&VectorRecord::source_key(&b.id)))
                .then_with(|| a.chunk.cmp(&b.chunk))
        });
        let mut per_doc: HashMap<String, usize> = HashMap::new();
        let mut out = Vec::new();
        for hit in hits {
            let seen = per_doc.entry(VectorRecord::source_key(&hit.id)).or_insert(0);
            if *seen >= options.per_document.max(1) {
                continue;
            }
            *seen += 1;
            out.push(hit);
            if out.len() >= options.k {
                break;
            }
        }
        out
    }

    /// A small deterministic generator, so a failure names its seed.
    fn lcg(seed: &mut u64) -> u64 {
        *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *seed >> 33
    }

    /// Random hits over a few documents with many chunks each, scores drawn
    /// from a handful of values so ties are the rule rather than the
    /// exception.
    fn random_hits(seed: u64, n: usize) -> Vec<Hit> {
        let mut state = seed;
        (0..n)
            .map(|_| {
                let doc = (lcg(&mut state) % 7) as i64;
                let chunk = (lcg(&mut state) % 40) as u32;
                let score = (lcg(&mut state) % 5) as f32 / 4.0;
                Hit {
                    id: DocId::Int64(doc),
                    score,
                    chunk,
                    text: format!("{doc}/{chunk}"),
                    source_oldest: None,
                }
            })
            // One chunk of one document can only be offered once.
            .fold(Vec::<Hit>::new(), |mut acc, hit| {
                if !acc.iter().any(|h| h.id == hit.id && h.chunk == hit.chunk) {
                    acc.push(hit);
                }
                acc
            })
    }

    #[test]
    fn the_bounded_set_reproduces_the_full_sort() {
        // Ties on score, many chunks per document, every combination of a
        // small k and cap, and arrival in a random order: the streamed answer
        // must be the sorted-and-capped one, hit for hit, text included.
        for seed in 1..=25u64 {
            let hits = random_hits(seed, 120);
            for k in [1, 2, 3, 5, 10, 200] {
                for per_document in [1, 2, 3, 100] {
                    let options = SearchOptions { k, per_document, ..Default::default() };
                    let expected = reference_rank(hits.clone(), &options);
                    let got = rank_hits(hits.clone(), &options);
                    assert_eq!(got, expected, "seed {seed}, k {k}, per_document {per_document}");
                }
            }
        }
    }

    #[test]
    fn k_larger_than_the_candidates_returns_them_all() {
        let hits = random_hits(3, 30);
        let options = SearchOptions { k: 1_000, per_document: 100, ..Default::default() };
        let got = rank_hits(hits.clone(), &options);
        assert_eq!(got.len(), hits.len());
        assert_eq!(got, reference_rank(hits, &options));
    }

    #[test]
    fn the_bounded_set_holds_only_k_hits_while_scanning() {
        // The point of the structure: however many chunks are offered, the
        // set — and the per-document map that mirrors it — stays at `k`.
        let options = SearchOptions { k: 3, per_document: 1, ..Default::default() };
        let mut top = TopK::new(&options);
        for hit in random_hits(9, 500) {
            top.offer(hit);
            assert!(top.ranked.len() <= 3);
            assert!(top.per_doc.values().map(BTreeSet::len).sum::<usize>() <= 3);
        }
        assert_eq!(top.into_hits().len(), 3);
    }

    #[test]
    fn a_documents_better_chunk_displaces_its_own_worst_not_another_document() {
        // Document 1 holds its one slot with score 0.5; its 0.9 chunk must
        // replace that entry rather than push document 2 out.
        let options = SearchOptions { k: 2, per_document: 1, ..Default::default() };
        let mut top = TopK::new(&options);
        let hit = |id: i64, chunk: u32, score: f32| Hit {
            id: DocId::Int64(id),
            score,
            chunk,
            text: String::new(),
            source_oldest: None,
        };
        top.offer(hit(1, 0, 0.5));
        top.offer(hit(2, 0, 0.4));
        top.offer(hit(1, 1, 0.9));
        let out = top.into_hits();
        assert_eq!(ids(&out), vec![1, 2]);
        assert_eq!(out[0].chunk, 1, "the document's better chunk is the one kept");
    }

    #[test]
    fn ties_are_broken_by_key_whatever_the_arrival_order() {
        let hit = |id: i64, chunk: u32| Hit {
            id: DocId::Int64(id),
            score: 1.0,
            chunk,
            text: String::new(),
            source_oldest: None,
        };
        let options = SearchOptions { k: 3, per_document: 2, ..Default::default() };
        let forwards = rank_hits(vec![hit(1, 0), hit(1, 1), hit(2, 0), hit(3, 0)], &options);
        let backwards = rank_hits(vec![hit(3, 0), hit(2, 0), hit(1, 1), hit(1, 0)], &options);
        assert_eq!(forwards, backwards);
        assert_eq!(ids(&forwards), vec![1, 1, 2]);
        assert_eq!(forwards[0].chunk, 0);
    }

    #[test]
    fn exact_scan_considers_later_visited_tie_at_top_k_floor() {
        // In `DOCS` key order, `"1#10"` sorts before `"1#2"`, so chunk 10 fills
        // the `k = 1` slot first. Chunk 2 arrives later with an identical score
        // and a smaller chunk number, so `TopK::would_consider` must admit the
        // tie (`score == worst.score`) and let chunk 2 displace chunk 10.
        let (engine, shadow, _dir) =
            setup(&[(1, 10, [1.0, 0.0], "chunk ten"), (1, 2, [1.0, 0.0], "chunk two")]);
        let options = SearchOptions { k: 1, per_document: 1, ..Default::default() };
        let hits = vector_search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].chunk, 2);
        assert_eq!(hits[0].text, "chunk two");
    }

    #[test]
    fn the_exact_scan_returns_the_text_of_the_final_hits() {
        // The text is dropped for chunks that will not be returned; it must
        // still be present, and right, for those that are.
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "closest"),
            (2, 0, [0.7, 0.7], "middle"),
            (3, 0, [0.0, 1.0], "farthest"),
        ]);
        let options = SearchOptions { k: 2, ..Default::default() };
        let hits = vector_search(&engine, &shadow, &[1.0, 0.0], &options, None).unwrap();
        let texts: Vec<&str> = hits.iter().map(|h| h.text.as_str()).collect();
        assert_eq!(texts, vec!["closest", "middle"]);
    }

    // -----------------------------------------------------------------------
    // The keyed join
    // -----------------------------------------------------------------------

    /// A wider fixture: twelve documents, three chunks each, vectors spread
    /// around the unit circle so no two chunks score alike against a query.
    fn wide_fixture() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let mut rows: Vec<(i64, u32, [f32; 2], String)> = Vec::new();
        for doc in 1..=12i64 {
            for chunk in 0..3u32 {
                let angle = (doc as f32) * 0.5 + (chunk as f32) * 0.17;
                rows.push((doc, chunk, [angle.cos(), angle.sin()], format!("d{doc}c{chunk}")));
            }
        }
        let borrowed: Vec<(i64, u32, [f32; 2], &str)> =
            rows.iter().map(|(d, c, v, t)| (*d, *c, *v, t.as_str())).collect();
        setup(&borrowed)
    }

    #[test]
    fn the_keyed_join_agrees_with_the_filtered_scan() {
        // Both directions of the join must give the same answer: same ids,
        // same chunks, same scores, same text, same order — for a per-document
        // cap of one and of several, and for a k past the candidate count.
        let (engine, shadow, _dir) = wide_fixture();
        let sources: Vec<DocId> = [2i64, 5, 7, 11].into_iter().map(DocId::Int64).collect();
        let allowed: HashSet<DocId> = sources.iter().cloned().collect();
        let query = [0.3f32, -0.95];

        for (k, per_document) in [(3, 1), (5, 2), (100, 3), (1, 1)] {
            let options = SearchOptions { k, per_document, ..Default::default() };
            let scanned =
                vector_search(&engine, &shadow, &query, &options, Some(&allowed)).unwrap();
            let keyed = vector_search_among(&engine, &shadow, &query, &options, &sources).unwrap();
            assert_eq!(keyed, scanned, "k {k}, per_document {per_document}");
            assert!(!keyed.is_empty());
            assert!(keyed.iter().all(|h| allowed.contains(&h.id)));
        }
    }

    #[test]
    fn the_keyed_join_reads_only_the_named_documents() {
        let (engine, shadow, _dir) = wide_fixture();
        let options = SearchOptions { k: 100, per_document: 10, ..Default::default() };
        let hits = vector_search_among(&engine, &shadow, &[1.0, 0.0], &options, &[DocId::Int64(4)])
            .unwrap();
        assert_eq!(hits.len(), 3, "every chunk of the one document, nothing else");
        assert!(hits.iter().all(|h| h.id == DocId::Int64(4)));

        // No documents named: nothing read, nothing returned.
        assert!(
            vector_search_among(&engine, &shadow, &[1.0, 0.0], &options, &[]).unwrap().is_empty()
        );
        // A document with no chunks contributes nothing rather than failing.
        assert!(
            vector_search_among(&engine, &shadow, &[1.0, 0.0], &options, &[DocId::Int64(99)])
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn keyword_search_min_overlap_requires_that_many_distinct_terms() {
        // Doc 1 shares one term with the query, doc 2 shares two. At the
        // default gate both are candidates; at two, only the second is. On a
        // corpus of short documents this is the difference between a lexical
        // ranking that is noise and one that means "this really matches".
        let (engine, shadow, _dir) =
            setup(&[(1, 0, [1.0, 0.0], "the red apple"), (2, 0, [0.0, 1.0], "red and blue paint")]);
        let options = SearchOptions::default();
        let mut loose =
            ids(&keyword_search(&engine, &shadow, "red blue", &options, 1, None).unwrap());
        loose.sort_unstable();
        assert_eq!(loose, vec![1, 2]);

        let strict = keyword_search(&engine, &shadow, "red blue", &options, 2, None).unwrap();
        assert_eq!(ids(&strict), vec![2], "one shared term is no longer enough");
    }

    #[test]
    fn keyword_search_min_overlap_counts_distinct_terms_and_is_capped_by_the_query() {
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "red red red")]);
        let options = SearchOptions::default();

        // "red red" has one distinct term. A gate of 2 is held to that one, so
        // the single-word query is not gated to nothing...
        let capped = keyword_search(&engine, &shadow, "red red", &options, 2, None).unwrap();
        assert_eq!(ids(&capped), vec![1]);
        // ...and a chunk repeating one query term does not count it twice.
        assert!(
            keyword_search(&engine, &shadow, "red blue", &options, 2, None).unwrap().is_empty(),
            "three occurrences of one term are one distinct term"
        );
        // Zero is not a meaningful gate and behaves as one.
        let zero = keyword_search(&engine, &shadow, "red blue", &options, 0, None).unwrap();
        assert_eq!(ids(&zero), vec![1]);
    }

    #[test]
    fn keyword_search_with_an_admitted_set_ranks_only_admitted_sources() {
        // Every chunk shares the query term; the filter admitted 1 and 3.
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "red apple"),
            (2, 0, [0.0, 1.0], "red paint"),
            (3, 0, [0.0, 1.0], "red car"),
        ]);
        let allowed: HashSet<DocId> = [DocId::Int64(1), DocId::Int64(3)].into_iter().collect();
        let options = SearchOptions::default();
        let hits = keyword_search(&engine, &shadow, "red", &options, 1, Some(&allowed)).unwrap();
        let mut found = ids(&hits);
        found.sort_unstable();
        assert_eq!(found, vec![1, 3]);
    }

    #[test]
    fn keyword_search_with_an_empty_admitted_set_returns_nothing() {
        // A filter that admits nothing returns nothing. The early return for
        // an empty set is an equivalent mutant: without it the walk's
        // admission check excludes every chunk anyway, so no test tells the
        // two apart and it has no mutation row; it only saves the walk.
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "red apple")]);
        let nothing: HashSet<DocId> = HashSet::new();
        let options = SearchOptions::default();
        assert!(
            keyword_search(&engine, &shadow, "red", &options, 1, Some(&nothing))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn keyword_search_excludes_a_source_that_outscores_every_admitted_one() {
        // Doc 2 matches both terms in a short chunk and ranks first unfiltered;
        // with one slot and only doc 1 admitted, doc 1 takes it.
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "the board discussed a merger at length"),
            (2, 0, [0.0, 1.0], "merger confidential"),
        ]);
        let options = SearchOptions { k: 1, ..Default::default() };
        let query = "merger confidential";
        let unfiltered = keyword_search(&engine, &shadow, query, &options, 1, None).unwrap();
        assert_eq!(ids(&unfiltered), vec![2], "doc 2 out-scores doc 1");

        let allowed: HashSet<DocId> = [DocId::Int64(1)].into_iter().collect();
        let hits = keyword_search(&engine, &shadow, query, &options, 1, Some(&allowed)).unwrap();
        assert_eq!(ids(&hits), vec![1]);
    }

    #[test]
    fn weighted_fusion_lets_the_dense_rank_outvote_the_lexical_one() {
        // Doc 1: first by the dense half, twentieth by the lexical. Doc 2:
        // tenth by the dense half, third by the lexical. Under equal weights
        // the lexical half decides it; under 0.7/0.3 the dense half does.
        //
        //   equal:   doc 1 = 1/61 + 1/80 = 0.02889   doc 2 = 1/70 + 1/63 = 0.03016
        //   0.7/0.3: doc 1 = 0.7/61 + 0.3/80 = 0.01523   doc 2 = 0.7/70 + 0.3/63 = 0.01476
        let hit = |id: i64| Hit {
            id: DocId::Int64(id),
            score: 0.0,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let filler = |from: i64, n: i64| -> Vec<Hit> { (from..from + n).map(hit).collect() };

        let mut dense = vec![hit(1)];
        dense.extend(filler(100, 8));
        dense.push(hit(2));
        assert_eq!(dense.len(), 10);

        let mut lexical = filler(200, 2);
        lexical.push(hit(2));
        lexical.extend(filler(300, 16));
        lexical.push(hit(1));
        assert_eq!(lexical.len(), 20);

        let equal = weighted_reciprocal_rank_fusion(&[(&dense, 1.0), (&lexical, 1.0)], 2);
        assert_eq!(ids(&equal), vec![2, 1], "plain RRF: the lexical rank carries the day");
        // And plain RRF is exactly the equal-weight case, not merely close.
        let plain = reciprocal_rank_fusion(&[dense.clone(), lexical.clone()], 2);
        assert_eq!(plain, equal);

        let tilted = weighted_reciprocal_rank_fusion(&[(&dense, 0.7), (&lexical, 0.3)], 2);
        assert_eq!(ids(&tilted), vec![1, 2], "0.7/0.3: the dense rank does");

        // Only the ratio matters to the order.
        let scaled = weighted_reciprocal_rank_fusion(&[(&dense, 7.0), (&lexical, 3.0)], 2);
        assert_eq!(ids(&scaled), ids(&tilted));
    }

    #[test]
    fn a_zero_weight_switches_a_half_off_rather_than_admitting_it_at_zero() {
        let hit = |id: i64| Hit {
            id: DocId::Int64(id),
            score: 0.0,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let dense = vec![hit(1), hit(2)];
        let lexical = vec![hit(3), hit(2)];

        let fused = weighted_reciprocal_rank_fusion(&[(&dense, 1.0), (&lexical, 0.0)], 10);
        assert_eq!(ids(&fused), vec![1, 2], "doc 3 was only ever lexical evidence");
        assert!((fused[0].score - 1.0 / 61.0).abs() < 1e-6, "and doc 2 got no lexical share");
    }

    #[test]
    fn ranking_tolerates_a_nan_score() {
        // total_cmp keeps the sort well-defined; partial_cmp would make the
        // comparator inconsistent and the order undefined.
        let hits = vec![
            Hit {
                id: DocId::Int64(1),
                score: f32::NAN,
                chunk: 0,
                text: String::new(),
                source_oldest: None,
            },
            Hit {
                id: DocId::Int64(2),
                score: 0.5,
                chunk: 0,
                text: String::new(),
                source_oldest: None,
            },
        ];
        let out = rank_hits(hits, &SearchOptions::default());
        assert_eq!(out.len(), 2, "a NaN must not drop results or panic");
    }

    // -----------------------------------------------------------------------
    // Document identity (ADR-239)
    // -----------------------------------------------------------------------

    /// Test 17: two documents whose binary `_id`s differ only by subtype are
    /// two documents to the per-document cap and to fusion.
    #[test]
    fn two_binary_ids_of_one_byte_string_take_two_slots_and_fuse_as_two() {
        let (x, y) = (
            DocId::Binary { subtype: 4, bytes: vec![1; 16] },
            DocId::Binary { subtype: 0, bytes: vec![1; 16] },
        );
        let hit = |id: &DocId, score: f32| Hit {
            id: id.clone(),
            score,
            chunk: 0,
            text: String::new(),
            source_oldest: None,
        };
        let options = SearchOptions { k: 2, per_document: 1, ..Default::default() };
        let ranked = rank_hits(vec![hit(&x, 0.9), hit(&y, 0.8)], &options);
        assert_eq!(ranked.iter().map(|h| h.id.clone()).collect::<Vec<_>>(), [x.clone(), y.clone()]);

        let fused =
            reciprocal_rank_fusion(&[vec![hit(&x, 0.9), hit(&y, 0.8)], vec![hit(&y, 0.5)]], 10);
        assert_eq!(fused.len(), 2, "two documents, not one");
        assert_eq!(fused[0].id, y, "the one ranked by both halves leads");
    }

    /// **Each of the four builders of a hit fills in what its chunk was made from, from the record whose text it
    /// takes** (ADR-231): what drops a hit while a walk is owed judges that, so a builder that left it out would pass
    /// the removed text, by its own route alone.
    #[test]
    fn every_builder_of_a_hit_says_what_its_chunk_was_made_from() {
        /// Per document, what a builder's hit says.
        type Said = Vec<(i64, Option<Hlc>)>;
        let (engine, shadow, _dir) = setup(&[]);
        let made_from = [kimmy_core::Hlc::new(111, 0), kimmy_core::Hlc::new(222, 0)];
        for (source, vector, oldest) in
            [(1, [1.0, 0.0], made_from[0]), (2, [0.9, 0.1], made_from[1])]
        {
            let record = VectorRecord {
                source: DocId::Int64(source),
                chunk: 0,
                source_hlc: oldest,
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: oldest,
                source_oldest: Some(oldest),
                vector: vector.to_vec(),
                text: "shared words".into(),
                config: None,
                text_fp: None,
            };
            assert_eq!(engine.put_vectors(&shadow, &DocId::Int64(source), &[record]).unwrap(), 1);
        }
        let query = [1.0, 0.0];
        let options = SearchOptions::default();
        let sources = [DocId::Int64(1), DocId::Int64(2)];
        let graph = crate::index::HnswIndex::build(&engine, &shadow, Metric::Cosine, 2).unwrap();
        let by_builder = [
            ("the exact scan", vector_search(&engine, &shadow, &query, &options, None).unwrap()),
            (
                "the keyed join",
                vector_search_among_until(&engine, &shadow, &query, &options, &sources, None)
                    .unwrap(),
            ),
            (
                "the graph walk",
                graph.search_until(&engine, &shadow, &query, &options, None, None).unwrap(),
            ),
            (
                "the keyword walk",
                keyword_search(&engine, &shadow, "shared words", &options, 1, None).unwrap(),
            ),
        ];
        let found: Vec<(&str, Said)> = by_builder
            .into_iter()
            .map(|(builder, hits)| {
                let mut said: Said =
                    ids(&hits).into_iter().zip(hits.iter().map(|hit| hit.source_oldest)).collect();
                said.sort_unstable();
                (builder, said)
            })
            .collect();
        let each = vec![(1, Some(made_from[0])), (2, Some(made_from[1]))];
        assert_eq!(
            found,
            ["the exact scan", "the keyed join", "the graph walk", "the keyword walk"]
                .map(|builder| (builder, each.clone()))
                .to_vec(),
            "CLAIM: every builder's hits say what their chunks were made from"
        );
    }

    // -----------------------------------------------------------------------
    // Okapi BM25
    // -----------------------------------------------------------------------

    #[test]
    fn bm25_rare_term_outscores_common_term_in_equal_length_chunks() {
        // Five equal-length (4-token) chunks: "common" appears in 4/5 docs,
        // "rare" appears in 1/5 docs (doc 5, highest id so a tie would lose).
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "common alpha beta gamma"),
            (2, 0, [1.0, 0.0], "common delta epsilon zeta"),
            (3, 0, [1.0, 0.0], "common eta theta iota"),
            (4, 0, [1.0, 0.0], "common kappa lambda mu"),
            (5, 0, [1.0, 0.0], "rare nu xi omicron"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "common rare", &SearchOptions::default(), 1, None)
                .unwrap();
        assert_eq!(ids(&hits), vec![5, 1, 2, 3, 4], "rare term must beat common term");
        assert!(hits[0].score > hits[1].score, "rare IDF must strictly exceed common IDF");

        // Verify exact BM25 score when dl == avgdl == 4 and tf == 1:
        // TF factor simplifies to (k1 + 1) / (1 + k1) = 1.0, so score == idf.
        let expected_rare = bm25_idf(5, 1) as f32;
        let expected_common = bm25_idf(5, 4) as f32;
        assert!((hits[0].score - expected_rare).abs() < 1e-6);
        assert!((hits[1].score - expected_common).abs() < 1e-6);
    }

    #[test]
    fn bm25_term_frequency_increases_with_diminishing_returns() {
        // Every chunk has 12 tokens so dl == avgdl == 12, isolating TF saturation.
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "token a b c d e f g h i j k"),
            (2, 0, [1.0, 0.0], "token token b c d e f g h i j k"),
            (3, 0, [1.0, 0.0], "token token token token token token token token token token j k"),
            (
                4,
                0,
                [1.0, 0.0],
                "token token token token token token token token token token token k",
            ),
            (5, 0, [1.0, 0.0], "x1 x2 x3 x4 x5 x6 x7 x8 x9 x10 x11 x12"),
            (6, 0, [1.0, 0.0], "y1 y2 y3 y4 y5 y6 y7 y8 y9 y10 y11 y12"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "token", &SearchOptions::default(), 1, None).unwrap();
        assert_eq!(ids(&hits), vec![4, 3, 2, 1], "higher tf ranks higher");
        let s1 = hits[3].score;
        let s2 = hits[2].score;
        let s10 = hits[1].score;
        let s11 = hits[0].score;
        assert!(s11 > s10 && s10 > s2 && s2 > s1);
        assert!(
            (s2 - s1) > (s11 - s10),
            "TF saturation: marginal gain from 1->2 ({}) must exceed 10->11 ({})",
            s2 - s1,
            s11 - s10
        );
        assert!(
            s2 < 2.0 * s1,
            "TF saturation: tf=2 ({s2}) must be strictly less than 2 * score(tf=1) ({})",
            2.0 * s1
        );
    }

    #[test]
    fn bm25_shorter_document_outscores_longer_document_at_same_tf() {
        // Doc 1 has the lower _id so a tie (b = 0) would rank doc 1 first.
        let (engine, shadow, _dir) = setup(&[
            (
                1,
                0,
                [1.0, 0.0],
                "needle w1 w2 w3 w4 w5 w6 w7 w8 w9 w10 w11 w12 w13 w14 w15 w16 w17 w18 w19",
            ),
            (2, 0, [1.0, 0.0], "needle w1"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "needle", &SearchOptions::default(), 1, None).unwrap();
        assert_eq!(ids(&hits), vec![2, 1], "shorter document must win under b = 0.75");
        assert!(hits[0].score > hits[1].score);
    }

    #[test]
    fn bm25_small_corpus_and_universal_term_remain_strictly_positive() {
        // N = 1, df = 1
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "alpha beta")]);
        let hits =
            keyword_search(&engine, &shadow, "alpha", &SearchOptions::default(), 1, None).unwrap();
        assert_eq!(ids(&hits), vec![1]);
        assert!(hits[0].score.is_finite() && hits[0].score > 0.0, "score={}", hits[0].score);
        assert!((hits[0].score - bm25_idf(1, 1) as f32).abs() < 1e-6);

        // N = 2, df = 2: Lucene IDF keeps scores positive so length norm does
        // not invert the ranking.
        let (engine2, shadow2, _dir2) = setup(&[
            (1, 0, [1.0, 0.0], "alpha one two three four"),
            (2, 0, [1.0, 0.0], "alpha one"),
        ]);
        let hits2 = keyword_search(&engine2, &shadow2, "alpha", &SearchOptions::default(), 1, None)
            .unwrap();
        assert_eq!(ids(&hits2), vec![2, 1], "shorter chunk still wins when df == N");
        assert!(hits2[0].score.is_finite() && hits2[0].score > 0.0);
        assert!(hits2[1].score.is_finite() && hits2[1].score > 0.0);
        assert!(hits2[0].score > hits2[1].score);
    }

    #[test]
    fn bm25_allowed_filter_isolates_corpus_statistics() {
        // Disallowed documents contain many occurrences of "rare" and long
        // filler text that would alter N, avgdl, and df if they leaked.
        let (full_engine, full_shadow, _d1) = setup(&[
            (1, 0, [1.0, 0.0], "common alpha"),
            (2, 0, [1.0, 0.0], "rare beta"),
            (3, 0, [1.0, 0.0], "common gamma delta epsilon"),
            (
                10,
                0,
                [1.0, 0.0],
                "rare p1 p2 p3 p4 p5 p6 p7 p8 p9 p10 p11 p12 p13 p14 p15 p16 p17 p18 p19",
            ),
            (
                11,
                0,
                [1.0, 0.0],
                "rare q1 q2 q3 q4 q5 q6 q7 q8 q9 q10 q11 q12 q13 q14 q15 q16 q17 q18 q19",
            ),
            (
                12,
                0,
                [1.0, 0.0],
                "rare r1 r2 r3 r4 r5 r6 r7 r8 r9 r10 r11 r12 r13 r14 r15 r16 r17 r18 r19",
            ),
            (
                13,
                0,
                [1.0, 0.0],
                "rare s1 s2 s3 s4 s5 s6 s7 s8 s9 s10 s11 s12 s13 s14 s15 s16 s17 s18 s19",
            ),
        ]);
        let (iso_engine, iso_shadow, _d2) = setup(&[
            (1, 0, [1.0, 0.0], "common alpha"),
            (2, 0, [1.0, 0.0], "rare beta"),
            (3, 0, [1.0, 0.0], "common gamma delta epsilon"),
        ]);

        let allowed: HashSet<DocId> =
            [DocId::Int64(1), DocId::Int64(2), DocId::Int64(3)].into_iter().collect();
        let options = SearchOptions::default();
        let filtered =
            keyword_search(&full_engine, &full_shadow, "common rare", &options, 1, Some(&allowed))
                .unwrap();
        let isolated =
            keyword_search(&iso_engine, &iso_shadow, "common rare", &options, 1, None).unwrap();
        assert_eq!(
            filtered, isolated,
            "excluded chunks must not alter N, avgdl, or df of admitted chunks"
        );
        assert_eq!(ids(&filtered)[0], 2, "rare still leads inside the admitted tenant");
    }

    #[test]
    fn bm25_min_overlap_counts_single_term_admitted_chunks_in_corpus_stats() {
        // Doc 1 matches both query terms (candidate at min_overlap = 2).
        // Docs 2 and 3 match only "alpha" (excluded from results, MUST count in
        // N, avgdl, and df("alpha")). Doc 4 matches neither (MUST count in N, avgdl).
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "alpha beta"),
            (2, 0, [1.0, 0.0], "alpha w1 w2 w3 w4 w5 w6 w7 w8 w9"),
            (3, 0, [1.0, 0.0], "alpha x1"),
            (4, 0, [1.0, 0.0], "gamma delta"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "alpha beta", &SearchOptions::default(), 2, None)
                .unwrap();
        assert_eq!(ids(&hits), vec![1], "only doc 1 clears min_overlap = 2");

        // Exact BM25 with N = 4, total_len = 2 + 10 + 2 + 2 = 16, avgdl = 4.0,
        // df(alpha) = 3, df(beta) = 1, dl(doc1) = 2, tf = 1 for both.
        let avgdl = 16.0 / 4.0;
        let dl_norm = BM25_K1 * (1.0 - BM25_B + BM25_B * (2.0 / avgdl));
        let tf_part = (BM25_K1 + 1.0) / (1.0 + dl_norm);
        let expected = ((bm25_idf(4, 3) + bm25_idf(4, 1)) * tf_part) as f32;
        assert!(
            (hits[0].score - expected).abs() < 1e-6,
            "got {}, expected {expected}",
            hits[0].score
        );

        // Contrast against the buggy score that only counts candidate chunks
        // (N = 1, avgdl = 2.0, df = 1 for both).
        let wrong_if_candidates_only = (2.0 * bm25_idf(1, 1)) as f32;
        assert!(
            (hits[0].score - wrong_if_candidates_only).abs() > 0.1,
            "corpus stats must include non-candidate admitted chunks"
        );
    }

    #[test]
    fn bm25_empty_chunks_do_not_affect_corpus_stats() {
        let (with_empty, shadow_empty, _d1) = setup(&[
            (1, 0, [1.0, 0.0], "alpha beta"),
            (2, 0, [1.0, 0.0], "   !!! ---   "),
            (3, 0, [1.0, 0.0], "gamma delta"),
        ]);
        let (clean, shadow_clean, _d2) =
            setup(&[(1, 0, [1.0, 0.0], "alpha beta"), (3, 0, [1.0, 0.0], "gamma delta")]);
        let options = SearchOptions::default();
        assert_eq!(
            keyword_search(&with_empty, &shadow_empty, "alpha", &options, 1, None).unwrap(),
            keyword_search(&clean, &shadow_clean, "alpha", &options, 1, None).unwrap()
        );
    }

    #[test]
    fn bm25_per_document_cap_and_deterministic_tie_breaking() {
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "alpha beta"),
            (1, 1, [1.0, 0.0], "alpha beta"),
            (2, 0, [1.0, 0.0], "alpha beta"),
            (3, 0, [1.0, 0.0], "alpha beta"),
        ]);

        let capped = keyword_search(
            &engine,
            &shadow,
            "alpha",
            &SearchOptions { k: 2, per_document: 1, ..Default::default() },
            1,
            None,
        )
        .unwrap();
        assert_eq!(ids(&capped), vec![1, 2]);
        assert_eq!(capped[0].chunk, 0);

        let multi = keyword_search(
            &engine,
            &shadow,
            "alpha",
            &SearchOptions { k: 3, per_document: 2, ..Default::default() },
            1,
            None,
        )
        .unwrap();
        assert_eq!(ids(&multi), vec![1, 1, 2]);
        assert_eq!(multi[0].chunk, 0);
        assert_eq!(multi[1].chunk, 1);

        // Two binary _ids differing only by subtype stay distinct (ADR-239).
        let (bin_engine, bin_shadow, _d2) = setup(&[]);
        let (x, y) = (
            DocId::Binary { subtype: 4, bytes: vec![7; 16] },
            DocId::Binary { subtype: 0, bytes: vec![7; 16] },
        );
        for source in [&x, &y] {
            let record = VectorRecord {
                source: source.clone(),
                chunk: 0,
                source_hlc: kimmy_core::Hlc::new(1, 0),
                source_node: kimmy_core::NodeId::from_bytes([0; 16]),
                source_epoch: kimmy_core::Epoch::ZERO,
                source_lives: Vec::new(),
                marker: false,
                set: kimmy_core::Hlc::new(1, 0),
                source_oldest: None,
                vector: vec![1.0, 0.0],
                text: "binary token".into(),
                config: None,
                text_fp: None,
            };
            bin_engine.put_vectors(&bin_shadow, source, &[record]).unwrap();
        }
        let bin_hits = keyword_search(
            &bin_engine,
            &bin_shadow,
            "binary",
            &SearchOptions { k: 2, per_document: 1, ..Default::default() },
            1,
            None,
        )
        .unwrap();
        assert_eq!(bin_hits.len(), 2, "distinct binary subtypes do not share a per_document slot");
        assert_eq!(bin_hits[0].id, y, "subtype 0 sorts before subtype 4 on tie");
        assert_eq!(bin_hits[1].id, x);
    }

    #[test]
    fn bm25_hydration_skips_missing_empty_set_and_disallowed_records() {
        let (engine, shadow, _dir) = setup(&[]);
        let oldest = kimmy_core::Hlc::new(42, 0);
        let live_source = DocId::Int64(1);
        let disallowed_source = DocId::Int64(2);
        let empty_source = DocId::Int64(3);

        let make_rec = |source: DocId, text: &str, source_oldest: Option<Hlc>| VectorRecord {
            source,
            chunk: 0,
            source_hlc: oldest,
            source_node: kimmy_core::NodeId::from_bytes([0; 16]),
            source_epoch: kimmy_core::Epoch::ZERO,
            source_lives: Vec::new(),
            marker: false,
            set: oldest,
            source_oldest,
            vector: vec![1.0, 0.0],
            text: text.into(),
            config: None,
            text_fp: None,
        };
        engine
            .put_vectors(
                &shadow,
                &live_source,
                &[make_rec(live_source.clone(), "live text", Some(oldest))],
            )
            .unwrap();
        engine
            .put_vectors(
                &shadow,
                &disallowed_source,
                &[make_rec(disallowed_source.clone(), "secret text", Some(oldest))],
            )
            .unwrap();
        let empty_marker = VectorRecord::empty_set(
            empty_source.clone(),
            kimmy_core::Stamp {
                hlc: oldest,
                node: kimmy_core::NodeId::from_bytes([0; 16]),
                epoch: kimmy_core::Epoch::ZERO,
            },
            oldest,
            None,
            Vec::new(),
            None,
            None,
        );
        engine.put_vectors(&shadow, &empty_source, &[empty_marker]).unwrap();

        let mut stored_by_source: HashMap<i64, DocId> = HashMap::new();
        engine
            .for_each_doc(&shadow, kimmy_storage::WalkScope::Request, |id, doc| {
                let rec: VectorRecord = bson::deserialize_from_document(doc).unwrap();
                if let DocId::Int64(n) = rec.source {
                    stored_by_source.insert(n, id);
                }
                Ok(true)
            })
            .unwrap();

        let winners = vec![
            ScoredCandidate {
                stored_id: DocId::String("nonexistent-chunk-key".into()),
                source: DocId::Int64(99),
                chunk: 0,
                score: 5.0,
            },
            ScoredCandidate {
                stored_id: stored_by_source[&3].clone(),
                source: empty_source,
                chunk: 0,
                score: 4.0,
            },
            ScoredCandidate {
                stored_id: stored_by_source[&2].clone(),
                source: disallowed_source,
                chunk: 0,
                score: 3.0,
            },
            // Stored slot now holds chunk 0 of doc 1, not doc 99 or chunk 7.
            ScoredCandidate {
                stored_id: stored_by_source[&1].clone(),
                source: DocId::Int64(99),
                chunk: 0,
                score: 2.5,
            },
            ScoredCandidate {
                stored_id: stored_by_source[&1].clone(),
                source: live_source.clone(),
                chunk: 7,
                score: 2.25,
            },
            ScoredCandidate {
                stored_id: stored_by_source[&1].clone(),
                source: live_source.clone(),
                chunk: 0,
                score: 2.0,
            },
        ];

        let allowed: HashSet<DocId> =
            [live_source, DocId::Int64(3), DocId::Int64(99)].into_iter().collect();
        let hits = hydrate_winners(&engine, &shadow, winners, Some(&allowed)).unwrap();
        assert_eq!(
            hits.len(),
            1,
            "missing, empty-set, disallowed, and mismatched-identity winners are skipped"
        );
        assert_eq!(hits[0].id, DocId::Int64(1));
        assert_eq!(hits[0].text, "live text");
        assert_eq!(hits[0].source_oldest, Some(oldest));
        assert_eq!(hits[0].score, 2.0);
    }

    #[test]
    fn bm25_exact_hand_calculated_score_pins_parameters() {
        // N = 3, dl(doc1) = 3, dl(doc2) = 9, dl(doc3) = 6 -> avgdl = 6.0, dl/avgdl = 0.5.
        // df("rust") = 1, tf(doc1, "rust") = 2.
        // With k1 = 1.2, b = 0.75, Lucene IDF:
        //   idf     = ln(1 + (3 - 1 + 0.5) / (1 + 0.5)) = ln(8/3) = 0.9808292530117262
        //   dl_norm = 1.2 * (1 - 0.75 + 0.75 * 0.5) = 0.75
        //   tf_part = (2 * 2.2) / (2 + 0.75) = 1.6
        //   score   = 1.6 * ln(8/3) = 1.569326804818762
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "rust rust alpha"),
            (2, 0, [1.0, 0.0], "gamma delta epsilon zeta eta theta iota kappa lambda"),
            (3, 0, [1.0, 0.0], "mu nu xi omicron pi rho"),
        ]);
        let hits =
            keyword_search(&engine, &shadow, "rust", &SearchOptions::default(), 1, None).unwrap();
        assert_eq!(ids(&hits), vec![1]);
        assert!(
            (hits[0].score - 1.569_326_8_f32).abs() < 1e-5,
            "got {}, expected 1.5693268",
            hits[0].score
        );
    }

    #[test]
    fn bm25_unicode_tokenization_matches_case_insensitively() {
        let (engine, shadow, _dir) = setup(&[
            (1, 0, [1.0, 0.0], "CAFÉ menu"),
            (2, 0, [1.0, 0.0], "ÜBER driver"),
            (3, 0, [1.0, 0.0], "İSTANBUL travel"),
        ]);
        let options = SearchOptions::default();
        assert_eq!(
            ids(&keyword_search(&engine, &shadow, "café", &options, 1, None).unwrap()),
            vec![1]
        );
        assert_eq!(
            ids(&keyword_search(&engine, &shadow, "über", &options, 1, None).unwrap()),
            vec![2]
        );
        assert_eq!(
            ids(&keyword_search(&engine, &shadow, "İstanbul", &options, 1, None).unwrap()),
            vec![3]
        );
    }

    #[test]
    fn bm25_k_zero_returns_empty_immediately() {
        let (engine, shadow, _dir) = setup(&[(1, 0, [1.0, 0.0], "alpha beta")]);
        let options = SearchOptions { k: 0, ..Default::default() };
        assert!(keyword_search(&engine, &shadow, "alpha", &options, 1, None).unwrap().is_empty());
    }

    #[test]
    fn bm25_scoring_and_hydration_loops_tick_the_request_deadline() {
        // Ten chunks: all ten contain "alpha", only two contain "beta".
        let rows: Vec<(i64, u32, [f32; 2], &str)> = (1..=10)
            .map(|id| (id, 0, [1.0, 0.0], if id <= 2 { "alpha beta" } else { "alpha filler" }))
            .collect();
        let (engine, shadow, _dir) = setup(&rows);

        // 1. Expired deadline aborts keyword_search.
        {
            let _guard = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO));
            let err = keyword_search(&engine, &shadow, "alpha", &SearchOptions::default(), 1, None)
                .expect_err("expired deadline must abort keyword_search");
            assert!(
                matches!(err, VectorError::Core(kimmy_core::Error::DeadlineExceeded))
                    || matches!(
                        err,
                        VectorError::Storage(kimmy_storage::StorageError::Core(
                            kimmy_core::Error::DeadlineExceeded
                        ))
                    ),
                "unexpected error: {err:?}"
            );
        }

        // 2. Expired deadline directly aborts hydrate_winners with Core(DeadlineExceeded).
        {
            let mut stored_id = None;
            engine
                .for_each_doc(&shadow, kimmy_storage::WalkScope::Request, |id, _| {
                    stored_id = Some(id);
                    Ok(false)
                })
                .unwrap();
            let winners = vec![ScoredCandidate {
                stored_id: stored_id.unwrap(),
                source: DocId::Int64(1),
                chunk: 0,
                score: 1.0,
            }];
            let _guard = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO));
            let err = hydrate_winners(&engine, &shadow, winners, None)
                .expect_err("expired deadline must abort hydrate_winners");
            assert!(
                matches!(err, VectorError::Core(kimmy_core::Error::DeadlineExceeded)),
                "expected VectorError::Core(DeadlineExceeded), got {err:?}"
            );
        }

        // 3. Scoring loop ticks once per candidate: holding scan rows (10) and
        // winners (k = 1) constant, 10 candidates vs 2 candidates adds 8 ticks.
        let k1 = SearchOptions { k: 1, ..Default::default() };
        let (hits_ten, looks_ten) = kimmy_core::deadline::looks_of(|| {
            keyword_search(&engine, &shadow, "alpha", &k1, 1, None).unwrap()
        });
        let (hits_two, looks_two) = kimmy_core::deadline::looks_of(|| {
            keyword_search(&engine, &shadow, "beta", &k1, 1, None).unwrap()
        });
        assert_eq!(hits_ten.len(), 1);
        assert_eq!(hits_two.len(), 1);
        assert_eq!(
            looks_ten - looks_two,
            8,
            "scoring loop must tick once per candidate ({looks_ten} vs {looks_two})"
        );

        // 4. Hydration loop ticks once per winner: holding scan rows (10) and
        // candidates (10) constant, k = 8 vs k = 1 adds 7 ticks.
        let k8 = SearchOptions { k: 8, ..Default::default() };
        let (hits_k8, looks_k8) = kimmy_core::deadline::looks_of(|| {
            keyword_search(&engine, &shadow, "alpha", &k8, 1, None).unwrap()
        });
        assert_eq!(hits_k8.len(), 8);
        assert_eq!(
            looks_k8 - looks_ten,
            7,
            "hydration loop must tick once per winner ({looks_k8} vs {looks_ten})"
        );
    }

    /// A copy takes no more rows than were counted for it, and knows two chunks of one document by the document.
    #[test]
    fn a_copy_holds_the_rows_it_was_planned_for_and_knows_two_chunks_of_a_document() {
        let (_engine, shadow, _dir) = setup(&[]);
        let cache = crate::IndexCache::new();
        let two_chunks_of_one = |sources: [i64; 2]| {
            let packing = cache.turn_to_pack(&shadow, 2).unwrap();
            let mut builder = PackedBuilder::new(&packing, 2, 2).unwrap();
            for id in sources {
                assert!(builder.push(&id.to_be_bytes(), DocId::Int64(id), 0, &[1.0, 2.0], 1.0));
            }
            assert!(!builder.push(b"9", DocId::Int64(9), 0, &[1.0, 2.0], 1.0), "none was counted");
            builder.finish(0, shadow.created).unwrap().has_multi_chunk
        };
        assert!(!two_chunks_of_one([1, 2]) && two_chunks_of_one([3, 3]));
        assert_eq!(cache.resident_bytes(), 0);
    }

    #[test]
    fn unique_top_k_matches_general_top_k_on_scores_ties_and_doc_id_variants() {
        let mut candidates: Vec<Hit> = Vec::new();
        // Mix Int64, String, and Binary DocIds with exact score ties and varied chunks.
        for i in 0..40i64 {
            let score = match i % 5 {
                0 => 0.75, // exact tie group
                1 => 0.50, // exact tie group
                2 => -0.25,
                3 => (i as f32) * 0.013,
                _ => 1.0 - (i as f32) * 0.007,
            };
            let id = match i % 3 {
                0 => DocId::Int64(i),
                1 => DocId::String(format!("doc-{i:02}")),
                _ => DocId::Binary { subtype: 0, bytes: vec![i as u8, (i * 3) as u8] },
            };
            candidates.push(Hit {
                id,
                score,
                chunk: (i % 4) as u32,
                text: format!("t-{i}"),
                source_oldest: None,
            });
        }
        // Include NaN and -0.0 / +0.0 edge scores (unique DocIds).
        candidates.push(Hit {
            id: DocId::String("z-nan".into()),
            score: f32::NAN,
            chunk: 0,
            text: "nan".into(),
            source_oldest: None,
        });
        candidates.push(Hit {
            id: DocId::String("z-neg-zero".into()),
            score: -0.0,
            chunk: 0,
            text: "nz".into(),
            source_oldest: None,
        });
        candidates.push(Hit {
            id: DocId::String("z-pos-zero".into()),
            score: 0.0,
            chunk: 0,
            text: "pz".into(),
            source_oldest: None,
        });

        for k in [0, 1, 2, 5, 10, 25, 100] {
            for per_document in [1, 3] {
                let options = SearchOptions { k, metric: Metric::Cosine, per_document };
                let mut general: TopK<Hit> = TopK::new(&options);
                let mut unique: UniqueTopK<Hit> = UniqueTopK::new(k);
                for h in &candidates {
                    if general.would_consider(h.score) {
                        general.offer(h.clone());
                    }
                    if unique.would_consider(h.score) {
                        unique.offer(h.clone());
                    }
                }
                let got_general = general.into_hits();
                let got_unique = unique.into_items();
                assert_eq!(got_unique.len(), got_general.len(), "k={k} per_doc={per_document}");
                for (a, b) in got_unique.iter().zip(&got_general) {
                    assert_eq!(a.id, b.id, "id mismatch at k={k} per_doc={per_document}");
                    assert_eq!(a.chunk, b.chunk, "chunk mismatch at k={k}");
                    assert_eq!(
                        a.score.to_bits(),
                        b.score.to_bits(),
                        "score mismatch at k={k} per_doc={per_document}"
                    );
                }
            }
        }
    }
}
