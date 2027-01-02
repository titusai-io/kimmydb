//! The bytes one aggregation holds, and the node-wide pool they come from (ADR-269,
//! which widens ADR-264).
//!
//! Every aggregation request carries **one** [`BufferBudget`], in
//! [`crate::aggregate::Limits`]. What the request holds is charged to it as it grows,
//! in an estimate of the bytes it takes parsed ([`held_bytes`]), by whoever holds it:
//!
//! - the source read, document by document, so a read that passes the limit stops at
//!   the document that passes it;
//! - each stage's input and its output while the stage runs (the input stays charged
//!   until the stage returns, so the peak of `$addFields` is input plus output);
//! - a `$group`'s buckets and the values its accumulators keep, a `$lookup`'s joined
//!   arrays, and what `$setWindowFields`, `$densify` and `$fill` buffer;
//! - the answer, as it is built.
//!
//! A charge that takes the request over its limit is refused with an
//! [`Error::ValueTooLarge`] (`413`) naming what held the memory, before the work that
//! would have filled it. A budget made with [`BufferBudget::pooled`] also reserves what
//! it holds from a [`MemoryPool`] shared by every aggregation on the node, and a charge
//! the pool cannot cover is refused with [`Error::MemoryBusy`] (`503`). A budget gives
//! its bytes back to the pool as they are released, and all of them when it is dropped,
//! so a request that fails, is cut by its deadline or panics returns them as well.
//!
//! The unit is the estimate of a parsed document's memory ([`held_bytes`]), not its BSON
//! size: a long string is charged about its BSON size, and a document of many small fields
//! what it costs (400 integer fields: 23 times their BSON). It is not a ceiling on resident
//! memory (the transient copies of an answer being built are beyond it), only a bound
//! proportional to it.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use bson::{Bson, Document};
use kimmy_core::{Error, Result};

pub use crate::expr::held::{ExpressionScope, NoWait};
use crate::expr::turns::{Share, Turns};

/// What a `Default` budget may hold at once: 1 GiB. A fallback for tests and for code that
/// embeds the library; **a member does not run on it**: `kimmyd` derives
/// `aggregate.memory_limit_bytes` and `aggregate.memory_pool_bytes` from the memory it runs
/// under (a pool of a tenth of it, a request half of the pool) and sets them at startup.
pub const DEFAULT_MEMORY_LIMIT_BYTES: usize = 1024 * 1024 * 1024;

/// What a `Default` node-wide pool holds: 2 GiB, twice [`DEFAULT_MEMORY_LIMIT_BYTES`]. The
/// same fallback, not what a member runs on.
pub const DEFAULT_MEMORY_POOL_BYTES: usize = 2 * DEFAULT_MEMORY_LIMIT_BYTES;

/// How a lease words its refusals: whose limit it is, and what the caller can do about a
/// request over it (`413`) or one the pool cannot cover (`503`).
///
/// An aggregation's is [`AGGREGATION`], which a lease from [`BufferBudget::lease`] uses. A
/// holder that is not an aggregation (a `find`'s index range) gives its own with
/// [`BufferBudget::lease_worded`], since the remedies of an aggregation are not its.
#[derive(Clone, Copy, Debug)]
pub struct Wording {
    /// Who holds the memory, in "the limit of N bytes {holder} may hold at once".
    pub holder: &'static str,
    /// What to do about a request over its limit.
    pub over_limit: &'static str,
    /// What to do about a request the pool cannot cover.
    pub pool_busy: &'static str,
}

/// The wording of an aggregation's refusals.
///
/// Only a leading `$match` narrows what the source reads (the executor reads the whole
/// collection otherwise, and charges it before any stage runs); a `$project`, `$limit` or
/// `$match` after it reduces what the later stages hold.
pub const AGGREGATION: Wording = Wording {
    holder: "one aggregation",
    over_limit: "a leading $match narrows what is read; $project, $limit or $match after it \
                 reduce what later stages hold; or raise aggregate.memory_limit_bytes",
    pool_busy: "a leading $match narrows what is read, and $project, $limit or $match after it \
                reduce what later stages hold",
};

/// What a pool is, in the refusals of the requests that draw on it: an operator reads there what
/// decides its size.
#[derive(Clone, Copy, Debug)]
pub struct Named {
    /// What it is a pool of, in "the node's pool of {memory}".
    pub memory: &'static str,
    /// What the limit of one request is, in "the limit of N bytes one aggregation may hold at
    /// once ({limit})".
    pub limit: &'static str,
    /// What its size is, in "({size}, N bytes, ..".
    pub size: &'static str,
}

/// The pool of aggregations, and of what else is held to it (ADR-269).
const AGGREGATIONS: Named = Named {
    memory: "aggregation memory",
    limit: "aggregate.memory_limit_bytes",
    size: "aggregate.memory_pool_bytes",
};

/// What expressions hold in a process nobody has told otherwise: 1 GiB for each thread that
/// evaluates one. A fallback for tests and for code that embeds the library, as
/// [`DEFAULT_MEMORY_LIMIT_BYTES`] is; `kimmyd` derives `aggregate.expression_memory_bytes`.
pub const DEFAULT_EXPRESSION_MEMORY_BYTES: usize = DEFAULT_MEMORY_LIMIT_BYTES;

/// The memory all the expressions a node evaluates may hold together
/// (`aggregate.expression_memory_bytes`): in the filter of a `find`, an update or a change stream,
/// in an update pipeline and in the stages of an aggregation, whose documents and results have a
/// pool of their own.
///
/// One request may have all of it while no other needs any: what an expression holds is a few
/// copies of parts of one document, and the largest documents need most of what a small member
/// has. Over it alone is `413`. Requests that need most of it have it one after the other
/// ([`Turns`]), and one whose turn does not come is refused `503`.
///
/// It is ambient, as the deadline is ([`kimmy_core::deadline`]): the handler puts it in force on
/// its thread with [`Self::scope`] for the synchronous work, and the evaluation finds it there.
#[derive(Clone, Debug, Default)]
pub struct ExpressionMemory(Option<Arc<Turns>>);

impl ExpressionMemory {
    /// `bytes` in all.
    pub fn new(bytes: usize) -> Self {
        ExpressionMemory(Some(Arc::new(Turns::new(bytes))))
    }

    /// What is drawn from now on by an expression on this thread is drawn from this, until the
    /// guard drops.
    pub fn scope(&self) -> ExpressionScope {
        ExpressionScope::enter(self)
    }

    /// The bytes in all.
    pub fn limit(&self) -> usize {
        self.0.as_ref().map_or(DEFAULT_EXPRESSION_MEMORY_BYTES, |turns| turns.cap())
    }

    /// The bytes drawn now.
    pub fn used(&self) -> usize {
        self.0.as_ref().map_or(0, |turns| turns.used())
    }

    /// Whether this is the fallback of a thread that was given none.
    pub(crate) fn is_fallback(&self) -> bool {
        self.0.is_none()
    }

    /// The account of one request.
    pub(crate) fn share(&self) -> Share {
        let fallback = || Arc::new(Turns::new(DEFAULT_EXPRESSION_MEMORY_BYTES));
        Share::new(self.0.clone().unwrap_or_else(fallback))
    }
}

/// The BSON size of `doc`, worked out without encoding it. What the 16 MiB per-value bounds
/// are held in; the budget charges [`held_bytes`].
pub fn doc_bytes(doc: &Document) -> usize {
    crate::expr::sizes::document_bytes(doc)
}

// ---------------------------------------------------------------------------------------
// The estimate of a parsed document's memory (ADR-269, the review's B2)
// ---------------------------------------------------------------------------------------
//
// The budget charges an estimate of what a document costs **parsed**, not its BSON size. A
// parsed `Document` is an `IndexMap<String, Bson>`: each field costs a bucket (hash, key
// `String`, a `Bson` slot as large as the largest variant), a share of the hash table, the
// key's heap block and whatever the value holds on the heap, and the tables grow by
// doubling. For a long string that is about its BSON size; for 400 integer fields it is 19
// times it. The estimate mirrors that layout from the types' own sizes (`size_of`), so it
// follows the `bson` crate if its layout changes, and `tests/held_calibration.rs` measures
// real documents with a counting allocator and fails when the estimate is below what they
// hold or more than 1.5 times it.

/// What the allocator really takes for a request of `n` bytes (glibc's rule: an 8-byte
/// header and 16-byte rounding, 32 bytes at least; a large block is mapped in whole pages).
#[inline]
pub(crate) const fn heap_block(n: usize) -> usize {
    match n {
        0 => 0,
        1..=24 => 32,
        25..=131_071 => (n + 8 + 15) & !15,
        _ => n.saturating_add(16 + 4095) & !4095,
    }
}

/// The buckets a hash table of `n` entries is made of, as `hashbrown` sizes it.
const fn table_buckets(n: usize) -> usize {
    match n {
        0 => 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => (n.saturating_mul(8) / 7 + 1).next_power_of_two(),
    }
}

/// The entries a table of `buckets` buckets holds before it grows (7/8 of them).
const fn table_capacity(buckets: usize) -> usize {
    if buckets <= 8 { buckets.saturating_sub(1) } else { buckets / 8 * 7 }
}

/// The heap a document of `n` fields takes for its table and its entries, whatever the
/// fields hold: `indices` (a `usize` and a control byte for each bucket, and a group of
/// control bytes) and the entries, reserved up to the table's capacity.
#[inline]
pub(crate) fn doc_frame(n: usize) -> usize {
    FRAMES.get(n).copied().unwrap_or_else(|| work_out_doc_frame(n))
}

/// That of most documents, worked out once: a sort asks for it with each document that it keeps.
const FRAMES: [usize; 32] = {
    let (mut of, mut n) = ([0; 32], 0);
    while n < of.len() {
        of[n] = work_out_doc_frame(n);
        n += 1;
    }
    of
};

const fn work_out_doc_frame(n: usize) -> usize {
    let buckets = table_buckets(n);
    if buckets == 0 {
        return 0;
    }
    let entry = 8 + std::mem::size_of::<String>() + std::mem::size_of::<Bson>();
    heap_block(buckets * 9 + 16) + heap_block(table_capacity(buckets) * entry)
}

/// The heap a value holds, beyond its slot (a `Bson` is as large as its largest variant,
/// and every value sits in one: a field's, an array element's).
// Always, and in a loop, not in a closure: most hold nothing, and a call is several times what it
// takes to see that.
#[inline(always)]
fn value_heap(value: &Bson) -> usize {
    match value {
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Boolean(_) | Bson::Null => 0,
        Bson::String(s) => heap_block(s.len()),
        Bson::Document(d) => doc_heap(d),
        Bson::Array(items) => array_heap(items),
        other => value_heap_of_a_rare_one(other),
    }
}

/// [`value_heap`] of a value that few documents have.
fn value_heap_of_a_rare_one(value: &Bson) -> usize {
    match value {
        Bson::JavaScriptCode(s) | Bson::Symbol(s) => heap_block(s.len()),
        Bson::Binary(b) => heap_block(b.bytes.len()),
        Bson::RegularExpression(r) => {
            heap_block(r.pattern.as_str().len()) + heap_block(r.options.as_str().len())
        }
        Bson::JavaScriptCodeWithScope(c) => heap_block(c.code.len()) + doc_heap(&c.scope),
        _ => 0,
    }
}

/// The heap an array of `items` takes: its elements' slots (a `Vec` grown by doubling, four
/// at the least) and what they hold.
fn array_heap(items: &[Bson]) -> usize {
    let slots = match items.len() {
        0 => 0,
        n => n.next_power_of_two().max(4),
    };
    let mut sum = heap_block(slots * std::mem::size_of::<Bson>());
    for value in items {
        sum = sum.saturating_add(value_heap(value));
    }
    sum
}

/// The heap a document takes, its own struct excluded: the frame, and for each field its
/// key and its value.
fn doc_heap(doc: &Document) -> usize {
    let mut sum = doc_frame(doc.len());
    for (key, value) in doc {
        sum = sum.saturating_add(heap_block(key.len())).saturating_add(value_heap(value));
    }
    sum
}

/// A safety margin over the layout above, in sixteenths: the allocator's fragmentation and
/// the slack of the tables of documents that were built field by field.
const HELD_MARGIN_SIXTEENTHS: usize = 2;

pub(crate) fn with_margin(bytes: usize) -> usize {
    bytes.saturating_add(bytes / 16 * HELD_MARGIN_SIXTEENTHS)
}

/// The estimate of the memory a parsed document holds: the document itself and everything
/// it points to, in one walk over its fields and their values, recursively over arrays and
/// nested documents. No serialisation. This is what the budget charges for a document.
pub fn held_bytes(doc: &Document) -> usize {
    with_margin(std::mem::size_of::<Document>().saturating_add(doc_heap(doc)))
}

/// The estimate for a value held on its own (an array element, a bucket key, a kept
/// accumulator value): its slot and what it holds.
pub fn held_bytes_bson(value: &Bson) -> usize {
    with_margin(std::mem::size_of::<Bson>().saturating_add(value_heap(value)))
}

/// [`held_bytes_bson`] of a value that is kept for long, its arrays at the room they have: those of
/// a request have none to spare, and a list of lists is counted at three times what it takes where
/// each is taken for one that grew.
pub fn kept_bytes(value: &Bson) -> usize {
    with_margin(std::mem::size_of::<Bson>().saturating_add(kept_heap(value)))
}

/// What [`kept_bytes`] counts beside the value's own place.
pub(crate) fn kept_heap(value: &Bson) -> usize {
    match value {
        Bson::Array(items) => {
            let slots = heap_block(items.capacity().saturating_mul(std::mem::size_of::<Bson>()));
            items.iter().fold(slots, |sum, item| sum.saturating_add(kept_heap(item)))
        }
        Bson::Document(doc) => kept_doc_heap(doc),
        other => value_heap(other),
    }
}

/// [`kept_heap`] of a document.
pub(crate) fn kept_doc_heap(doc: &Document) -> usize {
    doc.iter().fold(doc_frame(doc.len()), |sum, (key, value)| {
        sum.saturating_add(heap_block(key.len())).saturating_add(kept_heap(value))
    })
}

/// The block of an array of `len` elements that was copied or built to its length: what an
/// expression holds is counted so, where [`held_bytes_bson`] is for an array that grew by doubling.
pub(crate) fn slots(len: usize) -> usize {
    heap_block(len.saturating_mul(std::mem::size_of::<Bson>()))
}

/// The estimate for a value an expression has in hand: its slot and what it holds, its arrays as
/// long as they are ([`slots`]).
pub(crate) fn in_hand_bytes(value: &Bson) -> usize {
    in_hand_of_heap(in_hand_heap(value))
}

/// The estimate for the elements of an array an expression walks.
pub(crate) fn in_hand_array_bytes(items: &[Bson]) -> usize {
    in_hand_of_heap(in_hand_items(items))
}

/// [`in_hand_bytes`] of a value whose heap is known.
pub(crate) fn in_hand_of_heap(heap: usize) -> usize {
    with_margin(std::mem::size_of::<Bson>().saturating_add(heap))
}

/// The heap of a value whose arrays are as long as they are.
pub(crate) fn in_hand_heap(value: &Bson) -> usize {
    match value {
        Bson::Array(items) => in_hand_items(items),
        Bson::Document(d) => d.iter().fold(doc_frame(d.len()), |sum, (key, value)| {
            sum.saturating_add(heap_block(key.len())).saturating_add(in_hand_heap(value))
        }),
        other => value_heap(other),
    }
}

fn in_hand_items(items: &[Bson]) -> usize {
    items.iter().fold(slots(items.len()), |sum, v| match v {
        // Most elements hold nothing.
        Bson::Int32(_) | Bson::Int64(_) | Bson::Double(_) | Bson::Null => sum,
        v => sum.saturating_add(in_hand_heap(v)),
    })
}

/// The estimate of the heap a field `name` holding `value` adds to a document: its key and
/// what its value holds. Its bucket is in the document's table, which is
/// [`held_frame_growth`]'s.
pub fn held_element(name: &str, value: &Bson) -> usize {
    with_margin(heap_block(name.len()).saturating_add(value_heap(value)))
}

/// The estimate of what the table of a document of `len` fields grows by when `added` fields
/// are put into it: nothing while the capacity it already has holds them, and a doubling
/// when it does not (which is as much as the table already holds). Worked out from the
/// document's length alone.
pub fn held_frame_growth(len: usize, added: usize) -> usize {
    with_margin(doc_frame(len.saturating_add(added)).saturating_sub(doc_frame(len)))
}

/// The estimate for a key kept in a hash set of byte keys (a `$group` index, an
/// `$addToSet` member's identity): the `Vec` header, its table share and its block.
pub fn held_set_key(len: usize) -> usize {
    with_margin(std::mem::size_of::<Vec<u8>>() + 2 * 9 + heap_block(len))
}

/// The estimate for an id in a hash set of `DocId`s (the admitted set of a filtered vector
/// search): its bucket and control byte, at the 16/7 buckets an id that a table has just before
/// it is full enough to double again (a table is never less than 7/16 full), and the heap of a
/// string or binary id.
pub fn held_doc_id(id: &kimmy_core::DocId) -> usize {
    use kimmy_core::DocId;
    let heap = match id {
        DocId::String(text) => heap_block(text.len()),
        DocId::Binary { bytes, .. } => heap_block(bytes.len()),
        DocId::ObjectId(_) | DocId::Int64(_) | DocId::Decimal128(_) => 0,
    };
    with_margin((std::mem::size_of::<DocId>() + 1) * 16 / 7 + heap)
}

/// The estimate of the block of a list with room for `n` values of `T`: what a list made to that
/// length takes, whatever its values hold beyond it.
pub fn held_slots<T>(n: usize) -> usize {
    with_margin(heap_block(n.saturating_mul(std::mem::size_of::<T>())))
}

/// The estimate of a value of `T` in a list, or a queue, that grows by doubling: two slots, since
/// such a list has room for twice what it holds just after it grew.
pub fn held_grown<T>() -> usize {
    2 * std::mem::size_of::<T>()
}

/// The estimate of an entry of `T` (a map's key and value together) in a hash table, whatever
/// the entry holds beyond it: its bucket and control byte at the 16/7 buckets an entry has in
/// a table that has just doubled.
pub fn held_entry<T>() -> usize {
    (std::mem::size_of::<T>() + 1) * 16 / 7
}

/// The estimate of a list of values some of which may be missing, made to its length: the slots
/// and what each value holds.
pub fn held_options(values: &[Option<Bson>]) -> usize {
    let heap = values.iter().flatten().fold(0usize, |sum, v| sum.saturating_add(value_heap(v)));
    held_slots::<Option<Bson>>(values.len()).saturating_add(with_margin(heap))
}

/// The estimate for a byte buffer of `len` bytes kept beside a document: the stored body a
/// write holds with the document it decoded from it (the `Vec` header and its block).
pub fn held_blob(len: usize) -> usize {
    with_margin(std::mem::size_of::<Vec<u8>>() + heap_block(len))
}

/// The estimate of a list of documents.
pub fn held_docs_bytes(docs: &[Document]) -> usize {
    docs.iter().fold(0usize, |sum, doc| sum.saturating_add(held_bytes(doc)))
}

/// The bytes an array of documents takes as a field's value, given each document's size:
/// the array's framing and, for each element, its type byte, its decimal index and a
/// terminator (as `expr::sizes` counts an array).
pub fn array_of_docs_bytes(sizes: impl IntoIterator<Item = usize>) -> usize {
    sizes.into_iter().enumerate().fold(5usize, |sum, (index, size)| {
        let digits = index.checked_ilog10().map_or(1, |d| d as usize + 1);
        sum.saturating_add(2 + digits).saturating_add(size)
    })
}

/// The BSON size of a list of documents.
pub fn docs_bytes(docs: &[Document]) -> usize {
    docs.iter().fold(0usize, |sum, doc| sum.saturating_add(doc_bytes(doc)))
}

/// How long a request that is not at the youngest end waits for the pool when nothing gives
/// it a deadline (a request served over HTTP always has one: `BufferBudget::wait_until`).
pub const POOL_WAIT_DEFAULT: Duration = Duration::from_secs(5);

/// The longest a waiting request sleeps before it looks at the pool again; a release wakes
/// it sooner.
const POOL_WAIT_SLICE: Duration = Duration::from_millis(5);

/// The requests that hold a reservation, in the order they first reserved (ADR-269).
#[derive(Debug, Default)]
struct Order {
    next: u64,
    holders: BTreeSet<u64>,
}

/// What gives a pool bytes back that a holder has no more use for: at least as many as it is asked for,
/// or none. Whether it did.
pub type TakeBack = Box<dyn Fn(usize) -> bool + Send + Sync>;

struct PoolInner {
    cap: usize,
    named: Named,
    take_back: Option<TakeBack>,
    used: AtomicUsize,
    /// Who holds a reservation, oldest first, and the wake-up for a request that waits.
    order: Mutex<Order>,
    freed: Condvar,
    /// Requests asleep in [`MemoryPool::wait_for_release`]: a release wakes them only when
    /// there are some, since waking is a system call that most releases (every key a `find`
    /// puts back) have nobody to answer.
    waiters: AtomicUsize,
    /// Charges refused for taking one request over its own limit, and charges refused
    /// because the pool was empty: what `/metrics` counts.
    limit_refusals: AtomicU64,
    pool_refusals: AtomicU64,
}

impl std::fmt::Debug for PoolInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let used = self.used.load(Ordering::Relaxed);
        write!(f, "{used} of {} bytes of {}", self.cap, self.named.memory)
    }
}

/// A byte total shared by every request of a kind on a node: the aggregations, or the pages of
/// documents. Cloning shares it.
#[derive(Clone, Debug)]
pub struct MemoryPool(Arc<PoolInner>);

impl MemoryPool {
    /// The pool of the aggregations, of `cap` bytes, none reserved.
    pub fn new(cap: usize) -> Self {
        Self::named(cap, AGGREGATIONS, None)
    }

    /// A pool of `cap` bytes, none reserved, that refusals call `named`. Where there is no room for a
    /// charge, `take_back` is asked for it before the charge waits or is refused.
    pub fn named(cap: usize, named: Named, take_back: Option<TakeBack>) -> Self {
        MemoryPool(Arc::new(PoolInner {
            cap,
            named,
            take_back,
            used: AtomicUsize::new(0),
            order: Mutex::new(Order::default()),
            freed: Condvar::new(),
            waiters: AtomicUsize::new(0),
            limit_refusals: AtomicU64::new(0),
            pool_refusals: AtomicU64::new(0),
        }))
    }

    /// The pool's size in bytes.
    pub fn cap(&self) -> usize {
        self.0.cap
    }

    /// The bytes reserved now.
    pub fn used(&self) -> usize {
        self.0.used.load(Ordering::Acquire)
    }

    /// Requests refused for passing their own limit, since the pool was made.
    pub fn limit_refusals(&self) -> u64 {
        self.0.limit_refusals.load(Ordering::Relaxed)
    }

    /// Requests refused because the pool had not the bytes, since the pool was made.
    pub fn pool_refusals(&self) -> u64 {
        self.0.pool_refusals.load(Ordering::Relaxed)
    }

    /// Reserve `bytes` if the pool has them; whether it did. Atomic, so two requests
    /// cannot both take the last of it.
    fn try_reserve(&self, bytes: usize) -> bool {
        let mut used = self.0.used.load(Ordering::Acquire);
        loop {
            let Some(total) = used.checked_add(bytes).filter(|total| *total <= self.0.cap) else {
                return false;
            };
            match self.0.used.compare_exchange_weak(
                used,
                total,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(now) => used = now,
            }
        }
    }

    /// Have as much given back as there has to be for `want` bytes. Whether it is worth another try.
    fn take_back(&self, want: usize) -> bool {
        self.0.take_back.as_ref().is_some_and(|take_back| {
            let free = self.0.cap.saturating_sub(self.used());
            want <= free || take_back(want - free)
        })
    }

    fn release(&self, bytes: usize) {
        // Saturating, so a pool that is somehow told to return more than it gave stops at
        // zero rather than wrapping to a number no request could ever reserve against.
        let mut used = self.0.used.load(Ordering::Acquire);
        loop {
            match self.0.used.compare_exchange_weak(
                used,
                used.saturating_sub(bytes),
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(now) => used = now,
            }
        }
        self.wake();
    }

    /// The requests asleep in the wait now.
    #[cfg(test)]
    pub(crate) fn waiters(&self) -> usize {
        self.0.waiters.load(Ordering::SeqCst)
    }

    /// Wake the requests that wait for the pool, if there are any.
    fn wake(&self) {
        if self.0.waiters.load(Ordering::SeqCst) > 0 {
            self.0.freed.notify_all();
        }
    }

    fn order(&self) -> MutexGuard<'_, Order> {
        self.0.order.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A place in the order for a request that is about to reserve for the first time.
    fn register(&self) -> u64 {
        let mut order = self.order();
        order.next += 1;
        order.next
    }

    /// `seq` holds a reservation now.
    fn hold(&self, seq: u64) {
        self.order().holders.insert(seq);
    }

    /// `seq` holds nothing now.
    fn unhold(&self, seq: u64) {
        self.order().holders.remove(&seq);
        self.wake();
    }

    /// Whether no request that holds a reservation is younger than `seq`: the one that is
    /// refused when the pool is full, where an older one waits.
    fn is_youngest(&self, seq: u64) -> bool {
        self.order().holders.last().is_none_or(|youngest| *youngest <= seq)
    }

    /// The requests that hold a reservation now.
    pub fn holders(&self) -> usize {
        self.order().holders.len()
    }

    /// Sleep until a release, or `slice` at the most.
    ///
    /// The count is raised before the wait begins, so a release after it is seen wakes the
    /// request; one that came between the request's look at the pool and the count is
    /// missed, and the slice is what bounds that.
    fn wait_for_release(&self, slice: Duration) {
        self.0.waiters.fetch_add(1, Ordering::SeqCst);
        let order = self.order();
        let _ = self.0.freed.wait_timeout(order, slice);
        self.0.waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
struct Inner {
    cap: usize,
    used: usize,
    pool: Option<MemoryPool>,
    /// How much of `used` the pool has been asked for and gave. Never over `used`: a
    /// charge the pool refused is in `used` (its lease gives it back) and not here.
    reserved: usize,
    /// This request's place in the pool's order, taken when it first asks the pool for bytes.
    seq: Option<u64>,
    /// When a request that waits for the pool gives up.
    wait_until: Option<Instant>,
}

impl Inner {
    /// Give the pool back what is no longer used.
    fn settle(&mut self) {
        if self.reserved > self.used {
            if let Some(pool) = &self.pool {
                pool.release(self.reserved - self.used);
            }
            self.reserved = self.used;
            self.leave_if_empty();
        }
    }

    /// A request that holds nothing is no holder.
    fn leave_if_empty(&self) {
        if self.reserved == 0
            && let (Some(pool), Some(seq)) = (&self.pool, self.seq)
        {
            pool.unhold(seq);
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Some(pool) = &self.pool {
            pool.release(self.reserved);
            if let Some(seq) = self.seq {
                pool.unhold(seq);
            }
        }
    }
}

/// A byte total shared by everything one aggregation holds. Cloning shares it.
#[derive(Clone, Debug)]
pub struct BufferBudget(Arc<Mutex<Inner>>);

impl Default for BufferBudget {
    fn default() -> Self {
        BufferBudget::new(DEFAULT_MEMORY_LIMIT_BYTES)
    }
}

impl BufferBudget {
    /// A budget of `cap` bytes, not yet charged, drawing on no pool.
    pub fn new(cap: usize) -> Self {
        BufferBudget(Arc::new(Mutex::new(Inner {
            cap,
            used: 0,
            pool: None,
            reserved: 0,
            seq: None,
            wait_until: None,
        })))
    }

    /// A budget of `cap` bytes that reserves what it holds from `pool`.
    pub fn pooled(cap: usize, pool: &MemoryPool) -> Self {
        BufferBudget(Arc::new(Mutex::new(Inner {
            cap,
            used: 0,
            pool: Some(pool.clone()),
            reserved: 0,
            seq: None,
            wait_until: None,
        })))
    }

    /// Where a request of this budget that finds the pool full and is not the youngest holder
    /// gives up waiting for it, and is refused (`503`). A request served over HTTP sets its
    /// own deadline here; without one the wait is [`POOL_WAIT_DEFAULT`].
    pub fn wait_until(&self, at: Instant) {
        self.inner().wait_until = Some(at);
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The cap in bytes.
    pub fn cap(&self) -> usize {
        self.inner().cap
    }

    /// The bytes charged now.
    pub fn used(&self) -> usize {
        self.inner().used
    }

    /// The bytes this budget has reserved from its pool now (zero with no pool).
    pub fn reserved(&self) -> usize {
        self.inner().reserved
    }

    /// An account on this budget, named `what` in a refusal.
    pub fn lease(&self, what: &'static str) -> Lease {
        self.lease_worded(what, AGGREGATION)
    }

    /// [`Self::lease`], whose refusals are worded by `wording` rather than an aggregation's.
    pub fn lease_worded(&self, what: &'static str, wording: Wording) -> Lease {
        Lease { budget: self.clone(), what, own: 0, wording }
    }
}

/// What one holder has charged; it gives the bytes back when dropped.
#[derive(Debug)]
pub struct Lease {
    budget: BufferBudget,
    what: &'static str,
    own: usize,
    wording: Wording,
}

impl Lease {
    /// Charge `bytes`; refused, without charging more, once the budget is over its cap
    /// (`413`) or the pool cannot cover it (`503`). The refused bytes stay on the lease
    /// and go back when it is dropped.
    pub fn charge(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let mut inner = self.budget.inner();
        inner.used = inner.used.saturating_add(bytes);
        self.own = self.own.saturating_add(bytes);
        if inner.used > inner.cap {
            if let Some(pool) = &inner.pool {
                pool.0.limit_refusals.fetch_add(1, Ordering::Relaxed);
            }
            let named = inner.pool.as_ref().map_or(AGGREGATIONS, |pool| pool.0.named);
            return Err(Error::ValueTooLarge {
                what: self.what,
                bytes: inner.used,
                max: inner.cap,
                limit: format!(
                    "limit of {} bytes {} may hold at once ({})",
                    inner.cap, self.wording.holder, named.limit
                ),
                remedy: self.wording.over_limit,
            });
        }
        let want = inner.used - inner.reserved;
        if let Some(pool) = inner.pool.clone()
            && want > 0
        {
            let seq = *inner.seq.get_or_insert_with(|| pool.register());
            // Oldest first (ADR-269): when the pool is full, the youngest holder is refused,
            // and an older one waits for bytes to be freed, until its deadline. A request that
            // alone would pass the whole pool is refused at once: waiting cannot help it.
            let give_up = inner.wait_until.unwrap_or_else(|| Instant::now() + POOL_WAIT_DEFAULT);
            while !pool.try_reserve(want) {
                // Before the youngest is refused, and at every wake-up of one that waits.
                if pool.take_back(want) {
                    continue;
                }
                // The wait is a synchronous sleep, which the request's deadline cannot cut
                // from outside: it looks at the deadline itself at every wake-up, and at the
                // node's stop (which `check` sees under a deadline scope, and this sees
                // without one). Either ends it with the error those answer, not as a refusal
                // of the pool: `503 timeout` or `503 node_stopping`. It is asked **before** the
                // bound of the budget is, since that bound is the request's own deadline when
                // there is one: a wait that reaches it is the deadline's answer.
                if kimmy_core::deadline::requests_are_stopped() {
                    return Err(Error::DeadlineExceeded);
                }
                kimmy_core::deadline::check()?;
                let now = Instant::now();
                if inner.used > pool.cap() || pool.is_youngest(seq) || now >= give_up {
                    // A holder that was younger may have been refused, and given its bytes
                    // back, since the pool was looked at: it is looked at once more (a
                    // release is made before its holder leaves the order, so one that made
                    // this request the youngest is seen here).
                    if inner.used <= pool.cap() && pool.try_reserve(want) {
                        break;
                    }
                    pool.0.pool_refusals.fetch_add(1, Ordering::Relaxed);
                    return Err(Error::MemoryBusy {
                        what: self.what,
                        bytes: want,
                        pool: pool.cap(),
                        in_use: pool.used(),
                        memory: pool.0.named.memory,
                        setting: pool.0.named.size,
                        remedy: self.wording.pool_busy,
                    });
                }
                pool.wait_for_release(POOL_WAIT_SLICE.min(give_up - now));
            }
            if inner.reserved == 0 {
                pool.hold(seq);
            }
            inner.reserved += want;
        }
        Ok(())
    }

    /// Charge `bytes` if they fit under the limit and in what the pool has free now. `false`: nothing is charged,
    /// and it is no refusal, since the holder goes on with what it has.
    pub fn charge_if_room(&mut self, bytes: usize) -> bool {
        let mut inner = self.budget.inner();
        let used = inner.used.saturating_add(bytes);
        if used > inner.cap {
            return false;
        }
        let want = used.saturating_sub(inner.reserved);
        if let Some(pool) = inner.pool.clone()
            && want > 0
        {
            let seq = *inner.seq.get_or_insert_with(|| pool.register());
            if !pool.try_reserve(want) {
                return false;
            }
            if inner.reserved == 0 {
                pool.hold(seq);
            }
            inner.reserved += want;
        }
        inner.used = used;
        self.own = self.own.saturating_add(bytes);
        true
    }

    /// Charge the estimate of the memory `doc` holds parsed ([`held_bytes`]).
    pub fn charge_doc(&mut self, doc: &Document) -> Result<()> {
        self.charge(held_bytes(doc))
    }

    /// Charge the estimate of each document in `docs`, stopping at the first
    /// refusal: the walk is as far as the budget goes, not the whole list.
    pub fn charge_docs(&mut self, docs: &[Document]) -> Result<()> {
        docs.iter().try_for_each(|doc| self.charge_doc(doc))
    }

    /// Give back `bytes` of what this lease charged (at most what it holds).
    pub fn release(&mut self, bytes: usize) {
        let bytes = bytes.min(self.own);
        if bytes == 0 {
            return;
        }
        let mut inner = self.budget.inner();
        inner.used = inner.used.saturating_sub(bytes);
        self.own -= bytes;
        inner.settle();
    }

    /// The same account under another name, for a holder that is handed what another charged
    /// (the answer is charged from the output of the pipeline, which the chain's end held):
    /// the bytes stay charged, and a refusal from now on names `what`.
    #[must_use]
    pub fn renamed(mut self, what: &'static str) -> Lease {
        self.what = what;
        self
    }

    /// What this account is named in a refusal.
    pub(crate) fn what(&self) -> &'static str {
        self.what
    }

    /// Another account on the same budget, named `what` in a refusal.
    pub(crate) fn beside(&self, what: &'static str) -> Lease {
        self.budget.lease_worded(what, self.wording)
    }

    /// What the budget has left before its limit.
    pub(crate) fn room(&self) -> usize {
        let inner = self.budget.inner();
        inner.cap.saturating_sub(inner.used)
    }

    /// Whether what this lease holds is reserved from `pool`.
    pub fn draws_on(&self, pool: &MemoryPool) -> bool {
        self.budget.inner().pool.as_ref().is_some_and(|of| Arc::ptr_eq(&of.0, &pool.0))
    }

    /// The bytes this lease holds.
    pub fn bytes(&self) -> usize {
        self.own
    }

    /// Change what the lease holds from `before` to `after` bytes: charges a growth,
    /// releases a shrink.
    pub fn resize(&mut self, before: usize, after: usize) -> Result<()> {
        if after >= before {
            self.charge(after - before)
        } else {
            self.release(before - after);
            Ok(())
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut inner = self.budget.inner();
        inner.used = inner.used.saturating_sub(self.own);
        inner.settle();
    }
}

/// What a stage's output is named in a refusal for the bytes it holds.
pub(crate) fn output_of(stage: &str) -> &'static str {
    match stage {
        "$project" => "the output of $project (with its input, still held)",
        "$addFields" | "$set" => "the output of $addFields (with its input, still held)",
        "$replaceRoot" | "$replaceWith" => {
            "the output of $replaceRoot (with its input, still held)"
        }
        "$unwind" => "the output of $unwind (with its input, still held)",
        "$sort" => "the sort keys of $sort (with its input, still held)",
        "$group" => "the buckets of $group (with its input, still held)",
        "$bucket" => "the buckets of $bucket (with its input, still held)",
        "$bucketAuto" => "the buckets of $bucketAuto (with its input, still held)",
        "$sortByCount" => "the buckets of $sortByCount (with its input, still held)",
        "$redact" => "the output of $redact (with its input, still held)",
        "$lookup" => "the output of $lookup (with its input, still held)",
        "$graphLookup" => "the output of $graphLookup (with its input, still held)",
        "$unionWith" => "the output of $unionWith (with its input, still held)",
        "$facet" => "the output of $facet (with its input, still held)",
        _ => "the output of a stage (with its input, still held)",
    }
}

/// What the state of a stage that holds its groups and not its input is named in a refusal
/// for the bytes it holds (ADR-270): the buckets of a `$group`, the heap of a `$sort` that
/// keeps the first documents, the reservoir of a `$sample`.
pub(crate) fn state_of(stage: &str) -> &'static str {
    match stage {
        "$group" => "the buckets of $group",
        "$bucket" => "the buckets of $bucket",
        "$sortByCount" => "the buckets of $sortByCount",
        "$sort" => "the heap of $sort",
        "$sample" => "the reservoir of $sample",
        _ => "the state of a stage",
    }
}

/// What a stage's input is named in a refusal for the bytes it holds.
pub(crate) fn input_of(stage: &str) -> &'static str {
    match stage {
        "$match" => "the input of $match",
        "$project" => "the input of $project",
        "$addFields" | "$set" => "the input of $addFields",
        "$replaceRoot" | "$replaceWith" => "the input of $replaceRoot",
        "$sort" => "the input of $sort",
        "$limit" => "the input of $limit",
        "$skip" => "the input of $skip",
        "$unwind" => "the input of $unwind",
        "$group" => "the input of $group",
        "$count" => "the input of $count",
        "$lookup" => "the input of $lookup",
        "$facet" => "the input of $facet",
        "$bucket" => "the input of $bucket",
        "$bucketAuto" => "the input of $bucketAuto",
        "$graphLookup" => "the input of $graphLookup",
        "$sortByCount" => "the input of $sortByCount",
        "$sample" => "the input of $sample",
        "$redact" => "the input of $redact",
        "$unionWith" => "the input of $unionWith",
        "$setWindowFields" => "the input of $setWindowFields",
        "$densify" => "the input of $densify",
        "$fill" => "the input of $fill",
        _ => "the input of a stage",
    }
}
