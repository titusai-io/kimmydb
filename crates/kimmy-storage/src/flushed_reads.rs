//! What a consumer of the oplog reads is on the disk (ADR-303).
//!
//! A commit under the coalesced durability class can be visible before it is flushed. A document read may show it: a
//! crash takes back a write whose sender still holds it, and catch-up brings it again. A change stream may not. Its
//! token names an arrival position and claims a witnessed vector, and a crash that took the entry back would hand the
//! position to another entry, one the client would then never be sent.
//!
//! So every consumer (a stream live, resumed or read from the start, a webhook, a durable cursor) takes its read
//! transaction from [`Engine::consumer_read`], which answers a snapshot that holds nothing but flushed commits. The
//! positions, the vector, the retention pass, the marks and the documents an event shows are then all of one flushed
//! state, with no position to compare at each reader.
//!
//! - Nothing waits for a flush: the newest snapshot, as before.
//! - Something does: the snapshot kept at the last commit that was durable. One is kept only while consumers ask, from
//!   the first that found a commit unflushed until [`KEEP_AFTER_USE`] after the last that did.
//! - Something does and none is kept: the caller waits for the flush, once.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::collection_names::{CollectionNames, Read};
use crate::engine::Engine;
use crate::error::Result;

/// How long after a consumer last met an unflushed commit a snapshot goes on being kept at each durable one.
const KEEP_AFTER_USE: Duration = Duration::from_secs(1);

/// Which commits are flushed, and the last flushed state while a consumer wants it. The counts and the snapshot are
/// written by whoever holds the writer, and by nobody else.
pub(crate) struct FlushedReads {
    /// Commits that were not durable of themselves: raised before each becomes visible.
    landed: AtomicU64,
    /// What `landed` was at the last commit that was durable, which took every earlier one to the disk with it.
    durable: AtomicU64,
    /// The thread that holds the writer, or 0.
    writer: AtomicU64,
    began: Instant,
    /// Until when a snapshot is kept at each durable commit, in milliseconds after `began`; 0 for not at all.
    wanted_until: AtomicU64,
    /// The state as the last durable commit left it, or none.
    kept: Mutex<Option<Read>>,
}

impl FlushedReads {
    pub(crate) fn new() -> Self {
        Self {
            landed: AtomicU64::new(0),
            durable: AtomicU64::new(0),
            writer: AtomicU64::new(0),
            began: Instant::now(),
            wanted_until: AtomicU64::new(0),
            kept: Mutex::new(None),
        }
    }

    fn now(&self) -> u64 {
        u64::try_from(self.began.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// The calling thread has taken the writer, or is about to let it go.
    pub(crate) fn held_by_this_thread(&self, held: bool) {
        self.writer.store(if held { this_thread() } else { 0 }, Ordering::SeqCst);
    }

    /// A commit that is not durable of itself is about to be made. Before it, so that no reader can hold a snapshot
    /// with it in and find it uncounted. One that then fails leaves the count ahead until the next flush, which
    /// costs a reader the kept snapshot or a wait and never shows it anything.
    pub(crate) fn landing(&self) {
        self.landed.fetch_add(1, Ordering::SeqCst);
    }

    /// A durable commit has succeeded, and the writer is still held: everything that landed is on the disk.
    pub(crate) fn made_durable(&self, db: &redb::Database, names: &CollectionNames) {
        let wanted = self.now() < self.wanted_until.load(Ordering::SeqCst);
        // Under the writer, so this is exactly the state the commit left. A failure keeps none, and a reader waits.
        let snapshot = if wanted { names.read(db).ok() } else { None };
        // Replaced before the count moves and before anything that waited on this flush is woken: a stream told of an
        // entry never finds a snapshot from before it.
        let before = std::mem::replace(&mut *self.kept.lock(), snapshot);
        self.durable.store(self.landed.load(Ordering::SeqCst), Ordering::SeqCst);
        drop(before);
    }
}

#[cfg(test)]
impl FlushedReads {
    pub(crate) fn landed_for_test(&self) -> u64 {
        self.landed.load(Ordering::SeqCst)
    }

    pub(crate) fn keeps_one_for_test(&self) -> bool {
        self.kept.lock().is_some()
    }
}

/// A number of this thread's own, never 0.
fn this_thread() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    thread_local! {
        static MINE: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
    }
    MINE.with(|mine| *mine)
}

impl Engine {
    /// A read transaction in which every commit is flushed: the newest state, or the last flushed one (see the
    /// module's note). What a write call, or a flush, had finished before this was called is always in it.
    ///
    /// A caller that holds the writer is answered the newest state, and never waits: the flush would need the writer
    /// it holds. What it decides goes into its own commit, which takes every earlier one to the disk first.
    pub(crate) fn consumer_read(&self) -> Result<Read> {
        let reads = &self.flushed_reads;
        let newest = self.newest_read()?;
        // Read after the snapshot was taken: every commit in it is counted by now.
        let landed = reads.landed.load(Ordering::SeqCst);
        if landed <= reads.durable.load(Ordering::SeqCst)
            || reads.writer.load(Ordering::SeqCst) == this_thread()
        {
            return Ok(newest);
        }
        let until = reads.now() + u64::try_from(KEEP_AFTER_USE.as_millis()).unwrap_or(u64::MAX);
        reads.wanted_until.store(until, Ordering::SeqCst);
        if let Some(kept) = reads.kept.lock().as_ref() {
            return Ok(kept.clone());
        }
        crate::engine::blocking(|| {
            self.flush_what_landed(|| reads.durable.load(Ordering::SeqCst) >= landed)
        })?;
        Ok(newest)
    }
}
