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
//! - Something does: the snapshot taken just before the first commit that does landed, which is what the last durable
//!   commit left. redb reuses no page of its last durable state before the next durable commit, whoever reads it, and
//!   that commit frees them at its end. So the snapshot is let go inside it, once the disk has answered the sync
//!   ([`Kept::synced`]): held longer, it would keep the pages from the next commit, which would then write to space the
//!   file has not used, and a flush that does takes longer.
//!
//! What such a caller reads of the newest state beside it can then be ahead of it, and is safe only where being ahead
//! is. `flushed_reads_tests::every_reader_of_the_log_is_flushed_or_named_here` lists each and says why.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bson::Document;
use kimmy_core::{CollectionId, DocId};
use parking_lot::{Condvar, Mutex};

use crate::collection_names::{CollectionNames, Read};
use crate::engine::{Engine, Resolved};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;

/// The last flushed state, where the store's file backend can let it go ([`Self::synced`]).
#[derive(Default)]
pub(crate) struct Kept {
    slot: Mutex<Slot>,
    /// A durable commit whose sync the disk had answered has ended.
    ended: Condvar,
    /// A durable commit is being made, and has not written its header.
    flushing: AtomicBool,
    /// It has: the next sync is its last.
    header_written: AtomicBool,
}

#[derive(Default)]
struct Slot {
    /// From before the first commit that is not flushed becomes visible until the disk has the next durable one. `None`
    /// in between only where the snapshot could not be opened, and while `ending`.
    read: Option<Read>,
    /// The disk has answered the sync of a durable commit that has not returned.
    ending: bool,
}

impl Kept {
    /// The file's header is written. A commit of one phase, as these are, does so once, after its last page and before the
    /// sync that makes it durable. The syncs before that are of a file that grew, and redb makes those with its page state
    /// locked: a snapshot dropped there would wait for a reader that waits for that lock.
    pub(crate) fn header_written(&self) {
        if self.flushing.swap(false, Ordering::SeqCst) {
            self.header_written.store(true, Ordering::SeqCst);
        }
    }

    /// The disk has answered a sync. The snapshot is let go if it was the commit's last, and nothing is claimed for it:
    /// what landed counts as flushed when the commit has returned, as before, and a reader that comes in between waits
    /// for that.
    pub(crate) fn synced(&self) {
        if self.header_written.swap(false, Ordering::SeqCst) {
            let before = {
                let mut slot = self.slot.lock();
                slot.ending = slot.read.is_some();
                slot.read.take()
            };
            drop(before);
        }
    }

    /// The commit has returned, whatever came of it.
    fn commit_ended(&self) {
        self.flushing.store(false, Ordering::SeqCst);
        self.header_written.store(false, Ordering::SeqCst);
        self.slot.lock().ending = false;
        self.ended.notify_all();
    }

    fn let_go(&self) {
        let before = self.slot.lock().read.take();
        drop(before);
    }

    /// The snapshot, once no commit is about to end; `None` where none is kept then.
    fn read(&self) -> Option<Read> {
        let slot = self.slot.lock();
        if slot.ending {
            drop(slot);
            // The end of a commit, and no part of a flush: far under what a flush takes.
            return crate::engine::blocking(|| {
                let mut slot = self.slot.lock();
                while slot.ending {
                    self.ended.wait(&mut slot);
                }
                slot.read.clone()
            });
        }
        slot.read.clone()
    }
}

impl std::fmt::Debug for Kept {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kept").finish_non_exhaustive()
    }
}

/// Which commits are flushed, and the last flushed state while there is a later one. Written by whoever holds the
/// writer, and by nobody else.
pub(crate) struct FlushedReads {
    /// Commits that were not durable of themselves: raised before each becomes visible.
    landed: AtomicU64,
    /// What `landed` was at the last commit that was durable, which took every earlier one to the disk with it.
    durable: AtomicU64,
    /// The thread that holds the writer, or 0.
    writer: AtomicU64,
    /// The backend holds it weakly: the snapshot holds the store open, and the store its backend.
    kept: Arc<Kept>,
}

impl FlushedReads {
    pub(crate) fn new(kept: Arc<Kept>) -> Self {
        Self {
            landed: AtomicU64::new(0),
            durable: AtomicU64::new(0),
            writer: AtomicU64::new(0),
            kept,
        }
    }

    /// The calling thread has taken the writer, or is about to let it go.
    pub(crate) fn held_by_this_thread(&self, held: bool) {
        self.writer.store(if held { this_thread() } else { 0 }, Ordering::SeqCst);
    }

    /// A commit that is not durable of itself is about to be made. Before it, so that no reader can hold a snapshot
    /// with it in and find it uncounted, and so that what is kept here is without it. One that then fails leaves the
    /// count ahead until the next flush: a reader goes on being answered the state kept, which is still the flushed one.
    pub(crate) fn landing(&self, db: &redb::Database, names: &CollectionNames) {
        let landed = self.landed.load(Ordering::SeqCst);
        if landed == self.durable.load(Ordering::SeqCst) {
            // Under the writer and with every commit flushed, so this is exactly the last flushed state. Kept before the
            // count moves: a reader that finds the counts apart finds it. A failure keeps none, and a reader waits.
            self.kept.slot.lock().read = names.read(db).ok();
        }
        self.landed.store(landed + 1, Ordering::SeqCst);
    }

    /// `commit`, a durable one, made with the writer held. Where it succeeds, everything that landed is on the disk.
    pub(crate) fn flushing<T, E>(
        &self,
        commit: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        // Dropped after the counts have moved, and on an unwind: a reader that waits for the end finds them level.
        struct Ended<'a>(&'a Kept);
        impl Drop for Ended<'_> {
            fn drop(&mut self) {
                self.0.commit_ended();
            }
        }
        self.kept.flushing.store(true, Ordering::SeqCst);
        let ended = Ended(&self.kept);
        let committed = commit()?;
        #[cfg(test)]
        crate::engine::barrier_hooks::reach(crate::engine::barrier_hooks::Point::VisibleNotCounted);
        self.made_durable();
        drop(ended);
        Ok(committed)
    }

    /// A durable commit has succeeded, and the writer is still held: everything that landed is on the disk.
    fn made_durable(&self) {
        // The count before the snapshot is let go, and before anything that waited on this flush is woken: a stream told
        // of an entry never finds a snapshot from before it, and a reader that finds none kept finds the counts level.
        self.durable.store(self.landed.load(Ordering::SeqCst), Ordering::SeqCst);
        self.kept.let_go();
    }
}

#[cfg(test)]
impl Kept {
    pub(crate) fn lets_go_at_this_sync(&self) -> bool {
        self.header_written.load(Ordering::SeqCst)
    }
}

#[cfg(test)]
impl FlushedReads {
    pub(crate) fn landed_for_test(&self) -> u64 {
        self.landed.load(Ordering::SeqCst)
    }

    pub(crate) fn keeps_one_for_test(&self) -> bool {
        self.kept.slot.lock().read.is_some()
    }

    /// As if the snapshot could not be opened.
    pub(crate) fn keep_none_for_test(&self) {
        self.kept.let_go();
    }
}

fn is_absent<T>(found: &Result<T>) -> bool {
    matches!(found, Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })))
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
    /// module's note). What a write call, or a flush, had finished before this was called is always in it, and it is
    /// never older than one answered before. It waits for no flush, but for the end of one the disk has answered, or where
    /// the store would not open the snapshot.
    ///
    /// A caller that holds the writer is answered the newest state. What it decides goes into its own commit, which
    /// takes every earlier one to the disk first.
    pub(crate) fn consumer_read(&self) -> Result<Read> {
        Ok(self.consumer_read_or_newest()?.0)
    }

    /// [`Self::consumer_read`], and whether it is the newest state. What is kept of an answer until a count moves that
    /// moves as a commit lands may be kept only where it is: the count has moved already for what is not flushed.
    pub(crate) fn consumer_read_or_newest(&self) -> Result<(Read, bool)> {
        let reads = &self.flushed_reads;
        let newest = self.newest_read()?;
        // Read after the snapshot was taken: every commit in it is counted by now.
        let landed = reads.landed.load(Ordering::SeqCst);
        let flushed = || reads.durable.load(Ordering::SeqCst) >= landed;
        if flushed() || reads.writer.load(Ordering::SeqCst) == this_thread() {
            return Ok((newest, true));
        }
        if let Some(kept) = reads.kept.read() {
            return Ok((kept, false));
        }
        // Let go by a flush since the counts were read, or never kept because the store would not open a snapshot.
        if !flushed() {
            crate::engine::blocking(|| self.flush_what_landed(flushed))?;
        }
        Ok((newest, true))
    }

    /// [`Self::collection_by_id`] in flushed state: for what a stream decides of an entry it read there.
    pub fn flushed_collection_by_id(&self, id: CollectionId) -> Result<Option<CollectionMeta>> {
        let txn = self.consumer_read()?;
        self.row_by_id_in(&txn.open_table(tables::COLLECTIONS)?, txn.seen(), id)
    }

    /// [`Self::resolve`] in flushed state: for whoever goes on to read the log under the name, so that the name and what
    /// is read under it are of one state, or the name of an earlier one.
    pub fn flushed_resolve(&self, db: &str, name: &str) -> Result<Resolved> {
        self.resolve_in(&*self.consumer_read()?, db, name)
    }

    /// [`Self::flushed_resolve`] for a request. A client that was answered its own change of the name was answered after
    /// the flush. It can also have learned of a collection that another request, or another member, has only just made:
    /// its own creation was refused because the name exists, or a list showed it. So a name that only the newest state
    /// has is waited for, not answered as absent.
    pub fn resolve_to_follow(&self, db: &str, name: &str) -> Result<Resolved> {
        let found = self.flushed_resolve(db, name);
        if is_absent(&found) && self.resolve(db, name).is_ok() {
            self.wait_until_what_is_visible_is_flushed()?;
            return self.flushed_resolve(db, name);
        }
        found
    }

    /// Every commit that was visible when this was called is on the disk when it returns.
    pub fn wait_until_what_is_visible_is_flushed(&self) -> Result<()> {
        let landed = self.flushed_reads.landed.load(Ordering::SeqCst);
        let flushed = || self.flushed_reads.durable.load(Ordering::SeqCst) >= landed;
        if flushed() {
            return Ok(());
        }
        crate::engine::blocking(|| self.flush_what_landed(flushed))
    }

    /// [`Self::for_each_doc_or_undecodable`] in flushed state: for the subscriptions a webhook's pass delivers by.
    pub fn for_each_flushed_doc_or_undecodable<F>(
        &self,
        coll: &CollectionMeta,
        scope: crate::WalkScope,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(&[u8], Option<Document>) -> Result<bool>,
    {
        self.for_each_doc_or_undecodable_in(&*self.consumer_read()?, coll, scope, f)
    }

    /// [`Self::get`] in flushed state: the document an event shows, or is passed over for the want of.
    pub fn flushed_document(&self, coll: &CollectionMeta, id: &DocId) -> Result<Option<Document>> {
        Self::get_in(&*self.consumer_read()?, coll, id)
    }

    /// [`Self::vector_collection`] in flushed state, both rows of one read.
    pub fn flushed_vector_collection(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<CollectionMeta>> {
        let txn = self.consumer_read()?;
        if Self::row_in(&txn, db, name)?.vector.is_none() {
            return Ok(None);
        }
        Self::row_in(&txn, db, &kimmy_core::vector_meta::shadow_name(name)).map(Some)
    }

    /// [`Self::flushed_vector_collection`] for a request: a configuration that only the newest state has is waited for,
    /// as [`Self::resolve_to_follow`] waits for a name.
    pub fn vector_collection_to_follow(
        &self,
        db: &str,
        name: &str,
    ) -> Result<Option<CollectionMeta>> {
        let found = self.flushed_vector_collection(db, name);
        if (is_absent(&found) || matches!(found, Ok(None)))
            && matches!(self.vector_collection(db, name), Ok(Some(_)))
        {
            self.wait_until_what_is_visible_is_flushed()?;
            return self.flushed_vector_collection(db, name);
        }
        found
    }

    /// What a webhook's receiver is owed of the state this member holds without its changes: the tops
    /// ([`Self::state_held`]) and the time of the collection's mark for webhooks, of one flushed state. A receiver that
    /// keeps a token was told of them by it alone, so it is told of nothing a crash could take back.
    pub fn webhook_state_owed(
        &self,
        db: &str,
        name: &str,
    ) -> Result<(kimmy_core::VersionVector, Option<kimmy_core::Hlc>)> {
        let txn = self.consumer_read()?;
        let mark = match self.resolve_in(&txn, db, name) {
            Ok(resolved) => resolved.meta.mark.for_webhooks(),
            Err(crate::StorageError::Core(kimmy_core::Error::CollectionNotFound { .. })) => None,
            Err(e) => return Err(e),
        };
        Ok((Self::state_held_in(&txn)?, mark))
    }
}
