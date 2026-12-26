//! What a consumer of the log reads is on the disk (ADR-303, ADR-305).
//!
//! A change stream may not show what a crash could take back: its token names an arrival position and claims a witnessed
//! vector, and a crash that took the entry back would hand the position to another entry, one the client would then never
//! be sent. The same goes for a webhook and a durable cursor.
//!
//! **A commit is durable in the commit log before the database file shows it to anyone** (`crate::commit_log`), so the newest
//! state is a durable one, and that is what is read here. Every consumer (a stream live, resumed or read from the start, a
//! webhook, a durable cursor) still takes its read transaction from the one door, [`Engine::consumer_read`]: were a commit
//! ever visible before it is durable, this is what would have to answer an older state. The positions, the vector, the
//! retention pass, the marks and the documents an event shows are all of the one read.
//!
//! `flushed_reads_tests::every_reader_of_the_log_is_flushed_or_named_here` lists who reads past the door and says why.

use bson::Document;
use kimmy_core::{CollectionId, DocId};

use crate::collection_names::Read;
use crate::engine::{Engine, Resolved};
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;

impl Engine {
    /// A read transaction in which every commit is durable: the newest state (see the module's note).
    pub(crate) fn consumer_read(&self) -> Result<Read> {
        self.newest_read()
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
