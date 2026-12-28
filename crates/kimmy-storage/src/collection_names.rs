//! Which name a collection id stands for, and which background features its collection uses.
//!
//! An oplog entry names its collection by id, and the catalogue ([`tables::COLLECTIONS`]) is keyed by database and
//! name. Whoever reads the log therefore needs the way back from an id to a row, and needs it for every entry: a walk
//! of the catalogue there costs a JSON parse per collection per entry. This keeps the way back in memory, so that a
//! row is found by its id with one point read ([`Engine::collection_by_id`], [`Engine::row_by_id_in`]).
//!
//! **What is kept is where to look, never the answer.** The row is read from the caller's own snapshot, and is used
//! only where it carries the id that was asked for, so a name kept too long finds nothing and never another
//! collection's row. An id is derived from its database and name (`CollectionId::derive`), so its name does not change
//! while it stands, nor from one life of the name to the next.
//!
//! **The invariant.** Every id that stands in the catalogue *as committed at this instant* is here, under its own name.
//! [`WriteTxn::commit`] keeps it, under the writer, by order alone:
//!
//! 1. what the transaction wrote is added **before** the inner commit ([`CollectionNames::announce`]), with its
//!    features unknown where they change, so no reader can see a row before its name;
//! 2. what it removed is taken away **after** the inner commit has landed ([`CollectionNames::settle`]), with the count
//!    of removals raised, and the features of what it wrote are filled in. A commit that failed, or whose outcome is
//!    not known, settles nothing: a name kept for a row that is not there costs a point read that finds nothing.
//!
//! **A reader's snapshot is not this instant.** It can hold a collection dropped since, whose name is gone from here.
//! So a snapshot is opened with the count of removals taken just before it ([`Engine::newest_read`], [`Read`]), and
//! keeps it however long it is held. Where the id is not found and the count has
//! not moved, no name was taken away between the two, and the id does not stand in the snapshot. Where it has moved, the
//! snapshot itself is walked. A removal can send to that walk only the lookups under way while it lands, so its cost
//! follows the removals and not the entries read: an id that was dropped long ago, whose entries the log still holds, is
//! answered from here with no row read at all.
//!
//! **Beside the names, how many of them use a feature** ([`Users`]), so that a worker can be told that none does without
//! a question for each entry ([`Engine::none_used_since`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::RwLock;
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::Engine;
use crate::error::Result;
use crate::meta::CollectionMeta;
use crate::tables;
use kimmy_core::{CollectionId, OpKind};

/// A background feature whose worker reads the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feature {
    Vectors,
    Summaries,
}

impl Feature {
    /// Whether an entry of `kind` is for the feature's worker whatever its collection: a change of the configuration,
    /// which is what the worker learns of it from, and for summaries a drop.
    pub(crate) fn is_told_of(self, kind: OpKind) -> bool {
        match self {
            Feature::Vectors => kind == OpKind::ConfigureVectors,
            Feature::Summaries => {
                matches!(kind, OpKind::ConfigureSummaries | OpKind::DropCollection)
            }
        }
    }
}

/// The background features a collection's entries can concern.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Concerns {
    /// The collection has a vector configuration, `byo` included, and is not itself a vector collection.
    vectors: bool,
    /// The collection has a summary configuration, or holds the summaries of another.
    summaries: bool,
}

impl Concerns {
    fn of(meta: &CollectionMeta) -> Self {
        Self {
            vectors: meta.vector.is_some() && !kimmy_core::vector_meta::is_shadow(&meta.name),
            summaries: meta.summary.is_some() || kimmy_core::summary_meta::is_shadow(&meta.name),
        }
    }

    fn has(self, feature: Feature) -> bool {
        match feature {
            Feature::Vectors => self.vectors,
            Feature::Summaries => self.summaries,
        }
    }
}

/// What is kept of one id.
#[derive(Clone, Debug)]
pub(crate) struct Kept {
    name: Arc<(String, String)>,
    /// `None` where only the row can say: a commit that changes the answer is under way, or its outcome is not known.
    concerns: Option<Concerns>,
}

impl Kept {
    pub(crate) fn of(meta: &CollectionMeta) -> Self {
        Self {
            name: Arc::new((meta.db.clone(), meta.name.clone())),
            concerns: Some(Concerns::of(meta)),
        }
    }

    /// For a row that does not decode, kept under the id its name derives.
    fn unread(db: &str, name: &str) -> Self {
        Self { name: Arc::new((db.to_string(), name.to_string())), concerns: None }
    }

    pub(crate) fn name(&self) -> &Arc<(String, String)> {
        &self.name
    }

    /// Whether the collection's entries can concern `feature`: where only the row can say, they can.
    fn may_concern(&self, feature: Feature) -> bool {
        self.concerns.is_none_or(|concerns| concerns.has(feature))
    }
}

/// How many of the kept collections can concern one feature, and how often one of them ceased to. A peer's change that
/// is being applied counts as one that does, and at its end as one that ceased to ([`Arriving`]).
#[derive(Clone, Copy, Debug, Default)]
struct Users {
    standing: usize,
    arriving: usize,
    ceased: u64,
}

/// Held while a peer's change of a collection is applied. The change writes the catalogue in one commit and its entry in
/// another, and a stream that read between the two would see that a feature is off and not that its entry is still to
/// come. While this is held the streams go by the rows, and once more after it, as after a change made here.
pub(crate) struct Arriving<'a> {
    names: &'a CollectionNames,
    kind: OpKind,
}

impl<'a> Arriving<'a> {
    fn new(names: &'a CollectionNames, kind: OpKind) -> Self {
        names.0.write().told_of(kind, |users| users.arriving += 1);
        Self { names, kind }
    }
}

impl Drop for Arriving<'_> {
    fn drop(&mut self) {
        self.names.0.write().told_of(self.kind, |users| {
            users.arriving -= 1;
            users.ceased += 1;
        });
    }
}

/// The count of removals taken before a snapshot was opened ([`Read::seen`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RemovalsSeen(u64);

/// A snapshot in which a collection can be looked up by its id: a read transaction, and the count of removals as it was
/// before the transaction was opened (module documentation).
#[derive(Clone)]
pub(crate) struct Read {
    txn: Arc<redb::ReadTransaction>,
    seen: RemovalsSeen,
}

impl Read {
    /// What [`Engine::row_by_id_in`] asks for with a table of this snapshot.
    pub(crate) fn seen(&self) -> RemovalsSeen {
        self.seen
    }
}

impl std::ops::Deref for Read {
    type Target = redb::ReadTransaction;

    fn deref(&self) -> &redb::ReadTransaction {
        &self.txn
    }
}

#[derive(Default)]
struct Inner {
    ids: HashMap<CollectionId, Kept>,
    removals: u64,
    vectors: Users,
    summaries: Users,
}

impl Inner {
    fn users(&self, feature: Feature) -> Users {
        match feature {
            Feature::Vectors => self.vectors,
            Feature::Summaries => self.summaries,
        }
    }

    /// `change` the users of every feature whose worker is told of `kind`.
    fn told_of(&mut self, kind: OpKind, change: impl Fn(&mut Users)) {
        for (feature, users) in
            [(Feature::Vectors, &mut self.vectors), (Feature::Summaries, &mut self.summaries)]
        {
            if feature.is_told_of(kind) {
                change(users);
            }
        }
    }

    /// Keep `kept` under `id`, or nothing: the one place that changes `ids`, so that the users are always counted.
    fn set(&mut self, id: CollectionId, kept: Option<Kept>) {
        let held = self.ids.get(&id);
        for (feature, users) in
            [(Feature::Vectors, &mut self.vectors), (Feature::Summaries, &mut self.summaries)]
        {
            let may = |kept: Option<&Kept>| kept.is_some_and(|kept| kept.may_concern(feature));
            match (may(held), may(kept.as_ref())) {
                (false, true) => users.standing += 1,
                (true, false) => {
                    users.standing -= 1;
                    users.ceased += 1;
                }
                _ => {}
            }
        }
        match kept {
            Some(kept) => self.ids.insert(id, kept),
            None => self.ids.remove(&id),
        };
    }
}

/// The names of the standing collections by id (module documentation).
#[derive(Default)]
pub(crate) struct CollectionNames(RwLock<Inner>);

impl CollectionNames {
    /// Read the whole catalogue once, at open.
    pub(crate) fn load(
        collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    ) -> Result<Self> {
        let mut inner = Inner::default();
        for row in collections.iter()? {
            let (key, value) = row?;
            let (db, name) = key.value();
            let (id, kept) = match crate::codec::from_row::<CollectionMeta>(value.value()) {
                Ok(meta) => {
                    (meta.id, Kept { name: Kept::unread(db, name).name, ..Kept::of(&meta) })
                }
                Err(_) => (CollectionId::derive(db, name), Kept::unread(db, name)),
            };
            inner.set(id, Some(kept));
        }
        Ok(Self(RwLock::new(inner)))
    }

    /// Before the inner commit of a transaction that wrote these rows: their names, and no answer about their features
    /// where the one kept is another. Called under the writer.
    pub(crate) fn announce(&self, written: &HashMap<CollectionId, Kept>) {
        if written.is_empty() {
            return;
        }
        let mut inner = self.0.write();
        for (id, kept) in written {
            if inner
                .ids
                .get(id)
                .is_some_and(|held| held.name == kept.name && held.concerns == kept.concerns)
            {
                continue;
            }
            inner.set(*id, Some(Kept { name: Arc::clone(&kept.name), concerns: None }));
        }
    }

    /// After that commit has landed, and before the writer is let go.
    pub(crate) fn settle(
        &self,
        removed: HashSet<CollectionId>,
        written: HashMap<CollectionId, Kept>,
    ) {
        if removed.is_empty() && written.is_empty() {
            return;
        }
        let mut inner = self.0.write();
        if !removed.is_empty() {
            inner.removals += 1;
        }
        for id in removed {
            inner.set(id, None);
        }
        for (id, kept) in written {
            inner.set(id, Some(kept));
        }
    }

    /// The name kept for `id`, for a caller that holds the writer.
    pub(crate) fn name_of(&self, id: CollectionId) -> Option<Arc<(String, String)>> {
        self.find(id).0
    }

    /// Open a snapshot of `db`, the count of removals first. The one place that opens a [`Read`], so the order cannot be got
    /// wrong elsewhere.
    pub(crate) fn read(
        &self,
        db: &redb::Database,
    ) -> std::result::Result<Read, redb::TransactionError> {
        let seen = RemovalsSeen(self.0.read().removals);
        #[cfg(test)]
        seam::counted();
        Ok(Read { txn: Arc::new(db.begin_read()?), seen })
    }

    fn find(&self, id: CollectionId) -> (Option<Arc<(String, String)>>, RemovalsSeen) {
        let inner = self.0.read();
        (inner.ids.get(&id).map(|kept| Arc::clone(&kept.name)), RemovalsSeen(inner.removals))
    }

    /// Whether an entry of the collection `id` can concern `feature`: `false` where nothing stands under it.
    fn may_concern(&self, id: CollectionId, feature: Feature) -> bool {
        self.0.read().ids.get(&id).is_some_and(|kept| kept.may_concern(feature))
    }
}

#[cfg(test)]
impl CollectionNames {
    /// The invariant, held after every commit this crate's tests make ([`WriteTxn::commit`]): what is kept is the
    /// catalogue as it stands. A write of the catalogue that is not noted (`note_collection_written`,
    /// `note_collection_id_removed`) fails here. A row that does not decode is a test's own, and is passed over.
    pub(crate) fn assert_is_the_catalogue(&self, db: &redb::Database) {
        // Read whole at each commit, so not where a test builds a large catalogue a commit at a time.
        if self.0.read().ids.len() > 64 {
            return;
        }
        let txn = db.begin_read().unwrap();
        let stored = Self::load(&txn.open_table(tables::COLLECTIONS).unwrap()).unwrap();
        let (stored, kept) = (stored.0.read(), self.0.read());
        for (id, row) in stored.ids.iter().filter(|(_, row)| row.concerns.is_some()) {
            let held =
                kept.ids.get(id).unwrap_or_else(|| panic!("{:?} stands and is not kept", row.name));
            assert_eq!(held.name, row.name, "the name kept for a standing collection");
            assert_eq!(
                held.concerns, row.concerns,
                "what is kept of the features of {:?}",
                row.name
            );
        }
        for feature in [Feature::Vectors, Feature::Summaries] {
            let using = kept.ids.values().filter(|held| held.may_concern(feature)).count();
            assert_eq!(kept.users(feature).standing, using, "the users counted of {feature:?}");
        }
        for (id, held) in &kept.ids {
            assert!(stored.ids.contains_key(id), "{:?} is kept and does not stand", held.name);
        }
    }
}

impl Engine {
    /// The newest state, to read and to look collections up in.
    pub(crate) fn newest_read(&self) -> Result<Read> {
        Ok(self.collection_names.read(self.db())?)
    }

    /// The row of the collection `id` in the snapshot `collections` was opened in, or `None` where none stands there:
    /// one point read. `seen` is that snapshot's own ([`Read::seen`], module documentation).
    pub(crate) fn row_by_id_in(
        &self,
        collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
        seen: RemovalsSeen,
        id: CollectionId,
    ) -> Result<Option<CollectionMeta>> {
        let (name, now) = self.collection_names.find(id);
        if let Some(name) = name
            && let Some(raw) = collections.get((name.0.as_str(), name.1.as_str()))?
        {
            row_reads::note();
            let meta: CollectionMeta = crate::codec::from_row(raw.value())?;
            if meta.id == id {
                return Ok(Some(meta));
            }
        }
        if now == seen {
            return Ok(None);
        }
        walk_for_id(collections, id)
    }

    /// Find a collection by its internal id, in a snapshot of its own.
    ///
    /// Oplog entries carry the id, not the name, so any consumer of the log needs this to decide whether an entry is
    /// interesting. One point read, whatever the number of collections, and none for an id that no longer stands.
    pub fn collection_by_id(&self, id: CollectionId) -> Result<Option<CollectionMeta>> {
        let txn = self.newest_read()?;
        #[cfg(test)]
        seam::opened(self);
        self.row_by_id_in(&txn.open_table(tables::COLLECTIONS)?, txn.seen(), id)
    }

    /// Whether an entry of the collection `id` can be the embedding worker's to act on: `false` only where nothing
    /// stands under the id, or what does has no vector configuration, at the instant of the call. Reads no row.
    ///
    /// A worker that asks it of each entry it meets misses no feature turned on while it reads. The answer turns
    /// before the commit that turns the feature on is visible, so an entry judged under the old configuration was met
    /// before that commit landed, and its document is there for the scan the change of configuration owes; an entry
    /// written after the change is judged under the new one.
    pub fn may_concern_vectors(&self, id: CollectionId) -> bool {
        self.may_concern(id, Feature::Vectors)
    }

    /// [`Self::may_concern_vectors`] for the summary worker: `false` only where nothing stands under the id, or what
    /// does has no summary configuration and holds no other collection's summaries.
    pub fn may_concern_summaries(&self, id: CollectionId) -> bool {
        self.may_concern(id, Feature::Summaries)
    }

    pub(crate) fn may_concern(&self, id: CollectionId, feature: Feature) -> bool {
        self.collection_names.may_concern(id, feature)
    }

    /// How often a collection has ceased to use `feature`, for [`Self::none_used_since`].
    pub(crate) fn ceased_to_use(&self, feature: Feature) -> u64 {
        self.collection_names.0.read().users(feature).ceased
    }

    /// Whether no collection uses `feature`, nor has used it since [`Self::ceased_to_use`] answered `ceased`. One that is
    /// turned on counts from before its commit is visible, and one that was turned on and off again has ceased. A peer's
    /// change counts until its entry is in the log.
    pub(crate) fn none_used_since(&self, feature: Feature, ceased: u64) -> bool {
        let users = self.collection_names.0.read().users(feature);
        users.standing == 0 && users.arriving == 0 && users.ceased == ceased
    }

    /// To be held while a peer's entry of `kind`, a change of a collection, is applied.
    pub(crate) fn applying_change(&self, kind: OpKind) -> Arriving<'_> {
        Arriving::new(&self.collection_names, kind)
    }
}

/// The walk of a snapshot's catalogue for `id`: [`Engine::row_by_id_in`]'s answer where a name was taken away while the
/// lookup was under way, and nothing else's.
fn walk_for_id(
    collections: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    id: CollectionId,
) -> Result<Option<CollectionMeta>> {
    for row in collections.iter()? {
        let (_, value) = row?;
        row_reads::note();
        let meta: CollectionMeta = crate::codec::from_row(value.value())?;
        if meta.id == id {
            return Ok(Some(meta));
        }
    }
    Ok(None)
}

/// How many catalogue rows the lookups by id on this thread have decoded, for the tests that hold the number to one
/// whatever the number of collections.
pub mod row_reads {
    #[cfg(any(test, feature = "test-hooks"))]
    thread_local! {
        static READ: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn note() {
        #[cfg(any(test, feature = "test-hooks"))]
        READ.with(|read| read.set(read.get() + 1));
    }

    #[cfg(any(test, feature = "test-hooks"))]
    pub fn on_this_thread() -> u64 {
        READ.with(std::cell::Cell::get)
    }
}

/// Runs a step between a lookup's snapshot and its reads, on the thread that set it.
#[cfg(test)]
pub(crate) mod seam {
    use std::cell::RefCell;

    type Step = Box<dyn FnOnce(&crate::Engine)>;

    thread_local! {
        static BETWEEN: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
        static STEP: RefCell<Option<Step>> = const { RefCell::new(None) };
    }

    /// Run `step` once, in the next [`crate::Engine::collection_by_id`] of this thread, after its snapshot is open.
    pub(crate) fn after_the_snapshot(step: impl FnOnce(&crate::Engine) + 'static) {
        STEP.with(|held| *held.borrow_mut() = Some(Box::new(step)));
    }

    /// Run `step` once, in the next [`super::CollectionNames::read`] of this thread, after its count is taken and before its
    /// snapshot is opened.
    pub(crate) fn between_the_count_and_the_snapshot(step: impl FnOnce() + 'static) {
        BETWEEN.with(|held| *held.borrow_mut() = Some(Box::new(step)));
    }

    pub(super) fn counted() {
        if let Some(step) = BETWEEN.with(|held| held.borrow_mut().take()) {
            step();
        }
    }

    pub(super) fn opened(engine: &crate::Engine) {
        if let Some(step) = STEP.with(|held| held.borrow_mut().take()) {
            step(engine);
        }
    }
}
