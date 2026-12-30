//! Atomic filtered writes — find-modify-return and update/delete by filter —
//! inside one write transaction.
//!
//! # Why the match happens here rather than in a read pass
//!
//! Matching in a *read* transaction and writing afterwards is wrong whenever
//! the write depends on what was read: two callers claiming "exactly one"
//! pending job both see it and both claim it, and two callers incrementing
//! the same counter both read the same image and one increment is lost.
//!
//! redb has a single writer, so a match found *inside* the write transaction
//! cannot be taken by anyone else between the match and the commit. That makes
//! this atomic by construction, with no retry loop, no ABA window, and no
//! possibility of reporting "nothing matched" while something did.
//!
//! The cost is that the writer is held for the match as well as the commit. An
//! indexed filter adds microseconds; an unindexed one adds the whole collection
//! scan, and that blocks every other write on the node, as a sort over many matches
//! does. What bounds the worst case is the request's deadline, looked at per document,
//! which ends the scan with nothing written (ADR-266). How many documents match does
//! not: a sorted write holds the best match so far and no other (ADR-315).
//!
//! # Why the query language is not in this crate
//!
//! `kimmy-query` is a **dev-only** dependency here, deliberately — the engine
//! does storage, not semantics. So filtering, ordering and update operators
//! arrive as [`ModifySpec`], a set of pure functions over documents that the
//! caller supplies and this module calls *inside* the transaction. It is the
//! same shape as the guard [`crate::Engine::delete_guarded`] takes, one step
//! further: there the caller decides "still eligible?", here it also decides
//! "which one?" and "changed how?".
//!
//! # Why `update` and `delete` come through here too
//!
//! They used to match in a read pass and write afterwards, on the grounds
//! that "change everything matching" did not care which image it changed. It
//! did: the operators ran on the image the *read* pass returned, so two
//! concurrent `$inc`s on one document could both read `n = 5` and both store
//! `n = 6` — a lost update on a single node, against the documented
//! per-document atomicity (ADR-083). [`Engine::modify_where`] is the same
//! in-transaction body as [`Engine::find_and_modify`], applied to every match
//! instead of a chosen one, so the two cannot drift apart.

use std::cmp::Ordering;
use std::sync::Arc;

use bson::Document;
use kimmy_core::effects::{Effects, UpsertEffects};
use kimmy_core::key_ranges::KeyRanges;
use kimmy_core::{DocId, DocRecord, Hlc, MergePolicy, OpKind, OplogEntry, Stamp};
use redb::{ReadableDatabase, ReadableTable};

use crate::combiner::Combined;
use crate::docs::extract_id;
use crate::engine::{WriteTxn, WriterHolder, append_oplog, doc_range_after};
use crate::error::{Result, StorageError};
use crate::field_write::{self, Creation, FieldWriter};
use crate::meta::CollectionMeta;
use crate::state_memory::{Before, ORDINARY_STATE_BYTES, Preparation, of_a_match};
use crate::{Engine, codec, index, tables};

/// The most documents one transaction of a `multi: true` filtered write may be configured to
/// change ([`Engine::set_multi_chunk_docs`]), and so the most a filtered write holds at once.
///
/// They are all held, each with its stored body, while the single writer is. It bounds a
/// setting, and refuses no request.
pub const MAX_CHUNK_DOCS: usize = 10_000;

/// Documents a `multi: true` filtered write commits per transaction when
/// nothing configured otherwise (ADR-086).
///
/// The same order as the TTL per-pass cap: large enough that the per-commit
/// fsync is amortised across a thousand documents, small enough that the
/// single writer is released every few milliseconds of scanning.
pub const DEFAULT_MULTI_CHUNK_DOCS: usize = 1_000;

/// Where to look for candidate documents, in the engine's own terms.
///
/// The caller plans; this scans. Encoded byte ranges rather than a query type
/// keeps the crate boundary intact.
#[derive(Clone, Debug)]
pub enum Candidates {
    /// Every live document in the collection.
    Scan,
    /// Exactly these encoded document keys, looked up directly.
    ///
    /// What a filter pinning `_id` plans to. Without this variant an update
    /// by primary key — the commonest write there is — would scan the whole
    /// collection under the single writer to find one document.
    Keys(Vec<Vec<u8>>),
    /// The union of one index's key ranges, both bounds inclusive.
    Index {
        index_id: u32,
        ranges: KeyRanges,
        /// Whether the ranges intersect *both* ends, which is only sound while
        /// the index is not multikey. Re-checked inside this transaction; a
        /// multikey index falls back to a collection scan rather than silently
        /// losing documents — the same rule the read path follows, and the
        /// reason it must be re-read in the scanning snapshot.
        both_bounds: bool,
        /// Whether every range pins a complete index key (an equality on every
        /// field, or a `$in` on the last field behind equalities on the rest).
        ///
        /// Exact ranges are streamed straight off `INDEX_ENTRIES` in `_id`
        /// order inside the write transaction without gathering keys upfront
        /// or charging `KeyHold` (ADR-270, second addendum, item 11(b)).
        exact: bool,
    },
}

/// The document that an upsert inserts, and in a `field` collection its effects.
type Upsert = (Document, Option<UpsertEffects>);

/// What [`crate::Engine::prepare_creation`] made of an upsert, and the writer that it was made as.
pub(crate) struct Prepared {
    doc: Document,
    effects: UpsertEffects,
    made: (FieldWriter, Creation),
}

/// The most documents a write that shares its transaction with other requests may examine to find
/// the one it changes (ADR-301). A write that would examine more runs in a transaction of its own,
/// so that a filter with few matches does not hold up the requests that ride with it.
pub(crate) const MAX_COMBINED_EXAMINED: u64 = 64;

impl Candidates {
    /// Whether a write that looks here can share its transaction with other requests: by key, or
    /// by complete index keys, which are read one at a time, each of them a look-up of its own
    /// whether or not it leads to a document. A collection scan is not worth
    /// starting under [`MAX_COMBINED_EXAMINED`], and an inexact range gathers every key it covers
    /// before the first document is looked at.
    pub(crate) fn may_combine(&self) -> bool {
        match self {
            Candidates::Scan => false,
            Candidates::Keys(keys) => keys.len() as u64 <= MAX_COMBINED_EXAMINED,
            Candidates::Index { exact, ranges, .. } => {
                *exact && ranges.len() as u64 <= MAX_COMBINED_EXAMINED
            }
        }
    }
}

/// How [`Engine::collect_matches`] looks through the candidates.
struct Scan<'a> {
    keep: Keep,
    /// With [`Keep::First`], the scan also ends at the match with which they [take](of_a_match) this much, and before
    /// the one that the write's [hold](ModifySpec::match_hold) has no room for.
    until_bytes: usize,
    /// For a chunk that is not the first of its request.
    rest: Option<&'a Rest>,
    keep_bodies: bool,
    examine_at_most: Option<u64>,
}

/// What a filtered write of several chunks still has to look at: the document keys past `after`, up to `end`, without
/// what was inserted after `began`.
///
/// Clients that go on inserting as many documents in a turn of the writer as a chunk takes would
/// otherwise keep the write from ending, and once it has committed neither its deadline nor its
/// client ends it (ADR-192).
struct Rest {
    /// The last one that was written.
    after: Vec<u8>,
    /// The last one of the collection when the first chunk was written: every document that was
    /// there is at or before it.
    end: Vec<u8>,
    /// The clock when the first chunk was written. It is past the version of every document that
    /// was there, and one that is inserted here from then on has a newer one.
    began: Hlc,
}

/// Which of the documents that match [`Engine::collect_matches`] keeps.
#[derive(Clone, Copy)]
enum Keep {
    /// The first so many, in the order of the scan, which ends at the last of them.
    First(usize),
    /// The one that [`ModifySpec::compare`] puts before every other, and of those it does not
    /// separate the first in the order of the scan: what a stable sort of all of them puts first.
    /// Every candidate is looked at, and one match is held at a time.
    Best,
}

/// What [`Engine::collect_matches`] found.
struct Found {
    matches: Vec<Match>,
    examined: u64,
    /// The refusal of the first match the sort cannot read ([`ModifySpec::check_sortable`]).
    unsortable: Option<kimmy_core::Error>,
    /// The scan ended at [`Scan::examine_at_most`], so `matches` may lack some.
    gave_up: bool,
    /// The scan ended by what the matches take, so there may be more to find behind the last of them.
    filled: bool,
}

/// The keys that the ranges of an index hold, for the chunks that are made of them.
struct Gathered<'a> {
    /// In their order, each once.
    keys: Vec<Vec<u8>>,
    /// Until they are let go of, whichever way that comes about.
    _held: GivesBack<'a>,
}

/// The document [`Engine::choose`] picked.
enum Choice {
    One(Match),
    Nothing,
    /// More documents would have to be examined than the caller allows.
    GaveUp,
}

/// What the caller decides, as pure functions over documents.
pub trait ModifySpec {
    /// Whether this document is a candidate.
    ///
    /// An `Err` is the caller's refusal of this document — a filter's `$expr`
    /// that cannot be evaluated against it (ADR-206) — and fails the write as
    /// an `apply` error does: the chunk it is in is aborted whole, and a
    /// failure after an earlier chunk committed is
    /// [`StorageError::PartiallyApplied`].
    fn matches(&self, doc: &Document) -> kimmy_core::Result<bool>;

    /// Order for choosing among matches: the one before every other wins, and of those that
    /// are equal the first in the order of the scan.
    fn compare(&self, a: &Document, b: &Document) -> Ordering;

    /// Whether [`Self::compare`] orders anything. `false` is a write of the first match in
    /// the order of the scan, which is `_id` order for an index scan and storage order otherwise:
    /// the scan ends there, and the writer is held for no more than that.
    fn sorts(&self) -> bool {
        true
    }

    /// Whether a match can be ordered, asked of **every** match, before it is compared. An
    /// `Err` is the caller's refusal of the sort for this document, which fails the write before
    /// anything is written (the reference's 16746, for a sort that reads a position beside a
    /// field of that name). The default orders everything.
    fn check_sortable(&self, _doc: &Document) -> kimmy_core::Result<()> {
        Ok(())
    }

    /// The new document, or `None` to remove it.
    fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String>;

    /// Whether [`Self::apply`] changes a copy of the document, which is in memory twice then. A removal makes none, and a
    /// replacement comes with the request.
    fn changes_a_copy(&self) -> bool {
        true
    }

    /// The update as effects, for a document of a `field` collection: what `apply` changes,
    /// as writes the document's merge state can keep next to a concurrent write of another
    /// field. `None` (the default) for a replacement or a spec that has none: the post-image
    /// is then written as a replace. Called only for a `field` collection, with the document
    /// `apply` was given and the one it answered.
    fn effects(
        &self,
        _doc: &Document,
        _next: &Document,
    ) -> Option<std::result::Result<Effects, String>> {
        None
    }

    /// The creation of an upsert as effects, for a `field` collection: what makes `doc`, the
    /// document `upsert` answered. `None` (the default): `doc` is inserted as it is.
    fn upsert_effects(
        &self,
        _doc: &Document,
    ) -> Option<std::result::Result<kimmy_core::effects::UpsertEffects, String>> {
        None
    }

    /// Make [`ModifyOutcome::answer`] of the images in `outcome` and let go of them. It is asked in the writer's turn, for a
    /// match of more than 64 KiB: once the turn is over the next write has its images beside these. An `Err` refuses the
    /// write.
    fn answer(&self, _outcome: &mut ModifyOutcome) -> kimmy_core::Result<()> {
        Ok(())
    }

    /// The document to insert when nothing matched, if this is an upsert.
    fn upsert(&self) -> Option<std::result::Result<Document, String>>;

    /// The typed refusal behind a string that [`Self::apply`] or [`Self::upsert`]
    /// reported, when it has one that must reach the caller as itself and not as an
    /// `InvalidQuery`: a size limit keeps its status (`413`), whichever door writes.
    /// `None` for a string that is only a message.
    fn refusal_for(&self, _reported: &str) -> Option<kimmy_core::Error> {
        None
    }

    /// The version the caller expects the matched document to be at.
    ///
    /// `Some` makes the write conditional: a match at any other stamp — or
    /// no match at all, when the caller expected one — aborts the whole
    /// transaction with [`StorageError::Stale`]. Checked inside the write
    /// transaction, against the image about to be written, so there is no
    /// window between the check and the write.
    fn expected_stamp(&self) -> Option<Stamp> {
        None
    }

    /// With [`Self::expected_stamp`], for a `field` document: the hash of the merged state the
    /// caller read (the second half of an etag). A match at the stamp with another state is
    /// [`StorageError::Stale`] too.
    fn expected_state(&self) -> Option<kimmy_core::StateHash> {
        None
    }

    /// Where the document keys an index range gathers are charged, if the caller budgets
    /// them (ADR-270's second addendum).
    ///
    /// A write over an index range collects the key of every document the range files
    /// inside the transaction, before it reads one, and nothing bounds the range. Each key
    /// is [`KeyHold::take`]n as it is collected, so a refusal ends the gather at that key,
    /// with nothing written; [`KeyHold::give_all`] is called when the gather ends, on
    /// every path. A request of more documents than [`Engine::multi_chunk_docs`] gathers again
    /// for each so many, and calls it once for each gather, when the chunks made of it are
    /// written. `None`, the default, charges nothing.
    fn key_hold(&self) -> Option<&dyn crate::KeyHold> {
        None
    }

    /// Where the documents the write matches are charged, if the caller budgets them.
    ///
    /// A chunk holds up to [`Engine::multi_chunk_docs`] matched documents, each with its
    /// stored body, from the moment it matches until the chunk is written; a
    /// `find_and_modify` holds one, the best it has seen. The first is
    /// [`MatchHold::take`]n as it is kept, so a refusal ends the write before anything of the
    /// chunk is written; for each one after it [there has to be room](MatchHold::take_another),
    /// and where there is none the chunk ends with those it holds. [`MatchHold::give_all`] is
    /// called when the chunk ends, on every path, and when a better match takes the place of
    /// the one held.
    /// `None`, the default, charges nothing.
    fn match_hold(&self) -> Option<&dyn MatchHold> {
        None
    }
}

/// Where the documents a filtered write has matched are charged while it holds them.
pub trait MatchHold {
    /// One more document matched, and is held with `body` bytes of its stored image (none
    /// when the write does not keep it). A refusal ends the write's chunk with its error.
    fn take(&self, doc: &Document, body: usize) -> kimmy_core::Result<()>;
    /// The same for a document of a chunk that holds others. `false`: there is no room for it.
    /// It is not held, the chunk ends with the others, and the next one begins with it.
    fn take_another(&self, doc: &Document, body: usize) -> kimmy_core::Result<bool> {
        self.take(doc, body).map(|()| true)
    }
    /// Every document held is let go: the chunk is written, or has ended, or the one document
    /// held is replaced by another.
    fn give_all(&self);
}

/// What happened, and the images either side of it.
#[derive(Clone, Debug, Default)]
pub struct ModifyOutcome {
    /// The document as it was before, when something matched.
    pub before: Option<Document>,
    /// The document as it is now, absent when it was removed.
    pub after: Option<Document>,
    /// What [`ModifySpec::answer`] made of the two in the writer's turn. They are absent then.
    pub answer: Option<String>,
    pub matched: bool,
    /// Whether an existing document was written: changed or removed.
    ///
    /// `false` when the match's new image is byte for byte the stored one
    /// (ADR-208): nothing was written, minted, logged or published. `false`
    /// for an upsert that created the document too, which is `upserted`.
    pub modified: bool,
    pub upserted: Option<DocId>,
    /// The stamp the write produced, when it wrote anything.
    pub stamp: Option<Stamp>,
    /// The version identity the write produced (an etag under `field`), when it wrote anything.
    pub version: Option<kimmy_core::DocVersion>,
}

/// What one commit of a filtered write did ([`Engine::modify_chunk`]).
struct ModifiedChunk {
    matched: usize,
    /// To publish. None means every match was unchanged.
    entries: Vec<OplogEntry>,
    /// Where the next chunk goes on, `None` where this one found the last match.
    rest: Option<Rest>,
}

/// What a filtered write did, counted inside the transaction that did it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModifyManyOutcome {
    /// Documents the candidate scan looked at.
    pub examined: u64,
    /// Documents the spec matched.
    pub matched: u64,
    /// Documents written — replaced, or tombstoned when the spec removed them.
    ///
    /// A match whose new image is byte for byte the stored one is not
    /// written, and is counted in `matched` and not here (ADR-208).
    pub modified: u64,
    /// Write transactions the request cost — one per chunk that wrote
    /// something (ADR-086). Zero when nothing matched, and a chunk whose
    /// matches were all unchanged commits nothing and is not counted
    /// (ADR-208).
    pub commits: u64,
    /// The stamp of the last document written, when one was.
    ///
    /// One version names one document, so this is only *the* result when the
    /// request wrote one — the single-document form of `update` and `delete`,
    /// which is where a caller needs it for the conditional write that follows
    /// (ADR-084). A multi write reports it too, but it describes the last
    /// document of the last chunk and nothing else.
    pub stamp: Option<Stamp>,
    /// The version identity of the last document written (an etag under `field`).
    pub version: Option<kimmy_core::DocVersion>,
}

impl Engine {
    /// Change every matching document — or the first `stop_after` of them, in
    /// scan order — in write transactions of at most
    /// [`Engine::multi_chunk_docs`] documents each (ADR-086).
    ///
    /// Within a chunk the operators run on the image the write transaction
    /// holds, so there is no window between matching and writing for another
    /// writer to slip into, and a failure aborts the chunk whole: nothing of
    /// it is written, minted or published. Between chunks the writer is
    /// released; the next chunk resumes strictly after the last document key
    /// the previous one wrote, so a document is never visited twice and a
    /// writer that slips in between chunks is an ordinary concurrent writer.
    /// A failure in a later chunk leaves the earlier ones committed — the
    /// oplog reflects exactly what landed.
    ///
    /// Once a chunk has committed, the request is part done, and it keeps
    /// going rather than give up half way (ADR-192): the later chunks wait
    /// for the writer with no budget, and stop only if the node is past its
    /// drain deadline. Any failure after the first commit is
    /// [`StorageError::PartiallyApplied`], counting the committed chunks, so
    /// nothing that landed is answered as if it had not.
    ///
    /// A single-document request (`stop_after = Some(1)`) is one chunk of
    /// one, and behaves exactly as before.
    pub fn modify_where(
        &self,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
        stop_after: Option<usize>,
    ) -> Result<ModifyManyOutcome> {
        let chunk = self.multi_chunk_docs();
        // A request that stops after one document is a client's ordinary
        // write and is attributed as one; anything that may take a chunk is
        // a bulk, whatever it ends up matching (ADR-159). Decided from the
        // budget rather than from what matched, because the hold is bought
        // before the match is known.
        let holder = if stop_after == Some(1) { WriterHolder::Write } else { WriterHolder::Bulk };
        let mut outcome = ModifyManyOutcome::default();
        let mut rest: Option<Rest> = None;
        // The keys of an index range are gathered once for a whole chunk's worth of documents, also where these take
        // more commits. A chunk can be of one document, and the range of millions of keys. Keys that are not charged
        // are few, and go with the commit.
        let mut gathered: Option<Gathered<'_>> = None;
        let mut since_gathered = 0;

        loop {
            // This chunk's budget: the chunk size, or what is left of
            // `stop_after`, whichever is smaller.
            let remaining =
                stop_after.map_or(usize::MAX, |n| n.saturating_sub(outcome.matched as usize));
            let budget = remaining.min(chunk);
            if budget == 0 {
                break;
            }

            let continuing = outcome.commits > 0;
            #[cfg(test)]
            if continuing {
                crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::BetweenChunks);
            }
            // The request's deadline (ADR-266) is looked at before each chunk and on every
            // candidate a chunk's scan examines, until the first chunk has committed: a
            // request that has written something keeps going (ADR-192), so from then on
            // the deadline is set aside. A stop is a failure of the chunk it is in, which
            // aborts that chunk whole and, with nothing committed, writes nothing.
            let _suspended = continuing.then(kimmy_core::deadline::Deadline::suspend);
            let chunked = kimmy_core::deadline::check()
                .map_err(|e| (StorageError::from(e), 0))
                .and_then(|()| {
                    self.modify_chunk(
                        holder,
                        continuing,
                        coll,
                        candidates,
                        spec,
                        budget,
                        rest.as_ref(),
                        &mut gathered,
                    )
                });
            match chunked {
                Ok((examined, None)) => {
                    outcome.examined += examined;
                    break;
                }
                Ok((examined, Some(ModifiedChunk { matched, entries, rest: left }))) => {
                    outcome.examined += examined;
                    outcome.matched += matched as u64;
                    // A chunk whose matches were all unchanged wrote nothing
                    // and committed nothing (ADR-208): it is not a commit,
                    // and it leaves the last written stamp as it was.
                    if let Some(last) = entries.last() {
                        outcome.commits += 1;
                        outcome.modified += entries.len() as u64;
                        outcome.stamp = Some(last.stamp);
                        outcome.version = Some(crate::docs::version_of_entry(last));
                        // Published per chunk, after its commit: a
                        // subscriber sees a chunk whole before the next one
                        // begins.
                        self.publish(entries);
                    }

                    if left.is_none() {
                        break;
                    }
                    rest = left;
                    since_gathered += matched;
                    let charged = spec.key_hold().is_some_and(crate::KeyHold::is_charged);
                    if since_gathered >= chunk || !charged {
                        gathered = None;
                        since_gathered = 0;
                    }
                }
                // Before the first commit a failure is the request's whole
                // answer: nothing of it was written.
                Err((e, _)) if outcome.commits == 0 => return Err(e),
                // After it, what the earlier chunks wrote stands, is
                // published, and replicates, and the answer has to say so
                // (ADR-192). A commit whose outcome is unknown is counted
                // apart: it may be there, and may not.
                Err((e, in_doubt)) => {
                    return Err(StorageError::PartiallyApplied {
                        applied: crate::Applied::Modify {
                            matched: outcome.matched,
                            modified: outcome.modified,
                            commits: outcome.commits,
                            in_doubt,
                        },
                        cause: Box::new(e),
                    });
                }
            }
        }

        if outcome.matched == 0 && spec.expected_stamp().is_some() {
            // The caller expected a version to be there, and nothing was.
            return Err(StorageError::Stale { current: None });
        }
        Ok(outcome)
    }

    /// One chunk of [`Self::modify_where`]: match up to `budget` documents
    /// of the `rest`, or of all in the first chunk, change them, and commit. The chunk ends early
    /// where the documents take [`Engine::memory_of_a_commit`], as
    /// they are matched or as they are written, or their index entries end the
    /// commit ([`WriteTxn::ends_a_commit`]): the
    /// matches behind that are found by the next one. `None` when nothing
    /// (more) matched, which commits nothing. With, either way, how many
    /// documents the scan examined. No entries means
    /// every match was unchanged: the chunk is aborted, not committed, and
    /// the next one still resumes after its last match (ADR-208).
    ///
    /// `continuing` is whether the request has already committed a chunk,
    /// which decides how it waits for the writer (ADR-192). A failure comes
    /// with the number of documents whose write is in doubt: the chunk's, if
    /// its commit's outcome is unknown, and otherwise none.
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn modify_chunk<'s>(
        &self,
        holder: WriterHolder,
        continuing: bool,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &'s dyn ModifySpec,
        budget: usize,
        rest: Option<&Rest>,
        gathered: &mut Option<Gathered<'s>>,
    ) -> std::result::Result<(u64, Option<ModifiedChunk>), (StorageError, u64)> {
        fn none(e: impl Into<StorageError>) -> (StorageError, u64) {
            (e.into(), 0)
        }
        let txn =
            if continuing { self.begin_write_continuing(holder) } else { self.begin_write(holder) }
                .map_err(none)?;
        // The matches are let go of when the chunk is, the write of them included.
        let _given_back = GivesBackMatches(spec.match_hold());
        let scan = Scan {
            keep: Keep::First(budget),
            until_bytes: self.memory_of_a_commit(),
            rest,
            keep_bodies: true,
            examine_at_most: None,
        };
        let Found { matches, examined, filled, .. } =
            match self.collect_matches(&txn, coll, candidates, spec, scan, Some(gathered)) {
                Ok(found) => found,
                Err(e) => {
                    txn.abort().map_err(none)?;
                    return Err(none(e));
                }
            };

        if matches.is_empty() {
            // Nothing (more) matched: a no-op must not commit, mint or
            // publish.
            txn.abort().map_err(none)?;
            return Ok((examined, None));
        }

        let mut entries = Vec::with_capacity(matches.len());
        let mut matched = 0;
        let mut last_key = Ok(Vec::new());
        // Each is let go of when it is written: what is kept of it from then on is its entry.
        let mut unwritten = matches.into_iter();
        while let Some(found) = unwritten.next() {
            match self.modify_in_txn(&txn, coll, &found, spec) {
                Ok((_, entry)) => entries.extend(entry),
                Err(e) => {
                    txn.abort().map_err(none)?;
                    return Err(none(e));
                }
            }
            matched += 1;
            if unwritten.as_slice().is_empty() || txn.ends_a_commit() {
                last_key = extract_id(&found.doc).and_then(|id| crate::docs::doc_key(&id));
                break;
            }
        }
        // A write of one document has no next chunk, and does not pay for the question.
        let goes_on = holder == WriterHolder::Bulk
            && (matched == budget || filled || !unwritten.as_slice().is_empty());
        let left = last_key.and_then(|after| {
            let (end, began) = match rest {
                _ if !goes_on => return Ok(None),
                Some(rest) => (rest.end.clone(), rest.began),
                None => (last_doc_key(&txn, coll)?, self.clock_last()),
            };
            Ok(Some(Rest { after, end, began }))
        });
        let rest = match left {
            Ok(rest) => rest,
            Err(e) => {
                txn.abort().map_err(none)?;
                return Err(none(e));
            }
        };

        if entries.is_empty() {
            // Matched, and nothing changed: the same rule as nothing
            // matched, since the transaction holds no write (ADR-208).
            txn.abort().map_err(none)?;
            return Ok((examined, Some(ModifiedChunk { matched, entries, rest })));
        }

        match txn.commit() {
            Ok(()) => Ok((examined, Some(ModifiedChunk { matched, entries, rest }))),
            Err(e @ StorageError::OutcomeUnknown(_)) => Err((e, entries.len() as u64)),
            Err(e) => Err(none(e)),
        }
    }

    /// [`Self::modify_where`] for the first match only, sharing one commit with the other
    /// clients' writes waiting for the writer (`WriteCombiner`, ADR-301).
    ///
    /// The same answer as `modify_where(.., Some(1))`, which is what runs when the engine does
    /// not combine writes, or when finding the match may examine more than
    /// [`MAX_COMBINED_EXAMINED`] documents. The spec is shared because another caller's thread
    /// may run it.
    pub fn modify_first(
        &self,
        coll: &CollectionMeta,
        candidates: &Arc<Candidates>,
        spec: &Arc<dyn ModifySpec + Send + Sync>,
    ) -> Result<ModifyManyOutcome> {
        if self.combiner_enabled() && candidates.may_combine() {
            kimmy_core::deadline::check()?;
            let (meta, at, of) = (coll.clone(), Arc::clone(candidates), Arc::clone(spec));
            let done = self.submit_combined_mutation(move |engine, txn| {
                Ok(match engine.modify_first_in_txn(txn, &meta, &at, &*of)? {
                    Some((outcome, entry)) => Combined::done(outcome, entry),
                    None => Combined::RunAlone,
                })
            });
            if let Some(result) = done {
                return result;
            }
        }
        self.modify_where(coll, candidates, &**spec, Some(1))
    }

    /// The whole of [`Self::modify_first`] except the transaction's lifecycle: `None` when more
    /// than [`MAX_COMBINED_EXAMINED`] documents would have to be examined, with nothing written.
    fn modify_first_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
    ) -> Result<Option<(ModifyManyOutcome, Option<OplogEntry>)>> {
        let _given_back = GivesBackMatches(spec.match_hold());
        let scan = Scan {
            keep: Keep::First(1),
            until_bytes: usize::MAX,
            rest: None,
            keep_bodies: true,
            examine_at_most: Some(MAX_COMBINED_EXAMINED),
        };
        let found = self.collect_matches(txn, coll, candidates, spec, scan, None)?;
        if found.gave_up {
            return Ok(None);
        }
        let mut outcome =
            ModifyManyOutcome { examined: found.examined, ..ModifyManyOutcome::default() };
        let Some(first) = found.matches.first() else {
            if spec.expected_stamp().is_some() {
                // The caller expected a version to be there, and nothing was.
                return Err(StorageError::Stale { current: None });
            }
            return Ok(Some((outcome, None)));
        };
        outcome.matched = 1;
        let (_, entry) = self.modify_in_txn(txn, coll, first, spec)?;
        if let Some(entry) = &entry {
            outcome.modified = 1;
            outcome.commits = 1;
            outcome.stamp = Some(entry.stamp);
            outcome.version = Some(crate::docs::version_of_entry(entry));
        }
        Ok(Some((outcome, entry)))
    }

    /// [`Self::find_and_modify`], sharing one commit with the other clients' writes waiting for
    /// the writer, on the terms of [`Self::modify_first`].
    pub fn find_and_modify_first(
        &self,
        coll: &CollectionMeta,
        candidates: &Arc<Candidates>,
        spec: &Arc<dyn ModifySpec + Send + Sync>,
    ) -> Result<ModifyOutcome> {
        let prepared = self.prepare_creation(coll, candidates, &**spec);
        if prepared.is_none() && self.combiner_enabled() && candidates.may_combine() {
            let (meta, at, of) = (coll.clone(), Arc::clone(candidates), Arc::clone(spec));
            let done = self.submit_combined_mutation(move |engine, txn| {
                let most = Some(MAX_COMBINED_EXAMINED);
                Ok(match engine.find_and_modify_in_txn(txn, &meta, &at, &*of, most, &mut None)? {
                    Some((outcome, entry)) => Combined::done(outcome, entry),
                    None => Combined::RunAlone,
                })
            });
            if let Some(result) = done {
                return result;
            }
        }
        self.find_and_modify_with(coll, candidates, &**spec, prepared)
    }

    /// What an upsert would create of many fields, made before the write has the writer: to build the merge state of
    /// 90,000 fields, render it and encode it takes a second, for which everybody else would wait. `None` for an
    /// ordinary one, which is made where it is written, as one is that is refused here, or whose document stands.
    ///
    /// One is made at a time, and it stands in the share of memory of the one writer: a write that needs that has it let
    /// go ([`crate::state_memory::WriteRoom`], ADR-318), and it is made in the turn then.
    pub(crate) fn prepare_creation(
        &self,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
    ) -> Option<Preparation<'_>> {
        if coll.merge_policy != MergePolicy::Field || spec.expected_stamp().is_some() {
            return None;
        }
        let doc = spec.upsert()?.ok()?;
        if kimmy_core::merge_state::paths_len(&doc) <= ORDINARY_STATE_BYTES
            || self.stands(coll, candidates, &doc).ok()?
        {
            return None;
        }
        let turn = crate::blocking(|| match crate::engine::write_wait_budget() {
            // The other half is for the writer.
            Some(left) => self.creation_turn.try_lock_for(left / 2),
            None => Some(self.creation_turn.lock()),
        })?;
        // The one before may have been an upsert of the same document.
        if self.stands(coll, candidates, &doc).ok()? {
            return None;
        }
        let effects = spec.upsert_effects(&doc)?.ok()?;
        let (_, doc) = self.identified(doc).ok()?;
        let writer = self.field_writer(coll).ok()?;
        let body = bson::serialize_to_vec(&doc).ok()?.len();
        let memory = writer.admit_memory(Before::NONE, &doc, body).ok()?;
        let preparation = self.write_room.prepare(turn, memory, self.memory_of_a_write())?;
        let made = field_write::dry_upsert(writer, None, &effects, &doc).ok()??;
        preparation.keep(Prepared { doc, effects, made: (writer, made) });
        Some(preparation)
    }

    /// Whether a creation of `doc` would be made for nothing: a document that `candidates` names by its key stands, or
    /// there is a record under the `_id` of `doc`, which may be a deleted one.
    fn stands(
        &self,
        coll: &CollectionMeta,
        candidates: &Candidates,
        doc: &Document,
    ) -> Result<bool> {
        let docs = self.db().begin_read()?.open_table(tables::DOCS)?;
        if let Some(id) = doc.get("_id") {
            let key = crate::docs::doc_key(&DocId::try_from_bson(id)?)?;
            if docs.get((coll.id.0, key.as_slice()))?.is_some() {
                return Ok(true);
            }
        }
        let Candidates::Keys(keys) = candidates else { return Ok(false) };
        for key in keys {
            kimmy_core::deadline::tick()?;
            if let Some(stored) = docs.get((coll.id.0, key.as_slice()))?
                && codec::doc_record_is_live(stored.value())?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Find one document, change it, and return it — atomically.
    pub fn find_and_modify(
        &self,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
    ) -> Result<ModifyOutcome> {
        let prepared = self.prepare_creation(coll, candidates, spec);
        self.find_and_modify_with(coll, candidates, spec, prepared)
    }

    pub(crate) fn find_and_modify_with(
        &self,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
        mut prepared: Option<Preparation<'_>>,
    ) -> Result<ModifyOutcome> {
        let txn = self.begin_write(WriterHolder::Write)?;
        // Unchanged, or nothing matched and nothing to insert: nothing was written, so nothing
        // is committed, minted or published, and the document keeps the stamp it had (ADR-208).
        match self.find_and_modify_in_txn(&txn, coll, candidates, spec, None, &mut prepared) {
            Ok(Some((outcome, Some(entry)))) => {
                txn.commit()?;
                self.publish(vec![entry]);
                Ok(outcome)
            }
            Ok(Some((outcome, None))) => {
                txn.abort()?;
                Ok(outcome)
            }
            Ok(None) => unreachable!("only a bounded examination gives up"),
            Err(e) => {
                txn.abort()?;
                Err(e)
            }
        }
    }

    /// The whole of [`Self::find_and_modify`] except the transaction's lifecycle: the outcome,
    /// and the entry to publish once the caller has committed, `None` when nothing was written.
    ///
    /// With `examine_at_most`, answers `None`, with nothing written, when choosing the document
    /// would examine more documents than that.
    fn find_and_modify_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
        examine_at_most: Option<u64>,
        prepared: &mut Option<Preparation<'_>>,
    ) -> Result<Option<(ModifyOutcome, Option<OplogEntry>)>> {
        // The best match is held while the others are looked at, and to write it: let go of
        // when the write is over.
        let _given_back = GivesBackMatches(spec.match_hold());

        let chosen = match self.choose(txn, coll, candidates, spec, examine_at_most)? {
            Choice::One(chosen) => chosen,
            Choice::GaveUp => return Ok(None),
            Choice::Nothing => {
                // Nothing matched. A caller that expected a version finds it
                // gone; otherwise an upsert inserts, and anything else is a
                // no-op that must not mint an oplog entry or publish an event.
                if spec.expected_stamp().is_some() {
                    return Err(StorageError::Stale { current: None });
                }
                let (doc, creation, made) = match prepared.as_ref().and_then(Preparation::take) {
                    Some(Prepared { doc, effects, made }) => (doc, Some(effects), Some(made)),
                    None => match Self::upsert_of(coll, spec)? {
                        Some((doc, effects)) => (doc, effects, None),
                        None => return Ok(Some((ModifyOutcome::default(), None))),
                    },
                };
                let (id, entry) =
                    self.insert_created_in_txn(txn, coll, doc, creation.as_ref(), made)?;
                let inserted = kimmy_core::document_of_body(
                    entry.body.as_deref().expect("an insert carries its body"),
                )?;
                let outcome = ModifyOutcome {
                    before: None,
                    after: Some(inserted),
                    answer: None,
                    matched: false,
                    // Created, not modified: `modified` counts changes to
                    // documents that were there (ADR-208).
                    modified: false,
                    upserted: Some(id),
                    stamp: Some(entry.stamp),
                    version: Some(crate::docs::version_of_entry(&entry)),
                };
                return Ok(Some((outcome, Some(entry))));
            }
        };

        // A creation is not needed, and its place is free for this write.
        drop(prepared.take());
        let (next, entry) = self.modify_in_txn(txn, coll, &chosen, spec)?;
        let written = entry.as_ref().and_then(|entry| entry.body.as_ref()).map_or(0, |b| b.len());
        let long = chosen.body.len().max(written) > ORDINARY_STATE_BYTES;
        let mut outcome = ModifyOutcome {
            before: Some(chosen.doc),
            after: next,
            answer: None,
            matched: true,
            modified: entry.is_some(),
            upserted: None,
            stamp: entry.as_ref().map(|entry| entry.stamp),
            version: entry.as_ref().map(crate::docs::version_of_entry),
        };
        if long {
            spec.answer(&mut outcome)?;
        }
        Ok(Some((outcome, entry)))
    }

    /// The document that the upsert inserts, and in a `field` collection its effects. `None` for no upsert.
    fn upsert_of(coll: &CollectionMeta, spec: &dyn ModifySpec) -> Result<Option<Upsert>> {
        let refused = |e: String| {
            StorageError::Core(spec.refusal_for(&e).unwrap_or(kimmy_core::Error::InvalidQuery(e)))
        };
        let doc = match spec.upsert() {
            None => return Ok(None),
            Some(Ok(doc)) => doc,
            Some(Err(e)) => {
                // The caller's reason for refusing to insert, worded as the same
                // refusal on a matched document is: the engine reports `apply`'s
                // string as an `InvalidQuery`, and this is the same string.
                // A seed stopped by the request's deadline (a pipeline update's stage)
                // arrives as that string too: it is the timeout it was (ADR-266).
                kimmy_core::deadline::check().map_err(StorageError::Core)?;
                return Err(refused(e));
            }
        };
        let in_field = coll.merge_policy == MergePolicy::Field;
        let effects = in_field.then(|| spec.upsert_effects(&doc)).flatten();
        Ok(Some((doc, effects.transpose().map_err(refused)?)))
    }

    /// Apply the spec to one matched document and write the result.
    ///
    /// The one body behind both `find_and_modify` and `modify_where`, the
    /// way `insert` and `insert_many` share `insert_in_txn`: a rule added
    /// here — a guard, a stamp check — holds for every filtered write at
    /// once. Returns the new image (`None` for a removal) and the oplog
    /// entry to publish once the transaction commits — `None` when the new
    /// image is byte for byte the stored one, which is not written at all
    /// (ADR-208). The stamp check comes first, so a stale caller is refused
    /// even when its update would have changed nothing.
    fn modify_in_txn(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        found: &Match,
        spec: &dyn ModifySpec,
    ) -> Result<(Option<Document>, Option<OplogEntry>)> {
        if let Some(expected) = spec.expected_stamp()
            && expected != found.stamp
        {
            return Err(StorageError::Stale { current: Some(found.stamp) });
        }
        if let Some(want) = spec.expected_state() {
            let key = crate::docs::doc_key(&extract_id(&found.doc)?)?;
            let docs = txn.open_table(tables::DOCS)?;
            let have = docs
                .get((coll.id.0, key.as_slice()))?
                .map(|raw| codec::decode_doc_record_with_meta(raw.value()))
                .transpose()?;
            if crate::docs::state_hash_of(have.as_ref()) != Some(want) {
                return Err(StorageError::Stale { current: Some(found.stamp) });
            }
        }
        let id = extract_id(&found.doc)?;
        let admitted = if spec.changes_a_copy() {
            Some(self.admit_update(coll.merge_policy, &found.doc, found.body.len())?)
        } else {
            None
        };
        let next = spec.apply(&found.doc).map_err(|e| match kimmy_core::deadline::check() {
            // The spec reports its refusals as text, so a stop of the request's
            // deadline inside it (a pipeline update's stage, ADR-266) arrives as one:
            // if the deadline has passed, that is what it was. A genuine refusal met after
            // the deadline is answered `503` as well: nothing was written, and a retry
            // gets the refusal.
            Err(passed) => StorageError::Core(passed),
            Ok(()) => StorageError::Core(
                spec.refusal_for(&e).unwrap_or(kimmy_core::Error::InvalidQuery(e)),
            ),
        })?;
        if let (Some(admitted), Some(next)) = (admitted, &next) {
            admitted.admit(self, next)?;
        }
        // The last guard (ADR-111) for a store keyed by `_id`: whatever a spec answers, a
        // post-image under another key is not written. `update::apply_matched` judges
        // the `_id` first and by the stricter rule; this is the one that keeps the key.
        if let Some(next) = next.as_ref() {
            let kept = next
                .get("_id")
                .is_some_and(|now| DocId::try_from_bson(now).is_ok_and(|now| now == id));
            if !kept {
                return Err(StorageError::Core(kimmy_core::Error::InvalidUpdate(
                    "_id is immutable and cannot be updated".into(),
                )));
            }
        }
        // A field collection takes an operator update as effects when the spec has them.
        let effects = match (coll.merge_policy == MergePolicy::Field, next.as_ref()) {
            (true, Some(next)) => match spec.effects(&found.doc, next) {
                Some(Ok(effects)) => Some(effects),
                Some(Err(e)) => {
                    return Err(StorageError::Core(
                        spec.refusal_for(&e).unwrap_or(kimmy_core::Error::InvalidQuery(e)),
                    ));
                }
                None => None,
            },
            _ => None,
        };
        let entry = self.write_chosen(txn, coll, &id, found, next.as_ref(), effects.as_ref())?;
        Ok((next, entry))
    }

    /// Find the match to write inside the transaction: the first of a stable sort of all of them,
    /// or without a sort the first the scan finds. One is held at a time, however many match.
    fn choose(
        &self,
        txn: &crate::capture::Txn,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &dyn ModifySpec,
        examine_at_most: Option<u64>,
    ) -> Result<Choice> {
        // Without its stored body, which only the one that is chosen needs.
        let keep = if spec.sorts() { Keep::Best } else { Keep::First(1) };
        let scan =
            Scan { keep, until_bytes: usize::MAX, rest: None, keep_bodies: false, examine_at_most };
        let Found { mut matches, gave_up, unsortable, .. } =
            self.collect_matches(txn, coll, candidates, spec, scan, None)?;

        if gave_up {
            return Ok(Choice::GaveUp);
        }
        // A document the sort cannot read refuses it, whether or not it would have been chosen.
        if let Some(refused) = unsortable {
            return Err(StorageError::Core(refused));
        }
        let Some(mut chosen) = matches.pop() else {
            return Ok(Choice::Nothing);
        };

        // The chosen one's stored body, for the comparison that decides
        // whether it is written (ADR-208): one more lookup, of a record this
        // transaction has just read, so the page is in hand.
        let key = crate::docs::doc_key(&extract_id(&chosen.doc)?)?;
        let docs = txn.open_table(tables::DOCS)?;
        let raw = docs.get((coll.id.0, key.as_slice()))?.ok_or_else(|| {
            StorageError::Corrupt("a document matched in this transaction is not stored".into())
        })?;
        chosen.body = codec::decode_doc_record(raw.value())?.body;
        Ok(Choice::One(chosen))
    }

    /// The live documents among the candidates that the spec matches and `keep` keeps, in
    /// document-key order, with how many were examined to find them.
    ///
    /// [`Keep::First`] stops the scan once that many have matched — what a
    /// single-document `update` wants, and what a chunk of a `multi` one
    /// wants. [`Keep::Best`] looks at every candidate, which is what a sort needs, and holds
    /// one of them. `rest` resumes strictly
    /// past an encoded document key, which is how one chunk follows another
    /// without revisiting anything, and ends at another — every candidate path
    /// delivers keys in order, so these are bounds, not filters. A document that was inserted
    /// since the write began is passed over between them. `keep_bodies` keeps each
    /// match's stored body for the unchanged comparison (ADR-208); without
    /// it the body is left empty, for the caller to read for the one match
    /// it writes. `examine_at_most` ends the scan at the document past that
    /// many, and says so in [`Found::gave_up`].
    fn collect_matches<'s>(
        &self,
        txn: &crate::capture::Txn,
        coll: &CollectionMeta,
        candidates: &Candidates,
        spec: &'s dyn ModifySpec,
        scan: Scan<'_>,
        gathered: Option<&mut Option<Gathered<'s>>>,
    ) -> Result<Found> {
        let Scan { keep, until_bytes, rest, keep_bodies, examine_at_most } = scan;
        let mut none_kept = None;
        let gathered = gathered.unwrap_or(&mut none_kept);
        let after = rest.map(|rest| rest.after.as_slice());
        let past_the_end = |key: &[u8]| rest.is_some_and(|rest| key > rest.end.as_slice());
        let mut bytes = 0usize;
        let mut filled = false;
        let mut matches: Vec<Match> = Vec::new();
        let mut examined = 0u64;
        let mut gave_up = false;
        let mut unsortable: Option<kimmy_core::Error> = None;

        // `Ok(false)` asks the scan to stop: as many as are kept have matched.
        let mut consider = |stored: &[u8], matches: &mut Vec<Match>| -> Result<bool> {
            let record = codec::decode_doc_record(stored)?;
            if record.deleted {
                return Ok(true);
            }
            // Every candidate examined, whichever way it was found (ADR-266).
            kimmy_core::deadline::tick()?;
            if examine_at_most.is_some_and(|most| examined >= most) {
                gave_up = true;
                return Ok(false);
            }
            examined += 1;
            if rest.is_some_and(|rest| record.stamp.hlc > rest.began)
                && is_as_inserted(txn, &record.stamp, stored)?
            {
                return Ok(true);
            }
            let doc = kimmy_core::document_of_body(&record.body)?;
            if !spec.matches(&doc).map_err(StorageError::Core)? {
                return Ok(true);
            }
            if let Keep::Best = keep {
                // Every match is asked, and the first refusal is the answer once the scan
                // is over: a filter that cannot be evaluated further on refuses first.
                if unsortable.is_none() {
                    unsortable = spec.check_sortable(&doc).err();
                }
                if unsortable.is_some() {
                    return Ok(true);
                }
                if let Some(held) = matches.first() {
                    // Only one that goes strictly before takes the place of the one held,
                    // which was found first: an equal one comes after it in a stable sort.
                    if spec.compare(&doc, &held.doc).is_ge() {
                        return Ok(true);
                    }
                    matches.clear();
                    if let Some(hold) = spec.match_hold() {
                        hold.give_all();
                    }
                }
            }
            let body = if keep_bodies { record.body } else { Vec::new() };
            if let Some(hold) = spec.match_hold() {
                if matches.is_empty() {
                    hold.take(&doc, body.len())?;
                } else if !hold.take_another(&doc, body.len())? {
                    // The next chunk meets it again.
                    examined -= 1;
                    filled = true;
                    return Ok(false);
                }
            }
            let Keep::First(n) = keep else {
                matches.push(Match { stamp: record.stamp, doc, body });
                return Ok(true);
            };
            if n > 1 {
                bytes = bytes.saturating_add(of_a_match(&doc, body.len()));
                filled = bytes >= until_bytes;
            }
            matches.push(Match { stamp: record.stamp, doc, body });
            Ok(matches.len() < n && !filled)
        };

        let docs = txn.open_table(tables::DOCS)?;

        // Direct lookups share one body: a `$in` union of index ranges and a
        // list of primary keys can both offer one document twice. Keys are
        // sorted first so the walk is in key order, which `rest` relies on.
        let in_order = |mut keys: Vec<Vec<u8>>| {
            keys.sort();
            keys.dedup();
            keys
        };
        let mut lookup = |keys: &[Vec<u8>], matches: &mut Vec<Match>| -> Result<()> {
            let done = after.map_or(0, |after| keys.partition_point(|key| key.as_slice() <= after));
            let end = keys.partition_point(|key| !past_the_end(key));
            for key in &keys[done..end] {
                let Some(raw) = docs.get((coll.id.0, key.as_slice()))? else {
                    continue;
                };
                if !consider(raw.value(), matches)? {
                    break;
                }
            }
            Ok(())
        };

        match candidates {
            Candidates::Keys(keys) => lookup(&in_order(keys.clone()), &mut matches)?,
            Candidates::Index { index_id, ranges, both_bounds, exact } => {
                // Re-read the index definition inside the write transaction: a
                // dropped or redefined index, a replaced collection, or a
                // concurrent multikey flip (when intersecting both bounds)
                // falls back to a collection scan.
                let sound = self.index_usable_in_write(txn, coll, *index_id, *both_bounds)?;
                if sound && *exact {
                    index::visit_exact_keys_in_write(
                        self,
                        txn,
                        coll.id,
                        *index_id,
                        ranges,
                        after,
                        |key| {
                            if past_the_end(key) {
                                return Ok(false);
                            }
                            let Some(raw) = docs.get((coll.id.0, key))? else {
                                return Ok(true);
                            };
                            consider(raw.value(), &mut matches)
                        },
                    )?;
                } else if sound {
                    if gathered.is_none() {
                        let hold = spec.key_hold();
                        let held = GivesBack(hold);
                        let mut keys = Vec::new();
                        // The documents without a key are candidates of the scan, not of each range.
                        let mut unkeyed = index::Unkeyed::Include;
                        let ranges =
                            index::with_entries_in_write(self, txn, coll.id, *index_id, ranges)?;
                        for (lower, upper) in ranges.iter() {
                            keys.extend(index::scan_range_in_write(
                                self,
                                txn,
                                coll.id,
                                *index_id,
                                &lower,
                                Some(&upper),
                                unkeyed,
                                hold,
                            )?);
                            unkeyed = index::Unkeyed::Exclude;
                        }
                        *gathered = Some(Gathered { keys: in_order(keys), _held: held });
                    }
                    lookup(gathered.as_ref().map_or(&[], |g| &g.keys), &mut matches)?;
                } else if examine_at_most.is_some() {
                    // The whole collection would have to be walked.
                    return Ok(Found {
                        matches: Vec::new(),
                        examined: 0,
                        unsortable: None,
                        gave_up: true,
                        filled: false,
                    });
                } else {
                    scan_until(&docs, coll, rest, &mut |stored| consider(stored, &mut matches))?;
                }
            }
            Candidates::Scan => {
                scan_until(&docs, coll, rest, &mut |stored| consider(stored, &mut matches))?;
            }
        }

        Ok(Found { matches, examined, unsortable, gave_up, filled })
    }

    fn index_usable_in_write(
        &self,
        txn: &crate::capture::Txn,
        coll: &CollectionMeta,
        index_id: u32,
        both_bounds: bool,
    ) -> Result<bool> {
        let Some(planned) = coll.index_by_id(index_id) else {
            return Ok(false);
        };
        let collections = txn.open_table(tables::COLLECTIONS)?;
        let Some(raw) = collections.get((coll.db.as_str(), coll.name.as_str()))? else {
            return Ok(false);
        };
        let fresh: CollectionMeta = crate::codec::from_row(raw.value())?;
        if fresh.id != coll.id {
            return Ok(false);
        }
        Ok(fresh
            .index_by_id(index_id)
            .is_some_and(|i| !(both_bounds && i.multikey) && planned.differences(i).is_empty()))
    }

    /// Write the chosen document's new state and return its oplog entry, or
    /// `None` when the new state is the stored one.
    ///
    /// "The stored one" is byte for byte: the new image's encoding against
    /// the stored body, which is the encoding the next read and every peer
    /// would see (ADR-208). So a value of another type (`1` over `1.0`) or
    /// the same fields in another order is a change, as is `-0.0` over
    /// `0.0`, which compare equal as numbers. Nothing is minted, written,
    /// indexed or logged for an unchanged document; the comparison is of two
    /// buffers already in hand, the stored body kept from the match and the
    /// encoding the write needs anyway.
    fn write_chosen(
        &self,
        txn: &WriteTxn<'_>,
        coll: &CollectionMeta,
        id: &DocId,
        found: &Match,
        next: Option<&Document>,
        effects: Option<&Effects>,
    ) -> Result<Option<OplogEntry>> {
        let key = crate::docs::doc_key(id)?;
        let mut body = match next {
            Some(doc) => Some(bson::serialize_to_vec(doc)?),
            None => None,
        };
        // A field collection's update is, until the effects path of the next commit, written as
        // a replace of the post-image through the document's merge state: what it reads is the
        // record's state (one more lookup of a page this transaction holds), and whether
        // anything changed is the writer's answer, not a comparison of bytes.
        let field = coll.merge_policy == MergePolicy::Field;
        let stored = if field {
            let docs = txn.open_table(tables::DOCS)?;
            let raw = docs.get((coll.id.0, key.as_slice()))?.ok_or_else(|| {
                StorageError::Corrupt("a document matched in this transaction is not stored".into())
            })?;
            codec::decode_doc_record_with_meta(raw.value())?.meta
        } else {
            None
        };
        // Only a `field` collection has one: it carries the collection's own join retention.
        let writer = if field { Some(self.field_writer(coll)?) } else { None };
        // What the writer stores, which is what the validator and the indexes look at.
        let mut rendered: Option<Document> = None;
        // The write, made but for its stamp.
        let mut made = None;
        let how = |doc| field_write::Change::of(effects, doc);
        match (writer, next, &mut body) {
            (Some(writer), Some(doc), Some(body)) => {
                // The stored document again changes nothing, so it is held to no cap.
                if *body != found.body {
                    writer.admit_paths(doc)?;
                }
                let state = stored.as_deref().unwrap_or_default();
                let before = Before { state, document: Some(&found.doc), body: found.body.len() };
                self.make_room(writer.admit_memory(before, doc, body.len())?)?;
                let Some(dry) = field_write::dry_run(writer, stored.as_deref(), how(doc), body)?
                else {
                    return Ok(None);
                };
                if dry.body != *body {
                    body.clone_from(&dry.body);
                    rendered = Some(kimmy_core::document_of_body(body)?);
                }
                made = Some(dry);
            }
            (Some(_), ..) => {}
            (None, ..) => {
                if body.as_deref() == Some(found.body.as_slice()) {
                    return Ok(None);
                }
            }
        }
        // The result is what is held to the cap: an update that shrinks a document
        // passes, one that grows it past 16 MiB is refused (ADR-250).
        if let Some(body) = body.as_ref().filter(|_| self.caps_apply()) {
            kimmy_core::limits::check_document(body)?;
        }
        let next = rendered.as_ref().or(next);
        // The collection's validator, on the result, against the document as it stood
        // (ADR-257). A removal is not an update to be validated.
        if let Some(next) = next {
            self.check_validation(coll, Some(&found.doc), next)?;
        }
        // The indexes first: a unique violation returns here, before anything
        // is minted, and the caller aborts, which discards the entries with
        // the rest.
        let newly_multikey = index::maintain(self, txn, coll, Some(&found.doc), next, &key)?;
        index::mark_multikey(txn, &coll.db, &coll.name, &newly_multikey)?;

        // Minted only once there is something to write, under the writer
        // (ADR-148): an unchanged document must not advance the clock.
        let (stamp, meta) = match (writer, next, made) {
            (Some(writer), Some(doc), Some(dry)) => {
                let mut mint = || self.next_stamp();
                let (stamp, meta) = dry.finish(writer, stored.as_deref(), how(doc), &mut mint)?;
                (stamp, Some(meta))
            }
            (Some(writer), ..) => {
                let state = field_write::load_to_delete(stored.as_deref())?;
                let image = field_write::delete(writer, state, &mut || self.next_stamp())?
                    .ok_or_else(|| {
                        StorageError::Corrupt("a live field document has no life to delete".into())
                    })?;
                (image.stamp.expect("a delete mints a stamp"), Some(image.meta))
            }
            (None, ..) => (self.next_stamp(), None),
        };

        let (mut record, kind) = match &body {
            Some(body) => (DocRecord::live(stamp, body.clone()), OpKind::Replace),
            // A tombstone, exactly as an ordinary delete leaves — so a removal
            // through this route replicates and streams like any other delete.
            None => (
                // A tombstone keeps the `_id`, and only that.
                DocRecord::tombstone_of(stamp, &crate::docs::extract_id(&found.doc)?),
                OpKind::Delete,
            ),
        };
        record.meta = meta.clone();

        {
            let mut docs = txn.open_table(tables::DOCS)?;
            crate::live_count::put_record(
                txn,
                &mut docs,
                coll.id.0,
                &key,
                &codec::encode_doc_record(&record),
            )?;
        }

        let entry =
            OplogEntry { stamp, kind, collection: coll.id, doc_id: Some(id.clone()), body, meta };
        append_oplog(txn, &entry)?;
        Ok(Some(entry))
    }
}

/// Lets go of the keys a gather held when it goes out of scope, whichever way it ends.
struct GivesBack<'a>(Option<&'a dyn crate::KeyHold>);

impl Drop for GivesBack<'_> {
    fn drop(&mut self) {
        if let Some(hold) = self.0 {
            hold.give_all();
        }
    }
}

/// Lets go of the documents a chunk held when it goes out of scope, whichever way it ends.
struct GivesBackMatches<'a>(Option<&'a dyn MatchHold>);

impl Drop for GivesBackMatches<'_> {
    fn drop(&mut self) {
        if let Some(hold) = self.0 {
            hold.give_all();
        }
    }
}

/// A live document the spec matched, as the write transaction read it.
///
/// The stored body is kept beside the decoded document: it is what an update
/// is compared against to decide whether anything changed (ADR-208), and the
/// decode already copied it out of the page, so keeping it costs memory and
/// no work. `find_and_modify`, which holds every match to sort them, keeps
/// none and reads the chosen one's again.
#[derive(Debug)]
struct Match {
    stamp: Stamp,
    doc: Document,
    body: Vec<u8>,
}

/// Whether the document `stored` with the version `stamp` is as an insert made it, by the entry of that version. Not if
/// retention has removed the entry.
fn is_as_inserted(txn: &crate::capture::Txn, stamp: &Stamp, stored: &[u8]) -> Result<bool> {
    let (oplog, key) = (txn.open_table(tables::OPLOG)?, codec::oplog_key(stamp));
    let entry = oplog.get(key.as_slice())?;
    entry.map_or(Ok(false), |entry| codec::is_as_inserted(stored, key.as_slice(), entry.value()))
}

/// The last document key of a collection that a chunk of a write found documents in, that of a
/// deleted document included.
fn last_doc_key(txn: &crate::capture::Txn, coll: &CollectionMeta) -> Result<Vec<u8>> {
    let docs = txn.open_table(tables::DOCS)?;
    let last = docs.range(doc_range_after(coll.id, None))?.next_back().transpose()?;
    Ok(last.map_or(Vec::new(), |(key, _)| key.value().1.to_vec()))
}

/// Every live document in the collection strictly after `after`, inside the
/// caller's transaction, until `f` answers `false`.
fn scan_until(
    docs: &impl ReadableTable<(u64, &'static [u8]), &'static [u8]>,
    coll: &CollectionMeta,
    rest: Option<&Rest>,
    f: &mut impl FnMut(&[u8]) -> Result<bool>,
) -> Result<()> {
    let after = rest.map(|rest| rest.after.as_slice());
    for entry in docs.range(doc_range_after(coll.id, after))? {
        let (key, value) = entry?;
        if rest.is_some_and(|rest| key.value().1 > rest.end.as_slice()) {
            break;
        }
        if !f(value.value())? {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::doc;
    use kimmy_core::Epoch;

    /// A spec built from closures, so each test states only what it varies.
    struct TestSpec<M, C, A> {
        matches: M,
        compare: C,
        apply: A,
        upsert: Option<Document>,
    }

    impl<M, C, A> ModifySpec for TestSpec<M, C, A>
    where
        M: Fn(&Document) -> bool,
        C: Fn(&Document, &Document) -> Ordering,
        A: Fn(&Document) -> std::result::Result<Option<Document>, String>,
    {
        fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
            Ok((self.matches)(doc))
        }
        fn compare(&self, a: &Document, b: &Document) -> Ordering {
            (self.compare)(a, b)
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            (self.apply)(doc)
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            self.upsert.clone().map(Ok)
        }
    }

    fn engine() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let c = e.create_collection("app", "jobs").unwrap();
        (e, c, dir)
    }

    fn i64_of(doc: &Document, key: &str) -> i64 {
        doc.get_i64(key).or_else(|_| doc.get_i32(key).map(i64::from)).unwrap()
    }

    /// Claim the lowest-`created` pending job, marking it claimed.
    fn claim() -> impl ModifySpec {
        TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |a: &Document, b: &Document| i64_of(a, "created").cmp(&i64_of(b, "created")),
            apply: |d: &Document| {
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: None,
        }
    }

    fn seed(engine: &Engine, coll: &CollectionMeta) {
        for (id, created, status) in
            [(1i64, 30i64, "pending"), (2, 10, "pending"), (3, 20, "done"), (4, 20, "pending")]
        {
            engine.insert(coll, doc! {"_id": id, "created": created, "status": status}).unwrap();
        }
    }

    #[test]
    fn the_sort_decides_which_match_is_taken() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
        assert!(out.matched);
        // _id 2 has the lowest `created` among pending; _id 3 is not pending.
        assert_eq!(out.before.as_ref().unwrap().get_i64("_id").unwrap(), 2);
        assert_eq!(out.before.unwrap().get_str("status").unwrap(), "pending");
        assert_eq!(out.after.unwrap().get_str("status").unwrap(), "claimed");
    }

    /// Sets `text`, and answers with how long the one of before was, or refuses to answer.
    struct Answers(String, bool);

    impl ModifySpec for Answers {
        fn matches(&self, _doc: &Document) -> kimmy_core::Result<bool> {
            Ok(true)
        }
        fn compare(&self, _: &Document, _: &Document) -> Ordering {
            Ordering::Equal
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            let mut next = doc.clone();
            next.insert("text", self.0.clone());
            Ok(Some(next))
        }
        fn answer(&self, outcome: &mut ModifyOutcome) -> kimmy_core::Result<()> {
            let (before, after) = (outcome.before.take().unwrap(), outcome.after.take());
            assert_eq!(after.unwrap().get_str("text").unwrap(), self.0);
            outcome.answer = Some(before.get_str("text").unwrap().len().to_string());
            if self.1 {
                return Err(kimmy_core::Error::InvalidQuery("no answer".into()));
            }
            Ok(())
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
    }

    /// The answer about a document that is long before the write or after it is made before the commit, and its images
    /// are let go of. Of a short one the images are handed over.
    #[test]
    fn a_long_document_is_answered_in_the_writers_turn() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1i64, "text": "" }).unwrap();
        let set = |length: usize, refuse| {
            let spec = Answers("x".repeat(length), refuse);
            engine.find_and_modify(&coll, &Candidates::Scan, &spec)
        };
        for (length, answer) in [(10, None), (70_000, Some("10")), (20, Some("70000")), (5, None)] {
            let out = set(length, false).unwrap();
            assert!(out.matched && out.modified);
            assert_eq!(out.answer.as_deref(), answer);
            assert_eq!(
                (out.before.is_some(), out.after.is_some()),
                (answer.is_none(), answer.is_none())
            );
        }
        let vector = engine.version_vector().unwrap();
        let refused = set(70_000, true).unwrap_err();
        assert!(refused.to_string().contains("no answer"), "{refused}");
        assert_eq!(engine.version_vector().unwrap(), vector, "a refused answer writes nothing");
        let stored = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(stored.get_str("text").unwrap(), "xxxxx");
    }

    #[test]
    fn a_claim_is_visible_immediately_and_the_next_takes_another() {
        // Draining a queue must never hand out the same job twice.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let mut claimed = Vec::new();
        for _ in 0..3 {
            let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
            assert!(out.matched);
            claimed.push(out.before.unwrap().get_i64("_id").unwrap());
        }
        claimed.sort();
        assert_eq!(claimed, vec![1, 2, 4], "each pending job claimed exactly once");

        // Nothing pending left.
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
        assert!(!out.matched);
        assert!(out.before.is_none());
    }

    #[test]
    fn no_match_writes_nothing_and_publishes_nothing() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1, "status": "done"}).unwrap();

        let mut rx = engine.subscribe();
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
        assert!(!out.matched);
        assert!(rx.try_recv().is_err(), "a no-op must not publish an event");
    }

    #[test]
    fn remove_leaves_a_tombstone_and_an_ordinary_delete_entry() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let remove = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |a: &Document, b: &Document| i64_of(a, "created").cmp(&i64_of(b, "created")),
            apply: |_: &Document| Ok(None),
            upsert: None,
        };

        let mut rx = engine.subscribe();
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &remove).unwrap();
        assert!(out.matched);
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 2);
        assert!(out.after.is_none(), "there is no document after a removal");

        let event = rx.try_recv().unwrap();
        assert_eq!(event.kind, OpKind::Delete);
        assert!(engine.get(&coll, &DocId::Int64(2)).unwrap().is_none());
    }

    #[test]
    fn a_post_image_under_another_id_is_not_written() {
        // A spec that answers a document whose `_id` is not the key's, or none, is
        // refused and nothing is written, whatever judged the update before.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        for changed in [doc! {"_id": 99, "status": "x"}, doc! {"status": "x"}] {
            let spec = TestSpec {
                matches: |d: &Document| d.get_i64("_id").is_ok_and(|id| id == 1),
                compare: |_: &Document, _: &Document| Ordering::Equal,
                apply: |_: &Document| Ok(Some(changed.clone())),
                upsert: None,
            };
            let err = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap_err();
            assert!(err.to_string().contains("_id is immutable"), "{err}");
        }
        let kept = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(kept.get_str("status").unwrap(), "pending");
        assert!(engine.get(&coll, &DocId::Int64(99)).unwrap().is_none());
        // The same id of another numeric type is the same document and is written.
        let spec = TestSpec {
            matches: |d: &Document| d.get_i64("_id").is_ok_and(|id| id == 1),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |_: &Document| Ok(Some(doc! {"_id": 1, "status": "y"})),
            upsert: None,
        };
        assert!(engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap().modified);
    }

    #[test]
    fn upsert_inserts_when_nothing_matched() {
        let (engine, coll, _dir) = engine();

        let spec = TestSpec {
            matches: |_: &Document| false,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| Ok(Some(d.clone())),
            upsert: Some(doc! {"_id": 99, "status": "pending"}),
        };

        let mut rx = engine.subscribe();
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert!(!out.matched, "an upsert did not match; it created");
        assert!(!out.modified, "created, not modified (ADR-208)");
        assert!(out.stamp.is_some(), "a creation is a write, with its stamp");
        assert_eq!(out.upserted, Some(DocId::Int64(99)));
        assert_eq!(out.after.unwrap().get_str("status").unwrap(), "pending");

        // A created document is an insert to a change-stream subscriber.
        assert_eq!(rx.try_recv().unwrap().kind, OpKind::Insert);
        assert!(engine.get(&coll, &DocId::Int64(99)).unwrap().is_some());
    }

    #[test]
    fn upsert_does_not_fire_when_something_matched() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |a: &Document, b: &Document| i64_of(a, "created").cmp(&i64_of(b, "created")),
            apply: |d: &Document| {
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: Some(doc! {"_id": 99}),
        };

        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert!(out.matched);
        assert_eq!(out.upserted, None);
        assert!(engine.get(&coll, &DocId::Int64(99)).unwrap().is_none());
    }

    #[test]
    fn an_index_plan_and_a_scan_agree() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("status_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        seed(&engine, &coll);

        let index = coll.index("status_1").unwrap();
        let probe = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("pending".into()),
            false,
        )])
        .unwrap();
        let candidates = Candidates::Index {
            index_id: index.id,
            ranges: vec![(probe.clone(), probe)].into(),
            both_bounds: false,
            exact: true,
        };

        let out = engine.find_and_modify(&coll, &candidates, &claim()).unwrap();
        assert!(out.matched);
        // The same answer the scan gives: lowest `created` among pending.
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 2);
    }

    #[test]
    fn an_index_entry_is_maintained_through_the_change() {
        // The modified document must leave the index consistent, or a later
        // claim would find a candidate whose document no longer matches.
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("status_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        seed(&engine, &coll);

        let index = coll.index("status_1").unwrap();
        let probe = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("pending".into()),
            false,
        )])
        .unwrap();
        let candidates = Candidates::Index {
            index_id: index.id,
            ranges: vec![(probe.clone(), probe.clone())].into(),
            both_bounds: false,
            exact: true,
        };

        // Claim all three pending jobs through the index.
        for _ in 0..3 {
            assert!(engine.find_and_modify(&coll, &candidates, &claim()).unwrap().matched);
        }
        // The index must now offer no `pending` candidates at all.
        let out = engine.find_and_modify(&coll, &candidates, &claim()).unwrap();
        assert!(!out.matched, "stale index entries survived the modification");
    }

    /// The pending job that `order` puts first.
    fn claim_by(order: impl Fn(&Document, &Document) -> Ordering) -> impl ModifySpec {
        TestSpec {
            matches: |d: &Document| d.get_str("status").is_ok_and(|s| s == "pending"),
            compare: order,
            apply: |d: &Document| {
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: None,
        }
    }

    #[test]
    fn a_sort_chooses_among_every_match_however_many_there_are() {
        // More matches than a chunk may hold, the one the sort asks for the last of the scan.
        let (engine, coll, _dir) = engine();
        // One transaction: 10,001 separate commits would make this test a
        // minute long on its own, which is how a suite stops being run.
        let last = MAX_CHUNK_DOCS as i64;
        let batch: Vec<Document> = (0..=last)
            .map(|id| doc! {"_id": id, "created": last - id, "status": "pending"})
            .collect();
        engine.insert_many(&coll, batch).unwrap();

        let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), last);
        assert_eq!(out.after.unwrap().get_str("status").unwrap(), "claimed");
        // One document was written, and no other.
        assert_eq!(pending(&engine, &coll, last + 1), last as usize);
    }

    #[test]
    fn the_match_chosen_is_the_first_of_a_stable_sort_of_all_of_them() {
        // Few sort values over many documents, so most compare equal to others and the order of
        // the scan decides between them, ascending and descending, over a scan and over keys.
        let order: fn(&Document, &Document) -> Ordering =
            |a, b| i64_of(a, "created").cmp(&i64_of(b, "created"));
        let reverse: fn(&Document, &Document) -> Ordering =
            |a, b| i64_of(b, "created").cmp(&i64_of(a, "created"));
        let mut state = 0x9e37_79b9_u64;
        let mut next = |below: u64| {
            state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888);
            (state >> 33) % below
        };
        for round in 0..30 {
            let (engine, coll, _dir) = engine();
            let docs: Vec<Document> = (0..60i64)
                .map(|id| {
                    let status = if next(4) == 0 { "done" } else { "pending" };
                    doc! {"_id": id, "created": next(5) as i64, "status": status}
                })
                .collect();
            engine.insert_many(&coll, docs.clone()).unwrap();
            let keys: Vec<Vec<u8>> = docs
                .iter()
                .rev()
                .map(|d| crate::docs::doc_key(&extract_id(d).unwrap()).unwrap())
                .collect();
            for compare in [order, reverse] {
                for candidates in [Candidates::Scan, Candidates::Keys(keys.clone())] {
                    // What is stored now, in the order of the scan, sorted as the reference
                    // implementation: every match held, and the first of a stable sort.
                    let mut all: Vec<Document> = (0..60i64)
                        .map(|id| engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap())
                        .filter(|d| d.get_str("status").unwrap() == "pending")
                        .collect();
                    all.sort_by(compare);
                    let out =
                        engine.find_and_modify(&coll, &candidates, &claim_by(compare)).unwrap();
                    assert_eq!(out.before.as_ref(), all.first(), "round {round}");
                }
            }
        }
    }

    /// A spec with an answer for each of the questions a choice asks, and a count of them.
    struct Asked {
        sorts: bool,
        /// The `_id` of the document the filter cannot be evaluated against.
        broken: Option<i64>,
        /// The `_id` of the document the sort cannot read.
        unsortable: Option<i64>,
        matched: std::cell::Cell<usize>,
        checked: std::cell::Cell<usize>,
    }

    impl Asked {
        fn new(sorts: bool, broken: Option<i64>, unsortable: Option<i64>) -> Self {
            let (matched, checked) = Default::default();
            Asked { sorts, broken, unsortable, matched, checked }
        }
    }

    impl ModifySpec for Asked {
        fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
            self.matched.set(self.matched.get() + 1);
            if self.broken == Some(i64_of(doc, "_id")) {
                return Err(kimmy_core::Error::InvalidQuery("the filter".into()));
            }
            Ok(doc.get_str("status").unwrap() == "pending")
        }
        fn compare(&self, a: &Document, b: &Document) -> Ordering {
            for doc in [a, b] {
                assert_ne!(self.unsortable, Some(i64_of(doc, "_id")), "it was compared");
            }
            i64_of(a, "created").cmp(&i64_of(b, "created"))
        }
        fn sorts(&self) -> bool {
            self.sorts
        }
        fn check_sortable(&self, doc: &Document) -> kimmy_core::Result<()> {
            self.checked.set(self.checked.get() + 1);
            if self.unsortable == Some(i64_of(doc, "_id")) {
                return Err(kimmy_core::Error::InvalidQuery("the sort".into()));
            }
            Ok(())
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            let mut next = doc.clone();
            next.insert("status", "claimed");
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
    }

    #[test]
    fn a_write_with_no_sort_takes_the_first_match_and_looks_at_nothing_past_it() {
        // `_id` 3 is done and 1, 2 and 4 are pending: the first is chosen, and the scan ends
        // there, so a document the filter fails on further on is never met.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let spec = Asked::new(false, Some(4), None);
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 1);
        assert_eq!((spec.matched.get(), spec.checked.get()), (1, 0));
        // The next takes the one after it.
        let spec = Asked::new(false, None, None);
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 2);
        assert_eq!(spec.matched.get(), 2);
    }

    #[test]
    fn a_match_the_sort_cannot_read_refuses_the_write_wherever_it_is() {
        // Pending are 1 (created 30), 2 (10) and 4 (20): 2 is the one chosen, and the refusal of
        // any of them is the answer, before, at or after it in the scan.
        for unsortable in [1, 2, 4] {
            let (engine, coll, _dir) = engine();
            seed(&engine, &coll);
            let spec = Asked::new(true, None, Some(unsortable));
            let refused = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap_err();
            assert!(refused.to_string().contains("the sort"), "{unsortable}: {refused}");
            assert_eq!(spec.matched.get(), 4, "{unsortable}: every candidate is looked at");
            assert_eq!(
                engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap().get_str("status").unwrap(),
                "pending"
            );
        }
        // One that does not match is not asked.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let spec = Asked::new(true, None, Some(3));
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 2);
        assert_eq!(spec.checked.get(), 3);
        // And a filter that fails is the answer, though the sort refused an earlier match.
        let spec = Asked::new(true, Some(4), Some(1));
        let refused = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap_err();
        assert!(refused.to_string().contains("the filter"), "{refused}");
    }

    #[test]
    fn a_failing_apply_aborts_and_leaves_the_document_alone() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |a: &Document, b: &Document| i64_of(a, "created").cmp(&i64_of(b, "created")),
            apply: |_: &Document| Err("nope".to_string()),
            upsert: None,
        };

        let mut rx = engine.subscribe();
        assert!(engine.find_and_modify(&coll, &Candidates::Scan, &spec).is_err());
        assert_eq!(
            engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap().get_str("status").unwrap(),
            "pending"
        );
        assert!(rx.try_recv().is_err(), "a failed modify must publish nothing");
    }

    #[test]
    fn concurrent_claims_never_hand_out_the_same_job_twice() {
        // The reason the match lives inside the write transaction. Eight
        // threads race for four jobs: every claim must be distinct, and
        // exactly four must succeed.
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "jobs").unwrap();
        for id in 0..4i64 {
            engine.insert(&coll, doc! {"_id": id, "created": id, "status": "pending"}).unwrap();
        }

        let winners = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            let winners = Arc::clone(&winners);
            handles.push(std::thread::spawn(move || {
                let out = engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
                if out.matched {
                    let id = out.before.unwrap().get_i64("_id").unwrap();
                    winners.lock().unwrap().push(id);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let mut claimed = winners.lock().unwrap().clone();
        claimed.sort();
        let distinct: std::collections::BTreeSet<i64> = claimed.iter().copied().collect();
        assert_eq!(
            claimed.len(),
            distinct.len(),
            "a job was claimed twice: {claimed:?} — the match is not atomic"
        );
        assert_eq!(claimed, vec![0, 1, 2, 3], "every job claimed exactly once");
    }

    // -----------------------------------------------------------------------
    // modify_where — update and delete by filter
    // -----------------------------------------------------------------------

    /// Claim every pending job, in scan order, without sorting.
    fn claim_all() -> impl ModifySpec {
        TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| {
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: None,
        }
    }

    fn drain(rx: &mut tokio::sync::broadcast::Receiver<std::sync::Arc<OplogEntry>>) -> Vec<OpKind> {
        let mut kinds = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            kinds.push(entry.kind);
        }
        kinds
    }

    #[test]
    fn a_filtered_write_is_one_commit_for_every_match() {
        // The whole point: every match written in the transaction that found
        // it, and one fsync for the request rather than one per document.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let mut rx = engine.subscribe();

        let before = engine.commits();
        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap();
        assert_eq!(engine.commits() - before, 1, "one request, one commit");
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 4, matched: 3, modified: 3, commits: 1, ..out }
        );

        for id in [1i64, 2, 4] {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "claimed", "_id {id}");
        }
        assert_eq!(
            engine.get(&coll, &DocId::Int64(3)).unwrap().unwrap().get_str("status").unwrap(),
            "done",
            "a non-match is untouched"
        );
        assert_eq!(
            drain(&mut rx),
            vec![OpKind::Replace; 3],
            "one event per document, after commit"
        );
    }

    #[test]
    fn stop_after_takes_the_first_matches_in_scan_order() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);

        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), Some(1)).unwrap();
        // Documents scan in key order and _id 1 is pending, so the scan
        // stops at the first document it looks at.
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 1, matched: 1, modified: 1, commits: 1, ..out }
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_str("status").unwrap(),
            "claimed"
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap().get_str("status").unwrap(),
            "pending",
            "the second match is left for the next request"
        );
    }

    #[test]
    fn nothing_matched_commits_nothing_and_publishes_nothing() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let mut rx = engine.subscribe();

        let spec = TestSpec {
            matches: |_: &Document| false,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| Ok(Some(d.clone())),
            upsert: None,
        };
        let before = engine.commits();
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 4, matched: 0, modified: 0, commits: 0, ..out }
        );
        assert_eq!(engine.commits() - before, 0, "a no-op must not reach the disk");
        assert!(rx.try_recv().is_err(), "a no-op must publish nothing");
    }

    #[test]
    fn a_failing_apply_on_a_later_match_writes_nothing_at_all() {
        // All or nothing: the earlier matches were written in the same
        // transaction, so the abort takes them back too.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let mut rx = engine.subscribe();

        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| {
                if i64_of(d, "_id") == 4 {
                    return Err("nope".to_string());
                }
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: None,
        };
        let before = engine.commits();
        assert!(engine.modify_where(&coll, &Candidates::Scan, &spec, None).is_err());
        assert_eq!(engine.commits() - before, 0);
        for id in [1i64, 2, 4] {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "pending", "_id {id} must be untouched");
        }
        assert!(rx.try_recv().is_err(), "a failed request must publish nothing");
    }

    /// A change a unique index refuses is found before its stamp is minted, so
    /// it leaves the clock as it was; one the index allows still mints.
    #[test]
    fn a_change_a_unique_index_refuses_mints_nothing() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "jobs",
                vec![crate::meta::IndexField::ascending("email")],
                true,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        engine.insert(&coll, doc! {"_id": 1_i64, "email": "a@x.com"}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64, "email": "b@x.com"}).unwrap();
        let (commits, oplog, clock) =
            (engine.commits(), engine.oplog_entries().unwrap(), engine.clock_last());
        let mut rx = engine.subscribe();
        let set_email = |email: &'static str| TestSpec {
            matches: |d: &Document| i64_of(d, "_id") == 2,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: move |d: &Document| {
                let mut next = d.clone();
                next.insert("email", email);
                Ok(Some(next))
            },
            upsert: None,
        };

        assert!(
            engine.modify_where(&coll, &Candidates::Scan, &set_email("a@x.com"), None).is_err()
        );
        assert!(engine.find_and_modify(&coll, &Candidates::Scan, &set_email("a@x.com")).is_err());
        assert_eq!(engine.clock_last(), clock, "no stamp minted");
        assert_eq!(engine.oplog_entries().unwrap(), oplog, "nothing logged");
        assert_eq!(engine.commits(), commits, "nothing committed");
        assert!(rx.try_recv().is_err(), "nothing published");

        let out =
            engine.modify_where(&coll, &Candidates::Scan, &set_email("c@x.com"), None).unwrap();
        assert_eq!(out.modified, 1);
        assert!(engine.clock_last() > clock);
    }

    #[test]
    fn a_removing_spec_tombstones_every_match() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let mut rx = engine.subscribe();

        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |_: &Document| Ok(None),
            upsert: None,
        };
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 4, matched: 3, modified: 3, commits: 1, ..out }
        );
        for id in [1i64, 2, 4] {
            assert!(engine.get(&coll, &DocId::Int64(id)).unwrap().is_none(), "_id {id} removed");
        }
        assert!(engine.get(&coll, &DocId::Int64(3)).unwrap().is_some());
        assert_eq!(drain(&mut rx), vec![OpKind::Delete; 3], "removals are ordinary deletes");
    }

    #[test]
    fn keys_are_looked_up_directly_and_deduplicated() {
        // A primary-key plan: no scan, missing and tombstoned keys are plain
        // misses, and a key offered twice is examined once.
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        assert!(engine.delete(&coll, &DocId::Int64(2)).unwrap());

        let key = |id: i64| crate::docs::doc_key(&DocId::Int64(id)).unwrap();
        let candidates = Candidates::Keys(vec![key(2), key(99), key(1), key(1), key(3)]);

        let out = engine.modify_where(&coll, &candidates, &claim_all(), None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 2, matched: 1, modified: 1, commits: 1, ..out }
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_str("status").unwrap(),
            "claimed"
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(4)).unwrap().unwrap().get_str("status").unwrap(),
            "pending",
            "a key not offered is not touched"
        );
    }

    #[test]
    fn concurrent_increments_are_all_kept() {
        // The lost-update defect, at the engine: eight threads each add one
        // to the same counter a hundred times. Every increment must land.
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "counters").unwrap();
        engine.insert(&coll, doc! {"_id": 1i64, "n": 0i64}).unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();

        let mut handles = Vec::new();
        for _ in 0..8 {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            let candidates = Candidates::Keys(vec![key.clone()]);
            handles.push(std::thread::spawn(move || {
                let spec = TestSpec {
                    matches: |_: &Document| true,
                    compare: |_: &Document, _: &Document| Ordering::Equal,
                    apply: |d: &Document| {
                        let mut next = d.clone();
                        next.insert("n", i64_of(d, "n") + 1);
                        Ok(Some(next))
                    },
                    upsert: None,
                };
                for _ in 0..100 {
                    let out = engine.modify_where(&coll, &candidates, &spec, Some(1)).unwrap();
                    assert_eq!(out.modified, 1);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let doc = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(i64_of(&doc, "n"), 800, "an increment was lost");
    }

    #[test]
    fn a_filtered_write_past_the_cap_commits_in_chunks_rather_than_refusing() {
        // A `multi` write chunks what it matches (ADR-086):
        // 10,001 matches at the default chunk of 1,000 is eleven commits,
        // every document written, none visited twice.
        let (engine, coll, _dir) = engine();
        let batch: Vec<Document> = (0..=MAX_CHUNK_DOCS as i64)
            .map(|id| doc! {"_id": id, "created": id, "status": "pending"})
            .collect();
        engine.insert_many(&coll, batch).unwrap();

        let before = engine.commits();
        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap();
        assert_eq!(out.commits, 11);
        assert_eq!(engine.commits() - before, 11);
        assert_eq!((out.matched, out.modified), (10_001, 10_001));
        assert_eq!(out.examined, 10_001, "no document examined twice across chunks");
        assert_eq!(
            engine.get(&coll, &DocId::Int64(10_000)).unwrap().unwrap().get_str("status").unwrap(),
            "claimed"
        );
    }

    #[test]
    fn a_multi_write_commits_in_chunks_of_the_configured_size() {
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(5);
        assert_eq!(engine.multi_chunk_docs(), 5);
        let batch: Vec<Document> =
            (0..12i64).map(|id| doc! {"_id": id, "created": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();
        let mut rx = engine.subscribe();

        let before = engine.commits();
        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 12, matched: 12, modified: 12, commits: 3, ..out }
        );
        assert_eq!(engine.commits() - before, 3, "5 + 5 + 2");

        // Events arrive chunk by chunk, in key order: a subscriber sees the
        // first five whole before the second chunk begins.
        let mut ids = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            ids.push(entry.doc_id.clone().unwrap().to_string());
        }
        let expected: Vec<String> = (0..12i64).map(|i| DocId::Int64(i).to_string()).collect();
        assert_eq!(ids, expected);

        // The clamp: zero would never advance, and above the cap would hold
        // the writer longer than `find_and_modify` may.
        engine.set_multi_chunk_docs(0);
        assert_eq!(engine.multi_chunk_docs(), 1);
        engine.set_multi_chunk_docs(usize::MAX);
        assert_eq!(engine.multi_chunk_docs(), MAX_CHUNK_DOCS);
    }

    #[test]
    fn a_failure_in_a_later_chunk_leaves_the_earlier_chunks_committed() {
        // The bound on what a crash or a refusal can lose is one chunk: what
        // landed before it stays, and the oplog says exactly what that was.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(4);
        let batch: Vec<Document> =
            (0..10i64).map(|id| doc! {"_id": id, "created": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();
        let mut rx = engine.subscribe();

        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").map(|s| s == "pending").unwrap_or(false),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| {
                if i64_of(d, "_id") == 6 {
                    return Err("nope".to_string());
                }
                let mut next = d.clone();
                next.insert("status", "claimed");
                Ok(Some(next))
            },
            upsert: None,
        };
        let before = engine.commits();
        let failed = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap_err();
        // Answered with what landed, never as a failure that wrote nothing
        // (ADR-192).
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a failure after a commit is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 4, modified: 4, commits: 1, in_doubt: 0 }
        );
        assert!(matches!(*cause, StorageError::Core(_)), "the apply's own error: {cause:?}");
        assert_eq!(engine.commits() - before, 1, "chunk one committed, chunk two aborted");
        for id in 0..4i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "claimed", "_id {id} is in chunk one");
        }
        for id in 4..10i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "pending", "_id {id} is past the failure");
        }
        let mut events = 0;
        while rx.try_recv().is_ok() {
            events += 1;
        }
        assert_eq!(events, 4, "exactly the committed chunk was published");
    }

    #[test]
    fn chunks_resume_through_keys_and_an_index_without_revisiting() {
        // `after` is a bound on every candidate path, not only the scan.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(3);
        let batch: Vec<Document> =
            (0..8i64).map(|id| doc! {"_id": id, "created": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();

        // Keys, offered out of order and with a duplicate.
        let key = |id: i64| crate::docs::doc_key(&DocId::Int64(id)).unwrap();
        let keys = Candidates::Keys(vec![key(7), key(2), key(5), key(2), key(0), key(3), key(6)]);
        let out = engine.modify_where(&coll, &keys, &claim_all(), None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome { examined: 6, matched: 6, modified: 6, commits: 2, ..out }
        );
        assert_eq!(
            engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_str("status").unwrap(),
            "pending",
            "a key not offered is untouched"
        );
    }

    // -----------------------------------------------------------------------
    // Conditional writes (ADR-084)
    // -----------------------------------------------------------------------

    /// `claim()`, conditional on the chosen document being at `expected`.
    struct ConditionalClaim {
        expected: Option<Stamp>,
    }

    impl ModifySpec for ConditionalClaim {
        fn matches(&self, d: &Document) -> kimmy_core::Result<bool> {
            Ok(d.get_str("status").map(|s| s == "pending").unwrap_or(false))
        }
        fn compare(&self, a: &Document, b: &Document) -> Ordering {
            i64_of(a, "created").cmp(&i64_of(b, "created"))
        }
        fn apply(&self, d: &Document) -> std::result::Result<Option<Document>, String> {
            let mut next = d.clone();
            next.insert("status", "claimed");
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
        fn expected_stamp(&self) -> Option<Stamp> {
            self.expected
        }
    }

    fn stale_of(err: StorageError) -> Option<Stamp> {
        match err {
            StorageError::Stale { current } => current,
            other => panic!("expected Stale, got {other:?}"),
        }
    }

    #[test]
    fn a_conditional_modify_succeeds_at_the_current_stamp_and_moves_it() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let (current, _) = engine.get_stamped(&coll, &DocId::Int64(2)).unwrap().unwrap();

        let spec = ConditionalClaim { expected: Some(current) };
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert!(out.matched);
        let produced = out.stamp.expect("a write reports its stamp");
        assert_ne!(produced, current);
        assert_eq!(engine.get_stamped(&coll, &DocId::Int64(2)).unwrap().unwrap().0, produced);

        // Through `modify_where` too: the same body, so the same behaviour.
        let (current, _) = engine.get_stamped(&coll, &DocId::Int64(1)).unwrap().unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(1)).unwrap();
        let spec = ConditionalClaim { expected: Some(current) };
        let out = engine.modify_where(&coll, &Candidates::Keys(vec![key]), &spec, Some(1)).unwrap();
        assert_eq!(out.modified, 1);
    }

    #[test]
    fn a_stale_stamp_aborts_writes_nothing_and_publishes_nothing() {
        let (engine, coll, _dir) = engine();
        seed(&engine, &coll);
        let (old, _) = engine.get_stamped(&coll, &DocId::Int64(2)).unwrap().unwrap();
        // Move the document on so `old` is stale.
        engine.find_and_modify(&coll, &Candidates::Scan, &claim()).unwrap();
        let (current, _) = engine.get_stamped(&coll, &DocId::Int64(2)).unwrap().unwrap();
        assert_ne!(current, old);
        // Put it back to pending so the conditional claim matches it again.
        let mut doc = engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap();
        doc.insert("status", "pending");
        let current = engine.replace(&coll, &DocId::Int64(2), doc, false).unwrap().stamp.unwrap();

        let mut rx = engine.subscribe();
        let before = engine.commits();
        let spec = ConditionalClaim { expected: Some(old) };
        let err = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap_err();
        assert_eq!(stale_of(err), Some(current), "the refusal names the current stamp");
        assert_eq!(engine.commits() - before, 0);
        assert!(rx.try_recv().is_err(), "a refused write publishes nothing");
        assert_eq!(
            engine.get(&coll, &DocId::Int64(2)).unwrap().unwrap().get_str("status").unwrap(),
            "pending"
        );

        // `modify_where` refuses the same way, even mid-batch: nothing lands.
        let key = crate::docs::doc_key(&DocId::Int64(2)).unwrap();
        let err =
            engine.modify_where(&coll, &Candidates::Keys(vec![key]), &spec, None).unwrap_err();
        assert_eq!(stale_of(err), Some(current));
        assert_eq!(engine.commits() - before, 0);
    }

    #[test]
    fn expecting_a_version_of_a_document_that_is_gone_is_stale() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1i64, "status": "done"}).unwrap();
        let (stamp, _) = engine.get_stamped(&coll, &DocId::Int64(1)).unwrap().unwrap();

        // Nothing matches (status is not pending) but a version was expected.
        let spec = ConditionalClaim { expected: Some(stamp) };
        let err = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap_err();
        assert_eq!(stale_of(err), None);
        let err = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap_err();
        assert_eq!(stale_of(err), None);

        // Without an expectation the same non-match is an ordinary no-op.
        let spec = ConditionalClaim { expected: None };
        assert!(!engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap().matched);
    }

    #[test]
    fn racing_conditional_claims_have_exactly_one_winner() {
        use std::sync::Arc;

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        let coll = engine.create_collection("app", "jobs").unwrap();
        engine.insert(&coll, doc! {"_id": 1i64, "created": 1i64, "status": "pending"}).unwrap();
        let (stamp, _) = engine.get_stamped(&coll, &DocId::Int64(1)).unwrap().unwrap();

        let mut handles = Vec::new();
        for _ in 0..8 {
            let engine = Arc::clone(&engine);
            let coll = coll.clone();
            handles.push(std::thread::spawn(move || {
                let spec = ConditionalClaim { expected: Some(stamp) };
                engine.find_and_modify(&coll, &Candidates::Scan, &spec).is_ok()
            }));
        }
        let wins = handles.into_iter().map(|h| h.join().unwrap()).filter(|w| *w).count();
        assert_eq!(wins, 1, "every racer named the same version; one may win");
    }

    /// Three single-document chunks over a shared engine, for the tests of
    /// what happens between a request's commits (ADR-192).
    fn three_chunks() -> (std::sync::Arc<Engine>, CollectionMeta, tempfile::TempDir) {
        let (engine, coll, dir) = engine();
        engine.set_multi_chunk_docs(1);
        let batch: Vec<Document> =
            (0..3i64).map(|id| doc! {"_id": id, "created": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();
        (std::sync::Arc::new(engine), coll, dir)
    }

    fn claimed(engine: &Engine, coll: &CollectionMeta) -> Vec<i64> {
        (0..3i64)
            .filter(|id| {
                let doc = engine.get(coll, &DocId::Int64(*id)).unwrap().unwrap();
                doc.get_str("status").unwrap() == "claimed"
            })
            .collect()
    }

    /// Hold the writer from another thread for `hold`, returning once it is
    /// held.
    fn hold_writer_for(engine: &std::sync::Arc<Engine>, hold: std::time::Duration) {
        let (held, is_held) = std::sync::mpsc::channel();
        let engine = std::sync::Arc::clone(engine);
        std::thread::spawn(move || {
            let guard = engine.hold_writer(WriterHolder::Bulk);
            held.send(()).unwrap();
            std::thread::sleep(hold);
            drop(guard);
        });
        is_held.recv().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_later_chunk_waits_out_a_writer_held_past_the_budget() {
        // The finding: chunk two used to give up after the request's budget
        // and answer "nothing was written" over a committed chunk one. Once a
        // chunk has landed, the request keeps going (ADR-192).
        let (engine, coll, _dir) = three_chunks();
        let budget = std::time::Duration::from_millis(100);
        let out = {
            let engine = std::sync::Arc::clone(&engine);
            let coll = coll.clone();
            crate::engine::with_write_wait_budget(budget, async move {
                let holder = std::sync::Arc::clone(&engine);
                crate::sync::race_hooks::at(
                    crate::sync::race_hooks::Race::BetweenChunks,
                    move || {
                        hold_writer_for(&holder, budget * 3);
                    },
                );
                engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None)
            })
            .await
        };
        let out = out.expect("a later chunk waits for the writer without the budget");
        assert_eq!(out.commits, 3);
        assert_eq!(out.matched, 3);
        assert_eq!(engine.writer_wait_timeouts(), 0, "no wait gave up");
        assert_eq!(claimed(&engine, &coll), vec![0, 1, 2]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_first_chunk_that_cannot_get_the_writer_wrote_nothing() {
        // Before the first commit the budget still applies, and its refusal
        // is still true: nothing was written.
        let (engine, coll, _dir) = three_chunks();
        let budget = std::time::Duration::from_millis(100);
        hold_writer_for(&engine, budget * 3);
        let refused = {
            let engine = std::sync::Arc::clone(&engine);
            let coll = coll.clone();
            crate::engine::with_write_wait_budget(budget, async move {
                engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None)
            })
            .await
        };
        assert!(matches!(refused, Err(StorageError::WriterBusy { .. })), "{refused:?}");
        assert!(claimed(&engine, &coll).is_empty());
    }

    #[test]
    fn a_node_past_its_drain_deadline_stops_between_chunks_and_says_what_landed() {
        let (engine, coll, _dir) = three_chunks();
        let stopper = std::sync::Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::BetweenChunks, move || {
            stopper.set_stopping();
        });
        let failed = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a stop after a commit is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 1, modified: 1, commits: 1, in_doubt: 0 }
        );
        assert!(
            matches!(*cause, StorageError::Stopping(crate::StopReason::DrainDeadline)),
            "{cause:?}"
        );
        assert_eq!(claimed(&engine, &coll), vec![0], "chunk one stands, and nothing after it");
    }

    fn expire_deadline_for_this_test() {
        std::mem::forget(kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO)));
    }

    #[test]
    fn a_stop_of_the_deadline_inside_the_specs_apply_is_a_timeout_not_an_invalid_query() {
        // The spec reports its refusals as text (a pipeline update's stage stopped by the
        // deadline included); the engine says what the text was.
        let (engine, coll, _dir) = three_chunks();
        let spec = TestSpec {
            matches: |_: &Document| true,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |_: &Document| {
                expire_deadline_for_this_test();
                Err("the request ran past its deadline and the work was stopped".to_string())
            },
            upsert: None,
        };
        let failed = engine.find_and_modify(&coll, &Candidates::Scan, &spec);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        assert!(claimed(&engine, &coll).is_empty());
    }

    #[test]
    fn an_upsert_seed_stopped_by_the_deadline_is_a_timeout_not_an_invalid_update() {
        // The seed's refusal is text too (a pipeline update's first stage, run before the
        // engine is called), held until nothing matches.
        struct Seed;
        impl ModifySpec for Seed {
            fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
                Ok(false)
            }
            fn compare(&self, _: &Document, _: &Document) -> Ordering {
                Ordering::Equal
            }
            fn apply(&self, d: &Document) -> std::result::Result<Option<Document>, String> {
                Ok(Some(d.clone()))
            }
            fn upsert(&self) -> Option<std::result::Result<Document, String>> {
                Some(Err("the request ran past its deadline and the work was stopped".into()))
            }
        }
        let (engine, coll, _dir) = three_chunks();
        expire_deadline_for_this_test();
        let failed = engine.find_and_modify(&coll, &Candidates::Scan, &Seed);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
    }

    #[test]
    fn an_upsert_seed_stopped_by_the_deadline_is_a_timeout_when_no_candidate_is_examined() {
        // The upsert of an absent primary key (the usual shape) examines no document, so
        // no tick of the scan answers before the engine reaches the seed: only the look made
        // when the seed is refused can say that the refusal was the deadline (review q8d3, m1).
        struct Seed;
        impl ModifySpec for Seed {
            fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
                Ok(false)
            }
            fn compare(&self, _: &Document, _: &Document) -> Ordering {
                Ordering::Equal
            }
            fn apply(&self, d: &Document) -> std::result::Result<Option<Document>, String> {
                Ok(Some(d.clone()))
            }
            fn upsert(&self) -> Option<std::result::Result<Document, String>> {
                Some(Err("the request ran past its deadline and the work was stopped".into()))
            }
        }
        let (bare, empty, _bare_dir) = engine();
        let (engine, coll, _dir) = three_chunks();
        let absent = Candidates::Keys(vec![crate::docs::doc_key(&DocId::Int64(99)).unwrap()]);
        expire_deadline_for_this_test();
        let failed = engine.find_and_modify(&coll, &absent, &Seed);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        // An empty collection, scanned: nothing to tick on either.
        let failed = bare.find_and_modify(&empty, &Candidates::Scan, &Seed);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
    }

    #[test]
    fn a_request_deadline_that_has_passed_before_the_first_chunk_writes_nothing() {
        let (engine, coll, _dir) = three_chunks();
        expire_deadline_for_this_test();
        let failed = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        assert!(claimed(&engine, &coll).is_empty());
    }

    #[test]
    fn a_request_deadline_that_passes_after_the_first_commit_does_not_stop_the_request() {
        // A request that has written something keeps going (ADR-192), so the deadline
        // is set aside from the second chunk on: the three chunks all land.
        let (engine, coll, _dir) = three_chunks();
        crate::sync::race_hooks::at(
            crate::sync::race_hooks::Race::BetweenChunks,
            expire_deadline_for_this_test,
        );
        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap();
        assert_eq!((out.matched, out.commits), (3, 3));
        assert_eq!(claimed(&engine, &coll), vec![0, 1, 2]);
        // And the deadline is back once the request is over.
        assert!(matches!(kimmy_core::deadline::check(), Err(kimmy_core::Error::DeadlineExceeded)));
    }

    #[test]
    fn the_scan_of_a_find_and_modify_stops_at_a_passed_deadline_and_writes_nothing() {
        let (engine, coll, _dir) = three_chunks();
        expire_deadline_for_this_test();
        let failed = engine.find_and_modify(&coll, &Candidates::Scan, &claim_all());
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        assert!(claimed(&engine, &coll).is_empty());
    }

    #[test]
    fn a_stop_does_not_touch_a_request_that_has_committed_nothing() {
        // The flag bounds the later transactions of a request, not its first.
        let (engine, coll, _dir) = three_chunks();
        engine.set_stopping();
        let out = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), Some(1)).unwrap();
        assert_eq!(out.commits, 1);
    }

    #[test]
    fn a_later_chunk_whose_commit_outcome_is_unknown_is_counted_in_doubt() {
        // Armed after the first commit, the next append fails: that chunk may
        // or may not be on disk, and the answer keeps it apart from what is.
        let (engine, coll, _dir) = three_chunks();
        let armer = std::sync::Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::BetweenChunks, move || {
            assert!(armer.arm_test_storage_failure("wal_write"));
        });
        let failed = engine.modify_where(&coll, &Candidates::Scan, &claim_all(), None).unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("an unknown commit after a known one is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 1, modified: 1, commits: 1, in_doubt: 1 }
        );
        assert!(matches!(*cause, StorageError::OutcomeUnknown(_)), "{cause:?}");
    }

    #[test]
    fn a_multi_write_that_starts_past_the_drain_deadline_commits_one_chunk_and_says_so() {
        // The stop bounds a request's later transactions, not its first: one
        // begun after the deadline commits its first chunk, then stops.
        let (engine, coll, _dir) = three_chunks();
        engine.set_stopping();
        let failed =
            engine.modify_where(&coll, &Candidates::Scan, &claim_all(), Some(2)).unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a stop after a commit is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 1, modified: 1, commits: 1, in_doubt: 0 }
        );
        assert!(
            matches!(*cause, StorageError::Stopping(crate::StopReason::DrainDeadline)),
            "{cause:?}"
        );
        assert_eq!(claimed(&engine, &coll), vec![0]);
    }

    // -----------------------------------------------------------------------
    // The keys an index range gathers (ADR-270's second addendum)
    // -----------------------------------------------------------------------

    /// What a test's hold is told, and when it refuses or acts.
    struct KeyLog {
        /// Keys held now, and the most held at once.
        held: std::cell::Cell<usize>,
        peak: std::cell::Cell<usize>,
        /// Every `take`, over every chunk.
        takes: std::cell::Cell<usize>,
        give_alls: std::cell::Cell<usize>,
        /// Refuse the `n`th `take` of the request, counting over its chunks.
        refuse_at: Option<usize>,
        /// Run this at the `n`th `take`, after it is counted.
        at: Option<(usize, Box<dyn Fn()>)>,
    }

    impl KeyLog {
        fn new() -> Self {
            KeyLog {
                held: Default::default(),
                peak: Default::default(),
                takes: Default::default(),
                give_alls: Default::default(),
                refuse_at: None,
                at: None,
            }
        }

        fn refusing_at(n: usize) -> Self {
            KeyLog { refuse_at: Some(n), ..Self::new() }
        }

        fn running_at(n: usize, f: impl Fn() + 'static) -> Self {
            KeyLog { at: Some((n, Box::new(f))), ..Self::new() }
        }
    }

    impl crate::KeyHold for KeyLog {
        fn take(&self, _len: usize) -> kimmy_core::Result<()> {
            self.takes.set(self.takes.get() + 1);
            self.held.set(self.held.get() + 1);
            self.peak.set(self.peak.get().max(self.held.get()));
            if let Some((n, f)) = &self.at
                && *n == self.takes.get()
            {
                f();
            }
            if self.refuse_at == Some(self.takes.get()) {
                return Err(kimmy_core::Error::Limit("the log is full".into()));
            }
            Ok(())
        }

        fn give(&self, _len: usize) {
            self.held.set(self.held.get() - 1);
        }

        fn give_all(&self) {
            self.give_alls.set(self.give_alls.get() + 1);
            self.held.set(0);
        }

        fn is_charged(&self) -> bool {
            true
        }
    }

    /// A spec that offers `hold` for the keys it gathers, and is otherwise `inner`.
    struct Held<'a, S> {
        inner: S,
        hold: &'a KeyLog,
    }

    impl<S: ModifySpec> ModifySpec for Held<'_, S> {
        fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
            self.inner.matches(doc)
        }
        fn compare(&self, a: &Document, b: &Document) -> Ordering {
            self.inner.compare(a, b)
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            self.inner.apply(doc)
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            self.inner.upsert()
        }
        fn key_hold(&self) -> Option<&dyn crate::KeyHold> {
            Some(self.hold)
        }
    }

    /// `n` pending jobs (`created` 0 to `n - 1`) under an index on `created`, written in chunks
    /// of `chunk`, and the candidates that are all of them.
    fn indexed_jobs(
        n: i64,
        chunk: usize,
    ) -> (std::sync::Arc<Engine>, CollectionMeta, Candidates, tempfile::TempDir) {
        let (engine, _coll, dir) = engine();
        engine.set_multi_chunk_docs(chunk);
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("created")],
                false,
                Some("created_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> =
            (0..n).map(|id| doc! {"_id": id, "created": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();
        let key = |i: i64| {
            kimmy_core::keyenc::encode_compound_ordered(&[(bson::Bson::Int64(i), false)]).unwrap()
        };
        let candidates = Candidates::Index {
            index_id: coll.index("created_1").unwrap().id,
            ranges: vec![(key(0), key(n.max(1) - 1))].into(),
            both_bounds: false,
            exact: false,
        };
        (std::sync::Arc::new(engine), coll, candidates, dir)
    }

    fn pending(engine: &Engine, coll: &CollectionMeta, n: i64) -> usize {
        (0..n)
            .filter(|id| {
                let doc = engine.get(coll, &DocId::Int64(*id)).unwrap().unwrap();
                doc.get_str("status").unwrap() == "pending"
            })
            .count()
    }

    /// What a test's hold of matched documents is told.
    struct MatchLog {
        /// Documents held now, and the most held at once.
        held: std::cell::Cell<usize>,
        peak: std::cell::Cell<usize>,
        takes: std::cell::Cell<usize>,
        give_alls: std::cell::Cell<usize>,
        /// The bytes of stored body each document came with.
        bodies: std::cell::RefCell<Vec<usize>>,
        /// Refuse the `n`th `take` of the request, counting over its chunks.
        refuse_at: Option<usize>,
    }

    impl MatchLog {
        fn new(refuse_at: Option<usize>) -> Self {
            MatchLog {
                held: Default::default(),
                peak: Default::default(),
                takes: Default::default(),
                give_alls: Default::default(),
                bodies: Default::default(),
                refuse_at,
            }
        }
    }

    impl MatchHold for MatchLog {
        fn take(&self, _doc: &Document, body: usize) -> kimmy_core::Result<()> {
            self.takes.set(self.takes.get() + 1);
            self.held.set(self.held.get() + 1);
            self.peak.set(self.peak.get().max(self.held.get()));
            self.bodies.borrow_mut().push(body);
            if self.refuse_at == Some(self.takes.get()) {
                return Err(kimmy_core::Error::Limit("the documents are full".into()));
            }
            Ok(())
        }

        fn give_all(&self) {
            self.give_alls.set(self.give_alls.get() + 1);
            self.held.set(0);
        }
    }

    /// A spec that offers `log` for the documents it matches, and is otherwise `inner`.
    struct Matched<'a, S> {
        inner: S,
        log: &'a MatchLog,
    }

    impl<S: ModifySpec> ModifySpec for Matched<'_, S> {
        fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
            self.inner.matches(doc)
        }
        fn compare(&self, a: &Document, b: &Document) -> Ordering {
            self.inner.compare(a, b)
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            self.inner.apply(doc)
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            self.inner.upsert()
        }
        fn match_hold(&self) -> Option<&dyn MatchHold> {
            Some(self.log)
        }
    }

    #[test]
    fn the_documents_a_chunk_matches_are_held_for_the_chunk_and_let_go_when_it_ends() {
        // 25 documents in chunks of 10: three chunks, each holding its matches with their
        // stored bodies, and giving them back when it ends.
        let (engine, coll, candidates, _dir) = indexed_jobs(25, 10);
        let log = MatchLog::new(None);
        let spec = Matched { inner: claim_all(), log: &log };
        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!((out.matched, out.commits), (25, 3));
        assert_eq!((log.takes.get(), log.peak.get(), log.held.get()), (25, 10, 0));
        assert_eq!(log.give_alls.get(), 3, "once for each chunk; the fourth is never begun");
        assert!(log.bodies.borrow().iter().all(|body| *body > 0), "the bodies are kept");
    }

    #[test]
    fn a_sort_holds_the_best_match_alone_and_no_stored_body() {
        // `find_and_modify` has to see every match to choose one, and holds one at a time: the
        // best so far, which is let go when a better one is met. It reads the chosen one's
        // stored body again.
        let newest = |a: &Document, b: &Document| i64_of(b, "created").cmp(&i64_of(a, "created"));
        let oldest = |a: &Document, b: &Document| i64_of(a, "created").cmp(&i64_of(b, "created"));
        // The jobs are met oldest first: one is held when the oldest is asked for, and each
        // takes the place of the one before when the newest is.
        let (engine, coll, candidates, _dir) = indexed_jobs(40, 1_000);
        let log = MatchLog::new(None);
        let spec = Matched { inner: claim_by(oldest), log: &log };
        let out = engine.find_and_modify(&coll, &candidates, &spec).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 0);
        assert_eq!((log.takes.get(), log.peak.get(), log.held.get()), (1, 1, 0));
        assert_eq!(log.give_alls.get(), 1);

        let log = MatchLog::new(None);
        let spec = Matched { inner: claim_by(newest), log: &log };
        let out = engine.find_and_modify(&coll, &candidates, &spec).unwrap();
        assert_eq!(out.before.unwrap().get_i64("_id").unwrap(), 39);
        assert_eq!((log.takes.get(), log.peak.get(), log.held.get()), (39, 1, 0));
        assert_eq!(log.give_alls.get(), 39);
        assert!(log.bodies.borrow().iter().all(|body| *body == 0));
    }

    #[test]
    fn a_match_the_hold_refuses_writes_nothing() {
        // The 7th of 40 matches to be held is refused: the chunk ends there, before any of it is
        // written, with the matches given back. A write of one document that asks for the newest
        // holds each in turn, and lets the one before go.
        let newest = |a: &Document, b: &Document| i64_of(b, "created").cmp(&i64_of(a, "created"));
        let (engine, coll, candidates, _dir) = indexed_jobs(40, 1_000);
        let clock = engine.clock_last();
        for verb in ["modify_where", "find_and_modify"] {
            let log = MatchLog::new(Some(7));
            let (refused, give_alls) = if verb == "modify_where" {
                let spec = Matched { inner: claim_all(), log: &log };
                (engine.modify_where(&coll, &candidates, &spec, None).map(drop), 1)
            } else {
                let spec = Matched { inner: claim_by(newest), log: &log };
                (engine.find_and_modify(&coll, &candidates, &spec).map(drop), 7)
            };
            assert!(
                matches!(&refused, Err(StorageError::Core(kimmy_core::Error::Limit(m))) if m == "the documents are full"),
                "{verb}: {refused:?}"
            );
            let seen = (log.takes.get(), log.held.get(), log.give_alls.get());
            assert_eq!(seen, (7, 0, give_alls), "{verb}");
        }
        assert_eq!(pending(&engine, &coll, 40), 40, "nothing was written");
        assert_eq!(engine.clock_last(), clock);
    }

    #[test]
    fn a_gather_charges_every_key_of_its_range_and_lets_them_go_when_it_ends() {
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let log = KeyLog::new();
        let spec = Held { inner: claim_all(), hold: &log };
        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!((out.matched, out.commits), (50, 1));
        assert_eq!((log.takes.get(), log.peak.get(), log.held.get()), (50, 50, 0));
        assert_eq!(log.give_alls.get(), 1);

        // One document, chosen among the whole range: the same keys.
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let log = KeyLog::new();
        let spec = Held { inner: claim(), hold: &log };
        let out = engine.find_and_modify(&coll, &candidates, &spec).unwrap();
        assert!(out.matched);
        assert_eq!((log.takes.get(), log.held.get(), log.give_alls.get()), (50, 0, 1));
    }

    #[test]
    fn a_range_the_hold_refuses_writes_nothing_and_releases_the_writer() {
        // The 21st key is refused: the gather ends there, before the rest of the range is
        // read and before any document is, and the transaction is aborted whole.
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let clock = engine.clock_last();
        let mut rx = engine.subscribe();
        for verb in ["modify_where", "find_and_modify"] {
            let log = KeyLog::refusing_at(21);
            let spec = Held { inner: claim_all(), hold: &log };
            let refused = if verb == "modify_where" {
                engine.modify_where(&coll, &candidates, &spec, None).map(drop)
            } else {
                engine.find_and_modify(&coll, &candidates, &spec).map(drop)
            };
            assert!(
                matches!(&refused, Err(StorageError::Core(kimmy_core::Error::Limit(m))) if m == "the log is full"),
                "{verb}: {refused:?}"
            );
            assert_eq!(log.takes.get(), 21, "{verb}: the gather ended at the refused key");
            assert_eq!((log.held.get(), log.give_alls.get()), (0, 1), "{verb}: and gave back");
        }
        assert_eq!(pending(&engine, &coll, 50), 50, "nothing was written");
        assert_eq!(engine.clock_last(), clock, "nothing was minted");
        assert!(rx.try_recv().is_err(), "nothing was published");
        // The writer is free at once, not after a wait.
        engine.insert(&coll, doc! {"_id": 1000, "created": 1000, "status": "pending"}).unwrap();

        // An upsert that would have inserted is refused too, not answered with an insert.
        let log = KeyLog::refusing_at(21);
        let seed = TestSpec {
            matches: |_: &Document| false,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| Ok(Some(d.clone())),
            upsert: Some(doc! {"_id": 2000, "created": 2000, "status": "pending"}),
        };
        let spec = Held { inner: seed, hold: &log };
        assert!(engine.find_and_modify(&coll, &candidates, &spec).is_err());
        assert!(engine.get(&coll, &DocId::Int64(2000)).unwrap().is_none());
    }

    #[test]
    fn the_keys_are_let_go_when_the_apply_fails_too() {
        let (engine, coll, candidates, _dir) = indexed_jobs(5, 1_000);
        let log = KeyLog::new();
        let failing = TestSpec {
            matches: |_: &Document| true,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |_: &Document| Err("no".to_string()),
            upsert: None,
        };
        let spec = Held { inner: failing, hold: &log };
        assert!(engine.modify_where(&coll, &candidates, &spec, None).is_err());
        assert_eq!((log.takes.get(), log.held.get(), log.give_alls.get()), (5, 0, 1));
    }

    /// `keyed` documents under an index on `a` and `b`, and `unkeyed` that the index cannot
    /// key (parallel arrays, which only a replicated write files: a local one is refused).
    fn with_unkeyed(
        keyed: i64,
        unkeyed: i64,
    ) -> (std::sync::Arc<Engine>, CollectionMeta, Candidates, tempfile::TempDir) {
        let (engine, _coll, dir) = engine();
        let field = |path: &str| kimmy_core::IndexField::ascending(path);
        engine
            .create_index("app", "jobs", vec![field("a"), field("b")], false, Some("ab".into()))
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> =
            (0..keyed).map(|id| doc! {"_id": id, "a": id, "b": id, "status": "pending"}).collect();
        engine.insert_many(&coll, batch).unwrap();
        for i in 0..unkeyed {
            let body = doc! {"_id": -1 - i, "a": [1, 2], "b": [3, 4], "status": "pending"};
            let entry = OplogEntry {
                stamp: Stamp::new(
                    kimmy_core::Hlc::new(crate::physical_now_ms() + 100_000, i as u16),
                    kimmy_core::NodeId::from_bytes([9; 16]),
                    Epoch::ZERO,
                ),
                kind: OpKind::Insert,
                collection: coll.id,
                doc_id: Some(DocId::Int64(-1 - i)),
                body: Some(bson::serialize_to_vec(&body).unwrap()),
                meta: None,
            };
            assert!(engine.apply_remote(&coll, &entry).unwrap());
        }
        let key = |i: i64| {
            kimmy_core::keyenc::encode_compound_ordered(&[
                (bson::Bson::Int64(i), false),
                (bson::Bson::Int64(i), false),
            ])
            .unwrap()
        };
        let candidates = Candidates::Index {
            index_id: coll.index("ab").unwrap().id,
            ranges: vec![(key(0), key(keyed.max(1) - 1))].into(),
            both_bounds: false,
            exact: false,
        };
        (std::sync::Arc::new(engine), coll, candidates, dir)
    }

    fn matching_nothing() -> impl ModifySpec {
        TestSpec {
            matches: |_: &Document| false,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| Ok(Some(d.clone())),
            upsert: None,
        }
    }

    #[test]
    fn the_documents_an_index_could_not_key_are_charged_with_the_range() {
        // Every sentinel run is gathered beside the range, since its documents are
        // candidates for every filter: they are held, and so they are charged.
        let (engine, coll, candidates, _dir) = with_unkeyed(10, 3);
        let log = KeyLog::new();
        let spec = Held { inner: matching_nothing(), hold: &log };
        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!(out.examined, 13, "the unkeyed documents are examined too");
        assert_eq!((log.takes.get(), log.held.get()), (13, 0));

        let log = KeyLog::refusing_at(13);
        let spec = Held { inner: matching_nothing(), hold: &log };
        assert!(engine.modify_where(&coll, &candidates, &spec, None).is_err());
        assert_eq!(log.takes.get(), 13, "refused at the last unkeyed key, which is held");
    }

    #[test]
    fn a_multi_write_gathers_its_range_again_for_each_chunk_and_lets_go_each_time() {
        let (engine, coll, candidates, _dir) = indexed_jobs(6, 2);
        let log = KeyLog::new();
        let spec = Held { inner: claim_all(), hold: &log };
        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!((out.matched, out.commits), (6, 3));
        // The whole range four times: the three chunks that write, and a fourth, full chunk's
        // successor that finds nothing left. Each gather is let go of when it ends.
        assert_eq!(log.takes.get(), 24);
        assert_eq!((log.peak.get(), log.held.get(), log.give_alls.get()), (6, 0, 4));
    }

    #[test]
    fn a_later_chunk_the_hold_refuses_is_partly_applied() {
        // A refusal after the first commit is what ADR-192 says of any failure there: the
        // chunks that landed stand, and the answer counts them.
        let (engine, coll, candidates, _dir) = indexed_jobs(3, 1);
        let log = KeyLog::refusing_at(4);
        let spec = Held { inner: claim_all(), hold: &log };
        let failed = engine.modify_where(&coll, &candidates, &spec, None).unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a refusal after a commit is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 1, modified: 1, commits: 1, in_doubt: 0 }
        );
        assert!(matches!(*cause, StorageError::Core(kimmy_core::Error::Limit(_))), "{cause:?}");
        assert_eq!(pending(&engine, &coll, 3), 2, "chunk one stands and nothing after it");
    }

    fn the_deadline_passes_at_the_fifth_key() -> KeyLog {
        KeyLog::running_at(5, || {
            std::mem::forget(kimmy_core::deadline::Deadline::scope(Some(
                std::time::Duration::ZERO,
            )));
        })
    }

    #[test]
    fn a_gather_ends_at_the_deadline_and_writes_nothing() {
        // The deadline passes while the keys are being gathered, at the fifth: the next
        // entry the walk reads ends it, before the rest of the range is read and before any
        // document is, and nothing is written.
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let log = the_deadline_passes_at_the_fifth_key();
        let asked = std::cell::Cell::new(0);
        let counting = TestSpec {
            matches: |_: &Document| {
                asked.set(asked.get() + 1);
                true
            },
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| Ok(Some(d.clone())),
            upsert: None,
        };
        let _live = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::from_secs(60)));
        let spec = Held { inner: counting, hold: &log };
        let failed = engine.modify_where(&coll, &candidates, &spec, None);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        assert_eq!(log.takes.get(), 5, "the gather ended at the entry after the deadline");
        assert_eq!(asked.get(), 0, "and no document was read");
        assert_eq!(pending(&engine, &coll, 50), 50);
    }

    #[test]
    fn the_gather_of_a_find_and_modify_ends_at_the_deadline_and_writes_nothing() {
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let log = the_deadline_passes_at_the_fifth_key();
        let _live = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::from_secs(60)));
        let spec = Held { inner: claim(), hold: &log };
        let failed = engine.find_and_modify(&coll, &candidates, &spec);
        assert!(
            matches!(failed, Err(StorageError::Core(kimmy_core::Error::DeadlineExceeded))),
            "{failed:?}"
        );
        assert_eq!(log.takes.get(), 5);
        assert_eq!(pending(&engine, &coll, 50), 50);
    }

    #[test]
    fn a_deadline_that_passes_after_the_first_commit_does_not_cut_a_later_gather() {
        // ADR-192: a request that has written something keeps going, so the gather of the
        // second chunk runs with the deadline set aside, and all three chunks land.
        let (engine, coll, candidates, _dir) = indexed_jobs(3, 1);
        crate::sync::race_hooks::at(
            crate::sync::race_hooks::Race::BetweenChunks,
            expire_deadline_for_this_test,
        );
        let log = KeyLog::new();
        let spec = Held { inner: claim_all(), hold: &log };
        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!((out.matched, out.commits), (3, 3));
        assert_eq!(pending(&engine, &coll, 3), 0);
    }

    #[test]
    fn a_stop_during_the_first_gather_ends_the_request_with_nothing_written() {
        let (engine, coll, candidates, _dir) = indexed_jobs(50, 1_000);
        let stopper = std::sync::Arc::clone(&engine);
        let log = KeyLog::running_at(5, move || stopper.set_stopping());
        let spec = Held { inner: claim_all(), hold: &log };
        let failed = engine.modify_where(&coll, &candidates, &spec, None);
        assert!(
            matches!(failed, Err(StorageError::Stopping(crate::StopReason::DrainDeadline))),
            "{failed:?}"
        );
        assert_eq!(log.takes.get(), 5, "the gather ended at the next entry");
        assert_eq!(pending(&engine, &coll, 50), 50);
    }

    #[test]
    fn a_stop_during_a_later_gather_is_partly_applied_and_the_chunk_is_not() {
        // The stop arrives at the fifth key of the request, the second of the second chunk's
        // gather (the first chunk's took three). ADR-192 answers a stop after a commit
        // `partially_applied`, with what landed: the first chunk. The second chunk wrote
        // nothing, however far it had got.
        let (engine, coll, candidates, _dir) = indexed_jobs(3, 1);
        let stopper = std::sync::Arc::clone(&engine);
        let log = KeyLog::running_at(5, move || stopper.set_stopping());
        let spec = Held { inner: claim_all(), hold: &log };
        let failed = engine.modify_where(&coll, &candidates, &spec, None).unwrap_err();
        let StorageError::PartiallyApplied { applied, cause } = failed else {
            panic!("a stop after a commit is partly applied: {failed:?}");
        };
        assert_eq!(
            applied,
            crate::Applied::Modify { matched: 1, modified: 1, commits: 1, in_doubt: 0 }
        );
        assert!(
            matches!(*cause, StorageError::Stopping(crate::StopReason::DrainDeadline)),
            "{cause:?}"
        );
        assert_eq!(log.takes.get(), 5, "the second gather ended at its second key");
        let status = |id: i64| {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            doc.get_str("status").unwrap().to_string()
        };
        assert_eq!(
            (status(0), status(1), status(2)),
            ("claimed".to_string(), "pending".to_string(), "pending".to_string()),
            "chunk one stands; chunk two wrote nothing"
        );
    }

    // -----------------------------------------------------------------------
    // Unchanged documents are not written (ADR-208)
    // -----------------------------------------------------------------------

    /// A spec running real update operators, as the API's does.
    struct Operators {
        update: kimmy_query::update::Update,
        now: i64,
        expected: Option<Stamp>,
    }

    impl Operators {
        fn new(update: Document) -> Self {
            Self { update: kimmy_query::update::parse(&update).unwrap(), now: 1, expected: None }
        }

        /// A pipeline update, the stages of an array update body (ADR-265).
        fn pipeline(stages: Vec<Document>) -> Self {
            let stages: Vec<bson::Bson> = stages.into_iter().map(bson::Bson::Document).collect();
            Self {
                update: kimmy_query::update::parse_pipeline(&stages, &[]).unwrap(),
                now: 1,
                expected: None,
            }
        }
    }

    impl ModifySpec for Operators {
        fn matches(&self, _: &Document) -> kimmy_core::Result<bool> {
            Ok(true)
        }
        fn compare(&self, _: &Document, _: &Document) -> Ordering {
            Ordering::Equal
        }
        fn apply(&self, doc: &Document) -> std::result::Result<Option<Document>, String> {
            let mut next = doc.clone();
            kimmy_query::update::apply(&self.update, &mut next, self.now)
                .map_err(|e| e.to_string())?;
            Ok(Some(next))
        }
        fn upsert(&self) -> Option<std::result::Result<Document, String>> {
            None
        }
        fn expected_stamp(&self) -> Option<Stamp> {
            self.expected
        }
    }

    /// The stored record of one document, header and body, exactly as the
    /// table holds it: a write of any kind changes it, if only the stamp.
    fn raw_record(engine: &Engine, coll: &CollectionMeta, id: i64) -> Vec<u8> {
        use redb::ReadableDatabase;
        let txn = engine.db().begin_read().unwrap();
        let docs = txn.open_table(tables::DOCS).unwrap();
        let key = crate::docs::doc_key(&DocId::Int64(id)).unwrap();
        docs.get((coll.id.0, key.as_slice())).unwrap().unwrap().value().to_vec()
    }

    /// Everything a write leaves behind, to compare before and after.
    #[derive(Debug, PartialEq)]
    struct Footprint {
        commits: u64,
        oplog: u64,
        clock: kimmy_core::Hlc,
        records: Vec<Vec<u8>>,
    }

    fn footprint(engine: &Engine, coll: &CollectionMeta, ids: &[i64]) -> Footprint {
        Footprint {
            commits: engine.commits(),
            oplog: engine.oplog_entries().unwrap(),
            clock: engine.clock_last(),
            records: ids.iter().map(|id| raw_record(engine, coll, *id)).collect(),
        }
    }

    #[test]
    fn an_unchanged_update_writes_mints_logs_and_publishes_nothing() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "status": "paid"}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64, "status": "paid"}).unwrap();
        let before = footprint(&engine, &coll, &[1, 2]);

        let mut rx = engine.subscribe();
        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!(
            out,
            ModifyManyOutcome {
                examined: 2,
                matched: 2,
                modified: 0,
                commits: 0,
                stamp: None,
                version: None
            }
        );
        assert_eq!(footprint(&engine, &coll, &[1, 2]), before, "nothing reached the store");
        assert!(drain(&mut rx).is_empty(), "nothing was published");

        // `find_and_modify` the same: the document comes back, unwritten.
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &spec).unwrap();
        assert!(out.matched && !out.modified, "{out:?}");
        assert_eq!(out.stamp, None);
        assert_eq!(out.before, out.after);
        assert_eq!(out.after.unwrap().get_str("status").unwrap(), "paid");
        assert_eq!(footprint(&engine, &coll, &[1, 2]), before);
        assert!(drain(&mut rx).is_empty());
    }

    /// A pipeline update replicates as every update does: one `Replace` entry per changed
    /// document, carrying the whole stored result (ADR-265). A peer applies it by stamp
    /// and overwrite; a later change to a field diff will diff the result against what the
    /// writer saw.
    #[test]
    fn a_pipeline_update_logs_the_whole_result_as_one_replace_entry_per_changed_document() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "a": 1, "b": 10, "scratch": true}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64, "a": 2, "b": 20, "total": 22}).unwrap();
        let untouched = footprint(&engine, &coll, &[2]).records;
        let oplog = engine.oplog_entries().unwrap();

        let mut rx = engine.subscribe();
        let spec = Operators::pipeline(vec![
            doc! {"$set": {"total": {"$add": ["$a", "$b"]}}},
            doc! {"$unset": "scratch"},
        ]);
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        // Document 2 already holds exactly the result, value and type (the sum of two ints
        // is an int, ADR-268): it is not written. A `total` stored as a long would be.
        assert_eq!((out.matched, out.modified, out.commits), (2, 1, 1));
        assert_eq!(engine.oplog_entries().unwrap() - oplog, 1);
        assert_eq!(footprint(&engine, &coll, &[2]).records, untouched);

        let entries: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        assert_eq!(entries.len(), 1);
        let entry = &entries[0];
        assert_eq!(entry.kind, OpKind::Replace);
        assert_eq!(entry.doc_id, Some(DocId::Int64(1)));
        let body: Document = bson::deserialize_from_slice(entry.body.as_ref().unwrap()).unwrap();
        assert_eq!(body, doc! {"_id": 1_i64, "a": 1, "b": 10, "total": 11});
        // The body is byte for byte the stored one, in the key order stored.
        assert_eq!(
            bson::serialize_to_vec(&engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap()).unwrap(),
            entry.body.clone().unwrap()
        );
    }

    #[test]
    fn a_pipeline_update_gives_each_document_its_own_result() {
        let (engine, coll, _dir) = engine();
        for (id, n) in [(1_i64, 1), (2, 2), (3, 3)] {
            engine.insert(&coll, doc! {"_id": id, "n": n}).unwrap();
        }
        let spec = Operators::pipeline(vec![doc! {"$set": {"sq": {"$multiply": ["$n", "$n"]}}}]);
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (3, 3, 1));
        for (id, sq) in [(1_i64, 1), (2, 4), (3, 9)] {
            let stored = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            // The product of two ints is an int.
            assert_eq!(stored.get_i32("sq").unwrap(), sq);
        }
    }

    #[test]
    fn a_pipeline_that_leaves_the_document_byte_equal_writes_nothing() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "status": "paid", "n": 1_i64}).unwrap();
        let before = footprint(&engine, &coll, &[1]);
        let mut rx = engine.subscribe();
        for stages in [
            vec![doc! {"$set": {"status": "paid"}}],
            vec![doc! {"$set": {"n": {"$add": ["$n", 0]}}}],
            vec![doc! {"$replaceWith": "$$ROOT"}],
            vec![doc! {"$set": {"x": 1}}, doc! {"$unset": "x"}],
            vec![doc! {"$project": {"status": 1, "n": 1}}],
        ] {
            let spec = Operators::pipeline(stages.clone());
            let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
            assert_eq!((out.matched, out.modified, out.commits), (1, 0, 0), "{stages:?}");
            assert_eq!(footprint(&engine, &coll, &[1]), before, "{stages:?}");
        }
        assert!(drain(&mut rx).is_empty());
    }

    /// The reference's rule (ADR-268): a document whose only change is a numeric width
    /// IS modified, and the same value in the same type is not.
    #[test]
    fn a_change_of_numeric_width_alone_is_a_modification_and_the_same_type_is_not() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "n": 2_i64}).unwrap();
        engine.insert(&coll, doc! {"_id": 2_i64, "n": 2}).unwrap();
        engine.insert(&coll, doc! {"_id": 3_i64, "n": i32::MAX}).unwrap();
        // `$toInt`: an int stays an int (not modified); a stored long 2 becomes the int 2.
        let spec = Operators::pipeline(vec![doc! {"$set": {"n": {"$toInt": "$n"}}}]);
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified), (3, 1));
        // The reference's pipeline-update cases: the chain over the int maximum is an int
        // and writes nothing; `MAX + 1` is a long and writes.
        let chain = Operators::pipeline(vec![doc! {"$set": {"n": {"$add": ["$n", 1, -1]}}}]);
        let out = engine.modify_where(&coll, &Candidates::Scan, &chain, None).unwrap();
        assert_eq!((out.matched, out.modified), (3, 0));
        let grow = Operators::pipeline(vec![doc! {"$set": {"n": {"$add": ["$n", 1]}}}]);
        let out = engine.modify_where(&coll, &Candidates::Scan, &grow, None).unwrap();
        assert_eq!((out.matched, out.modified), (3, 3));
        let stored = engine.get(&coll, &DocId::Int64(3)).unwrap().unwrap();
        assert_eq!(stored.get_i64("n").unwrap(), i64::from(i32::MAX) + 1);
        let stored = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(stored.get_i32("n").unwrap(), 3);
    }

    #[test]
    fn a_chunk_of_changed_and_unchanged_documents_writes_and_logs_only_the_changed() {
        let (engine, coll, _dir) = engine();
        for (id, status) in [(1_i64, "paid"), (2, "due"), (3, "paid"), (4, "due")] {
            engine.insert(&coll, doc! {"_id": id, "status": status}).unwrap();
        }
        let unchanged = footprint(&engine, &coll, &[1, 3]).records;
        let (commits, oplog) = (engine.commits(), engine.oplog_entries().unwrap());

        let mut rx = engine.subscribe();
        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (4, 2, 1));
        assert_eq!(engine.commits() - commits, 1);
        assert_eq!(engine.oplog_entries().unwrap() - oplog, 2, "one entry per changed document");
        assert_eq!(footprint(&engine, &coll, &[1, 3]).records, unchanged);

        let published: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let ids: Vec<_> = published.iter().map(|e| e.doc_id.clone().unwrap()).collect();
        assert_eq!(ids, vec![DocId::Int64(2), DocId::Int64(4)]);
        assert_eq!(out.stamp, Some(published[1].stamp), "the last written document's stamp");
        assert_eq!(engine.document_stamp(&coll, &DocId::Int64(4)).unwrap(), out.stamp);
    }

    #[test]
    fn a_chunk_with_nothing_changed_commits_nothing_and_the_next_chunk_goes_on() {
        // Chunks of two over six documents: the first two chunks change
        // nothing and are aborted, the third writes. Every document is
        // visited once, and only the writing chunk is a commit.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        for id in 0..6_i64 {
            let status = if id < 4 { "paid" } else { "due" };
            engine.insert(&coll, doc! {"_id": id, "status": status}).unwrap();
        }
        let first_four = footprint(&engine, &coll, &[0, 1, 2, 3]).records;
        let commits = engine.commits();

        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.examined, out.matched, out.modified, out.commits), (6, 6, 2, 1));
        assert_eq!(engine.commits() - commits, 1);
        assert_eq!(footprint(&engine, &coll, &[0, 1, 2, 3]).records, first_four);
        assert_eq!(out.stamp, engine.document_stamp(&coll, &DocId::Int64(5)).unwrap());
    }

    #[test]
    fn an_unchanged_chunk_after_a_written_one_keeps_the_written_stamp() {
        // Chunks of two over six documents: the first chunk changes both of
        // its documents, the next two change nothing. The request's stamp is
        // the last document written, not cleared by the chunks after it.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        for id in 0..6_i64 {
            let status = if id < 2 { "due" } else { "paid" };
            engine.insert(&coll, doc! {"_id": id, "status": status}).unwrap();
        }
        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (6, 2, 1));
        assert!(out.stamp.is_some());
        assert_eq!(out.stamp, engine.document_stamp(&coll, &DocId::Int64(1)).unwrap());
    }

    #[test]
    fn an_unchanged_chunk_does_not_make_the_request_part_done() {
        // ADR-192 binds a request once it has committed. A chunk that changed
        // nothing committed nothing, so the chunk after it begins as a first
        // one does: past the drain deadline it still takes the writer and
        // commits, where a request already part done would stop.
        let (engine, coll, _dir) = engine();
        engine.set_multi_chunk_docs(2);
        // Two unchanged, then one to change: the second chunk is short, so
        // the request ends with it.
        for id in 0..3_i64 {
            let status = if id < 2 { "paid" } else { "due" };
            engine.insert(&coll, doc! {"_id": id, "status": status}).unwrap();
        }
        engine.set_stopping();
        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        let out = engine
            .modify_where(&coll, &Candidates::Scan, &spec, None)
            .expect("nothing was written before the second chunk, so it is a first commit");
        assert_eq!((out.matched, out.modified, out.commits), (3, 1, 1));
    }

    #[test]
    fn a_stale_stamp_is_refused_even_when_the_update_would_change_nothing() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "status": "paid"}).unwrap();
        let current = engine.document_stamp(&coll, &DocId::Int64(1)).unwrap().unwrap();
        let stale = Stamp::new(kimmy_core::Hlc::new(1, 0), current.node, current.epoch);

        let mut spec = Operators::new(doc! {"$set": {"status": "paid"}});
        spec.expected = Some(stale);
        let err = engine
            .modify_where(&coll, &Candidates::Scan, &spec, Some(1))
            .expect_err("a stale stamp is stale whatever the update");
        assert_eq!(stale_of(err), Some(current));

        // At the current stamp it is a no-op, and the stamp stays valid for
        // the next conditional write.
        spec.expected = Some(current);
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, Some(1)).unwrap();
        assert_eq!((out.matched, out.modified, out.stamp), (1, 0, None));
        let mut next = Operators::new(doc! {"$set": {"status": "refunded"}});
        next.expected = Some(current);
        let out = engine.modify_where(&coll, &Candidates::Scan, &next, Some(1)).unwrap();
        assert_eq!((out.matched, out.modified), (1, 1));
    }

    /// Whether `update` over `stored` writes, decided by the stored bytes.
    fn changes(stored: Document, update: Document) -> bool {
        let (engine, coll, _dir) = engine();
        let mut stored = stored;
        stored.insert("_id", 1_i64);
        engine.insert(&coll, stored).unwrap();
        let before = footprint(&engine, &coll, &[1]);
        let mut spec = Operators::new(update);
        spec.now = 1_700_000_000_000;
        let out = engine.modify_where(&coll, &Candidates::Scan, &spec, Some(1)).unwrap();
        assert_eq!(out.matched, 1);
        let changed = out.modified == 1;
        assert_eq!(changed, footprint(&engine, &coll, &[1]) != before, "the count is the store");
        assert_eq!(changed, out.commits == 1);
        changed
    }

    #[test]
    fn unchanged_is_byte_for_byte_and_type_strict() {
        // A number of another type is a change, though it compares equal.
        assert!(changes(doc! {"a": 1.0}, doc! {"$set": {"a": 1_i32}}));
        assert!(changes(doc! {"a": 1_i32}, doc! {"$set": {"a": 1_i64}}));
        assert!(changes(doc! {"a": 1_i64}, doc! {"$set": {"a": 1.0}}));
        assert!(!changes(doc! {"a": 1.0}, doc! {"$set": {"a": 1.0}}));
        assert!(!changes(doc! {"a": 1_i32}, doc! {"$set": {"a": 1_i32}}));
        // `-0.0` and `0.0` are equal numbers and different bytes.
        assert!(changes(doc! {"a": 0.0}, doc! {"$set": {"a": -0.0}}));
        // A NaN is the same NaN by its bytes, though it is unequal to itself.
        assert!(!changes(doc! {"a": f64::NAN}, doc! {"$set": {"a": f64::NAN}}));
        // `$set` of an existing field keeps its place, so the same value is
        // no change, and a new value does not move it.
        assert!(!changes(doc! {"a": 1_i32, "b": 2_i32}, doc! {"$set": {"a": 1_i32}}));
        assert!(!changes(doc! {"n": {"x": 1_i32, "y": 2_i32}}, doc! {"$set": {"n.x": 1_i32}}));
        assert!(changes(doc! {"a": "s", "b": 2_i32}, doc! {"$set": {"a": "t"}}));
        // A nested document with its fields in another order is a change.
        assert!(changes(
            doc! {"n": {"x": 1_i32, "y": 2_i32}},
            doc! {"$set": {"n": {"y": 2_i32, "x": 1_i32}}}
        ));
    }

    #[test]
    fn set_of_an_existing_field_keeps_its_position() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "a": 1_i32, "b": 2_i32}).unwrap();
        let spec = Operators::new(doc! {"$set": {"a": 5_i32}});
        engine.modify_where(&coll, &Candidates::Scan, &spec, Some(1)).unwrap();
        let doc = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(doc.keys().collect::<Vec<_>>(), ["_id", "a", "b"]);
    }

    #[test]
    fn each_operator_that_leaves_a_document_alone_writes_nothing() {
        // No change, so no write.
        assert!(!changes(doc! {"a": 1_i32}, doc! {"$unset": {"missing": ""}}));
        assert!(!changes(doc! {"n": 5_i64}, doc! {"$inc": {"n": 0_i64}}));
        assert!(!changes(doc! {"n": 2.5}, doc! {"$inc": {"n": 0.0}}));
        assert!(!changes(doc! {"n": 5_i64}, doc! {"$mul": {"n": 1_i64}}));
        assert!(!changes(doc! {"n": 5_i32}, doc! {"$bit": {"n": {"and": -1_i32}}}));
        assert!(!changes(doc! {"n": 5_i32}, doc! {"$bit": {"n": {"or": 4_i32}}}));
        assert!(!changes(doc! {"l": [1_i32, 5_i32]}, doc! {"$pull": {"l": {"$gt": 9_i32}}}));
        assert!(!changes(doc! {"n": 5_i64}, doc! {"$min": {"n": 9_i64}}));
        assert!(!changes(doc! {"n": 5_i64}, doc! {"$max": {"n": 1_i64}}));
        assert!(!changes(doc! {"l": [1_i32, 2_i32]}, doc! {"$push": {"l": {"$each": []}}}));
        assert!(!changes(doc! {"l": [1_i32, 2_i32]}, doc! {"$addToSet": {"l": 2_i32}}));
        assert!(!changes(
            doc! {"l": [1_i32, 2_i32]},
            doc! {"$addToSet": {"l": {"$each": [1_i32, 2_i32]}}}
        ));
        assert!(!changes(doc! {"l": [1_i32, 2_i32]}, doc! {"$pull": {"l": 9_i32}}));
        assert!(!changes(doc! {"l": [1_i32, 2_i32]}, doc! {"$pullAll": {"l": [9_i32]}}));
        assert!(!changes(doc! {"a": 1_i32}, doc! {"$rename": {"missing": "b"}}));
        assert!(!changes(doc! {"a": 1_i32}, doc! {"$setOnInsert": {"b": 1_i32}}));
        assert!(!changes(doc! {"l": []}, doc! {"$pop": {"l": 1_i32}}));

        // A change, even where it looks like none.
        //
        // An int64 operand widens a 32-bit field: a different type, so a
        // write. An int32 operand keeps it, so `$inc` by zero is no change.
        assert!(changes(doc! {"n": 5_i32}, doc! {"$inc": {"n": 0_i64}}));
        assert!(!changes(doc! {"n": 5_i32}, doc! {"$inc": {"n": 0_i32}}));
        assert!(changes(doc! {"n": 5_i32}, doc! {"$bit": {"n": {"or": 0_i64}}}));
        assert!(changes(doc! {"a": 1_i32}, doc! {"$bit": {"n": {"and": 0_i32}}}));
        assert!(changes(doc! {"l": [1_i32, 5_i32]}, doc! {"$pull": {"l": {"$gt": 4_i32}}}));
        assert!(!changes(doc! {"n": 5_i32}, doc! {"$mul": {"n": 1_i32}}));
        // `$currentDate` sets the time of the write over an earlier one.
        assert!(changes(
            doc! {"t": bson::DateTime::from_millis(0)},
            doc! {"$currentDate": {"t": true}}
        ));
        // `$push` with an empty `$each` creates the array it names.
        assert!(changes(doc! {"a": 1_i32}, doc! {"$push": {"l": {"$each": []}}}));
        assert!(changes(doc! {"a": 1_i32}, doc! {"$unset": {"a": ""}}));
        assert!(changes(doc! {"l": [1_i32]}, doc! {"$addToSet": {"l": 2_i32}}));
        assert!(changes(doc! {"a": 1_i32}, doc! {"$rename": {"a": "b"}}));
    }

    #[test]
    fn current_date_at_the_stored_instant_is_no_change() {
        // The rule is the bytes, not the operator: `$currentDate` changes the
        // document unless the stored time is already the time of this write.
        assert!(!changes(
            doc! {"t": bson::DateTime::from_millis(1_700_000_000_000)},
            doc! {"$currentDate": {"t": true}}
        ));
    }

    #[test]
    fn a_replacement_with_its_fields_reordered_is_a_change() {
        // Through the query language's own replacement, as `/update` and
        // `find_and_modify` run it: `_id` stays first, so the stored fields
        // again are no change, with or without `_id` in the replacement.
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64, "a": 1_i32, "b": 2_i32}).unwrap();
        let before = footprint(&engine, &coll, &[1]);
        for same in [doc! {"a": 1_i32, "b": 2_i32}, doc! {"a": 1_i32, "_id": 1_i64, "b": 2_i32}] {
            let out = engine.find_and_modify(&coll, &Candidates::Scan, &Operators::new(same));
            let out = out.unwrap();
            assert!(out.matched && !out.modified && out.stamp.is_none(), "{out:?}");
            let out = engine
                .modify_where(
                    &coll,
                    &Candidates::Scan,
                    &Operators::new(doc! {"a": 1_i32, "b": 2_i32}),
                    None,
                )
                .unwrap();
            assert_eq!((out.matched, out.modified, out.commits), (1, 0, 0));
        }
        assert_eq!(footprint(&engine, &coll, &[1]), before);

        let reordered = Operators::new(doc! {"b": 2_i32, "a": 1_i32});
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &reordered).unwrap();
        assert!(out.matched && out.modified && out.stamp.is_some(), "{out:?}");
        let doc = engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap();
        assert_eq!(doc.keys().collect::<Vec<_>>(), ["_id", "b", "a"]);
    }

    #[test]
    fn a_removal_is_always_a_change() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! {"_id": 1_i64}).unwrap();
        let remove = TestSpec {
            matches: |_: &Document| true,
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |_: &Document| Ok(None),
            upsert: None,
        };
        let out = engine.find_and_modify(&coll, &Candidates::Scan, &remove).unwrap();
        assert!(out.matched && out.modified && out.stamp.is_some(), "{out:?}");
        assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_none());
    }

    #[test]
    fn an_unchanged_document_keeps_its_index_entries_and_stays_findable() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                true,
                Some("status_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        engine.insert(&coll, doc! {"_id": 1_i64, "status": "paid"}).unwrap();

        let index = coll.index("status_1").unwrap();
        let probe = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("paid".into()),
            false,
        )])
        .unwrap();
        let candidates = Candidates::Index {
            index_id: index.id,
            ranges: vec![(probe.clone(), probe)].into(),
            both_bounds: false,
            exact: true,
        };
        let spec = Operators::new(doc! {"$set": {"status": "paid"}});
        for _ in 0..2 {
            let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
            assert_eq!((out.matched, out.modified), (1, 0));
        }
    }

    #[test]
    fn exact_index_ranges_stream_in_write_without_gathering_keys_and_merge_unkeyed() {
        let (engine, _coll, _dir) = engine();
        engine.set_multi_chunk_docs(3);
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("status_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> = (0..10_i64)
            .map(|id| {
                let status = if id % 2 == 0 { "open" } else { "retry" };
                doc! { "_id": id, "status": status, "v": 0_i64 }
            })
            .collect();
        engine.insert_many(&coll, batch).unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();

        let index = coll.index("status_1").unwrap();
        let encode = |s: &str| {
            let k = kimmy_core::keyenc::encode_compound_ordered(&[(
                bson::Bson::String(s.into()),
                false,
            )])
            .unwrap();
            let mut hi = k.clone();
            hi.push(0xFF);
            (k, hi)
        };

        // Phase 1: Single exact probe with NO unkeyed docs (exercises `exact_one_run_in_write`
        // across multiple chunks, seeking strictly past `after`, taking zero keys from KeyHold).
        let one = Candidates::Index {
            index_id: index.id,
            ranges: vec![encode("open")].into(),
            both_bounds: false,
            exact: true,
        };
        let hold = KeyLog::new();
        let spec = Held { inner: Operators::new(doc! { "$inc": { "v": 1_i64 } }), hold: &hold };
        let out = engine.modify_where(&coll, &one, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (5, 5, 2));
        assert_eq!(hold.takes.get(), 0, "exact single probe must gather zero keys");

        // Phase 2: Insert a multikey doc indexed under both "open" and "retry" (tests dedup in
        // exact union) and run multi-probe `$in` union (exact): deduplicates id 10 (incremented
        // ONCE, +10 not +20) across chunks with zero KeyHold takes.
        engine
            .insert(&coll, doc! { "_id": 10_i64, "status": ["open", "retry"], "v": 0_i64 })
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let mut ranges = vec![encode("open"), encode("retry")];
        ranges.sort();
        let union = Candidates::Index {
            index_id: index.id,
            ranges: ranges.into(),
            both_bounds: false,
            exact: true,
        };
        let hold_union = KeyLog::new();
        let spec_union =
            Held { inner: Operators::new(doc! { "$inc": { "v": 10_i64 } }), hold: &hold_union };
        let out_u = engine.modify_where(&coll, &union, &spec_union, None).unwrap();
        assert_eq!((out_u.matched, out_u.modified, out_u.commits), (11, 11, 4));
        assert_eq!(hold_union.takes.get(), 0, "exact $in union must gather zero keys");
        for id in 0..11_i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            let expected = match id {
                0 | 2 | 4 | 6 | 8 => 11,
                _ => 10,
            };
            assert_eq!(doc.get_i64("v").unwrap(), expected, "id {id}");
        }

        // Bounded multi-probe `$in` union (limit = 4) updates exact `_id` prefix 0, 1, 2, 3.
        let hold_lim = KeyLog::new();
        let spec_lim =
            Held { inner: Operators::new(doc! { "$inc": { "v": 100_i64 } }), hold: &hold_lim };
        let out_lim = engine.modify_where(&coll, &union, &spec_lim, Some(4)).unwrap();
        assert_eq!((out_lim.matched, out_lim.modified), (4, 4));
        assert_eq!(hold_lim.takes.get(), 0, "bounded exact $in union must gather zero keys");
        for id in 0..11_i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            let base = match id {
                0 | 2 | 4 | 6 | 8 => 11,
                _ => 10,
            };
            let expected = if id < 4 { base + 100 } else { base };
            assert_eq!(doc.get_i64("v").unwrap(), expected, "bounded id {id}");
        }

        // Phase 3: Replicate an unkeyed doc (>1000 array elements, filed under `UNKEYED`) that
        // still contains "open", and verify a single exact probe merges `UNKEYED` in `_id` order
        // and updates it with zero KeyHold takes.
        let mut too_many: Vec<bson::Bson> = Vec::with_capacity(1005);
        too_many.push(bson::Bson::String("open".into()));
        for n in 0..1004 {
            too_many.push(bson::Bson::String(format!("tag-{n}")));
        }
        let unkeyed_doc = doc! { "_id": 11_i64, "status": too_many, "v": 0_i64 };
        let now =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
                as u64;
        let replicated = kimmy_core::OplogEntry {
            stamp: kimmy_core::Stamp::new(
                kimmy_core::Hlc::new(now + 100_000, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: kimmy_core::OpKind::Replace,
            collection: coll.id,
            doc_id: Some(DocId::Int64(11)),
            body: Some(bson::serialize_to_vec(&unkeyed_doc).unwrap()),
            meta: None,
        };
        assert!(engine.apply_remote(&coll, &replicated).unwrap());
        let coll = engine.get_collection("app", "jobs").unwrap();
        assert_eq!(
            engine.unkeyed_count(&coll, index.id).unwrap(),
            1,
            "doc 11 must be filed under UNKEYED"
        );
        let hold_u = KeyLog::new();
        let spec_repair = Held {
            inner: Operators::new(doc! { "$set": { "status": "open", "v": 99_i64 } }),
            hold: &hold_u,
        };
        let out_repair = engine.modify_where(&coll, &one, &spec_repair, None).unwrap();
        assert_eq!((out_repair.matched, out_repair.modified), (7, 7));
        assert_eq!(hold_u.takes.get(), 0, "exact probe with UNKEYED must gather zero keys");
        assert_eq!(
            engine.get(&coll, &DocId::Int64(11)).unwrap().unwrap().get_i64("v").unwrap(),
            99,
            "unkeyed document must be visited and updated by single exact probe"
        );
        assert_eq!(engine.unkeyed_count(&coll, index.id).unwrap(), 0);
    }

    #[test]
    fn recreated_same_name_compound_index_between_chunks_falls_back_to_scan() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(Engine::open(&dir.path().join("kimmy.redb")).unwrap());
        engine.set_multi_chunk_docs(2);
        engine.create_collection("app", "jobs").unwrap();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("idx".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> = (0..4_i64)
            .map(|id| doc! { "_id": id, "status": "open", "seq": id, "v": 0_i64 })
            .collect();
        engine.insert_many(&coll, batch).unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();

        let index = coll.index("idx").unwrap();
        let lower = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("open".into()),
            false,
        )])
        .unwrap();
        let mut upper = lower.clone();
        upper.push(0xFF);
        let candidates = Candidates::Index {
            index_id: index.id,
            ranges: vec![(lower, upper)].into(),
            both_bounds: false,
            exact: true,
        };

        let racer = Arc::clone(&engine);
        crate::sync::race_hooks::at(crate::sync::race_hooks::Race::BetweenChunks, move || {
            racer.drop_index("app", "jobs", "idx").unwrap();
            racer
                .create_index(
                    "app",
                    "jobs",
                    vec![
                        kimmy_core::IndexField::ascending("status"),
                        kimmy_core::IndexField::ascending("seq"),
                    ],
                    false,
                    Some("idx".into()),
                )
                .unwrap();
        });

        let calls = AtomicUsize::new(0);
        let spec = TestSpec {
            matches: |d: &Document| d.get_str("status").is_ok_and(|s| s == "open"),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: |d: &Document| {
                let n = calls.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                if n > 10 {
                    return Err(format!("exceeded apply cap ({n}) on {d:?}"));
                }
                let mut next = d.clone();
                let v = d.get_i64("v").unwrap_or(0);
                next.insert("v", v + 1);
                Ok(Some(next))
            },
            upsert: None,
        };

        let out = engine.modify_where(&coll, &candidates, &spec, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (4, 4, 2));
        for id in 0..4_i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_i64("v").unwrap(), 1, "id {id} must be updated exactly once");
        }
    }

    #[test]
    fn recreated_same_name_index_with_different_definition_falls_back_to_scan() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("idx".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> = (0..5_i64)
            .map(|id| doc! { "_id": id, "status": "open", "other": "x", "v": 0_i64 })
            .collect();
        engine.insert_many(&coll, batch).unwrap();
        let planned_coll = engine.get_collection("app", "jobs").unwrap();

        let index = planned_coll.index("idx").unwrap();
        let lower = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("open".into()),
            false,
        )])
        .unwrap();
        let mut upper = lower.clone();
        upper.push(0xFF);
        let candidates = Candidates::Index {
            index_id: index.id,
            ranges: vec![(lower, upper)].into(),
            both_bounds: false,
            exact: true,
        };

        let matching = |delta: i64| TestSpec {
            matches: |d: &Document| d.get_str("status").is_ok_and(|s| s == "open"),
            compare: |_: &Document, _: &Document| Ordering::Equal,
            apply: move |d: &Document| {
                let mut next = d.clone();
                let v = d.get_i64("v").unwrap_or(0);
                next.insert("v", v + delta);
                Ok(Some(next))
            },
            upsert: None,
        };

        // Recreate under the same name on a different field.
        engine.drop_index("app", "jobs", "idx").unwrap();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("other")],
                false,
                Some("idx".into()),
            )
            .unwrap();
        let out = engine.modify_where(&planned_coll, &candidates, &matching(1), None).unwrap();
        assert_eq!((out.matched, out.modified), (5, 5), "different-field recreate must fall back");

        // Recreate under the same name with a narrower partial filter.
        engine.drop_index("app", "jobs", "idx").unwrap();
        engine
            .create_index_with(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Default::default(),
                Some("idx".into()),
                None,
                Some(doc! { "flag": true }),
            )
            .unwrap();
        let out = engine.modify_where(&planned_coll, &candidates, &matching(10), None).unwrap();
        assert_eq!((out.matched, out.modified), (5, 5), "narrower partial filter must fall back");

        // Recreate under the same name with opposite sort direction.
        engine.drop_index("app", "jobs", "idx").unwrap();
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::descending("status")],
                false,
                Some("idx".into()),
            )
            .unwrap();
        let out = engine.modify_where(&planned_coll, &candidates, &matching(100), None).unwrap();
        assert_eq!((out.matched, out.modified), (5, 5), "reversed direction must fall back");

        for id in 0..5_i64 {
            let doc = engine.get(&planned_coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_i64("v").unwrap(), 111, "id {id}");
        }

        // Defense-in-depth checks on `index_usable_in_write`: a collection whose
        // standing id differs from `coll.id`, or an `index_id` absent from `coll`,
        // is rejected.
        let fresh_coll = engine.get_collection("app", "jobs").unwrap();
        let mut wrong_id = fresh_coll.clone();
        wrong_id.id = kimmy_core::CollectionId(fresh_coll.id.0 ^ 1);
        let txn = engine.begin_write(WriterHolder::Write).unwrap();
        assert!(!engine.index_usable_in_write(&txn, &wrong_id, index.id, false).unwrap());
        assert!(!engine.index_usable_in_write(&txn, &fresh_coll, index.id ^ 1, false).unwrap());
        txn.abort().unwrap();

        // Defense-in-depth on `visit_exact_keys_in_write`: both the single-run
        // and merged-run walkers require exact key equality (`k == lower`), so a
        // prefix key never matches longer compound entries even when `upper`
        // extends past continuations.
        engine.drop_index("app", "jobs", "idx").unwrap();
        engine
            .create_index(
                "app",
                "jobs",
                vec![
                    kimmy_core::IndexField::ascending("status"),
                    kimmy_core::IndexField::ascending("other"),
                ],
                false,
                Some("idx".into()),
            )
            .unwrap();
        let compound_coll = engine.get_collection("app", "jobs").unwrap();
        let compound_idx = compound_coll.index("idx").unwrap();
        let prefix = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("open".into()),
            false,
        )])
        .unwrap();
        let mut prefix_hi = prefix.clone();
        prefix_hi.push(0xFF);
        let other_prefix = kimmy_core::keyenc::encode_compound_ordered(&[(
            bson::Bson::String("closed".into()),
            false,
        )])
        .unwrap();
        let mut other_hi = other_prefix.clone();
        other_hi.push(0xFF);
        let txn = engine.begin_write(WriterHolder::Write).unwrap();
        let mut visited_single = 0usize;
        crate::index::visit_exact_keys_in_write(
            &engine,
            &txn,
            compound_coll.id,
            compound_idx.id,
            &vec![(prefix.clone(), prefix_hi.clone())].into(),
            None,
            |_| {
                visited_single += 1;
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(visited_single, 0, "single exact walker must reject longer compound keys");
        let mut visited_merged = 0usize;
        crate::index::visit_exact_keys_in_write(
            &engine,
            &txn,
            compound_coll.id,
            compound_idx.id,
            &vec![(other_prefix, other_hi), (prefix, prefix_hi)].into(),
            None,
            |_| {
                visited_merged += 1;
                Ok(true)
            },
        )
        .unwrap();
        assert_eq!(visited_merged, 0, "merged exact walker must reject longer compound keys");
        txn.abort().unwrap();
    }

    #[test]
    fn exact_index_streaming_mutating_indexed_field_across_chunks() {
        let (engine, _coll, _dir) = engine();
        engine.set_multi_chunk_docs(3);
        engine
            .create_index(
                "app",
                "jobs",
                vec![kimmy_core::IndexField::ascending("status")],
                false,
                Some("status_1".into()),
            )
            .unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let batch: Vec<Document> =
            (0..10_i64).map(|id| doc! { "_id": id, "status": "open", "v": 0_i64 }).collect();
        engine.insert_many(&coll, batch).unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();

        let index = coll.index("status_1").unwrap();
        let encode = |s: &str| {
            let k = kimmy_core::keyenc::encode_compound_ordered(&[(
                bson::Bson::String(s.into()),
                false,
            )])
            .unwrap();
            let mut hi = k.clone();
            hi.push(0xFF);
            (k, hi)
        };

        // Single exact probe mutating the indexed field ("open" -> "closed") across chunks.
        let one = Candidates::Index {
            index_id: index.id,
            ranges: vec![encode("open")].into(),
            both_bounds: false,
            exact: true,
        };
        let hold_one = KeyLog::new();
        let spec_one = Held {
            inner: Operators::new(doc! { "$set": { "status": "closed" }, "$inc": { "v": 1_i64 } }),
            hold: &hold_one,
        };
        let out = engine.modify_where(&coll, &one, &spec_one, None).unwrap();
        assert_eq!((out.matched, out.modified, out.commits), (10, 10, 4));
        assert_eq!(hold_one.takes.get(), 0, "exact single probe must gather zero keys");
        for id in 0..10_i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "closed", "id {id}");
            assert_eq!(doc.get_i64("v").unwrap(), 1, "id {id}");
        }
        let rerun = engine.modify_where(&coll, &one, &spec_one, None).unwrap();
        assert_eq!((rerun.matched, rerun.modified, rerun.commits), (0, 0, 0));

        // Exact `$in: ["open", "retry"]` mutating "open" -> "retry" across chunks: moved entries
        // under "retry" sit at or below the chunk watermark `after`, so each document is updated
        // exactly once.
        let union_batch: Vec<Document> = (10..20_i64)
            .map(|id| {
                let status = if id % 2 == 0 { "open" } else { "retry" };
                doc! { "_id": id, "status": status, "v": 0_i64 }
            })
            .collect();
        engine.insert_many(&coll, union_batch).unwrap();
        let coll = engine.get_collection("app", "jobs").unwrap();
        let mut ranges = vec![encode("open"), encode("retry")];
        ranges.sort();
        let union = Candidates::Index {
            index_id: index.id,
            ranges: ranges.into(),
            both_bounds: false,
            exact: true,
        };
        let hold_union = KeyLog::new();
        let spec_union = Held {
            inner: Operators::new(doc! { "$set": { "status": "retry" }, "$inc": { "v": 1_i64 } }),
            hold: &hold_union,
        };
        let out_u = engine.modify_where(&coll, &union, &spec_union, None).unwrap();
        assert_eq!((out_u.matched, out_u.modified, out_u.commits), (10, 10, 4));
        assert_eq!(hold_union.takes.get(), 0, "exact $in union must gather zero keys");
        for id in 10..20_i64 {
            let doc = engine.get(&coll, &DocId::Int64(id)).unwrap().unwrap();
            assert_eq!(doc.get_str("status").unwrap(), "retry", "id {id}");
            assert_eq!(doc.get_i64("v").unwrap(), 1, "id {id} must be updated once");
        }
    }
}
