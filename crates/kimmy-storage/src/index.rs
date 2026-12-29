//! Secondary index maintenance.
//!
//! Index entries are written in the **same transaction** as the document they
//! describe. Anything less and an index can disagree with the data it indexes,
//! which does not crash — it silently returns wrong query results.
//!
//! An index is only ever an *access path*: it answers "which documents might
//! match", and the caller must still apply the full filter to every candidate.
//! The one exception is a unique index, which additionally enforces a
//! constraint.

use std::borrow::Cow;

use bson::{Bson, Document};
use kimmy_core::key_ranges::KeyRanges;
use kimmy_core::{CollectionId, DocId, Error as CoreError, PartialView, Stamp, keyenc, path};
use redb::{ReadableDatabase, ReadableTable};

use crate::engine::WriterHolder;
use crate::error::{Result, StorageError};
use crate::meta::{Enforcement, IndexField, IndexMeta};
use crate::tables;
use crate::walk::{
    TableTypes, WalkScope, WalkStop, WalkTable, open_walk_table, open_walk_table_in,
};

/// Guard against an index producing a combinatorial number of entries for one
/// document. A compound index over two array fields would write the cartesian
/// product, `|a| × |b|` entries; this is the backstop behind that rule, and the
/// ceiling for a single-field index over one very large array.
const MAX_KEYS_PER_DOCUMENT: usize = 1_000;

/// The most bytes the keys of one document in one index may take together, for a write a client
/// makes: four times the largest document.
///
/// A compound index has a key for each element of an array, and each holds the other fields
/// whole, so a field of a few megabytes beside a thousand elements is a write of gigabytes. A
/// document that a peer or an earlier release has taken is keyed as it was: its keys are made
/// again to be removed, and must be the ones that were stored.
const MAX_KEY_BYTES_PER_DOCUMENT: usize = 4 * kimmy_core::limits::MAX_DOCUMENT_BYTES;

/// How many bytes of index entries end a commit of a request that is made in several (an update or
/// a delete of many documents, `$merge`, `$out`): the next document goes into the next one, and the
/// writer is free for others between them. It is what one document may have in one index, so a
/// commit of one document that has it is divided no further. Smaller under test, where a request
/// that passes it is a few hundred documents and not a minute of writing.
pub(crate) const ENTRY_BYTES_ENDING_A_COMMIT: usize =
    if cfg!(test) { 512 * 1024 } else { MAX_KEY_BYTES_PER_DOCUMENT };

/// The most bytes of index entries that a client's request may add in one commit, where it cannot be
/// divided: a document with all its indexes, or a bulk insert, which is stored whole or not at all.
///
/// The writer is one, so every other write of the node waits for as long as one commit takes. Four
/// times what ends a commit that can be divided: a document may have what one index allows it in
/// four of them.
pub(crate) const MAX_ENTRY_BYTES_OF_A_REQUEST: usize = 4 * ENTRY_BYTES_ENDING_A_COMMIT;

/// The most bytes of keys that a request makes before it has the writer, where many may be at it
/// together: what a wave of writes takes of documents. The rest are made under the writer.
pub(crate) const MAX_READY_KEY_BYTES: usize = 4 * 1024 * 1024;

/// What an entry takes beside its key and its document's: the collection's id and the index's.
const ENTRY_IDS_BYTES: usize = size_of::<u64>() + size_of::<u32>();

/// The bytes of the entries of `keys` for the document `doc_key`.
fn entry_bytes(keys: &[Vec<u8>], doc_key: &[u8]) -> usize {
    keys.iter().map(|key| key.len() + doc_key.len() + ENTRY_IDS_BYTES).sum()
}

/// What a client's request may add on this member in one commit: [`MAX_ENTRY_BYTES_OF_A_REQUEST`], and no
/// more than a quarter of the memory that one write may take there (ADR-318). Until the commit is made
/// the entries are in memory as keys, as pages and for the commit log.
fn most_entry_bytes(engine: &crate::Engine) -> usize {
    MAX_ENTRY_BYTES_OF_A_REQUEST.min(engine.memory_of_a_write() / 4)
}

/// The bytes of index entries that a client's request has asked for in one commit, held to
/// [`most_entry_bytes`]. A replicated write and a rewind are not counted: what a member has
/// accepted is stored.
#[derive(Default)]
pub(crate) struct RequestEntries(usize);

impl RequestEntries {
    pub(crate) fn bytes(&self) -> usize {
        self.0
    }

    fn add(&mut self, engine: &crate::Engine, keys: &[Vec<u8>], doc_key: &[u8]) -> Result<()> {
        self.0 = self.0.saturating_add(entry_bytes(keys, doc_key));
        let max = most_entry_bytes(engine);
        if self.0 <= max {
            return Ok(());
        }
        Err(StorageError::Core(CoreError::ValueTooLarge {
            what: "what this write would add to the indexes",
            bytes: self.0,
            max,
            limit: format!(
                "{} MiB limit of index entries that one commit may add",
                max / (1024 * 1024)
            ),
            remedy: "a compound index has an entry for each element of an array, and each holds \
                     the other fields whole: insert fewer documents in one request, or index fewer \
                     elements beside a large field",
        }))
    }
}

/// Up to how many documents a collection has for an index over it to be built in a commit like any other (ADR-305, point 7).
/// An entry is some 60 to 100 bytes, so the frame stays near 1 MB; at a few entries for each document it is still one.
pub(crate) const LOGGED_BUILD_DOCUMENTS: u64 = if cfg!(test) { 64 } else { 10_000 };

/// The index key under which a document the index **cannot key** is filed.
///
/// Empty on purpose. Every real key begins with a type tag byte
/// (`kimmy_core::keyenc`), so no document ever produces an empty key, and an
/// empty slice sorts before every non-empty one — so the unkeyed run of an
/// index sits at the front of its entries. That is what lets it live in
/// `INDEX_ENTRIES` beside the real keys: a drop, a backup and a migration cover
/// it with no code of their own.
///
/// **It is not disjoint from every range a query can ask for**, which this
/// comment used to claim. A range with an unbounded lower end encodes that end
/// as the empty key — the unkeyed run itself — so such a range walked the run a
/// second time, after it had already been walked as the prepended range. The
/// document came back twice: `count` over-counted, a sorted `find` returned the
/// same `_id` twice, and `explain` over-reported entries read. Every range a
/// query asks for now starts at [`ABOVE_SENTINELS`] instead, which makes the claim
/// true rather than merely stated.
///
/// A document is unkeyable when the index cannot derive a finite, exact set
/// of keys for it: arrays at two of a compound index's paths, or more than
/// [`MAX_KEYS_PER_DOCUMENT`] keys. (A `Decimal128` at an indexed path was the
/// third reason until storage schema 5 gave it an exact key, ADR-238.) It is
/// stored all the same — an index is an access path, not a schema — and every
/// scan of the index reads this run beside its ranges and rechecks each
/// document against the full filter like any other candidate. Too wide, never
/// too narrow. Refusing the document instead was how one member's index made
/// a document another member had legally accepted impossible to replicate
/// ([ADR-139](../../../docs/decisions.md)).
pub(crate) const UNKEYED: &[u8] = &[];

/// The key under which a **schema 4** store's partial indexes filed a document
/// whose membership 0.50 and earlier could not decide
/// ([ADR-185](../../../docs/decisions.md)): a `Decimal128` at a path the filter
/// reads, which the canonical order then ranked equal to every number.
///
/// **No build since storage schema 5 writes or reads this run** (ADR-238). The
/// comparator places a decimal by its exact value, so the filter decides such a
/// document like any other and the index holds exactly what the filter selects:
/// a query, a write, a TTL pass and the index listing need not look.
pub(crate) const UNDECIDABLE: &[u8] = &[0x00];

/// Where every query's range starts: strictly above every sentinel run, and
/// above schema 4's [`UNDECIDABLE`] run too.
///
/// **Derived from the key encoding, not written out.** A literal here could drift
/// from the tag table it depends on, and a second sentinel run has already
/// caught this once: raising a range to `[0x00]` was correct while that was above
/// every sentinel, and became a repeat of the ADR-139 double-visit the moment
/// `UNDECIDABLE` moved in at that byte.
pub(crate) const ABOVE_SENTINELS: &[u8] = &[kimmy_core::keyenc::LEAST_KEY_TAG];

/// Every sentinel run a schema 5 store holds, in key order.
pub(crate) const SENTINELS: [&[u8]; 1] = [UNKEYED];

/// Whether `key` is a sentinel run rather than a real index key.
///
/// **Ask this, never `key.is_empty()`.** Emptiness meant "sentinel" while there
/// was one sentinel, and three places relied on it: the multikey
/// de-duplication skipped such entries, and two counters attributed them. Adding
/// `UNDECIDABLE` at `[0x00]` made every one of those silently wrong — the
/// de-duplication skipped a run it should have let through, so documents in it
/// vanished from every answer, which an executor differential caught and a
/// membership model could not. There is one sentinel again since schema 5, and
/// the rule stands for the next one.
pub(crate) fn is_sentinel(key: &[u8]) -> bool {
    SENTINELS.contains(&key)
}

/// Why an index could not key a document: the stable name an event and the
/// unkeyed listing carry, and what a local refusal words itself from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UnkeyedCause {
    /// Arrays at two of a compound index's paths.
    ParallelArrays,
    /// More than [`MAX_KEYS_PER_DOCUMENT`] keys from one document.
    TooManyKeys,
    /// Keys of more than [`MAX_KEY_BYTES_PER_DOCUMENT`] in all. Only a client's write is held to
    /// it, and that is refused: no document is filed for it.
    KeysTooLarge,
    /// The key encoder refused a value. Unreachable since schema 5, kept as a
    /// filing rather than a panic.
    Unencodable,
    /// A position of an index path (`a.0`) is inside an array one of whose direct
    /// elements is a document holding a field of that name: the reference's 16746,
    /// "Ambiguous field name found in array" (q7s3g 133, q7s3j 151-186).
    AmbiguousPosition,
}

impl UnkeyedCause {
    /// The name on the wire, written out so a rename of a variant cannot
    /// rename a value clients branch on.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ParallelArrays => "parallel_arrays",
            Self::TooManyKeys | Self::KeysTooLarge => "too_many_keys",
            Self::Unencodable => "unencodable",
            Self::AmbiguousPosition => "ambiguous_position",
        }
    }
}

/// What an index derives from one document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DocumentKeys {
    /// The document's keys, and whether it makes the index multikey.
    Keyed { keys: Vec<Vec<u8>>, multikey: bool },
    /// The index cannot key this document; it is filed under [`UNKEYED`].
    ///
    /// `multikey` is still reported: a document with arrays at two indexed
    /// paths held arrays, and the flag is a one-way observation of that.
    Unkeyed { reason: String, cause: UnkeyedCause, multikey: bool },
    // There is no third answer. Through schema 4 a document holding a
    // `Decimal128` at a path the partial filter reads, and not selected by it,
    // was `Undecidable` (ADR-185): held in its own run, never enforced. The
    // comparator places a decimal by its exact value since ADR-238, so the
    // filter's "no" is an answer, and such a document is outside the index
    // like any other the filter does not select: `Keyed` with no keys.
}

/// How an index key reads a path segment as a position: as a read does (`0`, or a digit 1-9 and
/// digits; `00` and `01` are field names, q7s3f 48-82). The key walk and [`parallel_arrays`]
/// both read it here, so that they cannot disagree, and the filter reads the same.
const INDEX_POSITIONS: path::Positions = path::Positions::Read;

/// Compute every index key a document contributes, refusing a document the
/// index cannot key.
///
/// The strict form, for the one place a refusal is the right answer: a
/// **local** write against a unique index, where a client is present to be
/// told and an index that reports a constraint it does not hold is worse
/// than no index (ADR-020). Storage and replication go through
/// [`document_keys`], which never refuses a document — it reports the
/// document as unkeyed, and the index files it as such.
pub fn index_keys(index: &IndexMeta, doc: &Document) -> Result<Vec<Vec<u8>>> {
    match document_keys(index, doc)? {
        DocumentKeys::Keyed { keys, .. } => Ok(keys),
        DocumentKeys::Unkeyed { reason, .. } => {
            Err(StorageError::Core(CoreError::InvalidQuery(reason)))
        }
    }
}

/// Every index key a document contributes, or the reason it contributes none.
///
/// Returns more than one key when a field holds an array — a *multikey*
/// index. Both the individual elements and the array as a whole are indexed,
/// so that `{tags: "b"}` and `{tags: ["a","b"]}` are each answerable from the
/// index. Indexing only the elements would leave whole-array equality with no
/// entry, and the planner would return an incomplete result.
///
/// Multikey means some field contributed more than one value: it held an
/// array, or its path fanned out through one (`a.b` over `{a: [{b: 1},
/// {b: 2}]}`). That is the condition under which a two-sided key range stops
/// being sound, so it is what the write path records — see
/// [`IndexMeta::multikey`].
///
/// A document the index cannot key comes back as [`DocumentKeys::Unkeyed`]
/// rather than as an error, because on a leaderless store there is nobody to
/// refuse it to: a replicated write was accepted by the member that took it,
/// and refusing it here would mean the two members never agree (ADR-020).
/// The only error left is a partial filter that will not parse, which is a
/// fact about the definition rather than the document.
pub(crate) fn document_keys(index: &IndexMeta, doc: &Document) -> Result<DocumentKeys> {
    keys_within(index, doc, usize::MAX)
}

/// [`document_keys`] of a document that a client writes, whose keys may take
/// [`MAX_KEY_BYTES_PER_DOCUMENT`]: one over it is unkeyed, which is refused to a client.
fn client_document_keys(index: &IndexMeta, doc: &Document) -> Result<DocumentKeys> {
    keys_within(index, doc, MAX_KEY_BYTES_PER_DOCUMENT)
}

fn keys_within(index: &IndexMeta, doc: &Document, most: usize) -> Result<DocumentKeys> {
    keys_selected(index, membership(index)?.as_ref(), doc, most)
}

/// The partial filter of an index, to be asked about documents. An index build reads it once.
fn membership(index: &IndexMeta) -> Result<Option<PartialView<'_>>> {
    #[cfg(test)]
    MEMBERSHIPS_READ.with(|n| n.set(n.get() + 1));
    Ok(index.membership().transpose()?)
}

#[cfg(test)]
thread_local! {
    /// How often this thread has read the partial filter of an index.
    static MEMBERSHIPS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// [`keys_within`] with the index's own filter, as [`membership`] reads it.
fn keys_selected(
    index: &IndexMeta,
    filter: Option<&PartialView<'_>>,
    doc: &Document,
    most: usize,
) -> Result<DocumentKeys> {
    // A partial index holds exactly the documents its filter selects, as `find`
    // reads the filter (ADR-183) -- a `Decimal128` at a path the filter reads
    // included, since the comparator places it by its exact value (ADR-238,
    // which removed ADR-185's undecidable run). That is the rule containment is
    // proven against, the one a partial unique index enforces on, and the one
    // TTL expiry re-checks before it deletes. Returning no keys here is what
    // makes membership fall out of the ordinary maintenance path: entering the
    // filter adds entries, leaving it removes them, because `apply_entries`
    // derives both sides from this function.
    //
    // The early return also keeps a document outside the index from flipping
    // the multikey flag — an array it holds is not in the index, so it cannot
    // make an index range unsound. Nor is such a document ever unkeyed: it is
    // not in the index at all.
    if filter.is_some_and(|filter| !filter.selects(doc)) {
        return Ok(DocumentKeys::Keyed { keys: Vec::new(), multikey: false });
    }

    // Per field, the set of values this document offers: every value the path reaches, the
    // items of every array among them and the array itself, and a null for an element that
    // lacks the field, a scalar or nested-array element, or no value at all (q7s3 resolver
    // rule, section 2(e)). A position inside an array keys that element only; a clash with a
    // field of that name files the document unkeyed (`ambiguous_position`), never keyed.
    let rule = path::Rule {
        mode: path::Mode::Key,
        on_ambiguous: path::OnAmbiguous::Unkeyed,
        positions: INDEX_POSITIONS,
    };
    static NULL: Bson = Bson::Null;
    let mut per_field: Vec<Vec<&Bson>> = Vec::with_capacity(index.fields.len());
    let mut multikey = false;
    let mut ambiguous = false;

    for field in &index.fields {
        let mut values: Vec<&Bson> = Vec::new();
        let walked = match path::walk_document(doc, &field.path, rule) {
            Ok(walked) => walked,
            // Not reachable with `Unkeyed`; filed as the same cause rather than a panic.
            Err(path::Ambiguous16746) => {
                ambiguous = true;
                per_field.push(vec![&NULL]);
                continue;
            }
        };
        ambiguous |= walked.ambiguous;

        for (value, _by_position) in &walked.values {
            if let Bson::Array(items) = value {
                multikey = true;
                values.extend(items);
                // ...and the array itself, for whole-array equality.
                values.push(value);
            } else {
                values.push(value);
            }
        }
        // A path that reaches several values, or a value and a null, has fanned out through an
        // array of documents: multikey even though no value is itself an array.
        multikey |= walked.values.len() + usize::from(walked.lacked) > 1;
        // A missing field indexes as null, so `{a: null}` and `{a: {$exists: false}}` remain
        // answerable, and so does an element lacking the field beside one that has it.
        if walked.lacked || values.is_empty() {
            values.push(&NULL);
        }

        // Duplicate elements would produce identical keys; drop them early.
        values.dedup_by(|a, b| kimmy_core::canonical_cmp(a, b) == std::cmp::Ordering::Equal);
        per_field.push(values);
    }

    let unkeyed = |cause: UnkeyedCause, reason: String| {
        Ok(DocumentKeys::Unkeyed {
            reason: format!("index {:?} cannot key this document: {reason}", index.name),
            cause,
            multikey,
        })
    };

    if ambiguous {
        return unkeyed(UnkeyedCause::AmbiguousPosition, path::Ambiguous16746.to_string());
    }

    if index.fields.len() > 1 && parallel_arrays(index, doc).is_some() {
        return unkeyed(
            UnkeyedCause::ParallelArrays,
            "a compound index may span at most one array field".into(),
        );
    }

    // Cartesian product across fields, counted before any of it is made: each key of a large
    // array holds the document's other fields whole.
    let count = per_field.iter().fold(1usize, |count, values| count.saturating_mul(values.len()));
    if count > MAX_KEYS_PER_DOCUMENT {
        return unkeyed(
            UnkeyedCause::TooManyKeys,
            format!("it would produce more than {MAX_KEYS_PER_DOCUMENT} entries"),
        );
    }
    // A compound key is the keys of its fields one after the other, so each value is encoded once.
    let mut parts: Vec<Vec<Vec<u8>>> = Vec::with_capacity(per_field.len());
    let mut bytes = 0usize;
    for (field, values) in index.fields.iter().zip(per_field) {
        let times = count / values.len();
        let mut of_field = Vec::with_capacity(values.len());
        for value in values {
            match keyenc::encode_compound_ordered(&[(value, field.descending)]) {
                Ok(part) => {
                    bytes = bytes.saturating_add(part.len().saturating_mul(times));
                    of_field.push(part);
                }
                // Unreachable since schema 5 keys every value, a `Decimal128`
                // included (ADR-238); kept as a filing rather than a panic, since
                // the encoder still answers a `Result`. Its sentence alone: the
                // refusal that carries it is prefixed once, where it is raised.
                Err(CoreError::InvalidQuery(why)) => {
                    return unkeyed(UnkeyedCause::Unencodable, why);
                }
                Err(e) => return unkeyed(UnkeyedCause::Unencodable, e.to_string()),
            }
        }
        parts.push(of_field);
    }
    if bytes > most {
        return unkeyed(
            UnkeyedCause::KeysTooLarge,
            format!("its {count} entries would take {bytes} bytes, over the {most} one may have"),
        );
    }

    let mut encoded: Vec<Vec<u8>> = vec![Vec::new()];
    for of_field in parts {
        encoded = encoded
            .iter()
            .flat_map(|prefix| of_field.iter().map(move |part| [&prefix[..], part].concat()))
            .collect();
    }
    encoded.sort();
    encoded.dedup();
    Ok(DocumentKeys::Keyed { keys: encoded, multikey })
}

/// The keys a unique index derives from a document, refused when it cannot.
///
/// A unique index must be able to key every document it covers, or it
/// reports a constraint it does not hold. The refusal is for a **local**
/// write only; the replicated path files the document unkeyed and says so.
///
/// A partial unique index enforces on exactly what its filter selects, a
/// document holding a `Decimal128` at a filtered path included: the filter
/// decides it by exact value (ADR-238), so a selected one is keyed and
/// collides like any other, and one the filter does not select has no keys
/// and nothing to collide with. Through schema 4 such a document was never
/// enforced (ADR-185's undecidable run), so two documents `{email: "x",
/// balance: Decimal128("10")}` under the filter `{balance: {$gt: 0}}` were
/// both accepted; the second is refused now.
///
/// `refusing` is the engine that counts the refusal, for a local write; a rewind,
/// which refuses a unique index as it always has, passes `None` and counts nothing.
fn unique_keys(
    refusing: Option<&crate::Engine>,
    index: &IndexMeta,
    doc: &Document,
) -> Result<Vec<Vec<u8>>> {
    // A rewind puts back what was stored, whatever its keys take.
    let keys = if refusing.is_some() {
        client_document_keys(index, doc)
    } else {
        document_keys(index, doc)
    };
    match keys? {
        DocumentKeys::Keyed { keys, .. } => Ok(keys),
        DocumentKeys::Unkeyed { reason, .. } => {
            if let Some(engine) = refusing {
                engine.count_unkeyed_refusal();
            }
            Err(StorageError::Core(CoreError::InvalidQuery(format!(
                "{reason}; a unique index must be able to key every document it covers"
            ))))
        }
    }
}

/// The keys of a document in an index, refused where it cannot be keyed, for a **local** write.
///
/// The reference refuses it, and a client on the member that accepts the write
/// is there to be told: `cannot index parallel arrays [sizes] [tags]`, or a
/// message naming the key cap. A replicated write is another member's accepted
/// fact and is filed unkeyed instead (ADR-139), so this is called from
/// [`maintain`] and from the local create, and never from the replicated paths.
/// The refusal is a 400 with the code a unique index's already is.
///
/// A unique index has its own, stronger refusal in [`unique_keys`], with a
/// message that says why it applies to every document.
fn refuse_unkeyed(
    engine: &crate::Engine,
    index: &IndexMeta,
    doc: &Document,
) -> Result<Vec<Vec<u8>>> {
    let (reason, cause) = match client_document_keys(index, doc)? {
        DocumentKeys::Keyed { keys, .. } => return Ok(keys),
        DocumentKeys::Unkeyed { reason, cause, .. } => (reason, cause),
    };
    engine.count_unkeyed_refusal();
    Err(StorageError::Core(CoreError::InvalidQuery(refusal_message(index, doc, cause, &reason))))
}

/// Refuse `doc` if any of `indexes` cannot key it, as a local write of it would.
///
/// The check `maintain` makes, by the same functions and with the same message,
/// without the transaction: for a caller that holds the documents before it
/// writes any and means to refuse them all up front (`$merge` and `$out`). It
/// asks nothing about uniqueness, which needs the stored documents.
pub(crate) fn check_keyable(
    engine: &crate::Engine,
    indexes: &[IndexMeta],
    doc: &Document,
) -> Result<()> {
    let mut entries = RequestEntries::default();
    for index in indexes {
        let keys = if index.unique {
            unique_keys(Some(engine), index, doc)?
        } else {
            refuse_unkeyed(engine, index, doc)?
        };
        // The document's own key is not known for one that has no `_id` yet: the write counts it.
        entries.add(engine, &keys, &[])?;
    }
    Ok(())
}

/// The sentence a refusal of `doc` under `index` carries.
fn refusal_message(index: &IndexMeta, doc: &Document, cause: UnkeyedCause, reason: &str) -> String {
    let id = id_of(doc);
    match cause {
        UnkeyedCause::ParallelArrays => {
            // Two arrays, named as the reference names them (the last segment of
            // each array's place in the path), the later first.
            let (first, second) = parallel_arrays(index, doc)
                .map(|(a, b)| (last_segment(&a).to_string(), last_segment(&b).to_string()))
                .unwrap_or_else(|| ("?".into(), "?".into()));
            format!(
                "cannot index parallel arrays [{second}] [{first}] (index {:?}, _id {id})",
                index.name
            )
        }
        UnkeyedCause::TooManyKeys => format!(
            "document would produce more than {MAX_KEYS_PER_DOCUMENT} index keys, the most one document may have in an index (index {:?}, _id {id})",
            index.name
        ),
        UnkeyedCause::KeysTooLarge | UnkeyedCause::Unencodable => format!("{reason} (_id {id})"),
        UnkeyedCause::AmbiguousPosition => {
            format!("{} (index {:?}, _id {id})", path::Ambiguous16746, index.name)
        }
    }
}

fn last_segment(prefix: &str) -> &str {
    prefix.rsplit('.').next().unwrap_or(prefix)
}

/// Whether array `a` and array `b`, named by their place in the path, lie on one
/// path: equal, or one inside the elements of the other.
fn on_one_path(a: &str, b: &str) -> bool {
    a == b
        || a.strip_prefix(b).is_some_and(|rest| rest.starts_with('.'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('.'))
}

/// The first two arrays of `doc` that the index's paths meet and that do not lie
/// on one path, in the index's field order (`x` and `c` for `{x.a, c}` over
/// `{x: [{a: 1}], c: [1, 2]}`).
///
/// An array inside the elements of an array a path already went through is not
/// parallel to it (`{x.a, c}` over `{x: [{a: [1, 2]}], c: 1}` is keyed), and
/// two paths through one array share it. Two paths that meet different inner
/// arrays in different elements of one outer array (`{x.a, x.b}` over
/// `{x: [{a: [1, 2]}, {b: [3, 4]}]}`) are refused though the reference keys
/// them: the over-refusal is documented (ADR-259).
fn parallel_arrays(index: &IndexMeta, doc: &Document) -> Option<(String, String)> {
    let mut met: Vec<String> = Vec::new();
    for field in &index.fields {
        for prefix in path::array_prefixes(doc, &field.path, INDEX_POSITIONS) {
            if !met.contains(&prefix) {
                met.push(prefix);
            }
        }
    }
    for (j, later) in met.iter().enumerate() {
        if let Some(earlier) = met[..j].iter().find(|earlier| !on_one_path(earlier, later)) {
            return Some((earlier.clone(), later.clone()));
        }
    }
    None
}

/// Bring every index on a collection in line with one document write.
///
/// `old` is the document's previous image (`None` for an insert) and `new` its
/// next (`None` for a delete). Called inside the same transaction as the
/// document write, so the index cannot end up describing a state that never
/// existed.
///
/// Unique constraints are checked, and every key of both images is computed,
/// *before* anything is mutated, so a rejected write leaves the index untouched
/// and the transaction can go on to another request's write (ADR-301). An entry
/// both images have is left where it is. A document any index cannot key is
/// rejected here too: a unique index for the reason on [`unique_keys`], every
/// other for the one on [`refuse_unkeyed`].
///
/// Returns the ids of indexes this write has just made multikey, which the
/// caller must persist with [`mark_multikey`] **in the same transaction** — a
/// flag committed later than the entries would leave a window in which the
/// planner intersects a two-sided range over an index that already holds an
/// array's keys.
pub(crate) fn maintain(
    engine: &crate::Engine,
    txn: &crate::engine::WriteTxn<'_>,
    coll: &crate::CollectionMeta,
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
) -> Result<Vec<u32>> {
    Ok(maintain_local(engine, txn, coll, old, new, doc_key, Some(txn))?.0)
}

/// [`maintain`] for the one caller that is not a client write: a rewind puts
/// back an image this member held, which a replicated write may have filed
/// unkeyed, and refusing it would leave the rewind half done. A unique index
/// still refuses, as it always has. What it files unkeyed is counted and
/// logged, and is returned so the rewind can report each move into the unkeyed
/// run as an `unkeyedDocument` entry in its own transaction, as every other
/// path that files a document unkeyed does.
pub(crate) fn maintain_rewound(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: &crate::CollectionMeta,
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
) -> Result<(Vec<u32>, Vec<UnkeyedFiling>)> {
    maintain_local(engine, txn, coll, old, new, doc_key, None)
}

fn maintain_local(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: &crate::CollectionMeta,
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
    client: Option<&crate::engine::WriteTxn<'_>>,
) -> Result<(Vec<u32>, Vec<UnkeyedFiling>)> {
    // A client's write is refused where a rewind's is filed unkeyed.
    let refuse = client.is_some();
    let indexes = current_indexes(txn, coll)?;
    if indexes.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    // One handle for the whole operation: redb refuses to open the same table
    // twice in a transaction, and a `Table` is readable as well as writable.
    let mut table = open_walk_table_in(txn, tables::INDEX_ENTRIES, WalkStop::in_write())?;

    // Check every constraint first. Failing halfway through the mutations
    // would leave the index describing a write that was then rejected.
    if let Some(new) = new {
        let mut entries = RequestEntries::default();
        for index in &indexes {
            if !index.unique {
                if refuse {
                    entries.add(engine, &refuse_unkeyed(engine, index, new)?, doc_key)?;
                }
                continue;
            }
            let keys = unique_keys(refuse.then_some(engine), index, new)?;
            if refuse {
                entries.add(engine, &keys, doc_key)?;
            }
            for key in keys {
                for holder in holders_of(&table, coll.id, index.id, &key, None)? {
                    if holder != doc_key {
                        return Err(StorageError::Core(CoreError::UniqueViolation {
                            index: index.name.clone(),
                            detail: "another document already holds this value".into(),
                        }));
                    }
                }
            }
        }
    }

    apply_entries(engine, &mut table, coll, &indexes, old, new, doc_key, client)
}

/// Planned index entries for a single local insert: `(index_position, encoded_keys, multikey)`.
pub(crate) type PlannedInsertIndexes = Vec<(usize, Vec<Vec<u8>>, bool)>;

/// The keys of a document in one index, made before the writer was taken: what [`DocumentKeys::Keyed`] holds. `None` where
/// the document has none, so that the refusal is made under the writer.
pub(crate) type ReadyKeys = Option<(Vec<Vec<u8>>, bool)>;

/// The keys of `doc` in each of `indexes`, as long as there is `room` for them, which they are taken
/// from. The first that does not fit ends it: there is no room left for any after it.
pub(crate) fn ready_keys(
    indexes: &[IndexMeta],
    doc: &Document,
    room: &mut usize,
) -> Vec<ReadyKeys> {
    indexes
        .iter()
        .map(|index| {
            if *room == 0 {
                return None;
            }
            match keys_within(index, doc, *room) {
                Ok(DocumentKeys::Keyed { keys, multikey }) => {
                    *room -= keys.iter().map(Vec::len).sum::<usize>();
                    Some((keys, multikey))
                }
                Ok(DocumentKeys::Unkeyed { cause: UnkeyedCause::KeysTooLarge, .. }) => {
                    *room = 0;
                    None
                }
                Ok(DocumentKeys::Unkeyed { .. }) | Err(_) => None,
            }
        })
        .collect()
}

/// For each of the indexes that a transaction sees, the place of the same one in `before`, the indexes for which keys were
/// made. One that was made again, or changed, has none: its keys are made of what it is now.
pub(crate) fn places_of_ready_keys(
    indexes: &[IndexMeta],
    before: &[IndexMeta],
) -> Vec<Option<usize>> {
    indexes
        .iter()
        .map(|index| {
            before.iter().position(|then| {
                // Whether it is multikey says what the documents were, and nothing of a key.
                then.id == index.id
                    && IndexMeta { multikey: index.multikey, ..then.clone() } == *index
            })
        })
        .collect()
}

/// Wave-wide unique secondary index keys already claimed by earlier accepted operations in the
/// same combined wave: `(collection_id, index_id) -> set of encoded index keys` (ADR-299).
pub(crate) type WaveUniqueKeys =
    std::collections::HashMap<(u64, u32), std::collections::HashSet<Vec<u8>>>;

/// Read-only Phase 1 index validation for a local insert using an already-open `INDEX_ENTRIES`
/// handle and cached `indexes`.
///
/// Mutates neither redb nor `indexes`. Checks unkeyed refusals and unique constraints against
/// the stored `INDEX_ENTRIES` table, optional wave-committed unique keys (`wave_unique`), and any
/// optional `intra_batch_unique` keys already validated for earlier documents in the same op.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_insert_indexes_with_table(
    engine: &crate::Engine,
    table: &WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &[IndexMeta],
    doc: &Document,
    doc_key: &[u8],
    intra_batch_unique: Option<&mut std::collections::HashSet<(u32, Vec<u8>)>>,
    entries: &mut RequestEntries,
) -> Result<PlannedInsertIndexes> {
    plan_insert_indexes_with_wave(
        engine,
        table,
        coll,
        indexes,
        doc,
        doc_key,
        None,
        None,
        intra_batch_unique,
        entries,
    )
}

/// Wave-aware Phase 1 index validation (ADR-299): checks stored `INDEX_ENTRIES`, previously
/// accepted wave-wide unique keys (`wave_unique`), and optional op-local `intra_batch_unique`.
/// `ready` has the keys that were made before the writer was taken, with the place of each
/// index's among them ([`places_of_ready_keys`]). `entries` counts what the document's request
/// asks for in all.
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_insert_indexes_with_wave(
    engine: &crate::Engine,
    table: &WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &[IndexMeta],
    doc: &Document,
    doc_key: &[u8],
    ready: Option<(&[Option<usize>], &mut [ReadyKeys])>,
    wave_unique: Option<&WaveUniqueKeys>,
    intra_batch_unique: Option<&mut std::collections::HashSet<(u32, Vec<u8>)>>,
    entries: &mut RequestEntries,
) -> Result<PlannedInsertIndexes> {
    let mut planned: PlannedInsertIndexes = Vec::with_capacity(indexes.len());
    let mut ready = ready;
    for (idx_pos, index) in indexes.iter().enumerate() {
        let made_before = ready
            .as_mut()
            .and_then(|(places, keys)| places[idx_pos].and_then(|at| keys[at].take()));
        let keys = match made_before {
            Some((keys, multikey)) => DocumentKeys::Keyed { keys, multikey },
            None => client_document_keys(index, doc)?,
        };
        match keys {
            DocumentKeys::Unkeyed { reason, cause, .. } => {
                engine.count_unkeyed_refusal();
                if index.unique {
                    return Err(StorageError::Core(CoreError::InvalidQuery(format!(
                        "{reason}; a unique index must be able to key every document it covers"
                    ))));
                }
                return Err(StorageError::Core(CoreError::InvalidQuery(refusal_message(
                    index, doc, cause, &reason,
                ))));
            }
            DocumentKeys::Keyed { keys, multikey } => {
                entries.add(engine, &keys, doc_key)?;
                if index.unique {
                    for key in &keys {
                        if let Some(wave) = wave_unique
                            && wave
                                .get(&(coll.id.0, index.id))
                                .is_some_and(|seen| seen.contains(key.as_slice()))
                        {
                            return Err(StorageError::Core(CoreError::UniqueViolation {
                                index: index.name.clone(),
                                detail: "another document already holds this value".into(),
                            }));
                        }
                        if let Some(seen) = intra_batch_unique.as_deref()
                            && seen.contains(&(index.id, key.clone()))
                        {
                            return Err(StorageError::Core(CoreError::UniqueViolation {
                                index: index.name.clone(),
                                detail: "another document already holds this value".into(),
                            }));
                        }
                        for holder in holders_of(table, coll.id, index.id, key, None)? {
                            if holder != doc_key {
                                return Err(StorageError::Core(CoreError::UniqueViolation {
                                    index: index.name.clone(),
                                    detail: "another document already holds this value".into(),
                                }));
                            }
                        }
                    }
                }
                planned.push((idx_pos, keys, multikey));
            }
        }
    }
    if let Some(seen) = intra_batch_unique {
        for (idx_pos, keys, _) in &planned {
            let index = &indexes[*idx_pos];
            if index.unique {
                for key in keys {
                    seen.insert((index.id, key.clone()));
                }
            }
        }
    }
    Ok(planned)
}

/// Phase 2 index write for a local insert validated by [`plan_insert_indexes_with_table`].
/// Updates `indexes[idx_pos].multikey` in place and returns the ids of indexes newly made multikey.
pub(crate) fn apply_planned_insert_indexes_with_table(
    table: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &mut [IndexMeta],
    doc_key: &[u8],
    planned: PlannedInsertIndexes,
) -> Result<Vec<u32>> {
    let mut newly_multikey = Vec::new();
    for (idx_pos, keys, multikey) in planned {
        let index = &mut indexes[idx_pos];
        for key in keys {
            table.insert((coll.id.0, index.id, key.as_slice(), doc_key), ())?;
        }
        if multikey && !index.multikey {
            index.multikey = true;
            newly_multikey.push(index.id);
        }
    }
    Ok(newly_multikey)
}

/// Maintain indexes for a local **insert** using an already-open `INDEX_ENTRIES` handle and
/// cached `indexes` (which are mutated in place if an index becomes multikey so later documents in
/// the same transaction do not report it again). Returns the ids of indexes newly made multikey.
pub(crate) fn maintain_insert_with_table(
    engine: &crate::Engine,
    table: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &mut [IndexMeta],
    doc: &Document,
    doc_key: &[u8],
) -> Result<Vec<u32>> {
    let mut entries = RequestEntries::default();
    let planned = plan_insert_indexes_with_table(
        engine,
        table,
        coll,
        indexes,
        doc,
        doc_key,
        None,
        &mut entries,
    )?;
    apply_planned_insert_indexes_with_table(table, coll, indexes, doc_key, planned)
}

/// The index definitions as this transaction sees them.
///
/// Read here rather than trusted from the caller, because the caller's
/// `CollectionMeta` was fetched in an *earlier* transaction. An index created
/// in between would be silently skipped — no entries for this write, a unique
/// constraint never checked, an array never observed — and the write path is
/// the one place that can notice, since write transactions serialize. The
/// caller's handle still names the collection; only the definitions are
/// re-read.
pub(crate) fn current_indexes(
    txn: &crate::capture::Txn,
    coll: &crate::CollectionMeta,
) -> Result<Vec<IndexMeta>> {
    let collections = txn.open_table(tables::COLLECTIONS)?;
    Ok(match collections.get((coll.db.as_str(), coll.name.as_str()))? {
        Some(raw) => crate::codec::from_row::<crate::CollectionMeta>(raw.value())?.indexes,
        // Not stored: the collection is being created or restored in this very
        // transaction, and the caller's copy is the only truth there is.
        None => coll.indexes.clone(),
    })
}

/// A unique constraint that a merged write broke.
///
/// Produced only by [`maintain_remote`]. A local write is *rejected* on
/// violation, so there is nothing to report; a replicated one cannot be
/// rejected without abandoning convergence, so it is recorded instead.
/// Serialisable because a migration's rebuild records what it found in the
/// same commit as the index's marker, to be reported once there is an engine
/// (ADR-183): an interrupt between the two used to lose them.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct UniqueViolation {
    pub index: String,
    /// Encoded index key that now has more than one holder.
    pub key: Vec<u8>,
    /// Encoded document keys holding it, including the one just applied.
    pub holders: Vec<Vec<u8>>,
}

/// Maintain indexes for a *replicated* write, reporting rather than rejecting.
///
/// The asymmetry with [`maintain`] is deliberate and is the whole of
/// [ADR-020](../../../docs/decisions.md). A local write can be refused because
/// the client is still there to be told. A replicated write cannot: refusing it
/// means the two nodes never agree, which trades away the availability this
/// design exists to provide. Uniqueness is not I-confluent — no merge function
/// can repair it — so the only honest options are to converge with a violated
/// constraint or to diverge, and diverging is worse.
///
/// So the entry goes in regardless and the collision is returned. Adding the
/// entry rather than skipping it matters: a missing entry would leave an
/// index-backed query silently unable to find a document that exists, which is
/// a wrong answer rather than a reported problem.
///
/// The same asymmetry decides a document a unique index cannot key. Locally
/// it is refused; here it is filed unkeyed, takes part in no uniqueness
/// check — there is no key to collide on — and is warned about and counted
/// by [`apply_entries`] like any other unkeyed document, and returned so the
/// caller can report each transition into the unkeyed run once it commits.
pub(crate) fn maintain_remote(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: &crate::CollectionMeta,
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
) -> Result<(Vec<UniqueViolation>, Vec<u32>, Vec<UnkeyedFiling>)> {
    let indexes = current_indexes(txn, coll)?;
    if indexes.is_empty() {
        return Ok((Vec::new(), Vec::new(), Vec::new()));
    }
    let mut table = open_walk_table_in(txn, tables::INDEX_ENTRIES, WalkStop::in_write())?;
    maintain_remote_in(engine, &mut table, coll, &indexes, old, new, doc_key)
}

/// [`maintain_remote`] over the open `INDEX_ENTRIES` and the index definitions as the transaction holds them.
pub(crate) fn maintain_remote_in(
    engine: &crate::Engine,
    table: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &[IndexMeta],
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
) -> Result<(Vec<UniqueViolation>, Vec<u32>, Vec<UnkeyedFiling>)> {
    let mut violations = Vec::new();
    if let Some(new) = new {
        for index in indexes.iter().filter(|i| i.unique) {
            let DocumentKeys::Keyed { keys, .. } = document_keys(index, new)? else {
                continue;
            };
            for key in keys {
                let mut holders: Vec<Vec<u8>> = holders_of(table, coll.id, index.id, &key, None)?
                    .into_iter()
                    .filter(|holder| holder != doc_key)
                    .collect();
                if !holders.is_empty() {
                    holders.push(doc_key.to_vec());
                    violations.push(UniqueViolation {
                        index: index.name.clone(),
                        key: key.clone(),
                        holders,
                    });
                }
            }
        }
    }

    let (newly_multikey, unkeyed) =
        apply_entries(engine, table, coll, indexes, old, new, doc_key, None)?;
    Ok((violations, newly_multikey, unkeyed))
}

/// Remove the old image's entries and add the new one's.
///
/// Both images are classified by [`document_keys`], so a document the index
/// cannot key is unfiled from the unkeyed run exactly as it was filed there,
/// and one that moves between the run and a real key — rewritten with one
/// array fewer, say — leaves nothing behind on either side.
///
/// Returns the ids of indexes the **new** image has just made multikey — those
/// where it contributed more than one key and the definition does not say so
/// yet. The old image is not consulted: the flag is one-way, so only the state
/// being written can flip it.
///
/// And the indexes the write **moved the document into the unkeyed run of**:
/// the new image is unkeyed under an index the old image (or no old image) was
/// not. A document that stays unkeyed across a re-save is filed again and
/// counted again, but is not a new fact, so it is not returned.
///
/// The keys are computed for every index before the first entry is touched.
/// `client` is the transaction of a client's write: it is told when the first
/// change is about to be made, and an entry that both images have is not
/// rewritten. A rewind and a replicated write remove and file every entry, as
/// the image they hold as the old one may not be the one that was filed.
#[allow(clippy::too_many_arguments)]
fn apply_entries(
    engine: &crate::Engine,
    table: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: &crate::CollectionMeta,
    indexes: &[IndexMeta],
    old: Option<&Document>,
    new: Option<&Document>,
    doc_key: &[u8],
    client: Option<&crate::engine::WriteTxn<'_>>,
) -> Result<(Vec<u32>, Vec<UnkeyedFiling>)> {
    let mut planned = Vec::with_capacity(indexes.len());
    for index in indexes {
        let mut before = old.map(|old| document_keys(index, old)).transpose()?;
        let mut after = new.map(|new| document_keys(index, new)).transpose()?;
        if client.is_some()
            && let Some(DocumentKeys::Keyed { keys: before, .. }) = &mut before
            && let Some(DocumentKeys::Keyed { keys: after, .. }) = &mut after
        {
            keep_changed(before, after);
        }
        planned.push((index, before, after));
    }
    if let Some(txn) = client {
        txn.note_mutation();
        let sides = planned.iter().flat_map(|(_, before, after)| [before, after]);
        txn.note_entry_bytes(
            sides
                .map(|keys| match keys {
                    Some(DocumentKeys::Keyed { keys, .. }) => entry_bytes(keys, doc_key),
                    _ => 0,
                })
                .sum(),
        );
    }

    let mut newly_multikey = Vec::new();
    let mut filings = Vec::new();
    for (index, before, after) in planned {
        let mut was_unkeyed = false;
        if let Some(before) = before {
            match before {
                DocumentKeys::Keyed { keys, .. } => {
                    for key in keys {
                        table.remove((coll.id.0, index.id, key.as_slice(), doc_key))?;
                    }
                }
                DocumentKeys::Unkeyed { .. } => {
                    was_unkeyed = true;
                    table.remove((coll.id.0, index.id, UNKEYED, doc_key))?;
                }
            }
        }
        if let (Some(new), Some(after)) = (new, after) {
            let (multikey, unkeyed) = match after {
                DocumentKeys::Keyed { keys, multikey } => {
                    for key in keys {
                        table.insert((coll.id.0, index.id, key.as_slice(), doc_key), ())?;
                    }
                    (multikey, None)
                }
                DocumentKeys::Unkeyed { reason, cause, multikey } => {
                    table.insert((coll.id.0, index.id, UNKEYED, doc_key), ())?;
                    if !was_unkeyed {
                        filings.push(UnkeyedFiling { index: index.name.clone(), cause });
                    }
                    (multikey, Some(reason))
                }
            };
            if multikey && !index.multikey {
                newly_multikey.push(index.id);
            }
            if let Some(reason) = unkeyed {
                // The operator's signal, and the developer's: the document is
                // stored and every query still finds it, but each scan of
                // this index rechecks it, and a unique index does not check
                // it at all. Named per document, because the fix — reshape
                // the document, or split the index — needs the id.
                engine.count_unkeyed(1);
                tracing::warn!(
                    db = %coll.db,
                    collection = %coll.name,
                    index = %index.name,
                    unique = index.unique,
                    id = %id_of(new),
                    reason = %reason,
                    "stored a document this index cannot key; it is filed unkeyed and rechecked \
                     on every scan of the index, counted in kimmy_index_unkeyed_total"
                );
            }
        }
    }
    Ok((newly_multikey, filings))
}

/// Leave in each list of keys the ones the other does not have. An update that leaves an indexed
/// field alone has the same keys on both sides, in the same order, and so none left.
fn keep_changed(before: &mut Vec<Vec<u8>>, after: &mut Vec<Vec<u8>>) {
    if before == after {
        before.clear();
        after.clear();
        return;
    }
    // Both are sorted, each key once (`keys_within`), and may be large: neither is copied.
    debug_assert!(before.is_sorted() && after.is_sorted());
    let stays: Vec<bool> = after.iter().map(|key| before.binary_search(key).is_ok()).collect();
    before.retain(|key| after.binary_search(key).is_err());
    let mut stays = stays.into_iter();
    after.retain(|_| !stays.next().expect("one for each key"));
}

/// A page of [`Engine::unkeyed_documents`].
#[derive(Debug, Default)]
pub struct UnkeyedPage {
    /// Each document's `_id` as stored, and why the index could not key it.
    pub rows: Vec<(Bson, String)>,
    /// The document key to resume after, when the run holds more.
    pub next: Option<Vec<u8>>,
}

/// What a backfill returns: whether the documents make the index multikey, the
/// keys a replicated unique index found already shared, and the documents it
/// filed unkeyed with why.
type Built = (bool, Vec<UniqueViolation>, Vec<(DocId, UnkeyedCause)>);

impl crate::Engine {
    /// The backfill of a new index: files every document of the collection `coll` under `index`, in the transaction `txn` the caller
    /// holds. The one backfill there is: a client's or a peer's creation runs it as the transaction that creates the index, and the
    /// register's join runs it over the transaction of a flip, so a definition built either way is built the same way.
    ///
    /// `local`: a client's own creation, which refuses a unique index the documents already violate and a document the index cannot key;
    /// not local (a peer's creation, a restore, a join) builds in full and reports what it met. Returns whether the existing documents
    /// already make the index multikey (the backfill is the flag's only chance to see them), for a replicated unique index the keys the
    /// documents already share, and the documents filed unkeyed with why. The table borrows end with the call, so the caller can abort
    /// or commit after it.
    pub(crate) fn backfill_index_in_txn(
        &self,
        txn: &crate::engine::WriteTxn<'_>,
        fill: WalkStop<'_>,
        coll: CollectionId,
        index: &IndexMeta,
        local: bool,
    ) -> Result<Built> {
        #[cfg(any(test, feature = "test-hooks"))]
        self.index_builds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let docs = open_walk_table_in(txn, tables::DOCS, fill)?;
        let mut entries = open_walk_table_in(txn, tables::INDEX_ENTRIES, fill)?;
        // What a unique index has filed so far. Locally only the keys
        // matter, since the first repeat is a refusal; a replicated build
        // also keeps who holds each key, in scan order, because that is
        // what it reports — one document key per key more than the local
        // build pays, and only on the path that needs it.
        let mut seen_unique: std::collections::HashSet<Vec<u8>> = Default::default();
        let mut holders_by_key: std::collections::HashMap<Vec<u8>, Vec<Vec<u8>>> =
            Default::default();
        let mut observed_multikey = false;
        let mut unkeyed: Vec<(DocId, UnkeyedCause)> = Vec::new();
        // A local create over documents the index cannot key lists
        // them and creates nothing: how many, the first few `_id`s, and
        // the first one's refusal worded as a write of it would be.
        let mut refused = LocalRefusals::default();
        let filter = membership(index)?.map(PartialView::for_many);
        let most = if local { MAX_KEY_BYTES_PER_DOCUMENT } else { usize::MAX };

        for entry in docs.range(crate::engine::doc_range(coll))? {
            let (raw_key, raw_value) = entry?;
            let record = crate::codec::decode_doc_record(raw_value.value())?;
            let Some(doc) = record.document()? else { continue };
            let (_, doc_key) = raw_key.value();

            // A document holding a `Decimal128` at a filtered path is
            // decided here like any other (ADR-238): selected, it is
            // keyed and, for a local unique index, a repeat of its key
            // refuses the creation below; not selected, it has no keys.
            let (keys, multikey) = match keys_selected(index, filter.as_ref(), &doc, most)? {
                DocumentKeys::Keyed { keys, multikey } => (keys, multikey),
                DocumentKeys::Unkeyed { reason, cause, multikey } => {
                    // A unique index must be able to key every document
                    // it covers, and a client creating one is there to be
                    // told (ADR-020). Replicated, the definition exists on
                    // a peer and cannot be refused without diverging: it
                    // is built with the document filed unkeyed, as
                    // `maintain_remote` files one that arrives later.
                    if index.unique && local {
                        self.count_unkeyed_refusal();
                        return Err(StorageError::Core(CoreError::InvalidQuery(format!(
                            "{reason}; a unique index must be able to key every document \
                         it covers, so it cannot be created"
                        ))));
                    }
                    if local {
                        // The reference refuses to build it, and the
                        // client is there to be told. Nothing is
                        // filed: the transaction aborts below.
                        refused.note(index, &doc, cause, &reason);
                        continue;
                    }
                    entries.insert((coll.0, index.id, UNKEYED, doc_key), ())?;
                    observed_multikey |= multikey;
                    unkeyed.push((crate::docs::extract_id(&doc)?, cause));
                    continue;
                }
            };
            observed_multikey |= multikey;
            for key in keys {
                if index.unique && local {
                    // A unique index over data that already violates it
                    // must not be created *locally* — it would report a
                    // constraint it does not actually hold.
                    if !seen_unique.insert(key.clone()) {
                        return Err(StorageError::Core(CoreError::UniqueViolation {
                            index: index.name.clone(),
                            detail: "existing documents already violate it, so it cannot \
                                 be created"
                                .into(),
                        }));
                    }
                } else if index.unique {
                    // Replicated, the build goes on and the collision is
                    // reported; see the doc comment on this function.
                    holders_by_key.entry(key.clone()).or_default().push(doc_key.to_vec());
                }
                entries.insert((coll.0, index.id, key.as_slice(), doc_key), ())?;
            }
        }

        if let Some(refusal) = refused.refusal(index) {
            self.count_unkeyed_refusal();
            return Err(refusal);
        }

        // One violation per shared key, naming every holder, in the order
        // the scan met them — so the last holder is the document that
        // revealed the collision, which is what the report names as the
        // one that was merged.
        let mut violations: Vec<UniqueViolation> = holders_by_key
            .into_iter()
            .filter(|(_, holders)| holders.len() > 1)
            .map(|(key, holders)| UniqueViolation { index: index.name.clone(), key, holders })
            .collect();
        violations.sort_by(|a, b| a.key.cmp(&b.key));
        Ok((observed_multikey, violations, unkeyed))
    }
}

/// What a local create over existing documents collects while it refuses.
#[derive(Default)]
struct LocalRefusals {
    total: usize,
    ids: Vec<String>,
    first: Option<String>,
}

impl LocalRefusals {
    /// The most `_id`s a refusal lists; the rest are counted.
    const LISTED: usize = 10;

    fn note(&mut self, index: &IndexMeta, doc: &Document, cause: UnkeyedCause, reason: &str) {
        self.total += 1;
        if self.ids.len() < Self::LISTED {
            self.ids.push(id_of(doc));
        }
        if self.first.is_none() {
            self.first = Some(refusal_message(index, doc, cause, reason));
        }
    }

    /// The error that stops the create, when any document could not be keyed.
    fn refusal(&self, index: &IndexMeta) -> Option<StorageError> {
        let first = self.first.as_ref()?;
        let more = self.total - self.ids.len();
        let rest = if more > 0 { format!(" and {more} more") } else { String::new() };
        Some(StorageError::Core(CoreError::InvalidQuery(format!(
            "index {:?} cannot be created: {} existing document{} cannot be keyed by it, \
             first: {first}; _ids: {}{rest}; no index was created",
            index.name,
            self.total,
            if self.total == 1 { "" } else { "s" },
            self.ids.join(", "),
        ))))
    }
}

/// A document an index has just begun to file unkeyed: what the member
/// reports once the write that did it is durable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnkeyedFiling {
    pub index: String,
    pub cause: UnkeyedCause,
}

/// A document's `_id` as a log field, or a placeholder for one without.
///
/// The value the body holds, not the key's `Display`, which says only
/// `bin(16 bytes)` for a binary and so names no document an operator can find.
fn id_of(doc: &Document) -> String {
    doc.get("_id").map_or_else(|| "?".to_string(), ToString::to_string)
}

/// Persist that these indexes are now multikey, in the caller's transaction.
///
/// Re-reads the definition through the transaction rather than trusting the
/// caller's copy: the copy predates the transaction, and writing it back would
/// resurrect anything that changed in between. Setting a flag that is already
/// set is a harmless no-op, which is what makes racing observers safe.
pub(crate) fn mark_multikey(
    txn: &crate::capture::Txn,
    db: &str,
    collection: &str,
    index_ids: &[u32],
) -> Result<()> {
    if index_ids.is_empty() {
        return Ok(());
    }
    let mut collections = txn.open_table(tables::COLLECTIONS)?;
    let mut meta: crate::CollectionMeta = match collections.get((db, collection))? {
        Some(raw) => crate::codec::from_row(raw.value())?,
        // Gone mid-transaction cannot happen — writes are serialized — but a
        // missing definition is not worth failing the document write over.
        None => return Ok(()),
    };
    for index in meta.indexes.iter_mut() {
        if index_ids.contains(&index.id) {
            index.multikey = true;
        }
    }
    collections.insert((db, collection), serde_json::to_vec(&meta)?.as_slice())?;
    Ok(())
}

/// Every document id currently filed under one exact index key: a unique
/// key's holder, or a whole sentinel run. Each key is charged to `hold`, if
/// there is one, as it is collected.
pub(crate) fn holders_of<T>(
    table: &WalkTable<'_, T>,
    coll: CollectionId,
    index_id: u32,
    key: &[u8],
    hold: Option<&dyn KeyHold>,
) -> Result<Vec<Vec<u8>>>
where
    T: ReadableTable<tables::IndexKey<'static>, ()>
        + TableTypes<K = tables::IndexKey<'static>, V = ()>,
{
    use std::ops::Bound;
    let start = Bound::Included((coll.0, index_id, key, [].as_slice()));
    let end = Bound::Unbounded;

    let mut out = Vec::new();
    for entry in table.range((start, end))? {
        let (found, _) = entry?;
        let (c, i, k, doc_key) = found.value();
        // The range is open-ended, so stop as soon as we leave this exact key.
        if c != coll.0 || i != index_id || k != key {
            break;
        }
        out.push(doc_key.to_vec());
        if let Some(hold) = hold {
            hold.take(doc_key.len())?;
        }
    }
    Ok(out)
}

/// Whether a scan of an index range also reads the documents the index could
/// not key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unkeyed {
    /// A query: an unkeyed document might match, so it is a candidate.
    Include,
    /// A read of the keys themselves — TTL expiry — where a document with no
    /// key holds no date to be expired by.
    Exclude,
}

/// Scan an index for the document ids under a key range.
///
/// Returns *candidates*: the caller must still apply the full filter. An index
/// narrows the search; only the filter decides membership. `unkeyed` says
/// whether the documents the index could not key come back too — see
/// [`Unkeyed`] for which reader wants which.
pub(crate) fn scan_range(
    engine: &crate::Engine,
    walk: WalkScope,
    coll: CollectionId,
    index_id: u32,
    lower: &[u8],
    upper: Option<&[u8]>,
    unkeyed: Unkeyed,
) -> Result<Vec<Vec<u8>>> {
    scan_range_in(
        &engine.db().begin_read()?,
        engine.walk(walk),
        coll,
        index_id,
        lower,
        upper,
        unkeyed,
    )
}

/// [`scan_range`] inside a **write** transaction, which is how `find_and_modify`
/// and the filtered writes match inside the write they are about to commit.
///
/// The gather ends at the node's stop and the request's deadline like a read of a
/// request: its walk is [`WalkScope::Request`], whose rows look at the engine's stop
/// and at the deadline the calling handler set for the thread. A stop ends it with
/// nothing of the transaction written. For the first transaction of a request that
/// is the whole answer; a later one runs with its deadline set aside
/// ([`kimmy_core::deadline::Deadline::suspend`], ADR-192), so only the engine's stop
/// reaches it, and the request that the stop ends after a commit is answered as ADR-192
/// says. Each key is charged to `hold`, if there is one, as it is collected.
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_range_in_write(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: CollectionId,
    index_id: u32,
    lower: &[u8],
    upper: Option<&[u8]>,
    unkeyed: Unkeyed,
    hold: Option<&dyn KeyHold>,
) -> Result<Vec<Vec<u8>>> {
    let table = open_walk_table_in(txn, tables::INDEX_ENTRIES, engine.walk(WalkScope::Request))?;
    scan_table(&table, coll, index_id, lower, upper, unkeyed, hold)
}

/// Stream candidate document keys of an **exact** index plan inside a write
/// transaction, in ascending document-key order strictly after `after`, without
/// gathering keys upfront (ADR-270, second addendum, item 11(b)).
///
/// Every range in `ranges` pins a complete index key, so its entries are
/// already sorted by document key and hold each document at most once. Any
/// non-empty sentinel run (`UNKEYED`) is merged in as one more exact run. The
/// walk stops as soon as `visit` returns `Ok(false)` and honours the engine's
/// stop and the request's deadline on every row (`WalkScope::Request`).
pub(crate) fn visit_exact_keys_in_write<F>(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: CollectionId,
    index_id: u32,
    ranges: &KeyRanges,
    after: Option<&[u8]>,
    visit: F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<bool>,
{
    if ranges.is_empty() {
        return Ok(());
    }
    let table = open_walk_table_in(txn, tables::INDEX_ENTRIES, engine.walk(WalkScope::Request))?;
    let mut held = Vec::with_capacity(SENTINELS.len());
    for sentinel in SENTINELS {
        if has_entries_at(&table, coll, index_id, sentinel)? {
            held.push(sentinel);
        }
    }
    let ranges = with_entries(&table, coll, index_id, ranges)?;
    let runs = Runs { sentinels: &held, ranges: &ranges };
    if runs.len() == 1 {
        exact_one_run_in_write(&table, coll, index_id, &runs.at(0).0, after, visit)
    } else {
        exact_merged_runs_in_write(&table, coll, index_id, runs, after, visit)
    }
}

/// What the bytes that all ranges of a scan begin with may take where a bound of each range is
/// written out, all copies together: past it [`with_entries`] comes before the scan, and a merge
/// does not keep its ranges open. Small in this crate's tests, whose stores are small.
const REPEATED_BYTES: usize = if cfg!(test) { 64 } else { 4 * 1024 * 1024 };

/// The most ranges of the store that a merge keeps open: each holds the page of the index that it
/// is at. A list of ten thousand values is well below it. Small in this crate's tests.
const OPEN_RUNS: usize = if cfg!(test) { 32 } else { 32_000 };

/// The ranges of a scan that hold an entry of the index, or all of them where what they begin
/// with is short.
///
/// A range is looked up by its lower end, so a hundred thousand numbers behind a long string are
/// as many comparisons of the string, and copies of it, whether anything is stored under it or
/// not (ADR-320). This goes from entry to entry instead: the one found for a range is past every
/// range that ends below it. So it looks up no more ranges than there are entries within them
/// and between them, and one. The scan has the same entries in the ranges that are left.
///
/// Never none: a scan without a range reads nothing, and one whose ranges are empty still has
/// the documents that the index has no key for.
fn with_entries<'r, T>(
    table: &WalkTable<'_, T>,
    coll: CollectionId,
    index_id: u32,
    ranges: &'r KeyRanges,
) -> Result<Cow<'r, KeyRanges>>
where
    T: ReadableTable<tables::IndexKey<'static>, ()>
        + TableTypes<K = tables::IndexKey<'static>, V = ()>,
{
    use std::ops::Bound;

    if ranges.repeated() <= REPEATED_BYTES {
        return Ok(Cow::Borrowed(ranges));
    }
    let mut kept = Vec::new();
    let mut at = 0;
    while at < ranges.len() {
        let lower = ranges.lower(at);
        let start = Bound::Included((coll.0, index_id, &*lower, [].as_slice()));
        let Some((found, _)) = table.range((start, Bound::Unbounded))?.next().transpose()? else {
            break;
        };
        let (c, i, key, _) = found.value();
        if c != coll.0 || i != index_id {
            break;
        }
        // Not before `at`, whose lower end is not above the entry.
        at = ranges.first_reaching(key);
        if at < ranges.len() && ranges.compare_lower(at, key).is_ge() {
            kept.push(at);
            at += 1;
        }
    }
    if kept.is_empty() {
        kept.push(0);
    }
    Ok(Cow::Owned(ranges.only(&kept)))
}

/// [`with_entries`] in the write transaction of a filtered write.
pub(crate) fn with_entries_in_write<'r>(
    engine: &crate::Engine,
    txn: &crate::capture::Txn,
    coll: CollectionId,
    index_id: u32,
    ranges: &'r KeyRanges,
) -> Result<Cow<'r, KeyRanges>> {
    let table = open_walk_table_in(txn, tables::INDEX_ENTRIES, engine.walk(WalkScope::Request))?;
    with_entries(&table, coll, index_id, ranges)
}

/// The ranges a scan reads, in key order: the sentinel runs that hold anything, and then the
/// planner's, whose lower ends are raised to [`ABOVE_SENTINELS`] where they are unbounded.
///
/// **A sentinel run is walked once, by its own range, and by no other.** A query range with an
/// unbounded lower end arrives with an empty lower bound, which is the unkeyed key itself, so it
/// used to walk that run again — and the multikey de-duplication skips empty keys, so nothing
/// caught the repeat. Raising every query range fixes each walk at once rather than each walk
/// separately, and it fixes the case that predates ADR-185 too: a document no index can key was
/// already being counted twice.
#[derive(Clone, Copy)]
struct Runs<'t> {
    sentinels: &'t [&'static [u8]],
    ranges: &'t KeyRanges,
}

impl<'t> Runs<'t> {
    fn len(self) -> usize {
        self.sentinels.len() + self.ranges.len()
    }

    /// The bounds of the run at `i`, both inclusive.
    fn at(self, i: usize) -> (Cow<'t, [u8]>, Cow<'t, [u8]>) {
        match self.sentinels.get(i) {
            Some(sentinel) => (Cow::Borrowed(*sentinel), Cow::Borrowed(*sentinel)),
            None => (self.lower(i), self.ranges.at(i - self.sentinels.len()).1),
        }
    }

    /// The lower end of the run at `i`.
    fn lower(self, i: usize) -> Cow<'t, [u8]> {
        match self.sentinels.get(i) {
            Some(sentinel) => Cow::Borrowed(*sentinel),
            None => match self.ranges.lower(i - self.sentinels.len()) {
                lower if lower.is_empty() => Cow::Borrowed(ABOVE_SENTINELS),
                lower => lower,
            },
        }
    }

    /// Whether a merge of the runs keeps a range of the store open for each of them. An open
    /// range has a copy of its lower end, and with it of what the planner's ranges all begin
    /// with: a hundred thousand numbers behind a long string are as many copies of the string
    /// (ADR-320). Past [`REPEATED_BYTES`] of them, or [`OPEN_RUNS`] runs, a run is looked up
    /// again for each of its entries.
    fn stay_open(self) -> bool {
        self.ranges.repeated() <= REPEATED_BYTES && self.len() <= OPEN_RUNS
    }

    fn iter(self) -> impl DoubleEndedIterator<Item = (Cow<'t, [u8]>, Cow<'t, [u8]>)> {
        (0..self.len()).map(move |i| self.at(i))
    }

    /// Whether `key` is the lower end of the run at `i`, which is not written out for it.
    fn begins_at(self, i: usize, key: &[u8]) -> bool {
        match self.sentinels.get(i) {
            Some(sentinel) => key == *sentinel,
            None => self.ranges.compare_lower(i - self.sentinels.len(), key).is_eq(),
        }
    }

    /// Whether `key` is above the run at `i`, which is not written out for it.
    fn ends_below(self, i: usize, key: &[u8]) -> bool {
        match self.sentinels.get(i) {
            Some(sentinel) => key > *sentinel,
            None => self.ranges.compare_upper(i - self.sentinels.len(), key).is_gt(),
        }
    }
}

/// One exact probe inside a write transaction: already in document-key order,
/// seeking strictly past `after` and stopping as soon as `visit` returns false.
fn exact_one_run_in_write<F>(
    table: &WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: CollectionId,
    index_id: u32,
    lower: &[u8],
    after: Option<&[u8]>,
    mut visit: F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<bool>,
{
    use std::ops::Bound;
    let start = match after {
        Some(bound) => Bound::Excluded((coll.0, index_id, lower, bound)),
        None => Bound::Included((coll.0, index_id, lower, [].as_slice())),
    };
    for entry in table.range((start, Bound::Unbounded))? {
        let (found, _) = entry?;
        let (c, i, k, doc_key) = found.value();
        if c != coll.0 || i != index_id || k != lower {
            break;
        }
        if !visit(doc_key)? {
            return Ok(());
        }
    }
    Ok(())
}

/// Several exact probes (a `$in` union and/or a non-empty `UNKEYED` run)
/// merged in ascending document-key order inside a write transaction, holding
/// one head per probe and deduplicating adjacent identical document keys.
fn exact_merged_runs_in_write<F>(
    table: &WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    coll: CollectionId,
    index_id: u32,
    probes: Runs<'_>,
    after: Option<&[u8]>,
    mut visit: F,
) -> Result<()>
where
    F: FnMut(&[u8]) -> Result<bool>,
{
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;
    use std::ops::Bound;

    // The entries of run `i` past the document `after`.
    let open = |i: usize, after: Option<&[u8]>| {
        let lower = probes.lower(i);
        let start = match after {
            Some(bound) => Bound::Excluded((coll.0, index_id, &*lower, bound)),
            None => Bound::Included((coll.0, index_id, &*lower, [].as_slice())),
        };
        table.range((start, Bound::Unbounded))
    };
    let mut runs = Vec::new();
    if probes.stay_open() {
        runs = (0..probes.len()).map(|i| open(i, after)).collect::<Result<_>>()?;
    }

    // The next document key of run `i`, whose last one was `after`.
    let mut next = |i: usize, after: Option<&[u8]>| -> Result<Option<Vec<u8>>> {
        let row = match runs.get_mut(i) {
            Some(run) => run.next().transpose()?,
            None => open(i, after)?.next().transpose()?,
        };
        match row {
            Some((found, _)) => {
                let (c, ix, k, doc_key) = found.value();
                if c != coll.0 || ix != index_id || !probes.begins_at(i, k) {
                    return Ok(None);
                }
                Ok(Some(doc_key.to_vec()))
            }
            None => Ok(None),
        }
    };

    let mut heads = BinaryHeap::new();
    for i in 0..probes.len() {
        if let Some(key) = next(i, after)? {
            heads.push(Reverse((key, i)));
        }
    }

    let mut last: Option<Vec<u8>> = None;
    while let Some(Reverse((key, i))) = heads.pop() {
        if let Some(following) = next(i, Some(&key))? {
            heads.push(Reverse((following, i)));
        }
        if last.as_deref() == Some(key.as_slice()) {
            continue;
        }
        if !visit(&key)? {
            return Ok(());
        }
        last = Some(key);
    }
    Ok(())
}

/// [`scan_range`] inside a caller-held transaction, for scans that must share
/// a snapshot with something else — see
/// [`crate::Engine::index_candidates_unless_multikey`].
fn scan_range_in(
    txn: &redb::ReadTransaction,
    walk: WalkStop<'_>,
    coll: CollectionId,
    index_id: u32,
    lower: &[u8],
    upper: Option<&[u8]>,
    unkeyed: Unkeyed,
) -> Result<Vec<Vec<u8>>> {
    let table = open_walk_table(txn, tables::INDEX_ENTRIES, walk)?;
    scan_table(&table, coll, index_id, lower, upper, unkeyed, None)
}

/// The body of [`scan_range`], over any readable view of the entries. Each key collected
/// is charged to `hold`, if there is one, and a refusal ends the scan at that key.
fn scan_table<T>(
    table: &WalkTable<'_, T>,
    coll: CollectionId,
    index_id: u32,
    lower: &[u8],
    upper: Option<&[u8]>,
    unkeyed: Unkeyed,
    hold: Option<&dyn KeyHold>,
) -> Result<Vec<Vec<u8>>>
where
    T: ReadableTable<tables::IndexKey<'static>, ()>
        + TableTypes<K = tables::IndexKey<'static>, V = ()>,
{
    use std::ops::Bound;

    let start = Bound::Included((coll.0, index_id, lower, [].as_slice()));
    let mut out = Vec::new();
    for entry in table.range((start, Bound::Unbounded))? {
        let (found, _) = entry?;
        let (c, i, k, doc_key) = found.value();
        if c != coll.0 || i != index_id {
            break;
        }
        if let Some(upper) = upper
            && k > upper
        {
            break;
        }
        out.push(doc_key.to_vec());
        if let Some(hold) = hold {
            hold.take(doc_key.len())?;
        }
    }
    if unkeyed == Unkeyed::Include {
        // **Every sentinel run.** Each holds documents that are candidates for
        // every query and are rechecked in full; leaving one out would lose its
        // documents from this answer.
        for sentinel in SENTINELS {
            out.extend(holders_of(table, coll, index_id, sentinel, hold)?);
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// Whether an index holds any document it could not key.
///
/// One seek: the unkeyed run sits at the front of the index's entries, so
/// the first entry at or after `(collection, index, UNKEYED)` either is one
/// or proves there are none.
fn has_entries_at<T>(
    table: &WalkTable<'_, T>,
    coll: CollectionId,
    index_id: u32,
    key: &[u8],
) -> Result<bool>
where
    T: ReadableTable<tables::IndexKey<'static>, ()>
        + TableTypes<K = tables::IndexKey<'static>, V = ()>,
{
    use std::ops::Bound;
    let start = Bound::Included((coll.0, index_id, key, [].as_slice()));
    let mut range = table.range((start, Bound::Unbounded))?;
    Ok(match range.next().transpose()? {
        Some((found, _)) => {
            let (c, i, k, _) = found.value();
            c == coll.0 && i == index_id && k == key
        }
        None => false,
    })
}

/// Encode a document id the way index entries store it.
pub(crate) fn doc_key_for(id: &DocId) -> Result<Vec<u8>> {
    Ok(keyenc::encode(&id.to_bson())?)
}

/// Where a create came from, and the stamp its definition carries.
///
/// The two travel together because every decision that needs one needs the
/// other: a local create mints its own entry and takes that entry's stamp as
/// the index's creation stamp, while a replicated one must neither log nor
/// invent a stamp. Same shape, and the same reason, as `drop_index_inner`'s
/// `replicated: Option<Stamp>` (ADR-123) — widened only because a replicated
/// *create* may carry no stamp at all.
#[derive(Clone, Copy, Debug)]
pub(crate) enum CreateOrigin<'e> {
    /// A client's create on this node.
    Local,
    /// A peer's definition, stamped where it was created.
    ///
    /// `created: None` is a definition from a build that recorded no creation
    /// stamp, or one lifted out of a snapshot written by such a build; it
    /// reads as older than every rival (ADR-132).
    ///
    /// `logged` is the entry the definition arrived in, when it arrived in
    /// one. It is appended — the origin's own, never a rebuild, and under
    /// `Position::Raise` as every replicated schema change is — in the
    /// transaction that builds or settles the definition, so the two commit
    /// together or not at all, in one commit rather than two (ADR-180's
    /// addendum). The caller witnesses and publishes it. A definition found
    /// already standing appends nothing here (`IndexCreated::Standing`): the
    /// caller decides whether its entry is still to be appended.
    Replicated { created: Option<Stamp>, logged: Option<&'e kimmy_core::OplogEntry> },
    /// A definition a snapshot page restores, stamped where it was created.
    ///
    /// Decided exactly as `Replicated(Some(_))` is, and one thing more: the
    /// entry the origin logged for it is rebuilt and appended under the
    /// origin's stamp, in the transaction that settles the definition here,
    /// so that this node can serve onward what it now holds (ADR-180). Not
    /// minting: the stamp is the origin's, and the entry is the one every
    /// member holding it already has. A definition that carries no stamp has
    /// no entry to rebuild, and is restored as `Replicated(None)`.
    Restored(Stamp),
}

/// `index` as every member stores it: through the collection metadata's own
/// encoding (ADR-180).
///
/// **Since ADR-182 that encoding keeps a filter's types, so this is the
/// identity on every definition.** It stays the one place
/// `create_index_inner` routes each definition through before it compares,
/// builds, stores or logs it, so that if the store ever changes a value
/// again, every member still builds, stores and logs one value rather than
/// the one it was sent.
///
/// Why it exists: before ADR-182 the metadata was relaxed JSON, which read a
/// small `Int64` in a partial filter back as an `Int32` and a generic `Binary`
/// back as an array. The filter a client sent was then not the filter any
/// member held, and **storing the same definition was not building the same
/// membership**: a build from the filter as sent selected documents that
/// every later write, maintained under the stored filter, did not, and a
/// member that took the definition from a snapshot page built something else
/// again.
pub(crate) fn as_stored(index: IndexMeta) -> Result<IndexMeta> {
    Ok(crate::codec::from_row(&serde_json::to_vec(&index)?)?)
}

/// The body of the `CreateIndex` entry for `index`: the definition, and
/// nothing this node observed about it (ADR-180).
///
/// `index` is already as stored ([`as_stored`]); what is left is `multikey`,
/// a node-local observation. Each member sets it from the documents it
/// holds, and no receiver reads it from an entry. Logged as observed, an
/// origin creating the index over documents that already held arrays logged
/// `true`, one creating it before any did logged `false`, and nothing on a
/// snapshot page tells the two apart, so an entry rebuilt from one could not
/// be the origin's. Always `false` here, so the entry under a stamp is the
/// same bytes wherever and whenever it is built.
fn logged_definition(db: &str, collection: &str, index: &IndexMeta) -> kimmy_core::IndexCreate {
    kimmy_core::IndexCreate {
        db: db.to_string(),
        collection: collection.to_string(),
        index: IndexMeta { multikey: false, ..index.clone() },
    }
}

/// The name an index entry of `collection` is logged under, and its id: the collection's own, except for a hidden physical (a stage, a
/// recreation), whose entry is the one its origin logged for the LOGICAL name (the index was made on `orders` and copied to the
/// physical), so that the entry under one stamp is the same bytes on every member and names a collection every peer can place
/// (ADR-272, decision 6).
fn logged_collection<'a>(db: &str, collection: &'a str) -> (&'a str, CollectionId) {
    let name = kimmy_core::swap::logical_of_stage(collection)
        .or_else(|| kimmy_core::logical_of_recreation(collection))
        .unwrap_or(collection);
    (name, CollectionId::derive(db, name))
}

/// Append, in `txn`, the entry behind a definition a snapshot restored at
/// `created` (ADR-180) — the entry, when it was appended. Logged under the
/// logical name when `collection` is a hidden physical ([`logged_collection`]).
fn relog_restored(
    txn: &crate::engine::WriteTxn<'_>,
    db: &str,
    collection: &str,
    index: &IndexMeta,
    created: Stamp,
) -> Result<Option<kimmy_core::OplogEntry>> {
    let (name, id) = logged_collection(db, collection);
    let body = logged_definition(db, name, index);
    debug_assert_eq!(body.index.created, Some(created), "the body names the stamp it is logged at");
    let entry = crate::engine::ddl_entry(created, kimmy_core::OpKind::CreateIndex, id, &body)?;
    Ok(crate::engine::relog(txn, &entry)?.then_some(entry))
}

/// A failure injected at the next replicated create's append on this thread,
/// for the test that the entry commits with the definition or not at all.
#[cfg(test)]
pub(crate) mod append_hooks {
    use std::cell::Cell;

    thread_local! {
        static FAIL: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn fail_next() {
        FAIL.with(|f| f.set(true));
    }

    pub(crate) fn fails() -> bool {
        FAIL.with(|f| f.replace(false))
    }
}

/// What a drop did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dropped {
    /// The stamp the drop was recorded under: minted here for a local drop,
    /// the originating one for a replicated drop. `None` never, today — kept
    /// as an `Option` because a caller confirming the drop on its peers
    /// (ADR-140) asks "is there an entry to push", which is the question the
    /// field answers.
    pub stamp: Option<Stamp>,
    /// Whether this member held the index and removed it. A local drop of an
    /// index that is not here is still recorded and replicated (ADR-141).
    pub removed: bool,
    /// A replicated drop that found, under the writer, the index it names
    /// created after it: declined, its tombstone recorded, nothing removed.
    /// `Some(true)` when that tombstone was already here (a replay). `None`
    /// for every other drop.
    pub declined: Option<bool>,
}

/// What a create decided.
pub(crate) enum IndexCreated {
    /// Built, or settled on a new creation stamp, with a replicated create's
    /// `logged` entry appended in the same transaction; or, for a restore,
    /// already here under this definition.
    Built(IndexMeta),
    /// Already here under this definition, and nothing was written: the
    /// idempotent answer to a local create, and to a replicated one whose
    /// stamp does not settle a new one. A replicated create's `logged` entry
    /// was **not** appended; the caller appends it if this node does not
    /// already hold it (ADR-180).
    Standing(IndexMeta),
    /// A definition under this name, created *later* than this one, is
    /// already here; nothing was done. Only reachable on the replicated
    /// path, where the caller counts it as history and does not append the
    /// entry (ADR-132).
    Older,
}

impl crate::Engine {
    /// Create an index and populate it from the existing documents.
    ///
    /// The backfill runs inside a single transaction, so the index is either
    /// fully present or entirely absent — a crash partway can never leave a
    /// half-built index, which would silently answer queries with incomplete
    /// results. The cost is that writes to this collection wait for the build.
    pub fn create_index(
        &self,
        db: &str,
        collection: &str,
        fields: Vec<IndexField>,
        unique: bool,
        name: Option<String>,
    ) -> Result<IndexMeta> {
        self.create_index_with(db, collection, fields, unique, Enforcement::Local, name, None, None)
    }

    /// Create an index, choosing how far a unique constraint reaches and
    /// whether it expires documents.
    ///
    /// See [`Enforcement`]: `Coordinated` requires cluster machinery that does
    /// not exist yet, so it is refused rather than silently downgraded to a
    /// weaker guarantee than the caller asked for.
    ///
    /// `expire_after_secs` makes this a TTL index — see
    /// [`IndexMeta::expire_after_secs`].
    #[allow(clippy::too_many_arguments)]
    pub fn create_index_with(
        &self,
        db: &str,
        collection: &str,
        fields: Vec<IndexField>,
        unique: bool,
        enforcement: Enforcement,
        name: Option<String>,
        expire_after_secs: Option<i64>,
        partial_filter: Option<bson::Document>,
    ) -> Result<IndexMeta> {
        kimmy_core::Error::refuse_stage_name(collection)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        if let Some(filter) = &partial_filter {
            crate::meta::check_definition("the partial filter of the index", |meta| {
                meta.indexes.push(IndexMeta {
                    id: 0,
                    name: String::new(),
                    fields: Vec::new(),
                    unique: false,
                    enforcement: Enforcement::Local,
                    multikey: false,
                    expire_after_secs: None,
                    partial_filter: Some(filter.clone()),
                    created: None,
                });
            })?;
        }
        let (created, violations) = self.create_index_inner(
            db,
            collection,
            fields,
            unique,
            enforcement,
            name,
            expire_after_secs,
            partial_filter,
            CreateOrigin::Local,
            &|_, _| Ok(false),
        )?;
        debug_assert!(
            violations.is_empty(),
            "a local backfill refuses a collision, never reports one"
        );
        match created {
            IndexCreated::Built(index) | IndexCreated::Standing(index) => Ok(index),
            // A local create is never resolved against another node's stamp:
            // the name is free, already this definition, or refused with
            // `IndexExists` (ADR-132).
            IndexCreated::Older => unreachable!("a local create is never superseded"),
        }
    }

    /// `origin` is [`CreateOrigin::Replicated`] when applying a peer's
    /// definition, which must not mint an entry of its own: the originating
    /// entry is appended by the caller, and minting a second one under this
    /// node's stamp would send the same change back to the peer, which would
    /// apply it and mint another. That amplifies without bound.
    ///
    /// It also carries the definition's **creation stamp**, which is what
    /// decides a name held here by a different definition (ADR-132). Two
    /// members that created one name during a partition are the same
    /// situation as two members writing one document: the later stamp wins,
    /// by [`Stamp::wins_over`], and the loser's entries are removed in the
    /// same transaction that builds the winner — so a definition this node
    /// cannot build leaves the one it already had, rather than neither. A
    /// **local** create is unaffected: a client is told `IndexExists`,
    /// because it is there to be told. So is a rival whose creation stamp is
    /// absent, which reads as older than everything and is refused and
    /// counted exactly as ADR-123 left it.
    ///
    /// `origin` also decides what a unique index's backfill does when the
    /// existing documents already share a key, and the asymmetry is the one
    /// between [`maintain`] and [`maintain_remote`] (ADR-020). A **local**
    /// create is refused with `UniqueViolation`: the client is there to be
    /// told, and an index that reports a constraint it does not hold is
    /// worse than no index. A **replicated** create cannot be refused without
    /// abandoning convergence — the definition exists on the peer, documents
    /// written through it are on their way, and a node without the index
    /// would neither check the writes it accepts nor answer index-backed
    /// queries the way its peers do — so it is built in full, every entry
    /// added, and every colliding key comes back as a [`UniqueViolation`]
    /// naming all of its holders, for the caller to record once the build is
    /// durable the way a merged write's collisions are (ADR-029, ADR-123).
    /// The returned list is always empty on the local path.
    ///
    /// `history` judges, under the writer, whether this creation belongs to a
    /// past the collection has moved on from: given the collection's
    /// definition as it stands and the index's tombstone, true means nothing
    /// is built or settled (`IndexCreated::Older`). A replicated creation is
    /// history below a newer drop of the index; a snapshot's definition is
    /// history when the page names a life of the collection that has since
    /// been dropped and recreated here. Both callers check before calling,
    /// cheaply, but not under the writer, and what landed in between used to
    /// be passed over. A local creation passes `|_, _| false`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create_index_inner(
        &self,
        db: &str,
        collection: &str,
        mut fields: Vec<IndexField>,
        unique: bool,
        enforcement: Enforcement,
        mut requested_name: Option<String>,
        expire_after_secs: Option<i64>,
        mut partial_filter: Option<bson::Document>,
        origin: CreateOrigin<'_>,
        history: &dyn Fn(&crate::CollectionMeta, Option<Stamp>) -> Result<bool>,
    ) -> Result<(IndexCreated, Vec<UniqueViolation>)> {
        // **A loop, not a self-call.** Every retry passes the same arguments, so
        // a lost race is a `continue`. It was a self-call, which made an
        // unbounded retry a stack overflow — and a bound low enough to protect
        // the stack (sixteen) fired under ordinary concurrent DDL, because K
        // changes to one collection queue at the writer gate and the last loses
        // K−1 races with nothing wrong at all. A loop cannot overflow, so the
        // bound below is only there to stop a check that can never pass.
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            if fields.is_empty() {
                return Err(StorageError::Core(CoreError::InvalidQuery(
                    "an index needs at least one field".into(),
                )));
            }
            // Parsed now and discarded: the point is to refuse an unsupported
            // shape *here*, with an operator watching, rather than at query time
            // where the only symptom would be a plan that quietly stopped
            // applying.
            if let Some(filter) = &partial_filter {
                kimmy_core::PartialFilter::parse(filter).map_err(StorageError::Core)?;
            }
            if let Some(secs) = expire_after_secs {
                if secs < 0 {
                    return Err(StorageError::Core(CoreError::InvalidQuery(format!(
                        "expireAfterSeconds cannot be negative, found {secs}"
                    ))));
                }
                // A compound TTL index has no meaning: expiry reads one date, and
                // there would be no rule for which field that is. Mongo refuses it
                // too, and refusing is better than silently reading the first.
                if fields.len() != 1 {
                    return Err(StorageError::Core(CoreError::InvalidQuery(format!(
                        "a TTL index takes exactly one field, found {}",
                        fields.len()
                    ))));
                }
            }
            if enforcement == Enforcement::Coordinated {
                return Err(StorageError::Core(CoreError::Unsupported(
                    "coordinated unique enforcement is reserved and not implemented; it needs \
                 value-ownership routing, which trades availability for the guarantee. Use \
                 \"local\" enforcement, whose cross-node limits are documented"
                        .into(),
                )));
            }

            // A local or a replicated create is addressed to the LOGICAL name: resolved through the register, here, inside the retry
            // loop, so a flip between this read and the writer sends the retry to the physical the name answers from now (rules 1
            // and 2 of the definition registers). A restored one names the physical it was made on.
            let mut meta = match origin {
                CreateOrigin::Local | CreateOrigin::Replicated { .. } => {
                    self.definition_target(db, collection)?
                }
                CreateOrigin::Restored(_) => self.get_collection(db, collection)?,
            };
            let read = meta.clone();
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::IndexCreation);
            // `requested_name` rather than a shadow of `name`: a lost race
            // reassigns it before looping, and a shadow would swallow that.
            // not a row: the name the client asked for, or the default.
            let name = requested_name.clone().unwrap_or_else(|| IndexMeta::default_name(&fields));

            // A local create takes the stamp of the entry it is about to mint, so
            // that the definition every peer receives and the one stored here name
            // the same moment. Minted once the transaction below holds the
            // writer, not here (ADR-148): the backfill between here and there
            // can take a while, and a stamp minted before it sorts below every
            // entry other transactions commit meanwhile, which a peer reading
            // this node's vector and window in that interval witnesses past
            // without ever being served the index.
            let mut stamp = match origin {
                CreateOrigin::Local => None,
                CreateOrigin::Replicated { created, .. } => created,
                CreateOrigin::Restored(created) => Some(created),
            };

            // Derived from the name so every node agrees, which is what lets an
            // index definition replicate at all.
            let id = IndexMeta::derive_id(&name);
            // As stored, before anything is decided or built from it: a local
            // create, a peer's entry and a snapshot page then all build the
            // membership every later write maintains (ADR-180).
            let mut index = as_stored(IndexMeta {
                id,
                name,
                fields,
                unique,
                enforcement,
                multikey: false,
                expire_after_secs,
                partial_filter,
                created: stamp,
            })?;

            // The name may already be taken. Idempotent when the definition
            // matches, a conflict when it does not — silently keeping the old
            // shape under a reused name would be worse than either. The TTL is
            // part of the definition: re-creating the same index with a different
            // `expireAfterSeconds` must not quietly return the old policy and
            // leave documents living longer than asked.
            //
            // Cloned rather than borrowed, because both outcomes below write to
            // `meta` — the stamp merge in place, the supersede by removing it.
            let superseded = match meta.index(&index.name).cloned() {
                None => None,
                Some(existing) => {
                    let differs = existing.differences(&index);
                    if differs.is_empty() {
                        // The same definition, created independently on two
                        // members — and the creation stamp has to converge too,
                        // not only the definition. After ADR-132 the stamp is the
                        // sole arbiter of whether a replayed `DropIndex` applies,
                        // so two members holding one definition under two stamps
                        // answer the same drop differently and stay split: both
                        // have witnessed the other's create, so nothing re-serves
                        // it, and the drop is `Applied` on each, so no counter
                        // moves and the lag gauge reads 0.
                        //
                        // It merges **forward**, by the comparison the conflict
                        // arm uses, because that is what `created` means: the
                        // incarnation standing under the name. Both members hold
                        // an index that has existed continuously since the later
                        // creation, and a drop stamped before it was aimed at
                        // neither. The earlier stamp would converge just as well
                        // and would let a drop older than the incarnation delete
                        // it — the very residual the arm above exists to close,
                        // reached through the merge instead. (It would also move
                        // `created` backwards, which is true and is not the
                        // reason: a declined drop leaves a tombstone, and
                        // `apply_remote_index` turns away a creation older than
                        // that before reaching here, so nothing old enough to
                        // reopen a declined drop arrives at the merge at all.)
                        //
                        // The originating entry is appended onward as it always
                        // was, so every member computes the same maximum whatever
                        // order the creations reach it in.
                        // **An identical definition inherited from a life before this
                        // one's creation is re-stamped by a local create.** The
                        // definition arrived with the old life's entries, stamped
                        // before this life began, so ADR-231's sweep will take it when
                        // the old life's drop arrives, and the client who has just been
                        // told the index exists would be left without it. A local create
                        // of the identical definition over one stamped below the
                        // collection's `created` is therefore a new creation: it takes a
                        // fresh stamp under the writer and replicates a `CreateIndex`,
                        // which the members holding the definition raise their stamp to
                        // (the arm below) and the others build. The answer is the same
                        // as ever (idempotent when the definition is identical); an
                        // identical create over one stamped at or above `created` stays
                        // the pure no-op it is, so a client that creates on every boot
                        // mints nothing.
                        if matches!(origin, CreateOrigin::Local)
                            && existing.created.is_some_and(|held| held.hlc < meta.created)
                        {
                            let txn = self.begin_write(WriterHolder::Ddl)?;
                            if !crate::Engine::definition_is(&txn, &read)? {
                                txn.abort()?;
                                #[cfg(test)]
                                crate::sync::race_hooks::absorbed(
                                    crate::sync::race_hooks::Race::IndexCreation,
                                );
                                // The retry's arguments, which this attempt rebuilt from what it
                                // read. A loop rather than a self-call, so they are assigned
                                // rather than passed.
                                fields = index.fields;
                                requested_name = Some(index.name);
                                partial_filter = index.partial_filter;
                                continue;
                            }
                            let minted = self.next_stamp();
                            let mut restamped = existing.clone();
                            restamped.created = Some(minted);
                            meta.indexes
                                .iter_mut()
                                .find(|i| i.name == restamped.name)
                                .expect("the index was found on this meta a moment ago")
                                .created = Some(minted);
                            crate::Engine::put_collection_meta(&txn, &meta)?;
                            crate::Engine::clear_refusal_hints_for_in(
                                &txn,
                                meta.id,
                                &crate::definition_digest::DefinitionKey::index(&restamped.name),
                            )?;
                            let entry = crate::engine::ddl_entry(
                                minted,
                                kimmy_core::OpKind::CreateIndex,
                                CollectionId::derive(db, collection), // rule 1: addressed to the logical name
                                &logged_definition(db, collection, &restamped),
                            )?;
                            crate::engine::append_oplog(&txn, &entry)?;
                            txn.commit()?;
                            self.publish(vec![entry]);
                            tracing::info!(
                                db,
                                collection,
                                index = %restamped.name,
                                unique = restamped.unique,
                                "created index again: it was inherited from before this life of the \
                                 collection and would have gone with the drop of that life"
                            );
                            return Ok((IndexCreated::Standing(existing), Vec::new()));
                        }
                        let merged = match (origin, existing.created, index.created) {
                            // A local create mints a fresh stamp and returns here
                            // without logging, so adopting it would be a decision
                            // no peer ever hears of — the divergence this merge
                            // exists to close, from the other side.
                            (CreateOrigin::Local, _, _) => None,
                            (_, Some(held), Some(arriving)) if arriving.wins_over(&held) => {
                                Some(arriving)
                            }
                            // An index stored without a stamp learns one from the
                            // peer that has it: that is the definition's true
                            // creation, and adopting it ends the ambiguity rather
                            // than inventing an answer for it.
                            (_, None, Some(arriving)) => Some(arriving),
                            _ => None,
                        };
                        let Some(merged) = merged else {
                            // Nothing to settle — but a restored definition this
                            // node already holds still has its entry appended if
                            // it is not here, as the entries path appends a
                            // creation of a definition it already holds (ADR-180).
                            // The writer is taken to ask: a page with nothing to
                            // append costs no commit, but it does cost the
                            // acquisition, so a restore can now meet `WriterBusy`
                            // here — once per definition already held, on the
                            // first page only, where the page's documents take the
                            // writer anyway.
                            if let CreateOrigin::Restored(created) = origin {
                                let txn = self.begin_write(WriterHolder::Ddl)?;
                                if !crate::Engine::definition_is(&txn, &read)? {
                                    txn.abort()?;
                                    #[cfg(test)]
                                    crate::sync::race_hooks::absorbed(
                                        crate::sync::race_hooks::Race::IndexCreation,
                                    );
                                    // The retry's arguments, which this attempt rebuilt from what it
                                    // read. A loop rather than a self-call, so they are assigned
                                    // rather than passed.
                                    fields = index.fields;
                                    requested_name = Some(index.name);
                                    partial_filter = index.partial_filter;
                                    continue;
                                }
                                if history(&read, self.index_dropped_at(meta.id, id)?)? {
                                    txn.abort()?;
                                    return Ok((IndexCreated::Older, Vec::new()));
                                }
                                match relog_restored(&txn, db, collection, &index, created)? {
                                    Some(entry) => {
                                        txn.commit()?;
                                        self.relogged(entry);
                                    }
                                    None => txn.abort()?,
                                }
                            }
                            return Ok((
                                match origin {
                                    CreateOrigin::Restored(_) => IndexCreated::Built(existing),
                                    CreateOrigin::Local | CreateOrigin::Replicated { .. } => {
                                        IndexCreated::Standing(existing)
                                    }
                                },
                                Vec::new(),
                            ));
                        };
                        let mut settled = existing;
                        settled.created = Some(merged);
                        meta.indexes
                            .iter_mut()
                            .find(|i| i.name == settled.name)
                            .expect("the index was found on this meta a moment ago")
                            .created = Some(merged);
                        // Its own transaction, as every `_inner` on this path has
                        // (ADR-119) — and safe to separate from the batch because
                        // the merged stamp is derived from the arriving entry
                        // alone and only moves forward: a batch that fails after
                        // this commit leaves a value the same entry, re-delivered,
                        // computes again and does not move.
                        let txn = self.begin_write(WriterHolder::Ddl)?;
                        if !crate::Engine::definition_is(&txn, &read)? {
                            txn.abort()?;
                            #[cfg(test)]
                            crate::sync::race_hooks::absorbed(
                                crate::sync::race_hooks::Race::IndexCreation,
                            );
                            // The retry's arguments, which this attempt rebuilt from what it
                            // read. A loop rather than a self-call, so they are assigned
                            // rather than passed.
                            fields = index.fields;
                            requested_name = Some(index.name);
                            partial_filter = index.partial_filter;
                            continue;
                        }
                        if history(&read, self.index_dropped_at(meta.id, id)?)? {
                            txn.abort()?;
                            return Ok((IndexCreated::Older, Vec::new()));
                        }
                        crate::Engine::put_collection_meta(&txn, &meta)?;
                        // This member now holds the definition: a refusal of it is mended.
                        crate::Engine::clear_refusal_hints_for_in(
                            &txn,
                            meta.id,
                            &crate::definition_digest::DefinitionKey::index(&settled.name),
                        )?;
                        // A restored definition's entry, with the stamp it settles
                        // on, in the stamp's own commit (ADR-180).
                        let relogged = match origin {
                            CreateOrigin::Restored(created) => {
                                relog_restored(&txn, db, collection, &index, created)?
                            }
                            // The arriving entry, which settled the stamp, in the
                            // stamp's own commit: a new key, since its stamp is
                            // the one that won.
                            CreateOrigin::Replicated { logged: Some(entry), .. } => {
                                crate::engine::append_oplog(&txn, entry)?;
                                None
                            }
                            CreateOrigin::Local | CreateOrigin::Replicated { logged: None, .. } => {
                                None
                            }
                        };
                        txn.commit()?;
                        if let Some(entry) = relogged {
                            self.relogged(entry);
                        }
                        return Ok((IndexCreated::Built(settled), Vec::new()));
                    }
                    match (origin, existing.created, index.created) {
                        // Two members created one name with different definitions
                        // while they could not see each other. Neither is wrong,
                        // and neither can be kept without the cluster holding two
                        // schemas for ever — so the later stamp wins, which is
                        // how two concurrent writes to one document already
                        // settle (ADR-020, ADR-132). The loser is removed in the
                        // transaction that builds the winner, below.
                        (
                            CreateOrigin::Replicated { .. } | CreateOrigin::Restored(_),
                            Some(held),
                            Some(arriving),
                        ) if arriving.wins_over(&held) => Some(existing),
                        (
                            CreateOrigin::Replicated { .. } | CreateOrigin::Restored(_),
                            Some(_),
                            Some(_),
                        ) => {
                            // The definition here is the later one. The arrival is
                            // history: nothing to do, and the caller must not
                            // append it onward.
                            return Ok((IndexCreated::Older, Vec::new()));
                        }
                        // A local create, or a rival with no creation stamp to
                        // compare — the second reads as older than everything,
                        // and dropping this node's index for it would be
                        // resolving a conflict by guessing. Refused, counted and
                        // named, exactly as ADR-123 left it.
                        _ => {
                            return Err(StorageError::Core(CoreError::IndexExists {
                                db: db.to_string(),
                                collection: collection.to_string(),
                                index: index.name,
                                differs: differs.join(", "),
                            }));
                        }
                    }
                }
            };

            // Only a genuine hash collision can reach this: an index of the same
            // *name* was resolved just above, and it derives the same id.
            if let Some(other) = meta.index_by_id(id).filter(|other| other.name != index.name) {
                return Err(StorageError::Corrupt(format!(
                    "index id for {:?} collides with existing index {:?} on {db}.{collection}; \
                 rename one of them",
                    index.name, other.name
                )));
            }

            // A small build is a commit like any other, durable by one append to the log. A large one is a barrier from its start:
            // it would be recorded only to be thrown away at the limit of a frame. The count may have risen since, or the
            // documents may give many entries each: then the recorder finds that out.
            let txn = if self.live_count(&meta)? <= LOGGED_BUILD_DOCUMENTS {
                self.begin_write(WriterHolder::IndexBuild)?
            } else {
                let txn = self.begin_write_of_a_barrier(WriterHolder::IndexBuild)?;
                txn.hold_as_barrier(crate::capture::Barrier::IndexBuild);
                txn
            };
            // The build reads every document of the collection, so it ends at
            // the stop: a client's build at the drain's deadline, answered
            // `node_stopping` with nothing written; a peer's at the signal, and
            // the batch that carried it is delivered again.
            let fill = self.walk(match origin {
                CreateOrigin::Local => WalkScope::Request,
                _ => WalkScope::Background,
            });
            // Everything above decided from a definition read before the writer;
            // one that has changed since is decided again (`definition_is`).
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::IndexCreation);
                // The retry's arguments, which this attempt rebuilt from what it
                // read. A loop rather than a self-call, so they are assigned
                // rather than passed.
                fields = index.fields;
                requested_name = Some(index.name);
                partial_filter = index.partial_filter;
                continue;
            }
            if history(&read, self.index_dropped_at(meta.id, id)?)? {
                txn.abort()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::IndexHistory);
                return Ok((IndexCreated::Older, Vec::new()));
            }
            if matches!(origin, CreateOrigin::Local) {
                let minted = self.next_stamp();
                stamp = Some(minted);
                index.created = Some(minted);
            }

            // The loser of a concurrent creation goes in the same transaction as
            // the winner's build, so a definition this node's documents cannot be
            // built under aborts back to the index it already had rather than
            // leaving the name empty on this member alone.
            if let Some(loser) = &superseded {
                {
                    let mut entries = open_walk_table_in(&txn, tables::INDEX_ENTRIES, fill)?;
                    clear_index_entries(&mut entries, index_id_range(meta.id, loser.id))?;
                }
                // Under the *winner's* stamp. The upper bound is the load-bearing
                // half: anything above it would make the winner's own re-delivery
                // read as history — a creation at exactly the tombstone's stamp is
                // not — and the definition could never be rebuilt after a later
                // drop. Below it the loser's replay would still be turned away by
                // the comparison above, so recording the winner's stamp is the
                // tighter of two correct answers rather than the only one.
                crate::Engine::record_index_drop_in_txn(
                    &txn,
                    meta.id,
                    loser.id,
                    stamp.expect(
                        "a superseding create carries a stamp: it is what won the comparison",
                    ),
                )?;
                meta.indexes.retain(|i| i.name != index.name);
            }

            // The backfill, in a function so every table borrow ends before the abort or
            // commit below, which need to move the transaction. Returns whether the
            // existing documents already make the index multikey — the backfill is
            // the flag's only chance to see them — for a replicated unique index,
            // the keys the existing documents already share, and the documents
            // filed unkeyed with why.
            let build = |index: &IndexMeta| -> Result<Built> {
                self.backfill_index_in_txn(
                    &txn,
                    fill,
                    meta.id,
                    index,
                    matches!(origin, CreateOrigin::Local),
                )
            };

            let (violations, unkeyed) = match build(&index) {
                Ok((observed, violations, unkeyed)) => {
                    index.multikey = observed;
                    (violations, unkeyed)
                }
                // The build's own answer, the stop's included, aborts the write.
                // not a row: what the build returned, propagated just below.
                Err(e) => {
                    txn.abort()?;
                    return Err(e);
                }
            };

            meta.indexes.push(index.clone());
            crate::Engine::put_collection_meta(&txn, &meta)?;
            // One event per document the build filed unkeyed, in the build's
            // own transaction: the index and the news of what it could not key
            // commit together. Published below, once they are durable.
            let unkeyed_entries = self.append_unkeyed(
                &txn,
                unkeyed
                    .iter()
                    .map(|(id, cause)| {
                        let detail = kimmy_core::UnkeyedDocumentDetail {
                            index: index.name.clone(),
                            id: id.clone(),
                            reason: cause.as_str().to_string(),
                        };
                        (meta.id, detail)
                    })
                    .collect(),
            )?;
            // This member now holds the definition: a refusal of it is mended,
            // and must not explain a later loss of it.
            crate::Engine::clear_refusal_hints_for_in(
                &txn,
                meta.id,
                &crate::definition_digest::DefinitionKey::index(&index.name),
            )?;

            let logged = match origin {
                CreateOrigin::Local => {
                    let entry = crate::engine::ddl_entry(
                        stamp.expect("a local create mints its stamp above"),
                        kimmy_core::OpKind::CreateIndex,
                        CollectionId::derive(db, collection), // rule 1: addressed to the logical name
                        &logged_definition(db, collection, &index),
                    )?;
                    crate::engine::append_oplog(&txn, &entry)?;
                    Some(entry)
                }
                // The origin's entry, in the transaction that builds the
                // definition, for the reason a restore's is below. The caller
                // witnesses and publishes it once this commits.
                CreateOrigin::Replicated { logged, .. } => {
                    if let Some(entry) = logged {
                        #[cfg(test)]
                        if append_hooks::fails() {
                            return Err(StorageError::Database(
                                "a failure injected at a replicated create's append".into(),
                            ));
                        }
                        crate::engine::append_oplog(&txn, entry)?;
                    }
                    None
                }
                // In the transaction that builds the definition, so the entry and
                // the state it describes commit together or not at all (ADR-180).
                CreateOrigin::Restored(created) => {
                    relog_restored(&txn, db, collection, &index, created)?
                }
            };
            txn.commit()?;
            if let Some(entry) = logged {
                match origin {
                    CreateOrigin::Restored(_) => self.relogged(entry),
                    CreateOrigin::Local | CreateOrigin::Replicated { .. } => {
                        self.publish(vec![entry])
                    }
                }
            }
            // Built just now, so nothing an expiry pass remembered under this id
            // is a position in it: a superseded definition's cursor, which no drop
            // forgot, or one a pass saved after the drop that preceded this.
            self.forget_expiry_cursors(meta.id, Some(index.id));

            if let Some(loser) = &superseded {
                // The operator's signal, and the only one: an index they created
                // here has been replaced by a peer's definition of the same name.
                // Not counted on `/metrics` — this is the conflict rule working,
                // the way two concurrent document writes resolving is, and
                // neither is a divergence to alert on (ADR-132).
                tracing::warn!(
                    db,
                    collection,
                    index = %index.name,
                    differs = %loser.differences(&index).join(", "),
                    "replaced an index with a peer's definition of the same name, created later; \
                     the members now agree on the later definition"
                );
            }
            if !unkeyed.is_empty() {
                // Once per build rather than once per document: a backfill can
                // meet thousands, and the number is the message. The counter
                // moves by the same number, after the commit that made it true.
                self.count_unkeyed(unkeyed.len() as u64);
                tracing::warn!(
                    db,
                    collection,
                    index = %index.name,
                    unique,
                    documents = unkeyed.len(),
                    "built an index over documents it cannot key; they are filed unkeyed and \
                     rechecked on every scan of it, counted in kimmy_index_unkeyed_total"
                );
            }
            self.publish(unkeyed_entries);
            tracing::info!(db, collection, index = %index.name, unique, "created index");
            return Ok((IndexCreated::Built(index), violations));
        }
        // Unreachable under contention: see `MAX_DEFINITION_RETRIES`.
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// Drop an index and every entry it holds. `true` when this member held
    /// the index; the drop is recorded and replicated either way (ADR-141).
    pub fn drop_index(&self, db: &str, collection: &str, name: &str) -> Result<bool> {
        Ok(self.drop_index_stamped(db, collection, name)?.removed)
    }

    /// [`Self::drop_index`], with the stamp of the drop entry it minted — what
    /// a caller confirming the drop on its peers looks the entry up by
    /// (ADR-140) — beside whether this member held the index.
    pub fn drop_index_stamped(&self, db: &str, collection: &str, name: &str) -> Result<Dropped> {
        kimmy_core::Error::refuse_stage_name(collection)?; // ADR-272, decision 15: first, on the name alone, before any lookup or state-dependent refusal
        self.refuse_ddl_if_own_stamps_would_be_refused()?; // U1 (b): a schema change fails closed when this member's stamps will be refused
        self.drop_index_inner(db, collection, name, None)
    }

    /// `replicated` is the originating stamp when applying a peer's drop, and
    /// `None` for a local one, which mints its own entry. The same parameter
    /// decides whether to log and which stamp the tombstone records, because
    /// the two must agree — the rule `drop_collection_inner` follows, for the
    /// reason ADR-034 records: a tombstone under a fresh local stamp lands
    /// ahead of a recreation that legitimately followed the drop.
    ///
    /// The tombstone (`INDEXES_DROPPED`, ADR-123) is what stops a replayed or
    /// aged-out `CreateIndex` from rebuilding the index. It is recorded
    /// whether or not the index is here to drop, on **both** paths. On the
    /// replicated path a node that never held the index still needs to know
    /// the definition is history, or a later replay of the create builds it.
    /// On the local path a drop is an instruction to the cluster, not a
    /// report on this member: it mints its entry and records its tombstone
    /// under a fresh stamp even when the index is not here, so the drop
    /// reaches the members that do hold it — the member a front happened to
    /// route the request to is no less entitled to issue it (ADR-141). ADR-123
    /// had it record nothing, on the reasoning that a tombstone no peer heard
    /// of would leave this member refusing a definition every other member
    /// accepts; with the entry minted the peers hear of it and drop theirs,
    /// and the definition this member reads as history is one no member
    /// keeps. A create arriving later is older than the tombstone, and a
    /// re-creation after the drop is newer than it, so both settle the way
    /// ADR-132 settles them everywhere else.
    pub(crate) fn drop_index_inner(
        &self,
        db: &str,
        collection: &str,
        name: &str,
        replicated: Option<Stamp>,
    ) -> Result<Dropped> {
        // **A loop, not a self-call.** Every retry passes the same arguments, so
        // a lost race is a `continue`. It was a self-call, which made an
        // unbounded retry a stack overflow — and a bound low enough to protect
        // the stack (sixteen) fired under ordinary concurrent DDL, because K
        // changes to one collection queue at the writer gate and the last loses
        // K−1 races with nothing wrong at all. A loop cannot overflow, so the
        // bound below is only there to stop a check that can never pass.
        for _ in 0..crate::Engine::MAX_DEFINITION_RETRIES {
            if replicated.is_none() {
                // A name a create would have refused mints no tombstone: there is
                // no index it could ever name, and the caller is there to be told.
                CoreError::validate_name(name).map_err(StorageError::Core)?;
            }
            // A local or a replicated drop is addressed to the LOGICAL name (Q6.5-1): resolved through the register inside the retry loop.
            let mut meta = self.definition_target(db, collection)?;
            let read = meta.clone();
            #[cfg(test)]
            crate::sync::race_hooks::reach(crate::sync::race_hooks::Race::IndexDrop);
            // Derived from the name rather than read from the definition, so the
            // key agrees with what a `CreateIndex` replay will compute whether or
            // not the index is here.
            let index_id = IndexMeta::derive_id(name);
            let log = replicated.is_none();
            // A local drop's stamp is minted under the writer, in whichever of
            // the two transactions below the drop lands in (ADR-148).
            let drop_entry = |stamp: Stamp| {
                crate::engine::ddl_entry(
                    stamp,
                    kimmy_core::OpKind::DropIndex,
                    CollectionId::derive(db, collection), // rule 1: only a local drop mints, addressed to the logical name
                    &kimmy_core::IndexDrop {
                        db: db.to_string(),
                        collection: collection.to_string(),
                        index: name.to_string(),
                    },
                )
            };

            // A drop is the end of the name's story, so it clears the name's hints
            // of every kind whether or not the index was here: a hint about a
            // definition no member keeps has nothing left to explain.
            let hint_key = crate::definition_digest::DefinitionKey::index(name);
            let Some(index) = meta.index(name).cloned() else {
                // Not here, but the drop still happened: the tombstone and the
                // entry go in one transaction, as they do below, so there is no
                // instant in which the drop is recorded and not yet replicable.
                let txn = self.begin_write(WriterHolder::Ddl)?;
                // "Not here" was read before the writer; an index created since is
                // one this drop may have to remove (`Engine::definition_is`).
                if !crate::Engine::definition_is(&txn, &read)? {
                    txn.abort()?;
                    #[cfg(test)]
                    crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::IndexDrop);
                    continue;
                }
                if let Some(stamp) = replicated {
                    crate::Engine::record_index_drop_in_txn(&txn, meta.id, index_id, stamp)?;
                    crate::Engine::clear_refusal_hints_for_in(&txn, meta.id, &hint_key)?;
                    txn.commit()?;
                    return Ok(Dropped { stamp: Some(stamp), removed: false, declined: None });
                }
                let stamp = self.next_stamp();
                crate::Engine::record_index_drop_in_txn(&txn, meta.id, index_id, stamp)?;
                crate::Engine::clear_refusal_hints_for_in(&txn, meta.id, &hint_key)?;
                let entry = drop_entry(stamp)?;
                crate::engine::append_oplog(&txn, &entry)?;
                txn.commit()?;
                self.publish(vec![entry]);
                tracing::info!(
                    db,
                    collection,
                    index = name,
                    "recorded a drop for an index this member does not hold; the drop replicates"
                );
                return Ok(Dropped { stamp: Some(stamp), removed: false, declined: None });
            };

            // An index's own label, not the collection purge's: this removes
            // every entry of the index in one transaction, so the hold scales
            // with the index and is not judged a wedge (ADR-220).
            let txn = self.begin_write_of_a_barrier(WriterHolder::IndexDrop)?;
            txn.hold_as_barrier(crate::capture::Barrier::IndexDrop);
            // The definition written back below was read before the writer
            // (`Engine::definition_is`).
            if !crate::Engine::definition_is(&txn, &read)? {
                txn.abort()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(crate::sync::race_hooks::Race::IndexDrop);
                continue;
            }
            // The incarnation rule the `DropIndex` arm applies before calling,
            // judged again here: an index of this name created after the drop can
            // land between that check and the writer (ADR-132).
            if let Some(stamp) = replicated
                && index.created.is_some_and(|created| stamp < created)
            {
                let replay = {
                    let dropped = txn.open_table(tables::INDEXES_DROPPED)?;
                    dropped
                        .get((meta.id.0, index_id))?
                        .map(|seen| crate::codec::decode_oplog_key(seen.value()))
                        .transpose()?
                        .is_some_and(|seen| seen >= stamp)
                };
                crate::Engine::record_index_drop_in_txn(&txn, meta.id, index_id, stamp)?;
                txn.commit()?;
                #[cfg(test)]
                crate::sync::race_hooks::absorbed(
                    crate::sync::race_hooks::Race::ReplicatedIndexDrop,
                );
                return Ok(Dropped { stamp: Some(stamp), removed: false, declined: Some(replay) });
            }
            let stamp = replicated.unwrap_or_else(|| self.next_stamp());
            {
                let mut entries = open_walk_table_in(
                    &txn,
                    tables::INDEX_ENTRIES,
                    crate::walk::WalkStop::in_write(),
                )?;
                clear_index_entries(&mut entries, index_id_range(meta.id, index.id))?;
            }
            // Entries are removed above, in this same transaction, which is what
            // makes it safe for an index later recreated under the same name to
            // receive the same derived id — it cannot inherit anything.
            meta.indexes.retain(|i| i.name != name);
            crate::Engine::put_collection_meta(&txn, &meta)?;
            // Same transaction as the removal, so there is no instant in which the
            // index is gone with no record that it was dropped.
            crate::Engine::record_index_drop_in_txn(&txn, meta.id, index_id, stamp)?;
            // A hint about an index that is gone here has nothing left to explain.
            crate::Engine::clear_refusal_hints_for_in(&txn, meta.id, &hint_key)?;

            let logged = if log {
                let entry = drop_entry(stamp)?;
                crate::engine::append_oplog(&txn, &entry)?;
                Some(entry)
            } else {
                None
            };
            txn.commit()?;
            if let Some(entry) = logged {
                self.publish(vec![entry]);
            }
            // An index recreated under the name receives the same derived id.
            self.forget_expiry_cursors(meta.id, Some(index.id));

            tracing::info!(db, collection, index = name, "dropped index");
            return Ok(Dropped { stamp: Some(stamp), removed: true, declined: None });
        }
        // Unreachable under contention: see `MAX_DEFINITION_RETRIES`.
        Err(crate::Engine::retries_exhausted_error(db, collection))
    }

    /// The indexes of the physical the name `collection` answers from (a plain name is its own physical; Q6.5-1).
    pub fn list_indexes(&self, db: &str, collection: &str) -> Result<Vec<IndexMeta>> {
        Ok(self.definition_target(db, collection)?.indexes)
    }

    /// Document keys an index range points at, and the documents the index
    /// could not key.
    ///
    /// These are **candidates**, not results. An index says which documents
    /// *might* match; the caller must re-apply the full filter. A document
    /// the index could not key might, so it is always among them.
    pub fn index_candidates(
        &self,
        coll: &crate::CollectionMeta,
        index_id: u32,
        lower: &[u8],
        upper: &[u8],
    ) -> Result<Vec<Vec<u8>>> {
        // A query's candidates.
        scan_range(
            self,
            WalkScope::Request,
            coll.id,
            index_id,
            lower,
            Some(upper),
            Unkeyed::Include,
        )
    }

    /// Keyed entries in `lower..=upper`, in index order, strictly after
    /// `after` when given, at most `limit` of them: `(index key, document
    /// key)`.
    ///
    /// For TTL expiry, which reads the dates the index holds and resumes where
    /// its last pass stopped (ADR-181). A document the index could not key has
    /// no key to be found by, and including it would make every pass
    /// reconsider it for nothing (ADR-139); `lower` is above the unkeyed run.
    pub(crate) fn index_keyed_entries_after(
        &self,
        coll: &crate::CollectionMeta,
        index_id: u32,
        lower: &[u8],
        upper: &[u8],
        after: Option<&crate::expiry::ExpiryCursor>,
        limit: usize,
    ) -> Result<Vec<crate::expiry::ExpiryCursor>> {
        use std::ops::Bound;

        let txn = self.db().begin_read()?;
        // For TTL expiry, which serves no client.
        let table = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(WalkScope::Background))?;
        let start = match after {
            Some((key, doc_key)) => {
                Bound::Excluded((coll.id.0, index_id, key.as_slice(), doc_key.as_slice()))
            }
            None => Bound::Included((coll.id.0, index_id, lower, [].as_slice())),
        };
        let mut out = Vec::new();
        for entry in table.range((start, Bound::Unbounded))? {
            let (found, _) = entry?;
            let (c, i, key, doc_key) = found.value();
            if c != coll.id.0 || i != index_id || key > upper {
                break;
            }
            if key < lower {
                continue;
            }
            out.push((key.to_vec(), doc_key.to_vec()));
            if out.len() == limit {
                break;
            }
        }
        Ok(out)
    }

    /// How many documents an index holds that it **could not key**.
    ///
    /// What a client reading `unkeyed` on the index listing wants to know: zero
    /// is an index doing its whole job, anything else is a set of documents to
    /// reshape or an index to split.
    ///
    /// **This counts that reason and no other.** For a while it counted both
    /// sentinel runs, so a collection whose filter could not decide a
    /// `Decimal128` reported `unkeyed: 2` while `kimmy_index_unkeyed_total` read
    /// 0 — and every place this figure is documented says "could not key". The
    /// other run, ADR-185's undecidable one, and the `undecidable` figure that
    /// counted it are gone since schema 5 (ADR-238): a filter decides a decimal.
    ///
    /// A walk of the run, for a client reading the index listing.
    pub fn unkeyed_count(&self, coll: &crate::CollectionMeta, index_id: u32) -> Result<u64> {
        let txn = self.db().begin_read()?;
        let table = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(WalkScope::Request))?;
        Ok(holders_of(&table, coll.id, index_id, UNKEYED, None)?.len() as u64)
    }

    /// One page of the documents an index files unkeyed, in document-key
    /// order after `after`, each with the stable reason it could not key it
    /// (`parallel_arrays`, `too_many_keys`).
    ///
    /// Read from the unkeyed run the index already keeps, in one read
    /// transaction, so the run and the documents it names agree. A run entry
    /// whose document is gone or no longer unkeyed is passed over: the run is
    /// maintained in the writes' transactions, so none stands in a committed
    /// state, and the guard is for a run read beside a snapshot's page.
    pub fn unkeyed_documents(
        &self,
        coll: &crate::CollectionMeta,
        index: &IndexMeta,
        after: Option<&[u8]>,
        limit: usize,
    ) -> Result<UnkeyedPage> {
        use std::ops::Bound;
        let txn = self.db().begin_read()?;
        let entries = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(WalkScope::Request))?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(WalkScope::Request))?;
        let start = match after {
            Some(after) => Bound::Excluded((coll.id.0, index.id, UNKEYED, after)),
            None => Bound::Included((coll.id.0, index.id, UNKEYED, [].as_slice())),
        };
        let mut page = UnkeyedPage::default();
        let mut last: Option<Vec<u8>> = None;
        for entry in entries.range((start, Bound::Unbounded))? {
            let (found, _) = entry?;
            let (c, i, k, doc_key) = found.value();
            if c != coll.id.0 || i != index.id || k != UNKEYED {
                break;
            }
            if page.rows.len() == limit {
                page.next = last;
                return Ok(page);
            }
            last = Some(doc_key.to_vec());
            let Some(raw) = docs.get((coll.id.0, doc_key))? else { continue };
            let Some(doc) = crate::codec::decode_doc_record(raw.value())?.document()? else {
                continue;
            };
            if let DocumentKeys::Unkeyed { cause, .. } = document_keys(index, &doc)? {
                let Some(id) = doc.get("_id").cloned() else { continue };
                page.rows.push((id, cause.as_str().to_string()));
            }
        }
        Ok(page)
    }

    /// Candidates for a range that is only sound while the index is **not**
    /// multikey. `None` means the caller must re-plan.
    ///
    /// A two-sided range intersects both bounds, which loses documents once
    /// any of them contributes several keys — and the plan was built from
    /// metadata read in an *earlier* transaction. A write between that read
    /// and this scan could have made the index multikey. So the flag is
    /// re-read here, **in the same transaction as the scan**: what this
    /// snapshot's flag approves is sound for exactly this snapshot's entries.
    /// A `false` from a previous snapshot proves nothing about this one.
    pub fn index_candidates_unless_multikey(
        &self,
        coll: &crate::CollectionMeta,
        index_id: u32,
        lower: &[u8],
        upper: &[u8],
    ) -> Result<Option<Vec<Vec<u8>>>> {
        let txn = self.db().begin_read()?;
        {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let fresh: crate::CollectionMeta =
                match collections.get((coll.db.as_str(), coll.name.as_str()))? {
                    Some(raw) => crate::codec::from_row(raw.value())?,
                    // Dropped since the plan was built. This same snapshot
                    // holds no documents either, so empty is the truth.
                    None => return Ok(Some(Vec::new())),
                };
            match fresh.index_by_id(index_id) {
                Some(index) if !index.multikey => {}
                // Multikey now, or the index is gone: the plan's bounds no
                // longer mean what they meant.
                _ => return Ok(None),
            }
        }
        scan_range_in(
            &txn,
            self.walk(WalkScope::Request),
            coll.id,
            index_id,
            lower,
            Some(upper),
            Unkeyed::Include,
        )
        .map(Some)
    }

    /// Fetch a document by its already-encoded key.
    ///
    /// Index entries store the encoded `_id`, and `keyenc` is one-way — but the
    /// documents table is keyed by that same encoding, so a candidate can be
    /// resolved without ever decoding it.
    pub fn get_by_encoded_key(
        &self,
        coll: &crate::CollectionMeta,
        key: &[u8],
    ) -> Result<Option<Document>> {
        Ok(self.get_record_by_encoded_key(coll, key)?.map(|(_, doc)| doc))
    }

    /// [`Engine::get_by_encoded_key`], with the document's stamp.
    pub fn get_record_by_encoded_key(
        &self,
        coll: &crate::CollectionMeta,
        key: &[u8],
    ) -> Result<Option<(kimmy_core::Stamp, Document)>> {
        Ok(self
            .get_version_by_encoded_key(coll, key, &[])?
            .map(|(s, doc)| (s.version.stamp(), doc)))
    }

    /// [`Engine::get_record_by_encoded_key`] with the document's version identity, taken from the
    /// same record bytes as the document.
    pub fn get_version_by_encoded_key(
        &self,
        coll: &crate::CollectionMeta,
        key: &[u8],
        asked: &[kimmy_core::Stamp],
    ) -> Result<Option<(crate::docs::Seen, Document)>> {
        let txn = self.db().begin_read()?;
        let docs = txn.open_table(tables::DOCS)?;
        match docs.get((coll.id.0, key))? {
            Some(raw) => {
                let record = crate::codec::decode_doc_record(raw.value())?;
                match record.document()? {
                    Some(doc) => {
                        Ok(Some((crate::codec::doc_record_seen(&record, raw.value(), asked)?, doc)))
                    }
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }
}

// ---------------------------------------------------------------------------
// Streaming candidates
// ---------------------------------------------------------------------------

/// One index scan, as the planner describes it.
///
/// Encoded byte ranges rather than a query type, as [`crate::Candidates`]
/// does, so the crate boundary stays where it is.
#[derive(Clone, Copy, Debug)]
pub struct IndexScan<'a> {
    pub index_id: u32,
    /// Inclusive `(lower, upper)` key ranges, in key order and disjoint: one
    /// for a plain plan, one per probe for a `$in` union.
    pub ranges: &'a KeyRanges,
    /// Whether the ranges intersect both ends of a range — sound only while
    /// the index is not multikey, so the flag is re-read in the scanning
    /// snapshot and the scan refused if it has flipped.
    pub both_bounds: bool,
    /// Whether every range pins one complete index key, so its entries are
    /// already in document-key order and hold each document once. What the
    /// planner reports as `IndexPlan::exact`.
    pub exact: bool,
}

/// One index-covered count scan, as the planner describes it.
///
/// Ranges are half-open `[lower, upper)` bounds on the encoded index key
/// (`lower <= k < upper`), disjoint and sorted. Every entry inside those ranges
/// is counted directly from `INDEX_ENTRIES` with zero `DOCS` reads, provided
/// the index is not multikey, has not changed definition, and holds no entries
/// in any sentinel run (`UNKEYED`).
#[derive(Clone, Copy, Debug)]
pub struct CoveredIndexScan<'a> {
    pub index_id: u32,
    pub ranges: &'a KeyRanges,
}

/// Hard cap on `skip + limit` for the inline covered exact-key `find` fast path
/// (ADR-293). Queries above this window fall back to the general `blocking(...)`
/// scan path so a Tokio worker is never held for a large page.
pub const INLINE_COVERED_FIND_CAP: usize = 256;

/// Maximum `INDEX_ENTRIES` rows [`Engine::read_covered_exact_page`] may scan
/// (including tombstones or gaps) before bailing out cleanly to the general
/// `blocking(...)` path.
pub const INLINE_COVERED_FIND_MAX_SCANNED: usize = 4 * INLINE_COVERED_FIND_CAP;

/// The single complete index key chosen by a caller's planner inside
/// [`Engine::read_covered_exact_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CoveredExactKey {
    pub index_id: u32,
    /// Single encoded complete index key covering all fields of `index_id`.
    pub key: Vec<u8>,
}

/// Parameters for [`Engine::read_covered_exact_page`].
#[derive(Clone, Copy, Debug)]
pub struct CoveredExactPageParams<'a> {
    /// Exclusive `_id` document-key bound from a cursor, if resuming.
    pub after: Option<&'a [u8]>,
    /// Swap-register binding stamp carried by the cursor, if any. When `after`
    /// is `Some` and this disagrees with `resolved.visible`, the fast path bails
    /// out so the caller's cursor-standing check produces the exact `400`/`503`.
    pub cursor_bound_at: Option<Stamp>,
    /// Number of matching live documents to skip before emitting to the visitor.
    pub skip: usize,
    /// Maximum number of live documents to emit to the visitor.
    pub limit: usize,
    /// Whether to compute header-only [`crate::docs::Seen`] metadata per emitted document.
    pub stamps: bool,
    /// Write stamps requested by `covers` (consulted only when `stamps` is `true`).
    pub asked: &'a [Stamp],
    /// Whether the caller needs `last_doc_key` for `nextCursor` (when `count == limit`).
    pub continuable: bool,
}

/// Outcome of [`Engine::read_covered_exact_page`].
#[derive(Debug)]
pub enum CoveredExactPageOutcome {
    /// Fast path completed inside a single read snapshot.
    Served {
        resolved: crate::Resolved,
        /// Number of live documents emitted to the visitor (`<= limit`).
        count: usize,
        /// Encoded `doc_key` of the last emitted document, captured once when
        /// `continuable && count == limit` so `nextCursor` avoids re-encoding `_id`.
        last_doc_key: Option<Vec<u8>>,
    },
    /// Fast path declined or bailed out (no covering exact index, multikey,
    /// unkeyed entries present, vector shadow, mismatched cursor binding, window
    /// above cap, or scanned-entry cap exceeded). Carries the already-resolved
    /// collection so the caller can fall back without a second `resolve`.
    Fallback(crate::Resolved),
}

/// The order an index scan delivers its candidates in.
#[derive(Clone, Copy, Debug)]
pub enum CandidateOrder<'a> {
    /// Index order — whatever order the entries are stored in. The cheapest
    /// delivery: one pass, nothing held back. For a caller that does not care
    /// about order, which is a `count` or a query that sorts afterwards.
    Any,
    /// Ascending document key, strictly after `after`. The order a cursor
    /// pages in.
    ///
    /// `want` is how many candidates the caller expects to accept before it
    /// stops. It sizes the work an inexact range does per pass and bounds
    /// what the scan holds; `None` means every candidate, in order.
    ById { after: Option<&'a [u8]>, want: Option<usize> },
    /// Exact index key order (forward or reverse), with `_id` tie-breaking on
    /// identical encoded keys.
    ///
    /// When `after` is `Some((index_key, doc_key))`, yields only entries strictly
    /// past that position in the requested `(reverse, tie_descending)` order.
    ///
    /// Refused (`Ok(None)`) inside the read snapshot when the index is
    /// multikey, was replaced with a different definition, or holds any unkeyed
    /// document, so the caller can fall back to an in-memory sort (page 1) or
    /// refuse a sorted cursor (`400`).
    IndexOrder {
        /// Walk encoded index keys descending (`true`) or ascending (`false`).
        reverse: bool,
        /// Break ties on identical encoded index keys by `_id` descending
        /// (`true`) or `_id` ascending (`false`).
        tie_descending: bool,
        /// Exclusive resume position `(index_key, doc_key)` from a sorted cursor.
        after: Option<(&'a [u8], &'a [u8])>,
    },
}

/// The smallest byte slice strictly greater than `key`.
///
/// For any encoded key `k`, `k < key_after(upper)` holds if and only if
/// `k <= upper`, so `Bound::Excluded((coll, idx, key_after(upper), &[]))`
/// forms an exact inclusive upper bound over every `(k, doc_key)` with
/// `k <= upper` regardless of `doc_key`.
fn key_after(key: &[u8]) -> Vec<u8> {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0x00);
    next
}

/// Where the document keys an inexact range collects in `_id` order are charged, for a caller
/// that budgets what a request holds (the aggregation's memory limit, ADR-269). The set is as
/// large as the range when the caller wants every candidate, so it is held to a budget a key
/// at a time and a refusal ends the scan.
pub trait KeyHold {
    /// One more key of `len` bytes is held. A refusal ends the scan with its error.
    fn take(&self, len: usize) -> kimmy_core::Result<()>;
    /// A key of `len` bytes is let go, because a smaller one took its place.
    fn give(&self, len: usize);
    /// Every key held is let go: a pass has offered its set, or the scan has ended.
    fn give_all(&self);
    /// The keys held are charged. Only then may a write keep them from one commit to the next: the
    /// writer goes to others in between, so each of them could hold some that nobody counts.
    fn is_charged(&self) -> bool;
}

/// What an index scan did.
///
/// `entries` is the honest measure of how much of the index a query touched,
/// as distinct from how many documents it went on to examine: an exact probe
/// stopped after one match reads one entry however many the key holds, and a
/// range that had to be put in `_id` order reads all of its entries however
/// few documents it returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IndexScanOutcome {
    /// Index entries read.
    pub entries: usize,
    /// Passes over the ranges. One, except for an inexact range delivered in
    /// `_id` order whose first pass did not yield enough documents past the
    /// recheck, which goes back for more.
    pub passes: usize,
    /// Of `entries`, the ones read from the index's unkeyed run: documents
    /// the index could not key, which every scan of it reads and rechecks
    /// whatever range it asked for. What `explain` reports as
    /// `unkeyedCandidates`, and the cost of leaving such documents in place.
    pub unkeyed: usize,
}

/// What an index scan carries besides where to look: the budget the keys of an inexact range are
/// charged to, and the writes the read asked whether the copy has seen.
#[derive(Clone, Copy, Default)]
pub struct ScanExtras<'a> {
    pub hold: Option<&'a dyn KeyHold>,
    pub asked: &'a [kimmy_core::Stamp],
}

/// The tables one scan reads from, and the visitor it feeds.
///
/// Documents are fetched from the **same snapshot** as the index entries —
/// one read transaction per query — where the older candidate list opened a
/// new transaction per document.
/// The index entries and documents tables as a query reads them.
type EntriesTable = redb::ReadOnlyTable<tables::IndexKey<'static>, ()>;
type DocsTable = redb::ReadOnlyTable<(u64, &'static [u8]), &'static [u8]>;

struct Walk<'t, F> {
    coll: CollectionId,
    index: &'t IndexMeta,
    entries: &'t WalkTable<'t, EntriesTable>,
    docs: &'t WalkTable<'t, DocsTable>,
    /// The ranges to read, in key order: the index's sentinel run first —
    /// [`UNKEYED`] — when it holds anything, and then the planner's, which
    /// start above it ([`ABOVE_SENTINELS`]). A run
    /// is one more range whose single key is the sentinel — its entries are in
    /// document-key order and hold each document once, exactly the shape of an
    /// exact probe — so every delivery below merges it as it would one more
    /// probe, and reads nothing extra when the run is empty.
    runs: Runs<'t>,
    outcome: IndexScanOutcome,
    /// Where the keys an inexact range holds are charged, if the caller budgets them (an
    /// aggregation's streamed source, which has no count to bound the set by).
    hold: Option<&'t dyn KeyHold>,
    /// The writes a read asked whether the copy has seen (`covers`); empty for most reads.
    asked: &'t [kimmy_core::Stamp],
    visit: F,
}

impl<F> Walk<'_, F>
where
    F: FnMut(&[u8], &[u8], crate::docs::Seen, Document) -> Result<bool>,
{
    /// The live document under a key, or `None` for a tombstone or a gap.
    ///
    /// A gap is an ordinary miss, not an error: index entries are removed
    /// lazily after a drop, and a candidate whose document is gone is simply
    /// not a candidate.
    fn load(&self, key: &[u8]) -> Result<Option<(crate::docs::Seen, Document)>> {
        match self.docs.get((self.coll.0, key))? {
            Some(raw) => {
                let record = crate::codec::decode_doc_record(raw.value())?;
                // The identity and what the copy has seen come from the same bytes the document
                // was decoded from.
                match record.document()? {
                    Some(doc) => Ok(Some((
                        crate::codec::doc_record_seen(&record, raw.value(), self.asked)?,
                        doc,
                    ))),
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }

    /// Hand one candidate to the visitor. `Ok(false)` means stop.
    fn offer(&mut self, key: &[u8]) -> Result<bool> {
        match self.load(key)? {
            Some((stamp, doc)) => (self.visit)(&[], key, stamp, doc),
            None => Ok(true),
        }
    }

    /// One entry read, and whether it came from the unkeyed run.
    fn read(&mut self, key: &[u8]) {
        self.outcome.entries += 1;
        if key == UNKEYED {
            self.outcome.unkeyed += 1;
        }
    }

    /// Whether `key` is the first entry in these ranges that names `doc`.
    ///
    /// A multikey index holds a document under every key its arrays
    /// contribute, so a range that covers two of them meets the document
    /// twice. Rather than remember every document seen — a set that grows
    /// with the range — this recomputes the document's keys and accepts it
    /// only at the smallest one the scan covers. The scan visits the ranges
    /// in key order, so that is exactly the entry it met first.
    ///
    /// Never asked about an entry in a sentinel run: a document the index
    /// could not key is filed once under [`UNKEYED`], under no real key, and
    /// the caller asks [`is_sentinel`] before it asks this.
    fn first_entry_for(&self, doc: &Document, key: &[u8]) -> Result<bool> {
        // `document_keys` returns them sorted, so the first in range is the
        // least. An unkeyed entry holds no key a range can reach.
        let DocumentKeys::Keyed { keys, .. } = document_keys(self.index, doc)? else {
            return Ok(false);
        };
        let first = keys.iter().find(|k| self.runs.ranges.hold(k));
        Ok(first.is_some_and(|k| k.as_slice() == key))
    }

    /// Every entry of every range, in index order (`(key ASC, doc_key ASC)`),
    /// optionally resuming strictly past `after = (index_key, doc_key)`.
    fn in_index_order(&mut self, after: Option<(&[u8], &[u8])>) -> Result<()> {
        use std::ops::Bound;
        self.outcome.passes = 1;
        let multikey = self.index.multikey;
        for (lower, upper) in self.runs.iter() {
            let start = match after {
                Some((ak, _)) if *upper < *ak => continue,
                Some((ak, ad)) if *lower <= *ak => {
                    Bound::Excluded((self.coll.0, self.index.id, ak, ad))
                }
                _ => Bound::Included((self.coll.0, self.index.id, &*lower, [].as_slice())),
            };
            for entry in self.entries.range((start, Bound::Unbounded))? {
                let (found, _) = entry?;
                let (c, i, k, doc_key) = found.value();
                if c != self.coll.0 || i != self.index.id || *k > *upper {
                    break;
                }
                self.read(k);
                let Some((stamp, doc)) = self.load(doc_key)? else {
                    continue;
                };
                if multikey && !is_sentinel(k) && !self.first_entry_for(&doc, k)? {
                    continue;
                }
                if !(self.visit)(k, doc_key, stamp, doc)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Every entry of every range, in reverse index order (`(key DESC, doc_key DESC)`),
    /// optionally resuming strictly past `after = (index_key, doc_key)`.
    ///
    /// Only called for a non-multikey index with no unkeyed entries, so every
    /// document appears at most once and needs no multikey deduplication.
    fn in_reverse_index_order(&mut self, after: Option<(&[u8], &[u8])>) -> Result<()> {
        use std::ops::Bound;
        self.outcome.passes = 1;
        for (lower, upper) in self.runs.iter().rev() {
            let after_upper;
            let end = match after {
                Some((ak, _)) if *lower > *ak => continue,
                Some((ak, ad)) if *upper >= *ak => {
                    if *lower == *ak && ad.is_empty() {
                        continue;
                    }
                    Bound::Excluded((self.coll.0, self.index.id, ak, ad))
                }
                _ => {
                    after_upper = key_after(&upper);
                    Bound::Excluded((
                        self.coll.0,
                        self.index.id,
                        after_upper.as_slice(),
                        [].as_slice(),
                    ))
                }
            };
            let start = Bound::Included((self.coll.0, self.index.id, &*lower, [].as_slice()));
            for entry in self.entries.range((start, end))?.rev() {
                let (found, _) = entry?;
                let (_, _, k, doc_key) = found.value();
                self.read(k);
                let Some((stamp, doc)) = self.load(doc_key)? else {
                    continue;
                };
                if !(self.visit)(k, doc_key, stamp, doc)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Every entry of every range in index order with opposite `_id` tie-breaking:
    /// `(key DESC, doc_key ASC)` when `reverse` is `true`, or `(key ASC, doc_key DESC)`
    /// when `reverse` is `false`, optionally resuming strictly past
    /// `after = (index_key, doc_key)`.
    ///
    /// Streams in O(1) memory without buffering tie groups: when resuming inside
    /// a tie group `k == after.0`, finishes the remaining ties of that group in
    /// the requested `doc_key` direction first, then discovers each subsequent
    /// distinct encoded index key `k` with a single seek and walks its group.
    fn in_index_order_flip_ties(
        &mut self,
        reverse: bool,
        after: Option<(&[u8], &[u8])>,
    ) -> Result<()> {
        use std::ops::Bound;
        self.outcome.passes = 1;
        if reverse {
            for (lower, upper) in self.runs.iter().rev() {
                let mut end_key = key_after(&upper);
                if let Some((ak, ad)) = after {
                    if *lower > *ak {
                        continue;
                    }
                    if *upper >= *ak {
                        let after_ak = key_after(ak);
                        let tie_start = Bound::Excluded((self.coll.0, self.index.id, ak, ad));
                        let tie_end = Bound::Excluded((
                            self.coll.0,
                            self.index.id,
                            after_ak.as_slice(),
                            [].as_slice(),
                        ));
                        for tie_entry in self.entries.range((tie_start, tie_end))? {
                            let (found, _) = tie_entry?;
                            let (_, _, seen_k, doc_key) = found.value();
                            self.read(seen_k);
                            let Some((stamp, doc)) = self.load(doc_key)? else {
                                continue;
                            };
                            if !(self.visit)(seen_k, doc_key, stamp, doc)? {
                                return Ok(());
                            }
                        }
                        end_key = ak.to_vec();
                    }
                }
                loop {
                    if *lower >= *end_key {
                        break;
                    }
                    let start =
                        Bound::Included((self.coll.0, self.index.id, &*lower, [].as_slice()));
                    let end = Bound::Excluded((
                        self.coll.0,
                        self.index.id,
                        end_key.as_slice(),
                        [].as_slice(),
                    ));
                    let Some((found, _)) =
                        self.entries.range((start, end))?.next_back().transpose()?
                    else {
                        break;
                    };
                    let k = found.value().2.to_vec();
                    let after_k = key_after(&k);
                    let group_start =
                        Bound::Included((self.coll.0, self.index.id, k.as_slice(), [].as_slice()));
                    let group_end = Bound::Excluded((
                        self.coll.0,
                        self.index.id,
                        after_k.as_slice(),
                        [].as_slice(),
                    ));
                    for rev_entry in self.entries.range((group_start, group_end))? {
                        let (found, _) = rev_entry?;
                        let (_, _, seen_k, doc_key) = found.value();
                        self.read(seen_k);
                        let Some((stamp, doc)) = self.load(doc_key)? else {
                            continue;
                        };
                        if !(self.visit)(seen_k, doc_key, stamp, doc)? {
                            return Ok(());
                        }
                    }
                    // Exclude `(coll, idx, k, &[])` on the next iteration,
                    // which sits below every `(coll, idx, k, doc_key)`.
                    end_key = k;
                }
            }
        } else {
            for (lower, upper) in self.runs.iter() {
                let after_upper = key_after(&upper);
                let mut start_key = lower.to_vec();
                if let Some((ak, ad)) = after {
                    if *upper < *ak {
                        continue;
                    }
                    if *lower <= *ak {
                        if !ad.is_empty() {
                            let tie_start =
                                Bound::Included((self.coll.0, self.index.id, ak, [].as_slice()));
                            let tie_end = Bound::Excluded((self.coll.0, self.index.id, ak, ad));
                            for tie_entry in self.entries.range((tie_start, tie_end))?.rev() {
                                let (found, _) = tie_entry?;
                                let (_, _, seen_k, doc_key) = found.value();
                                self.read(seen_k);
                                let Some((stamp, doc)) = self.load(doc_key)? else {
                                    continue;
                                };
                                if !(self.visit)(seen_k, doc_key, stamp, doc)? {
                                    return Ok(());
                                }
                            }
                        }
                        start_key = key_after(ak);
                    }
                }
                loop {
                    if start_key.as_slice() >= after_upper.as_slice() {
                        break;
                    }
                    let start = Bound::Included((
                        self.coll.0,
                        self.index.id,
                        start_key.as_slice(),
                        [].as_slice(),
                    ));
                    let end = Bound::Excluded((
                        self.coll.0,
                        self.index.id,
                        after_upper.as_slice(),
                        [].as_slice(),
                    ));
                    let Some((found, _)) = self.entries.range((start, end))?.next().transpose()?
                    else {
                        break;
                    };
                    let k = found.value().2.to_vec();
                    let after_k = key_after(&k);
                    let group_start =
                        Bound::Included((self.coll.0, self.index.id, k.as_slice(), [].as_slice()));
                    let group_end = Bound::Excluded((
                        self.coll.0,
                        self.index.id,
                        after_k.as_slice(),
                        [].as_slice(),
                    ));
                    for fwd_entry in self.entries.range((group_start, group_end))?.rev() {
                        let (found, _) = fwd_entry?;
                        let (_, _, seen_k, doc_key) = found.value();
                        self.read(seen_k);
                        let Some((stamp, doc)) = self.load(doc_key)? else {
                            continue;
                        };
                        if !(self.visit)(seen_k, doc_key, stamp, doc)? {
                            return Ok(());
                        }
                    }
                    start_key = after_k;
                }
            }
        }
        Ok(())
    }

    /// One exact probe: a single run of entries under one key, already in
    /// document-key order and holding each document once. The bound is a
    /// seek, so resuming costs nothing, and the visitor stopping stops the
    /// read — a `limit: 1` reads one entry.
    fn one_run(&mut self, after: Option<&[u8]>) -> Result<()> {
        use std::ops::Bound;
        self.outcome.passes = 1;
        let (lower, upper) = self.runs.at(0);
        let start = match after {
            Some(bound) => Bound::Excluded((self.coll.0, self.index.id, &*lower, bound)),
            None => Bound::Included((self.coll.0, self.index.id, &*lower, [].as_slice())),
        };
        for entry in self.entries.range((start, Bound::Unbounded))? {
            let (found, _) = entry?;
            let (c, i, k, doc_key) = found.value();
            if c != self.coll.0 || i != self.index.id || *k > *upper {
                break;
            }
            self.read(k);
            if !self.offer(doc_key)? {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Several exact probes: one sorted run each, merged by their heads.
    ///
    /// A `$in` used to gather every probe's candidates into one set and walk
    /// it, which held the union of the probes whatever the caller wanted
    /// from it. The merge holds one head per probe. A document under two
    /// probes — an array holding two of the listed values — surfaces as the
    /// same key twice in a row, and the second is dropped.
    fn merged_runs(&mut self, after: Option<&[u8]>) -> Result<()> {
        use std::cmp::Reverse;
        use std::collections::BinaryHeap;
        use std::ops::Bound;

        self.outcome.passes = 1;
        let (coll, index_id) = (self.coll.0, self.index.id);
        let (probes, entries) = (self.runs, self.entries);
        // The entries of run `i` past the document `after`.
        let open = |i: usize, after: Option<&[u8]>| {
            let lower = probes.lower(i);
            let start = match after {
                Some(bound) => Bound::Excluded((coll, index_id, &*lower, bound)),
                None => Bound::Included((coll, index_id, &*lower, [].as_slice())),
            };
            entries.range((start, Bound::Unbounded))
        };
        let mut runs = Vec::new();
        if probes.stay_open() {
            runs = (0..probes.len()).map(|i| open(i, after)).collect::<Result<_>>()?;
        }

        // The next document key of run `i`, whose last one was `after`, or `None` once it has
        // left its probe's range. Counted here, since this is where entries are read.
        let mut next = |i: usize,
                        after: Option<&[u8]>,
                        outcome: &mut IndexScanOutcome|
         -> Result<Option<Vec<u8>>> {
            let row = match runs.get_mut(i) {
                Some(run) => run.next().transpose()?,
                None => open(i, after)?.next().transpose()?,
            };
            match row {
                Some((found, _)) => {
                    let (c, ix, k, doc_key) = found.value();
                    if c != coll || ix != index_id || probes.ends_below(i, k) {
                        return Ok(None);
                    }
                    outcome.entries += 1;
                    if k == UNKEYED {
                        outcome.unkeyed += 1;
                    }
                    Ok(Some(doc_key.to_vec()))
                }
                None => Ok(None),
            }
        };

        let mut heads = BinaryHeap::new();
        for i in 0..probes.len() {
            if let Some(key) = next(i, after, &mut self.outcome)? {
                heads.push(Reverse((key, i)));
            }
        }

        let mut last: Option<Vec<u8>> = None;
        while let Some(Reverse((key, i))) = heads.pop() {
            if let Some(following) = next(i, Some(&key), &mut self.outcome)? {
                heads.push(Reverse((following, i)));
            }
            if last.as_deref() == Some(key.as_slice()) {
                continue;
            }
            if !self.offer(&key)? {
                return Ok(());
            }
            last = Some(key);
        }
        Ok(())
    }

    /// Charge one key to the hold, if there is one; a refusal is the request's (`413`,
    /// `503`) and ends the walk.
    fn take_key(&self, len: usize) -> Result<()> {
        match self.hold {
            Some(hold) => Ok(hold.take(len)?),
            None => Ok(()),
        }
    }

    /// An inexact range, in document-key order, holding at most `want` keys.
    ///
    /// Entries under a range of keys are ordered by key first, so their
    /// document keys interleave and no seek finds "the next `_id`". The scan
    /// used to collect the whole range and sort it. This reads the range and
    /// keeps only the `want` smallest document keys past `after` — a bounded
    /// set, the work of one pass, and the same keys the sort would have put
    /// first. They are offered in order; if the recheck rejects enough of
    /// them that the visitor is still going when they run out, the next pass
    /// resumes after the last key seen and asks for twice as many, so the
    /// number of passes is logarithmic in what the filter rejected rather
    /// than linear in it.
    fn in_key_order(&mut self, after: Option<&[u8]>, want: Option<usize>) -> Result<()> {
        use std::collections::BTreeSet;
        use std::ops::Bound;

        let mut after: Option<Vec<u8>> = after.map(<[u8]>::to_vec);
        // not a row: how many the caller wants.
        let mut batch = want.unwrap_or(usize::MAX).max(1);
        loop {
            self.outcome.passes += 1;
            let mut best: BTreeSet<Vec<u8>> = BTreeSet::new();
            for (lower, upper) in self.runs.iter() {
                let start = Bound::Included((self.coll.0, self.index.id, &*lower, [].as_slice()));
                for entry in self.entries.range((start, Bound::Unbounded))? {
                    let (found, _) = entry?;
                    let (c, i, k, doc_key) = found.value();
                    if c != self.coll.0 || i != self.index.id || *k > *upper {
                        break;
                    }
                    self.read(k);
                    if after.as_deref().is_some_and(|bound| doc_key <= bound) {
                        continue;
                    }
                    if best.len() < batch {
                        if best.insert(doc_key.to_vec()) {
                            self.take_key(doc_key.len())?;
                        }
                    } else if best.last().is_some_and(|max| doc_key < max.as_slice())
                        && best.insert(doc_key.to_vec())
                    {
                        // Grew past the bound with a smaller key: the largest
                        // is no longer among the `batch` smallest. (A repeat
                        // of a key already held does not grow the set.)
                        self.take_key(doc_key.len())?;
                        if let (Some(largest), Some(hold)) = (best.pop_last(), self.hold) {
                            hold.give(largest.len());
                        }
                    }
                }
            }
            // Fewer than asked for means the ranges hold nothing more past
            // `after`: this pass is the last whatever the visitor says.
            let exhausted = best.len() < batch;
            let mut last = None;
            for key in best {
                if !self.offer(&key)? {
                    return Ok(());
                }
                last = Some(key);
            }
            // The pass is done with its keys; the next collects its own.
            if let Some(hold) = self.hold {
                hold.give_all();
            }
            if exhausted {
                return Ok(());
            }
            after = last;
            batch = batch.saturating_mul(2);
        }
    }
}

impl crate::Engine {
    /// Stream the documents an index scan points at, rechecked by the caller.
    ///
    /// These are **candidates**: an index says which documents *might*
    /// match, and the visitor must apply the full filter before counting one.
    /// The visitor returns whether to continue, and stopping stops the read —
    /// what makes a `limit` bound the work rather than only the result.
    ///
    /// Nothing proportional to the range is held. An exact probe is one run
    /// read in place; a union is a merge holding one head per probe; an
    /// inexact range in `_id` order holds at most `want` keys per pass. See
    /// [`CandidateOrder`] for what each delivery promises.
    ///
    /// The documents the index could not key are candidates of every scan,
    /// whatever its ranges: they might match, and only the recheck can say.
    /// Their run is read as one more range ahead of the planner's, found by
    /// one seek and empty for almost every index, so a scan of an index that
    /// keys every document it holds is exactly what it was.
    ///
    /// `None` means the scan was refused and the caller must re-plan — the
    /// same rule as [`Engine::index_candidates_unless_multikey`]: a plan that
    /// intersected both bounds is only sound while the index is not multikey,
    /// and the flag is re-read here in the same snapshot as the entries. An
    /// index that no longer exists is refused too; a collection that no
    /// longer exists yields nothing, which in this snapshot is the truth.
    pub fn visit_index_candidates<F>(
        &self,
        coll: &crate::CollectionMeta,
        scan: &IndexScan<'_>,
        order: CandidateOrder<'_>,
        scope: WalkScope,
        visit: F,
    ) -> Result<Option<IndexScanOutcome>>
    where
        F: FnMut(&[u8], kimmy_core::Stamp, Document) -> Result<bool>,
    {
        self.visit_index_candidates_held(coll, scan, order, scope, None, visit)
    }

    /// [`Engine::visit_index_candidates`], with the keys an inexact range holds in `_id`
    /// order charged to `hold` as the set grows and given back as it is drained. For a
    /// caller that cannot bound the set with a `want` (every candidate is wanted, in
    /// order): a range that is too large is refused by the lease, and the request's
    /// deadline is looked at for each entry read.
    pub fn visit_index_candidates_held<F>(
        &self,
        coll: &crate::CollectionMeta,
        scan: &IndexScan<'_>,
        order: CandidateOrder<'_>,
        scope: WalkScope,
        hold: Option<&dyn KeyHold>,
        mut visit: F,
    ) -> Result<Option<IndexScanOutcome>>
    where
        F: FnMut(&[u8], kimmy_core::Stamp, Document) -> Result<bool>,
    {
        self.visit_index_candidates_versioned_held(
            coll,
            scan,
            order,
            scope,
            ScanExtras { hold, asked: &[] },
            |k, seen, d| visit(k, seen.version.stamp(), d),
        )
    }

    /// [`Engine::visit_index_candidates_held`] handing the visitor each document's version
    /// identity (its stamp, and under `field` the state hash too) and, for the writes in
    /// `extras.asked`, whether the copy has seen each, taken from the same record bytes the
    /// document was decoded from.
    pub fn visit_index_candidates_versioned_held<F>(
        &self,
        coll: &crate::CollectionMeta,
        scan: &IndexScan<'_>,
        order: CandidateOrder<'_>,
        scope: WalkScope,
        extras: ScanExtras<'_>,
        mut visit: F,
    ) -> Result<Option<IndexScanOutcome>>
    where
        F: FnMut(&[u8], crate::docs::Seen, Document) -> Result<bool>,
    {
        self.visit_index_candidates_keyed_versioned_held(
            coll,
            scan,
            order,
            scope,
            extras,
            |_, doc_key, seen, doc| visit(doc_key, seen, doc),
        )
    }

    /// [`Engine::visit_index_candidates_versioned_held`] also handing the visitor each entry's
    /// encoded index key alongside its document key, so sorted cursor pagination can capture the
    /// exact `(index_key, doc_key)` position of the last matching document without re-encoding.
    pub fn visit_index_candidates_keyed_versioned_held<F>(
        &self,
        coll: &crate::CollectionMeta,
        scan: &IndexScan<'_>,
        order: CandidateOrder<'_>,
        scope: WalkScope,
        extras: ScanExtras<'_>,
        visit: F,
    ) -> Result<Option<IndexScanOutcome>>
    where
        F: FnMut(&[u8], &[u8], crate::docs::Seen, Document) -> Result<bool>,
    {
        let ScanExtras { hold, asked } = extras;
        let is_index_order = matches!(order, CandidateOrder::IndexOrder { .. });
        let txn = self.db().begin_read()?;
        let index = {
            let collections = txn.open_table(tables::COLLECTIONS)?;
            let fresh: crate::CollectionMeta =
                match collections.get((coll.db.as_str(), coll.name.as_str()))? {
                    Some(raw) => crate::codec::from_row(raw.value())?,
                    None => return Ok(Some(IndexScanOutcome::default())),
                };
            let refuses_multikey = scan.both_bounds || is_index_order;
            match fresh.index_by_id(scan.index_id) {
                Some(index) if !(refuses_multikey && index.multikey) => {
                    if is_index_order
                        && let Some(planned) = coll.index_by_id(scan.index_id)
                        && (index.fields != planned.fields
                            || kimmy_core::index_meta::stored_filter::compared(
                                &index.partial_filter,
                            ) != kimmy_core::index_meta::stored_filter::compared(
                                &planned.partial_filter,
                            ))
                    {
                        return Ok(None);
                    }
                    index.clone()
                }
                _ => return Ok(None),
            }
        };
        let entries = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(scope))?;
        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        if is_index_order {
            for sentinel in SENTINELS {
                if has_entries_at(&entries, coll.id, scan.index_id, sentinel)? {
                    return Ok(None);
                }
            }
        }
        // A plan with no ranges — a `$in` over nothing — matches nothing,
        // unkeyed documents included: they are candidates for a question,
        // not for the absence of one.
        if scan.ranges.is_empty() {
            return Ok(Some(IndexScanOutcome::default()));
        }
        // **Each sentinel run is walked once, and only if it holds anything.**
        // An unkeyable document is a candidate for every query, because the
        // index has no key for it, and is rechecked against the full filter like
        // any other candidate. (Schema 4's undecidable run is not read: no
        // schema 5 store holds an entry in it, see `UNDECIDABLE`.)
        let mut held = Vec::with_capacity(SENTINELS.len());
        if !is_index_order {
            for sentinel in SENTINELS {
                if has_entries_at(&entries, coll.id, scan.index_id, sentinel)? {
                    held.push(sentinel);
                }
            }
        }
        let ranges = with_entries(&entries, coll.id, scan.index_id, scan.ranges)?;
        let runs = Runs { sentinels: &held, ranges: &ranges };
        let mut walk = Walk {
            coll: coll.id,
            index: &index,
            entries: &entries,
            docs: &docs,
            runs,
            outcome: IndexScanOutcome::default(),
            hold,
            asked,
            visit,
        };
        match order {
            CandidateOrder::Any => walk.in_index_order(None)?,
            CandidateOrder::IndexOrder { reverse: false, tie_descending: false, after } => {
                walk.in_index_order(after)?;
            }
            CandidateOrder::IndexOrder { reverse: true, tie_descending: true, after } => {
                walk.in_reverse_index_order(after)?;
            }
            CandidateOrder::IndexOrder { reverse, after, .. } => {
                walk.in_index_order_flip_ties(reverse, after)?;
            }
            // By the ranges of the plan, not those that are left of them: a merge reads one entry
            // ahead, and what is said of the entries read is the same with and without that look.
            CandidateOrder::ById { after, .. }
                if scan.exact && held.len() + scan.ranges.len() == 1 =>
            {
                walk.one_run(after)?;
            }
            CandidateOrder::ById { after, .. } if scan.exact => walk.merged_runs(after)?,
            CandidateOrder::ById { after, want } => {
                let done = walk.in_key_order(after, want);
                // Whatever ended the walk, the keys it held are gone with it.
                if let Some(hold) = walk.hold {
                    hold.give_all();
                }
                done?;
            }
        }
        Ok(Some(walk.outcome))
    }

    /// Count matching documents directly from `INDEX_ENTRIES` without reading
    /// or decoding `DOCS`.
    ///
    /// Re-verifies inside the same read snapshot that the collection still
    /// stands with the same physical id, that `scan.index_id` still exists
    /// with `!multikey` and matching `fields` and `partial_filter`, and that
    /// no sentinel (`UNKEYED`) entries exist. Returns `Ok(None)` if any check
    /// fails so the caller falls back to a full candidate scan with recheck.
    pub fn count_index_covered(
        &self,
        coll: &crate::CollectionMeta,
        scan: &CoveredIndexScan<'_>,
        scope: WalkScope,
    ) -> Result<Option<usize>> {
        use std::ops::Bound;

        let txn = self.db().begin_read()?;
        {
            let collections = open_walk_table(&txn, tables::COLLECTIONS, self.walk(scope))?;
            let fresh: crate::CollectionMeta =
                match collections.get((coll.db.as_str(), coll.name.as_str()))? {
                    Some(raw) => crate::codec::from_row(raw.value())?,
                    None => return Ok(Some(0)),
                };
            if fresh.id != coll.id {
                return Ok(Some(0));
            }
            match fresh.index_by_id(scan.index_id) {
                Some(index) if !index.multikey => {
                    let Some(planned) = coll.index_by_id(scan.index_id) else {
                        return Ok(None);
                    };
                    if index.fields != planned.fields
                        || kimmy_core::index_meta::stored_filter::compared(&index.partial_filter)
                            != kimmy_core::index_meta::stored_filter::compared(
                                &planned.partial_filter,
                            )
                    {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
        }
        let entries = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(scope))?;
        for sentinel in SENTINELS {
            if has_entries_at(&entries, coll.id, scan.index_id, sentinel)? {
                return Ok(None);
            }
        }
        let mut total = 0usize;
        for (lower, upper) in with_entries(&entries, coll.id, scan.index_id, scan.ranges)?.iter() {
            if lower >= upper {
                continue;
            }
            let start = Bound::Included((coll.id.0, scan.index_id, &*lower, [].as_slice()));
            let end = Bound::Excluded((coll.id.0, scan.index_id, &*upper, [].as_slice()));
            for entry in entries.range((start, end))? {
                let _ = entry?;
                total += 1;
            }
        }
        Ok(Some(total))
    }

    /// Execute a bounded, single-snapshot, covered exact-key `find` page directly
    /// from `INDEX_ENTRIES` and `DOCS` without copying or decoding `bson::Document`s
    /// (ADR-293).
    ///
    /// Opens ONE `ReadTransaction`, resolves `(db, coll)` via [`Self::resolve_in`],
    /// asks `plan` for a single complete key against that exact snapshot's
    /// [`crate::CollectionMeta`], re-verifies `!index.multikey` and absence of
    /// `SENTINELS` (`UNKEYED`), and streams live raw BSON slices (`&[u8]`) directly
    /// into `visit` in ascending `doc_key` (`_id`) order.
    ///
    /// Returns [`CoveredExactPageOutcome::Fallback`] with the already-resolved
    /// collection if any precondition fails or if more than
    /// [`INLINE_COVERED_FIND_MAX_SCANNED`] entries are scanned (for example due to
    /// tombstones), so the caller falls back cleanly to the general `blocking(...)`
    /// path without a second collection resolve.
    pub fn read_covered_exact_page<P, F>(
        &self,
        db: &str,
        coll: &str,
        params: CoveredExactPageParams<'_>,
        scope: WalkScope,
        plan: P,
        mut visit: F,
    ) -> Result<CoveredExactPageOutcome>
    where
        P: FnOnce(&crate::CollectionMeta) -> Option<CoveredExactKey>,
        F: FnMut(&[u8], &[u8], Option<crate::docs::Seen>) -> Result<()>,
    {
        use std::ops::Bound;

        let window = params.skip.saturating_add(params.limit);
        let txn = self.db().begin_read()?;
        let resolved = self.resolve_in(&txn, db, coll)?;

        if window > INLINE_COVERED_FIND_CAP
            || kimmy_core::vector_meta::is_shadow(&resolved.meta.name)
            || (params.after.is_some() && params.cursor_bound_at != resolved.visible)
        {
            return Ok(CoveredExactPageOutcome::Fallback(resolved));
        }

        let Some(spec) = plan(&resolved.meta) else {
            return Ok(CoveredExactPageOutcome::Fallback(resolved));
        };

        let Some(index) = resolved.meta.index_by_id(spec.index_id) else {
            return Ok(CoveredExactPageOutcome::Fallback(resolved));
        };
        if index.multikey {
            return Ok(CoveredExactPageOutcome::Fallback(resolved));
        }

        let entries = open_walk_table(&txn, tables::INDEX_ENTRIES, self.walk(scope))?;
        for sentinel in SENTINELS {
            if has_entries_at(&entries, resolved.meta.id, spec.index_id, sentinel)? {
                return Ok(CoveredExactPageOutcome::Fallback(resolved));
            }
        }

        if params.limit == 0 {
            return Ok(CoveredExactPageOutcome::Served { resolved, count: 0, last_doc_key: None });
        }

        let docs = open_walk_table(&txn, tables::DOCS, self.walk(scope))?;
        let coll_id = resolved.meta.id.0;
        let next_key = key_after(&spec.key);
        let start = match params.after {
            Some(after) => Bound::Excluded((coll_id, spec.index_id, spec.key.as_slice(), after)),
            None => Bound::Included((coll_id, spec.index_id, spec.key.as_slice(), [].as_slice())),
        };
        let end = Bound::Excluded((coll_id, spec.index_id, next_key.as_slice(), [].as_slice()));

        let mut scanned = 0usize;
        let mut seen_live = 0usize;
        let mut page_count = 0usize;
        let mut last_doc_key: Option<Vec<u8>> = None;

        for entry in entries.range((start, end))? {
            let (found, _) = entry?;
            scanned += 1;
            if scanned > INLINE_COVERED_FIND_MAX_SCANNED {
                return Ok(CoveredExactPageOutcome::Fallback(resolved));
            }
            let (_, _, _, doc_key) = found.value();
            let Some(raw) = docs.get((coll_id, doc_key))? else {
                continue;
            };
            let raw_bytes = raw.value();
            let Some(body) = crate::codec::doc_record_live_body(raw_bytes)? else {
                continue;
            };
            seen_live += 1;
            if seen_live <= params.skip {
                continue;
            }
            let doc_seen = if params.stamps {
                Some(crate::codec::doc_record_seen_raw(raw_bytes, params.asked)?)
            } else {
                None
            };
            visit(doc_key, body, doc_seen)?;
            page_count += 1;
            if page_count == params.limit {
                if params.continuable {
                    last_doc_key = Some(doc_key.to_vec());
                }
                break;
            }
        }

        Ok(CoveredExactPageOutcome::Served { resolved, count: page_count, last_doc_key })
    }
}

/// How many keys [`clear_index_entries`] gathers before removing them.
///
/// Gathering every key of a large index first holds them all in memory:
/// 675 MiB of peak RSS at 7.4 million entries. Fifty thousand at a time added
/// nothing measurable, in the same time, and all of it still commits as one.
///
/// Tiny under test, so that every clear in every test crosses many batch
/// boundaries: at the shipped size no test's data would reach the second
/// batch, and the code that resumes after one could be wrong unseen. The
/// shipped size is [`SHIPPED_CLEAR_BATCH`], which a test pins, since no test
/// runs a clear at it.
pub(crate) const CLEAR_BATCH: usize = if cfg!(test) { 64 } else { SHIPPED_CLEAR_BATCH };

/// [`CLEAR_BATCH`] outside this crate's own tests: in every other crate's
/// tests, and in the binary.
pub(crate) const SHIPPED_CLEAR_BATCH: usize = 50_000;

/// A batch that read `read` keys and removed `removed` of them is done with;
/// fewer means a key the range yields cannot be removed.
///
/// Every by-key clear here re-reads its range from the start, so it ends only
/// because each batch removed what it read. A key that did not round-trip from
/// the read to the removal would be read again, batch after batch, for ever,
/// inside a held write transaction: a hang with the writer held, not an error.
/// Stopping turns that into an error the transaction aborts on.
pub(crate) fn ensure_removed(read: usize, removed: usize, table: &str) -> Result<()> {
    if removed == read {
        return Ok(());
    }
    Err(StorageError::Corrupt(format!(
        "clearing {table}: a batch read {read} keys and removed {removed}; stopping rather than \
         reading the same keys again with the writer held"
    )))
}

/// Test-only: make the by-key clears of one table leave their keys in place,
/// as a key that does not round-trip from the read to the removal would.
#[cfg(test)]
pub(crate) mod clear_hooks {
    use std::cell::Cell;

    thread_local! {
        static KEPT: Cell<Option<&'static str>> = const { Cell::new(None) };
    }

    /// From now on, on this thread, removals from `table` do nothing.
    pub(crate) fn keep_keys_of(table: &'static str) {
        KEPT.with(|k| k.set(Some(table)));
    }

    pub(crate) fn keeps(table: &str) -> bool {
        KEPT.with(|k| k.get() == Some(table))
    }
}

/// Remove every index entry in `range`, inside the caller's transaction, and
/// answer how many.
///
/// **By key**: a batch of keys gathered, then each removed. That is what lets
/// [`clear_index_entries_upto`] stop at a byte budget, so a caller that commits
/// between parts (the schema 5 migration's drain) can stop and resume between
/// them; redb's `retain_in` takes a range in one call and cannot stop part-way.
///
/// **Not for `retain_in`'s cost, any more.** On the redb this was first written
/// against, `retain_in` with a predicate that kept nothing was the slower way:
/// measured on 742,858 entries it took 33 s and grew the file from 2.1 to 12 GiB
/// inside the transaction, against 0.51 s by key and no growth. redb 4.2.0 made
/// `retain` and `retain_in` 30 to 100 times faster (its CHANGELOG), and on redb
/// 4.3 it is the faster of the two and grows the file no more: draining
/// 300,000 entries left the file at 184 MiB either way, and 1,000,000 entries
/// drained in 61 ms by `retain_in` against 647 ms by key, the file at 736 MiB
/// either way (measured in release, with this function's body replaced by a
/// `retain_in`).
pub(crate) fn clear_index_entries(
    entries: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    range: impl redb::KeyRange<tables::IndexKey<'static>> + Clone + 'static,
) -> Result<usize> {
    clear_index_entries_upto(entries, range, usize::MAX).map(|(removed, _)| removed)
}

/// [`clear_index_entries`], stopping once the keys removed add up to `budget`
/// bytes or more: the part of a clear that fits one transaction, for a caller
/// that commits between parts and must not hold one transaction for a whole
/// index (the schema 5 migration's drain). Answers how many keys it removed and
/// whether the range is now empty, which the caller commits with the last part.
pub(crate) fn clear_index_entries_upto(
    entries: &mut WalkTable<'_, crate::capture::Table<'_, tables::IndexKey<'static>, ()>>,
    range: impl redb::KeyRange<tables::IndexKey<'static>> + Clone + 'static,
    budget: usize,
) -> Result<(usize, bool)> {
    let (mut removed, mut bytes) = (0, 0usize);
    loop {
        if bytes >= budget {
            let rest = entries.range(range.clone())?.next().transpose()?.is_none();
            return Ok((removed, rest));
        }
        #[allow(clippy::type_complexity)]
        let batch: Vec<(u64, u32, Vec<u8>, Vec<u8>)> = entries
            .range(range.clone())?
            .take(CLEAR_BATCH)
            .map(|row| {
                let (key, _) = row?;
                let (collection, index, value, doc_key) = key.value();
                Ok((collection, index, value.to_vec(), doc_key.to_vec()))
            })
            .collect::<Result<_>>()?;
        if batch.is_empty() {
            return Ok((removed, true));
        }
        bytes = bytes.saturating_add(batch.iter().map(|(_, _, v, d)| 12 + v.len() + d.len()).sum());
        let mut gone = 0;
        for (collection, index, value, doc_key) in &batch {
            #[cfg(test)]
            if clear_hooks::keeps("index entries") {
                continue;
            }
            let key = (*collection, *index, value.as_slice(), doc_key.as_slice());
            gone += usize::from(entries.remove(key)?.is_some());
        }
        ensure_removed(batch.len(), gone, "index entries")?;
        removed += batch.len();
    }
}

/// Key range covering every entry belonging to one index.
pub(crate) fn index_id_range(coll: CollectionId, index_id: u32) -> crate::engine::IndexKeyRange {
    use std::ops::Bound;
    let start = Bound::Included((coll.0, index_id, [].as_slice(), [].as_slice()));
    let end = match index_id.checked_add(1) {
        Some(next) => Bound::Excluded((coll.0, next, [].as_slice(), [].as_slice())),
        None => Bound::Excluded((coll.0 + 1, 0u32, [].as_slice(), [].as_slice())),
    };
    (start, end)
}

#[cfg(test)]
mod tests {
    use bson::doc;
    use kimmy_core::Epoch;

    use super::*;
    use crate::meta::IndexField;

    fn index(fields: Vec<IndexField>, unique: bool) -> IndexMeta {
        IndexMeta {
            id: 0,
            name: IndexMeta::default_name(&fields),
            fields,
            unique,
            enforcement: Enforcement::Local,
            multikey: false,
            expire_after_secs: None,
            partial_filter: None,
            created: None,
        }
    }

    fn keys(idx: &IndexMeta, d: Document) -> Vec<Vec<u8>> {
        index_keys(idx, &d).unwrap()
    }

    #[test]
    fn a_scalar_field_produces_one_key() {
        let idx = index(vec![IndexField::ascending("a")], false);
        assert_eq!(keys(&idx, doc! { "a": 1 }).len(), 1);
    }

    #[test]
    fn a_missing_field_indexes_as_null() {
        // Otherwise `{a: null}` — which matches missing fields — would have no
        // index entry to find.
        let idx = index(vec![IndexField::ascending("a")], false);
        let missing = keys(&idx, doc! { "b": 1 });
        let explicit = keys(&idx, doc! { "a": Bson::Null });
        assert_eq!(missing, explicit);
    }

    #[test]
    fn an_array_field_indexes_each_element_and_the_whole_array() {
        let idx = index(vec![IndexField::ascending("tags")], false);
        let k = keys(&idx, doc! { "tags": ["a", "b"] });
        // "a", "b", and ["a","b"] — indexing only the elements would leave
        // whole-array equality unanswerable from the index.
        assert_eq!(k.len(), 3);

        let scalar = keys(&index(vec![IndexField::ascending("tags")], false), doc! { "tags": "a" });
        assert!(k.contains(&scalar[0]), "the element key must match a scalar 'a'");
    }

    #[test]
    fn duplicate_array_elements_collapse() {
        let idx = index(vec![IndexField::ascending("tags")], false);
        // "a", "a", plus the array itself → 2 distinct keys.
        assert_eq!(keys(&idx, doc! { "tags": ["a", "a"] }).len(), 2);
    }

    #[test]
    fn compound_keys_order_by_leading_field() {
        let idx = index(vec![IndexField::ascending("a"), IndexField::ascending("b")], false);
        let low = keys(&idx, doc! { "a": 1, "b": 99 });
        let high = keys(&idx, doc! { "a": 2, "b": 0 });
        assert!(low[0] < high[0], "the leading field must dominate");
    }

    #[test]
    fn a_descending_field_inverts_its_order() {
        let asc = index(vec![IndexField::ascending("a")], false);
        let desc = index(vec![IndexField::descending("a")], false);
        let (a1, a2) = (keys(&asc, doc! { "a": 1 }), keys(&asc, doc! { "a": 2 }));
        let (d1, d2) = (keys(&desc, doc! { "a": 1 }), keys(&desc, doc! { "a": 2 }));
        assert!(a1[0] < a2[0]);
        assert!(d2[0] < d1[0], "descending must reverse");
    }

    #[test]
    fn a_filter_the_order_cannot_compare_does_not_crash_the_next_index_change() {
        // A partial filter holding NaN made **every** later index change on that
        // collection abort the node: `tokio-rt-worker has overflowed its stack`,
        // exit 134. Any client that may create an index could do it, and a
        // replicated DDL takes the same path.
        //
        // Two defects met. `definition_is` compared collection metadata with
        // `==`, which descends into the filter's `Document`, and `NaN != NaN` —
        // so the "is this still the definition I read?" check could never pass.
        // Every caller then retried by calling itself again, with nothing
        // counting the attempts.
        //
        // Three changes on one collection, because each takes a different one of
        // those callers: a drop, another create, and a vector configuration.
        let nan = || Some(doc! { "k": f64::NAN });
        let (engine, _, _dir) = engine();
        for name in ["z_nan", "second"] {
            engine
                .create_index_with(
                    "app",
                    "docs",
                    vec![IndexField::ascending(if name == "z_nan" { "z" } else { "y" })],
                    false,
                    Default::default(),
                    Some(name.into()),
                    None,
                    nan(),
                )
                .unwrap();
        }
        assert!(engine.drop_index("app", "docs", "z_nan").unwrap(), "the drop lands");
        // And a third create *after* the drop, which is the write-back path the
        // drop leaves behind.
        engine
            .create_index_with(
                "app",
                "docs",
                vec![IndexField::ascending("w")],
                false,
                Default::default(),
                Some("third".into()),
                None,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let names: Vec<&str> = coll.indexes.iter().map(|i| i.name.as_str()).collect();
        assert_eq!(names, vec!["second", "third"], "{names:?}");
    }

    #[test]
    fn concurrent_schema_changes_on_one_collection_all_succeed() {
        // **The bound must not fire under contention**, and an earlier version of
        // it did. K schema changes to one collection queue at the writer gate, so
        // the last of them loses K−1 races with nothing wrong at all — a bound of
        // sixteen therefore started refusing ordinary work at seventeen threads.
        // A review measured it: 4 errors of 85 at N=17, 237 of 320 at N=64, and
        // eight to ten HTTP 500s a round from thirty-two parallel index creates.
        //
        // The retry is a loop now, so it cannot overflow a stack, and the bound
        // is high enough that only a check which can never pass reaches it. This
        // is the reviewer's shape: N threads released together, each creating a
        // distinctly named index on one collection.
        const N: usize = 64;
        let (engine, _, _dir) = engine();
        let engine = std::sync::Arc::new(engine);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(N));

        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let engine = std::sync::Arc::clone(&engine);
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                engine.create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending(format!("f{i}"))],
                    false,
                    Some(format!("idx{i}")),
                )
            }));
        }

        let errors: Vec<String> = handles
            .into_iter()
            .filter_map(|h| h.join().expect("no thread panics").err().map(|e| e.to_string()))
            .collect();
        assert!(
            errors.is_empty(),
            "{} of {N} concurrent schema changes on one collection failed, which is the bound \
             firing on contention rather than on a bug: {:?}",
            errors.len(),
            &errors[..errors.len().min(3)]
        );
        let coll = engine.get_collection("app", "docs").unwrap();
        assert_eq!(coll.indexes.len(), N, "and every one of them landed");
    }

    #[test]
    fn concurrent_drops_on_one_collection_all_succeed() {
        // The drop's loop, under the contention the create's test above puts on
        // its own: a bound cut to two attempts left every test green, because
        // only the create path had a concurrent test.
        const N: usize = 64;
        let (engine, _, _dir) = engine();
        for i in 0..N {
            engine
                .create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending(format!("f{i}"))],
                    false,
                    Some(format!("idx{i}")),
                )
                .unwrap();
        }
        let engine = std::sync::Arc::new(engine);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(N));
        let handles: Vec<_> = (0..N)
            .map(|i| {
                let engine = std::sync::Arc::clone(&engine);
                let barrier = std::sync::Arc::clone(&barrier);
                std::thread::spawn(move || {
                    barrier.wait();
                    engine.drop_index("app", "docs", &format!("idx{i}"))
                })
            })
            .collect();
        let outcomes: Vec<_> =
            handles.into_iter().map(|h| h.join().expect("no thread panics")).collect();
        let errors: Vec<String> =
            outcomes.iter().filter_map(|o| o.as_ref().err().map(|e| e.to_string())).collect();
        assert!(
            errors.is_empty(),
            "{} of {N} concurrent drops on one collection failed: {:?}",
            errors.len(),
            &errors[..errors.len().min(3)]
        );
        assert!(outcomes.iter().all(|o| matches!(o, Ok(true))), "each dropped the index it named");
        assert!(
            engine.get_collection("app", "docs").unwrap().indexes.is_empty(),
            "and none is left"
        );
    }

    // **The bound, forced, at every site that retries.** Once the comparison is
    // reflexive nothing in the product can make the definition check fail for
    // ever, so without the hook the bound would be code guarding against
    // something unreachable — and an unbounded retry would look just as green.
    // One test per site that loses a race and goes round again, each set up to
    // reach that site and no other: a review found that removing the bound at
    // six of seven left the suite green, because one test reached one site.

    #[test]
    fn a_definition_check_that_never_passes_is_an_error_not_an_abort() {
        // A fresh index: the build's own transaction.
        let (engine, _, _dir) = engine();
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            engine.create_index("app", "docs", vec![IndexField::ascending("z")], false, None)
        });
        assert!(engine.get_collection("app", "docs").unwrap().indexes.is_empty(), "nothing built");
    }

    /// An index `z` on `app.docs`, and the stamp it was created at.
    fn held_index(engine: &Engine) -> Stamp {
        engine
            .create_index("app", "docs", vec![IndexField::ascending("z")], false, None)
            .unwrap()
            .created
            .expect("a local create is stamped")
    }

    /// `z` again, arriving from elsewhere as `origin`.
    fn arriving(
        engine: &Engine,
        origin: CreateOrigin<'_>,
    ) -> Result<(IndexCreated, Vec<UniqueViolation>)> {
        engine.create_index_inner(
            "app",
            "docs",
            vec![IndexField::ascending("z")],
            false,
            Enforcement::Local,
            None,
            None,
            None,
            origin,
            &|_, _| Ok(false),
        )
    }

    #[test]
    fn a_stamp_merge_whose_check_never_passes_is_an_error_not_an_abort() {
        // The same definition from a peer, created later: the merge's own
        // transaction, which moves the creation stamp forward.
        let (engine, _, _dir) = engine();
        let held = held_index(&engine);
        let later = Stamp::new(
            kimmy_core::Hlc::new(u64::MAX / 2, 0),
            kimmy_core::NodeId::from_bytes([9; 16]),
            Epoch::ZERO,
        );
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            arriving(&engine, CreateOrigin::Replicated { created: Some(later), logged: None })
        });
        let coll = engine.get_collection("app", "docs").unwrap();
        assert_eq!(coll.index("z_1").unwrap().created, Some(held), "the stamp did not move");
    }

    #[test]
    fn a_restore_of_a_held_definition_whose_check_never_passes_is_an_error_not_an_abort() {
        // A snapshot page restoring the definition held, at its own stamp:
        // nothing to settle, and the relog's own transaction (ADR-180).
        let (engine, _, _dir) = engine();
        let held = held_index(&engine);
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            arriving(&engine, CreateOrigin::Restored(held))
        });
        let coll = engine.get_collection("app", "docs").unwrap();
        assert_eq!(coll.index("z_1").unwrap().created, Some(held), "the definition held stands");
    }

    #[test]
    fn a_drop_of_an_index_not_held_whose_check_never_passes_is_an_error_not_an_abort() {
        // The drop that records a tombstone for an index this member does not
        // hold (ADR-141).
        let (engine, coll, _dir) = engine();
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            engine.drop_index("app", "docs", "absent")
        });
        assert_eq!(
            engine.index_dropped_at(coll.id, IndexMeta::derive_id("absent")).unwrap(),
            None,
            "nothing recorded"
        );
    }

    #[test]
    fn a_drop_of_an_index_held_whose_check_never_passes_is_an_error_not_an_abort() {
        let (engine, _, _dir) = engine();
        held_index(&engine);
        crate::engine::definition_hooks::assert_exhausted("app.docs", || {
            engine.drop_index("app", "docs", "z_1")
        });
        assert!(engine.get_collection("app", "docs").unwrap().index("z_1").is_some(), "still held");
    }

    #[test]
    fn a_compound_index_over_two_array_fields_cannot_key_the_document() {
        // The cartesian product is what makes this dangerous: |a| × |b|
        // entries for one document. The document is not refused for it — an
        // index is an access path, not a schema — it is filed unkeyed, and
        // the strict form says why (ADR-139).
        let idx = index(vec![IndexField::ascending("a"), IndexField::ascending("b")], false);
        match document_keys(&idx, &doc! { "a": [1, 2], "b": [3, 4] }).unwrap() {
            DocumentKeys::Unkeyed { reason, cause, multikey } => {
                assert_eq!(cause, UnkeyedCause::ParallelArrays);
                assert_eq!(cause.as_str(), "parallel_arrays");
                assert!(reason.contains("at most one array field"), "{reason}");
                assert!(multikey, "it held arrays, and the flag is a one-way observation");
            }
            other => panic!("two arrays must be unkeyed, got {other:?}"),
        }
        let err = index_keys(&idx, &doc! { "a": [1, 2], "b": [3, 4] }).unwrap_err();
        assert!(err.to_string().contains("cannot key this document"), "{err}");
        // One array field is fine.
        assert_eq!(index_keys(&idx, &doc! { "a": [1, 2], "b": 3 }).unwrap().len(), 3);
    }

    /// A compound index is parallel when its paths meet two arrays that do not
    /// lie on one path, as the reference counts them: a path that fans out
    /// through an array of documents is an array, however many values it
    /// resolves to, and an array inside its elements is not parallel to it.
    /// Shapes r01..r16 are checked against MongoDB 6.0.5.
    #[test]
    fn a_compound_index_is_parallel_when_its_paths_meet_arrays_not_on_one_path() {
        let keyed = |idx: &IndexMeta, d: Document| match document_keys(idx, &d).unwrap() {
            DocumentKeys::Keyed { keys, .. } => Some(keys.len()),
            DocumentKeys::Unkeyed { cause, .. } => {
                assert_eq!(cause, UnkeyedCause::ParallelArrays);
                None
            }
        };
        let idx = |paths: &[&str]| {
            index(paths.iter().map(|p| IndexField::ascending(*p)).collect::<Vec<_>>(), false)
        };
        let xa_c = idx(&["x.a", "c"]);
        let xa_c_like = |other: &str| idx(&["x.a", other]);
        // r01, r02: an array of documents at x and an array at c; one element counts.
        assert_eq!(keyed(&xa_c, doc! { "x": [{ "a": 1 }, { "a": 2 }], "c": [1, 2] }), None);
        assert_eq!(keyed(&xa_c, doc! { "x": [{ "a": 1 }], "c": [1, 2] }), None);
        // r11 and one array at either path.
        assert!(keyed(&xa_c, doc! { "x": [{ "a": 1 }, { "a": 2 }], "c": 3 }).is_some());
        assert!(keyed(&xa_c, doc! { "x": { "a": 1 }, "c": [1, 2] }).is_some());
        // r03, r04: arrays nested on one path are one chain, not parallel.
        assert!(keyed(&xa_c, doc! { "x": [{ "a": [1, 2] }], "c": 1 }).is_some());
        assert!(keyed(&xa_c, doc! { "x": [{ "a": [1] }, { "a": [2] }], "c": 1 }).is_some());
        // r15: ...until another field holds an array of its own.
        assert_eq!(keyed(&xa_c, doc! { "x": [{ "a": [1, 2] }], "c": [3] }), None);
        // r05: two paths through one array share it.
        let xa_xb = idx(&["x.a", "x.b"]);
        assert!(keyed(&xa_xb, doc! { "x": [{ "a": 1, "b": 2 }, { "a": 3, "b": 4 }] }).is_some());
        // r06: ...but not when each meets an inner array of its own.
        assert_eq!(keyed(&xa_xb, doc! { "x": [{ "a": [1, 2], "b": [3, 4] }] }), None);
        // r07, the reference's own documented example.
        let ax_az = idx(&["a.x", "a.z"]);
        assert!(keyed(&ax_az, doc! { "a": [{ "x": 5, "z": [1, 2] }, { "z": [1, 2] }] }).is_some());
        // r08: inner arrays in different elements. The reference keys it; the
        // rule refuses it, a documented over-refusal.
        assert_eq!(keyed(&xa_xb, doc! { "x": [{ "a": [1, 2] }, { "b": [3, 4] }] }), None);
        // r09, r10, r12: a position, an array of arrays and an empty array are arrays.
        assert_eq!(keyed(&idx(&["x.0.a", "c"]), doc! { "x": [{ "a": 1 }], "c": [1, 2] }), None);
        assert_eq!(keyed(&xa_c, doc! { "x": [[{ "a": 1 }]], "c": [1, 2] }), None);
        assert_eq!(keyed(&xa_c, doc! { "x": [], "c": [1, 2] }), None);
        // r13: plain arrays at two fields.
        assert_eq!(keyed(&idx(&["a", "b"]), doc! { "a": [1, 2], "b": [3, 4] }), None);
        // r14, r16: a chain through several nested arrays.
        assert!(
            keyed(&idx(&["a.b.c", "a.d"]), doc! { "a": [{ "b": [{ "c": 1 }], "d": 1 }] }).is_some()
        );
        assert!(
            keyed(&idx(&["x.y.z", "c"]), doc! { "x": [{ "y": [{ "z": [1, 2] }] }], "c": 1 })
                .is_some()
        );
        // A name that merely starts with another's is not on its path.
        assert_eq!(keyed(&xa_c_like("xy"), doc! { "x": [{ "a": 1 }], "xy": [1, 2] }), None);
        assert_eq!(keyed(&idx(&["xy", "x.a"]), doc! { "x": [{ "a": 1 }], "xy": [1, 2] }), None);
        // A single-field index has nothing to be parallel with.
        let single = idx(&["x.a"]);
        assert_eq!(keyed(&single, doc! { "x": [{ "a": [1, 2] }, { "a": [3] }] }), Some(5));
    }

    #[test]
    fn the_parallel_arrays_pair_is_named_by_the_arrays_later_first() {
        let named = |paths: &[&str], d: Document| {
            let idx = index(paths.iter().map(|p| IndexField::ascending(*p)).collect(), false);
            parallel_arrays(&idx, &d)
                .map(|(a, b)| (last_segment(&a).to_string(), last_segment(&b).to_string()))
        };
        // r01 [c] [x], r06 [b] [a], r13 [b] [a] in the reference's words.
        assert_eq!(
            named(&["x.a", "c"], doc! { "x": [{ "a": 1 }], "c": [1, 2] }),
            Some(("x".into(), "c".into()))
        );
        assert_eq!(
            named(&["x.a", "x.b"], doc! { "x": [{ "a": [1], "b": [2] }] }),
            Some(("a".into(), "b".into()))
        );
    }

    #[test]
    fn every_way_an_index_can_fail_to_key_a_document_is_the_same_outcome() {
        // The guard against a combinatorial number of entries is the way left for a
        // document to fail to key. It used to share the classification with the one
        // value type with no exact key encoding (ADR-005); a `Decimal128` now has one.
        let single = index(vec![IndexField::ascending("a")], false);
        let big: Vec<Bson> = (0..1_000).map(Bson::Int32).collect();
        match document_keys(&single, &doc! { "a": big }).unwrap() {
            DocumentKeys::Unkeyed { reason, cause, multikey } => {
                assert_eq!(cause, UnkeyedCause::TooManyKeys);
                assert_eq!(cause.as_str(), "too_many_keys");
                assert!(reason.contains("more than 1000 entries"), "{reason}");
                assert!(multikey);
            }
            other => panic!("a thousand elements must be unkeyed, got {other:?}"),
        }
        let just_under: Vec<Bson> = (0..998).map(Bson::Int32).collect();
        assert!(
            matches!(
                document_keys(&single, &doc! { "a": just_under }).unwrap(),
                DocumentKeys::Keyed { .. }
            ),
            "998 elements and the whole array are 999 keys, under the cap"
        );
        let decimal = doc! { "a": Bson::Decimal128("1.5".parse().unwrap()) };
        assert!(
            matches!(document_keys(&single, &decimal).unwrap(), DocumentKeys::Keyed { .. }),
            "a Decimal128 has an exact key and is keyed like any number"
        );
        assert!(index_keys(&single, &decimal).is_ok(), "and the strict form keys it");
    }

    /// Every key of a compound index over an array holds the other fields whole. How many there
    /// are, and what they take, is known before any is made: these are 100 GB, and 900 MB.
    #[test]
    fn a_large_field_beside_an_array_is_counted_in_every_key() {
        let compound =
            |unique| index(vec![IndexField::ascending("b"), IndexField::descending("a")], unique);
        let wide = |b: usize, a: i32| doc! { "_id": 1, "b": "x".repeat(b), "a": (0..a).collect::<Vec<i32>>() };
        let many = document_keys(&compound(false), &wide(1 << 20, 100_000)).unwrap();
        assert!(
            matches!(&many, DocumentKeys::Unkeyed { cause: UnkeyedCause::TooManyKeys, .. }),
            "{many:?}"
        );
        // 900 elements and the whole array.
        let over = wide(1 << 20, 900);
        for unique in [false, true] {
            let held = client_document_keys(&compound(unique), &over).unwrap();
            let DocumentKeys::Unkeyed { reason, cause: UnkeyedCause::KeysTooLarge, .. } = held
            else {
                panic!("{unique}: {:?}", matches!(held, DocumentKeys::Keyed { .. }));
            };
            assert!(reason.contains("its 901 entries would take 9"), "{reason}");
            assert!(reason.contains("over the 67108864 one may have"), "{reason}");
        }

        // By the doors a client has: the write, and the index over what is stored already.
        let dir = tempfile::tempdir().unwrap();
        let e = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        for unique in [false, true] {
            let coll = e.create_collection("lab", if unique { "u" } else { "c" }).unwrap();
            let fields = compound(unique).fields;
            e.insert(&coll, over.clone()).unwrap();
            let refused = |got: Result<()>| {
                let why = got.unwrap_err().to_string();
                assert!(why.contains("its 901 entries would take 9"), "{why}");
            };
            refused(e.create_index("lab", &coll.name, fields.clone(), unique, None).map(drop));
            e.delete(&coll, &DocId::Int64(1)).unwrap();
            e.create_index("lab", &coll.name, fields, unique, None).unwrap();
            let coll = e.get_collection("lab", &coll.name).unwrap();
            refused(e.insert(&coll, over.clone()).map(drop));
            // Under the limit it is keyed as it was, and found.
            e.insert(&coll, wide(1 << 10, 900)).unwrap();
            refused(e.replace(&coll, &DocId::Int64(1), over.clone(), false).map(drop));
            e.delete(&coll, &DocId::Int64(1)).unwrap();
        }
    }

    /// What a peer or an earlier release has taken is keyed, whatever its keys take: they are
    /// made again to be removed, and one that is not would stay in the index.
    #[test]
    fn a_document_taken_before_the_limit_is_keyed_as_it_was() {
        let compound = index(vec![IndexField::ascending("b"), IndexField::ascending("a")], false);
        let over = doc! { "b": "x".repeat(1 << 17), "a": (0..600).collect::<Vec<i32>>() };
        let of = |held: DocumentKeys| match held {
            DocumentKeys::Keyed { keys, multikey: true } => keys,
            other => panic!("{:?}", matches!(other, DocumentKeys::Keyed { .. })),
        };
        let keys = of(document_keys(&compound, &over).unwrap());
        assert_eq!(keys.len(), 601);
        assert!(keys.iter().map(Vec::len).sum::<usize>() > MAX_KEY_BYTES_PER_DOCUMENT);
        assert!(matches!(
            client_document_keys(&compound, &over).unwrap(),
            DocumentKeys::Unkeyed { cause: UnkeyedCause::KeysTooLarge, .. }
        ));
    }

    #[test]
    fn a_document_the_filter_decides_against_is_absent_a_decimal_included() {
        // Renamed twice. Before ADR-185 it was
        // `a_document_outside_a_partial_filter_is_not_unkeyed_it_is_absent`;
        // ADR-185 widened it to "absent when the filter's answer can be
        // trusted, held for re-check when it cannot" (a `Decimal128` at a
        // filtered path). ADR-238 gives the comparator a decimal's exact value,
        // so the answer can always be trusted and the first name's rule is the
        // whole truth again: outside the filter means absent.
        let mut idx = index(vec![IndexField::ascending("a"), IndexField::ascending("b")], false);
        idx.partial_filter = Some(doc! { "kind": "keep" });

        // Decided against: nothing is held for it, not even an unkeyed entry,
        // which would make it a candidate for a query it cannot match.
        let outside = doc! { "kind": "drop", "a": [1, 2], "b": [3, 4] };
        assert_eq!(
            document_keys(&idx, &outside).unwrap(),
            DocumentKeys::Keyed { keys: Vec::new(), multikey: false }
        );

        // Selected, and unkeyable for its own reason: still unkeyed.
        let inside = doc! { "kind": "keep", "a": [1, 2], "b": [3, 4] };
        assert!(matches!(document_keys(&idx, &inside).unwrap(), DocumentKeys::Unkeyed { .. }));

        // A decimal at the filtered path is decided by its value, both ways,
        // and against a decimal bound as against a number.
        let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
        for (filter, value, selected) in [
            (doc! { "k": { "$gt": 5 } }, dec("1"), false),
            (doc! { "k": { "$gt": 5 } }, dec("5.000"), false),
            (doc! { "k": { "$gt": 5 } }, dec("5.000000000000000000000000000000001"), true),
            (doc! { "k": { "$gte": 5 } }, dec("5.000"), true),
            (doc! { "k": { "$lt": 3 } }, dec("1"), true),
            (doc! { "k": { "$gte": 3 } }, dec("1"), false),
            (doc! { "k": { "$gt": dec("0.1") } }, Bson::Double(0.1), true),
            (doc! { "k": { "$lte": dec("0.1") } }, Bson::Double(0.1), false),
            (doc! { "k": dec("1.50") }, Bson::Double(1.5), true),
        ] {
            let mut ranked = index(vec![IndexField::ascending("a")], false);
            ranked.partial_filter = Some(filter.clone());
            let d = doc! { "k": value.clone(), "a": 1 };
            let keys = match document_keys(&ranked, &d).unwrap() {
                DocumentKeys::Keyed { keys, .. } => keys,
                other => panic!("{filter} over {d:?}: neither selected nor absent: {other:?}"),
            };
            assert_eq!(!keys.is_empty(), selected, "{filter} over {d:?}");
        }
    }

    #[test]
    fn a_partial_index_holds_exactly_what_the_filter_selects() {
        // The pin for `partial_containment.rs` in kimmy-query, which models
        // membership as `selects(d)` because it cannot reach this function. If
        // `document_keys` ever stops agreeing with it, the differential would
        // be proving a rule the storage layer does not implement -- a test
        // passing about something nobody ships. Through schema 4 the model was
        // `selects(d) || undecidable_path(d).is_some()` (ADR-185); the decimals
        // below are the documents on which the two models differ.
        let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
        for (filter_doc, want) in [
            // 9, the decimal 9.0, the array holding the decimal 6, Infinity.
            (doc! { "k": { "$gt": 5 } }, 4),
            // 1, the decimal 1 and both arrays holding it. The decimal NaN is not
            // held: a NaN is ordered against no number in a comparison (q7s3a0187
            // and q7s3a0222, and the partial indexes of q7s3k0067 to 0070).
            (doc! { "k": { "$lte": dec("1.0") } }, 4),
            // 9 and the decimal 9.0.
            (doc! { "k": dec("9") }, 2),
        ] {
            let mut idx = index(vec![IndexField::ascending("a")], false);
            idx.partial_filter = Some(filter_doc.clone());
            let filter = kimmy_core::PartialFilter::parse(&filter_doc).unwrap();
            let docs = [
                doc! { "k": 9, "a": 1 },
                doc! { "k": 1, "a": 1 },
                doc! { "k": dec("1"), "a": 1 },
                doc! { "k": dec("9.0"), "a": 1 },
                doc! { "k": dec("5"), "a": 1 },
                doc! { "k": [dec("1"), 2], "a": 1 },
                doc! { "k": [dec("1"), dec("6")], "a": 1 },
                doc! { "k": dec("NaN"), "a": 1 },
                doc! { "k": dec("Infinity"), "a": 1 },
                doc! { "a": 1 },
                doc! { "k": "x", "a": 1 },
            ];
            let mut held = 0;
            for d in &docs {
                let actual = !matches!(
                    document_keys(&idx, d).unwrap(),
                    DocumentKeys::Keyed { ref keys, .. } if keys.is_empty()
                );
                assert_eq!(filter.selects(d), actual, "{filter_doc}: membership for {d:?}");
                held += usize::from(actual);
            }
            assert_eq!(held, want, "{filter_doc}: some are held and some are not");
        }
    }

    /// An index build reads its partial filter once, and not for each document: with 200,000 values
    /// in the filter that was minutes, all of it under the writer.
    #[test]
    fn a_build_reads_its_partial_filter_once() {
        let (engine, coll, _dir) = engine();
        for i in 0..50i64 {
            engine.insert(&coll, doc! { "_id": i, "a": [i % 2, 7], "x": i }).unwrap();
        }
        let before = MEMBERSHIPS_READ.with(std::cell::Cell::get);
        let index = engine
            .create_index_with(
                "app",
                "docs",
                vec![IndexField::ascending("x")],
                false,
                Default::default(),
                None,
                None,
                Some(doc! { "a": [1, 7], "gone": null }),
            )
            .unwrap();
        assert_eq!(MEMBERSHIPS_READ.with(std::cell::Cell::get) - before, 1);
        for i in 0..50i64 {
            let key = keyenc::encode(&Bson::Int64(i)).unwrap();
            let held = engine.index_candidates(&coll, index.id, &key, &key).unwrap().len();
            assert_eq!(held, usize::from(i % 2 == 1), "x: {i}");
        }
    }

    #[test]
    fn nested_paths_are_indexed() {
        let idx = index(vec![IndexField::ascending("addr.city")], false);
        let nested = keys(&idx, doc! { "addr": { "city": "berlin" } });
        let flat = keys(&index(vec![IndexField::ascending("c")], false), doc! { "c": "berlin" });
        assert_eq!(nested[0], flat[0], "the value encoding must not depend on the path");
    }

    #[test]
    fn equal_values_across_numeric_types_share_a_key() {
        // An index lookup for 5 must find a document that stored 5.0.
        let idx = index(vec![IndexField::ascending("n")], false);
        assert_eq!(keys(&idx, doc! { "n": 5i32 }), keys(&idx, doc! { "n": 5.0 }));
        assert_eq!(keys(&idx, doc! { "n": 5i64 }), keys(&idx, doc! { "n": 5.0 }));
    }

    // -----------------------------------------------------------------------
    // Lifecycle and maintenance, against a real engine
    // -----------------------------------------------------------------------

    use crate::{CollectionMeta, Engine};

    fn engine() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let e = Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let c = e.create_collection("app", "docs").unwrap();
        (e, c, dir)
    }

    /// Store `doc` the way a write another member accepted reaches this one,
    /// replacing what is stored under its `_id`: a local write is refused when
    /// an index cannot key it (ADR-258), and a replicated one never is
    /// (ADR-139), so this is how a test puts an unkeyable document in.
    fn replicate(engine: &Engine, coll: &CollectionMeta, doc: Document) {
        use std::sync::atomic::{AtomicU64, Ordering};
        static WALL: AtomicU64 = AtomicU64::new(0);
        let id = DocId::try_from_bson(doc.get("_id").expect("a document with an _id")).unwrap();
        let now =
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()
                as u64;
        // ahead of every local stamp, and inside the clock bound (U1 bounds every replicated stamp)
        let wall = now + 100_000 + WALL.fetch_add(1, Ordering::Relaxed);
        let entry = kimmy_core::OplogEntry {
            stamp: Stamp::new(
                kimmy_core::Hlc::new(wall, 0),
                kimmy_core::NodeId::generate(),
                Epoch::ZERO,
            ),
            kind: kimmy_core::OpKind::Replace,
            collection: coll.id,
            doc_id: Some(id),
            body: Some(bson::serialize_to_vec(&doc).unwrap()),
            meta: None,
        };
        assert!(engine.apply_remote(coll, &entry).unwrap());
    }

    /// Build an index the way a definition from a peer builds it: over the
    /// documents already here, whatever they hold, where a local create over
    /// documents it cannot key is refused (ADR-258).
    fn create_replicated(engine: &Engine, fields: Vec<IndexField>, name: &str) {
        let created =
            Stamp::new(kimmy_core::Hlc::new(5, 0), kimmy_core::NodeId::generate(), Epoch::ZERO);
        engine
            .create_index_inner(
                "app",
                "docs",
                fields,
                false,
                Enforcement::Local,
                Some(name.into()),
                None,
                None,
                CreateOrigin::Replicated { created: Some(created), logged: None },
                &|_, _| Ok(false),
            )
            .unwrap();
    }

    /// Every document id currently filed under an index, via a full scan of it.
    fn entries_for(engine: &Engine, coll: &CollectionMeta, index_id: u32) -> Vec<Vec<u8>> {
        scan_range(
            engine,
            crate::WalkScope::Request,
            coll.id,
            index_id,
            &[],
            None,
            Unkeyed::Exclude,
        )
        .unwrap()
    }

    #[test]
    fn creating_an_index_backfills_existing_documents() {
        let (engine, coll, _dir) = engine();
        for i in 1..=3 {
            engine.insert(&coll, doc! { "_id": i, "qty": i * 10 }).unwrap();
        }

        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("qty")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        assert_eq!(entries_for(&engine, &coll, idx.id).len(), 3);
    }

    #[test]
    fn writes_after_creation_maintain_the_index() {
        let (engine, _coll, _dir) = engine();
        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("qty")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        engine.insert(&coll, doc! { "_id": 1, "qty": 5 }).unwrap();
        assert_eq!(entries_for(&engine, &coll, idx.id).len(), 1);

        // A replace must remove the old key, not merely add the new one.
        engine.replace(&coll, &DocId::Int64(1), doc! { "qty": 99 }, false).unwrap();
        assert_eq!(entries_for(&engine, &coll, idx.id).len(), 1, "stale entry left behind");

        // A delete must leave nothing pointing at a document that is gone.
        engine.delete(&coll, &DocId::Int64(1)).unwrap();
        assert!(entries_for(&engine, &coll, idx.id).is_empty());
    }

    #[test]
    fn a_unique_index_rejects_a_duplicate_write() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("email")], true, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        engine.insert(&coll, doc! { "_id": 1, "email": "a@x.com" }).unwrap();
        let err = engine.insert(&coll, doc! { "_id": 2, "email": "a@x.com" });
        assert!(matches!(err, Err(StorageError::Core(CoreError::UniqueViolation { .. }))));

        // The rejected write must leave nothing behind — neither document nor
        // index entry.
        assert!(engine.get(&coll, &DocId::Int64(2)).unwrap().is_none());
        assert_eq!(engine.count(&coll, crate::WalkScope::Request).unwrap(), 1);
    }

    #[test]
    fn a_unique_index_allows_updating_a_document_in_place() {
        // The document's own existing entry must not count as a conflict.
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("email")], true, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        engine.insert(&coll, doc! { "_id": 1, "email": "a@x.com" }).unwrap();
        engine
            .replace(&coll, &DocId::Int64(1), doc! { "email": "a@x.com", "n": 1 }, false)
            .unwrap();
        assert_eq!(engine.get(&coll, &DocId::Int64(1)).unwrap().unwrap().get_i32("n").unwrap(), 1);
    }

    #[test]
    fn a_unique_index_is_refused_when_existing_data_violates_it() {
        // Creating it anyway would advertise a constraint that does not hold.
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1, "email": "a@x.com" }).unwrap();
        engine.insert(&coll, doc! { "_id": 2, "email": "a@x.com" }).unwrap();

        let err =
            engine.create_index("app", "docs", vec![IndexField::ascending("email")], true, None);
        assert!(matches!(err, Err(StorageError::Core(CoreError::UniqueViolation { .. }))));
        // ...and the failed build must leave no index registered.
        assert!(engine.list_indexes("app", "docs").unwrap().is_empty());
    }

    #[test]
    fn dropping_an_index_removes_its_entries_but_not_others() {
        let (engine, _coll, _dir) = engine();
        let a = engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();
        let b = engine
            .create_index("app", "docs", vec![IndexField::ascending("b")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "a": 1, "b": 2 }).unwrap();

        assert!(engine.drop_index("app", "docs", &a.name).unwrap());
        assert!(entries_for(&engine, &coll, a.id).is_empty());
        assert_eq!(entries_for(&engine, &coll, b.id).len(), 1, "the other index must survive");
        assert!(!engine.drop_index("app", "docs", &a.name).unwrap());
    }

    #[test]
    fn a_dropped_index_id_is_never_reissued() {
        // A reused id would inherit any entry the drop failed to remove.
        let (engine, _coll, _dir) = engine();
        let a = engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();
        engine.drop_index("app", "docs", &a.name).unwrap();
        let b = engine
            .create_index("app", "docs", vec![IndexField::ascending("b")], false, None)
            .unwrap();
        assert_ne!(a.id, b.id);
    }

    #[test]
    fn creating_the_same_index_twice_is_idempotent() {
        let (engine, _coll, _dir) = engine();
        let fields = vec![IndexField::ascending("a")];
        let first = engine.create_index("app", "docs", fields.clone(), false, None).unwrap();
        let again = engine.create_index("app", "docs", fields, false, None).unwrap();
        assert_eq!(first.id, again.id);
        assert_eq!(engine.list_indexes("app", "docs").unwrap().len(), 1);
    }

    #[test]
    fn reusing_a_name_for_a_different_definition_is_a_conflict() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, Some("i".into()))
            .unwrap();
        assert!(
            engine
                .create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending("b")],
                    false,
                    Some("i".into())
                )
                .is_err()
        );
    }

    #[test]
    fn a_conflicting_index_says_it_is_an_index_and_names_what_moved() {
        // The message used to borrow `CollectionExists`, which produced a
        // sentence built for a collection wrapped around an index:
        //
        //   collection "app"."docs.i (index already exists with different
        //   fields)" already exists
        //
        // Nothing in it is quite true. The thing that exists is an index, not
        // a collection called that, and the caller is left to guess what to do.
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, Some("i".into()))
            .unwrap();

        let err = engine
            .create_index("app", "docs", vec![IndexField::ascending("b")], false, Some("i".into()))
            .unwrap_err()
            .to_string();

        assert!(err.contains("index \"i\""), "must say an index is what exists: {err}");
        assert!(err.contains("field list"), "must name what differs: {err}");
        assert!(!err.contains("collection \"app\".\"docs.i"), "no collection-shaped name: {err}");
        assert!(err.contains("another name"), "must offer a way out: {err}");
    }

    #[test]
    fn a_conflict_over_the_ttl_does_not_blame_the_fields() {
        // The inaccuracy that mattered most: every conflict reported
        // "different fields", including one where the fields were identical
        // and only the expiry had moved — sending the reader to check the one
        // part of the definition that had not changed.
        let (engine, _coll, _dir) = engine();
        let fields = vec![IndexField::ascending("seen")];
        engine
            .create_index_with(
                "app",
                "docs",
                fields.clone(),
                false,
                Enforcement::Local,
                Some("ttl".into()),
                Some(60),
                None,
            )
            .unwrap();

        let err = engine
            .create_index_with(
                "app",
                "docs",
                fields,
                false,
                Enforcement::Local,
                Some("ttl".into()),
                Some(120),
                None,
            )
            .unwrap_err()
            .to_string();

        assert!(err.contains("expireAfterSeconds"), "must name the TTL: {err}");
        assert!(!err.contains("field list"), "the fields did not change: {err}");
    }

    #[test]
    fn a_conflict_over_several_parts_names_all_of_them() {
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, Some("i".into()))
            .unwrap();

        let err = engine
            .create_index("app", "docs", vec![IndexField::ascending("b")], true, Some("i".into()))
            .unwrap_err()
            .to_string();

        assert!(err.contains("field list"), "{err}");
        assert!(err.contains("unique flag"), "{err}");
    }

    #[test]
    fn indexes_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let id = {
            let e = Engine::open(&path).unwrap();
            let c = e.create_collection("app", "docs").unwrap();
            e.insert(&c, doc! { "_id": 1, "a": 7 }).unwrap();
            e.create_index("app", "docs", vec![IndexField::ascending("a")], false, None).unwrap().id
        };

        let e = Engine::open(&path).unwrap();
        let c = e.get_collection("app", "docs").unwrap();
        assert_eq!(e.list_indexes("app", "docs").unwrap().len(), 1);
        assert_eq!(entries_for(&e, &c, id).len(), 1);
    }

    #[test]
    fn an_empty_field_list_is_rejected() {
        let (engine, _coll, _dir) = engine();
        assert!(engine.create_index("app", "docs", vec![], false, None).is_err());
    }

    #[test]
    fn coordinated_enforcement_is_refused_until_clustering_exists() {
        // Silently downgrading to a weaker guarantee than the caller asked for
        // would be worse than failing.
        let (engine, _coll, _dir) = engine();
        let err = engine.create_index_with(
            "app",
            "docs",
            vec![IndexField::ascending("email")],
            true,
            Enforcement::Coordinated,
            None,
            None,
            None,
        );
        assert!(matches!(err, Err(StorageError::Core(CoreError::Unsupported(_)))));
    }

    #[test]
    fn a_ttl_index_must_be_single_field() {
        // A compound TTL index has no meaning: expiry reads one date and there
        // is no rule for which field that is. Refusing beats reading the first.
        let (engine, _coll, _dir) = engine();
        let err = engine.create_index_with(
            "app",
            "docs",
            vec![IndexField::ascending("a"), IndexField::ascending("b")],
            false,
            Enforcement::Local,
            Some("ttl_ab".into()),
            Some(60),
            None,
        );
        assert!(matches!(err, Err(StorageError::Core(CoreError::InvalidQuery(_)))), "{err:?}");
    }

    #[test]
    fn a_negative_expiry_is_refused() {
        let (engine, _coll, _dir) = engine();
        let err = engine.create_index_with(
            "app",
            "docs",
            vec![IndexField::ascending("seen")],
            false,
            Enforcement::Local,
            Some("ttl_seen".into()),
            Some(-1),
            None,
        );
        assert!(matches!(err, Err(StorageError::Core(CoreError::InvalidQuery(_)))), "{err:?}");
    }

    #[test]
    fn zero_seconds_is_a_valid_policy() {
        // "expire as soon as the date passes" is a real thing to want, and is
        // how Mongo's `expireAfterSeconds: 0` absolute-deadline pattern works.
        let (engine, _coll, _dir) = engine();
        let index = engine
            .create_index_with(
                "app",
                "docs",
                vec![IndexField::ascending("expiresAt")],
                false,
                Enforcement::Local,
                Some("ttl_at".into()),
                Some(0),
                None,
            )
            .unwrap();
        assert!(index.is_ttl(), "zero must not be read as absent");
        assert_eq!(index.ttl_path(), Some("expiresAt"));
    }

    #[test]
    fn recreating_with_a_different_expiry_is_a_conflict_not_a_silent_keep() {
        // Returning the old definition here would leave documents living
        // longer than the caller just asked for, with a 200 saying otherwise.
        let (engine, _coll, _dir) = engine();
        let fields = vec![IndexField::ascending("seen")];
        engine
            .create_index_with(
                "app",
                "docs",
                fields.clone(),
                false,
                Enforcement::Local,
                Some("ttl_seen".into()),
                Some(60),
                None,
            )
            .unwrap();

        // Same policy: idempotent.
        assert!(
            engine
                .create_index_with(
                    "app",
                    "docs",
                    fields.clone(),
                    false,
                    Enforcement::Local,
                    Some("ttl_seen".into()),
                    Some(60),
                    None,
                )
                .is_ok()
        );

        // Different policy: refused.
        let err = engine.create_index_with(
            "app",
            "docs",
            fields,
            false,
            Enforcement::Local,
            Some("ttl_seen".into()),
            Some(30),
            None,
        );
        assert!(err.is_err(), "a changed TTL must not be silently ignored");
    }

    // -----------------------------------------------------------------------
    // Multikey tracking: what licenses a two-sided range
    // -----------------------------------------------------------------------

    fn multikey_of(engine: &Engine, name: &str) -> bool {
        engine
            .get_collection("app", "docs")
            .unwrap()
            .indexes
            .iter()
            .find(|i| i.name == name)
            .unwrap()
            .multikey
    }

    #[test]
    fn an_array_write_marks_the_index_multikey() {
        // The write-path half of the flag: the index exists first, and the
        // array arrives later. Scalar writes must not set it — the flag's
        // whole value is staying false for the scalar-only majority.
        let (engine, _coll, _dir) = engine();
        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        engine.insert(&coll, doc! { "_id": 1, "a": 5 }).unwrap();
        assert!(!multikey_of(&engine, &idx.name), "a scalar write must not set the flag");

        engine.insert(&coll, doc! { "_id": 2, "a": [1, 2] }).unwrap();
        assert!(multikey_of(&engine, &idx.name), "an array write must set it");

        // One-way: deleting the only array document does not clear it, because
        // nothing proves no other document holds one without a full scan.
        engine.delete(&coll, &DocId::Int64(2)).unwrap();
        assert!(multikey_of(&engine, &idx.name), "the flag never clears");
    }

    #[test]
    fn backfill_marks_an_index_multikey_when_arrays_already_exist() {
        // The other half: the documents exist first. The backfill is the
        // flag's only chance to see them.
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1, "a": [1, 2] }).unwrap();
        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();
        assert!(idx.multikey, "the backfill saw an array");
        assert!(multikey_of(&engine, &idx.name), "and the stored definition agrees");
    }

    #[test]
    fn a_path_fanning_out_through_an_array_is_multikey() {
        // `a.b` over `{a: [{b: 1}, {b: 2}]}` contributes two keys without any
        // indexed value being an array itself. Same hazard, same flag.
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1, "a": [ { "b": 1 }, { "b": 2 } ] }).unwrap();
        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("a.b")], false, None)
            .unwrap();
        assert!(idx.multikey, "path fan-out is multikey even with no array value");
    }

    #[test]
    fn the_multikey_flag_survives_a_restart() {
        // It is part of the persisted definition, not a runtime observation —
        // a restart that forgot it would resume intersecting ranges over an
        // index that holds an array's keys.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        {
            let e = Engine::open(&path).unwrap();
            e.create_collection("app", "docs").unwrap();
            e.create_index("app", "docs", vec![IndexField::ascending("a")], false, None).unwrap();
            // Re-fetched so the write sees the index; a stale handle would
            // maintain nothing.
            let c = e.get_collection("app", "docs").unwrap();
            e.insert(&c, doc! { "_id": 1, "a": [1, 2] }).unwrap();
        }
        let e = Engine::open(&path).unwrap();
        assert!(multikey_of(&e, "a_1"));
    }

    #[test]
    fn a_replicated_array_write_marks_the_index_multikey() {
        // The flag is a node-local observation, so the node applying a peer's
        // write must make it too — its own planner answers queries over the
        // merged data.
        let a_dir = tempfile::tempdir().unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
        for engine in [&a, &b] {
            engine.create_collection("app", "docs").unwrap();
            engine
                .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
                .unwrap();
        }

        let coll = a.get_collection("app", "docs").unwrap();
        a.insert(&coll, doc! { "_id": 1, "a": [1, 2] }).unwrap();
        let entries = a
            .entries_for_peer(kimmy_core::Hlc::ZERO, 100, crate::WalkScope::Background)
            .unwrap()
            .entries;
        b.apply_batch(&entries).unwrap();

        assert!(multikey_of(&b, "a_1"), "the applying node must observe what it applied");
    }

    #[test]
    fn a_two_sided_range_stays_correct_when_arrays_arrive_after_the_index() {
        // The order the backfill cannot cover: the index watches the arrays
        // arrive through the write path. If the flag failed to flip, the
        // planner would intersect both bounds over an index where different
        // elements satisfy each one, and _id 1 would silently vanish from the
        // result.
        let (engine, _coll, _dir) = engine();
        engine.create_index("app", "docs", vec![IndexField::ascending("a")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! { "_id": 1i64, "a": [2, 0] }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64, "a": 1 }).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        for query in
            [doc! { "a": { "$gte": 1, "$lte": 1 } }, doc! { "a": { "$gte": 0, "$lte": 2 } }]
        {
            let scan = by_scan(&engine, &coll, &query);
            let indexed = by_index(&engine, &coll, &query).expect("the index should apply");
            assert_eq!(indexed, scan, "index lost documents for {query:?}");
        }
    }

    #[test]
    fn a_dollar_in_reads_only_its_probes() {
        // The selectivity `$in` planning buys: twenty documents, two listed
        // values, two candidates — where the collection scan it used to fall
        // back to reads all twenty.
        let (engine, coll, _dir) = engine();
        for i in 0..20 {
            engine.insert(&coll, doc! { "_id": i as i64, "n": i }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        let filter = kimmy_query::filter::parse(&doc! { "n": { "$in": [3, 17] } }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes).expect("$in should plan");
        assert_eq!(plan.ranges.len(), 2);

        let mut candidates = std::collections::BTreeSet::new();
        for (lower, upper) in plan.ranges.iter() {
            candidates
                .extend(engine.index_candidates(&coll, plan.index_id, &lower, &upper).unwrap());
        }
        assert_eq!(candidates.len(), 2, "two probes, two candidates, eighteen never touched");
    }

    #[test]
    fn a_two_sided_range_on_a_scalar_only_index_reads_only_the_range() {
        // The selectivity the flag buys back — and the proof the register's
        // one red drift is closed. Twenty scalar documents, a range covering
        // five: the scan must touch five candidates, not everything from the
        // lower bound up.
        let (engine, coll, _dir) = engine();
        for i in 0..20 {
            engine.insert(&coll, doc! { "_id": i as i64, "n": i }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        let filter = kimmy_query::filter::parse(&doc! { "n": { "$gte": 5, "$lte": 9 } }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes).expect("index applies");
        assert!(plan.both_bounds, "a scalar-only index must use both bounds");

        let candidates = engine
            .index_candidates_unless_multikey(
                &coll,
                plan.index_id,
                &plan.ranges.at(0).0,
                &plan.ranges.at(0).1,
            )
            .unwrap()
            .expect("the index is not multikey");
        assert_eq!(candidates.len(), 5, "the scan must stop at the upper bound");
    }

    #[test]
    fn a_write_through_a_stale_handle_still_maintains_a_new_index() {
        // Found while writing this branch's tests: `maintain` used to take the
        // caller's index list on trust, so a write through a `CollectionMeta`
        // fetched before an index existed skipped that index entirely — no
        // entries, no unique check, no multikey observation. The definitions
        // are now re-read inside the write's own transaction.
        let (engine, stale, _dir) = engine();
        let idx = engine
            .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();

        // `stale` predates the index and lists none.
        assert!(stale.indexes.is_empty(), "the handle must be stale for this to prove anything");
        engine.insert(&stale, doc! { "_id": 1, "a": [1, 2] }).unwrap();

        let fresh = engine.get_collection("app", "docs").unwrap();
        assert_eq!(
            entries_for(&engine, &fresh, idx.id).len(),
            1,
            "the write must reach the index it could not see"
        );
        assert!(multikey_of(&engine, &idx.name), "and its array must be observed");
    }

    #[test]
    fn a_unique_constraint_holds_against_a_stale_handle() {
        // The sharper edge of the same hazard: a duplicate slipping through a
        // handle that predates the unique index.
        let (engine, stale, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("email")], true, None)
            .unwrap();

        engine.insert(&stale, doc! { "_id": 1, "email": "a@x.com" }).unwrap();
        let err = engine.insert(&stale, doc! { "_id": 2, "email": "a@x.com" });
        assert!(
            matches!(err, Err(StorageError::Core(CoreError::UniqueViolation { .. }))),
            "a stale handle must not bypass the constraint: {err:?}"
        );
    }

    #[test]
    fn a_checked_scan_refuses_an_index_that_went_multikey() {
        // The race this exists for: a plan built while the flag was false, and
        // a write that flipped it before the scan. The scan must say
        // "re-plan", never return candidates a too-narrow range selected.
        let (engine, _coll, _dir) = engine();
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let stale = engine.get_collection("app", "docs").unwrap();

        let filter = kimmy_query::filter::parse(&doc! { "n": { "$gte": 1, "$lte": 5 } }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &stale.indexes).expect("index applies");
        assert!(plan.both_bounds);

        // The flip happens after the plan was built — exactly the window.
        engine.insert(&stale, doc! { "_id": 1i64, "n": [9, 0] }).unwrap();

        let checked = engine
            .index_candidates_unless_multikey(
                &stale,
                plan.index_id,
                &plan.ranges.at(0).0,
                &plan.ranges.at(0).1,
            )
            .unwrap();
        assert_eq!(checked, None, "a flipped flag must force a re-plan, not a narrow scan");
    }

    // -----------------------------------------------------------------------
    // Streaming candidates — bounded by what the caller takes, not the range
    // -----------------------------------------------------------------------

    /// The plan `exec` would run for a filter, with the planner's own flags.
    fn plan_for(coll: &CollectionMeta, query: &Document) -> kimmy_query::plan::IndexPlan {
        let filter = kimmy_query::filter::parse(query).unwrap();
        kimmy_query::plan::choose(&filter, &coll.indexes).expect("the index should apply")
    }

    /// Walk a plan in the given order, taking every candidate until `stop`
    /// says otherwise; the ids in arrival order, plus what the scan did.
    fn walk(
        engine: &Engine,
        coll: &CollectionMeta,
        plan: &kimmy_query::plan::IndexPlan,
        order: CandidateOrder<'_>,
        mut accept: impl FnMut(i64) -> bool,
        stop_after: usize,
    ) -> (Vec<i64>, IndexScanOutcome) {
        let scan = IndexScan {
            index_id: plan.index_id,
            ranges: &plan.ranges,
            both_bounds: plan.both_bounds,
            exact: plan.exact,
        };
        let mut ids = Vec::new();
        let outcome = engine
            .visit_index_candidates(coll, &scan, order, crate::WalkScope::Request, |_, _, doc| {
                let id = doc.get_i64("_id").unwrap();
                if accept(id) {
                    ids.push(id);
                }
                Ok(ids.len() < stop_after)
            })
            .unwrap()
            .expect("the scan should not be refused");
        (ids, outcome)
    }

    #[test]
    fn repro_an_unkeyed_document_is_visited_twice() {
        // REPRO: expected to fail today. An index on `name` with a partial
        // filter on `k`, and one document the filter selects that the index
        // cannot key, so it is in the unkeyed run. A one-sided range with an
        // open low end starts at the empty key -- which *is* the unkeyed run --
        // so the walk visits it once for the prepended range and again for the
        // real one. (Through schema 4 the document was a `Decimal128` at `k`,
        // which the filter could not decide; ADR-238 decides it, so the run is
        // now reached the ordinary way, by more keys than an index takes.)
        let (engine, _, _dir) = engine();
        engine
            .create_index_with(
                "app",
                "docs",
                vec![IndexField::ascending("name")],
                false,
                Default::default(),
                Some("name_1".into()),
                None,
                Some(doc! { "k": { "$gt": 5 } }),
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let names: Vec<Bson> =
            (0..MAX_KEYS_PER_DOCUMENT).map(|i| Bson::String(format!("a{i:04}"))).collect();
        replicate(&engine, &coll, doc! { "_id": 1i64, "k": 7, "name": names });
        let coll = engine.get_collection("app", "docs").unwrap();
        let index = coll.index("name_1").unwrap();
        assert_eq!(engine.unkeyed_count(&coll, index.id).unwrap(), 1, "it is in the unkeyed run");

        // `{name: {$lt: "z"}, k: 7}`: `k: 7` is what makes the planner choose
        // this index (`Eq(7)` implies `Gt(5)`), and `name < "z"` is the one-sided
        // range whose open low end starts at the unkeyed run.
        let filter = kimmy_query::filter::parse(&doc! { "name": { "$lt": "z" }, "k": 7 }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes).expect("the index is used");
        let (ids, _) = walk(&engine, &coll, &plan, CandidateOrder::Any, |_| true, usize::MAX);
        assert_eq!(ids, vec![1i64], "the document is a candidate once, not twice: {ids:?}");
    }

    #[test]
    fn an_exact_probe_stopped_after_one_reads_one_entry() {
        // The shape that used to cost the most for the least: an unselective
        // equality with `limit: 1` gathered every candidate key under the
        // value, sorted them, and read the first. Now the first entry is the
        // first document and the read stops there.
        let (engine, coll, _dir) = engine();
        for i in 0..200i64 {
            engine.insert(&coll, doc! { "_id": i, "k": 1 }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::ascending("k")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let plan = plan_for(&coll, &doc! { "k": 1 });
        assert!(plan.exact);

        let by_id = CandidateOrder::ById { after: None, want: Some(1) };
        let (ids, outcome) = walk(&engine, &coll, &plan, by_id, |_| true, 1);
        assert_eq!(ids, vec![0], "the least _id, not an arbitrary one");
        assert_eq!(outcome.entries, 1, "one wanted, one read");
        assert_eq!(outcome.passes, 1);

        // Resuming is a seek, not a skip: the entries before the bound are
        // never read.
        let bound = doc_key_for(&DocId::Int64(150)).unwrap();
        let resumed = CandidateOrder::ById { after: Some(&bound), want: Some(2) };
        let (ids, outcome) = walk(&engine, &coll, &plan, resumed, |_| true, 2);
        assert_eq!(ids, vec![151, 152]);
        assert_eq!(outcome.entries, 2);

        // Taking everything reads everything, once.
        let all = CandidateOrder::ById { after: None, want: None };
        let (ids, outcome) = walk(&engine, &coll, &plan, all, |_| true, usize::MAX);
        assert_eq!(ids, (0..200).collect::<Vec<_>>());
        assert_eq!(outcome.entries, 200);
    }

    /// A hold that counts what it is given and refuses past `room` keys.
    struct StubHold {
        room: usize,
        held: std::cell::Cell<usize>,
        peak: std::cell::Cell<usize>,
        takes: std::cell::Cell<usize>,
        give_alls: std::cell::Cell<usize>,
    }

    impl StubHold {
        fn with_room(room: usize) -> Self {
            StubHold {
                room,
                held: Default::default(),
                peak: Default::default(),
                takes: Default::default(),
                give_alls: Default::default(),
            }
        }
    }

    impl crate::KeyHold for StubHold {
        fn take(&self, _len: usize) -> kimmy_core::Result<()> {
            self.takes.set(self.takes.get() + 1);
            self.held.set(self.held.get() + 1);
            self.peak.set(self.peak.get().max(self.held.get()));
            if self.held.get() > self.room {
                return Err(CoreError::Limit("the stub is full".into()));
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

    /// An inexact range (`n >= 0` under an index on `n`, delivered in `_id` order) over 200
    /// documents, walked with the keys charged to `hold`: the ids taken until `stop_after`,
    /// and the outcome, or the error.
    fn walk_held(
        order: CandidateOrder<'_>,
        hold: &StubHold,
        stop_after: usize,
        fail_at: Option<usize>,
    ) -> Result<(Vec<i64>, IndexScanOutcome)> {
        walk_held_under(order, hold, stop_after, fail_at, false)
    }

    /// [`walk_held`], with the request's deadline already passed when the scan starts if
    /// `expired` (and not while the documents are written).
    fn walk_held_under(
        order: CandidateOrder<'_>,
        hold: &StubHold,
        stop_after: usize,
        fail_at: Option<usize>,
        expired: bool,
    ) -> Result<(Vec<i64>, IndexScanOutcome)> {
        let (engine, coll, _dir) = engine();
        for i in 0..200i64 {
            engine.insert(&coll, doc! { "_id": i, "n": i }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let plan = plan_for(&coll, &doc! { "n": { "$gte": 0 } });
        assert!(!plan.exact, "a range is delivered in `_id` order by collecting its keys");
        let scan = IndexScan {
            index_id: plan.index_id,
            ranges: &plan.ranges,
            both_bounds: plan.both_bounds,
            exact: plan.exact,
        };
        let mut ids = Vec::new();
        let _expired =
            expired.then(|| kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO)));
        let outcome = engine.visit_index_candidates_held(
            &coll,
            &scan,
            order,
            crate::WalkScope::Request,
            Some(hold),
            |_, _, doc| {
                ids.push(doc.get_i64("_id").unwrap());
                if fail_at == Some(ids.len()) {
                    return Err(StorageError::Core(CoreError::Limit("the visitor failed".into())));
                }
                Ok(ids.len() < stop_after)
            },
        )?;
        Ok((ids, outcome.expect("the scan should not be refused")))
    }

    #[test]
    fn the_keys_of_an_inexact_range_are_charged_as_they_are_collected_and_given_back() {
        // No `want`: every key of the range is collected before the first document, so every
        // key is taken, 200 held at the peak, and all are given back when the pass is done.
        let hold = StubHold::with_room(usize::MAX);
        let (ids, outcome) =
            walk_held(CandidateOrder::ById { after: None, want: None }, &hold, usize::MAX, None)
                .unwrap();
        assert_eq!(ids, (0..200).collect::<Vec<_>>(), "the whole range, in `_id` order");
        assert_eq!((hold.takes.get(), hold.peak.get(), hold.held.get()), (200, 200, 0));
        assert_eq!(outcome.passes, 1);
        assert!(hold.give_alls.get() >= 1);
    }

    #[test]
    fn a_range_too_large_for_the_hold_is_refused_and_the_keys_are_given_back() {
        let hold = StubHold::with_room(50);
        let refused =
            walk_held(CandidateOrder::ById { after: None, want: None }, &hold, usize::MAX, None);
        assert!(
            matches!(&refused, Err(StorageError::Core(CoreError::Limit(m))) if m == "the stub is full"),
            "{:?}",
            refused.as_ref().map(|_| ())
        );
        // Refused at the key that passes the room, with no document offered, and nothing held.
        assert_eq!((hold.takes.get(), hold.held.get()), (51, 0));
        // A visitor that fails after the keys are collected gives them back too.
        let hold = StubHold::with_room(usize::MAX);
        let failed =
            walk_held(CandidateOrder::ById { after: None, want: None }, &hold, usize::MAX, Some(3));
        assert!(
            matches!(&failed, Err(StorageError::Core(CoreError::Limit(m))) if m == "the visitor failed")
        );
        assert_eq!(hold.held.get(), 0);
    }

    #[test]
    fn collecting_the_keys_of_a_range_stops_at_a_passed_deadline_and_gives_them_back() {
        // The walk of the entries looks at the deadline for each entry it reads, collecting
        // included: a passed deadline ends it with the deadline's error before one key is
        // held and before the first document is offered, and the hold is empty.
        let hold = StubHold::with_room(usize::MAX);
        let ended = walk_held_under(
            CandidateOrder::ById { after: None, want: None },
            &hold,
            usize::MAX,
            None,
            true,
        );
        assert!(
            matches!(&ended, Err(StorageError::Core(CoreError::DeadlineExceeded))),
            "{:?}",
            ended.as_ref().map(|_| ())
        );
        assert_eq!((hold.takes.get(), hold.held.get()), (0, 0));
    }

    #[test]
    fn a_want_bounds_the_keys_held_and_never_truncates_the_range() {
        // A pure `$skip` and `$limit` head wants `skip + limit` (here 3): the range is read
        // whole to find the three smallest keys and only those are held, and the walk stops
        // when the visitor does.
        let hold = StubHold::with_room(usize::MAX);
        let (ids, outcome) =
            walk_held(CandidateOrder::ById { after: None, want: Some(3) }, &hold, 3, None).unwrap();
        assert_eq!(ids, vec![0, 1, 2]);
        assert_eq!(outcome.entries, 200, "a range in `_id` order is read whole");
        assert_eq!(outcome.passes, 1);
        assert!(hold.peak.get() <= 4, "three held and the one that replaces the largest");
        assert_eq!(hold.held.get(), 0);
        // A `want` is a size and not a limit: a visitor that goes on past it gets the rest
        // of the range, in passes that double, with the keys held a pass at a time.
        let hold = StubHold::with_room(usize::MAX);
        let (ids, outcome) =
            walk_held(CandidateOrder::ById { after: None, want: Some(3) }, &hold, usize::MAX, None)
                .unwrap();
        assert_eq!(ids, (0..200).collect::<Vec<_>>(), "never cut at the want");
        assert!(outcome.passes > 1);
        assert!(hold.peak.get() < 200, "the keys of one pass, not the range: {}", hold.peak.get());
        assert_eq!(hold.held.get(), 0);
    }

    #[test]
    fn a_union_of_probes_names_each_document_once_in_id_order() {
        // An array holding two of the listed values files the document under
        // two probes. The merge must surface it once, and in `_id` order
        // across the probes — the order a cursor resumes in.
        let (engine, coll, _dir) = engine();
        for (id, tags) in [
            (1i64, vec!["a", "b"]),
            (2, vec!["b"]),
            (3, vec!["a"]),
            (4, vec!["c"]),
            (5, vec!["b", "a"]),
            (6, vec!["a", "c"]),
        ] {
            engine.insert(&coll, doc! { "_id": id, "tags": tags }).unwrap();
        }
        engine
            .create_index("app", "docs", vec![IndexField::ascending("tags")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let plan = plan_for(&coll, &doc! { "tags": { "$in": ["b", "a"] } });
        assert_eq!(plan.ranges.len(), 2);
        assert!(plan.exact);

        let by_id = CandidateOrder::ById { after: None, want: None };
        let (ids, _) = walk(&engine, &coll, &plan, by_id, |_| true, usize::MAX);
        assert_eq!(ids, vec![1, 2, 3, 5, 6], "once each, ascending, across both probes");

        // Index order has no order to promise, but it must still name each
        // document once — here by recomputing its keys rather than by
        // remembering every document seen.
        let (mut any, _) = walk(&engine, &coll, &plan, CandidateOrder::Any, |_| true, usize::MAX);
        any.sort_unstable();
        assert_eq!(any, vec![1, 2, 3, 5, 6]);

        // A page resumed from the middle picks up exactly where it stopped.
        let bound = doc_key_for(&DocId::Int64(2)).unwrap();
        let resumed = CandidateOrder::ById { after: Some(&bound), want: Some(2) };
        let (ids, _) = walk(&engine, &coll, &plan, resumed, |_| true, 2);
        assert_eq!(ids, vec![3, 5]);
    }

    #[test]
    fn an_inexact_range_arrives_in_id_order_and_holds_only_the_window() {
        // Entries under a range of keys are in key order, so their document
        // keys interleave: `_id` order has to be recovered. The old scan
        // sorted the whole range; this keeps the `want` smallest per pass.
        let (engine, coll, _dir) = engine();
        for i in 0..60i64 {
            // Chosen so the index order is nothing like the `_id` order.
            engine.insert(&coll, doc! { "_id": i, "n": (i * 37) % 60 }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let query = doc! { "n": { "$gte": 20 } };
        let plan = plan_for(&coll, &query);
        assert!(!plan.exact);
        let expected = by_scan(&engine, &coll, &query);
        assert_eq!(expected.len(), 40);

        // Everything wanted, in order, in one pass.
        let all = CandidateOrder::ById { after: None, want: None };
        let (ids, outcome) = walk(&engine, &coll, &plan, all, |_| true, usize::MAX);
        assert_eq!(ids, expected);
        assert_eq!(outcome.passes, 1);
        assert_eq!(outcome.entries, 40, "one pass reads the range once");

        // Three wanted: the three least, in one pass — the range is read but
        // only three keys are ever held.
        let three = CandidateOrder::ById { after: None, want: Some(3) };
        let (ids, outcome) = walk(&engine, &coll, &plan, three, |_| true, 3);
        assert_eq!(ids, expected[..3]);
        assert_eq!(outcome.passes, 1);

        // A recheck that rejects most of what the first pass offers: the
        // scan goes back for more, doubling, and the order still holds.
        let picky = CandidateOrder::ById { after: None, want: Some(2) };
        let (ids, outcome) = walk(&engine, &coll, &plan, picky, |id| id % 10 == 0, usize::MAX);
        let wanted: Vec<i64> = expected.iter().copied().filter(|id| id % 10 == 0).collect();
        assert_eq!(ids, wanted);
        assert!(outcome.passes > 1, "the first pass of two cannot have satisfied {wanted:?}");

        // Resuming after a key delivers strictly what follows it.
        let bound = doc_key_for(&DocId::Int64(expected[10])).unwrap();
        let resumed = CandidateOrder::ById { after: Some(&bound), want: Some(5) };
        let (ids, _) = walk(&engine, &coll, &plan, resumed, |_| true, 5);
        assert_eq!(ids, expected[11..16]);
    }

    #[test]
    fn a_multikey_range_in_index_order_names_each_document_once() {
        // A range covering two of one document's array values meets the
        // document at both. Index order carries no dedup set; the document
        // is taken at the first of its keys the range covers and skipped at
        // the rest.
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1i64, "n": [3, 7, 9] }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64, "n": 5 }).unwrap();
        engine.insert(&coll, doc! { "_id": 3i64, "n": [1, 8] }).unwrap();
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        assert!(coll.indexes[0].multikey);

        let query = doc! { "n": { "$gte": 4 } };
        let plan = plan_for(&coll, &query);
        let (mut any, outcome) =
            walk(&engine, &coll, &plan, CandidateOrder::Any, |_| true, usize::MAX);
        any.sort_unstable();
        assert_eq!(any, vec![1, 2, 3]);
        // Each element is an entry, and so is the whole array — which, being an
        // array, sorts above every number and so falls inside an open-topped
        // range too. Six entries name three documents.
        assert_eq!(outcome.entries, 6, "7, 9, [3,7,9] for _id 1; 5 for _id 2; 8, [1,8] for _id 3");

        // And the ordered delivery agrees, with the range's keys interleaved.
        let by_id = CandidateOrder::ById { after: None, want: None };
        let (ids, _) = walk(&engine, &coll, &plan, by_id, |_| true, usize::MAX);
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn a_streamed_scan_refuses_an_index_that_went_multikey() {
        // The same rule the candidate list follows, on the path `find` now
        // takes: a both-bounds plan is refused — before the visitor sees
        // anything — once the index is multikey in the scanning snapshot.
        let (engine, _coll, _dir) = engine();
        engine.create_index("app", "docs", vec![IndexField::ascending("n")], false, None).unwrap();
        let stale = engine.get_collection("app", "docs").unwrap();
        let plan = plan_for(&stale, &doc! { "n": { "$gte": 1, "$lte": 5 } });
        assert!(plan.both_bounds);

        engine.insert(&stale, doc! { "_id": 1i64, "n": [9, 0] }).unwrap();

        let scan = IndexScan {
            index_id: plan.index_id,
            ranges: &plan.ranges,
            both_bounds: true,
            exact: plan.exact,
        };
        let mut visited = 0;
        let refused = engine
            .visit_index_candidates(
                &stale,
                &scan,
                CandidateOrder::Any,
                crate::WalkScope::Request,
                |_, _, _| {
                    visited += 1;
                    Ok(true)
                },
            )
            .unwrap();
        assert_eq!(refused, None, "a flipped flag must force a re-plan");
        assert_eq!(visited, 0, "and nothing may have been handed out first");
    }

    // -----------------------------------------------------------------------
    // The invariant the whole feature rests on
    // -----------------------------------------------------------------------

    /// Documents matching a filter, found by a full collection scan.
    fn by_scan(engine: &Engine, coll: &CollectionMeta, query: &Document) -> Vec<i64> {
        let filter = kimmy_query::filter::parse(query).unwrap();
        let mut ids = Vec::new();
        engine
            .for_each_doc(coll, crate::WalkScope::Request, |id, doc| {
                if kimmy_query::filter::matches(&filter, &doc).unwrap()
                    && let DocId::Int64(n) = id
                {
                    ids.push(n);
                }
                Ok(true)
            })
            .unwrap();
        ids.sort_unstable();
        ids
    }

    /// The same, found through whichever index the planner chooses.
    ///
    /// Returns `None` when no index applies, so the caller can tell "the index
    /// path agreed" from "the index path never ran".
    fn by_index(engine: &Engine, coll: &CollectionMeta, query: &Document) -> Option<Vec<i64>> {
        let filter = kimmy_query::filter::parse(query).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes)?;

        // The union over the plan's ranges, exactly as `exec` performs it —
        // one range for a plain plan, several for a `$in`.
        let mut candidates = std::collections::BTreeSet::new();
        for (lower, upper) in plan.ranges.iter() {
            candidates
                .extend(engine.index_candidates(coll, plan.index_id, &lower, &upper).unwrap());
        }

        let mut ids = Vec::new();
        for key in candidates {
            // The recheck. An index narrows; only the filter decides.
            if let Some(doc) = engine.get_by_encoded_key(coll, &key).unwrap()
                && kimmy_query::filter::matches(&filter, &doc).unwrap()
                && let Ok(DocId::Int64(n)) = DocId::try_from_bson(doc.get("_id").unwrap())
            {
                ids.push(n);
            }
        }
        ids.sort_unstable();
        ids.dedup();
        Some(ids)
    }

    /// A dataset chosen to exercise the cases an index most easily gets wrong:
    /// missing fields, nulls, arrays, mixed numeric types, and duplicates.
    fn seeded() -> (Engine, CollectionMeta, tempfile::TempDir) {
        let (engine, coll, dir) = engine();
        let docs = vec![
            doc! { "_id": 1i64, "a": 1, "n": 10, "tags": ["x", "y"] },
            doc! { "_id": 2i64, "a": 1, "n": 20, "tags": ["y"] },
            doc! { "_id": 3i64, "a": 2, "n": 10, "tags": [] },
            doc! { "_id": 4i64, "a": 2, "n": 30 },
            doc! { "_id": 5i64, "a": Bson::Null, "n": 10 },
            doc! { "_id": 6i64, "n": 40, "tags": "x" },
            doc! { "_id": 7i64, "a": 1.0, "n": 10.0 },
            doc! { "_id": 8i64, "a": 1, "n": 20, "tags": ["x", "x"] },
        ];
        for d in docs {
            engine.insert(&coll, d).unwrap();
        }
        (engine, coll, dir)
    }

    #[test]
    fn index_backed_results_are_identical_to_a_full_scan() {
        let (engine, _coll, _dir) = seeded();

        // Build several indexes over the same data so the planner has choices.
        for fields in [
            vec![IndexField::ascending("a")],
            vec![IndexField::ascending("n")],
            vec![IndexField::ascending("a"), IndexField::ascending("n")],
            vec![IndexField::ascending("tags")],
            vec![IndexField::descending("n")],
        ] {
            engine.create_index("app", "docs", fields, false, None).unwrap();
        }
        let coll = engine.get_collection("app", "docs").unwrap();

        let queries = vec![
            doc! { "a": 1 },
            doc! { "a": 1.0 },
            doc! { "a": 2 },
            doc! { "a": Bson::Null },
            doc! { "a": 999 },
            doc! { "n": { "$gt": 15 } },
            doc! { "n": { "$gte": 10, "$lt": 30 } },
            doc! { "n": { "$lte": 10 } },
            doc! { "a": 1, "n": 20 },
            doc! { "a": 1, "n": { "$gt": 15 } },
            doc! { "a": 2, "n": { "$lt": 100 } },
            doc! { "tags": "x" },
            doc! { "tags": "y" },
            doc! { "tags": ["x", "y"] },
            doc! { "a": 1, "$or": [ { "n": 10 }, { "n": 20 } ] },
            doc! { "a": 1, "n": { "$ne": 20 } },
            doc! { "a": 1, "tags": "x" },
            // $in: unions of point probes, over scalars, over a multikey
            // index (a document whose array holds two listed values must
            // appear once), with duplicate spellings, and after a prefix.
            doc! { "a": { "$in": [1, 2] } },
            doc! { "a": { "$in": [1, 1.0] } },
            doc! { "a": { "$in": [999] } },
            doc! { "a": { "$in": [] } },
            doc! { "tags": { "$in": ["x", "y"] } },
            doc! { "n": { "$in": [10, 40] } },
            doc! { "a": 1, "n": { "$in": [10, 20] } },
        ];

        let mut exercised = 0;
        for query in &queries {
            let scan = by_scan(&engine, &coll, query);
            if let Some(indexed) = by_index(&engine, &coll, query) {
                assert_eq!(
                    indexed, scan,
                    "index and scan disagree for {query:?} — the index path is wrong"
                );
                exercised += 1;
            }
        }
        assert!(
            exercised >= 18,
            "only {exercised} queries used an index; test is not proving much"
        );
    }

    /// A descending index must give the same answers as a scan.
    ///
    /// It is the *only* index here, so the planner cannot quietly sidestep it
    /// by preferring an ascending one — which is exactly what hid a planner
    /// bug from the broader test above until mutation testing found it.
    #[test]
    fn a_descending_index_agrees_with_a_scan_including_two_sided_ranges() {
        let (engine, _coll, _dir) = seeded();
        engine.create_index("app", "docs", vec![IndexField::descending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        for query in [
            doc! { "n": 10 },
            doc! { "n": { "$gt": 15 } },
            doc! { "n": { "$lte": 10 } },
            // Two-sided: a bound encoded in the wrong direction makes this
            // range empty rather than merely wide.
            doc! { "n": { "$gte": 10, "$lte": 30 } },
            doc! { "n": { "$gt": 10, "$lt": 40 } },
        ] {
            let scan = by_scan(&engine, &coll, &query);
            assert!(!scan.is_empty(), "{query:?} should match something, or it proves nothing");
            // `expect` rather than `if let`: descending ranges are planned
            // now, so a missing plan is a regression, not a skip. This test
            // once passed vacuously for exactly that reason.
            let indexed =
                by_index(&engine, &coll, &query).expect("the descending index should be used");
            assert_eq!(indexed, scan, "descending index disagreed for {query:?}");
        }
    }

    #[test]
    fn a_two_sided_range_on_a_descending_scalar_index_reads_only_the_range() {
        // The same selectivity proof as the ascending one: twenty scalars, a
        // range covering five, five candidates. A swap done backwards shows
        // up here as zero candidates — an empty range, silently wrong — and
        // the equivalence tests above would catch the lost documents.
        let (engine, coll, _dir) = engine();
        for i in 0..20 {
            engine.insert(&coll, doc! { "_id": i as i64, "n": i }).unwrap();
        }
        engine.create_index("app", "docs", vec![IndexField::descending("n")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        let filter = kimmy_query::filter::parse(&doc! { "n": { "$gte": 5, "$lte": 9 } }).unwrap();
        let plan = kimmy_query::plan::choose(&filter, &coll.indexes).expect("index applies");
        assert!(plan.both_bounds);

        let candidates = engine
            .index_candidates_unless_multikey(
                &coll,
                plan.index_id,
                &plan.ranges.at(0).0,
                &plan.ranges.at(0).1,
            )
            .unwrap()
            .expect("not multikey");
        assert_eq!(candidates.len(), 5, "the scan must stop at both ends of the range");
    }

    #[test]
    fn a_descending_range_after_an_equality_prefix_agrees_with_a_scan() {
        // The compound shape the old fallback dropped entirely. The prefix is
        // ascending, the range field descending, and the range must narrow
        // within the prefix rather than fall back to scanning all of a == 1.
        let (engine, coll, _dir) = engine();
        for i in 0..10 {
            engine.insert(&coll, doc! { "_id": i as i64, "a": i % 2, "n": i }).unwrap();
        }
        engine
            .create_index(
                "app",
                "docs",
                vec![IndexField::ascending("a"), IndexField::descending("n")],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        for query in [
            doc! { "a": 1, "n": { "$gt": 2 } },
            doc! { "a": 0, "n": { "$gte": 2, "$lte": 6 } },
            doc! { "a": 1, "n": { "$lt": 7 } },
        ] {
            let scan = by_scan(&engine, &coll, &query);
            assert!(!scan.is_empty(), "{query:?} should match something");
            let indexed = by_index(&engine, &coll, &query).expect("the index should be used");
            assert_eq!(indexed, scan, "compound descending disagreed for {query:?}");
        }
    }

    /// A two-sided range over an array field.
    ///
    /// `{a: [2, 0]}` matches `{$gte: 1, $lte: 1}` because *different elements*
    /// satisfy each bound. Intersecting both bounds into one key range excludes
    /// it — the index silently loses a matching document. Found by the
    /// equivalence proptest once it began generating two-sided ranges.
    #[test]
    fn a_two_sided_range_over_an_array_field_agrees_with_a_scan() {
        let (engine, coll, _dir) = engine();
        engine.insert(&coll, doc! { "_id": 1i64, "a": [2, 0] }).unwrap();
        engine.insert(&coll, doc! { "_id": 2i64, "a": [5, 5] }).unwrap();
        engine.insert(&coll, doc! { "_id": 3i64, "a": 1 }).unwrap();
        engine.create_index("app", "docs", vec![IndexField::ascending("a")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        for query in [
            doc! { "a": { "$gte": 1, "$lte": 1 } },
            doc! { "a": { "$gte": 0, "$lte": 2 } },
            doc! { "a": { "$gt": 1, "$lt": 3 } },
        ] {
            let scan = by_scan(&engine, &coll, &query);
            let indexed = by_index(&engine, &coll, &query).expect("the index should apply");
            assert_eq!(indexed, scan, "index lost documents for {query:?}");
        }
    }

    #[test]
    fn index_backed_results_stay_correct_as_documents_change() {
        // Maintenance bugs surface as stale entries, which show up as an index
        // result that no longer matches the scan.
        let (engine, _coll, _dir) = seeded();
        engine.create_index("app", "docs", vec![IndexField::ascending("a")], false, None).unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();

        let check = |label: &str| {
            for query in [doc! { "a": 1 }, doc! { "a": 2 }, doc! { "a": 7 }] {
                let scan = by_scan(&engine, &coll, &query);
                if let Some(indexed) = by_index(&engine, &coll, &query) {
                    assert_eq!(indexed, scan, "{label}: disagreement for {query:?}");
                }
            }
        };

        check("initial");
        engine.replace(&coll, &DocId::Int64(1), doc! { "a": 7 }, false).unwrap();
        check("after replace");
        engine.delete(&coll, &DocId::Int64(2)).unwrap();
        check("after delete");
        engine.insert(&coll, doc! { "_id": 99i64, "a": 1 }).unwrap();
        check("after insert");
        engine.delete(&coll, &DocId::Int64(3)).unwrap();
        engine.insert(&coll, doc! { "_id": 3i64, "a": 2 }).unwrap();
        check("after delete and reinsert");
    }

    mod props {
        use proptest::prelude::*;

        use super::*;

        proptest! {
            // Each case builds a real engine, so the count is modest; the
            // deterministic matrix above carries the breadth.
            #![proptest_config(ProptestConfig::with_cases(48))]

            /// For any dataset and any equality or range filter, going through
            /// the index must return exactly what a full scan returns.
            #[test]
            fn an_index_never_changes_a_query_result(
                values in prop::collection::vec(
                    prop_oneof![
                        Just(Bson::Null),
                        (0i32..5).prop_map(Bson::Int32),
                        (0i64..5).prop_map(|n| Bson::Double(n as f64)),
                        prop::collection::vec(0i32..3, 0..3)
                            .prop_map(|v| Bson::Array(v.into_iter().map(Bson::Int32).collect())),
                    ],
                    1..12,
                ),
                probe in 0i32..5,
                // A two-sided range matters: with only a lower bound, a
                // mis-encoded bound makes the range too *wide*, which the
                // recheck silently repairs. Both ends are needed to expose a
                // range that is too narrow.
                span in 0i32..4,
                shape in 0u8..4,
                descending in any::<bool>(),
                // Whether the index watches the writes arrive or backfills
                // over them. The multikey flag has one code path for each,
                // and both must license the same plans.
                index_first in any::<bool>(),
            ) {
                let (engine, coll, _dir) = engine();
                let field = if descending {
                    IndexField::descending("a")
                } else {
                    IndexField::ascending("a")
                };
                let coll = if index_first {
                    engine.create_index("app", "docs", vec![field.clone()], false, None).unwrap();
                    // Re-fetched so the writes see the index and maintain it.
                    engine.get_collection("app", "docs").unwrap()
                } else {
                    coll
                };
                for (i, v) in values.iter().enumerate() {
                    engine.insert(&coll, doc! { "_id": i as i64, "a": v.clone() }).unwrap();
                }
                if !index_first {
                    engine.create_index("app", "docs", vec![field], false, None).unwrap();
                }
                let coll = engine.get_collection("app", "docs").unwrap();

                let query = match shape {
                    0 => doc! { "a": probe },
                    1 => doc! { "a": { "$gte": probe } },
                    // A union of point probes, including over arrays — a
                    // document whose array holds both listed values must
                    // appear once, not twice.
                    2 => doc! { "a": { "$in": [probe, probe + span] } },
                    // Two-sided: the shape that catches a too-narrow range.
                    _ => doc! { "a": { "$gte": probe, "$lte": probe + span } },
                };

                let scan = by_scan(&engine, &coll, &query);
                if let Some(indexed) = by_index(&engine, &coll, &query) {
                    prop_assert_eq!(indexed, scan, "index disagreed with scan for {:?}", query);
                }
            }
        }
    }
    #[test]
    fn recreating_an_index_reuses_its_id_but_not_its_entries() {
        // Ids are derived from the name, so a recreated index necessarily gets
        // the same id. That makes purging on drop load-bearing: a surviving
        // entry would be inherited and would point at a document that no longer
        // satisfies the index.
        let (engine, _coll, _dir) = engine();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("item")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.insert(&coll, doc! { "_id": 1, "item": "widget" }).unwrap();

        let first = coll.indexes[0].clone();
        engine.drop_index("app", "docs", &first.name).unwrap();

        // Recreate under the same name with the collection now empty.
        let coll = engine.get_collection("app", "docs").unwrap();
        engine.delete(&coll, &kimmy_core::DocId::Int64(1)).unwrap();
        engine
            .create_index("app", "docs", vec![IndexField::ascending("item")], false, None)
            .unwrap();
        let coll = engine.get_collection("app", "docs").unwrap();
        let second = &coll.indexes[0];

        assert_eq!(second.id, first.id, "a derived id is stable across drop and recreate");
        let key = kimmy_core::keyenc::encode(&bson::Bson::String("widget".into())).unwrap();
        let found = engine.index_candidates(&coll, second.id, &key, &key).unwrap();
        assert!(found.is_empty(), "the dropped index's entries must not be inherited");
    }

    #[test]
    fn two_nodes_agree_on_an_index_id_whatever_the_creation_order() {
        // The reason ids are derived: an index definition replicates, and its
        // entries are keyed by id, so the two nodes must mean the same thing.
        let a_dir = tempfile::tempdir().unwrap();
        let b_dir = tempfile::tempdir().unwrap();
        let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
        let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();

        for engine in [&a, &b] {
            engine.create_collection("shop", "orders").unwrap();
        }
        a.create_index("shop", "orders", vec![IndexField::ascending("email")], false, None)
            .unwrap();
        a.create_index("shop", "orders", vec![IndexField::ascending("status")], false, None)
            .unwrap();

        // Opposite order on the second node.
        b.create_index("shop", "orders", vec![IndexField::ascending("status")], false, None)
            .unwrap();
        b.create_index("shop", "orders", vec![IndexField::ascending("email")], false, None)
            .unwrap();

        let id_of = |engine: &Engine, name: &str| {
            engine
                .get_collection("shop", "orders")
                .unwrap()
                .indexes
                .iter()
                .find(|i| i.name == name)
                .unwrap()
                .id
        };
        assert_eq!(id_of(&a, "email_1"), id_of(&b, "email_1"));
        assert_eq!(id_of(&a, "status_1"), id_of(&b, "status_1"));
    }

    /// Documents an index cannot key: stored, filed unkeyed, rechecked by
    /// every scan, never refused (ADR-139).
    mod unkeyed {
        use super::*;

        fn compound(engine: &Engine, name: &str) -> CollectionMeta {
            engine
                .create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending("a"), IndexField::ascending("b")],
                    false,
                    Some(name.into()),
                )
                .unwrap();
            engine.get_collection("app", "docs").unwrap()
        }

        fn index_id(coll: &CollectionMeta, name: &str) -> u32 {
            coll.index(name).expect("the index is here").id
        }

        fn agree(engine: &Engine, coll: &CollectionMeta, query: Document) {
            let scan = by_scan(engine, coll, &query);
            let indexed = by_index(engine, coll, &query).expect("the index should apply");
            assert_eq!(indexed, scan, "the index disagreed with a scan for {query:?}");
        }

        #[test]
        fn a_document_the_index_cannot_key_is_stored_and_every_query_still_finds_it() {
            // The finding at its smallest, on one node: a compound index over
            // two paths, then a document holding arrays at both that another
            // member accepted. A local write of it is a 400 (ADR-258); this
            // one is stored, filed unkeyed, and found by exactly the queries
            // a scan finds it by — and by no others.
            let (engine, _, _dir) = engine();
            let coll = compound(&engine, "ab");
            replicate(&engine, &coll, doc! { "_id": 1i64, "a": [1, 2], "b": [3, 4] });
            engine.insert(&coll, doc! { "_id": 2i64, "a": [1, 2], "b": 3 }).unwrap();
            engine.insert(&coll, doc! { "_id": 3i64, "a": 1, "b": 3 }).unwrap();

            assert_eq!(engine.unkeyed_count(&coll, index_id(&coll, "ab")).unwrap(), 1);
            assert_eq!(engine.unkeyed_writes(), 1, "the counter moved once, for one document");
            assert!(multikey_of(&engine, "ab"), "it held arrays, and the flag says so");

            let coll = engine.get_collection("app", "docs").unwrap();
            for query in [
                doc! { "a": 1 },
                doc! { "a": 2 },
                doc! { "a": 1, "b": 3 },
                doc! { "a": 1, "b": 4 },
                doc! { "a": 5 },
                doc! { "a": { "$in": [1, 5] } },
                doc! { "a": { "$gte": 1 } },
                doc! { "b": 4 },
            ] {
                let scan = by_scan(&engine, &coll, &query);
                if let Some(indexed) = by_index(&engine, &coll, &query) {
                    assert_eq!(indexed, scan, "disagreement for {query:?}");
                }
            }
            assert_eq!(by_index(&engine, &coll, &doc! { "a": 1, "b": 4 }).unwrap(), vec![1]);
            assert_eq!(by_index(&engine, &coll, &doc! { "a": 5 }).unwrap(), Vec::<i64>::new());
        }

        #[test]
        fn the_warning_for_a_document_the_index_cannot_key_names_its_id_as_stored() {
            // The fix the warning asks for needs the document. A binary `_id`
            // was named by the key's `Display`, `bin(16 bytes)`, which names
            // none; it is named by its value, subtype and bytes.
            let (engine, _, _dir) = engine();
            let coll = compound(&engine, "ab");
            let uuid =
                bson::Binary { subtype: bson::spec::BinarySubtype::Uuid, bytes: (0..16).collect() };
            let logs = crate::log_capture::logs_of(|| {
                replicate(&engine, &coll, doc! { "_id": uuid, "a": [1, 2], "b": [3, 4] });
            });
            assert!(logs.contains("stored a document this index cannot key"), "{logs}");
            assert!(logs.contains("id=Binary(0x4, AAECAwQFBgcICQoLDA0ODw==)"), "{logs}");
        }

        #[test]
        fn an_unkeyed_document_is_unfiled_when_it_changes_shape_and_refiled_when_it_returns() {
            // Both images go through the same classification, so a rewrite
            // that gives the index a key to file the document under leaves
            // nothing in the unkeyed run, and one that takes it away again
            // leaves nothing under the real keys. A delete leaves nothing.
            let (engine, _, _dir) = engine();
            let coll = compound(&engine, "ab");
            let id = index_id(&coll, "ab");
            replicate(&engine, &coll, doc! { "_id": 1i64, "a": [1, 2], "b": [3, 4] });
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 1);
            assert_eq!(entries_for(&engine, &coll, id).len(), 1, "one entry: the unkeyed one");

            engine.replace(&coll, &DocId::Int64(1), doc! { "a": [1, 2], "b": 3 }, false).unwrap();
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 0, "keyable now: unfiled");
            assert_eq!(entries_for(&engine, &coll, id).len(), 1, "one document under real keys");
            agree(&engine, &coll, doc! { "a": 1 });
            agree(&engine, &coll, doc! { "a": 1, "b": 3 });

            replicate(&engine, &coll, doc! { "_id": 1i64, "a": [1], "b": [3] });
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 1, "unkeyable again: refiled");
            agree(&engine, &coll, doc! { "a": 1, "b": 3 });

            engine.delete(&coll, &DocId::Int64(1)).unwrap();
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 0);
            assert!(entries_for(&engine, &coll, id).is_empty(), "a delete leaves no entry");
            assert_eq!(by_index(&engine, &coll, &doc! { "a": 1 }).unwrap(), Vec::<i64>::new());
        }

        /// A plan whose ranges share the equality before a `$in`, and the same plan with each
        /// range written out: every delivery visits the same documents in the same order and
        /// reads the same entries, from the start and past every position, and a count and a
        /// write see the same.
        #[test]
        fn ranges_that_share_a_prefix_are_read_as_the_written_out_ones() {
            let written = |plan: &kimmy_query::plan::IndexPlan| {
                let ranges: Vec<_> = plan
                    .ranges
                    .iter()
                    .map(|(lower, upper)| (lower.into_owned(), upper.into_owned()))
                    .collect();
                kimmy_query::plan::IndexPlan { ranges: ranges.into(), ..plan.clone() }
            };
            let all = |_: i64| true;
            fn by_id(after: Option<&[u8]>, want: Option<usize>) -> CandidateOrder<'_> {
                CandidateOrder::ById { after, want }
            }
            let (mut visited, mut looked_for, mut read_as_they_are, mut too_many) = (0, 0, 0, 0);
            // With arrays and documents the index cannot key, and with neither: an index in
            // order, and a count from the index alone, are for the second only. Behind a short
            // equality, and behind one that is long enough for only the ranges with entries to
            // be read, and for none of them to stay open.
            for (arrays, long) in [(true, false), (false, false), (true, true), (false, true)] {
                let pad = if long { "x".repeat(70) } else { String::new() };
                let long_xx = format!("{pad}xx");
                let (engine, _, _dir) = engine();
                for (name, fields) in [("ab", vec!["a", "b"]), ("abc", vec!["a", "b", "c"])] {
                    let fields = fields
                        .into_iter()
                        .map(|f| match f {
                            "b" => IndexField::descending(f),
                            _ => IndexField::ascending(f),
                        })
                        .collect();
                    engine.create_index("app", "docs", fields, false, Some(name.into())).unwrap();
                }
                let coll = engine.get_collection("app", "docs").unwrap();
                for i in 0..60i64 {
                    let b = match arrays && i % 4 == 0 {
                        true => Bson::Array(vec![Bson::Int64(i % 5), Bson::Int64(i % 7)]),
                        false => Bson::Int64(i % 5),
                    };
                    let a = format!("{pad}{}", ["x", "xx", "y"][i as usize % 3]);
                    // No more than ten of the values have entries.
                    engine.insert(&coll, doc! { "_id": i, "a": a, "b": b, "c": i % 2 }).unwrap();
                }
                if arrays {
                    for i in 1..=3i64 {
                        replicate(
                            &engine,
                            &coll,
                            doc! { "_id": -i, "a": [&long_xx, "z"], "b": [2, i], "c": 1 },
                        );
                    }
                }
                let coll = engine.get_collection("app", "docs").unwrap();
                // Some values that have entries, and lists of many that do not.
                let mut lists = vec![bson::bson!([4, 0, 2, 9, 2.0]), bson::bson!([50, 60, 70])];
                let mut state = 7u64;
                for length in [1, 3, 12, 60] {
                    let list = (0..length).map(|_| {
                        state = state
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(1442695040888963407);
                        Bson::Int64((state >> 33) as i64 % (length * 2) - length / 2)
                    });
                    lists.push(Bson::Array(list.collect()));
                }
                for (index, list) in
                    ["ab", "abc"].into_iter().flat_map(|i| lists.iter().map(move |l| (i, l)))
                {
                    let only = std::slice::from_ref(coll.index(index).unwrap());
                    let query = doc! { "a": &long_xx, "b": { "$in": list } };
                    let filter = kimmy_query::filter::parse(&query).unwrap();
                    let shared = kimmy_query::plan::choose(&filter, only).unwrap();
                    let whole = written(&shared);
                    assert_eq!(shared.exact, index == "ab");
                    if list == &lists[0] {
                        assert_eq!(shared.ranges.len(), 4);
                    }
                    let apart = shared.ranges.repeated() > REPEATED_BYTES;
                    assert!(apart || !long, "the premise: the equality is long enough");
                    assert_eq!(whole.ranges.repeated(), 0, "which these do not have");
                    let runs = Runs { sentinels: &[], ranges: &whole.ranges };
                    assert_eq!(runs.stay_open(), runs.len() <= OPEN_RUNS, "{}", runs.len());
                    too_many += usize::from(!runs.stay_open());
                    looked_for += usize::from(apart);
                    read_as_they_are += usize::from(!apart);
                    assert_ne!(shared.ranges, whole.ranges, "the premise: held in another way");

                    let same = |order: CandidateOrder<'_>, stop: usize| {
                        let told = walk(&engine, &coll, &shared, order, all, stop);
                        assert_eq!(told, walk(&engine, &coll, &whole, order, all, stop));
                        told.0
                    };
                    let any = same(CandidateOrder::Any, usize::MAX);
                    let ordered = same(by_id(None, None), usize::MAX);
                    let mut sorted = any.clone();
                    sorted.sort_unstable();
                    assert_eq!(sorted, ordered);
                    let hits = by_scan(&engine, &coll, &query);
                    assert!(hits.iter().all(|id| ordered.contains(id)), "{hits:?} in {ordered:?}");
                    visited += ordered.len();
                    for id in -4..61i64 {
                        let after = keyenc::encode(&Bson::Int64(id)).unwrap();
                        let rest = same(by_id(Some(&after), Some(3)), usize::MAX);
                        assert_eq!(
                            rest,
                            ordered.iter().copied().filter(|i| *i > id).collect::<Vec<_>>()
                        );
                        same(by_id(Some(&after), Some(2)), 2);
                    }

                    // A write looks at the documents through the same ranges.
                    let gathered = |plan: &kimmy_query::plan::IndexPlan| {
                        struct Looks(std::cell::RefCell<Vec<i64>>);
                        impl crate::ModifySpec for Looks {
                            fn matches(&self, doc: &Document) -> kimmy_core::Result<bool> {
                                self.0.borrow_mut().push(doc.get_i64("_id").unwrap());
                                Ok(false)
                            }
                            fn compare(&self, _: &Document, _: &Document) -> std::cmp::Ordering {
                                std::cmp::Ordering::Equal
                            }
                            fn apply(
                                &self,
                                _: &Document,
                            ) -> std::result::Result<Option<Document>, String>
                            {
                                Ok(None)
                            }
                            fn upsert(&self) -> Option<std::result::Result<Document, String>> {
                                None
                            }
                        }
                        let looks = Looks(Vec::new().into());
                        let candidates = crate::Candidates::Index {
                            index_id: plan.index_id,
                            ranges: plan.ranges.clone(),
                            both_bounds: false,
                            exact: plan.exact,
                        };
                        engine.modify_where(&coll, &candidates, &looks, None).unwrap();
                        looks.0.into_inner()
                    };
                    assert_eq!(gathered(&shared), ordered);
                    assert_eq!(gathered(&whole), ordered);

                    if arrays {
                        continue;
                    }
                    let count = |ranges: &KeyRanges| {
                        let scan = CoveredIndexScan { index_id: shared.index_id, ranges };
                        engine.count_index_covered(&coll, &scan, crate::WalkScope::Request).unwrap()
                    };
                    assert_eq!(count(&shared.ranges), Some(hits.len()));
                    assert_eq!(count(&whole.ranges), Some(hits.len()));

                    let in_order = |plan: &kimmy_query::plan::IndexPlan,
                                    order: CandidateOrder<'_>| {
                        let scan = IndexScan {
                            index_id: plan.index_id,
                            ranges: &plan.ranges,
                            both_bounds: false,
                            exact: plan.exact,
                        };
                        let mut seen = Vec::new();
                        engine
                            .visit_index_candidates_keyed_versioned_held(
                                &coll,
                                &scan,
                                order,
                                crate::WalkScope::Request,
                                ScanExtras::default(),
                                |key, doc_key, _, _| {
                                    seen.push((key.to_vec(), doc_key.to_vec()));
                                    Ok(true)
                                },
                            )
                            .unwrap()
                            .expect("neither an array nor an unkeyed document");
                        seen
                    };
                    for (reverse, tie_descending) in
                        [(false, false), (false, true), (true, false), (true, true)]
                    {
                        let whole_walk = in_order(
                            &whole,
                            CandidateOrder::IndexOrder { reverse, tie_descending, after: None },
                        );
                        assert_eq!(whole_walk.len(), hits.len());
                        let past = |after: Option<(&[u8], &[u8])>| {
                            let order =
                                CandidateOrder::IndexOrder { reverse, tie_descending, after };
                            in_order(&shared, order)
                        };
                        assert_eq!(past(None), whole_walk);
                        for (at, (key, doc_key)) in whole_walk.iter().enumerate() {
                            assert_eq!(past(Some((key, doc_key))), whole_walk[at + 1..]);
                        }
                    }
                }
            }
            assert!(visited > 50, "the ranges hold documents: {visited}");
            assert!(looked_for >= 20 && read_as_they_are >= 10, "both ways are compared");
            assert!(too_many >= 4, "more runs than stay open: {too_many}");
        }

        #[test]
        fn every_delivery_order_reads_the_unkeyed_run_and_agrees_with_a_scan() {
            // The four ways a scan delivers candidates — index order, one
            // exact run, merged exact runs, an inexact range in `_id` order
            // — each read the unkeyed run beside their ranges, count what
            // they read from it, and deliver in the order they promise.
            // The unkeyed ids are negative so they sort *first* in `_id`
            // order, which is where a delivery that forgot the run would
            // show it.
            let (engine, _, _dir) = engine();
            let coll = compound(&engine, "ab");
            for i in 0..30i64 {
                engine.insert(&coll, doc! { "_id": i, "a": i % 3, "b": [i] }).unwrap();
            }
            for i in 1..=4i64 {
                replicate(&engine, &coll, doc! { "_id": -i, "a": [1, 9], "b": [7, i] });
            }
            let coll = engine.get_collection("app", "docs").unwrap();
            let all = |_: i64| true;

            // A prefix equality: inexact, so `_id` order is the key-order pass.
            let prefix = plan_for(&coll, &doc! { "a": 1 });
            assert!(!prefix.exact);
            let expect = by_scan(&engine, &coll, &doc! { "a": 1 });
            let (mut any, outcome) =
                walk(&engine, &coll, &prefix, CandidateOrder::Any, all, usize::MAX);
            any.sort_unstable();
            assert_eq!(any, expect, "index order");
            assert_eq!(outcome.unkeyed, 4, "every unkeyed document was read: {outcome:?}");
            let by_id = CandidateOrder::ById { after: None, want: None };
            let (ordered, outcome) = walk(&engine, &coll, &prefix, by_id, all, usize::MAX);
            assert_eq!(ordered, expect, "key-order pass, in `_id` order");
            assert_eq!(outcome.unkeyed, 4, "{outcome:?}");
            let first_two = CandidateOrder::ById { after: None, want: Some(2) };
            let (two, _) = walk(&engine, &coll, &prefix, first_two, all, 2);
            assert_eq!(two, vec![-4, -3], "the unkeyed documents sort first, and arrive first");

            // A complete key: exact, one run — merged with the unkeyed run.
            let exact = plan_for(&coll, &doc! { "a": 1, "b": 7 });
            assert!(exact.exact && exact.ranges.len() == 1);
            let expect = by_scan(&engine, &coll, &doc! { "a": 1, "b": 7 });
            assert_eq!(expect, vec![-4, -3, -2, -1, 7], "the fixture: four unkeyed, one keyed");
            let (ordered, outcome) = walk(&engine, &coll, &exact, by_id, all, usize::MAX);
            assert_eq!(ordered, expect, "one exact run, merged with the unkeyed run");
            assert_eq!(outcome.unkeyed, 4, "{outcome:?}");
            assert_eq!(outcome.entries, 5, "four unkeyed entries and the one under the key");
            let resume = CandidateOrder::ById {
                after: Some(&keyenc::encode(&Bson::Int64(-2)).unwrap()),
                want: None,
            };
            let (rest, _) = walk(&engine, &coll, &exact, resume, all, usize::MAX);
            assert_eq!(rest, vec![-1, 7], "resuming after an unkeyed id resumes both runs");

            // A `$in` on the last field: exact, several runs, plus the unkeyed one.
            let union = plan_for(&coll, &doc! { "a": 1, "b": { "$in": [7, 4] } });
            assert!(union.exact && union.ranges.len() == 2);
            let expect = by_scan(&engine, &coll, &doc! { "a": 1, "b": { "$in": [7, 4] } });
            let (ordered, outcome) = walk(&engine, &coll, &union, by_id, all, usize::MAX);
            assert_eq!(ordered, expect, "merged runs");
            assert_eq!(outcome.unkeyed, 4, "{outcome:?}");

            // A `$in` over nothing matches nothing, unkeyed documents included.
            let nothing = plan_for(&coll, &doc! { "a": { "$in": [] } });
            assert!(nothing.ranges.is_empty());
            let (none, outcome) = walk(&engine, &coll, &nothing, by_id, all, usize::MAX);
            assert!(none.is_empty(), "no question, no candidates: {none:?}");
            assert_eq!(outcome, IndexScanOutcome::default());
        }

        #[test]
        fn an_index_that_keys_every_document_reads_nothing_extra() {
            // The common case pays one seek and nothing else: no unkeyed
            // entries are read, and the exact single-run delivery is the one
            // that runs.
            let (engine, _coll, _dir) = seeded();
            engine
                .create_index("app", "docs", vec![IndexField::ascending("a")], false, None)
                .unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let plan = plan_for(&coll, &doc! { "a": 1 });
            let (ids, outcome) = walk(
                &engine,
                &coll,
                &plan,
                CandidateOrder::ById { after: None, want: Some(1) },
                |_| true,
                1,
            );
            assert_eq!(ids.len(), 1);
            assert_eq!(outcome.entries, 1, "a limit of one reads one entry: {outcome:?}");
            assert_eq!(outcome.unkeyed, 0);
        }

        #[test]
        fn a_replicated_backfill_files_the_documents_it_cannot_key() {
            // The other order the pair can meet in: the documents first, the
            // definition second. A definition that arrives by replication
            // builds, files what it cannot key, and says how many; a local
            // create over the same documents is refused (ADR-258).
            let (engine, coll, _dir) = engine();
            engine.insert(&coll, doc! { "_id": 1i64, "a": [1, 2], "b": [3, 4] }).unwrap();
            engine.insert(&coll, doc! { "_id": 2i64, "a": [1], "b": [3] }).unwrap();
            engine.insert(&coll, doc! { "_id": 3i64, "a": 1, "b": 3 }).unwrap();
            let fields = || vec![IndexField::ascending("a"), IndexField::ascending("b")];
            let refused = engine.create_index("app", "docs", fields(), false, Some("ab".into()));
            assert!(refused.unwrap_err().to_string().contains("2 existing documents"));

            create_replicated(&engine, fields(), "ab");
            let coll = engine.get_collection("app", "docs").unwrap();
            let index = coll.index("ab").unwrap();
            assert!(index.multikey);
            assert_eq!(engine.unkeyed_count(&coll, index.id).unwrap(), 2);
            assert_eq!(engine.unkeyed_writes(), 2, "counted once per document, after the commit");
            agree(&engine, &coll, doc! { "a": 1, "b": 3 });
            agree(&engine, &coll, doc! { "a": 2 });
            agree(&engine, &coll, doc! { "b": { "$in": [3, 4] }, "a": 1 });
        }

        #[test]
        fn a_decimal_moving_across_the_filter_is_refiled_by_its_value() {
            // **The old-image unfile, under the exact comparator.** Through
            // schema 4 a `Decimal128` at the filtered path moved a document in
            // and out of ADR-185's undecidable run, and dropping the unfile of
            // that run left every test green while a stale entry stood. Since
            // ADR-238 the filter decides the decimal, so the moves are the
            // ordinary ones -- in under its key, out to nothing -- and each step
            // must leave the index holding exactly what the filter selects.
            let (engine, _, _dir) = engine();
            engine
                .create_index_with(
                    "app",
                    "docs",
                    vec![IndexField::ascending("a")],
                    false,
                    Default::default(),
                    Some("a_gt5".into()),
                    None,
                    Some(doc! { "k": { "$gt": 5 } }),
                )
                .unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let id = index_id(&coll, "a_gt5");
            let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
            let held = |engine: &Engine| entries_for(engine, &coll, id).len();

            // Below the bound: the filter decides against it, and the index
            // holds nothing for it, in no run.
            engine.insert(&coll, doc! { "_id": 1i64, "k": dec("1"), "a": 1 }).unwrap();
            assert_eq!(held(&engine), 0, "a decimal the filter does not select is absent");

            // Across the bound by a decimal: keyed under `a`.
            for (k, inside) in [
                (dec("9"), true),
                (Bson::Int32(9), true),
                (dec("5.000"), false),
                (dec("5.000000000000000000000000000000001"), true),
                (dec("-Infinity"), false),
                (dec("Infinity"), true),
                (dec("NaN"), false),
            ] {
                engine
                    .replace(
                        &coll,
                        &DocId::Int64(1),
                        doc! { "_id": 1i64, "k": k.clone(), "a": 1 },
                        false,
                    )
                    .unwrap();
                assert_eq!(
                    held(&engine),
                    usize::from(inside),
                    "k = {k:?}: the old image unfiled and the new one filed by its value"
                );
                assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 0, "k = {k:?}");
            }

            // A delete leaves nothing.
            engine
                .replace(
                    &coll,
                    &DocId::Int64(1),
                    doc! { "_id": 1i64, "k": dec("6"), "a": 1 },
                    false,
                )
                .unwrap();
            assert_eq!(held(&engine), 1);
            engine.delete(&coll, &DocId::Int64(1)).unwrap();
            assert_eq!(held(&engine), 0, "a delete unfiles it");
        }

        #[test]
        fn a_backfill_decides_a_decimal_at_the_filtered_path() {
            // The other order: the documents first, the definition second. The
            // backfill keys a decimal the filter selects and holds nothing for
            // one it does not, and a local unique index over decimals that share
            // a key is refused like any other.
            let (engine, _, _dir) = engine();
            let coll = engine.get_collection("app", "docs").unwrap();
            let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());
            engine.insert(&coll, doc! { "_id": 1i64, "k": dec("1"), "a": 1 }).unwrap();
            engine.insert(&coll, doc! { "_id": 2i64, "k": 9, "a": 2 }).unwrap();
            engine.insert(&coll, doc! { "_id": 3i64, "k": 1, "a": 3 }).unwrap();
            engine.insert(&coll, doc! { "_id": 4i64, "k": dec("9.5"), "a": 4 }).unwrap();

            let create = |name: &str| {
                engine.create_index_with(
                    "app",
                    "docs",
                    vec![IndexField::ascending("a")],
                    true,
                    Default::default(),
                    Some(name.into()),
                    None,
                    Some(doc! { "k": { "$gt": 5 } }),
                )
            };
            create("a_gt5").unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let id = index_id(&coll, "a_gt5");
            assert_eq!(
                entries_for(&engine, &coll, id).len(),
                2,
                "the 9 and the decimal 9.5 are keyed; the 1 and the decimal 1 are decided against"
            );
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 0);
            assert_eq!(engine.unkeyed_writes(), 0);

            // Two selected decimals under one `a`: the existing documents
            // violate the constraint, so a local creation is refused. Through
            // schema 4 both were undecidable and the creation succeeded.
            assert!(engine.drop_index("app", "docs", "a_gt5").unwrap());
            engine.insert(&coll, doc! { "_id": 5i64, "k": dec("10"), "a": 4 }).unwrap();
            let err = create("a_gt5_again").unwrap_err();
            assert!(err.to_string().contains("already violate it"), "{err}");
        }

        #[test]
        fn a_unique_partial_index_enforces_on_a_decimal_its_filter_selects() {
            // The money field (design 2.2): a partial unique index on `email`,
            // filtered by `{balance: {$gt: 0}}`. Through schema 4 any number of
            // `{email: "x", balance: Decimal128("10")}` were accepted, since a
            // decimal at the filtered path was undecidable and never enforced
            // (ADR-185). Decided by its value, the decimal is selected, keyed
            // under "x", and the second is refused -- and a decimal the filter
            // does not select is still outside the constraint.
            let (engine, _, _dir) = engine();
            engine
                .create_index_with(
                    "app",
                    "docs",
                    vec![IndexField::ascending("email")],
                    true,
                    Default::default(),
                    Some("money_once".into()),
                    None,
                    Some(doc! { "balance": { "$gt": 0 } }),
                )
                .unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let dec = |s: &str| Bson::Decimal128(s.parse().unwrap());

            engine.insert(&coll, doc! { "_id": 1i64, "email": "x", "balance": dec("10") }).unwrap();
            let err = engine
                .insert(&coll, doc! { "_id": 2i64, "email": "x", "balance": dec("10") })
                .unwrap_err();
            assert!(
                matches!(err, StorageError::Core(CoreError::UniqueViolation { .. })),
                "the second decimal holder of x is a duplicate: {err}"
            );
            assert!(engine.get(&coll, &DocId::Int64(2)).unwrap().is_none(), "and is not stored");
            // Equal values of other types collide with it too.
            for (n, balance) in [(3i64, Bson::Int32(10)), (4, Bson::Double(0.5))] {
                let err = engine
                    .insert(&coll, doc! { "_id": n, "email": "x", "balance": balance.clone() })
                    .unwrap_err();
                assert!(err.to_string().contains("already holds this value"), "{balance}: {err}");
            }

            // Not selected, by exact value: outside the constraint, accepted.
            for (n, balance) in [(5i64, dec("-5")), (6, dec("0.000")), (7, dec("-0E-6176"))] {
                engine
                    .insert(&coll, doc! { "_id": n, "email": "x", "balance": balance.clone() })
                    .unwrap_or_else(|e| panic!("{balance} is not above 0: {e}"));
            }
            let id = index_id(&coll, "money_once");
            assert_eq!(entries_for(&engine, &coll, id).len(), 1, "only the selected one is held");

            // Moving a held-out document into the filter keeps its key, and is
            // refused locally as a duplicate.
            let err = engine
                .replace(
                    &coll,
                    &DocId::Int64(5),
                    doc! { "_id": 5i64, "email": "x", "balance": dec("1E-6176") },
                    false,
                )
                .unwrap_err();
            assert!(err.to_string().contains("already holds this value"), "{err}");
            assert_eq!(
                engine.unkeyed_writes(),
                0,
                "nothing was filed unkeyed: every one of them was decided and keyed or absent"
            );
        }

        #[test]
        fn a_unique_index_still_refuses_a_document_it_cannot_key_locally() {
            // The one refusal that stays. A unique index must be able to key
            // every document it covers, or it reports a constraint it does
            // not hold; a client writing locally is there to be told
            // (ADR-020). Nothing is stored and nothing is filed.
            let (engine, _, _dir) = engine();
            engine
                .create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending("a"), IndexField::ascending("b")],
                    true,
                    Some("ab".into()),
                )
                .unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let err = engine.insert(&coll, doc! { "_id": 1i64, "a": [1], "b": [2] }).unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("a unique index must be able to key"), "{msg}");
            assert!(engine.get(&coll, &DocId::Int64(1)).unwrap().is_none(), "not stored");
            assert_eq!(engine.unkeyed_count(&coll, index_id(&coll, "ab")).unwrap(), 0);
            assert_eq!(engine.unkeyed_writes(), 0);

            // And creating a unique index over such a document is refused, as
            // creating one over duplicates is.
            engine.drop_index("app", "docs", "ab").unwrap();
            engine.insert(&coll, doc! { "_id": 1i64, "a": [1], "b": [2] }).unwrap();
            let err = engine
                .create_index(
                    "app",
                    "docs",
                    vec![IndexField::ascending("a"), IndexField::ascending("b")],
                    true,
                    Some("ab".into()),
                )
                .unwrap_err();
            assert!(err.to_string().contains("cannot be created"), "{err}");
            assert!(engine.get_collection("app", "docs").unwrap().index("ab").is_none());
        }

        #[test]
        fn a_replicated_write_a_unique_index_cannot_key_is_filed_unkeyed_not_refused() {
            // The replicated half of the asymmetry: the peer that took the
            // write had no such index, so the write is a fact. It is filed
            // unkeyed here, takes part in no uniqueness check, and is
            // counted — never refused, which would leave the two members
            // disagreeing for ever.
            let a_dir = tempfile::tempdir().unwrap();
            let b_dir = tempfile::tempdir().unwrap();
            let a = Engine::open(&a_dir.path().join("kimmy.redb")).unwrap();
            let b = Engine::open(&b_dir.path().join("kimmy.redb")).unwrap();
            a.create_collection("app", "docs").unwrap();
            b.create_collection("app", "docs").unwrap();
            b.create_index(
                "app",
                "docs",
                vec![IndexField::ascending("a"), IndexField::ascending("b")],
                true,
                Some("ab".into()),
            )
            .unwrap();

            let ca = a.get_collection("app", "docs").unwrap();
            a.insert(&ca, doc! { "_id": 1i64, "a": [1], "b": [2] }).unwrap();
            a.insert(&ca, doc! { "_id": 2i64, "a": 1, "b": 2 }).unwrap();
            let entries = a
                .entries_for_peer(kimmy_core::Hlc::ZERO, 100, crate::WalkScope::Background)
                .unwrap()
                .entries;
            let outcome = b.apply_batch(&entries).unwrap();
            assert_eq!(outcome.applied, 2, "{outcome:?}");

            let cb = b.get_collection("app", "docs").unwrap();
            assert!(b.get(&cb, &DocId::Int64(1)).unwrap().is_some(), "stored");
            assert_eq!(b.unkeyed_count(&cb, index_id(&cb, "ab")).unwrap(), 1);
            assert_eq!(b.unkeyed_writes(), 1);
            assert_eq!(b.unique_violations(), 0, "no key, no collision to report");
            agree(&b, &cb, doc! { "a": 1, "b": 2 });
        }

        #[test]
        fn dropping_an_index_purges_its_unkeyed_run_with_the_rest() {
            let (engine, _, _dir) = engine();
            let coll = compound(&engine, "ab");
            let id = index_id(&coll, "ab");
            replicate(&engine, &coll, doc! { "_id": 1i64, "a": [1], "b": [2] });
            engine.insert(&coll, doc! { "_id": 2i64, "a": 1, "b": 2 }).unwrap();
            assert_eq!(entries_for(&engine, &coll, id).len(), 2);
            engine.drop_index("app", "docs", "ab").unwrap();
            assert!(entries_for(&engine, &coll, id).is_empty(), "nothing left under the id");
            assert_eq!(engine.unkeyed_count(&coll, id).unwrap(), 0);
        }

        #[test]
        fn expiry_never_reads_the_unkeyed_run() {
            // A TTL index expires documents by the date it holds for them;
            // a document it could not key holds no date it can be expired
            // by, and offering it to every pass would count a skip each
            // time for a document that was never eligible.
            let (engine, _coll, _dir) = engine();
            engine
                .create_index_with(
                    "app",
                    "docs",
                    vec![IndexField::ascending("at")],
                    false,
                    Enforcement::Local,
                    Some("ttl".into()),
                    Some(10),
                    None,
                )
                .unwrap();
            let coll = engine.get_collection("app", "docs").unwrap();
            let old = Bson::DateTime(bson::DateTime::from_millis(1_000));
            engine.insert(&coll, doc! { "_id": 1i64, "at": old.clone() }).unwrap();
            // A thousand entries is the cap past which an index files a document
            // unkeyed.
            let too_many: Vec<Bson> =
                (0..1_000).map(|i| Bson::DateTime(bson::DateTime::from_millis(i))).collect();
            replicate(&engine, &coll, doc! { "_id": 2i64, "at": too_many });
            let index = coll.index("ttl").unwrap().clone();
            assert_eq!(engine.unkeyed_count(&coll, index.id).unwrap(), 1);

            let out = engine.expire_documents(&coll, &index, 100_000).unwrap();
            assert_eq!(out.deleted, 1, "{out:?}");
            assert_eq!(out.skipped, 0, "the unkeyed document was never a candidate: {out:?}");
            assert!(engine.get(&coll, &DocId::Int64(2)).unwrap().is_some());
        }

        #[test]
        fn index_backed_results_are_identical_to_a_full_scan_over_unkeyable_documents() {
            // The load-bearing property, over a dataset holding every way an
            // index can fail to key a document, beside the ordinary shapes.
            let (engine, coll, _dir) = seeded();
            let thousand: Vec<Bson> = (0..1_000).map(Bson::Int32).collect();
            for extra in [
                doc! { "_id": 20i64, "a": [1, 2], "n": [10, 20] },
                // A decimal is keyed now; it stays in the dataset beside the shapes
                // that are not.
                doc! { "_id": 21i64, "a": 1, "n": Bson::Decimal128("10".parse().unwrap()) },
                doc! { "_id": 22i64, "a": thousand, "n": 10 },
                doc! { "_id": 23i64, "a": [1], "n": [10] },
            ] {
                engine.insert(&coll, extra).unwrap();
            }
            create_replicated(
                &engine,
                vec![IndexField::ascending("a"), IndexField::ascending("n")],
                "a_1_n_1",
            );
            let coll = engine.get_collection("app", "docs").unwrap();
            assert_eq!(engine.unkeyed_count(&coll, coll.indexes[0].id).unwrap(), 3);

            for query in [
                doc! { "a": 1 },
                doc! { "a": 1, "n": 10 },
                doc! { "a": 1, "n": 20 },
                doc! { "a": 2, "n": 20 },
                doc! { "a": 999 },
                doc! { "a": 999, "n": 10 },
                doc! { "a": { "$in": [1, 2] } },
                doc! { "a": { "$in": [1, 2] }, "n": 10 },
                doc! { "a": { "$gte": 1, "$lte": 2 } },
                doc! { "a": { "$gt": 500 } },
                doc! { "a": Bson::Null },
                doc! { "a": 1, "n": { "$in": [10, 20] } },
            ] {
                let scan = by_scan(&engine, &coll, &query);
                let indexed = by_index(&engine, &coll, &query).expect("the index should apply");
                assert_eq!(indexed, scan, "the index disagreed with a scan for {query:?}");
            }
        }
    }

    // ---- the keys of a path through arrays (the resolver rule, q7s3 recordings) ----

    fn key_of(value: &Bson) -> Vec<u8> {
        keyenc::encode_compound_ordered(&[(value.clone(), false)]).unwrap()
    }

    fn null_key() -> Vec<u8> {
        key_of(&Bson::Null)
    }

    /// The sorted keys and the multikey flag of a keyed document.
    fn keyed(idx: &IndexMeta, d: &Document) -> (Vec<Vec<u8>>, bool) {
        match document_keys(idx, d).unwrap() {
            DocumentKeys::Keyed { keys, multikey } => (keys, multikey),
            other => panic!("not keyed: {other:?}"),
        }
    }

    fn sorted(mut keys: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
        keys.sort();
        keys
    }

    fn on(path: &str) -> IndexMeta {
        index(vec![IndexField::ascending(path)], false)
    }

    #[test]
    fn an_element_lacking_the_field_keys_null_beside_the_values_that_have_it() {
        // q7s3g 1, 2, 10: `[{c:5},{d:1}]` keys 5 and null, so a unique index on `a.c`
        // refuses it beside a document with no `a`.
        let idx = on("a.c");
        let (keys, multikey) = keyed(&idx, &doc! { "a": [{ "c": 5 }, { "d": 1 }] });
        assert_eq!(keys, sorted(vec![key_of(&Bson::Int32(5)), null_key()]));
        assert!(multikey, "one field contributed a value and a null: the index is multikey");
        let (missing, _) = keyed(&idx, &doc! { "b": 1 });
        assert!(keys.contains(&missing[0]), "and collides with a missing `a` on the null key");
    }

    #[test]
    fn a_scalar_element_a_nested_array_an_empty_array_and_a_missing_parent_key_one_null() {
        // q7s3g 3, 4 (scalar element), 17 (nested array), 5, 6 (empty array), 8, 15 (missing
        // parent), 9 (null).
        let idx = on("a.c");
        for (what, d) in [
            ("a scalar element", doc! { "a": [5] }),
            ("a nested array", doc! { "a": [[{ "c": 1 }]] }),
            ("an empty array", doc! { "a": [] }),
            ("a missing parent", doc! { "b": 1 }),
            ("a null", doc! { "a": Bson::Null }),
            ("a null field", doc! { "a": { "c": Bson::Null } }),
        ] {
            assert_eq!(keyed(&idx, &d).0, vec![null_key()], "{what}");
        }
    }

    #[test]
    fn a_leaf_empty_array_is_its_own_key_and_not_null() {
        // q7s3i 1-4, 6-10, 31-33.
        let idx = on("a.c");
        let (keys, _) = keyed(&idx, &doc! { "a": [{ "c": [] }] });
        assert_eq!(keys, vec![key_of(&Bson::Array(vec![]))]);
        assert!(!keys.contains(&null_key()), "it does not collide with missing or null");
        let (one, _) = keyed(&idx, &doc! { "a": [{ "c": [1] }] });
        assert!(!one.contains(&key_of(&Bson::Array(vec![]))), "nor with `[1]`");
        // D6: `{c:[[]]}` collides with `{c:[]}` here, where the reference does not (i:5).
        let (nested, _) = keyed(&idx, &doc! { "a": [{ "c": [[]] }] });
        assert!(nested.contains(&key_of(&Bson::Array(vec![]))));
    }

    #[test]
    fn a_position_inside_the_array_keys_that_element_only() {
        // q7s3g 136: under `a.0`, `[{b:1}]` and a missing `a` do not collide.
        let idx = on("a.0");
        let (held, _) = keyed(&idx, &doc! { "a": [{ "b": 1 }] });
        assert_eq!(held, vec![key_of(&Bson::Document(doc! { "b": 1 }))]);
        assert_eq!(keyed(&idx, &doc! { "b": 1 }).0, vec![null_key()]);
        // A leaf array reached by a position keys its items and itself (F6; f:282, g:152).
        let (leaf, multikey) = keyed(&idx, &doc! { "a": [[1, 2]] });
        assert_eq!(
            leaf,
            sorted(vec![
                key_of(&Bson::Int32(1)),
                key_of(&Bson::Int32(2)),
                key_of(&bson::bson!([1, 2]))
            ])
        );
        assert!(multikey);
    }

    #[test]
    fn a_position_past_the_end_keys_field_names_and_null_for_the_elements_lacking_them() {
        // q7s3j 175-178, 183-186.
        let idx = on("a.1");
        let (pe1, _) = keyed(&idx, &doc! { "a": [{ "1": 5 }] });
        assert_eq!(pe1, vec![key_of(&Bson::Int32(5))]);
        let (pe3, _) = keyed(&idx, &doc! { "a": [5] });
        assert_eq!(pe3, vec![null_key()], "a scalar element lacks the field");
        let (over_long, _) = keyed(&on("a.99999999999"), &doc! { "a": [{ "99999999999": 1 }] });
        assert_eq!(over_long, vec![key_of(&Bson::Int32(1))], "PE 5: j:157-158");
    }

    #[test]
    fn a_clash_between_a_position_and_a_field_of_that_name_is_unkeyed_as_ambiguous_position() {
        // q7s3g 133, 134, 136, 137; q7s3j 151, 152.
        for (path, d) in [
            ("a.0", doc! { "a": [{ "0": 9 }] }),
            ("a.0", doc! { "a": [{ "b": 1 }, { "0": 2 }] }),
            ("a.0", doc! { "a": [[5], { "0": 9 }] }),
            ("a.1", doc! { "a": [{ "1": 5 }, { "b": 1 }] }),
        ] {
            match document_keys(&on(path), &d).unwrap() {
                DocumentKeys::Unkeyed { cause, reason, .. } => {
                    assert_eq!(cause, UnkeyedCause::AmbiguousPosition, "{path} {d}");
                    assert_eq!(cause.as_str(), "ambiguous_position");
                    assert!(reason.contains("Ambiguous field name found in array"), "{reason}");
                }
                other => panic!("{path} {d}: keyed: {other:?}"),
            }
        }
        // The same documents under a non-digit index are keyed (g:135, 138), and the ones
        // without a clash are keyed under `a.0` (CL 4-8; PE 1, 3-6).
        assert!(matches!(
            document_keys(&on("a.b"), &doc! { "a": [{ "0": 9 }] }).unwrap(),
            DocumentKeys::Keyed { .. }
        ));
        for d in [
            doc! { "a": [5, 6] },
            doc! { "a": [{ "b": 1 }] },
            doc! { "b": 1 },
            doc! { "a": { "0": 3 } },
            doc! { "a": [[{ "0": 1 }]] },
        ] {
            assert!(matches!(document_keys(&on("a.0"), &d).unwrap(), DocumentKeys::Keyed { .. }));
        }
    }

    /// The documents of q7s3's fixtures AD, POS, SD, CL, PE and EP, one value of `a` each.
    fn resolver_corpus() -> Vec<Document> {
        let values: Vec<Bson> = vec![
            bson::bson!([{ "b": null }, { "c": 1 }]),
            bson::bson!([{ "c": 5 }, { "d": 1 }]),
            bson::bson!([1, 2]),
            bson::bson!([]),
            bson::bson!([{ "c": null }]),
            bson::bson!([{ "c": 1 }, { "c": null }]),
            bson::bson!([{ "c": [] }]),
            bson::bson!({ "c": 1 }),
            bson::bson!([{ "c": 3 }, { "c": 1 }]),
            bson::bson!([{ "c": [5, 1] }, { "c": 4 }]),
            bson::bson!([null, { "c": 9 }]),
            bson::bson!([[{ "c": 1 }]]),
            bson::bson!({ "c": null }),
            bson::bson!([5, 6, 7]),
            bson::bson!([[1, 2], [3, 4]]),
            bson::bson!([{ "x": 1 }, { "x": 2 }]),
            bson::bson!({ "0": "x", "1": "y", "01": "z", "00": "w" }),
            bson::bson!([{ "0": 9 }]),
            bson::bson!({ "b": [5, 6] }),
            bson::bson!([[5]]),
            bson::bson!({ "0": [1, 2] }),
            bson::bson!("str"),
            bson::bson!([[1], { "c": 9 }]),
            bson::bson!([{ "b": 1 }, { "0": 2 }]),
            bson::bson!([[5], { "0": 9 }]),
            bson::bson!([{ "1": 5 }]),
            bson::bson!([{ "1": 5 }, { "b": 1 }]),
            bson::bson!([{ "99999999999": 1 }]),
            bson::bson!([[[3]]]),
            bson::bson!([[{ "b": 2 }]]),
            bson::bson!([[[1, 2]], [3]]),
        ];
        let mut docs: Vec<Document> = values.into_iter().map(|v| doc! { "a": v }).collect();
        docs.push(doc! { "z": 1 });
        docs
    }

    const RESOLVER_PATHS: [&str; 15] = [
        "a",
        "a.c",
        "a.b",
        "a.x",
        "a.0",
        "a.1",
        "a.2",
        "a.0.c",
        "a.1.c",
        "a.0.0",
        "a.0.b",
        "a.00",
        "a.01",
        "a.99999999999",
        "a.b.0",
    ];

    /// The superset invariant of the key change, in the form a unit test can state: every
    /// value the filter reads at a path (`path::read_document`, the function the filter uses),
    /// and every item of such an array not reached by a position, has its key, and a document
    /// the filter reads as lacking a field has the null key (unless a segment of the path is a
    /// position, which the read takes where the key walk files the lack differently). An index
    /// never offers fewer candidates than the scan's answer. A clash document is unkeyed, never
    /// keyed short.
    #[test]
    fn every_value_the_filter_reaches_is_keyed_and_so_is_the_null_it_reads() {
        for path in RESOLVER_PATHS {
            let idx = on(path);
            for d in resolver_corpus() {
                assert_the_filter_reads_only_keys(&idx, path, &d);
            }
        }
    }

    /// What a filter reads at `path` in `d` is among the keys of `d` in `idx`, or `d` is unkeyed.
    fn assert_the_filter_reads_only_keys(idx: &IndexMeta, path: &str, d: &Document) {
        let DocumentKeys::Keyed { keys, .. } = document_keys(idx, d).unwrap() else {
            return;
        };
        let walk = path::read_document(d, path);
        for (value, by_position) in &walk.values {
            assert!(keys.contains(&key_of(value)), "{path} over {d}: {value}");
            if let (Bson::Array(items), false) = (value, by_position) {
                for item in items {
                    assert!(keys.contains(&key_of(item)), "{path} over {d}: item {item}");
                }
            }
        }
        let by_position = path.split('.').any(|segment| path::read_position(segment).is_some());
        if walk.lacked && !by_position {
            assert!(keys.contains(&null_key()), "{path} over {d}: a lacking field reads null");
        }
    }

    mod property {
        use super::*;
        use proptest::prelude::*;

        const NAMES: [&str; 8] = ["a", "b", "c", "0", "1", "00", "01", "99999999999"];

        fn value(depth: u32) -> BoxedStrategy<Bson> {
            let leaf = prop_oneof![
                (0..4i32).prop_map(Bson::Int32),
                Just(Bson::Null),
                Just(Bson::String("s".into())),
            ];
            if depth == 0 {
                return leaf.boxed();
            }
            let inner = value(depth - 1);
            prop_oneof![
                3 => leaf,
                2 => prop::collection::vec(inner.clone(), 0..4).prop_map(Bson::Array),
                2 => prop::collection::vec((prop::sample::select(&NAMES[..]), inner), 0..4)
                    .prop_map(|fields| {
                        let mut d = Document::new();
                        for (name, v) in fields {
                            d.insert(name, v);
                        }
                        Bson::Document(d)
                    }),
            ]
            .boxed()
        }

        fn document() -> impl Strategy<Value = Document> {
            prop::collection::vec((prop::sample::select(&NAMES[..]), value(3)), 0..4).prop_map(
                |fields| {
                    let mut d = Document::new();
                    for (name, v) in fields {
                        d.insert(name, v);
                    }
                    d
                },
            )
        }

        fn dotted_path() -> impl Strategy<Value = String> {
            prop::collection::vec(prop::sample::select(&NAMES[..]), 1..4)
                .prop_map(|segments| segments.join("."))
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(3_000))]

            /// Over documents with nested arrays, arrays of arrays, digit-named fields beside
            /// positions and leading zeros, and over dotted paths through them: every value the
            /// filter's read reaches is among the keys the index writer emits, or the document is
            /// filed as unkeyed.
            #[test]
            fn every_value_the_filters_read_reaches_is_among_the_keys_or_the_document_is_unkeyed(
                d in document(),
                path in dotted_path(),
            ) {
                assert_the_filter_reads_only_keys(&on(&path), &path, &d);
            }
        }
    }
}

/// Clearing an index's entries, held to a bound `retain_in` breaks: at this
/// size it grew the file seven and a half times over, and clearing by key
/// does not grow it at all. A test that only checked the entries were gone
/// passed under both, which is how `retain_in` shipped.
#[cfg(test)]
mod clearing {
    use super::*;
    use bson::doc;
    use kimmy_core::Epoch;

    const ENTRIES: i64 = 5_000;

    /// `shop.t` holding `ENTRIES` documents, indexed by `by_x`, the index
    /// each test clears, and by `by_y`, its sibling on the same collection,
    /// which each test holds untouched: a clear that removed more than its
    /// own index's range would otherwise pass every assertion about growth
    /// and emptiness.
    fn indexed() -> (crate::Engine, tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kimmy.redb");
        let engine = crate::Engine::open(&path).unwrap();
        let t = engine.create_collection("shop", "t").unwrap();
        let docs: Vec<Document> = (0..ENTRIES).map(|i| doc! {"_id": i, "x": i, "y": i}).collect();
        engine.insert_many(&t, docs).unwrap();
        for (field, name) in [("x", "by_x"), ("y", "by_y")] {
            engine
                .create_index(
                    "shop",
                    "t",
                    vec![IndexField::ascending(field)],
                    false,
                    Some(name.into()),
                )
                .unwrap();
        }
        assert_eq!(entries_of(&engine, "by_y"), ENTRIES as usize, "premise: the sibling is full");
        (engine, dir, path)
    }

    fn assert_sibling_untouched(engine: &crate::Engine) {
        assert_eq!(
            entries_of(engine, "by_y"),
            ENTRIES as usize,
            "the clear reached past its own index into the sibling's entries"
        );
    }

    fn file(path: &std::path::Path) -> u64 {
        std::fs::metadata(path).unwrap().len()
    }

    fn entries_of(engine: &crate::Engine, index: &str) -> usize {
        let coll = engine.get_collection("shop", "t").unwrap();
        let id = IndexMeta::derive_id(index);
        scan_range(engine, crate::WalkScope::Request, coll.id, id, &[], None, Unkeyed::Include)
            .unwrap()
            .len()
    }

    fn assert_no_growth(before: u64, after: u64, what: &str) {
        assert!(
            after <= before + before / 4,
            "{what} grew the file from {before} to {after} bytes; a clear that grows the file \
             is retain_in's cost, see clear_index_entries"
        );
    }

    #[test]
    fn dropping_an_index_does_not_grow_the_file() {
        let (engine, _dir, path) = indexed();
        assert_eq!(entries_of(&engine, "by_x"), ENTRIES as usize, "premise: the index is full");
        let before = file(&path);

        engine.drop_index("shop", "t", "by_x").unwrap();

        assert_eq!(entries_of(&engine, "by_x"), 0);
        assert_sibling_untouched(&engine);
        assert_no_growth(before, file(&path), "dropping the index");
    }

    #[test]
    fn the_shipped_clear_batch_is_the_measured_one() {
        // Every test in this crate runs the small batch, and every other
        // crate's tests never reach a second batch at the shipped size, so no
        // test anywhere runs a clear at it. It is held here instead, to the
        // size measured: 50,000 keys at a time added no memory, where
        // gathering all 7.4 million added 675 MiB.
        assert_eq!(SHIPPED_CLEAR_BATCH, 50_000);
        assert_eq!(CLEAR_BATCH, 64, "premise: this crate's own tests run the small batch");
    }

    #[test]
    fn a_clear_whose_keys_do_not_go_stops_instead_of_spinning_with_the_writer_held() {
        let (engine, _dir, _path) = indexed();
        let engine = std::sync::Arc::new(engine);
        let (tx, rx) = std::sync::mpsc::channel();
        let clearing = std::sync::Arc::clone(&engine);
        // On a thread of its own, so that a clear that spins fails this test
        // at the deadline rather than hanging the suite.
        std::thread::spawn(move || {
            clear_hooks::keep_keys_of("index entries");
            let coll = clearing.get_collection("shop", "t").unwrap();
            let db = clearing.db();
            let txn = db.begin_write().unwrap();
            let txn = crate::capture::Unlogged::new(txn);
            let outcome = {
                let mut entries = open_walk_table_in(
                    &txn,
                    tables::INDEX_ENTRIES,
                    crate::walk::WalkStop::in_write(),
                )
                .unwrap();
                clear_index_entries(
                    &mut entries,
                    index_id_range(coll.id, IndexMeta::derive_id("by_x")),
                )
            };
            let _ = tx.send(outcome.map_err(|e| e.to_string()));
        });
        let outcome = rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("the clear re-read keys it could not remove, and never returned");
        let err = outcome.expect_err("a clear that removed nothing reports it");
        assert!(err.contains("clearing index entries"), "{err}");
    }

    /// With no way from a walk table to redb's own walks, the clear of a
    /// superseded definition inside the winner's build reads through the
    /// build's stop: a replicated build's, which ends at the signal. The
    /// clear's rows are among those it checks, and wherever the stop lands,
    /// in the clear or in the fill after it, the build commits nothing: the
    /// loser stands with its entries and no drop is recorded, so the batch is
    /// delivered again, and then applies.
    #[test]
    fn a_superseding_build_stopped_in_the_losers_clear_commits_nothing() {
        const DOCS: i64 = 12;
        let fixture = || {
            let dir = tempfile::tempdir().unwrap();
            let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
            let t = engine.create_collection("shop", "t").unwrap();
            engine.insert_many(&t, (0..DOCS).map(|i| doc! {"_id": i, "x": i}).collect()).unwrap();
            let x = vec![IndexField::ascending("x")];
            engine.create_index("shop", "t", x, false, Some("by_x".into())).unwrap();
            (engine, dir)
        };
        // A peer's definition under `name`, created after this node's.
        fn rival(engine: &crate::Engine, name: &str) -> kimmy_core::OplogEntry {
            let t = engine.get_collection("shop", "t").unwrap();
            let later = Stamp::new(
                engine.next_stamp().hlc,
                kimmy_core::NodeId::from_bytes([9; 16]),
                Epoch::ZERO,
            );
            let create = kimmy_core::IndexCreate {
                db: "shop".into(),
                collection: "t".into(),
                index: IndexMeta {
                    id: IndexMeta::derive_id(name),
                    name: name.into(),
                    fields: vec![IndexField::ascending("x")],
                    unique: false,
                    enforcement: Enforcement::Local,
                    multikey: false,
                    expire_after_secs: None,
                    partial_filter: Some(doc! {"never": true}),
                    created: Some(later),
                },
            };
            crate::engine::ddl_entry(later, kimmy_core::OpKind::CreateIndex, t.id, &create).unwrap()
        }
        let loser_stands = |engine: &crate::Engine| {
            let t = engine.get_collection("shop", "t").unwrap();
            assert_eq!(t.index("by_x").unwrap().partial_filter, None, "the loser stands");
            assert_eq!(entries_of(engine, "by_x"), DOCS as usize, "with its entries");
            let dropped = engine.index_dropped_at(t.id, IndexMeta::derive_id("by_x")).unwrap();
            assert_eq!(dropped, None, "and no drop of it is recorded");
        };

        // The clear's rows: a rival under a new name supersedes nothing, and
        // its build reads the documents alone.
        use crate::walk::every_row;
        let (beside, _d) = fixture();
        let (_, fill) = every_row::rows_checked(&beside, || {
            beside.apply_batch(&[rival(&beside, "by_z")]).unwrap();
        });
        let (over, _d) = fixture();
        let (_, clear_and_fill) = every_row::rows_checked(&over, || {
            over.apply_batch(&[rival(&over, "by_x")]).unwrap();
        });
        assert!(
            clear_and_fill >= fill + DOCS as u64,
            "the loser's clear reads its {DOCS} entries through the stop: {clear_and_fill} rows \
             checked, against {fill} for the fill alone"
        );

        every_row::assert_stops_at_every_row(
            "a superseding build",
            crate::WalkScope::Background,
            true,
            fixture,
            |f| &f.0,
            |(engine, _)| {
                let answer = engine.apply_batch(&[rival(engine, "by_x")]);
                // The count's run, unstopped, applies.
                if answer.is_err() {
                    loser_stands(engine);
                }
                answer.map(drop)
            },
        );

        // Delivered again once the node is back, it applies.
        let (engine, _d) = fixture();
        let entry = rival(&engine, "by_x");
        engine.stop_walks_after_rows(1);
        assert!(engine.apply_batch(std::slice::from_ref(&entry)).is_err());
        loser_stands(&engine);
        engine.lift_stops_for_test();
        engine.apply_batch(std::slice::from_ref(&entry)).unwrap();
        let t = engine.get_collection("shop", "t").unwrap();
        assert_eq!(t.index("by_x").unwrap().partial_filter, Some(doc! {"never": true}));
        assert_eq!(entries_of(&engine, "by_x"), 0, "the loser's entries are gone");
    }

    #[test]
    fn a_peers_rival_definition_clears_the_loser_without_growing_the_file() {
        // The site nobody chooses: a replicated definition of the same name,
        // created later on a peer, supersedes this node's inside the build
        // that installs it (ADR-132). The winner selects nothing here, so what
        // the transaction writes is the loser's clear and little else.
        let (engine, _dir, path) = indexed();
        let t = engine.get_collection("shop", "t").unwrap();
        let later = Stamp::new(
            engine.next_stamp().hlc,
            kimmy_core::NodeId::from_bytes([9; 16]),
            Epoch::ZERO,
        );
        let rival = kimmy_core::IndexCreate {
            db: "shop".into(),
            collection: "t".into(),
            index: IndexMeta {
                id: IndexMeta::derive_id("by_x"),
                name: "by_x".into(),
                fields: vec![IndexField::ascending("x")],
                unique: false,
                enforcement: Enforcement::Local,
                multikey: false,
                expire_after_secs: None,
                partial_filter: Some(doc! {"never": true}),
                created: Some(later),
            },
        };
        let entry =
            crate::engine::ddl_entry(later, kimmy_core::OpKind::CreateIndex, t.id, &rival).unwrap();
        let before = file(&path);

        engine.apply_batch(std::slice::from_ref(&entry)).unwrap();

        let standing = engine.get_collection("shop", "t").unwrap();
        assert_eq!(
            standing.index("by_x").unwrap().partial_filter,
            Some(doc! {"never": true}),
            "premise: the peer's definition superseded this node's"
        );
        assert_eq!(entries_of(&engine, "by_x"), 0, "the loser's entries are gone");
        assert_sibling_untouched(&engine);
        assert_no_growth(before, file(&path), "superseding the index");
    }

    #[test]
    fn index_order_walks_all_four_directions_and_honors_exact_upper_bound() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "items").unwrap();
        for (id, score) in [(1i64, 10i64), (2, 20), (3, 10), (4, 30), (5, 20), (6, 40)] {
            engine.insert(&coll, doc! { "_id": id, "score": score }).unwrap();
        }
        let idx = engine
            .create_index("shop", "items", vec![IndexField::ascending("score")], false, None)
            .unwrap();
        let coll = engine.get_collection("shop", "items").unwrap();

        // Exact inclusive bounds: [10..=30] must include score=30 (id 4) and exclude score=40 (id 6).
        let lo = keyenc::encode(&Bson::Int64(10)).unwrap();
        let hi = keyenc::encode(&Bson::Int64(30)).unwrap();
        let ranges = vec![(lo, hi)].into();
        let scan = IndexScan { index_id: idx.id, ranges: &ranges, both_bounds: true, exact: false };

        let run = |reverse: bool, tie_descending: bool, limit: usize| {
            let mut ids = Vec::new();
            let outcome = engine
                .visit_index_candidates(
                    &coll,
                    &scan,
                    CandidateOrder::IndexOrder { reverse, tie_descending, after: None },
                    WalkScope::Request,
                    |_, _, d| {
                        ids.push(d.get_i64("_id").unwrap());
                        Ok(ids.len() < limit)
                    },
                )
                .unwrap()
                .expect("non-multikey index with no unkeyed docs must succeed");
            (ids, outcome)
        };

        // (score ASC, _id ASC): 10->{1,3}, 20->{2,5}, 30->{4}
        assert_eq!(run(false, false, 10).0, vec![1, 3, 2, 5, 4]);
        // (score ASC, _id DESC): 10->{3,1}, 20->{5,2}, 30->{4}
        assert_eq!(run(false, true, 10).0, vec![3, 1, 5, 2, 4]);
        // (score DESC, _id ASC): 30->{4}, 20->{2,5}, 10->{1,3}
        assert_eq!(run(true, false, 10).0, vec![4, 2, 5, 1, 3]);
        // (score DESC, _id DESC): 30->{4}, 20->{5,2}, 10->{3,1}
        assert_eq!(run(true, true, 10).0, vec![4, 5, 2, 3, 1]);

        // Early stop inside a tie group reads only the stopped count.
        let (stopped, outcome) = run(true, false, 2);
        assert_eq!(stopped, vec![4, 2]);
        assert_eq!(outcome.entries, 2);
    }

    #[test]
    fn index_order_refuses_multikey_and_unkeyed_in_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "docs").unwrap();
        engine.insert(&coll, doc! { "_id": 1i64, "a": 1i64, "b": 2i64 }).unwrap();
        let idx_a = engine
            .create_index("shop", "docs", vec![IndexField::ascending("a")], false, None)
            .unwrap();
        let stale = engine.get_collection("shop", "docs").unwrap();
        assert!(!stale.index_by_id(idx_a.id).unwrap().multikey);

        // Concurrent write makes `idx_a` multikey while caller still holds `stale`.
        engine.insert(&stale, doc! { "_id": 2i64, "a": [1i64, 2i64], "b": 3i64 }).unwrap();
        let full = vec![(Vec::new(), vec![0xFF])].into();
        let scan_a =
            IndexScan { index_id: idx_a.id, ranges: &full, both_bounds: false, exact: false };
        let res = engine
            .visit_index_candidates(
                &stale,
                &scan_a,
                CandidateOrder::IndexOrder { reverse: true, tie_descending: false, after: None },
                WalkScope::Request,
                |_, _, _| Ok(true),
            )
            .unwrap();
        assert!(res.is_none(), "multikey flip must refuse index-ordered scan");

        // Sentinel row under `UNKEYED` while keeping `multikey == false` isolates the
        // unkeyed refusal independently of `multikey`.
        let dir2 = tempfile::tempdir().unwrap();
        let engine2 = crate::Engine::open(&dir2.path().join("kimmy.redb")).unwrap();
        let _coll2 = engine2.create_collection("shop", "rep").unwrap();
        let idx2 = engine2
            .create_index(
                "shop",
                "rep",
                vec![IndexField::ascending("a"), IndexField::ascending("b")],
                false,
                None,
            )
            .unwrap();
        let coll2 = engine2.get_collection("shop", "rep").unwrap();
        {
            let txn = engine2.begin_write(WriterHolder::Ddl).unwrap();
            {
                let mut entries = txn.open_table(tables::INDEX_ENTRIES).unwrap();
                entries.insert((coll2.id.0, idx2.id, UNKEYED, b"doc99".as_slice()), ()).unwrap();
            }
            txn.commit().unwrap();
        }
        let scan_ab =
            IndexScan { index_id: idx2.id, ranges: &full, both_bounds: false, exact: false };
        let res2 = engine2
            .visit_index_candidates(
                &coll2,
                &scan_ab,
                CandidateOrder::IndexOrder { reverse: false, tie_descending: false, after: None },
                WalkScope::Request,
                |_, _, _| Ok(true),
            )
            .unwrap();
        assert!(res2.is_none(), "non-empty UNKEYED run must refuse index-ordered scan");
    }

    #[test]
    fn index_order_resume_seeks_strictly_past_cursor_in_all_four_directions_and_multi_ranges() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        let coll = engine.create_collection("shop", "items").unwrap();
        // Rich tie groups across multiple scores.
        let rows =
            [(1i64, 10i64), (2, 10), (3, 10), (4, 20), (5, 20), (6, 30), (7, 30), (8, 30), (9, 40)];
        for (id, score) in rows {
            engine.insert(&coll, doc! { "_id": id, "score": score }).unwrap();
        }
        let idx = engine
            .create_index("shop", "items", vec![IndexField::ascending("score")], false, None)
            .unwrap();
        let coll = engine.get_collection("shop", "items").unwrap();

        let k10 = keyenc::encode(&Bson::Int64(10)).unwrap();
        let k20 = keyenc::encode(&Bson::Int64(20)).unwrap();
        let k30 = keyenc::encode(&Bson::Int64(30)).unwrap();
        let k40 = keyenc::encode(&Bson::Int64(40)).unwrap();

        // Test both a single contiguous range and a multi-range ($in-style) union.
        let single_range = KeyRanges::from(vec![(k10.clone(), k40.clone())]);
        let multi_range = KeyRanges::from(vec![
            (k10.clone(), {
                let mut u = k10.clone();
                u.push(0xFF);
                u
            }),
            (k30.clone(), {
                let mut u = k30.clone();
                u.push(0xFF);
                u
            }),
        ]);

        for ranges in [&single_range, &multi_range] {
            let scan = IndexScan { index_id: idx.id, ranges, both_bounds: false, exact: false };
            for (reverse, tie_descending) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                // Collect full unpaginated reference order.
                let mut expected: Vec<i64> = Vec::new();
                engine
                    .visit_index_candidates_keyed_versioned_held(
                        &coll,
                        &scan,
                        CandidateOrder::IndexOrder { reverse, tie_descending, after: None },
                        WalkScope::Request,
                        ScanExtras::default(),
                        |_, _, _, d| {
                            expected.push(d.get_i64("_id").unwrap());
                            Ok(true)
                        },
                    )
                    .unwrap()
                    .unwrap();

                // Walk page-by-page for page sizes 1, 2, 3, and exact length.
                for page_size in [1usize, 2, 3, expected.len()] {
                    let mut collected: Vec<i64> = Vec::new();
                    let mut after: Option<(Vec<u8>, Vec<u8>)> = None;
                    let mut pages = 0usize;
                    loop {
                        pages += 1;
                        assert!(pages <= expected.len() + 2, "cursor loop did not terminate");
                        let mut page_ids = Vec::new();
                        let mut last_pos: Option<(Vec<u8>, Vec<u8>)> = None;
                        let after_ref = after.as_ref().map(|(k, d)| (k.as_slice(), d.as_slice()));
                        let outcome = engine
                            .visit_index_candidates_keyed_versioned_held(
                                &coll,
                                &scan,
                                CandidateOrder::IndexOrder {
                                    reverse,
                                    tie_descending,
                                    after: after_ref,
                                },
                                WalkScope::Request,
                                ScanExtras::default(),
                                |ik, dk, _, d| {
                                    page_ids.push(d.get_i64("_id").unwrap());
                                    last_pos = Some((ik.to_vec(), dk.to_vec()));
                                    Ok(page_ids.len() < page_size)
                                },
                            )
                            .unwrap()
                            .unwrap();
                        assert!(
                            outcome.entries <= page_size,
                            "resume seek must not re-scan earlier entries: read {} for page_size {}",
                            outcome.entries,
                            page_size
                        );
                        collected.extend_from_slice(&page_ids);
                        if page_ids.len() < page_size {
                            break;
                        }
                        after = last_pos;
                    }
                    assert_eq!(
                        collected,
                        expected,
                        "mismatch for reverse={reverse} tie_descending={tie_descending} page_size={page_size} ranges={}",
                        ranges.len()
                    );
                }
            }
        }

        // Also check resuming when the document at the cursor itself was deleted.
        let scan =
            IndexScan { index_id: idx.id, ranges: &single_range, both_bounds: false, exact: false };
        let dk2 = keyenc::encode(&Bson::Int64(2)).unwrap();
        let dk7 = keyenc::encode(&Bson::Int64(7)).unwrap();
        engine.delete(&coll, &DocId::Int64(2)).unwrap();
        engine.delete(&coll, &DocId::Int64(7)).unwrap();

        let remaining_after = |reverse: bool, tie_descending: bool, ik: &[u8], dk: &[u8]| {
            let mut ids = Vec::new();
            engine
                .visit_index_candidates_keyed_versioned_held(
                    &coll,
                    &scan,
                    CandidateOrder::IndexOrder { reverse, tie_descending, after: Some((ik, dk)) },
                    WalkScope::Request,
                    ScanExtras::default(),
                    |_, _, _, d| {
                        ids.push(d.get_i64("_id").unwrap());
                        Ok(true)
                    },
                )
                .unwrap()
                .unwrap();
            ids
        };
        assert_eq!(remaining_after(false, false, &k10, &dk2), vec![3, 4, 5, 6, 8, 9]);
        assert_eq!(remaining_after(false, true, &k10, &dk2), vec![1, 5, 4, 8, 6, 9]);
        assert_eq!(remaining_after(true, false, &k30, &dk7), vec![8, 4, 5, 1, 3]);
        assert_eq!(remaining_after(true, true, &k30, &dk7), vec![6, 5, 4, 3, 1]);
        let _ = k20;
    }

    #[test]
    fn count_index_covered_counts_exact_ranges_and_bails_on_multikey_or_unkeyed() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "items").unwrap();
        let idx = engine
            .create_index(
                "app",
                "items",
                vec![IndexField { path: "qty".into(), descending: false }],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "items").unwrap();

        for i in 0..10i64 {
            engine.insert(&coll, doc! { "_id": i, "qty": i % 3 }).unwrap();
        }
        let k0 = keyenc::encode(&Bson::Int64(0)).unwrap();
        let mut k0_end = k0.clone();
        k0_end.push(0xFF);
        let k1 = keyenc::encode(&Bson::Int64(1)).unwrap();
        let mut k1_end = k1.clone();
        k1_end.push(0xFF);

        // Single exact key probe: qty == 0 -> ids 0, 3, 6, 9 (4 docs).
        let ranges = vec![(k0.clone(), k0_end.clone())].into();
        let scan = CoveredIndexScan { index_id: idx.id, ranges: &ranges };
        assert_eq!(engine.count_index_covered(&coll, &scan, WalkScope::Request).unwrap(), Some(4));

        // Disjoint multi-probe: qty in [0, 1] -> 4 + 3 = 7 docs.
        let union = vec![(k0.clone(), k0_end.clone()), (k1.clone(), k1_end.clone())].into();
        let scan_union = CoveredIndexScan { index_id: idx.id, ranges: &union };
        assert_eq!(
            engine.count_index_covered(&coll, &scan_union, WalkScope::Request).unwrap(),
            Some(7)
        );

        // Empty ranges -> 0.
        let empty = KeyRanges::default();
        let scan_empty = CoveredIndexScan { index_id: idx.id, ranges: &empty };
        assert_eq!(
            engine.count_index_covered(&coll, &scan_empty, WalkScope::Request).unwrap(),
            Some(0)
        );

        // Stale `coll` still says `!multikey`, but writing an array flips `multikey`
        // in `COLLECTIONS` -> `count_index_covered` must re-read and return `None`.
        engine.insert(&coll, doc! { "_id": 99i64, "qty": [0i64, 1i64] }).unwrap();
        assert_eq!(engine.count_index_covered(&coll, &scan, WalkScope::Request).unwrap(), None);

        // Unkeyed sentinel entry on a non-multikey compound index must also return `None`.
        engine.create_collection("app", "unkeyed_test").unwrap();
        let idx2 = engine
            .create_index(
                "app",
                "unkeyed_test",
                vec![
                    IndexField { path: "a".into(), descending: false },
                    IndexField { path: "b".into(), descending: false },
                ],
                false,
                None,
            )
            .unwrap();
        let coll2 = engine.get_collection("app", "unkeyed_test").unwrap();
        engine.insert(&coll2, doc! { "_id": 1i64, "a": 1i64, "b": 1i64 }).unwrap();
        let ka = keyenc::encode(&Bson::Int64(1)).unwrap();
        let mut ka_end = ka.clone();
        ka_end.push(0xFF);
        let r2 = vec![(ka, ka_end)].into();
        let scan2 = CoveredIndexScan { index_id: idx2.id, ranges: &r2 };
        assert_eq!(
            engine.count_index_covered(&coll2, &scan2, WalkScope::Request).unwrap(),
            Some(1)
        );
        // Inject a sentinel entry under `UNKEYED` directly (simulating a replicated
        // unkeyable document) while keeping `multikey == false`.
        {
            let txn = engine.begin_write(WriterHolder::Write).unwrap();
            {
                let mut entries = txn.open_table(tables::INDEX_ENTRIES).unwrap();
                let dk = doc_key_for(&DocId::Int64(2)).unwrap();
                entries.insert((coll2.id.0, idx2.id, UNKEYED, dk.as_slice()), ()).unwrap();
            }
            txn.commit().unwrap();
        }
        assert_eq!(engine.count_index_covered(&coll2, &scan2, WalkScope::Request).unwrap(), None);
    }

    #[test]
    fn read_covered_exact_page_streams_raw_bson_handles_cursors_stamps_and_bails_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let engine = crate::Engine::open(&dir.path().join("kimmy.redb")).unwrap();
        engine.create_collection("app", "events").unwrap();
        let idx = engine
            .create_index(
                "app",
                "events",
                vec![IndexField { path: "tenant".into(), descending: false }],
                false,
                None,
            )
            .unwrap();
        let coll = engine.get_collection("app", "events").unwrap();
        for i in 0..10i64 {
            let tenant = if i % 2 == 0 { "acme" } else { "other" };
            engine.insert(&coll, doc! { "_id": i, "tenant": tenant, "v": i * 10 }).unwrap();
        }
        // Delete one matching doc so a tombstone sits in `DOCS` if any stale entry exists.
        engine.delete(&coll, &DocId::Int64(4)).unwrap();

        let key_acme = keyenc::encode(&Bson::String("acme".into())).unwrap();

        // Page 1: limit 2, continuable, with stamps. Live matching ids are [0, 2, 6, 8].
        let mut page1_ids = Vec::new();
        let mut page1_stamps = Vec::new();
        let outcome = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: None,
                    cursor_bound_at: None,
                    skip: 0,
                    limit: 2,
                    stamps: true,
                    asked: &[],
                    continuable: true,
                },
                WalkScope::Request,
                |meta| {
                    meta.index_by_id(idx.id)
                        .map(|_| CoveredExactKey { index_id: idx.id, key: key_acme.clone() })
                },
                |_doc_key, body, seen| {
                    let doc: Document = bson::deserialize_from_slice(body).unwrap();
                    page1_ids.push(doc.get_i64("_id").unwrap());
                    page1_stamps.push(seen.expect("stamps requested"));
                    Ok(())
                },
            )
            .unwrap();
        let last_key = match outcome {
            CoveredExactPageOutcome::Served { count, last_doc_key, .. } => {
                assert_eq!(count, 2);
                last_doc_key.expect("continuable full page emits last_doc_key")
            }
            CoveredExactPageOutcome::Fallback(_) => panic!("expected fast path"),
        };
        assert_eq!(page1_ids, vec![0, 2]);
        assert_eq!(page1_stamps.len(), 2);

        // Page 2 resuming strictly after `last_key`: yields [6, 8] and `last_doc_key`.
        let mut page2_ids = Vec::new();
        let outcome2 = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: Some(&last_key),
                    cursor_bound_at: None,
                    skip: 0,
                    limit: 5,
                    stamps: false,
                    asked: &[],
                    continuable: true,
                },
                WalkScope::Request,
                |_| Some(CoveredExactKey { index_id: idx.id, key: key_acme.clone() }),
                |_doc_key, body, seen| {
                    assert!(seen.is_none());
                    let doc: Document = bson::deserialize_from_slice(body).unwrap();
                    page2_ids.push(doc.get_i64("_id").unwrap());
                    Ok(())
                },
            )
            .unwrap();
        match outcome2 {
            CoveredExactPageOutcome::Served { count, last_doc_key, .. } => {
                assert_eq!(count, 2);
                assert!(last_doc_key.is_none(), "short page emits no cursor");
            }
            CoveredExactPageOutcome::Fallback(_) => panic!("expected fast path"),
        }
        assert_eq!(page2_ids, vec![6, 8]);

        // Skip + limit within cap works; window > cap bails to Fallback.
        let mut skipped_ids = Vec::new();
        let outcome_skip = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: None,
                    cursor_bound_at: None,
                    skip: 1,
                    limit: 2,
                    stamps: false,
                    asked: &[],
                    continuable: false,
                },
                WalkScope::Request,
                |_| Some(CoveredExactKey { index_id: idx.id, key: key_acme.clone() }),
                |_doc_key, body, _| {
                    let doc: Document = bson::deserialize_from_slice(body).unwrap();
                    skipped_ids.push(doc.get_i64("_id").unwrap());
                    Ok(())
                },
            )
            .unwrap();
        assert!(matches!(outcome_skip, CoveredExactPageOutcome::Served { count: 2, .. }));
        assert_eq!(skipped_ids, vec![2, 6]);

        let over_cap = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: None,
                    cursor_bound_at: None,
                    skip: 0,
                    limit: INLINE_COVERED_FIND_CAP + 1,
                    stamps: false,
                    asked: &[],
                    continuable: true,
                },
                WalkScope::Request,
                |_| Some(CoveredExactKey { index_id: idx.id, key: key_acme.clone() }),
                |_, _, _| Ok(()),
            )
            .unwrap();
        assert!(matches!(over_cap, CoveredExactPageOutcome::Fallback(_)));

        // Pathological stale/tombstone entries past INLINE_COVERED_FIND_MAX_SCANNED bail cleanly.
        {
            let txn = engine.begin_write(WriterHolder::Write).unwrap();
            {
                let mut entries = txn.open_table(tables::INDEX_ENTRIES).unwrap();
                for n in 1000..(1000 + INLINE_COVERED_FIND_MAX_SCANNED as i64 + 5) {
                    let dk = doc_key_for(&DocId::Int64(n)).unwrap();
                    entries
                        .insert((coll.id.0, idx.id, key_acme.as_slice(), dk.as_slice()), ())
                        .unwrap();
                }
            }
            txn.commit().unwrap();
        }
        let bailed_cap = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: None,
                    cursor_bound_at: None,
                    skip: 0,
                    limit: 10,
                    stamps: false,
                    asked: &[],
                    continuable: true,
                },
                WalkScope::Request,
                |_| Some(CoveredExactKey { index_id: idx.id, key: key_acme.clone() }),
                |_, _, _| Ok(()),
            )
            .unwrap();
        assert!(matches!(bailed_cap, CoveredExactPageOutcome::Fallback(_)));

        // Flipping index to multikey causes immediate Fallback.
        engine.insert(&coll, doc! { "_id": 50i64, "tenant": ["acme", "beta"] }).unwrap();
        let bailed_mk = engine
            .read_covered_exact_page(
                "app",
                "events",
                CoveredExactPageParams {
                    after: None,
                    cursor_bound_at: None,
                    skip: 0,
                    limit: 2,
                    stamps: false,
                    asked: &[],
                    continuable: true,
                },
                WalkScope::Request,
                |_| Some(CoveredExactKey { index_id: idx.id, key: key_acme.clone() }),
                |_, _, _| Ok(()),
            )
            .unwrap();
        assert!(matches!(bailed_mk, CoveredExactPageOutcome::Fallback(_)));
    }
}
