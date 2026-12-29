//! Sorting and projection — the two things that shape a result set after
//! filtering has decided its membership.

use bson::{Bson, Document};
use kimmy_core::cmp::canonical_cmp;
use kimmy_core::limits::check_path_names;
use kimmy_core::{Error, Result};
use std::cmp::Ordering;
use std::collections::{BTreeSet, BinaryHeap, HashMap};

use crate::aggregate::{self, Limits};
use crate::budget::{Lease, held_bytes, held_bytes_bson};
use crate::expr::Holding;
use crate::filter::{self, ArrayPosition, Filter};
use crate::path;
use crate::update::Update;

/// The `_id` field, which projection treats specially.
pub(crate) const ID_FIELD: &str = "_id";

// ---------------------------------------------------------------------------
// Sort
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SortKey {
    pub path: String,
    pub descending: bool,
    /// The value at `path` is compared whole, with [`canonical_cmp`]: an array is not read by
    /// its least or greatest element and an empty array is not below `null`. Set at parse on
    /// the one key of a sort specification that is exactly `{_id: 1}` or `{_id: -1}`: the
    /// reference compares whole values then, wherever the `_id` came from (q7s4j: `$group`,
    /// `$sortByCount`, `$replaceWith`, `$project`, `$addFields`, `$set`, with any stages
    /// between), and reads every other specification by the least or greatest element.
    pub whole: bool,
}

impl SortKey {
    /// A key that reads its path as a sort does, with the least or greatest element of an array.
    pub fn new(path: impl Into<String>, descending: bool) -> Self {
        SortKey { path: path.into(), descending, whole: false }
    }
}

/// Parse a sort specification like `{age: -1, name: 1}`.
///
/// A specification whose only key is `_id` marks it [`SortKey::whole`], wherever the `_id` came
/// from and whatever stages lie between (q7s4j, 147 cases): every other specification, one
/// with a second key included, reads an array by its least or greatest element.
pub fn parse_sort(doc: &Document) -> Result<Vec<SortKey>> {
    let mut keys = doc
        .iter()
        .map(|(path, direction)| {
            let Some(descending) = direction_of(direction) else {
                return Err(Error::InvalidQuery(format!(
                    "sort direction for {path:?} must be 1 or -1"
                )));
            };
            check_path_names(path).map_err(|why| Error::InvalidQuery(format!("sort: {why}")))?;
            Ok(SortKey::new(path.clone(), descending))
        })
        .collect::<Result<Vec<_>>>()?;
    if let [key] = keys.as_mut_slice()
        && key.path == ID_FIELD
    {
        key.whole = true;
    }
    Ok(keys)
}

/// Whether a sort direction is descending: `Some(false)` for `1`, `Some(true)`
/// for `-1`, in any numeric type that holds the value, and `None` for anything
/// else.
pub fn direction_of(direction: &Bson) -> Option<bool> {
    match direction {
        Bson::Int32(1) | Bson::Int64(1) | Bson::Double(1.0) => Some(false),
        Bson::Int32(-1) | Bson::Int64(-1) | Bson::Double(-1.0) => Some(true),
        // A decimal direction by its value, as `1.0` and `-1.0` are.
        Bson::Decimal128(d) if kimmy_core::decimal::whole_number(d) == Some(1) => Some(false),
        Bson::Decimal128(d) if kimmy_core::decimal::whole_number(d) == Some(-1) => Some(true),
        _ => None,
    }
}

/// Compare two documents by a sort specification.
///
/// A document missing the sort field sorts as though it held `null`, which is
/// what puts absent values at one end rather than in arbitrary positions.
///
/// **Never refuses.** A position inside an array beside a document element holding a field of
/// that name (16746, below) is read as the position here. The callers that refuse it take their
/// keys eagerly with [`sort_keys`], and this is for the ones that do not (and for the tests'
/// oracle).
pub fn compare(keys: &[SortKey], a: &Document, b: &Document) -> Ordering {
    let vector = |doc| {
        sort_vector(keys, doc, path::OnAmbiguous::Ignore, false, None)
            .unwrap_or_else(|_| vec![Bson::Null; keys.len()])
    };
    let (va, vb) = (vector(a), vector(b));
    compare_keys(keys, &va, &vb)
}

/// The values a document sorts by, one per key, in `keys` order.
///
/// What [`compare`] reads out of a document, taken once and kept — so a
/// bounded sort can rank a match without holding the document it came from
/// (ADR-150). A missing path yields `Null` here exactly as it does there, so
/// the vector is always as long as `keys` and the two comparisons line up
/// position for position.
///
/// **Refuses with the reference's 16746** ("Ambiguous field name found in array (do not use
/// numeric field names in embedded elements in an array)") when a key's path has a position
/// inside an array one of whose direct elements is a document holding a field of that name
/// (q7s3g 133; q7s3j 151, 152, 155, 191, 192). The check is made on the documents the sort reads,
/// each in full before any comparison, so a caller that takes the keys of every candidate first
/// refuses whenever the reference does. A position past the end of the array never refuses
/// (q7s3j 157-186).
pub fn sort_keys(keys: &[SortKey], doc: &Document) -> Result<Vec<Bson>> {
    sort_vector(keys, doc, path::OnAmbiguous::Error, true, Some(&mut Holding::default()))
}

/// [`sort_keys`] of a document that will be compared by [`compare`], which takes the keys of two
/// documents again each time and cannot be refused: there has to be the memory for both now.
pub fn check_comparable(keys: &[SortKey], doc: &Document) -> Result<()> {
    let mut held = Holding::default();
    let sort = sort_vector(keys, doc, path::OnAmbiguous::Error, true, Some(&mut held))?;
    held.hold_read(&sort)?;
    held.hold_read(&sort)
}

/// The values a document sorts by, one per key: each key's own value ([`key_value`]) unless two
/// keys read **one array together**, and then the document's key is **one tuple**, the
/// per-element tuple that sorts first under the whole pattern with its directions (q7s4k (d):
/// `a.x, a.y` over `a: [{x: 1, y: 2}, {x: 3, y: 0}]` is `(1, 2)`, `a.y, a.x` is `(0, 3)`; (g):
/// `a.0, a` over `a: [0, 9]` is `(0, 0)`). A single key, and keys of which at most one reads an
/// array, are each key's own least or greatest value, as before.
///
/// Two keys that meet **different arrays** of the document are **parallel**, refused when
/// `refuse` is set (q7s4k: code 2, "cannot sort with keys that are parallel arrays"); see
/// [`walk_tuples`]. One walk serves `find`'s sort and the `$sort` stage.
fn sort_vector(
    keys: &[SortKey],
    doc: &Document,
    on_ambiguous: path::OnAmbiguous,
    refuse: bool,
    mut held: Option<&mut Holding>,
) -> Result<Vec<Bson>> {
    let mut own: Vec<Bson> = Vec::with_capacity(keys.len());
    // Each key holds a copy of its value, and a document of documents has a field at each level
    // that holds most of it: a key for each would be a hundred copies of the document.
    for (n, key) in keys.iter().enumerate() {
        let value = key_value(doc, key, on_ambiguous)?;
        if n + 1 < keys.len()
            && let Some(held) = held.as_deref_mut()
        {
            held.hold_read(std::slice::from_ref(&value))?;
        }
        own.push(value);
    }
    if keys.len() < 2 || keys.iter().any(|key| key.whole) {
        return Ok(own);
    }
    let segments: Vec<Vec<&str>> = keys.iter().map(|key| key.path.split('.').collect()).collect();
    let states: Vec<PathState<'_, '_>> = segments
        .iter()
        .enumerate()
        .map(|(idx, segs)| PathState {
            idx,
            node: doc.get(segs[0]).map_or(Node::Missing, Node::At),
            rest: &segs[1..],
            whole: false,
        })
        .collect();
    let mut walk = Walk { keys, least: None, coupled: false };
    match walk_tuples(states, &mut walk) {
        Err(Parallel) if refuse => {
            Err(Error::InvalidQuery("cannot sort with keys that are parallel arrays".into()))
        }
        Err(Parallel) => Ok(own),
        Ok(()) if walk.coupled => {
            Ok(walk.least.expect("a walk yields a tuple").into_iter().cloned().collect())
        }
        Ok(()) => Ok(own),
    }
}

/// Whether a filter is exactly one key `_id` with a literal value: the one document it names is
/// read by its key and **sorted by nothing**, so a document whose sort keys are parallel arrays is
/// returned and not refused (q7s4k 103, 104; q7s4l: `find`, `findAndModify` and a `$match` that
/// stands first in a pipeline, with `$sort` right after it or only a `$skip` between). Any other
/// filter that selects the document is refused: `{_id: {$eq: v}}`, `{_id: {$in: [v]}}`,
/// `{_id: v, a: ...}`, `{$and: [{_id: v}]}` and `{_id: {$gte: v, $lte: v}}`.
///
/// The value is exempt of **every type but `null`** (q7s4m, 72 cases through the three routes): a
/// string, an ObjectId, an Int64, a Double (`2.5`, and `2.0` against a stored Int32 `2`), a
/// Decimal128, a boolean, a date, a document literal, a binary, a UUID, a `MinKey` and the empty
/// string answer the one document. Refused: `{_id: null}`, a regular expression in either
/// spelling (`/^s/`, `{$regex: ...}`) and an operator document (`{$eq: v}`, `{$in: [v]}`). An array
/// as the value (`[1, 2]`, `[]`, `[2]`) is read as a literal: it selects nothing and raises
/// nothing in the three routes, and `{_id: {}}` is exempt where `{_id: {$eq: {}}}` is refused
/// (q7s2z 13 to 27). The `find` and `findAndModify` handlers and the pipeline parser all call this
/// one function.
pub fn is_one_by_id(filter: &Document) -> bool {
    filter.len() == 1
        && match filter.get(ID_FIELD) {
            None | Some(Bson::Null | Bson::RegularExpression(_)) => false,
            Some(Bson::Document(value)) => !value.keys().any(|key| key.starts_with('$')),
            Some(_) => true,
        }
}

/// Where one key's path is in the document: not there, the value there, or the empty array a
/// path ended in (which a sort reads as [`empty_array_key`]).
#[derive(Clone, Copy)]
enum Node<'d> {
    Missing,
    Empty,
    At(&'d Bson),
}

/// One key's path, walked as far as it is: `rest` is what is left of it, and `whole` says the
/// node was reached by a position or is an element, so that an array there is a value to compare
/// whole and not an array to expand.
#[derive(Clone)]
struct PathState<'d, 's> {
    idx: usize,
    node: Node<'d>,
    rest: &'s [&'s str],
    whole: bool,
}

/// Two keys met different arrays.
struct Parallel;

struct Walk<'k, 'd> {
    keys: &'k [SortKey],
    /// The tuple that sorts first of those met so far, one value of the document per key, and
    /// the first of those that tie. There is a tuple for each element of the array the keys read
    /// together, and each holds the values of the keys beside it too: they are not copied, or a
    /// large field beside a long array would take the memory of the node.
    least: Option<Vec<&'d Bson>>,
    /// Two keys expanded one array together.
    coupled: bool,
}

impl<'d> Walk<'_, 'd> {
    fn meet(&mut self, tuple: Vec<&'d Bson>) {
        let before = |least: &[&Bson]| {
            for ((key, new), held) in self.keys.iter().zip(&tuple).zip(least) {
                // The value of a key that is not in the array is one value in every tuple.
                if std::ptr::eq(*new, *held) {
                    continue;
                }
                let ordering = sort_cmp(new, held);
                if ordering != Ordering::Equal {
                    return (ordering == Ordering::Less) != key.descending;
                }
            }
            false
        };
        if self.least.as_deref().is_none_or(before) {
            self.least = Some(tuple);
        }
    }
}

impl<'d, 's> PathState<'d, 's> {
    /// Follow the path through sub-documents until it meets an array, ends or is lost.
    fn descend(&mut self) {
        while let Some((head, rest)) = self.rest.split_first() {
            match self.node {
                Node::At(Bson::Document(doc)) => {
                    self.node = doc.get(*head).map_or(Node::Missing, Node::At);
                    self.rest = rest;
                    self.whole = false;
                }
                Node::At(Bson::Array(_)) => return,
                _ => {
                    self.node = Node::Missing;
                    self.rest = &[];
                }
            }
        }
    }

    /// The array this path has met, if it has: in the middle of the path, or at its end when it
    /// was not reached by a position.
    fn array(&self) -> Option<&'d Bson> {
        match self.node {
            Node::At(node)
                if matches!(node, Bson::Array(_)) && (!self.rest.is_empty() || !self.whole) =>
            {
                Some(node)
            }
            _ => None,
        }
    }

    /// Whether the path goes through the elements of the array it met: it ends there, or its
    /// next segment names a field. A position picks one element, whatever the others are.
    fn expands(&self) -> bool {
        self.rest.first().is_none_or(|head| path::read_position(head).is_none())
    }

    /// The path inside `element` of an array (`None`: the array is empty, or the path picks its
    /// element by a position).
    fn enter(&self, items: &'d [Bson], element: Option<&'d Bson>) -> Self {
        let mut next = self.clone();
        match self.rest.split_first() {
            None => {
                next.node = match element {
                    Some(element) => Node::At(element),
                    None => Node::Empty,
                };
                next.whole = true;
            }
            Some((head, rest)) => match path::read_position(head) {
                Some(position) => {
                    next.node = items.get(position).map_or(Node::Missing, Node::At);
                    next.rest = rest;
                    next.whole = true;
                }
                None => {
                    next.node = match element {
                        Some(element @ Bson::Document(_)) => Node::At(element),
                        _ => Node::Missing,
                    };
                    next.whole = false;
                }
            },
        }
        next
    }
}

/// The tuples of a document's keys, walked together level by level: each path goes through
/// sub-documents until it meets an array or ends. Two paths that meet **different** arrays of the
/// document at one level are parallel, empty arrays included and a position or not. Paths that
/// meet **one** array are expanded together, element by element, and the walk goes on inside each
/// element with what is left of them: arrays in different elements are not parallel
/// (q7s4k (b) to (g)).
fn walk_tuples<'d>(
    mut states: Vec<PathState<'d, '_>>,
    walk: &mut Walk<'_, 'd>,
) -> std::result::Result<(), Parallel> {
    for state in &mut states {
        state.descend();
    }
    let mut met: Option<&Bson> = None;
    for state in &states {
        if let Some(array) = state.array() {
            match met {
                None => met = Some(array),
                Some(seen) if std::ptr::eq(seen, array) => {}
                Some(_) => return Err(Parallel),
            }
        }
    }
    let (Some(array), Some(Bson::Array(items))) = (met, met) else {
        static EMPTY: std::sync::LazyLock<Bson> = std::sync::LazyLock::new(empty_array_key);
        let mut tuple = vec![&Bson::Null; walk.keys.len()];
        for state in &states {
            tuple[state.idx] = match state.node {
                Node::Missing => &Bson::Null,
                Node::Empty => &EMPTY,
                Node::At(value) => value,
            };
        }
        walk.meet(tuple);
        return Ok(());
    };
    let on: Vec<usize> = (0..states.len())
        .filter(|&at| states[at].array().is_some_and(|other| std::ptr::eq(other, array)))
        .collect();
    let expanding = on.iter().any(|&at| states[at].expands());
    let elements: Vec<Option<&Bson>> =
        if expanding && !items.is_empty() { items.iter().map(Some).collect() } else { vec![None] };
    walk.coupled |= expanding && on.len() >= 2;
    for element in elements {
        let next: Vec<PathState<'_, '_>> = states
            .iter()
            .enumerate()
            .map(
                |(at, state)| {
                    if on.contains(&at) { state.enter(items, element) } else { state.clone() }
                },
            )
            .collect();
        walk_tuples(next, walk)?;
    }
    Ok(())
}

/// The value one key sorts a document by: [`sort_value`], or the whole `_id` for a key marked
/// [`SortKey::whole`] (`null` when there is none).
fn key_value(doc: &Document, key: &SortKey, on_ambiguous: path::OnAmbiguous) -> Result<Bson> {
    if key.whole {
        return Ok(doc.get(ID_FIELD).cloned().unwrap_or(Bson::Null));
    }
    sort_value(doc, &key.path, key.descending, on_ambiguous)
}

/// The keys of one element of the array `$sortArray` and `$push`'s `$sort` order, which are
/// not a sort key's: **never refused** (q7s3j 187-209), and read from the element as a path
/// into it. A segment of digits is a position and only a position; a name is not looked up
/// through an array; and the value the path ends at is compared whole, an array as an array,
/// where a sort key takes the least of its elements. A path that reaches nothing is `null`. An
/// empty array is an array like another, compared whole: after every number and before the other
/// arrays ascending, the exact reverse descending (`$push` with `$sort`: q7s3m0041, q7s3m0042).
/// The place below the numbers that [`empty_array_key`] gives it is a `find` sort's and a `$sort`
/// stage's only. One function serves `$sortArray` and `$push`, and both are recorded: q7s4p 1 to
/// 16 (an empty array, `null` and a missing key, and nested empties, both directions; the ties
/// keep their input order, as the stable sorts with a reversed comparison do).
///
/// The values are the element's own and not copies, which many keys into one large value would
/// be many of.
pub fn element_sort_keys<'a>(keys: &[SortKey], doc: &'a Document) -> Vec<&'a Bson> {
    keys.iter().map(|key| element_sort_value(doc, &key.path)).collect()
}

fn element_sort_value<'a>(doc: &'a Document, field_path: &str) -> &'a Bson {
    let mut segments = field_path.split('.');
    let mut current: Option<&Bson> = segments.next().and_then(|first| doc.get(first));
    for segment in segments {
        current = match current {
            Some(Bson::Document(inner)) => inner.get(segment),
            Some(Bson::Array(items)) => {
                path::read_position(segment).and_then(|position| items.get(position))
            }
            _ => None,
        };
    }
    current.unwrap_or(&Bson::Null)
}

/// [`compare`], over values already taken by [`sort_keys`].
///
/// The same ordering, arrived at from the same values: [`sort_cmp`] on each
/// key in turn, reversed where the key is descending, `Equal` when every key
/// agrees. A vector shorter than `keys` — which nothing this crate produces
/// can be — compares as though the missing keys were absent from both sides.
pub fn compare_keys<T: std::borrow::Borrow<Bson>>(keys: &[SortKey], a: &[T], b: &[T]) -> Ordering {
    for (i, key) in keys.iter().enumerate() {
        let (Some(va), Some(vb)) = (a.get(i), b.get(i)) else { break };
        let ordering = sort_cmp(va.borrow(), vb.borrow());
        if ordering != Ordering::Equal {
            return if key.descending { ordering.reverse() } else { ordering };
        }
    }
    Ordering::Equal
}

/// The value a document sorts by for one key.
///
/// When a path resolves to several values (because it passes through an array) the
/// document sorts by one of them: the **smallest** for an ascending key and the
/// **largest** for a descending one, as the reference's sort does. So `{a: [0, 5]}`
/// sorts before `{a: 3}` ascending (by 0) and before it descending too (by 5).
///
/// **An empty array that a path reaches is the lowest key but `MinKey`**: below `null`, which
/// a missing field and `[null]` sort as, and above a `MinKey`, in both directions (q7s3c0001
/// and c0002, q7s3f0274 to f0281). It is the path's own value that counts, wherever the path
/// leads and whether by name or by position: `a` over `a: []`, `a.b` over `a: [{b: []}]`. An
/// empty array that is an *element* of the array the path reaches is an array like another
/// (`a` over `a: [[]]` or `[[1], []]`), and sorts at the rank arrays hold, by the arrays' own
/// order, where `[]` is the least. `canonical_cmp` and the order of an index are not changed:
/// the key of an empty array is [`empty_array_key`], which [`sort_cmp`] places.
///
/// **The candidates** (the resolver rule, q7s3-resolver-rule.md 2(b)): every value the path
/// reaches; a `null` for a document lacking the next field and for every element of an array on
/// the path that is not a document (a scalar, a `null` or a nested array: q7s3f 27, 31, q7s3g
/// 93-96); a `null` if there is nothing else. A leaf array is expanded one level, unless a
/// position reached it, which keeps it whole (q7s3f 282, q7s3g 107). A position inside the array
/// is that element only and never a field of that name, and refuses when one is held (see
/// [`sort_keys`]); past the end it names a field of each element (q7s3j 157-186).
fn sort_value(
    doc: &Document,
    field_path: &str,
    descending: bool,
    on_ambiguous: path::OnAmbiguous,
) -> Result<Bson> {
    let rule = path::Rule { mode: path::Mode::Key, on_ambiguous, positions: path::Positions::Read };
    let walked = path::walk_document(doc, field_path, rule)
        .map_err(|clash| Error::InvalidQuery(clash.to_string()))?;
    let empty = empty_array_key();
    let null = Bson::Null;
    // Flatten a terminal array so that sorting by an array field orders by its
    // elements rather than by the array as a whole.
    let mut candidates: Vec<&Bson> = Vec::new();
    for (value, by_position) in &walked.values {
        match value {
            Bson::Array(items) if items.is_empty() => candidates.push(&empty),
            Bson::Array(items) if !by_position => candidates.extend(items.iter()),
            other => candidates.push(other),
        }
    }
    if walked.lacked || candidates.is_empty() {
        candidates.push(&null);
    }
    let pick = |a: &&Bson, b: &&Bson| sort_cmp(a, b);
    let best = if descending {
        candidates.into_iter().max_by(pick)
    } else {
        candidates.into_iter().min_by(pick)
    };
    Ok(best.cloned().unwrap_or(Bson::Null))
}

/// What a sort holds for an empty array that a path reaches: an array no value is, so that it
/// is never taken for an element or a stored value, which [`sort_cmp`] places between `MinKey`
/// and `null`. It is still an array to anything that reads the keys apart from the order.
fn empty_array_key() -> Bson {
    Bson::Array(vec![Bson::Undefined, Bson::MinKey, Bson::Undefined, Bson::MaxKey])
}

fn is_empty_array_key(value: &Bson) -> bool {
    matches!(value, Bson::Array(items)
        if matches!(items.as_slice(),
            [Bson::Undefined, Bson::MinKey, Bson::Undefined, Bson::MaxKey]))
}

/// The order of two sort keys: [`canonical_cmp`], except that an [`empty_array_key`] is above a
/// `MinKey` and below everything else, another empty array key excepted, which it equals.
fn sort_cmp(a: &Bson, b: &Bson) -> Ordering {
    match (is_empty_array_key(a), is_empty_array_key(b)) {
        (false, false) => canonical_cmp(a, b),
        (true, true) => Ordering::Equal,
        (true, false) => {
            if matches!(b, Bson::MinKey) {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, true) => {
            if matches!(a, Bson::MinKey) {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
    }
}

/// Sort documents in place.
///
/// Every value has a place in the canonical order, a `Decimal128` among the
/// numbers by its exact value, so there is no document this can fail to place.
pub fn sort(keys: &[SortKey], docs: &mut [Document]) {
    if keys.is_empty() {
        return;
    }
    docs.sort_by(|a, b| compare(keys, a, b));
}

/// The documents per run [`sort_until_deadline`] sorts between two looks at the clock.
pub(crate) const SORT_RUN: usize = 4096;

/// [`sort`] that can be stopped by the request's deadline (ADR-266): the same order,
/// stable, and `Err(DeadlineExceeded)` once this thread's deadline has passed.
///
/// A comparison sort cannot be interrupted from its comparator (a comparator that
/// changes its answer part way is not one, and the standard sort may panic on it), so
/// the sort is done in steps with a look at the clock between them: the keys are read
/// once per document ([`sort_keys`], which [`compare_keys`] orders exactly as [`compare`]
/// does), the documents are sorted in runs of [`SORT_RUN`] with the standard stable
/// sort, and the runs are merged pairwise, stably, a tick per document merged. A run
/// takes milliseconds, so the deadline is seen within that.
///
/// Takes and returns the documents, because a stop leaves nothing worth keeping.
///
/// **Never refuses** a position beside a field of that name (16746): `$sortByCount` sorts by
/// its own `count`. The stages that refuse it use [`sort_charging_keys`].
pub fn sort_until_deadline(keys: &[SortKey], docs: Vec<Document>) -> Result<Vec<Document>> {
    sort_keyed(keys, docs, None, path::OnAmbiguous::Ignore)
}

/// [`sort_until_deadline`] that charges the sort keys it holds to `held` (ADR-269) as it reads
/// them: the vector of each document and the values in it, as the heap of [`TopK`] charges
/// them, so a `$sort` that keeps everything and one that keeps the first documents agree on
/// what a key costs. The documents are not charged here; the stage that holds them has
/// charged them. A refusal ends the sort at the document whose keys pass the limit.
///
/// The `$sort` stage's own, which **refuses** a position beside a field of that name with the
/// reference's 16746 ([`sort_keys`]), the keys of every document taken before any is compared.
pub fn sort_charging_keys(
    keys: &[SortKey],
    docs: Vec<Document>,
    held: &mut Lease,
) -> Result<Vec<Document>> {
    sort_keyed(keys, docs, Some(held), path::OnAmbiguous::Error)
}

fn sort_keyed(
    keys: &[SortKey],
    docs: Vec<Document>,
    mut held: Option<&mut Lease>,
    on_ambiguous: path::OnAmbiguous,
) -> Result<Vec<Document>> {
    if keys.is_empty() {
        return Ok(docs);
    }
    let mut ticker = kimmy_core::deadline::Ticker::new();
    let mut keyed: Vec<(Vec<Bson>, Document)> = Vec::with_capacity(docs.len());
    for doc in docs {
        ticker.tick()?;
        let refuse = matches!(on_ambiguous, path::OnAmbiguous::Error);
        let sort = sort_vector(keys, &doc, on_ambiguous, refuse, Some(&mut Holding::default()))?;
        if let Some(held) = held.as_deref_mut() {
            held.charge(keys_bytes(&sort))?;
        }
        keyed.push((sort, doc));
    }
    let sorted = sort_by_until_deadline(keyed, |a, b| compare_keys(keys, &a.0, &b.0))?;
    Ok(sorted.into_iter().map(|(_, doc)| doc).collect())
}

/// What the sort keys of one document are charged: the vector and the values in it.
fn keys_bytes(sort: &[Bson]) -> usize {
    sort.iter()
        .fold(std::mem::size_of::<Vec<Bson>>(), |sum, key| sum.saturating_add(held_bytes_bson(key)))
}

/// Sort `items` by `order`, stably, as the standard sort does, and stop with
/// `Err(DeadlineExceeded)` once this thread's deadline has passed: in runs of [`SORT_RUN`], a
/// look at the clock before each, and then the runs merged ([`merge_runs`]). For whatever is as
/// long as a stage's input.
pub fn sort_by_until_deadline<T>(
    mut items: Vec<T>,
    order: impl Fn(&T, &T) -> Ordering,
) -> Result<Vec<T>> {
    sort_runs(&mut items, &order)?;
    merge_runs(items, SORT_RUN, order)
}

/// Sort `items` in runs of [`SORT_RUN`], a look at the clock before each.
fn sort_runs<T>(items: &mut [T], order: impl Fn(&T, &T) -> Ordering) -> Result<()> {
    for run in items.chunks_mut(SORT_RUN) {
        kimmy_core::deadline::check()?;
        run.sort_by(&order);
    }
    Ok(())
}

/// Merge the sorted runs of `width` items that `items` is made of, pairwise and stably, until
/// it is one run; a tick per item merged. Runs that follow one another in order already (an
/// input that arrived sorted) are one run as they are.
fn merge_runs<T>(
    mut items: Vec<T>,
    mut width: usize,
    order: impl Fn(&T, &T) -> Ordering,
) -> Result<Vec<T>> {
    let mut ticker = kimmy_core::deadline::Ticker::new();
    let total = items.len();
    if (width..total).step_by(width).all(|at| order(&items[at - 1], &items[at]).is_le()) {
        return Ok(items);
    }
    while width < total {
        let mut merged = Vec::with_capacity(total);
        let mut rest = items.into_iter();
        loop {
            let left: Vec<_> = rest.by_ref().take(width).collect();
            if left.is_empty() {
                break;
            }
            let right: Vec<_> = rest.by_ref().take(width).collect();
            let (mut left, mut right) = (left.into_iter().peekable(), right.into_iter().peekable());
            loop {
                ticker.tick()?;
                // The right side goes first only when strictly less: ties keep the
                // left (earlier) item first, which is what makes the sort stable.
                let take_right = match (left.peek(), right.peek()) {
                    (Some(l), Some(r)) => order(r, l) == Ordering::Less,
                    (None, Some(_)) => true,
                    (Some(_), None) => false,
                    (None, None) => break,
                };
                let next = if take_right { right.next() } else { left.next() };
                merged.extend(next);
            }
        }
        items = merged;
        width = width.saturating_mul(2);
    }
    Ok(items)
}

/// The first documents of a sort, taken as the documents arrive (ADR-270): a `$sort` followed
/// by `$limit n`, with an optional `$skip m` between, needs the first `m + n` documents in
/// the order [`sort_until_deadline`] gives and no others, so it keeps those and not its input.
///
/// A heap of at most `keep` documents ordered by their sort keys and then by the order they
/// arrived in, which is the order a stable sort leaves equal keys in: what it holds at the
/// end, least first, is the first `keep` documents of the stable sort of everything offered,
/// ties included. What it holds is charged to a lease as it grows (ADR-269): a document when
/// it is kept and its keys with it, given back when the heap turns it out.
pub struct TopK<'k> {
    keys: &'k [SortKey],
    keep: usize,
    heap: BinaryHeap<Ranked<'k>>,
    /// How many documents have been offered, which is the arrival index of the next.
    arrived: usize,
    /// The most documents the heap has held at once.
    peak: usize,
}

/// One document the heap holds: what ranks it, and the bytes it is charged.
struct Ranked<'k> {
    keys: &'k [SortKey],
    sort: Vec<Bson>,
    /// The place it arrived in, which breaks a tie between equal keys.
    at: usize,
    bytes: usize,
    doc: Document,
}

impl Ord for Ranked<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_keys(self.keys, &self.sort, &other.sort).then_with(|| self.at.cmp(&other.at))
    }
}

impl PartialOrd for Ranked<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Ranked<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Ranked<'_> {}

impl<'k> TopK<'k> {
    /// A heap that keeps the first `keep` documents of the order `keys` gives.
    pub fn new(keys: &'k [SortKey], keep: usize) -> Self {
        TopK { keys, keep, heap: BinaryHeap::new(), arrived: 0, peak: 0 }
    }

    /// The documents held now.
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Whether it holds none.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// The most documents it has held at once: never more than `keep`.
    pub fn peak(&self) -> usize {
        self.peak
    }

    /// One more document, in arrival order. It is kept if it is before the last of the
    /// `keep` the heap holds (one that sorts equal to it arrived earlier, and so stays before
    /// it), and it then turns that one out; the bytes of the one kept are charged to `held`
    /// and the one turned out given back. The heap never holds more than `keep`, and is held
    /// to `max_documents` as it fills, when the caller set one.
    pub fn offer(&mut self, doc: Document, held: &mut Lease, limits: &Limits) -> Result<()> {
        let at = self.arrived;
        self.arrived += 1;
        if self.keep == 0 {
            return Ok(());
        }
        // Taken before anything is compared, and refused as a `$sort` stage refuses.
        let sort = sort_keys(self.keys, &doc)?;
        let full = self.heap.len() == self.keep;
        if full {
            let last = self.heap.peek().expect("a heap that is full holds a document");
            if compare_keys(self.keys, &sort, &last.sort) != Ordering::Less {
                return Ok(());
            }
        } else {
            aggregate::check_limit("$sort", self.heap.len() + 1, limits)?;
        }
        let bytes = held_bytes(&doc).saturating_add(keys_bytes(&sort));
        held.charge(bytes)?;
        let entry = Ranked { keys: self.keys, sort, at, bytes, doc };
        if full {
            let mut last = self.heap.peek_mut().expect("a heap that is full holds a document");
            let turned_out = std::mem::replace(&mut *last, entry);
            // Put back in its place when the guard drops.
            drop(last);
            held.release(turned_out.bytes);
        } else {
            self.heap.push(entry);
            self.peak = self.peak.max(self.heap.len());
        }
        Ok(())
    }

    /// The documents held, least first: the first `keep` of the stable sort of every document
    /// offered. As many as memory holds, so it is a sort the request's deadline can stop.
    pub fn into_sorted(self) -> Result<Vec<Document>> {
        let sorted = sort_by_until_deadline(self.heap.into_vec(), Ranked::cmp)?;
        Ok(sorted.into_iter().map(|ranked| ranked.doc).collect())
    }
}

// ---------------------------------------------------------------------------
// Projection
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Projection {
    /// Keep only these paths.
    Include(ProjectionPaths),
    /// Keep everything except these paths.
    Exclude(ProjectionPaths),
}

/// A projection's paths, as the tree [`project`] walks.
///
/// The tree is built once, when the projection is made, and every document
/// the request shapes walks the same one: building it per document cost a
/// projection naming hundreds of fields more than the shaping itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionPaths {
    tree: PathTree,
}

impl From<Vec<String>> for ProjectionPaths {
    fn from(listed: Vec<String>) -> Self {
        ProjectionPaths { tree: PathTree::of(&listed) }
    }
}

/// Parse a projection like `{name: 1, age: 1}` or `{secret: 0}`.
///
/// Inclusion and exclusion cannot be mixed, because the result would be
/// ambiguous about what to do with unnamed fields. `_id` is the documented
/// exception: it may be excluded alongside inclusions.
pub fn parse_projection(doc: &Document) -> Result<Option<Projection>> {
    if doc.is_empty() {
        return Ok(None);
    }

    let mut include = Vec::new();
    let mut exclude = Vec::new();

    for (path, flag) in doc {
        let keep = match flag {
            Bson::Int32(0) | Bson::Int64(0) | Bson::Double(0.0) | Bson::Boolean(false) => false,
            // A decimal flag reads as the number it is, as a double does: zero
            // excludes, anything else includes.
            Bson::Decimal128(d)
                if kimmy_core::decimal::decode(d) == kimmy_core::decimal::Decimal::Zero =>
            {
                false
            }
            Bson::Int32(_)
            | Bson::Int64(_)
            | Bson::Double(_)
            | Bson::Decimal128(_)
            | Bson::Boolean(true) => true,
            // `{items: {$slice: 3}}`, `{items: {$elemMatch: {...}}}`: a
            // projection operator, which this projection language does not
            // have. Named, so the refusal says what was asked for rather than
            // leaving a reader to work out why an object is not "0 or 1".
            Bson::Document(spec) if spec.keys().any(|k| k.starts_with('$')) => {
                let operator = spec.keys().find(|k| k.starts_with('$')).expect("checked");
                return Err(Error::InvalidQuery(format!(
                    "projection operator {operator} is not supported for {path:?}; \
                     a projection value must be 0 or 1"
                )));
            }
            _ => {
                return Err(Error::InvalidQuery(format!(
                    "projection value for {path:?} must be 0 or 1"
                )));
            }
        };
        if keep {
            include.push(path.clone());
        } else {
            exclude.push(path.clone());
        }
    }

    // `_id: 0` alongside inclusions is the one legal mix.
    let excludes_only_id = exclude.len() == 1 && exclude[0] == ID_FIELD;
    if !include.is_empty() && !exclude.is_empty() && !excludes_only_id {
        return Err(Error::InvalidQuery(
            "a projection cannot mix inclusion and exclusion (except excluding _id)".into(),
        ));
    }

    if !include.is_empty() {
        // `_id` is included by default unless explicitly excluded.
        if !excludes_only_id && !include.iter().any(|p| p == ID_FIELD) {
            include.push(ID_FIELD.to_string());
        }
        return Ok(Some(Projection::Include(include.into())));
    }
    Ok(Some(Projection::Exclude(exclude.into())))
}

/// A find's projection: the ordinary one, and when `{"items.$": 1}` was
/// written, the array whose matched element is all that is kept (ADR-256).
///
/// `$` is a find feature. [`parse_projection`], which `$project` also uses,
/// still reads `items.$` as a field called `$`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FindProjection {
    projection: Projection,
    /// The array path of the one `<array>.$` entry, when there is one.
    positional: Option<String>,
}

impl FindProjection {
    /// Whether the projection asks for the matched element, and so needs the
    /// filter that matched the document.
    pub fn is_positional(&self) -> bool {
        self.positional.is_some()
    }

    /// The projection with no positional entry.
    pub fn plain(&self) -> Option<&Projection> {
        self.positional.is_none().then_some(&self.projection)
    }

    /// Shape `doc`, which `filter` matched. A positional projection keeps only
    /// the element the filter matched in its array.
    pub fn project(&self, filter: &Filter, doc: &Document) -> Result<Document> {
        let Some(array) = &self.positional else {
            return Ok(project(Some(&self.projection), doc));
        };
        let at = filter::position(filter, doc)?;
        self.project_at(at.as_ref(), doc, array)
    }

    /// The array path of a positional projection, `None` for an ordinary one.
    pub fn positional_array(&self) -> Option<&str> {
        self.positional.as_deref()
    }

    /// Whether `update` may run under this projection when the request
    /// returns the image from after the write (ADR-256).
    ///
    /// The element is the one the filter matched in the document as it was,
    /// at the same index in the document returned, so the index must still
    /// name that element. Only an update confined to the matched element
    /// through `$` (`items.$.qty`), or to fields unrelated to the array, keeps
    /// that true. An update that writes the array, an ancestor of it, or a
    /// descendant of it not reached through `$` (`items.0.qty`,
    /// `items.$[].qty`) is refused.
    pub fn check_update(&self, update: &Update) -> Result<()> {
        let Some(array) = &self.positional else {
            return Ok(());
        };
        if matches!(update, Update::Replace(_)) {
            return Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ cannot name an element of the document \
                 after a replacement, which replaces every element. Use returnDocument \
                 \"before\""
            )));
        }
        if matches!(update, Update::Pipeline(_)) {
            return Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ cannot name an element of the document \
                 after a pipeline update, which can rewrite every element. Use returnDocument \
                 \"before\""
            )));
        }
        match update.first_write_outside_matched(array) {
            None => Ok(()),
            Some(written) => Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ cannot name an element of the document \
                 after the update: the update writes {written:?}, which is {array:?}, a parent \
                 of it, or inside it other than through `$`. Use returnDocument \"before\", or \
                 an update confined to {array:?}.$ or to other fields"
            ))),
        }
    }

    /// Refuse, inside the write transaction, a `findAndModify` whose answer
    /// [`Self::project_owned`] would refuse after it, where `Err` writes nothing.
    /// `matched` is the image the filter matched and `returned` the one the
    /// request answers with: `matched` itself, or the image from after the write.
    /// For that one [`FindProjection::check_update`] has refused the updates that
    /// could move the index off the matched element; an index past the end of the
    /// array is still refused here, never answered with the whole array.
    ///
    /// It makes no copy of the document, which is in memory twice already, as it
    /// was and as the update leaves it.
    pub fn check_returned(
        &self,
        filter: &Filter,
        matched: &Document,
        returned: &Document,
    ) -> Result<()> {
        let Some(array) = &self.positional else {
            return Ok(());
        };
        let at = filter::position(filter, matched)?;
        let found = self.element(at.as_ref(), returned, array)?.is_some();
        if found && path::get_checked(returned, array).is_none() {
            // The array is not where a write to its path goes, and the projection says what is wrong with that.
            return self.project_at(at.as_ref(), returned, array).map(drop);
        }
        Ok(())
    }

    /// The element the filter matched in `matched`, for a positional projection.
    pub fn position(&self, filter: &Filter, matched: &Document) -> Result<Option<ArrayPosition>> {
        if self.positional.is_none() {
            return Ok(None);
        }
        filter::position(filter, matched)
    }

    /// Shape `returned`, a `findAndModify` answer that nothing else needs, when `at`
    /// is the element the filter matched ([`Self::position`]): the element is the one
    /// at the same index in `returned`. The document is not copied for it.
    pub fn project_owned(
        &self,
        at: Option<&ArrayPosition>,
        mut returned: Document,
    ) -> Result<Document> {
        if let Some(array) = &self.positional
            && let Some(kept) = self.element(at, &returned, array)?.cloned()
        {
            path::set(&mut returned, array, Bson::Array(vec![kept]))
                .map_err(Error::InvalidQuery)?;
        }
        Ok(project(Some(&self.projection), &returned))
    }

    /// The answer of a `findAndModify`, as it is checked before the write and made after it.
    #[cfg(test)]
    pub(crate) fn project_returned(
        &self,
        filter: &Filter,
        matched: &Document,
        returned: &Document,
    ) -> Result<Document> {
        let checked = self.check_returned(filter, matched, returned);
        let answer = self
            .position(filter, matched)
            .and_then(|at| self.project_owned(at.as_ref(), returned.clone()));
        let refused = |e: &Error| e.to_string();
        assert_eq!(checked.as_ref().err().map(refused), answer.as_ref().err().map(refused));
        answer
    }

    fn project_at(
        &self,
        at: Option<&ArrayPosition>,
        doc: &Document,
        array: &str,
    ) -> Result<Document> {
        match self.element(at, doc, array)? {
            None => Ok(project(Some(&self.projection), doc)),
            Some(_) => self.project_owned(at, doc.clone()),
        }
    }

    /// The element of `array` in `doc` that the filter matched `at`, or `None` where the document has no such array.
    fn element<'a>(
        &self,
        at: Option<&ArrayPosition>,
        doc: &'a Document,
        array: &str,
    ) -> Result<Option<&'a Bson>> {
        // A document with no value at the array's path is returned without the field, as the
        // reference does (q7s3g 291, id 7). One that has the array and no element recorded is
        // still refused below (q7s3g 296, 306).
        if at.is_none() && path::resolve(doc, array).is_empty() {
            return Ok(None);
        }
        let at = self.check_position(at, array)?;
        let kept = match path::resolve(doc, array).first() {
            Some(Bson::Array(items)) => items.get(at.index),
            _ => None,
        };
        // The position was found in a document with this array, so the
        // element is there; anything else is refused rather than answered
        // with the whole array.
        let Some(kept) = kept else {
            return Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ found no element at index {} of \
                 {array:?}",
                at.index
            )));
        };
        Ok(Some(kept))
    }

    /// The position, when the filter matched an element of `array`.
    fn check_position<'a>(
        &self,
        at: Option<&'a ArrayPosition>,
        array: &str,
    ) -> Result<&'a ArrayPosition> {
        let Some(at) = at else {
            return Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ needs the query to have matched an \
                 element of that array (the filter must match on an array field)"
            )));
        };
        if at.path != array {
            return Err(Error::InvalidQuery(format!(
                "the positional projection {array:?}.$ names an array the query did not match \
                 on: it matched an element of {:?}",
                at.path
            )));
        }
        Ok(at)
    }
}

/// Parse a find's projection, which may carry one `<array>.$: 1` entry.
///
/// The entry must be an inclusion at the end of a path, alone for its array:
/// `items.$.sku` is not a path, `items.$: 0` excludes nothing a projection
/// could keep, and `items` or `items.sku` beside `items.$` would name the same
/// array twice. The refusals of [`parse_projection`] stand, so an exclusion
/// beside it is the mix of both kinds it already refuses. A filter that is
/// empty cannot have matched an element, so [`FindProjection::project`] has
/// nothing to keep for it; the caller says so before reading any document.
pub fn parse_find_projection(doc: &Document) -> Result<Option<FindProjection>> {
    for name in doc.keys() {
        check_field_path("projection field", name)?;
    }
    let positional: Vec<&String> =
        doc.keys().filter(|path| path::segments(path).contains(&"$")).collect();
    let Some(entry) = positional.first() else {
        return Ok(parse_projection(doc)?
            .map(|projection| FindProjection { projection, positional: None }));
    };
    let refuse =
        |why: &str| Err(Error::InvalidQuery(format!("positional projection {entry:?}: {why}")));
    if positional.len() > 1 {
        return refuse("a projection may have one `$` entry");
    }
    let segments = path::segments(entry);
    if segments.last() != Some(&"$") || segments.iter().filter(|s| **s == "$").count() > 1 {
        return refuse("`$` is valid only as the last segment of a path, as in `items.$`");
    }
    if segments.len() == 1 {
        return refuse("`$` must follow the path of an array");
    }
    if !matches!(&doc[entry.as_str()], v if is_inclusion_flag(v)) {
        return refuse("the value must be 1, because `$` includes the matched element");
    }
    let array = segments[..segments.len() - 1].join(".");
    for other in doc.keys().filter(|k| *k != *entry) {
        let (a, b) = (path::segments(other), path::segments(&array));
        if a.starts_with(&b) || b.starts_with(&a) {
            return refuse("the array is also named by another projection entry");
        }
    }
    let mut named = doc.clone();
    named.remove(entry.as_str());
    named.insert(array.clone(), 1);
    // The entry is an inclusion, so a mix with an exclusion is the refusal
    // `parse_projection` already makes.
    let projection = parse_projection(&named)?.expect("one entry was kept");
    Ok(Some(FindProjection { projection, positional: Some(array) }))
}

/// Refuse a projection field name that is no path: the empty name, a path that ends in a `.`, an
/// empty segment (`.a`, `a..b`) and a segment that starts with a `$`, in an inclusion and an
/// exclusion alike (q7s3d0047 to d0051, q7s3d.out:416 to 455, and q7s3i.jsonl lines 187 to 228:
/// code 40352, 40353, 15998 and 16410). A segment that is exactly `$` is the positional operator,
/// which [`parse_find_projection`] reads. A `$` inside or at the end of a segment is a name, and
/// so is the segment `$ref`, which the reference accepts (`a.$ref`, `a.b$`: lines 208 to 210 and
/// 217 to 219). A `$ref` as the first segment is UNRECORDED and is accepted too.
///
/// `what` names the place in the message (`projection field`, `$sort key`): the stage parsers of
/// `aggregate` refuse the same names (q7s4d0020 to d0022, d0030, d0031, d0052, d0053, d0057,
/// d0063).
///
/// A path of too many names is refused first ([`check_path_names`]): the limit on the nesting of
/// a request does not see one, being one string, and what is made of it is as deep as it is long
/// (a [`PathTree`], and the documents a stage writes along it).
pub(crate) fn check_field_path(what: &str, name: &str) -> Result<()> {
    check_path_names(name).map_err(|why| Error::InvalidQuery(format!("{what}: {why}")))?;
    let refuse = |why: &str| Err(Error::InvalidQuery(format!("{what} {name:?}: {why}")));
    if name.is_empty() {
        return refuse("FieldPath cannot be constructed with empty string");
    }
    if name.ends_with('.') {
        return refuse("FieldPath must not end with a '.'.");
    }
    for segment in name.split('.') {
        if segment.is_empty() {
            return refuse("FieldPath field names may not be empty strings.");
        }
        if segment.starts_with('$') && segment != "$" && segment != "$ref" {
            return refuse("FieldPath field names may not start with '$'.");
        }
    }
    Ok(())
}

/// Whether `path` names something inside of what `outer` names.
pub(crate) fn goes_through(path: &str, outer: &str) -> bool {
    path.strip_prefix(outer).is_some_and(|rest| rest.starts_with('.'))
}

/// Whether one of `paths` goes through `path`, or `path` through one of them: those that go through
/// it are the first ones after it and a dot, in their order.
pub(crate) fn conflicts_with(paths: &BTreeSet<&str>, path: &str) -> bool {
    let through = format!("{path}.");
    path.match_indices('.').any(|(dot, _)| paths.contains(&path[..dot]))
        || paths.range(&*through..).next().is_some_and(|other| other.starts_with(&through))
}

/// The first of `paths` that conflicts with one written after it, and the first it conflicts with:
/// one goes through the other or, with `same`, they are the same path.
pub(crate) fn first_conflict<'a>(paths: &[&'a str], same: bool) -> Option<(&'a str, &'a str)> {
    // From the last to the first, with the paths written later.
    let mut later: BTreeSet<&str> = BTreeSet::new();
    let mut first = None;
    for (at, path) in paths.iter().enumerate().rev() {
        if conflicts_with(&later, path) || (same && later.contains(path)) {
            first = Some(at);
        }
        later.insert(path);
    }
    let at = first?;
    let a = paths[at];
    let b = paths[at + 1..]
        .iter()
        .find(|b| goes_through(a, b) || goes_through(b, a) || (same && a == **b))?;
    Some((a, b))
}

/// Whether a projection value includes, as [`parse_projection`] reads it.
fn is_inclusion_flag(flag: &Bson) -> bool {
    match flag {
        Bson::Int32(n) => *n != 0,
        Bson::Int64(n) => *n != 0,
        Bson::Double(d) => *d != 0.0,
        Bson::Boolean(b) => *b,
        Bson::Decimal128(d) => kimmy_core::decimal::decode(d) != kimmy_core::decimal::Decimal::Zero,
        _ => false,
    }
}

/// Apply a projection, returning the reshaped document.
///
/// Both kinds walk the document and the projection's paths together, segment
/// by segment, and **a path that meets an array applies its remaining segments
/// to every element** — the reading a path has in a filter, where `p._id`
/// reaches every element's `_id`. The array is kept, in its own order, so a
/// projection never changes an array into something else:
///
/// - an inclusion reduces each element that is a document to the included
///   sub-paths, as `{}` when it holds none of them; drops each element that is
///   not a document, which has no such sub-path; and reduces an element that is
///   itself an array the same way, recursively;
/// - an exclusion removes the sub-path from each element that is a document,
///   recurses into one that is an array, and leaves every other element as it
///   was.
///
/// A segment is a field name throughout, a numeric one too: `a.0` names a
/// field called `0` in each element of `a`, never the element at position 0.
/// Several paths into one array (`p._id`, `p.name`) are one walk, so each
/// element carries all of them. Where one path is a prefix of another
/// (`a` and `a.b`), the shorter one decides: `a` is included, or removed,
/// whole.
///
/// An included path keeps its parent whatever it finds inside: a sub-document
/// stays a document holding only what was selected, `{}` if nothing was
/// (`{"a.b": 1}` over `{a: {c: 1}}` answers `a: {}`), and an array keeps one
/// entry per document it held. Only a parent that is a scalar, null or missing
/// is left out. An inclusion's fields come out in the order the
/// document holds them, at every level, not the order the specification names
/// them (`_id`, which the parser appends, stays where the document has it).
pub fn project(projection: Option<&Projection>, doc: &Document) -> Document {
    match projection {
        None => doc.clone(),
        Some(Projection::Exclude(paths)) => excluded(doc, &paths.tree),
        Some(Projection::Include(paths)) => include_fields(doc, &paths.tree),
    }
}

/// A projection's paths as a tree of segments, so that every path through one
/// field is applied in a single walk of it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct PathTree {
    /// A path ends here: the field is included, or removed, whole, and any
    /// longer path through it adds nothing.
    whole: bool,
    /// The next segments of the paths that continue past this one, in the
    /// order the specification first names them.
    fields: Vec<(String, PathTree)>,
    /// Where each of `fields` is, by name, once there are more than
    /// [`SCAN_UP_TO`] of them; below that a scan comparing names is cheaper
    /// than hashing one. Boxed, because hardly any level has one and long paths have many levels.
    #[allow(clippy::box_collection)]
    index: Option<Box<HashMap<String, usize>>>,
    /// How many of `fields` are `whole`, which decides how an exclusion
    /// removes them (see [`excluded`]).
    wholes: usize,
}

impl PathTree {
    fn of(paths: &[String]) -> Self {
        let mut root = PathTree::default();
        for p in paths {
            let mut node = &mut root;
            for seg in path::segments(p) {
                node = node.field_mut(seg);
            }
            node.whole = true;
        }
        root.finish();
        root
    }

    /// Count each level's whole fields, once the tree holds every path.
    fn finish(&mut self) {
        self.wholes = self.fields.iter().filter(|(_, node)| node.whole).count();
        for (_, node) in &mut self.fields {
            node.finish();
        }
    }

    fn place(&self, name: &str) -> Option<usize> {
        match &self.index {
            Some(index) => index.get(name).copied(),
            None => self.fields.iter().position(|(field, _)| field == name),
        }
    }

    fn field(&self, name: &str) -> Option<&PathTree> {
        self.place(name).map(|at| &self.fields[at].1)
    }

    /// The field `name`, added if no path has named it. A level is indexed as it becomes wide, so
    /// that a specification of many names is not scanned for each.
    fn field_mut(&mut self, name: &str) -> &mut PathTree {
        let at = self.place(name).unwrap_or_else(|| {
            let at = self.fields.len();
            // Most levels of a path name one field, and a vector that is pushed to makes room for
            // four: over thousands of long paths that is most of what the tree takes.
            if at == 0 {
                self.fields.reserve_exact(1);
            }
            self.fields.push((name.to_string(), PathTree::default()));
            if let Some(index) = &mut self.index {
                index.insert(name.to_string(), at);
            } else if self.fields.len() > SCAN_UP_TO {
                let names = self.fields.iter().enumerate();
                let index = names.map(|(at, (name, _))| (name.clone(), at)).collect();
                self.index = Some(Box::new(index));
            }
            at
        });
        &mut self.fields[at].1
    }
}

/// The fields of `doc` that `tree` includes, in `doc`'s order.
fn include_fields(doc: &Document, tree: &PathTree) -> Document {
    let mut out = Document::new();
    // A document holds each name once, so once every field the tree names
    // has been met, the rest of the document holds nothing to include. When
    // the tree names few fields of a wide document, asking the document for
    // each is cheaper than walking it: none present is an empty answer, one
    // is the answer with no order to keep, and otherwise the walk stops at
    // the last one present rather than the last one named.
    let mut unmet = tree.fields.len();
    if unmet * 4 < doc.len() {
        let mut present = tree.fields.iter().filter(|(name, _)| doc.contains_key(name));
        match (present.next(), present.next()) {
            (None, _) => return out,
            (Some((name, node)), None) => {
                let value = doc.get(name).expect("present");
                include_field(&mut out, name, value, node);
                return out;
            }
            (Some(_), Some(_)) => unmet = 2 + present.count(),
        }
    }
    for (key, value) in doc {
        if unmet == 0 {
            break;
        }
        let Some(node) = tree.field(key) else { continue };
        unmet -= 1;
        include_field(&mut out, key, value, node);
    }
    out
}

/// Add to `out` what `node` includes of the field `key`, holding `value`.
fn include_field(out: &mut Document, key: &str, value: &Bson, node: &PathTree) {
    if node.whole {
        out.insert(key, value.clone());
        return;
    }
    match value {
        Bson::Document(inner) => {
            out.insert(key, include_fields(inner, node));
        }
        Bson::Array(items) => {
            out.insert(key, include_elements(items, node));
        }
        // A scalar has no field for the rest of the path to name.
        _ => {}
    }
}

/// An array that an inclusion's path continues through, each element reduced
/// to what the rest of the path includes.
fn include_elements(items: &[Bson], node: &PathTree) -> Bson {
    Bson::Array(
        items
            .iter()
            .filter_map(|item| match item {
                Bson::Document(inner) => Some(Bson::Document(include_fields(inner, node))),
                Bson::Array(inner) => Some(include_elements(inner, node)),
                _ => None,
            })
            .collect(),
    )
}

/// How many fields a level of a [`PathTree`] may name before it is indexed
/// by name rather than scanned.
const SCAN_UP_TO: usize = 8;

/// Whether an exclusion may remove most of a document's fields, or names more
/// than it has, so that building the fields that stay is cheaper than asking
/// for each one that goes and removing it.
///
/// A document keeps its fields in order, so removing one shifts every field
/// after it, and removing many from a wide document costs their product;
/// building costs one insertion, and one hash of the name, per field kept.
/// Removal is the cheaper while the fields that go are few, or sit near the
/// end, which is where the cut-over is put: at more than half.
fn mostly_removed(doc: &Document, tree: &PathTree) -> bool {
    tree.wholes * 2 > doc.len() || tree.fields.len() > doc.len()
}

/// `doc` without every path `tree` excludes.
fn excluded(doc: &Document, tree: &PathTree) -> Document {
    if !mostly_removed(doc, tree) {
        let mut out = doc.clone();
        exclude_fields(&mut out, tree);
        return out;
    }
    let mut out = Document::new();
    for (key, value) in doc {
        match tree.field(key) {
            None => {
                out.insert(key.clone(), value.clone());
            }
            Some(node) if node.whole => {}
            Some(node) => {
                let value = match value {
                    Bson::Document(inner) => Bson::Document(excluded(inner, node)),
                    Bson::Array(items) => {
                        let mut items = items.clone();
                        exclude_elements(&mut items, node);
                        Bson::Array(items)
                    }
                    other => other.clone(),
                };
                out.insert(key.clone(), value);
            }
        }
    }
    out
}

/// Remove from `doc` every path `tree` excludes, in place.
fn exclude_fields(doc: &mut Document, tree: &PathTree) {
    let narrow = mostly_removed(doc, tree);
    let mut together = narrow;
    if !together && tree.wholes > 0 {
        // Few are removed one by one. Once they turn out to be many, the rest go together.
        let mut whole = tree.fields.iter().filter(|(_, node)| node.whole);
        let removed = whole.by_ref().filter(|(name, _)| doc.remove(name).is_some());
        together = removed.take(path::FEW_REMOVALS).count() == path::FEW_REMOVALS;
    }
    if together && tree.wholes > 0 {
        *doc = std::mem::take(doc)
            .into_iter()
            .filter(|(key, _)| !tree.field(key).is_some_and(|node| node.whole))
            .collect();
    }
    if tree.wholes == tree.fields.len() {
        return;
    }
    let exclude_in = |value: &mut Bson, node: &PathTree| match value {
        _ if node.whole => {}
        Bson::Document(inner) => exclude_fields(inner, node),
        Bson::Array(items) => exclude_elements(items, node),
        _ => {}
    };
    // The shorter of the two is gone through: an array of a million elements meets every name of a
    // long specification in each, or its own few fields.
    if narrow {
        for (key, value) in doc.iter_mut() {
            if let Some(node) = tree.field(key) {
                exclude_in(value, node);
            }
        }
    } else {
        for (name, node) in &tree.fields {
            if let Some(value) = doc.get_mut(name) {
                exclude_in(value, node);
            }
        }
    }
}

/// An array that an exclusion's path continues through: the rest of the path
/// is removed from each element that can hold it.
fn exclude_elements(items: &mut [Bson], node: &PathTree) {
    for item in items {
        match item {
            Bson::Document(inner) => exclude_fields(inner, node),
            Bson::Array(inner) => exclude_elements(inner, node),
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use bson::doc;

    use super::*;

    fn sorted(spec: Document, mut docs: Vec<Document>) -> Vec<Document> {
        let keys = parse_sort(&spec).unwrap();
        sort(&keys, &mut docs);
        docs
    }

    fn projected(spec: Document, doc: Document) -> Document {
        let p = parse_projection(&spec).unwrap();
        project(p.as_ref(), &doc)
    }

    fn keys(doc: &Document) -> Vec<&str> {
        doc.keys().map(String::as_str).collect()
    }

    // The two steps of `sort_until_deadline` after the keys are read, each held to the
    // deadline on its own: the tests of the whole sort cannot say which step stopped.
    fn keyed(n: i64) -> Vec<(Vec<Bson>, Document)> {
        (0..n).rev().map(|i| (vec![Bson::Int64(i)], doc! { "_id": i })).collect()
    }

    fn by_v(a: &(Vec<Bson>, Document), b: &(Vec<Bson>, Document)) -> Ordering {
        compare_keys(&[SortKey::new("v", false)], &a.0, &b.0)
    }

    #[test]
    fn a_sort_the_deadline_can_stop_is_the_stable_sort() {
        // Lengths around the runs and the merges of them, of few values, so most items tie and
        // only their places tell them apart; inputs that are in order, or in reverse; and one
        // whose first two runs follow one another in order and whose third does not.
        let order = |a: &(u64, usize), b: &(u64, usize)| a.0.cmp(&b.0);
        let mut state = 7u64;
        for len in [0, 1, SORT_RUN - 1, SORT_RUN, SORT_RUN + 1, 3 * SORT_RUN, 5 * SORT_RUN + 17] {
            let mut random = || {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_041);
                (state >> 33) % 50
            };
            let shuffled: Vec<(u64, usize)> = (0..len).map(|at| (random(), at)).collect();
            let rising: Vec<(u64, usize)> = (0..len).map(|at| (at as u64 / 7, at)).collect();
            let falling: Vec<(u64, usize)> = (0..len).map(|at| ((len - at) as u64, at)).collect();
            let late: Vec<(u64, usize)> =
                (0..len).map(|at| ((at % (2 * SORT_RUN)) as u64, at)).collect();
            for items in [shuffled, rising, falling, late] {
                let mut expected = items.clone();
                expected.sort_by(order);
                assert!(sort_by_until_deadline(items, order).unwrap() == expected, "{len}");
            }
        }
    }

    /// Two keys go through one array together and one of them on into an array inside it. The
    /// values are those of one element still: 1 with 9, and not 1 with the 0 of another.
    #[test]
    fn keys_through_one_array_stay_together_when_one_goes_on_into_another() {
        let docs = vec![
            doc! { "_id": 1, "a": [{ "b": 2, "c": 0 }, { "b": [5, 1], "c": 9 }] },
            doc! { "_id": 2, "a": [{ "b": 1, "c": 5 }] },
        ];
        let ids = |spec: Document| -> Vec<i32> {
            sorted(spec, docs.clone()).iter().map(|d| d.get_i32("_id").unwrap()).collect()
        };
        assert_eq!(ids(doc! { "a.b": 1, "a.c": 1 }), [2, 1]);
        assert_eq!(ids(doc! { "a.b": 1, "a.c": -1 }), [1, 2]);
    }

    #[test]
    fn the_runs_of_a_sort_are_sorted_with_a_look_at_the_deadline_before_each() {
        let mut rows = keyed(5);
        sort_runs(&mut rows, by_v).unwrap();
        let ids: Vec<i64> = rows.iter().map(|(_, d)| d.get_i64("_id").unwrap()).collect();
        assert_eq!(ids, [0, 1, 2, 3, 4]);
        let _expired = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO));
        let mut rows = keyed(5);
        assert!(matches!(sort_runs(&mut rows, by_v), Err(Error::DeadlineExceeded)));
    }

    #[test]
    fn merging_runs_is_stable_and_ticks_the_deadline_per_document() {
        // Two runs of width 2, already sorted inside: [1, 3] and [1, 2] by key, the
        // equal keys told apart by `_id`; the left one's goes first.
        let run = |pairs: &[(i64, i64)]| -> Vec<(Vec<Bson>, Document)> {
            pairs.iter().map(|&(k, id)| (vec![Bson::Int64(k)], doc! { "_id": id })).collect()
        };
        let mut rows = run(&[(1, 10), (3, 11)]);
        rows.extend(run(&[(1, 20), (2, 21)]));
        let merged = merge_runs(rows.clone(), 2, by_v).unwrap();
        let ids: Vec<i64> = merged.iter().map(|(_, d)| d.get_i64("_id").unwrap()).collect();
        assert_eq!(ids, [10, 20, 21, 11]);
        let _expired = kimmy_core::deadline::Deadline::scope(Some(std::time::Duration::ZERO));
        assert!(matches!(merge_runs(rows, 2, by_v), Err(Error::DeadlineExceeded)));
    }

    #[test]
    fn an_inclusion_projection_keeps_the_document_field_order() {
        // The specification names the fields in the opposite order to the
        // document, and leaves `_id` implicit, which the parser appends last.
        let doc = doc! { "_id": 1, "zeta": 1, "alpha": { "y": 2, "x": 1 }, "mid": 3 };
        let out = projected(doc! { "alpha": 1, "zeta": 1 }, doc.clone());
        assert_eq!(keys(&out), ["_id", "zeta", "alpha"]);

        // Reaching into a sub-document keeps that level's order too.
        let out = projected(doc! { "alpha.x": 1, "alpha.y": 1, "zeta": 1 }, doc.clone());
        assert_eq!(keys(&out), ["_id", "zeta", "alpha"]);
        assert_eq!(keys(out.get_document("alpha").unwrap()), ["y", "x"]);

        // An explicit `_id: 0` removes it rather than moving it.
        let out = projected(doc! { "mid": 1, "zeta": 1, "_id": 0 }, doc);
        assert_eq!(keys(&out), ["zeta", "mid"]);
    }

    #[test]
    fn sorts_ascending_and_descending() {
        let docs = vec![doc! { "n": 3 }, doc! { "n": 1 }, doc! { "n": 2 }];
        assert_eq!(
            sorted(doc! { "n": 1 }, docs.clone()),
            vec![doc! { "n": 1 }, doc! { "n": 2 }, doc! { "n": 3 }]
        );
        assert_eq!(
            sorted(doc! { "n": -1 }, docs),
            vec![doc! { "n": 3 }, doc! { "n": 2 }, doc! { "n": 1 }]
        );
    }

    #[test]
    fn sorts_by_several_keys_in_order() {
        let docs = vec![doc! { "a": 1, "b": 2 }, doc! { "a": 1, "b": 1 }, doc! { "a": 0, "b": 9 }];
        assert_eq!(
            sorted(doc! { "a": 1, "b": 1 }, docs),
            vec![doc! { "a": 0, "b": 9 }, doc! { "a": 1, "b": 1 }, doc! { "a": 1, "b": 2 }]
        );
    }

    #[test]
    fn a_missing_field_sorts_as_null() {
        // Absent values must land at one end rather than in arbitrary places.
        let docs = vec![doc! { "n": 1 }, doc! { "other": 1 }];
        let out = sorted(doc! { "n": 1 }, docs);
        assert!(out[0].contains_key("other"), "null sorts before numbers");
    }

    #[test]
    fn sorts_across_numeric_types() {
        let docs = vec![doc! { "n": 2i64 }, doc! { "n": 1.5 }, doc! { "n": 1i32 }];
        let out = sorted(doc! { "n": 1 }, docs);
        assert_eq!(out[0].get_i32("n").unwrap(), 1);
        assert_eq!(out[2].get_i64("n").unwrap(), 2);
    }

    #[test]
    fn sorting_by_an_array_field_uses_its_elements() {
        let docs = vec![doc! { "a": [5, 6] }, doc! { "a": [1, 9] }];
        let out = sorted(doc! { "a": 1 }, docs);
        assert_eq!(out[0].get_array("a").unwrap()[0], Bson::Int32(1));
    }

    #[test]
    fn taken_sort_keys_order_exactly_as_the_documents_do() {
        // The property the bounded sort rests on (ADR-150): a window that
        // holds `sort_keys` instead of documents must rank them the way
        // `compare` ranked the documents — every rule included. Missing
        // fields, a path through an array (smallest element, in both
        // directions), a path into a sub-document, mixed numeric types, and
        // the `_id` key the executor appends to make the order total.
        let docs = vec![
            doc! { "_id": 1, "a": [5, 6], "m": { "r": 2 } },
            doc! { "_id": 2, "a": [1, 9], "m": { "r": 2 } },
            doc! { "_id": 3, "a": 1i64, "m": { "r": 1.5 } },
            doc! { "_id": 4, "m": { "r": 2 } },
            doc! { "_id": 5, "a": [1, 9], "m": { "r": 2 } },
            doc! { "_id": 6, "a": Bson::Null },
            doc! { "_id": 7, "a": "x", "m": { "r": 2 } },
            // An empty array has no element to reduce to, so it is compared
            // as the array itself, at the rank arrays hold — a rule of its
            // own in query-language.md, and one a taken key must carry too.
            doc! { "_id": 8, "a": [] },
        ];
        for spec in [
            doc! { "a": 1, "_id": 1 },
            doc! { "a": -1, "_id": 1 },
            doc! { "m.r": 1, "a": -1, "_id": 1 },
            doc! { "missing": 1, "_id": -1 },
        ] {
            let order = parse_sort(&spec).unwrap();
            let taken: Vec<Vec<Bson>> =
                docs.iter().map(|d| sort_keys(&order, d).unwrap()).collect();
            for (i, a) in docs.iter().enumerate() {
                for (j, b) in docs.iter().enumerate() {
                    assert_eq!(
                        compare(&order, a, b),
                        compare_keys(&order, &taken[i], &taken[j]),
                        "{spec} disagreed on {a} vs {b}"
                    );
                }
            }
            // And the order is total once `_id` is a key, which is what lets
            // a heap under it return one page rather than an arrival-order one.
            let mut by_doc = docs.clone();
            by_doc.sort_by(|a, b| compare(&order, a, b));
            let mut by_key: Vec<(Vec<Bson>, &Document)> =
                docs.iter().map(|d| (sort_keys(&order, d).unwrap(), d)).collect();
            by_key.sort_by(|(a, _), (b, _)| compare_keys(&order, a, b));
            assert_eq!(
                by_doc.iter().collect::<Vec<_>>(),
                by_key.into_iter().map(|(_, d)| d).collect::<Vec<_>>(),
                "{spec} sorted differently through taken keys"
            );
        }
    }

    #[test]
    fn invalid_sort_directions_are_rejected() {
        assert!(parse_sort(&doc! { "n": 2 }).is_err());
        assert!(parse_sort(&doc! { "n": "asc" }).is_err());
    }

    #[test]
    fn inclusion_keeps_named_fields_and_id() {
        let out = projected(doc! { "a": 1 }, doc! { "_id": 1, "a": 2, "b": 3 });
        assert_eq!(out, doc! { "a": 2, "_id": 1 });
    }

    #[test]
    fn inclusion_can_drop_id_explicitly() {
        let out = projected(doc! { "a": 1, "_id": 0 }, doc! { "_id": 1, "a": 2, "b": 3 });
        assert_eq!(out, doc! { "a": 2 });
    }

    #[test]
    fn exclusion_keeps_everything_else() {
        let out = projected(doc! { "b": 0 }, doc! { "_id": 1, "a": 2, "b": 3 });
        assert_eq!(out, doc! { "_id": 1, "a": 2 });
    }

    #[test]
    fn projection_reaches_nested_paths() {
        let out = projected(
            doc! { "a.b": 1, "_id": 0 },
            doc! { "_id": 1, "a": { "b": 2, "c": 3 }, "d": 4 },
        );
        assert_eq!(out, doc! { "a": { "b": 2 } });
    }

    #[test]
    fn mixing_inclusion_and_exclusion_is_rejected() {
        // The result would be ambiguous about unnamed fields.
        assert!(parse_projection(&doc! { "a": 1, "b": 0 }).is_err());
        // ...except for _id, which is the documented exception.
        assert!(parse_projection(&doc! { "a": 1, "_id": 0 }).is_ok());
    }

    #[test]
    fn a_projection_operator_is_refused_by_name() {
        // A client porting `$slice` or `$elemMatch` should be told which
        // operator is missing, not that an object "must be 0 or 1".
        let err = parse_projection(&doc! { "items": { "$slice": 3 } }).unwrap_err().to_string();
        assert!(err.contains("projection operator $slice is not supported"), "{err}");
        assert!(err.contains("\"items\""), "names the path: {err}");
        assert!(err.contains("must be 0 or 1"), "and still states the rule: {err}");

        let err = parse_projection(&doc! { "items": { "$elemMatch": { "qty": 1 } } })
            .unwrap_err()
            .to_string();
        assert!(err.contains("projection operator $elemMatch is not supported"), "{err}");

        // A value that is neither a flag nor an operator keeps the plain
        // message: there is no operator to name.
        let err = parse_projection(&doc! { "items": "yes" }).unwrap_err().to_string();
        assert_eq!(err, "invalid query: projection value for \"items\" must be 0 or 1");
        let err = parse_projection(&doc! { "items": { "nested": 1 } }).unwrap_err().to_string();
        assert!(err.contains("must be 0 or 1") && !err.contains("operator"), "{err}");
    }

    #[test]
    fn projection_values_are_read_as_flags_not_as_the_literals_0_and_1() {
        // Any non-zero number or `true` includes; 0, 0.0 and `false` exclude;
        // everything else is refused. Documented in query-language.md, so a
        // change here is a change there.
        assert_eq!(
            parse_projection(&doc! { "a": 2, "b": true, "c": 1.5 }).unwrap(),
            Some(Projection::Include(
                vec!["a".into(), "b".into(), "c".into(), "_id".into()].into()
            ))
        );
        assert_eq!(
            parse_projection(&doc! { "a": 0.0, "b": false }).unwrap(),
            Some(Projection::Exclude(vec!["a".into(), "b".into()].into()))
        );
        for bad in [doc! { "a": "1" }, doc! { "a": Bson::Null }, doc! { "a": [1] }] {
            assert!(parse_projection(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn a_dotted_exclusion_beside_an_inclusion_is_still_a_mix() {
        // A path through an array is an ordinary path to the parser: only
        // `_id: 0` may sit beside inclusions, not `p._id: 0`, in either order.
        for spec in [doc! { "a": 1, "p._id": 0 }, doc! { "p._id": 0, "a": 1 }] {
            let err = parse_projection(&spec).unwrap_err().to_string();
            assert!(err.contains("cannot mix inclusion and exclusion"), "{spec}: {err}");
        }
        assert!(parse_projection(&doc! { "p._id": 1, "_id": 0 }).is_ok());
    }

    #[test]
    fn the_id_exception_is_one_directional() {
        // `_id: 0` may sit beside inclusions; `_id: 1` beside exclusions is
        // still a mix and is refused.
        assert!(parse_projection(&doc! { "_id": 0, "note": 1 }).is_ok());
        let err = parse_projection(&doc! { "_id": 1, "note": 0 }).unwrap_err().to_string();
        assert!(err.contains("cannot mix inclusion and exclusion"), "{err}");
    }

    #[test]
    fn an_empty_projection_is_no_projection() {
        assert_eq!(parse_projection(&doc! {}).unwrap(), None);
        assert_eq!(projected(doc! {}, doc! { "a": 1 }), doc! { "a": 1 });
    }

    #[test]
    fn projecting_a_missing_field_simply_omits_it() {
        let out = projected(doc! { "zzz": 1, "_id": 0 }, doc! { "a": 1 });
        assert_eq!(out, doc! {});
    }

    /// `assert_eq!` on two documents ignores field order, and the order of an
    /// element's fields is part of what these tests claim, so they compare
    /// the rendered text, which keeps it.
    #[track_caller]
    fn same(got: Document, want: Document) {
        assert_eq!(got.to_string(), want.to_string());
    }

    #[test]
    fn an_inclusion_through_an_array_keeps_the_array_and_reduces_every_element() {
        // The worked example: every element, as an array, not the first one
        // as a document.
        let stored = doc! { "_id": 7, "p": [{ "_id": 1, "name": "a" }, { "_id": 2, "name": "b" }] };
        same(
            projected(doc! { "p._id": 1 }, stored.clone()),
            doc! {
                "_id": 7, "p": [{ "_id": 1 }, { "_id": 2 }]
            },
        );
        // Several paths into one array are one array, each element carrying
        // all of them in the element's own order, whatever order they are
        // named in.
        same(
            projected(doc! { "p.name": 1, "p._id": 1 }, stored.clone()),
            doc! {
                "_id": 7, "p": [{ "_id": 1, "name": "a" }, { "_id": 2, "name": "b" }]
            },
        );
        // `_id` excluded, and a top-level field beside the dotted path.
        let with_name = doc! { "_id": 7, "name": "n", "p": stored.get_array("p").unwrap().clone() };
        same(
            projected(doc! { "p.name": 1, "name": 1, "_id": 0 }, with_name),
            doc! {
                "name": "n", "p": [{ "name": "a" }, { "name": "b" }]
            },
        );
    }

    #[test]
    fn an_inclusion_through_an_array_drops_scalars_and_keeps_an_element_missing_the_field() {
        let stored = doc! {
            "_id": 1,
            "p": [{ "x": 1, "y": 2 }, 5, "s", Bson::Null, { "y": 3 }, { "x": [1, 2] }]
        };
        same(
            projected(doc! { "p.x": 1, "_id": 0 }, stored),
            doc! {
                "p": [{ "x": 1 }, {}, { "x": [1, 2] }]
            },
        );
        // An array of scalars alone keeps its place, empty.
        same(projected(doc! { "p.x": 1, "_id": 0 }, doc! { "p": [1, 2, 3] }), doc! { "p": [] });
        same(projected(doc! { "p.x": 1, "_id": 0 }, doc! { "p": [] }), doc! { "p": [] });
        // A scalar where the path continues has no field to give, as before.
        same(projected(doc! { "p.x": 1, "_id": 0 }, doc! { "p": 5 }), doc! {});
    }

    #[test]
    fn an_inclusion_through_two_levels_of_array_keeps_both() {
        let stored = doc! { "a": [
            { "b": [{ "c": 1, "d": 2 }, { "d": 3 }, 7], "e": 1 },
            { "b": { "c": 5, "e": 6 } },
            { "b": { "e": 6 } },
            3,
            { "x": 1 },
        ] };
        same(
            projected(doc! { "a.b.c": 1, "_id": 0 }, stored),
            doc! { "a": [
                { "b": [{ "c": 1 }, {}] },
                { "b": { "c": 5 } },
                // A sub-document holding none of the paths stays, empty, and so
                // does an element that holds no `b` at all.
                { "b": {} },
                {},
            ] },
        );
    }

    #[test]
    fn a_nested_array_is_reduced_the_same_way() {
        let stored =
            doc! { "p": [[{ "k": 1, "v": 1 }, 5, [{ "k": 2, "v": 2 }]], { "k": 3, "v": 3 }, 4] };
        same(
            projected(doc! { "p.k": 1, "_id": 0 }, stored),
            doc! {
                "p": [[{ "k": 1 }, [{ "k": 2 }]], { "k": 3 }]
            },
        );
    }

    #[test]
    fn a_shorter_path_includes_the_field_whole() {
        let stored = doc! { "_id": 1, "p": [{ "x": 1, "y": 2 }, 5] };
        for spec in [doc! { "p": 1, "p.x": 1 }, doc! { "p.x": 1, "p": 1 }] {
            same(projected(spec, stored.clone()), stored.clone());
        }
        let mut gone = stored.clone();
        gone.remove("p");
        for spec in [doc! { "p": 0, "p.x": 0 }, doc! { "p.x": 0, "p": 0 }] {
            same(projected(spec, stored.clone()), gone.clone());
        }
    }

    #[test]
    fn a_few_fields_named_over_a_wide_document_are_found_wherever_they_are() {
        // A tree naming under a quarter of a document's fields asks for each
        // rather than walking (`include_fields`): none present, one, or
        // several, at the start, the end, through a sub-document or an array.
        let mut stored = doc! { "_id": 7 };
        for f in 0..20 {
            stored.insert(format!("f{f}"), f);
        }
        stored.insert("sub", doc! { "y": 1, "x": 2 });
        stored.insert("arr", vec![Bson::Document(doc! { "x": 1, "y": 2 }), Bson::Int32(3)]);
        let cases = [
            (doc! { "missing": 1 }, doc! { "_id": 7 }),
            (doc! { "missing": 1, "_id": 0 }, doc! {}),
            (doc! { "sub.x": 1, "_id": 0 }, doc! { "sub": { "x": 2 } }),
            (doc! { "sub.zz": 1, "_id": 0 }, doc! { "sub": {} }),
            (doc! { "arr.x": 1, "_id": 0 }, doc! { "arr": [{ "x": 1 }] }),
            (doc! { "f19": 1 }, doc! { "_id": 7, "f19": 19 }),
            (doc! { "f19": 1, "_id": 0 }, doc! { "f19": 19 }),
            (doc! { "f19": 1, "missing": 1, "f0": 1 }, doc! { "_id": 7, "f0": 0, "f19": 19 }),
            (doc! { "arr.y": 1, "f3": 1, "_id": 0 }, doc! { "f3": 3, "arr": [{ "y": 2 }] }),
        ];
        for (spec, want) in cases {
            same(projected(spec, stored.clone()), want);
        }
    }

    #[test]
    fn a_level_naming_many_fields_finds_each_by_name() {
        // Past `SCAN_UP_TO` names a level is indexed rather than scanned; the
        // answer is the same, through an array as at the top.
        let names: Vec<String> = (0..12).map(|f| format!("f{f}")).collect();
        let mut element = Document::new();
        let mut spec = doc! { "_id": 0 };
        let mut want_element = Document::new();
        for (at, name) in names.iter().enumerate() {
            element.insert(name.clone(), at as i32);
            element.insert(format!("other{at}"), at as i32);
            if at % 2 == 0 {
                spec.insert(format!("p.{name}"), 1);
                want_element.insert(name.clone(), at as i32);
            }
        }
        // Six named at this level by `p.*`, plus names that are absent.
        for absent in 0..6 {
            spec.insert(format!("p.none{absent}"), 1);
        }
        let stored = doc! { "_id": 1, "p": [element.clone(), 5, element] };
        same(projected(spec, stored), doc! { "p": [want_element.clone(), want_element] });
    }

    #[test]
    fn a_numeric_segment_names_a_field_in_each_element_not_a_position() {
        let scalars = doc! { "a": [10, 20, 30] };
        same(projected(doc! { "a.0": 1, "_id": 0 }, scalars.clone()), doc! { "a": [] });
        same(projected(doc! { "a.1": 0 }, scalars.clone()), scalars);
        let named = doc! { "a": [{ "0": "x", "1": "y" }, { "1": "z" }] };
        same(
            projected(doc! { "a.0": 1, "_id": 0 }, named.clone()),
            doc! {
                "a": [{ "0": "x" }, {}]
            },
        );
        same(projected(doc! { "a.1": 0 }, named), doc! { "a": [{ "0": "x" }, {}] });
        // In a document it is a field name, as it always was.
        same(
            projected(doc! { "a.0": 1, "_id": 0 }, doc! { "a": { "0": 1, "1": 2 } }),
            doc! {
                "a": { "0": 1 }
            },
        );
    }

    #[test]
    fn a_dollar_segment_is_a_field_name_through_an_array_too() {
        // Not the positional operator (query-language.md): over an array of
        // documents it reaches a field called `$` in each, and finds none.
        let stored = doc! { "items": [{ "q": 1 }, { "q": 2 }, 3] };
        same(projected(doc! { "items.$": 1, "_id": 0 }, stored), doc! { "items": [{}, {}] });
    }

    #[test]
    fn an_exclusion_through_an_array_removes_the_path_from_every_element() {
        let stored = doc! {
            "_id": 7,
            "p": [{ "_id": 1, "name": "a" }, 5, { "_id": 2, "name": "b" }, { "other": 1 }]
        };
        // Scalars and an element without the field are left as they were.
        same(
            projected(doc! { "p.name": 0 }, stored.clone()),
            doc! {
                "_id": 7, "p": [{ "_id": 1 }, 5, { "_id": 2 }, { "other": 1 }]
            },
        );
        same(
            projected(doc! { "p.name": 0, "p._id": 0 }, stored),
            doc! {
                "_id": 7, "p": [{}, 5, {}, { "other": 1 }]
            },
        );
    }

    #[test]
    fn an_exclusion_that_removes_most_of_a_document_answers_the_same() {
        // More than half of a level's fields removed whole switches it from
        // removing them to building what stays (`mostly_removed`), at the top
        // (`_id`, `a`, `b` of four), from a copy (`x`, `y` of an element's
        // three) and by removal below that (`r` of two). Every level must
        // answer what the rules say: `a` goes whole beside `a.k`, the path
        // still reaches into `p`, and `q` stays because `p.q.r` reaches past it.
        let stored = doc! {
            "_id": 1, "a": { "k": 1 }, "b": 2,
            "p": [{ "x": 1, "y": 2, "q": { "r": 1, "s": 2 } }, 3]
        };
        let spec = doc! {
            "_id": 0, "a": 0, "a.k": 0, "b": 0, "p.x": 0, "p.y": 0, "p.q.r": 0
        };
        same(projected(spec, stored), doc! { "p": [{ "q": { "s": 2 } }, 3] });
    }

    #[test]
    fn an_exclusion_through_two_levels_and_a_nested_array() {
        let stored = doc! { "a": [
            { "b": [{ "c": 1, "d": 2 }, 7, [{ "c": 3, "d": 4 }]], "e": 1 },
            { "b": { "c": 5, "e": 6 } },
            3,
        ] };
        same(
            projected(doc! { "a.b.c": 0 }, stored),
            doc! { "a": [
                { "b": [{ "d": 2 }, 7, [{ "d": 4 }]], "e": 1 },
                { "b": { "e": 6 } },
                3,
            ] },
        );
    }
}

#[cfg(test)]
mod decimal128 {
    use super::*;
    use bson::doc;

    fn dec(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    fn ids(docs: &[Document]) -> Vec<i32> {
        docs.iter().map(|d| d.get_i32("_id").unwrap()).collect()
    }

    /// A sort over a path holding decimals takes each to its place among the
    /// numbers, by its exact value: before `2` and after `1`, `0.1` the
    /// decimal before `0.1` the double, a cohort (`2`, `2.00`) tied and kept in
    /// input order, and wherever the sort reads it, inside an array or a
    /// sub-document. It used to be refused naming the document.
    #[test]
    fn a_decimal128_at_a_sort_path_takes_its_place_among_the_numbers() {
        let docs = vec![
            doc! { "_id": 1, "v": 2 },
            doc! { "_id": 2, "v": dec("1.5") },
            doc! { "_id": 3, "v": 1 },
            doc! { "_id": 4, "v": Bson::Double(0.1) },
            doc! { "_id": 5, "v": dec("0.1") },
            doc! { "_id": 6, "v": dec("2.00") },
            doc! { "_id": 7, "v": dec("-Infinity") },
            doc! { "_id": 8, "v": "s" },
            doc! { "_id": 9, "v": dec("1E+400") },
            doc! { "_id": 10, "v": Bson::Double(f64::INFINITY) },
            doc! { "_id": 11, "v": dec("NaN") },
        ];
        let up = sorted(doc! { "v": 1 }, docs.clone());
        assert_eq!(ids(&up), vec![11, 7, 5, 4, 3, 2, 1, 6, 9, 10, 8]);
        let down = sorted(doc! { "v": -1 }, docs);
        assert_eq!(ids(&down), vec![8, 10, 9, 1, 6, 2, 3, 4, 5, 7, 11]);

        // Inside an array (the least element) and down a path.
        let nested = vec![
            doc! { "_id": 1, "a": [5, dec("0.5")], "m": { "r": 3 } },
            doc! { "_id": 2, "a": [1], "m": { "r": dec("2.5") } },
            doc! { "_id": 3, "a": [dec("0.75"), 9], "m": { "r": dec("2.49") } },
        ];
        assert_eq!(ids(&sorted(doc! { "a": 1 }, nested.clone())), vec![1, 3, 2]);
        assert_eq!(ids(&sorted(doc! { "m.r": 1 }, nested)), vec![3, 2, 1]);
    }

    fn sorted(spec: Document, mut docs: Vec<Document>) -> Vec<Document> {
        let keys = parse_sort(&spec).unwrap();
        sort(&keys, &mut docs);
        docs
    }

    /// A sort direction and a projection flag read a decimal as the number it
    /// is, as a double: `1`, `-1.0`; zero excludes, anything else includes.
    #[test]
    fn a_decimal_direction_or_flag_reads_as_the_double_of_its_value() {
        assert_eq!(
            parse_sort(&doc! { "a": dec("1") }).unwrap(),
            parse_sort(&doc! { "a": 1.0 }).unwrap()
        );
        assert_eq!(
            parse_sort(&doc! { "a": dec("-1.00") }).unwrap(),
            parse_sort(&doc! { "a": -1.0 }).unwrap()
        );
        for bad in [dec("2"), dec("0.5"), dec("NaN")] {
            assert!(parse_sort(&doc! { "a": bad.clone() }).is_err(), "{bad}");
        }
        assert_eq!(
            parse_projection(&doc! { "a": dec("1"), "b": dec("2.5") }).unwrap(),
            parse_projection(&doc! { "a": 1.0, "b": 2.5 }).unwrap()
        );
        assert_eq!(
            parse_projection(&doc! { "a": dec("0"), "b": dec("-0.00") }).unwrap(),
            parse_projection(&doc! { "a": 0.0, "b": -0.0 }).unwrap()
        );
    }
}
